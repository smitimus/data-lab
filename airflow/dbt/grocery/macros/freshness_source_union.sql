{% macro freshness_source_union() %}
{#-
  Emit one `max(<loaded_at_field>)` branch per declared source table that
  carries freshness thresholds (t_ff8b1f28).

  WHY THIS IS A MACRO AND NOT 32 HAND-WRITTEN BRANCHES. The thresholds that
  decide "fresh / warn / error" are declared exactly once, in
  `models/sources.yml`, and `dbt source freshness` already reads them from
  there. A mart that restated 24/48 as literals in SQL would be a second place
  to change them, and the two could disagree silently — the mart would show a
  table as OK while `dbt source freshness` had already errored on it. So the
  numbers are read out of the dbt graph at compile time and rendered into the
  SQL, and the SQL carries the values it actually used as literals (visible in
  `target/compiled/`, so a reader can check them without running Jinja).

  THE SET OF TABLES IS THE SET `dbt source freshness` JUDGES, NOT EVERY DECLARED
  TABLE. A source with `freshness: null` is deliberately outside the freshness
  gate: main's 1b4a41d set it on the six raw_inv vendor relations (suppliers,
  supplier_delivery_schedules, short_ship_events, supplier_credit_memos,
  dsd_deliveries, dsd_delivery_items) so that `dbt source freshness` agrees
  with the readiness gate about relations an older verisim image does not
  have. Measured on main 2026-12-15: 41 declared sources, 35 with thresholds,
  6 with `freshness: null`. Emitting the six here would publish rows whose
  thresholds, `is_fresh` and `is_error` are all NULL — "unconfigured" rows in
  the health table that dbt itself never judges — so they are skipped, and
  `assert_source_freshness_covers_declared_sources` applies the same filter.

  WHY THE SOURCE LIST COMES FROM `graph.sources` AND NOT FROM A LOCAL LIST.
  `graph.sources` is the set dbt itself parsed, so a table added to
  `sources.yml` appears here with no edit to this file, and a table removed
  from `sources.yml` stops being scanned the moment it is removed. A local
  list would go stale in the direction that matters most for a health
  surface: it would keep scanning a table that is no longer declared (a
  dropped table then reads as an ERROR forever) and would silently skip a new
  one (a new table would never appear in the dashboard at all).

  Measured on the test slot (CT107, 2026-10-04): the graph carries 32 source
  tables across 9 raw schemas on that slot's checkout, and 34 across 9 in the
  repo — the two differ by `raw_inv.sku_demand_daily` and
  `raw_inv.stockout_events`, added by t_165a6530, which CT107 had not taken.
  Reading the graph makes that difference a non-event: each slot reports on
  the tables it actually has.

  THE BRANCHES ARE A UNION ALL OF SCALAR AGGREGATES, NOT A JOIN. Every branch
  produces exactly one row, so the union is 32 rows wide and 1 row tall per
  table; there is no fan-out and no cross-table key to join on. Each branch
  aggregates inside its own table, which is also the only way to express
  "per-table max" in one statement.
-#}
{%- set ns = namespace(rows=[]) -%}
{%- for key in (graph.sources | sort) -%}
  {%- set src = graph.sources[key] -%}
  {%- set freshness = src.config.get('freshness') or {} -%}
  {%- if freshness -%}
  {%- set warn = freshness.get('warn_after') or {} -%}
  {%- set error = freshness.get('error_after') or {} -%}
  {%- set relation = src.identifier or src.name -%}
  {#- The cast matters: `_sdc_extracted_at` is TEXT in every raw_* table (the
      ingest writes it as text), and sources.yml already spells the cast in its
      `loaded_at_field`. Reuse that exact expression so the mart measures the
      same instant dbt's own freshness check measures. -#}
  {%- set loaded_at_field = src.config.loaded_at_field or src.loaded_at_field -%}
  {%- if loaded_at_field is none -%}
    {%- do exceptions.raise_compiler_error(
        "freshness_source_union: " ~ key ~ " declares no loaded_at_field, so its "
        ~ "freshness cannot be measured. This mart computes the same quantity "
        ~ "dbt source freshness does; a source without a loaded_at_field has no "
        ~ "such quantity."
    ) -%}
  {%- endif -%}
  {#- The COLUMN inside loaded_at_field that the aggregate dereferences. The
      field is a full SQL expression (`_sdc_extracted_at::timestamp`), so the
      probe cannot test the expression — it has to ask whether the RELATION has
      the column that expression names. Split on the cast to get that name. -#}
  {%- set stamp_column = loaded_at_field.split('::')[0] | trim -%}
  {#- THE EXISTENCE PROBE (t_3104b5bb). Two failures, one probe.

      Without this, `graph.sources` is walked as though declared == present, and
      the first declared-but-absent relation aborts the whole mart:

          1 of 1010 ERROR creating sql incremental model mart.mart_source_freshness
            Database Error in model mart_source_freshness
            relation "raw_inv.dsd_deliveries" does not exist

      Measured on CT107 2026-10-04: 41 declared, 35 present, 6 absent (the
      verisim vendor tables, t_7e0a5412). On CT106 all 34 are absent. `graph.sources`
      is what dbt PARSED, not what the slot HAS, and image lag is exactly the case
      where those differ — so the assumption is wrong on any slot that has not
      taken the newest verisim image.

      A relation that is absent is a DIFFERENT situation from one that is stale,
      and the branch has to say which. Both are emitted (not skipped) so the
      declared set stays fully covered — skipping would make the coverage test
      pass while the dashboard under-reports, which is the failure direction that
      reads as "all clear".

      `relation_available` is the flag that separates them, and the mart projects
      it. A reader can distinguish:
        relation_available = true,  max_loaded_at NULL  -> present but empty
        relation_available = false, max_loaded_at NULL  -> absent from this slot

      The probe is a COMPILE-time call to the adapter, so it is skipped at parse
      time (no connection) and the branch is emitted as if present — the same
      parse-time branch `raw_relation_exists` keeps, so `dbt docs generate`
      still works. At parse time nothing executes, so the assumption is free;
      at run time the probe is authoritative.

      NOTE the probe uses `adapter.get_relation`, which is what makes an absent
      relation a compile-time fact rather than a runtime error. It is cached per
      (schema, table) by `_relation_column_names`, so a model touching several
      columns probes once. -#}
  {%- set available = raw_relation_exists(src.schema, relation, stamp_column) -%}
  {#-
    AN ABSENT RELATION GETS NO `from <relation>` CLAUSE AT ALL. Naming it is
    exactly what makes Postgres raise, so the branch omits it and is a bare
    constant SELECT — which is valid SQL and yields exactly ONE row.

    It must not be `where false`: that yields ZERO rows, so the union would
    carry fewer rows than there are declared sources and
    assert_source_freshness_covers_declared_sources would fail again for the
    same reason (it asserts every declared source appears in the latest
    observation). One row per declared source table, available or not, is the
    grain both that test and the dashboard assume.

    Keeping the row (rather than skipping the source) is also what makes the
    absence observable. A consumer can read relation_available = false and know
    this slot has no such relation, which is a different operational fact from
    loaded-but-empty, and both differ from loaded-a-long-time-ago. All three
    are errors; only the flag tells them apart.

    (This comment cannot sit inside the concatenation below: a Jinja comment is
    not valid inside an expression, and writing one there fails the whole
    project with "expected token ')', got '{'".)
  -#}
  {%- set warn_count = warn.get('count') -%}
  {%- set error_count = error.get('count') -%}
  {%- set row = (
        ("" if ns.rows | length == 0 else "\n    union all\n")
        ~ "    select\n"
        ~ "        '" ~ src.source_name ~ "'::text as source_name,\n"
        ~ "        '" ~ src.name ~ "'::text as table_name,\n"
        ~ "        '" ~ src.schema ~ "'::text as source_schema,\n"
        ~ "        " ~ (warn_count if warn_count is not none else "null") ~ "::int as warn_after_hours,\n"
        ~ "        " ~ (error_count if error_count is not none else "null") ~ "::int as error_after_hours,\n"
        ~ "        " ~ ("true" if available else "false") ~ " as relation_available,\n"
        ~ "        " ~ (("max(" ~ loaded_at_field ~ ")") if available
           else ("null::timestamp"))
        ~ " as max_loaded_at\n"
        ~ (("    from " ~ src.schema ~ "." ~ relation) if available else "")
      ) -%}
  {%- do ns.rows.append(row) -%}
  {%- endif -%}
{%- endfor -%}
{%- if ns.rows | length == 0 -%}
  {#-
    DO NOT raise here. dbt renders a model MORE THAN ONCE: the first pass runs
    before the graph is fully populated, so `graph.sources` is genuinely empty
    on it, and that pass is thrown away — the node is re-rendered once the graph
    is built (verified: a probe model printed EMITTED_ROWS=0 then EMITTED_ROWS=1,
    and the compiled node on disk held the real branch). Raising on the empty
    pass aborts every compile and every run of this model, on a healthy project,
    for a state that is not the state being measured.

    So the empty case is made to FAIL AT EXECUTION instead, where it cannot be
    mistaken for a measurement: this casts a sentence to integer, and Postgres
    rejects it. A compile still succeeds (it does not execute); a run that
    genuinely parsed zero sources stops loudly. The alternative — emitting an
    empty union — builds a zero-row freshness table that a dashboard reads as
    "no source is stale", which is the worst possible failure for a health
    surface, and it would be silent. `assert_source_freshness_covers_all_sources`
    is the second line of defence.
  -#}
{{ "        cast('freshness_source_union: dbt parsed 0 sources, so this run measured nothing. Declared sources live in models/sources.yml.' as integer) as guard_error" }}
{%- else -%}
{{ ns.rows | join('') }}
{%- endif -%}
{%- endmacro %}