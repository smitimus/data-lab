{#
    Compile-time probes for source columns that may not exist yet.

    WHY THIS IS NEEDED
    ------------------
    `/grocery/pos/products` (verisim base/api/main.py) probes information_schema
    for the t_08deeddf columns and only selects them when they EXIST. A slot on
    an older image therefore serves the payload WITHOUT the `reference_price`
    key at all, and `raw_pos.products` is built by `_ensure_table` from the first
    page of that payload — so on such a slot the RAW TABLE does not have the
    columns either. `_detect_schema_drift` cannot help there: it adds a column
    the API actually sends, and the API is not sending it.

    A `coalesce(s.reference_price, ...)` does NOT solve this. dbt compiles the
    column name straight into the SQL, so Postgres raises
    `column "reference_price" does not exist` while PARSING, before coalesce
    ever gets a chance to see a NULL. Measured on dev 106 (running the
    pre-t_08deeddf image sha256:39f53c44):

        Database Error in model mart_promotion_effectiveness
          column "reference_price" does not exist
          LINE 104:         reference_price

    So the reference has to be chosen at compile time, by asking the database
    which columns the raw relation actually has. That is what these macros do,
    and they degrade to the documented pre-t_08deeddf semantics rather than
    failing the build: no reference price means "same as the current price",
    and no elasticity means "use the configured default".

    The intent is that a redeployed slot always HAS both columns; this exists
    for the window before it does.
#}

{#- Cached per (schema, table) so a model touching several columns probes once.

    `parse_time_columns` is what a model assumes at PARSE time, when there is no
    connection to ask. It matters that this default is left alone for
    pos.products: the two elasticity macros depend on the parse-time answer being
    the NEW shape, so `dbt parse` (and `dbt docs generate`, which parses) sees a
    complete model rather than one full of missing columns. A caller that has a
    different relation passes its own column list, which has the same purpose:
    parse-time must assume the real shape exists.
#}
{% macro _relation_column_names(schema_name, table_name, parse_time_columns=['reference_price', 'price_elasticity']) -%}
    {%- if not execute -%}
        {#- parse time: no connection, assume the new shape so the SQL is complete -#}
        {{- return(parse_time_columns) -}}
    {%- endif -%}
    {%- set cache_key = 'dl_colprobe__' ~ schema_name ~ '.' ~ table_name -%}
    {%- if context.get(cache_key) is none -%}
        {%- set rel = adapter.get_relation(
                database=target.database, schema=schema_name, identifier=table_name) -%}
        {%- if rel is none -%}
            {%- set cols = [] -%}
        {%- else -%}
            {%- set cols = adapter.get_columns_in_relation(rel) | map(attribute='name') | list -%}
        {%- endif -%}
        {%- do context.update({cache_key: cols}) -%}
    {%- endif -%}
    {{- return(context[cache_key]) -}}
{%- endmacro %}


{#-
    Does this raw relation exist at all on THIS slot?

    True  -> the source table is there; `source()` it.
    False -> the slot's source predates the change, so there is nothing to select.

    A relation that is absent is a different situation from a column that is
    absent, and the same probe answers both: `adapter.get_relation` returns None
    for a relation that does not exist, which `_relation_column_names` already
    turns into an empty list. This is the spelling for it, so the question a
    model is actually asking ("is this source here?") reads as one call.

    `probe_column` is the column the model tests membership of — any column the
    relation is guaranteed to have when it exists. It exists only so the
    parse-time branch (no connection) also answers "yes", which is what lets
    `dbt parse` and `dbt docs generate` see the complete model.
#}
{% macro raw_relation_exists(schema_name, table_name, probe_column) -%}
    {{- return(relation_exists(schema_name, table_name, probe_column)) -}}
{%- endmacro %}


{#-
    Does this relation exist on THIS slot, in the named schema?

    Thin alias kept for the ~half-dozen call sites in models/staging that ask the
    question about a `raw_*` landzone table, where the name is the reassurance that
    the probe and the `source()` it guards name the same thing.

    A test gating its own staging joins should call THIS name instead: a slot can
    hold `raw_pos.transaction_items` and still have no
    `staging.stg_pos_transaction_items`, because the staging layer is built by the
    DAG rather than by the raw load. Measured on CT106 — the raw table is there
    with 5,260,060 rows, while a bare `dbt test --select <test>` fails with
    `relation "staging.stg_pos_transaction_items" does not exist`.
#}
{% macro relation_exists(schema_name, table_name, probe_column) -%}
    {%- if probe_column in _relation_column_names(schema_name, table_name, [probe_column]) -%}
        {{- return(true) -}}
    {%- else -%}
        {{- return(false) -}}
    {%- endif -%}
{%- endmacro %}


{#-
    `pos.products.reference_price`, the everyday shelf price the demand curve
    pivots on.

    Present  -> coalesce(nullif(reference_price, 0), current_price)
    Absent   -> current_price

    The route COALESCEs the column to `current_price`, so it is non-null
    whenever the column exists; `nullif(..., 0)` defends against a zero shelf
    price, and the fallback covers a present-but-null value. A pre-t_08deeddf
    product has no reference price at all, so "same as the current price" is the
    correct reading, not a guess.
#}
{% macro pos_reference_price(alias='s') -%}
    {%- if 'reference_price' in _relation_column_names('raw_pos', 'products') -%}
        coalesce(nullif({{ alias }}.reference_price::numeric, 0),
                 {{ alias }}.current_price::numeric)
    {%- else -%}
        {{ alias }}.current_price::numeric
    {%- endif -%}
{%- endmacro %}


{#
    Does `inv.stockout_events` carry the LINE-grain parent columns added by verisim
    t_09e8b318 (`pos_transaction_item_id` / `online_order_item_id`)?

    Present -> stg_inv_stockout_events projects them, and the per-line tests can
               join a primary key instead of a non-key (transaction, product) pair.
    Absent  -> every such column is emitted as a typed NULL, and the per-line
               assertions degrade to "nothing to assert" rather than failing.

    WHY A PROBE AND NOT JUST A PLAIN SELECT. stg_inv_stockout_events projects an
    EXPLICIT column list (the raw landzone is built from the API JSON payload, so
    `select *` would drag in the `_sdc_*` bookkeeping columns), which means a new
    source column is dropped SILENTLY: the model compiles, builds, and passes every
    existing test while never delivering the column. Postgres is not asked to parse
    a name it has never seen, so there is no error to catch — the only thing that
    can stop it is a compile-time decision about whether the column exists.

    This is the same trade macros/pos_reference_price already makes for
    `pos.products.reference_price`, on the same grounds: `schema.sql` reaches a fresh
    bootstrap only, so a slot can be days away from the ADD COLUMN, and a hard
    reference would red the WHOLE staging layer (one invocation builds it) over a
    column this slot's source has not been reconciled with yet.

    parse_time_columns lists the NEW shape, so `dbt parse` / `dbt docs generate`
    (which parse with no connection) see the complete post-t_09e8b318 model.
#}
{% macro stockout_line_parents_present() -%}
    {%- set cols = _relation_column_names('raw_inv', 'stockout_events',
                                           ['stockout_id', 'pos_transaction_item_id',
                                            'online_order_item_id']) -%}
    {%- if 'pos_transaction_item_id' in cols and 'online_order_item_id' in cols -%}
        {{- return(true) -}}
    {%- else -%}
        {{- return(false) -}}
    {%- endif -%}
{%- endmacro %}


{#
    `pos.products.price_elasticity`, this SKU's own slope in

        weight = (paid / reference_price) ** price_elasticity

    NULL from the API means a pre-migration row, i.e. "use the configured
    default". The API does not surface `pricing.default_price_elasticity`, so
    -0.5 (verisim's own default) is applied here as the documented fallback. If
    verisim ever moves that default, this constant moves with it.
#}
{% macro pos_price_elasticity(alias='s') -%}
    {%- if 'price_elasticity' in _relation_column_names('raw_pos', 'products') -%}
        coalesce({{ alias }}.price_elasticity::numeric, {{ pos_default_elasticity() }})
    {%- else -%}
        {{ pos_default_elasticity() }}::numeric
    {%- endif -%}
{%- endmacro %}


{#- Verisim's `pricing.default_price_elasticity`. Named so the one place that -#}
{#- hardcodes it is greppable from either side of the cross-repo contract.   -#}
{% macro pos_default_elasticity() -%}
    {{- return('-0.5') -}}
{%- endmacro %}
