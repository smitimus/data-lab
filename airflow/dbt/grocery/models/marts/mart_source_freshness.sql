{{ config(
    materialized='incremental',
    incremental_strategy='append',
    unique_key='observation_key',
) }}

-- Source freshness, observed over time (t_ff8b1f28).
--
-- `dbt source freshness` computes exactly this and writes nothing durable: it
-- prints pass/warn/error to stdout for the DAG log and exits. `grocery_freshness`
-- runs it every 6h and `grocery_dbt` runs it again before the transforms (with
-- `|| true`, so a stale source never blocks a build), and neither leaves a row
-- anywhere a human can look. This model is that missing table: the same
-- measurement, one row per source table per run, kept.
--
-- WHAT IS MEASURED. `max(<loaded_at_field>)` per source table, which is the
-- same aggregate `dbt source freshness` takes as that table's "loaded at". It
-- is the MAXIMUM over the table, not a single row's value, and that is the
-- whole point: these sources are loaded with strategy "full" (TRUNCATE + reload,
-- grocery_ingest_api.py), so every row of a loaded table shares the load's
-- stamp and the max IS the load instant. It is still a max rather than an
-- arbitrary row because a future append-style load would mix stamps within one
-- table, and max() would then mean "most recent row" instead of "most recent
-- load" — the right answer for freshness either way. Measured on CT107
-- 2026-10-04: raw_pos.transactions carries 49 distinct `_sdc_extracted_at`
-- values, so within-table spread is real here, not hypothetical.
--
-- WHY `age_hours` IS COMPUTED IN SQL AND NOT AT READ TIME. It is measured
-- against `observed_at`, the instant this model ran, so a row's age is frozen
-- at the moment of observation. Recomputing age as `now() - max_loaded_at`
-- would make every historical row silently re-age: the table would claim the
-- data was 3 hours old when the observation was made 30 hours ago, and the
-- "was it ever stale?" question this table exists to answer could never be
-- read off it. `observed_at` is dbt's `{{ this }}`-independent run clock,
-- taken from the manifest's `run_started_at` (see freshness_observation_now),
-- so it is the start of the run, not a per-row now().
--
-- WHY THE STATUS COLUMNS ARE ENUMERATED, NOT COMPARED IN SQL. `is_fresh`,
-- `is_warn` and `is_error` are three booleans over the declared thresholds,
-- each independently true-able, because that is the shape a dashboard can
-- filter and a test can assert on. A single `status` string would be more
-- readable in a table but would force every consumer to parse prose; the
-- precedence (error > warn > fresh) is stated in the properties YAML rather
-- than baked into a CASE that a reader has to reverse.
--
-- WHY A ROW IS WRITTEN ONLY WHEN THE MEASUREMENT MOVED. `observed_at` alone
-- would append 32 rows every run — 128/day, 47k/year — and 31 of every 32
-- would be byte-identical repeats of the previous observation of the same
-- table, because the underlying data has not changed. The filter keeps a row
-- when `max_loaded_at` differs from the last value recorded for that table,
-- which is what makes the table a history of CHANGES in freshness rather than
-- a log of runs. A source that goes stale and stays stale contributes one row
-- (the observation that caught it); a source that recovers contributes one
-- more. This is also why the run clock is not simply `now()` per row: it is
-- the instant of the run that made the observation, so two observations of
-- the same unchanged table never both land.
--
-- THE DEDUPE IS NOT dbt's `unique_key`. `incremental_strategy='append'` does
-- not deduplicate on `unique_key` — verified on CT107 by running an
-- incremental append model twice and finding the second run's row present
-- only because the model's own `where not exists` filtered it. So the
-- "have I already recorded this value?" question is answered by the model's
-- own `where`, keyed on `max_loaded_at`, and `unique_key` is declared only to
-- document the grain. Losing that distinction is how a table silently doubles
-- its own history, so the gate on it is a test, not a comment.
--
-- SCAN COST, MEASURED NOT GUESSED. One `max()` per source table is a full
-- sequential scan of that table: all 32 branches together read ~1.0M buffers
-- and take ~57s on CT107 (the largest single branch, raw_pos.transaction_items
-- at 2.2M rows, is 14.2s / 300k buffers on its own). There is no load ledger
-- to read instead — the EDW holds no ingest-log table (searched
-- information_schema for log/load/audit names: only business tables match) —
-- and no index on `_sdc_extracted_at` exists on any raw table, so `max()` is a
-- scan whether or not it looks like one. This is why the model is a scheduled
-- observation rather than a view: it costs what it costs once per run, and a
-- view would cost it on every dashboard render.

with source_scan as (

    {{ freshness_source_union() }}

),

-- The observation clock, read once for the whole run. `{{ this }}` is not used
-- for it and `now()` is deliberately not either: per-row now() would give
-- every row of one run a slightly different stamp, so "which of these rows
-- came from the same run?" stops being answerable.
observed as (

    select
        {{ freshness_observation_now() }} as observed_at

),

with_thresholds as (

    select
        s.source_name,
        s.table_name,
        s.source_schema,
        s.max_loaded_at,
        s.relation_available,
        o.observed_at,
        s.warn_after_hours,
        s.error_after_hours,
        {#- A NULL max_loaded_at means either the table is EMPTY (or every
            stamp is NULL) or the relation is ABSENT from this slot. That is the
            worst state, not the best: `now() - NULL` is NULL, and a naive age
            comparison would read NULL as "not stale" and report it as fresh
            forever. It is counted as elapsed = error_after + 1 so it lands in
            `is_error`, and `relation_available` + `has_loaded_data` are the two
            flags that tell the three cases apart:
              available=true,  has_loaded_data=true  -> loaded, judged on age
              available=true,  has_loaded_data=false -> present but empty
              available=false                      -> absent from this slot
            All three are errors, and only the flags distinguish them. -#}
        (case
            when s.max_loaded_at is null
                then (s.error_after_hours + 1)
            else extract(epoch from (o.observed_at - s.max_loaded_at)) / 3600.0
        end)::numeric(12, 3) as age_hours,
        (s.max_loaded_at is not null) as has_loaded_data
    from source_scan s
    cross join observed o

)

select
    {#
      The grain, stated as a value so it is visible in the data rather than
      only in prose: one source table's identity plus the instant its loading
      state was observed. Two runs that observe the same unchanged table
      produce the SAME key, which is exactly the property the incremental
      filter relies on.
    #}
    source_name || '.' || table_name || '@' || observed_at::timestamp(0)::text as observation_key,
    observed_at,
    source_name,
    table_name,
    source_schema,
    max_loaded_at,
    relation_available,
    age_hours,
    has_loaded_data,
    warn_after_hours,
    error_after_hours,
    {#
      Three independent booleans, each `not null`-able-safe: a NULL threshold
      (a source declared with no warn_after/error_after) yields NULL rather
      than a false "fresh", so an unconfigured source is visibly unconfigured
      instead of quietly healthy. Every source that reaches this model declares
      both (the six raw_inv vendor relations with `freshness: null` are skipped
      by freshness_source_union — see its header), and the properties YAML
      asserts not_null on both thresholds. The NULL-safe arms stay as defence
      for a future source that declares only one of the two.
    #}
    case
        when warn_after_hours is null then null
        else age_hours <= warn_after_hours
    end as is_fresh,
    case
        when error_after_hours is null then null
        else age_hours <= error_after_hours
    end as is_within_error_threshold,
    case
        when error_after_hours is null or warn_after_hours is null then null
        else age_hours > error_after_hours
    end as is_error,
    {{ dbt.current_timestamp() }}::timestamp as loaded_into_mart_at
from with_thresholds
{% if is_incremental() %}{#-
    `relation_available` IS PART OF THE KEY, and it is not decoration. It closes
    a hole that only the absent state can open, because `max_loaded_at` alone
    cannot distinguish two different situations when both are NULL:

      prior row : max_loaded_at = NULL, relation_available = false  (absent)
      new  row  : max_loaded_at = NULL, relation_available = true   (PRESENT,
                  but no rows yet)

    `max_loaded_at is not distinct from` is TRUE for NULL against NULL, so a
    filter keyed on the stamp alone MATCHES those two and drops the new row. The
    mart then keeps reporting `relation_available = false` for a relation that
    is sitting right there — and it does so permanently, because every
    subsequent run produces the same NULL-vs-NULL match. That is the wrong
    direction for a health surface: the table asserts a source does not exist
    when it does.

    Measured on CT106 with a matched control, same scenario twice:
      filter keyed on max_loaded_at alone -> recovery SWALLOWED, still avail=false
      filter also keyed on the flag      -> recovery RECORDED, avail=true appears

    The scope matters and is narrower than "any recovery": absent ->
    present-WITH-DATA already survives the stamp-only key, because the new row's
    stamp is non-NULL and so does not match the prior NULL. Only the both-NULL
    transition is lost. Flagged here rather than left implicit because the fix
    looks redundant against that narrower reading.
-#}
where not exists (

    select 1
    from {{ this }} prior
    where prior.source_name = with_thresholds.source_name
      and prior.table_name = with_thresholds.table_name
      and prior.max_loaded_at is not distinct from with_thresholds.max_loaded_at
      and prior.relation_available is not distinct from
          with_thresholds.relation_available

)
{% endif %}