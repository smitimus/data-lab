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
-- WHY EVERY RUN WRITES ONE ROW PER SOURCE: A COMPLETE SNAPSHOT. An earlier
-- draft of this model recorded a source only when its `max_loaded_at` moved
-- (a change-log rather than a snapshot). Measured in the CI fixture on
-- 2026-12-15: after one source's relation was dropped, the next incremental
-- run wrote ONE new row — the changed source — so the newest `observed_at`
-- held 1 of 35 sources. That breaks both consumers of "the latest
-- observation": `assert_source_freshness_covers_declared_sources` fails for
-- the other 34 as un-reported, and the dashboard's "now" panels (filtered on
-- `observed_at = max(observed_at)`) silently show only the subset that
-- happened to change. Partial change is the NORMAL case, not an edge: on
-- main's ingest config many raw tables are loaded incrementally, so their
-- stamp does not move in every cycle. So the model appends a full snapshot of
-- every measured source on every run: `observed_at = max(observed_at)` is a
-- complete picture of the pipeline, and "was it ever stale?" is still read
-- off the history. Cost is 35 narrow rows per run, against ~1.0M buffers of
-- scanning the run already pays for (below).
--
-- `incremental_strategy='append'` does not dedupe on `unique_key`; every run
-- appends its 35 rows and `observation_key` (source, table, observed_at) is
-- unique per run by construction — asserted by the singular test, not by a
-- comment.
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
      state was observed. Every run records every measured source once, so
      this key is unique per run; the singular coverage test asserts that.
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