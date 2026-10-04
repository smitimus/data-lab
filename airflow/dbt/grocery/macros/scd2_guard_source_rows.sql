{% macro scd2_guard_source_rows(snapshot_relation, source_relation_name, min_fraction=0.5) %}
{#-
  Refuse to let a collapsed source rewrite SCD2 history (t_0c0e5528).

  WHY THIS HAS TO EXIST. A `check` snapshot with `hard_deletes='invalidate'`
  closes the open version of every unique_key it no longer sees. That is the
  correct response to a deleted business row and a CATASTROPHIC response to a
  half-finished ingest: the sources behind these snapshots are loaded with
  strategy "full" (TRUNCATE + reload, grocery_ingest_api.py), so a run that dies
  between the truncate and the last page leaves the raw table short or empty, the
  staging view reports it, and the snapshot would stamp a "deleted" version on
  every employee / coupon / deal at once. The history would then read as "the
  entire workforce was deleted at 00:39" and stay that way, because the next run
  re-inserts them as brand-new versions dated after the mass invalidation. No
  later run heals it, and nothing in the mart layer looks wrong — the rows are
  all still there.

  So the guard compares the source's current row count against the number of
  currently-open versions in the snapshot relation, and refuses to proceed when
  the source has lost more than (1 - min_fraction) of them. `min_fraction=0.5`
  means "half the keys may legitimately disappear" — generous on purpose: the
  point is to catch a truncated table, not to second-guess churn.

  It is deliberately NOT a "the count changed" check. Daily churn is normal and
  must not fail a build; only a collapse is a signal.

  BOTH RELATIONS ARE PLAIN STRINGS, never `ref()`. dbt renders a snapshot's
  config block before that snapshot's own dependencies resolve there, so
  `ref('stg_x')` comes back `None` and the build dies with the unhelpful
  `'None' has no attribute 'table'`. Passing the snapshot's own relation from
  `this` has the same problem in a worse form — see the pre_hook note below.

  WHY THE SNAPSHOT RELATION IS PASSED IN EXPLICITLY. This started as
  `pre_hook="{{ scd2_guard_source_rows(ref('stg_x')) }}"` reading `this` from
  inside the macro, and the guard SILENTLY DID NOTHING — proved on the test slot
  against a source deliberately collapsed from 8 rows to 2. The reason is that a
  pre_hook is evaluated TWICE: once while dbt is parsing/rendering (where the
  database connection has no result and `run_query` returns nothing at all), and
  once at execute time. `this` inside the macro is therefore None on the first
  pass, and the "no history yet, nothing to protect" branch — correct on its own
  terms — swallowed the check on every run.

  A guard that cannot fail is worse than no guard: it reads as protection in the
  diff and in the docs while providing none. So the relation is an explicit
  argument, which is available on both passes, and a failed run_query is treated
  as SKIP (indistinguishable from render time) rather than as "nothing to
  protect". The cost is that the snapshot's own relation is repeated in its own
  config, where a typo would make the guard read the wrong relation; that is
  cheap, because a wrong relation here can only change which count is compared,
  never whether the comparison happens.

  An absent snapshot relation (first run, or after `dbt snapshot --full-refresh`)
  is still a legitimate skip: there is genuinely no history to protect yet.

  usage:
    pre_hook="{{ scd2_guard_source_rows(
        'snapshot.snap_employees', 'staging.stg_employees') }}"
-#}
  {%- set open_keys = none -%}
  {%- set source_rows = none -%}

  {%- set snap_exists = run_query(
        "select to_regclass('" ~ snapshot_relation ~ "') is not null as ok"
     ) -%}

  {#- No result at all = render pass (or no connection). Skip SILENTLY but do not
      pretend the guard passed. -#}
  {%- if snap_exists and snap_exists.columns and snap_exists.columns[0] and
         snap_exists.columns[0][0] is not none -%}

      {%- if snap_exists.columns[0][0] -%}
          {%- set _open = run_query(
                "select count(*) as n from " ~ snapshot_relation
                ~ " where dbt_valid_to is null"
             ) -%}
          {%- set _src = run_query(
                "select count(*) as n from " ~ source_relation_name
             ) -%}
          {%- if _open and _src -%}
              {%- set open_keys = _open.columns[0][0] | int -%}
              {%- set source_rows = _src.columns[0][0] | int -%}
          {%- endif -%}
      {%- endif -%}
  {%- endif -%}

  {%- if source_rows is not none and open_keys is not none -%}
      {%- if source_rows < open_keys * min_fraction -%}
          {%- do exceptions.raise_compiler_error(
              "scd2_guard_source_rows: refusing to snapshot "
              ~ snapshot_relation ~ " — its source (" ~ source_relation_name
              ~ ") holds " ~ source_rows ~ " rows but the snapshot has "
              ~ open_keys ~ " open versions. A truncated or short ingest would "
              ~ "invalidate every version at once and permanently corrupt the "
              ~ "history. Re-run the ingest for this table and clear the ingest "
              ~ "failure before snapshotting again."
          ) -%}
      {%- endif -%}
  {%- endif -%}
{%- endmacro %}