# AGENTS.md — dbt Grocery Project

dbt project at `airflow/dbt/grocery/`. 34 staging models, 44 mart models, 22 custom tests.

## Structure

```
grocery/
├── dbt_project.yml          # Project config (profile: grocery)
├── packages.yml             # Dependencies: dbt_expectations >=0.10.0
├── models/
│   ├── sources.yml          # 9 raw schemas (raw_hr, raw_pos, raw_timeclock, ...)
│   ├── staging/             # 34 views + staging.yml (1:1 with source tables)
│   │   ├── stg_*.sql        # One view per source table
│   │   └── staging.yml      # Column tests + dbt_expectations data tests
│   └── marts/               # 44 tables + marts.yml
│       ├── mart_*.sql       # Domain-aggregated tables
│       └── marts.yml        # Column tests + grain documentation
├── snapshots/               # 3 SCD2 tables + snapshots.yml (t_0c0e5528)
│   ├── snap_*.sql           # {% snapshot %} blocks, built by `dbt snapshot`
│   └── snapshots.yml        # Descriptions + grain (grain MUST be documented)
├── tests/                   # 22 custom assert_* tests (data quality)
├── macros/                  # 3 custom macros
└── target/                  # Build artifacts (gitignored)
```

## Where to Look

| Task | Location | Notes |
|------|----------|-------|
| Add a new staging model | `models/staging/stg_<schema>_<table>.sql` | Follow `with source as (select * from {{ source('raw_<schema>', '<table>') }})` pattern |
| Add a new mart model | `models/marts/mart_<name>.sql` | Document grain in marts.yml comment |
| Add source table | `models/sources.yml` | Add to correct `raw_<schema>` source block |
| Add column test | `staging.yml` or `marts.yml` | Use `dbt_expectations` for data tests |
| Add custom data quality test | `tests/assert_<name>.sql` | Returns rows on failure |
| Change materialization | `dbt_project.yml` under `models.grocery` | staging=view, marts=table |

## Conventions

### Naming
- Staging: `stg_<schema>_<table>` — matches source table name exactly
- Marts: `mart_<domain>_<description>` — grain documented in YAML comment
- Tests: `assert_<check_description>` — custom tests only; built-in tests go in YAML

### Staging Model Pattern
Every staging model follows this exact shape:
```sql
with source as (
    select * from {{ source('raw_<schema>', '<table>') }}
),
renamed as (
    select
        -- column renames, type casts, derived columns
    from source
)
select * from renamed
```

### Materialization
- **Staging**: views (no storage cost, always fresh)
- **Marts**: tables (refreshed on each `dbt run --select marts`)
- **Snapshots**: tables in the `snapshot` schema, updated IN PLACE (never truncated)

### Snapshots (t_0c0e5528)
`dbt snapshot` is a DIFFERENT dbt command from `dbt run` — `dbt run` never
builds a snapshot, and no `--select` path selector reaches one. The
`grocery_dbt` DAG has a dedicated `run_snapshots` task for this reason; without
it the history freezes at whatever a manual run first captured.

- **Use `strategy='check'`, not `'updated_at'`**, for any source loaded with
  strategy "full" (TRUNCATE + reload). `_sdc_extracted_at` moves for EVERY row on
  every load (measured: 1 distinct stamp across all 145 employees), so
  `updated_at` would append a full duplicate generation of the table per run and
  record only "a load happened". Track the business attributes in `check_cols`.
- **Track the SLOW attribute.** `snap_pos_loyalty_members` tracks `tier` only:
  `points_balance` moves on every earning event (~7.65 ledger rows per member in
  12 days), so tracking it would append ~500k versions/day for a number the
  ledger already reproduces exactly.
- **Put the source relation in `pre_hook` as a STRING, not `ref()`.** dbt renders
  the config block before the snapshot's own deps resolve there, so
  `ref('stg_x')` comes back `None` and the build dies with the unhelpful
  `'None' has no attribute 'table'`.
- **`hard_deletes='invalidate'` needs the truncation guard.** A short or empty
  load would invalidate every version at once and permanently. `macros/
  scd2_guard_source_rows.sql` refuses that; it is wired as the `pre_hook` on
  every snapshot here and should stay wired.
- **Point-in-time joins MUST use the half-open interval**
  `[dbt_valid_from, dbt_valid_to)` — i.e. `dbt_valid_from <= <date> and
  (<date> < dbt_valid_to or dbt_valid_to is null)`. Windows legitimately abut,
  so `between()` (which is inclusive on both ends) double-matches the boundary
  day. Do NOT cast `dbt_valid_from` to a date: that makes the boundary day
  belong to BOTH versions.

### Testing
- **Schema tests** in YAML: `unique`, `not_null`, `relationships`, `accepted_values`
- **Data tests** in YAML: `dbt_expectations` macros (row counts, value ranges, set membership)
- **Custom tests** in `tests/`: `assert_*` SQL that returns rows on failure
- **Severity is TIERED per test** (t_03a3b9fd): default `error` in
  `dbt_project.yml` — a failing test FAILS the DAG run. Critical tier
  (balance checks, FK relationships, e2e propagation) inherits the default.
  Soft tier (range/value-set expectations, known-failing upstream edges)
  opts out with per-test `config: severity: warn` + a comment naming the
  reason and count of known failures.
- **Cross-layer tests carry `tags=['post_marts']`** (e2e 2026-09-06): any
  `tests/*.sql` that `ref()`s a mart model must be tagged — `dbt_test_staging`
  excludes the tag, `dbt_test_marts` selects `marts tag:post_marts`. Without
  it the staging test task races the mart rebuild and fails on stale tables
  after a fresh reseed.
- **Freshness**: `warn_after: 24h`, `error_after: 48h` — freshness errors
  also block the `grocery_dbt` DAG now (`|| true` removed).

### Freshness
All 9 sources have freshness configured: `warn_after: 24h`, `error_after: 48h`. Tracked via `_sdc_extracted_at::timestamp`.

## Anti-PATTERNS

- **Don't** use `ref()` on raw tables — always go through `source()` in staging
- **Don't** materialize staging as tables — they're views by design
- **Don't** put a snapshot in `staging` or `mart`. Both schemas are documented as
  rebuilt-from-scratch; a snapshot is updated IN PLACE and must never be
  truncated. It belongs in `snapshot`, which `dbt_project.yml` now declares.
- **Don't** snapshot on `updated_at` from a source with no business timestamp —
  see the Snapshots section above for why that is a daily full-table duplication.
- **Don't** neuter the gate: no global `+severity: warn`, no `|| true` on DAG test tasks, no re-adding either. New tests are `error` by default; only demote to `warn` with a comment explaining the known-failure reason (tiered gating, t_03a3b9fd).
- **Don't** add `dbt_packages/` or `target/` to git — they're gitignored
- **Don't** use `execute_values` in dbt — use Jinja loops or `unnest` for bulk inserts
