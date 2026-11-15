# Retention policy

Decided 2026-11-15 (kanban `t_bfeb43d3`, from the space half of
`data-tests/AUDIT-2026-11-15.md`). Implemented by `airflow/dags/grocery_retention.py`
and `airflow/dags/tools/apply_retention.py`.

**The one-line rule: the raw layer is the only layer retention touches, and it keeps
30 days.** Everything else either has no storage of its own or is derived from raw and
inherits that window by construction.

## Windows

| layer | materialisation | kept | who enforces it |
|---|---|---|---|
| `raw_*` (41 tables, of which 26 are dated facts) | dlt-landed tables | **30 days** (business date) | `grocery_retention` DAG — deletes |
| `staging` (41 views) | view | n/a — no storage | nothing to enforce |
| `intermediate` (9 tables) | table, rebuilt every `dbt run` | **inherits raw** (30 days) | implicit: the build is bounded by raw |
| `mart` (47 tables) | table, rebuilt every `dbt run` | **all history the raw layer still holds** | implicit |
| `snapshot` (3 SCD2 tables) | table, `dbt snapshot`, append-only | **forever** (tens of MB) | nothing — see below |
| verisim source DB (9 schemas, mirrors the EDW) | source of truth for ingest | **≥ the generator's window + 1** (`min_source_retention_days`, 31 today) | `--target source --apply --allow-source-delete`; the tool refuses below the published minimum — see below |

The window is operational, not hard-coded: Airflow Variable
`grocery_retention_raw_days` (default `30`, read by the DAG on every run).

### What actually bounds raw today (measured 2026-11-15)

The ingest decides which raw tables can grow, and the answer is not "none of them":

* `"full"` (21 of 41 in `grocery_ingest_api.TABLE_CONFIGS`) — the table is rebuilt
  from the source on every pipeline run, so it is bounded by the ingest's as-of
  window. Measured on test right after the 13:00 ET run: `min(transaction_dt)` in
  `raw_pos.transactions` was `2026-10-16 14:00`, exactly 30 days back.
* `"incremental"` (20 of 41) — fetched forward from a watermark and **never
  truncated**. These grow forever, and they are the entire reason this policy
  exists. **All 20 are in the registry** (`raw_pos.transactions`,
  `transaction_items`, `returns`, `return_items`, `price_history`,
  `loyalty_point_transactions`, `raw_online.orders`/`order_items`/`order_events`,
  `raw_timeclock.events`, `raw_inv.receipts`/`receipt_items`/`shrinkage_events`/
  `stockout_events`/`sku_demand_daily`/`short_ship_events`/`supplier_credit_memos`/
  `dsd_deliveries`/`dsd_delivery_items`, `raw_pricing.ad_items`).
  The `"full"` relations are listed too — deleting there is a cheap no-op that keeps
  one rule for the whole layer rather than a list that has to track the ingest's
  strategies.
* A slot whose pipeline has stopped running keeps whatever the last successful
  `"full"` load left, forever — dev/106 had 162 failed DAG runs in the two days
  before the audit, which is how a raw table can hold a September burst that the
  ingest would otherwise have truncated.

So "the EDW only grows" is precisely true for the incremental half (and for a slot
that is red), and that half is what retention covers.

## Why the raw layer is the only lever

* **`intermediate` and `mart` are `+materialized: table` and rebuilt from raw on
  every run.** Deleting a row there is a no-op that costs a full rebuild: the next
  `dbt run` re-creates it from the raw rows the policy has already kept. Their
  effective window is therefore *the raw window*, and a second delete task would be
  a second place for the policy to disagree with itself.
* **`dbt --full-refresh` is not retention.** It re-materialises the current window of
  what raw holds; it has never removed a row. That is the whole reason this policy
  needed a delete-by-date task of its own.
* **`staging` is views** — no storage to reclaim.
* **`snapshot` is append-only SCD2** (3 tables, tens of MB). It is the only place a
  *past* version of a dimension survives a rebuild, so deleting from it destroys
  history that cannot be reconstructed; the reclaim would be negligible anyway.

### What is explicitly never deleted

Dimension / current-state tables are not in the registry and must never be added
(guarded by `airflow/dags/tests/test_retention_registry.py`): `raw_pos.products`,
`departments`, `coupons`, `combo_deals`, `customers`, `loyalty_members`,
`raw_inv.products`, `suppliers`, `stock_levels`, `supplier_delivery_schedules`,
`raw_hr.employees`, `locations`, `raw_transport.trucks`.

They hold the *current* value of a thing, not an event. Aging one out deletes the
entity, and every fact that joins to it loses its dimension — and their `created_at`
is when the entity was created, not when anything happened, so a date cutoff over it
is meaningless.

## Why 30 days

Measured in the audit: the EDW grows ~40 MB/day at the current generator rate
(test: 1.97 GB over 52 days), but a *backfill burst* is what actually fills a disk —
September ran at 28.5 POS transactions per tick instead of 1.1 and put ~75 % of
dev's 15 GB in ten days.

* 30 days of raw + intermediate is ~1.2 GB on test's measured rate. A repeat of the
  September burst then costs ~1/5 of what it did, which is the difference between
  "dev has 8 GB free and a week of runway" and a slot that recovers on its own.
* The reporting history lives in the marts. `mart_*` aggregates stay as long as the
  raw window lets the build reach back, and the aggregate tables are small (148 MB
  for the whole mart layer on dev against 15 GB of EDW), so the business-facing
  question — "what did we sell last quarter" — is answered by extending *this
  window*, not by keeping raw detail.
* 30 days is also comfortably longer than anything that reads recent raw: the ingest
  watermark is forward-only, `dbt source freshness` warns at 24 h / errors at 48 h,
  and the e2e assertions compare the last few days.

If a longer raw history is ever needed, raising the Variable is the only change —
but measure first: raw at 90 days returns a burst's worth of space to the disk.

## Verification (how to know it worked)

`ops.retention_runs` is the audit trail — one row per relation per run, written from
the delete's **actual** `rowcount`, not from the plan:

```sql
select recorded_at, run_id, relation, window_days, rows_planned, rows_deleted
  from ops.retention_runs
 order by recorded_at desc, relation;
```

The DAG's `verify` task re-counts every relation against the same cutoff and fails if
anything older survives, so a green run is a claim about the data, not about the
delete statement returning without error.

## The verisim source DB — enabled, and ordered by the generator's contract

The source DB mirrors the EDW (same schemas minus the `raw_` prefix, same column
names — verified on test 2026-11-15) and grows the same way: 5.0 GB on dev, 630 MB on
test. The tool supports it (`--target source`), and the DAG reports the window against
it on every run.

It was **dry-run only** until 2026-11-15, for a reason that is not conservatism: the
generator's own backfill writes that history. A retention delete there can be undone by
the next backfill, and — the worse direction — a delete that races an in-flight backfill
can leave the source and the EDW disagreeing about a day that both describe.

**Both of those are now closed on the generator side (verisim t_6bd8199e).** The
generator has a configured **backfill window** — `generator.backfill_window_days`
(env `VERISIM_BACKFILL_WINDOW_DAYS`, default **30**) — and it enforces it at every
writer: the boot gap scan is bounded by it (it used to start at `min(transaction_dt)`,
i.e. it widened with whatever history was on disk), `run_backfill` clamps a requested
range to it, and the API clamps `backfill_start` to it *before* a forced clear. A day
below that floor is never written, so a delete below it is permanent.

It publishes the ordering into the source DB, so neither side restates the other's
window:

```sql
-- in the verisim source DB, written by the running generator on boot and whenever
-- the values change (the floor moves at midnight)
SELECT * FROM control.generator_contract;
  contract_version          | 1
  backfill_window_days      | 30
  backfill_floor_date       | 2026-10-16      -- today - window
  min_source_retention_days | 31              -- window + 1
```

**`--days` for `--target source` must be ≥ `min_source_retention_days`.** It is
window **+ 1**, not window, because a retention window is a cutoff *instant*
(`now() - N days`) while the generator's floor is a *date* (midnight): equal windows
delete the morning of the one day the generator still considers writable, which is the
race above. `apply_retention.py --target source --apply --allow-source-delete` reads
that row and **refuses** a smaller window, naming both numbers; an unreadable contract
(slot whose generator predates this, or has not booted) is also a refusal — the safe
direction is not deleting from a source whose writer cannot be bounded.

Turning it on, and the one run that proved it:

```bash
# report the contract + what would go (every night, from the DAG's report_source_window)
docker exec airflow-worker sh -c 'VERISIM_SOURCE_DSN=postgresql://verisim:...@verisim-grocery:5432/grocery \
  python /opt/airflow/dags/tools/apply_retention.py --target source --dry-run --days 31'

# delete
docker exec airflow-worker sh -c '... --target source --apply --allow-source-delete --days 31'

# prove it: nothing older than the cutoff survives
docker exec airflow-worker sh -c '... --target source --verify --days 31'
```

`--days 30` is refused on a generator with the default window; the two variables are
deliberately separate (`grocery_retention_raw_days` for the EDW, 30; the source run
takes an explicit ≥ 31) because the EDW has no writer to race and the source does.

The audit rows are distinguishable: `target='source'` versus `target='edw'` in
`ops.retention_runs`. `target='source'` rows land in the **source** DB's own `ops`
schema, because the run connects with the source DSN (the EDW's table is untouched by a
source run), so read them with the source credential:

```bash
docker exec verisim-grocery psql -U verisim -d grocery -c \
  "select target, relation, window_days, rows_deleted, recorded_at
     from ops.retention_runs order by recorded_at desc limit 5"
```

### The source is a CONSTRAINED schema, and the EDW is not

Two things about `--target source` that the EDW half does not have, both found by
running it for the first time (2026-11-15):

* **The source has real column types.** Every raw column is text (dlt lands the API's
  JSON as text), so the EDW statements guard their date cast behind a regex. Applied to
  the source's `timestamptz` that is `operator does not exist: timestamp with time
  zone ~ unknown` — the first dry run died on every relation. `date_expr(typed=True)`
  is that switch.
* **The source has foreign keys**, so a date-cutoff delete is not enough:
  * five child tables have no business date at all on the source side
    (`pos.transaction_items`, `pos.return_items`, `online.order_items`,
    `inv.receipt_items`, `inv.dsd_delivery_items`) — the EDW's flattened payload gives
    them their parent's date; they age by parent (`SOURCE_OVERRIDES`);
  * the delete ORDER comes from the catalog (`apply_source_graph`), children first —
    the registry's EDW order put `pos.transaction_items` before `pos.return_items` and
    hit `ForeignKeyViolation` on the very first delete;
  * a parent is deleted only when **no child row still references it**
    (`blocking_children_sql`). A return can be dated up to 21 days after the sale it
    refunds, so a parent whose child is still inside the window is kept; the next run
    takes it once the child ages out. `plan`, `apply` and `--verify` all use the
    predicate, so "clean" means "nothing this policy may delete is left", and a run
    converges instead of leaking.

  Measured on test/107 2026-11-15, window 31: 549,036 candidate rows, **538,178
  deleted**, 10,858 kept because a child inside the window still references them
  (`pos.transactions` 44,522 of 48,873; `pos.transaction_items` 241,621 of 247,967).
  Every relation's `rows_deleted` matched the table's own before/after row delta with
  the generator paused.

`--target source` also refuses, before anything is deleted, when the registry names a
column the source does not have, or when the FK graph has a cycle — both were silent
tracebacks before this.

## Load time is not event time (the trap this policy has already hit)

On a raw table, **`created_at` is the load time, not the time anything happened.**
dlt lands the API's rows and a full-refresh rewrites the table, so `created_at` is
when the row was *written*: measured on test 2026-11-15, `min(created_at)` was
`2026-10-25` on every raw table while the same tables' business dates reached back to
`2026-09-25`. A retention rule keyed on `created_at` therefore deletes nothing, ever,
and reports success — the worst shape a retention rule can take.

Two registry entries were caught by the first dry run for exactly this reason
(`raw_fulfillment.orders` and `raw_pos.loyalty_point_transactions`) and now age on
`started_at` and on their parent transaction respectively.
`test_retention_registry.py` refuses any entry that dates on `created_at`, so it
cannot come back. When adding a table: use a column that is an *event* time
(`*_dt`, `*_date`, `started_at`, `changed_at`, `event_dt`), not a load timestamp.

## Operating notes

* The DAG runs daily at **05:00 UTC** (00:00 ET — Airflow's cron is UTC here, see
  `airflow/README.md`), after the 00:00 UTC pipeline run and clear of the 06:00 one,
  `max_active_runs=1` (retention is a writer).
* `--max-rows` (default 5,000,000) refuses a plan larger than it: a window typo that
  would take a whole table is a failure, not a delete. `--days 0` is refused outright.
* Dry-run any change to the registry first:
  `docker exec airflow-worker python /opt/airflow/dags/tools/apply_retention.py --profiles-dir /opt/airflow/dbt --dry-run --days 30`
* Adding a table to the registry is a policy change: it needs a `date_col` that is
  genuinely a business event time, the relation must be a fact table, and it must
  come before its parent in the list (children first).
