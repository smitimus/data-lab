# Retention policy

Decided 2026-11-15 (kanban `t_bfeb43d3`, from the space half of
`data-tests/AUDIT-2026-11-15.md`). Implemented by `airflow/dags/grocery_retention.py`
and `airflow/dags/tools/apply_retention.py`.

**The one-line rule: the raw layer is the only layer retention touches, and it keeps
32 days.** Everything else either has no storage of its own or is derived from raw and
inherits that window by construction.

## Windows

| layer | materialisation | kept | who enforces it |
|---|---|---|---|
| `raw_*` (41 tables, of which 26 are dated facts) | dlt-landed tables | **32 days** (business date) | `grocery_retention` DAG — deletes, children first, and holds a whole family while any row in it is still inside the window (§3c) |
| `staging` (41 views) | view | n/a — no storage | nothing to enforce |
| `intermediate` (9 tables) | table, rebuilt every `dbt run` | **inherits raw** (32 days) | implicit: the build is bounded by raw |
| `mart` (60 tables: 53 grocery — 52 `mart_*` models + `metricflow_time_spine` — plus 7 `mart_support_*`) | table, rebuilt every `dbt run` | **all history the raw layer still holds** | implicit |
| `snapshot` (3 SCD2 tables) | table, `dbt snapshot`, append-only | **forever** (tens of MB) | nothing — see below |
| verisim source DB (9 schemas, mirrors the EDW) | source of truth for ingest | **≥ the generator's window + 1** (`min_source_retention_days`, 31 today) | `--target source --apply --allow-source-delete`; the tool refuses below the published minimum — see below |

The window is operational, not hard-coded: Airflow Variable
`grocery_retention_raw_days` (default `32`, read by the DAG on every run), and
`grocery_retention_source_days` (default `31`) for the source DB.

**The two windows are ordered, and the order is the opposite of the obvious one**
(t_dcc91646). The EDW must keep MORE than the source, not less: the ingest can re-read
anything the source still holds (a backdating reach, a full reload, a DAG-param
window), so with EDW 30 against source 31 there is a band in which a child the source
still serves is older than the EDW cutoff while its parent is not — and the parent is
never re-read, so the orphan is permanent. `apply_retention.py` refuses an EDW
`--apply`/`--verify` below `min_source_retention_days + 1`, and the ingest floors every
window it builds at the same number (`grocery_ingest_api.RETENTION_FLOOR_DAYS`, one
knob, two consumers).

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
* **A freshly seeded slot is deeper than the window, so the FIRST run deletes.**
  Measured on test/107 after the 2026-11-15 wipe + cycle (t_010b12d5): the source
  seed came back with `pos.transactions` from 2026-10-02 (45 days) and
  `pos.price_history` from 2026-08-17 (91 days), so raw held the same depth and a
  `--dry-run --days 32` planned **40,381 rows across 29 relations**. The earlier
  measurement quoted above (exactly 30 days back, after the 13:00 run) was a
  *converged* slot: the ingest's as-of window is bounded by what the SOURCE holds,
  and a seed reaches further back than the steady-state backfill bound. Read this
  as "the window converges to the policy after one run, not that a fresh slot is
  already inside it" — the e2e's phase 6 depends on it (`e2e-testing/full-cycle.sh`).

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

## Why 32 days

Measured in the audit: the EDW grows ~40 MB/day at the current generator rate
(test: 1.97 GB over 52 days), but a *backfill burst* is what actually fills a disk —
September ran at 28.5 POS transactions per tick instead of 1.1 and put ~75 % of
dev's 15 GB in ten days.

* 32 days of raw + intermediate is ~1.2 GB on test's measured rate. A repeat of the
  September burst then costs ~1/5 of what it did, which is the difference between
  "dev has 8 GB free and a week of runway" and a slot that recovers on its own.
* The two extra days over the old 30 are not a rounding choice: they are the ordering
  constraint above (the EDW must keep at least the source's 31 plus one, so that a
  child the source can still serve is never older than the EDW cutoff). The space cost
  of 2 days at the measured rate is ~80 MB.
* The reporting history lives in the marts. `mart_*` aggregates stay as long as the
  raw window lets the build reach back, and the aggregate tables are small (148 MB
  for the whole mart layer on dev against 15 GB of EDW), so the business-facing
  question — "what did we sell last quarter" — is answered by extending *this
  window*, not by keeping raw detail.
* 32 days is also comfortably longer than anything that reads recent raw: the ingest
  watermark is forward-only, `dbt source freshness` warns at 24 h / errors at 48 h,
  and the e2e assertions compare the last few days.

If a longer raw history is ever needed, raising the Variable is the only change — and
raising it widens the ingest's floor with it, so the loader follows the policy rather
than the other way round. Measure first: raw at 90 days returns a burst's worth of
space to the disk.

## Where the two windows meet: the ingest's reconciliation (t_9c97de35)

Two layers with different windows cannot be compared whole-table, and they were: the
`verify_raw_vs_source` leaf of `grocery_ingest_api` compared raw against the source
table for table and called the difference a finding. It is arithmetic. On a healthy
test/107 (2026-11-16T01:00Z, Gitea `4b9d9bb`) that verdict fired on **10 of 41
tables** — `raw_pos.transactions` 143 keys "not at source", `raw_inv.stockout_events`
761, `raw_pos.transaction_items` 2,895 … — and every one of the 5,644 keys was dated
**at or below the source's own 31-day cutoff**. The source half has already deleted
that band; the raw half keeps 32 days; the source also holds a parent while an
in-window child still names it (`pos.transactions` reaches back to 2026-10-02 for that
reason). None of it was a straddle, and because that task is the DAG's only leaf, it
reded the nightly run on a slot with nothing wrong with it.

The comparison is now measured over **the span both layers are required to keep**, at
the source's own cutoff (`now() - <source days>`):

| shape | verdict |
|---|---|
| raw row **below** the source's cutoff, absent at the source | reported (`aged` column), never failed — this policy may have deleted it |
| raw row **inside** it, absent at the source | **fatal** — the real straddle; "a full reload, not a rerun" |
| raw row with **no usable date** | treated as inside it: never excused, because retention only explains dated rows |
| a relation with **no business date** (13 dimensions, `UNDATED_RELATIONS`) | whole-table comparison — neither layer ages them |
| in-window raw count **greater** than the in-window source count | **fatal** (the t_05b48b69 foreign-instance / blind-append case) |

The cutoff is read from POLICY, never from the data — the
`grocery_retention_source_days` Variable this DAG applies, and the
`min_source_retention_days` the source publishes in `control.generator_contract` —
and the **larger** of the two wins: a larger window means a smaller benign band, so
if either source of truth says the source must still hold a row, its absence is not
excused. `airflow/dags/tests/test_verify_raw_vs_source.py` sections 10–11 pin the rule
(the measured case replayed numerically, the inside-window key still fatal, a NULL
date not excused, and an end-to-end run on a dated relation against the live source).

**What this check cannot tell apart, deliberately.** A row that disappears at the
source INSIDE the retained window and a raw layer loaded from a different generation
are the same measurement: both leave a primary key raw holds that the source is
required to still be serving. The verdict is therefore fatal in both cases, and the
right question at that point is not "is this the guard's noise?" but "what deleted a
row inside the window?". The band BELOW the cutoff — where the answer legitimately is
"the source's own retention" — is the only one this check excuses. If a healthy slot
ever fails it, the generator rewrote history it had already served, and that is a
Verisim ticket carrying the offending keys, not a change to this window. Measured
2026-11-16 on test/107 across the 10 previously-flagged tables: 5,644 raw-only keys,
**0** of them inside the cutoff.

## What the ingest's two load modes leave behind (t_60bb7df9)

The parity gate above excuses a raw row that is older than the source's cutoff. This
section is about the *other* end of the same band: raw rows the source no longer
serves, kept by a relation that is never truncated, whose parent was in a relation
that is.

21 of the 41 raw relations are `full` (truncate, reload from the API) and 20 are
`incremental` (fetched forward, never truncated). The two modes do not age together.
Measured on test/107, 2026-11-16:

```
source retention (05:00Z, window_days=31, cutoff 2026-10-16 00:00:23-04)
  inv.short_ship_events     planned 138  deleted 129
  fulfillment.items         planned 989  deleted 902
edw retention (same run, window_days=32, cutoff 2026-10-15 00:00:04-04)
  raw_inv.short_ship_events planned  52  deleted  41
  raw_fulfillment.items     planned 287  deleted 201
next ingest (06:00Z) — full reloads bounded by its own fetch floor
  raw_fulfillment.items  reloaded; the 2026-10-15 parents are gone from both DBs
  raw_inv.short_ship_events  incremental: its copies stay
  => 82 rows named a fulfillment item that existed nowhere
     (0 of 82 ids present at the source, all batch-stamped 2026-11-16T02:14:26Z)
     + 3 raw_inv.receipts named a dropped raw_transport.loads row
```

The `relationships` test failing on those 82 is **correct**, and it is not an argument
for an exception on the edge: the edge is real in the source schema and holds for
every row the source still serves. The rows have to go.

**Why the nightly prune cannot do it alone.** `grocery_retention` runs at 05:00Z and
its `prune_orphans` task sits between `apply_raw` and `verify` — that is *before* the
06:00Z ingest that creates this class. A prune can only repair what already exists, so
the nightly run is one cycle too early for the only consumer that cares, which is dbt:
staging is a view over raw, so a `relationships` test can only be true on a raw layer
whose parents are present.

**The repair is placed between the load and the transform**
(`grocery_complete_pipeline`: `ingest → wait_for_loads_at_rest → prune_orphans →
transform`). It is the same tool, the same mode and the same edge list the nightly
job uses (`apply_retention.py --prune-orphans --apply`, edges from `RAW_FK_EDGES`,
audit in `ops.retention_runs` with `window_days = 0`), so there is no second policy
to drift. It is safe there for a structural reason, not a hopeful one: it runs only
after the ingest DAG run reported SUCCESS — a failed or degraded route fails that
run (`verify_raw_vs_source`'s run-state channel), which fails this task's upstream
and skips the repair — and a sensor waits out any OTHER `grocery_ingest_api` run
first, because a run queued behind this pipeline's own ingest starts within seconds
and a full table between TRUNCATE and INSERT has no parents at all. A short load can
therefore never be mistaken for a parent that is gone. A non-zero count is normal at
this step; a non-zero count at the NIGHTLY prune is what still means "a parent
vanished with no load to explain it".

**Why not simply align the two windows.** Considered and rejected, for two measured
reasons:

* The `+1` day is what keeps the EDW's cutoff strictly older than the source's at
  every run. With equal windows the two cutoffs differ only by the seconds between
  the two halves: the EDW half finishes having deleted rows the source is still
  serving until its own half completes, and an ingest in that gap re-reads a child
  the source still has while its parent is gone from raw and is not re-read — the
  permanent hole the ordering exists to prevent (t_dcc91646).
* It would not fix this class anyway. 4 of the 82 rows are dated 2026-10-12..14 —
  older than every window — and are still in raw only because a credit memo still
  references them while the ingest's fetch floor can never return their parents
  again. The window has nothing to do with them; only a delete resolves them.

If `prune_orphans` in the pipeline ever refuses (`--max-rows`, 5M by default) or
fails, the transform does not run: a load defect is not something dbt should paper
over with a rebuild.

### The full mirror holds a parent a surviving child names (t_2fa53569)

Measured on test/107, 2026-12-31, the seam was the RELOAD, not the test and not the
prune:

* the 00:00 EST EDW retention run held `raw_fulfillment.orders` below its cutoff
  (planned 8 / deleted 0) — 3 of the 8 because 120 surviving
  `raw_inv.short_ship_events` rows named them;
* the 00:02 EST source retention half (31 days against the EDW's 32) deleted
  those 3 parents (`ops.retention_runs` in the source DB: `fulfillment.orders`
  planned 11 / deleted 3), and the 00:24 `full` reload of `fulfillment.orders`
  TRUNCATEd the raw table and reloaded what the source still served: 6015 rows, the
  3 parents gone;
* the 120 children went dangling, both
  `relationships_stg_inv_short_ship_events_*` tests (error severity) reported
  FAIL 120, and the pipeline's `prune_orphans` at 01:02 deleted the 120 children
  plus 30 `raw_inv.supplier_credit_memos` (`ops.retention_runs` window_days = 0,
  rows_planned 120 / 30).

A `full` load is a mirror of what the SOURCE serves, but it is not a second
retention policy: it must not drop a row a surviving raw child names, which is
exactly the condition `blocking_children_sql` holds a parent on. So
`grocery_ingest_api.ingest_table`'s full branch now copies those rows into a
session temp table before its TRUNCATE
(`apply_retention.hold_referenced_parents`, over `RAW_FK_EDGES`) and puts the ones
the reload did not serve back after the pages
(`apply_retention.restore_held_parents`, by primary key). A source-absent row
NOTHING references is still dropped, so the mirror keeps its job, and `prune_orphans`
keeps its place between the load and the transform as the repair for what already
exists. The five `full` relations an edge makes a parent are the whole exposure:
`raw_fulfillment.orders`, `raw_fulfillment.items`, `raw_ordering.store_orders`,
`raw_transport.loads` and `raw_pricing.weekly_ads`.

The staging `relationships` tests stay at `error` severity — the seam is not a test
exception. A genuinely dangling FK (a child whose parent was deleted by the EDW
policy itself, or a source rewrite inside the retained window) still fails the run;
the live suite's scratch-schema case proves the control (with the hold disabled the
orphan count is 1 and the FK query finds it). What the hold does NOT do is keep a row
the source pruned merely because the family rule held it with no children naming it:
nothing references it, so no FK is broken and no dbt test can see the difference.

Prod/109 was measured before deciding (2026-12-31, morning EST): its
`raw_fulfillment.orders` is 789 rows from 2026-12-02 and `raw_inv.short_ship_events`
6547 from 2026-12-02, all inside both windows (`ops.retention_runs` planned 0), 0
orphans on all 23 edges — the class has not bitten it yet and lands when its oldest
rows cross the source window (2027-01-02 onwards), so the fix ships to both slots.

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
below that floor is never written by the backfill, so a delete below it is permanent —
**with one exception, closed on 2026-12-07**: the boot-time seed of
`pos.price_history` was a second writer that ignored the window and re-created what a
prune had removed (§3f).

It publishes the ordering into the source DB, so neither side restates the other's
window:

```sql
-- in the verisim source DB, written by the running generator on boot and whenever
-- the values change (the floor moves at midnight)
SELECT contract_key, contract_value
  FROM control.generator_contract ORDER BY contract_key;

       contract_key        | contract_value
---------------------------+----------------
 backfill_floor_date       | 2026-10-30
 backfill_window_days      | 30
 contract_version          | 1
 min_source_retention_days | 31
```

That block is one real run against the shipped image (`smiti/verisim-grocery:e49a7ea…`,
fresh PGDATA, 2026-11-29) and is the query `read_source_contract()` issues. The table
also carries two columns this job does not read, **after** `contract_value` —
`detail` (a sentence per key, for a human) and `updated_at` (the publish instant, the
same on all four rows of one publish) — so the full row shape is
`contract_key, contract_value, detail, updated_at`. The `detail` cells, verbatim:

| contract_key | detail |
|---|---|
| `contract_version` | `shape of this table; bump on a meaning change` |
| `backfill_window_days` | `oldest day a backfill will create = today - this (generator.backfill_window_days / VERISIM_BACKFILL_WINDOW_DAYS)` |
| `backfill_floor_date` | `computed at publish time; moves forward every day` |
| `min_source_retention_days` | `minimum retention --days for the source DB: a smaller window deletes a day this generator may still write` |

**The table is key/value ROWS, not one row of three columns.** `read_source_contract()`
selects `contract_key, contract_value` and turns them into a dict; the pivot that a
"one row, three columns" reader would want is a query you write, not the table's shape
(and `SELECT *` is *not* that pivot — it returns the four rows above with all four
columns, which is how the wrong shape got quoted around this repo, t_9a33735e):

```sql
SELECT max(contract_value) FILTER (WHERE contract_key = 'backfill_window_days')      AS backfill_window_days,
       max(contract_value) FILTER (WHERE contract_key = 'backfill_floor_date')       AS backfill_floor_date,
       max(contract_value) FILTER (WHERE contract_key = 'min_source_retention_days') AS min_source_retention_days,
       max(contract_value) FILTER (WHERE contract_key = 'contract_version')          AS contract_version
  FROM control.generator_contract;
```

The same numbers answer over HTTP — `GET /{industry}/generator/contract` is served by
all three images, but only grocery publishes a contract, and the route keeps the two
kinds of "no" apart with two flags. `publishes_contract` is whether this image HAS a
contract at all (`false` from gas-station and support: their generators have no bounded
backfill window — both refuse the `generator.backfill_window_days` knob — so they
never write `control.generator_contract`); `published` is whether grocery has written
it yet. So `published: true` is the running generator's numbers, and the two false
answers differ: `published: false, publishes_contract: true` is a grocery container
**still seeding** (the values are its defaults, not a promise), while
`published: false, publishes_contract: false` is a permanent by-design answer from
gas-station/support — `contract` empty, a `note` saying no write is pending, and
nothing to wait for (t_2a7996b5):

```bash
curl -s http://verisim-grocery:8000/grocery/generator/contract
# {"industry":"grocery","published":true,"publishes_contract":true,
#  "backfill_window_days":30,"backfill_floor_date":"2026-10-30",
#  "min_source_retention_days":31,
#  "contract":{"contract_version":"1","backfill_window_days":"30",
#              "backfill_floor_date":"2026-10-30","min_source_retention_days":"31"}}
```

Two surfaces, one publish: the table is what the retention job reads (it has a DSN and
no HTTP client), the route is what a person reads. The table reaches a slot two ways —
`grocery/generator/schema.sql` on a fresh volume, and
`grocery/standalone/migrations/004_generator_contract.sql`, applied on **every** boot
as `postgres` and idempotent — so a slot that is upgraded rather than reseeded gets it
too, which is the case that failed on 2026-11-23 (a source whose generator predated the
contract answered `{}` and the source delete refused, correctly).

**`control` is not an ingested schema.** dbt's `models/sources.yml` declares the nine
`raw_*` schemas and nothing else, so no staging or mart model reads
`control.generator_contract` and none needs to: the contract is a *policy* input to this
job, read over its own connection, not a fact table. If a model ever needs it, that is a
new source definition plus a decision about landing `control` in the EDW — not a
free join on the source.

**`--days` for `--target source` must be ≥ `min_source_retention_days`.** It is
window **+ 1**, not window, because the contract was written when a retention window was
a cutoff *instant* (`now() - N days`) while the generator's floor is a *date*
(midnight): equal windows would then delete the morning of the one day the generator
still considers writable, which is the race above. **Since t_b3ab4bc4 the cutoff is
day-truncated** (§3e), so `--days 30` would in fact be safe against a 30-day floor — the
published number stays as it is, and the `+ 1` now buys a day of margin instead of
exactly covering the boundary. Do not lower it on the strength of the new grain: the
contract is the *generator's* statement about itself, and a bound that is only
sufficient because of a detail in this tool is a bound that breaks when this tool
changes back. `apply_retention.py --target source --apply --allow-source-delete` reads
those rows and **refuses** a smaller window, naming both numbers; an unreadable contract
(slot whose generator predates this, or has not booted) is also a refusal — the safe
direction is not deleting from a source whose writer cannot be bounded.

The rule in one line, with the other half of it: **the EDW's floor is one day above the
source's** — `--days >= min_source_retention_days` for `--target source` (31 by
default), and `--days >= min_source_retention_days + 1` for the EDW (32), each a
refusal in the tool (`source_window_refusal`, `edw_window_floor`), not a convention.
The `+ 1` on the source side keeps the delete strictly below the generator's floor; the
`+ 1` on the EDW side keeps a row the source can still serve from ageing out of the EDW
first.

Measured 2026-11-29 against the shipped image (`smiti/verisim-grocery:1.3.8`, digest
`sha256:d6a911b1…`), on a throwaway container: the table held `30 | 2026-10-30 | 31` for
`backfill_window_days | backfill_floor_date | min_source_retention_days`, `--days 30
--apply` was REFUSED naming `min_source_retention_days=31`, `--days 31 --dry-run` planned
4,478 rows, and `edw_window_floor()` read off that contract returned **32** with
`origin="the source contract's min_source_retention_days=31"`. The same table on a slot
that predates the contract is the 2026-11-23 case: absent, so the reader answers `{}`,
so the source delete refuses rather than guessing.

Turning it on, and the one run that proved it:

```bash
# report the contract + what would go (every night, from the DAG's report_source_window)
docker exec airflow-worker \
  python /opt/airflow/dags/tools/apply_retention.py --target source --dry-run

# delete
docker exec airflow-worker \
  python /opt/airflow/dags/tools/apply_retention.py --target source --apply --allow-source-delete

# prove it: nothing older than the cutoff survives
docker exec airflow-worker \
  python /opt/airflow/dags/tools/apply_retention.py --target source --verify
```

**No DSN has to be configured, and that is deliberate** (t_6159aa95). `--target source`
builds its connection from the same `VERISIM_DB_{HOST,PORT,NAME,USER,PASSWORD}` variables
the ingest reads, with the same defaults (`verisim-grocery:5432/grocery`, role `verisim`) —
measured on test/107, 2026-11-15: **no** `VERISIM_*` variable is set in the airflow worker
at all, and the ingest works because of those code defaults. The previous requirement
(`VERISIM_SOURCE_DSN`-or-refuse, configured nowhere) made `report_source_window` exit 1
every night under `|| true` — a no-op with a paper trail. `VERISIM_SOURCE_DSN` still wins
when a slot does set it, and `--dsn` wins over both.

A bare `--target source` with no `--days` uses the contract's own
`min_source_retention_days`, so the safest window is the default rather than a refusal;
`--days 30` is refused on a generator with the default window, and the two Variables are
deliberately separate (`grocery_retention_raw_days` = 32 for the EDW,
`grocery_retention_source_days` = 31 for the source). They are not interchangeable: the
EDW's must be the LARGER one (the ingest can re-read down to the source's floor), and the
source's must never go below the generator's published minimum. Both directions are
refusals in the tool, not conventions.

**The schedule** (t_6159aa95, extended by t_dcc91646 and t_228c84fa): the DAG runs nine
tasks — the load interlock `wait_for_loads_at_rest` gates a chain that is EDW first —

    wait_for_loads_at_rest → plan → apply_raw → prune_orphans → verify → report_source_window → apply_source_retention → verify_source → refresh_rederived

— because once the EDW has dropped a day, the origin holds the only copy of it, so the EDW
must have deleted *and verified clean* before the source loses anything, and the mirror of
what the source's prune RE-DERIVED must not run until the source has verified clean (§3g).
The two source tasks stay behind `--allow-source-delete` on the command line: a scheduled
delete of somebody else's database should not be enableable by a typo in a window Variable,
and the command is where a reader can see that it is one.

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

* **The guard is keyed on the FK's own referenced column, not on the parent's primary
  key.** Three of the 28 source relations have a *composite* PK
  (`fulfillment.orders` and `online.orders` are `(fulfillment_id, order_id)`,
  `inv.sku_demand_daily` is `(location_id, product_id, demand_date)`) and every FK into
  them points at one column of it — `online.orders.order_id` is referenced by
  `online.order_items`, `online.order_events` and `inv.stockout_events`. The first
  version keyed the guard on `pk_cols[rel][0]`, i.e. on whichever PK column the catalog
  returned first, so whether a parent was guarded at all depended on row order; the flag
  that was supposed to refuse composite-PK parents was checked before it was set, so it
  could never fire — and it would have been wrong if it had, because such a parent IS
  guardable when its FKs are single-column. Measured on test/107 2026-11-15: the order
  happened to favour all three, so old and new agree on the full registry (12 guarded
  relations, 22 FKs). What the old code silently *dropped* was any **multi-column** FK
  (it filtered on `array_length(conkey, 1) = 1`); that is now a refusal, since
  `NOT EXISTS (… bc.<one column> = …)` cannot express it. `test_source_window_contract.py`
  pins both, with a canned catalog.

* **A `--table` run kept its children in view only after t_6159aa95.** The graph used to
  be built from the already-filtered registry, so `--table pos.transactions` saw one
  relation, found no children in the catalog and produced an EMPTY guard — deleting rows
  that `pos.returns` / `pos.return_items` / `pos.loyalty_point_transactions` /
  `inv.stockout_events` still reference (measured: guard `[]` before, all four after).
  The graph is now built from the full source registry and filtered afterwards.

`--target source` also refuses, before anything is deleted, when the registry names a
column the source does not have, or when the FK graph has a cycle — both were silent
tracebacks before this.

## The EDW half holds the same FK contract (shipped in t_dcc91646)

The **raw** layer has no foreign keys, so unlike the source half nothing in the
database stops a per-relation date delete from orphaning a child whose own date is
inside the window while its parent's is not. It did exactly that: the first EDW
retention run on test/107 (`scheduled__2026-11-15T05:00:00+00:00`, window 30, 579,073
rows at 14:43:44) left

| child → parent | orphans |
|---|---|
| `raw_pos.return_items` → `raw_pos.transactions` | 9,736 |
| `raw_inv.stockout_events` → `raw_online.orders` | 639 |
| `raw_online.order_events` → `raw_online.orders` | 167 |
| `raw_inv.supplier_credit_memos` → `raw_inv.short_ship_events` | 19 |

and the next `grocery_ingest_api` run **refused** (`ingest_online.online_orders`:
`806 child row(s) name a parent this load did not land`, naming exactly the 639 + 167),
with `verify_raw_vs_source` retrying and `ingest_hr.hr_locations` upstream-failed. Two
structural mechanisms were behind it — a child that outlives its parent by more than
the window, and an ingest that re-reads below the cutoff — and both are now closed.

### 1. The edges are declared, and the order is derived

`apply_retention.RAW_FK_EDGES` is the raw layer's edge list (23 edges), and
`apply_raw_graph` turns it into the same two things the source half gets from
`pg_constraint`: a `NOT EXISTS (<surviving child>)` guard on every parent, and a
children-first delete order. The edge list is not a second hand-kept copy of the dbt
`relationships` tests — `airflow/dags/tests/test_retention_registry.py` derives those
tests from `models/staging/*.yml` and fails if the two disagree in either direction.
Two edges have no dbt test and are listed with their reason in
`EDGES_WITHOUT_DBT_TEST` (one of them is `return_items` → `transactions`, i.e. the
9,736-row class: `pos.return_items` has no `transaction_id` at the source, so there is
no FK for dbt to test).

**The registry's edges are a READ-ORDER contract too, not only a delete order
(t_98eca7f2).** The prune is the reader's problem as much as the deleter's: an edge
whose child `grocery_ingest_api` may read *after* its parent is a child that can land
naming a parent raw does not hold yet — source-valid, and then deleted by the guard
as an orphan. So the ingest asserts, at DAG import, that every cross-route edge in
`RAW_FK_EDGES` has a path through `REFERENCING_ROUTES` (transitively — the graph is
what Airflow orders by), and `dags/tests/test_load_order.py` 2e/2f hold the same
property against the built DAG. The edge that prompted it: `raw_inv.receipts.load_id
→ raw_transport.loads` was in this registry and in no read-order pair, and **9 of 9
complete runs on test/107 had `transport_loads` finish before `inv_receipts` even
started** — the wrong side, decided by task-creation order, which is how one
generator tick left 3 receipts naming loads raw had not mirrored. It is declared now,
and it is the one edge `REFERENCING_ROUTES` carries without a dbt assertion: credited
from this file's `EDGES_WITHOUT_DBT_TEST` entry (check 1h) because `stg_inv_receipts`
drops `load_id` on purpose, so nothing in `staging.yml` can assert it.

A parent that a living child still names is **not deleted**; it is HELD, and
`apply()` reports the count and the relation that held it. From the live suite's
run on dev/106 (a scratch schema at the real 32-day window):

```
  retention_selftest.return_items        0 (nothing older than the window)
  retention_selftest.transactions        0 deleted, 1 HELD by a surviving family member (retention_selftest.return_items)
```

The next run takes it once the child ages out, so the window converges instead of
leaking. That guard is FK-safe but not FAMILY-safe on its own — see §3c.

### 2. The ingest cannot land a row below the window

`grocery_ingest_api` floors **every** window it builds at `now - grocery_retention_raw_days`
(32): the watermark delta, the 365-day backdating reach, the two fallback windows, a
full reload's start param and a DAG-param window. Measured in the worker on dev/106:

```
[inv_stockout_events] retention floor: the reach window start 2025-11-15T18:43:04-05
  is below the 32 day(s) raw keeps (oldest kept 2026-10-14T23:45:13+00:00) — reading
  from 2026-10-14T23:45:13+00:00 instead, so no row older than the policy's window can
  re-enter raw with its parent already deleted
[inv_stockout_events] reaching 365 day(s) back of the event_dt watermark — window
  2026-10-14T23:45:13+00:00 → 2026-11-15T23:45:13+00:00
… done — 144086 total rows written to raw_inv.stockout_events
```

Nothing below the floor landed (the table holds 0 rows older than the cutoff), while
the source on test/107 still holds 437 stockout events below it — exactly the rows
the unclamped reach used to re-read. `_assert_no_stranded_rows` is scoped to
`[floor, window start)`: rows below the floor are retention's business, not a loss,
and the band in between keeps the teeth that caught the original defect.

A `full` route that declares no window cannot be floored at the fetch (it truncates
and reloads whatever the source holds). That is safe only because both ends of every
full edge are full — a full child over an incremental parent would reload deeper than
its pruned parent — and the suite pins that property.

### 3. What is left dangling is repaired, and reported

`--prune-orphans` deletes child rows whose parent this policy has already dropped.
The scheduled DAG runs it between `apply_raw_retention` and `verify`, and records it
in `ops.retention_runs` with `window_days = 0` so a prune is distinguishable from a
window delete. A non-zero count from here on is a **load defect**, not history: the
guard and the floor are supposed to make new orphans impossible, and the task says so
on stderr.

The 10,561 measured on test/107 no longer exist there: that slot was reseeded at
18:21 ET on 2026-11-15 (a full-cycle run) and its raw layer came back consistent, so
the original repair target is gone. On both slots the prune reports **0 rows across
all 23 edges** today, which is the mode's live measurement; its ability to find and
delete them is proven on a scratch schema (below).

### 3b. The load, not the prune: a page the loader could not prove complete (t_6b215e70; both source halves closed — receipts verisim acd6784/t_f8ff244a, pos_coupons 2f38b64/t_0f5225d0)

A non-zero prune count is a load defect, and on test/107 one existed: 296,842
`raw_inv.receipt_items` rows were deleted between `apply_raw_retention` and `verify`,
the next `grocery_ingest_api` run put them back, and the cycle would have repeated
every night. The prune was right; the **load** was wrong.

`/grocery/inventory/receipts` declares `limit: int = Query(200, le=1000)` and **no
`offset`**, and answers with a bare JSON list — no `total`, no envelope. Probed from
the worker on test/107, 2026-11-15 20:35 ET:

| request (window 2026-10-15 → 2026-11-16) | answer |
|---|---|
| `limit=200` | 200 rows |
| `limit=1000` | 1000 rows |
| `limit=1001` | 422 (the cap is server-side) |
| `limit=1000&offset=900` / `offset=1000` | **the same 1000 rows**, byte for byte |

The source holds 6,804 receipts in that window (~357/day). The loader's rule for a
route that advertises no `total` was "one request is complete by construction", so
that 1000-row page landed as the window: `raw_inv.receipts` held 1,000 rows
(2026-11-12 → 2026-11-15) against 6,804 at the source (2026-10-15 → 2026-11-15), while
`raw_inv.receipt_items` held the full 44 days — 297,008 rows naming a parent the EDW
did not have, and every mart joining items to receipts lost the parent for three weeks
of the window. The task reported `success` throughout: with no `total` in the payload,
`_assert_complete` and `ingest_table`'s landed-vs-advertised check are both inert, and
`verify_raw_vs_source` fails on an **excess** only.

**The source closed its half (verisim `acd6784`, PR #18).** `GET /{industry}/inventory/receipts`
now declares `offset` (`limit` is still `le=1000`), answers with `{"data", "total", "limit",
"offset"}` instead of a bare list — where `total` counts receipts, because the row query's
`LEFT JOIN` on `inv.receipt_items` only computes `line_items` under `GROUP BY r.receipt_id`, so
the count takes no join — and orders by `received_dt DESC, receipt_id DESC`. The tiebreaker is
not cosmetic: this route's sort key is the least unique in the family (on the brain-host test
data dir all 7,232 receipts share `received_dt` with at least one other across 85 distinct
values, one day holding 711), and paging the old `ORDER BY received_dt DESC` at `limit=1000`
returned 191 rows twice and 191 never **while the count still matched**. With the PK tiebreaker,
8 pages reach 7,232 distinct with 0 duplicates and 0 unreachable. Re-probed through the worker on
test/107 after the roll (2026-11-16 02:55Z):

| request (window 2026-10-15 → 2026-11-16) | answer |
|---|---|
| `limit=2` at `offset=0/2/4/6` | four disjoint pairs, 8 distinct of 8, `total=6807` echoed on every page |
| `limit=1001` | **422** — the cap is still server-side, and now it is the only cap |
| `/openapi.json` | `industry, location_id, start_dt, end_dt, limit, offset` |

**What the loader does with a counted window (measured, not assumed).** The same command and the
same window as the defect, replayed on test/107 at 2026-11-16 02:48Z:

```
[inv_receipts] retention floor: the param window start 2026-10-15T00:00:00 is below the 32 day(s) raw keeps (oldest kept 2026-10-15T02:48:20.499457+00:00) — reading from 2026-10-15T02:48:20.499457+00:00 instead, so no row is re-created outside the window
[inv_receipts] param window: 2026-10-15T02:48:20.499457+00:00 → 2026-11-16T00:00:00 (start floored at the retention window)
/grocery/inventory/receipts: page size 1000 accepted (using it for every request)
[inv_receipts] source reports 6807 rows for the requested window
/grocery/inventory/receipts: window 2026-10-15T02:48:20..2026-10-19T16:07:08 → 12 rows (single request)
... 13 leaves in all, the largest 714 rows, every one "(single request)" ...
[inv_receipts] reconciliation ok — 6807 distinct rows landed vs 6807 advertised
[inv_receipts] done — 6807 total rows written to raw_inv.receipts
```

A route that advertises a count is neither bisected blind nor handed to the pager on principle: a
window whose `total` exceeds the page size is partitioned into `ceil(total/limit)` date pieces (7
here), each piece whose own total still exceeded 1,000 is split again, and **every leaf is fetched
in one request and compared to its own advertised `total`**; the whole-window probe is re-read at
the end and the load fails if fewer distinct keys landed. That came to 13 leaves, the largest 714
rows. `_fetch_pages` is reached only when a window cannot shrink any further. Nothing about this
walk is inferred from page length — there is a count at every leaf, which is exactly what the
route's fix buys; the `short page: complete` line is no longer part of the receipts story.

**Verified state after the replay** (test/107, 2026-11-16 02:55Z): `raw_inv.receipts` = **6,807**
= the source's own `total` for that window (re-probed after the load: `total=6807`, 0 missing
keys); `raw_inv.receipt_items` = **334,653, unchanged** (its batch clock is still 02:15:19Z — this
replay did not re-read the items route); the `receipt_items → receipts` edge holds **0 orphans**.
The items table is 7 rows short of the source's current 334,660 — exactly the 7 lines of the 3
receipts the generator created at 21:36 ET after the items route was last read, which is also why
`distinct receipt_id in items` reads 6,804 against 6,807 receipts. That is a lag, not a
truncation: the next items load closes it, and nothing a capped page produces looks like it. (It
did — the follow-up run fifteen minutes later, on the normal watermark windows, landed those 7
lines: `receipt_items` 334,660 = the source's count, `distinct receipt_id in items` 6,807 = the
receipt count, both edges still 0.)
Separately, this replay read receipts past `transport_loads`' last read and opened that edge (3
rows); re-mirroring the loads route closed it at the time, but the same 3 rows are open again as
of 2026-11-16 05:22Z for a different reason: the source no longer holds those load ids (0 of 3
present in `transport.loads`, and that route is `full` — 6,830 raw rows = the source's 6,830),
which is the window-regeneration delete carded as t_ddd474f6, not a read-order defect.

**The short-page rule stays — as defence-in-depth, with no live dependency.** Five configured
routes report no `total` at all (measured against verisim main `2f38b64`, `base/api/main.py`),
and **none of them can truncate**:

| route | shape | can it truncate? |
|---|---|---|
| `/{industry}/hr/locations` | returns everything, no `limit` at all | no — nothing to page |
| `/grocery/pos/departments` | returns everything, no `limit` | no |
| `/grocery/transport/trucks` | returns everything, no `limit` | no |
| `/grocery/pos/combo-deals` | returns everything (`active_only` only) | no |
| `/grocery/pos/coupons` | **counted since verisim `2f38b64`** — `{data, total, limit, offset}`, `limit` still `le=1000` | no — reconciled by count, and `offset` pages |

`pos_coupons` was the last route in the API whose `limit` could silently truncate a read
(verisim `t_e3008391`, PR #22). It now advertises `total` — counting `pos.coupons` rows under
the same filter (`active_only` included), the `LEFT JOIN` on `pos.departments` being on its
primary key and therefore non-multiplying — accepts `offset`, and orders on the primary key.
Probed over HTTP on test/107 after the roll (2026-11-16 05:22Z): `limit=3` at `offset=0/3/6`
returned 3/3/2 disjoint rows (8 distinct of 8, `total=8` echoed on every page), `limit=1001` →
**422**, and `/openapi.json` declares `offset`; the old bytes returned the same three rows three
times. **No route in the API now caps a read without also advertising `total` and accepting
`offset`** — receipts and coupons were the last two.

The rule `_fetch_all` applies to a count-less route is unchanged, and it is worth keeping with
no route to apply it to: **a window is complete when its page is SHORT**. A full page proves
nothing — a window holding exactly `limit` rows and a window truncated at `limit` are the same
payload — so a full page from a count-less route is split until every leaf comes back short, or
(when the route declares `offset`) handed to the pager, which stops on a short page too. A
window that cannot shrink further — one second, or one day for a `*_date` parameter — **fails
the load** instead of reporting a page it cannot prove complete. That is the argument
(t_6b215e70), and it is about the loader, not about any one route: the defect was a loader that
read "the route advertises no `total`" as "one request is complete by construction", and it
landed 1,000 of 6,804 receipts with the task green. A rule that only holds while every route
happens to carry a count would re-open exactly that hole on the next count-less route, so it
stays as the guard for one — defence-in-depth, not a live dependency.

**The coupons load takes the counted path** (measured on test/107, the DAG run
`t_0f5225d0_posc_20261116T052216Z`, task `ingest_pos.pos_coupons`, 2026-11-16 05:23:07Z, after the
roll): `source reports 8 rows for the requested window` (the `_probe_window` request, which
returned `None` for this route until `2f38b64`), `API reports total=8 rows` from the pager, one
page of 8, `reconciliation ok — 8 distinct rows landed vs 8 advertised`, and `raw_pos.coupons` =
**8** rows / 8 distinct `coupon_id` = the source's own `total`, with the same 8 ids the route
serves. The pager is the right transport here — this is a whole-table route with no window to
partition (`full`), so
`paging with limit=` is how it reads, not a completeness decision: the count and the
reconciliation are the proof. Before `2f38b64` the same load logged a short-page decision
instead, because the payload carried nothing else to check.

### 3c. A family is deleted whole, or not at all (t_713d0342)

The FK guard above is **row-scoped**: it holds a parent while a child still names it,
and it holds that child — but it says nothing about the child's SIBLINGS. On 2026-11-30
that produced source data whose header no longer agreed with its lines, on test/107,
from a run that reported success:

| relation | rows_planned | rows_deleted |
|---|---|---|
| `pos.transaction_items` | 24 | 23 |
| `pos.transactions` | 5 | 4 |
| `online.orders` | 1 | 0 |
| `online.order_items` | 10 | 10 |

Two shapes, one cause:

* **`a640fd4a`** (`transaction_dt` 2026-10-30, `subtotal` **14.74**) kept ONE line of
  7.82. A return dated 2026-11-05 named the other line, so that line was held — and
  its sibling, which nothing named, was deleted. 14.74 − 7.82 = 6.92: the missing line
  is still in `raw_pos.transaction_items` (1 × 6.92, product `4ae436f9`), so the
  arithmetic is exact. Verisim's `SEMA-33` (header = its lines, to the cent) went red
  on exactly this row, and it reads like a generator defect — it is retention's.
* **`ed75dae5`** (an order placed 2026-10-30, `subtotal` 134.65) was held by five
  `order_events` dated INSIDE the window while all ten of its `order_items` were
  deleted underneath it. Same defect one level up: the parent is held, its children go
  anyway.

The rule, and it is now the tool's rule on both halves:

> **a row is deleted only if NOTHING in its family is inside the window.**

"Its family" is the connected component of the registry's FK graph: the row's own
descendant subtree plus the subtree of every ancestor it hangs from (so a sibling
branch that is still live holds the whole sale). `family_guard_sql` emits one
`NOT EXISTS (SELECT 1 FROM (<recent rows of that family>) k WHERE k.k = t.<fk>)` per
**upward path** to a root — `return_items` hangs off three parents, and each of its
families must be old. A ROOT relation needs no clause of its own: the FK guard already
holds it while any child remains, and its children are now held by this one.

Two properties worth keeping:

* **Nothing inside the window is ever deleted to "complete" a family.** The held rows
  are the ones a later run takes once the family ages out, so the window still
  converges — per family instead of per row. The cost is bounded by the family's own
  date spread (a return is dated up to 21 days after its sale), not by the window.
* **The predicate is uncorrelated on purpose.** The family set is a `UNION` of
  `SELECT <root key>` members, hashed once per statement. The nested-`EXISTS`
  spelling of the same predicate is a nested loop over tables with no index on their
  foreign keys: on test/107's 502k-row `raw_pos.transaction_items` it did not finish
  in a minute, where the set form takes 2.7 s (measured 2026-11-30; the old guarded
  count on the same table is 0.5 s).

The live suite reproduces both shapes in scratch schemas (`check_family_edw` on the
raw layer, `check_family_source` on the real source DB with real FKs), asserts the
held parent keeps **all** of its lines, asserts a wholly old family still goes in the
same run, and then ages the blocker out and asserts **planned == deleted** for every
relation. Against the tool on `origin/main` the same fixture leaves one line of two —
the negative control that gives the fixture its teeth.

**Repair of the two rows (test/107, 2026-11-30).** The deleted lines are restoration
material, not history: `raw_pos.transaction_items` and `raw_online.order_items` still
held them (the EDW window is a day wider than the source's). The one line of
`a640fd4a` and the ten of `ed75dae5` were re-inserted from those copies, verbatim, by
`item_id` (`ON CONFLICT DO NOTHING`); `SEMA-33` went from 1 offender to 0 and the
order from 0 items to 10 (line_net 134.65 = subtotal). Both families are in-window
again, and the fix keeps them there.

**dev/106's already-damaged band (2026-10-24 … 10-29, 390 families) is left as it is
(t_2ad756dd, 2026-11-30).** The pre-fix nightly run had crossed those six days on the
dev slot before the fix landed, leaving 390 `pos.transactions` headers whose `subtotal`
no longer equals `sum(line_total)` — verisim `SEMA-33` verbatim: 98 / 32 / 116 / 34 /
75 / 35 by date, and 0 headers that lost ALL of their lines. The **2026-10-24 … 10-28
band (355 families) stays broken and cannot be restored**: `raw_pos.transaction_items`
holds exactly the lines the source holds for every one of those headers (equal line
counts, 0 rows missing), so the siblings the old run deleted exist nowhere any more
(the EDW's `raw_pos` carries the same residue for the same families and ages out on the
same clock). The 2026-10-29 band (35 families, 138 lines, every one 0.01-exact from
`raw_pos`) is restorable and was deliberately not restored: **at 2026-11-30 all 390
families were held by a return that was still inside the 31-day window**, so retention
takes each family on the day its holding return ages out — the first at the 2026-12-01
run (their holding returns are dated 2026-10-30 and are already in that plan), **the
whole band by the 2026-12-13 source run**. Restoring
10-29 would re-insert rows the family policy is about to retire, and a reseed would
spend a single-writer full-cycle window on a residue that clears itself; neither is
needed for correctness. The band also cannot hide a new defect: it is bounded by
`transaction_dt < 2026-10-30`, so a new family-safety break shows up in a later date
band. Do not re-file the 390, and do not rebuild 10-29 from raw without a reason.

**When the band actually goes, and why 12-12 was a day early.** The date is not "last
holding return + 31". The cutoff is truncated to local midnight (`cutoff_sql`,
`America/New_York`) and the delete predicate is `< cutoff`, so a return at
`2026-11-11 23:30:00-05` survives the 2026-12-12 run (cutoff `11-11 00:00`) and is
deleted by the 2026-12-13 run (cutoff `11-12 00:00`): **a holding row dated X is deleted
by the first run on or after X + 32 days at a 31-day window** — which is also why the
10-30 returns went on 12-01 rather than 11-30. Measured on **dev/106, 2026-12-07**: the
band has shrunk to **60 of the families** (60 transaction headers, 2026-10-24 … 10-29),
each held by one `pos.returns` dated `2026-11-06 … 2026-11-11` (max
`11-11 23:30:00-05`; 0 without a return, and no `inv.stockout_events` row that could
hold them instead). The EDW's copy of those families is a day behind — its window is
32 days — so `raw_pos` drops them on the **2026-12-14** run, and that is the run the
`pos_header_lines_since` var waits for (`dbt_project.yml`). The **SEMA-35 punch-less
band** that shares this history has a later clock: its holding returns run to
`2026-11-17 23:30:00-05`, so it clears on the **2026-12-19** source run and the
**2026-12-20** `raw_pos` run (the note on SEMA-33/SEMA-35 at the end of §3f). The
dbt side now asserts the punch-stream direction too, under the `punchless_day_since`
floor (`2026-11-28`), so this band — which is older — is outside its scope
(§3e-bis).

**The EDW now asserts the header against its lines (t_07b441e4).** The reason this
defect was found by verisim's `SEMA-33` and not by data-lab is that the dbt project
only ever checked each table against itself. `assert_transaction_header_matches_lines`
now carries both SEMA-33 identities — `sum(line_total) = subtotal - coupon_savings -
deal_savings` and `sum(discount) = sum(quantity*unit_price) - sum(line_total)` — as
`severity='error'`, so a source whose lines were partly deleted fails the build
instead of publishing a green mart. Two details worth knowing before touching it:

* money is rounded to cents **per line** before summing, because `line_total` is
  re-derived unrounded in `stg_pos_transaction_items`; summing that derivation drifts
  past a cent on long baskets (measured: `2cc2ee43`, 15 lines, 265.28 against a
  subtotal of 265.30 — dbt precision, not a missing line);
* rows before the `pos_header_lines_since` var (`2026-10-30`) are not asserted, which
  is what keeps the 2026-10-24 … 10-29 residue above from turning the dev slot red
  for a known, scheduled condition. Measured 2026-11-30: **409 offenders on dev/106 at
  `1900-01-01`, 0 of them dated on or after 2026-10-30; 0 at all on test/107.** Set the
  var to `1900-01-01` on a clean slot, and on dev/106 once the band has cleared.

### 3d. A chain is deleted as a SUFFIX (t_8c0c6bbf)

The family rule above makes a *set* atomic. Some relations are not sets but
**sequences**, and the identity the downstream tests assert holds only between
consecutive rows. `raw_pos.loyalty_point_transactions` is the one that matters:
`balance_after` is the member's running balance in `(transaction_dt, pt_id)` order, so

```
balance_after[i] = balance_after[i-1] + points_earned[i] - points_redeemed[i]
```

is asserted at `severity='error'` by `airflow/dbt/grocery/tests/assert_loyalty_points_balance.sql`.
An **interior** delete breaks that permanently: every surviving row after the hole
still carries the deleted row's points, and nothing in the ledger records what they
were, so no later run can reconcile them.

The family rule cannot see it, because the hole spans two DIFFERENT transactions of
one member: siblings in time, not in the FK graph. Measured on **dev/106,
2026-12-07 00:02:46** (source run `scheduled__2026-12-07T05:00:00+00:00`):

| relation | deleted | of which created a hole |
|---|---|---|
| `pos.transactions` | 1,261 | 445 were HELD — so their 11-05 siblings went alone |
| `pos.loyalty_point_transactions` | 495 | every one of them had a surviving OLDER row |

A return dated inside the window holds the transaction it refunds (the family rule),
so that transaction's ledger row is held; the member's NEXT purchase is in a wholly
old family and goes. The staging suite then reported **188** rows, and the split says
exactly where they came from: 92 involved a row the EDW's raw copy still had (its
window is a day wider) and 96 were older holes whose rows had already aged out of
both layers — including 65 at a member's newest row, which is the generator
re-anchoring the chain (`settle_loyalty_ledger`) and thereby *exposing* the shift the
hole left behind.

**The rule.** The exact analogue of the family rule:

> a chain row is deleted only if **no older row of its chain survives**.

So a chain ages out as a suffix, and the identity holds across all of it — the first
surviving row has no predecessor, which is the carve-out the test already makes for a
member's first priced row. Nothing is re-derived by the delete.

**Necessary, not sufficient.** The rule keeps the identity BETWEEN neighbours. It
cannot keep an ABSOLUTE one: deleting a member's *oldest* row is a legitimate prefix,
and every survivor keeps a `balance_after` that still counts it — so the chain is
pairwise perfect and every row is wrong by the same constant. That is what verisim's
HARD-42 (prefix sum from zero) and HARD-43 (`points_balance` = ledger total) assert,
and it is why the source half prunes this relation only together with verisim's own
re-derive of the members it took: **§3f**.

It needs no fixpoint: a row survives iff its parent's key is in the family's
recent-key set the family guard already builds (the parent's own row is a member of
that set when it is itself inside the window), so one subquery answers both
questions. The statement joins the parent for the row being judged — `DELETE … USING`
on one side, `JOIN` in the plan's count, same rows either way — and the registry
declares the chain as `{"partition": "member_id", "tiebreak": "pt_id"}`.

**The price, and how it converges.** While a member's oldest survivable ledger row is
held by a live return, that member's whole older history is held with it, and the run
after the blocker ages out takes the block in one go. Held ledger rows also hold their
parent transaction (the FK/declared edge), which is correct: a ledger row whose
transaction was deleted cannot be joined and is a hole of the other kind.

**Repairing a ledger that already has holes.** The rows are gone, so the chain cannot
be re-derived from them; `verisim/grocery/scripts/fix_loyalty_balance_after_source.sql`
re-derives `balance_after` from the rows that REMAIN (and clamps a redemption the
remaining chain cannot fund), which is exactly what the generator does after a forced
backfill. Measured on dev/106 before/after: 193 pairwise breaks → 0, and a second pass
writes nothing. The affected rows are the tail of each member's chain: **295 of 7,689
members** with ledger rows, 172 shifted by one constant (one hole) and 123 by more
(several nights' holes), 7,394 untouched.

**What that repair does NOT buy.** It repairs what a hole had already shifted, at the
moment it runs. It cannot repair a hole made *after* it, and nothing schedules a second
run — the nightly delete is earlier in the day than any repair. Measured on dev/106,
2026-12-07: the repair ran (231 member balances rewritten), then one `--target source`
delete at **01:26:12** took exactly ONE ledger row — `32453747-007c-4757-bab0-0f4500000001`,
42 points, its member's OLDEST — and left **HARD-42 = 76 offenders** (one member, constant
+42) and **HARD-43 = 1 member** (`84354ef6-…`: `points_balance` 4,940 against a ledger
total of 4,898). Still 5 h 44 m later at the 12:10Z re-run, and still **0 pairwise
breaks**: the pairwise test
carves out each member's first surviving row, which is exactly the carve-out the suffix
rule relies on. The three checks were re-run on the source at 12:10Z with the generator's
own harness (`python -m generator.tests.cross_schema_integrity`): 84/88, the four
failures being HARD-42, HARD-43 and two unrelated classes (SEMA-33/SEMA-35, §3f's
closing note). The conclusion was not "repair harder": a delete at the source cannot be
repaired from the rows that remain, so the repair has to be a source-side entry point
that the delete calls — and it now is (**§3f**, verisim 1ee373a).

Two things are needed to land that in the EDW, in this order:

1. **Re-read the ledger with a parameter window.** Its incremental watermark is
   `created_at`, which for every row is the generator's WRITE clock (the seed wrote
   its whole backfill at one instant), so a normal delta read cannot see a repaired
   row. The floor is the raw window (32 days), and every ledger row was written
   inside it, so a 100-year window reads the whole table:
   `airflow dags trigger grocery_ingest_api --conf '{"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}'`.
2. **Drop the raw rows the source no longer has.** A wide re-read upserts; it cannot
   remove the 495 rows the source deleted, and they are what re-creates the hole in
   staging. They are below the source's cutoff, so `verify_raw_vs_source` reports them
   and does not fail — but the dbt chain test sees them. Snapshot the ids, then delete
   exactly those (`ops.raw_dead_ledger_20261207` on dev/106 holds the 46,614 ids the
   source had on 2026-12-07; `DELETE 495`).

**Proving the guard fires.** `airflow/dags/tests/test_retention_guard_live.py` builds a
member whose oldest ledger row is held by a return dated inside the window and two
newer rows in wholly old families. It asserts the control first — the same statement
with the `chain` descriptor removed takes those two rows, which IS the hole — then that
with it nothing behind the held row goes, that the held row's transaction is held too,
and that the block goes as one unit once the blocker ages out. Both halves run it (the
source's `date_expr` is a different string). `test_retention_registry.py` pins the
descriptor, the canonical order in the clause, and that the plan's count and the delete
judge the same rows.

### 3e. A DAY is deleted whole, or not at all (t_b3ab4bc4)

The three rules above make a row's **neighbourhood** atomic: its parent, its siblings,
its chain. This one makes its **day** atomic, and it exists because the cutoff was an
*instant* applied to relations whose integrity invariant is *per day*:

```sql
now() - make_interval(days => 32)          -- the pre-fix cutoff: an instant
```

Measured on **dev/106, 2026-12-07** — an off-schedule `--apply` at 01:25 EST with the
32-day window (`ops.retention_runs`, `target='edw'`,
`run_id='manual__t_8c0c6bbf'`):

| relation | cutoff | planned | deleted |
|---|---|---|---|
| `raw_timeclock.events` | `2026-11-05 01:25:16.594185-05` | 2 | 2 |

Both rows were `clock_in` events on 2026-11-05. Their `break_start` / `break_end` /
`clock_out` siblings survived, because the cutoff fell between them, and the next
pipeline run failed `dbt_test_staging`:

```
FAIL 2 assert_timeclock_pairs
ERROR=1 SKIP=0 NO-OP=0 TOTAL=405
```

`assert_timeclock_pairs` (critical tier) pairs punches per `(employee, day)`, so a
half-deleted day is two `clock_out`s with no `clock_in` at all. That run split **seven**
relations the same way — 18 `raw_inv.stockout_events`, 16 `raw_online.order_events`,
35 `raw_online.order_items`, 3 `raw_online.orders`, 5 `raw_pos.transaction_items`,
1 `raw_pos.transactions`, 2 `raw_timeclock.events`: 80 rows, each of them a half day.

**Why the nightly run did not hit it, and why that was luck.** `grocery_retention` is
scheduled at 05:00 UTC (`0 5 * * *`) — the cron is evaluated in UTC here, see
`airflow/README.md` — which is `00:00` ET in EST (UTC-5) and `01:00` ET in EDT (UTC-4).
The eight most recent nightly EDW cutoffs in `ops.retention_runs`
(2026-11-30 … 2026-12-07) are EST measurements:

| day | cutoff | rows of `raw_timeclock.events` deleted |
|---|---|---|
| 11-30 | `00:00:03.754` | 260 |
| 12-01 | `00:00:06.934` | 280 |
| 12-02 | `00:00:03.549` | 268 |
| 12-03 | `00:00:06.816` | 296 |
| 12-04 | `00:00:04.081` | 284 |
| 12-05 | `00:00:05.263` | 256 |
| 12-06 | `00:00:04.938` | 296 |
| 12-07 | `00:00:04.508` | 288 |

Every one took exactly one whole day — in EST, and by luck rather than by guarantee:
the same 05:00 UTC cron lands at `01:00:0x` local in EDT (UTC-4), inside the day.
Before the day-grain rule below, anything that moved the run instant inside a day
broke the luck, and four things did: a manual `--apply` (what exposed it), a DST
change that moves the local schedule from 00:00 to 01:00 (EST → EDT), a scheduler slip
larger than the gap to the day's first punch, and a re-run after a failure. The EDW's
window is also a day wider than the source's, so the day being split is usually one the
source has already dropped — the same split can then create rows that exist in neither
layer's window.

**The rule.** The cutoff is truncated to the start of the business day:

```sql
date_trunc('day', (now() - make_interval(days => N)) AT TIME ZONE 'America/New_York')
  AT TIME ZONE 'America/New_York'
```

so a run deletes whole days and only whole days, whatever instant it starts at: the
whole-day property is now structural, not the schedule's luck. On an EST nightly run
the two rules differ by the seconds since midnight (3.5–6.9 s above); in EDT the
instant cutoff lands at 01:00 while the day cutoff still lands at 00:00, an hour apart
— which is why the change was invisible on EST nights and visible everywhere else.
The zone is named explicitly rather than inherited, and
`test_retention_guard_live.py` asserts the EDW's session `TimeZone` is that zone: the
models group `event_dt::date` in the **session**
zone, so a session defaulting to UTC would put the truncation at 19:00 local and split
the business day in exactly the way this section is about. The parentheses around the
interval are load-bearing — `AT TIME ZONE` binds tighter than `-`, so the unparenthesised
form is `function timezone(unknown, interval) does not exist`.

The choice is **per relation**, carried by the registry entry:

```python
{"rel": "raw_timeclock.events", "date_col": "event_dt", "grain": "day",
 "day_hold_with": "raw_pos.transactions"},
```

All 28 entries declare `grain="day"` — every relation here carries a per-day invariant
(the punches of a day pair, the ledger of a day matches that day's event feed, the
schedules of a day are the roster). `grain="instant"` stays expressible — the live suite
uses it as the mutation control — but it is only correct for a relation whose invariant
is row-sized, so the registry test refuses an `instant` entry without a `note` saying
why. `cutoff_sql` is the single place the shape is built; `plan`/`apply`/`verify` resolve
it per entry (`cutoff_for`), never once per run, which is the defect this closes.

**The cost: up to 23 hours of extra retention per relation.** The day the cutoff falls
inside is kept whole rather than partly, so a relation retains between N and N+1 days.
Measured on dev/106: the whole registry holds **2,623,476 rows** (1,977,188 dated plus
646,288 in the five parent-mode children), and one day of the dated relations is
**32,785 rows** on 2026-11-20 and **207,243 rows** on 2026-11-25 — a burst day, where
`raw_inv.receipt_items` alone is 81,703. So the extra retention is at most one day's
rows: 1.2–7.9 % of the raw layer over the measured range, against a 2.0 GB database,
and always in the safe direction (the day that is kept is kept whole). The audit row
records each relation's own cutoff, so the table says which shape a run used:
`ops.retention_runs.cutoff` reads `2026-11-05 00:00:00-05` on a day-grained run and
`2026-11-05 01:25:16.594185-05` on the pre-fix one. The ingest's
`verify_raw_vs_source` deliberately keeps the **instant** form of the same window
(`cutoff_sql(window_days, GRAIN_INSTANT)`): the EDW is one day wider than the source by
design, so the boundary day is out of scope for a parity check — a day-truncated window
pulls it in and fails on rows the source's own retention legitimately took (measured on
dev/106: 4 `pos.transactions`, 21 `pos.transaction_items`, 34 `online.order_events`,
the whole 1,485-row 11-06 day of `inv.sku_demand_daily`). One tool, two questions, and
the grain is named at each call site.

**Proving it fires.** `test_retention_guard_live.py` (§8) builds a day that straddles
the cutoff — one row one microsecond after local midnight, one an hour younger than
the instant cutoff (anchored to the cutoff rather than to a clock hour, and clamped
below the day's end, so the split holds at any wall clock), plus a wholly
old and a wholly new day — twice, and deletes from both with the SAME registry entry
differing only in `grain`. The `instant` copy must split the day (2 deleted, 2 left);
the `day` copy must take the wholly old day and leave the straddling day whole (1
deleted, 3 left, oldest surviving row still the day's first microsecond). If the two
arms agreed the fixture would prove nothing, so that inequality is asserted too. The
source half runs the same control against typed `timestamptz` columns. The same
two-entry registry also goes through `plan()` and `verify()` on the intact fixture:
`plan()` must be able to see the difference before anything is deleted (1 row planned
at the day cutoff, 2 at the instant one) and each row of both must carry its own
entry's cutoff — a run-wide cutoff plans the same rows for both grains and is red
there. The two *different cutoffs* are compared EXACTLY, because one `plan()`/`verify()`
call resolves both entries in one transaction and `now()` is the transaction clock;
only the *is this the cutoff we expected?* comparison carries a `now()`-drift
tolerance, since a tolerance wide enough to span the time-of-day cannot separate a day
cutoff from an instant one in the first seconds of the local day (t_465c2d80).
`test_retention_registry.py` pins the cutoff's shape, the grain on every entry,
the day grain of the four relations a dbt test groups by a day, and that
`plan()`/`apply()`/`verify()` each call `cutoff_for` with the loop's own `item` as the
fourth argument (parsed from the AST, so `registry[0]` is red).

Measured on the slot, 2026-12-07 01:46:40 EST — an off-schedule instant:

* `--apply --days 32` ran with cutoff `2026-11-05 00:00:00-05` and deleted **0** rows:
  every row older than that boundary is currently held by the family rule (§3c), and
  the **14,761** rows of 2026-11-05 stayed whole. The instant rule at the same moment
  would have taken **24** of them — 9 `raw_online.order_events`, 14
  `raw_online.order_items`, 1 `raw_online.orders`, i.e. the 00:00–01:47 prefix of the
  day — and left 2026-11-05 split, which is the incident this section opens with.
  `--verify` afterwards reported every relation clean at the same day cutoff, and the
  next `grocery_complete_pipeline` run was green end to end: 405 dbt nodes,
  `ERROR=0`, `assert_timeclock_pairs` **PASS**.
* a replay of the same relation copied into a scratch schema with a 20-day window
  shows the deletion both ways, on real rows: the day cutoff removed **3,056** rows
  across 21 whole days and kept all **284** punches of the boundary day (2026-11-17);
  the instant cutoff removed **3,061** and left that day at **279**. The 20-day window
  is what puts the boundary inside the live data (the CLI refuses below 32 by design);
  the code path is `apply()` unchanged, so what differs between the two rows is only
  the grain.

### 3e-bis. A punch stream is deleted only with its trading day (t_f87dd254; verisim SEMA-35)

The day rule above makes one relation's day whole; it does not bind two RELATIONS
that cover the same trading day. `timeclock.events` has no FK edge to
`pos.transactions`, so the family rule (§3c) cannot see that a punch day's **sales**
are still there, and the chain rule (§3d) makes that happen far more often than one
held return suggests: a member's oldest recent-return sale pins their newer ledger
rows, those ledger rows hold their transactions (`pos.transactions` is their FK
parent), and the transaction holds its day's items. Measured on **test/107,
2026-12-30** (31-day source window, cutoff `2026-11-29 00:00-05`):
**13 punch-less trading days 2026-11-16…11-28** — `pos_rows` 1, 2, 13, 35, 31, 26,
68, 125, 273, 795, 501, 1,509, 2,257 against `punch_rows` 0 every day — while
`timeclock.events` min `event_dt` = `2026-11-29 00:58-05`; **prod/109 = 0**. verisim's
own `SEMA-35` ("a completed day with sales has a punch stream at all") reported them
above its `SEMA35_FLOOR` (2026-11-06). The EDW's raw layer carried the same band one
day earlier (`raw_timeclock.events` min 2026-11-28 vs `raw_pos.transactions` min
2026-11-15); data-lab asserted nothing on this direction until the dbt mirror below.
On 11-28 **2,156 of the
2,257** held transactions were pinned by `pos.loyalty_point_transactions` (chain
rule), 178 also had a return inside the window — so this is a **rolling** band inside
the 21-day return horizon, not closed residue: every day the cutoff advances makes
it again. A floor cannot legitimately contain a moving band (the check exists to
catch the head-of-window defect), so the prune is fixed instead.

**The rule.** `raw_timeclock.events` declares `day_hold_with: raw_pos.transactions`;

* `day_hold_guard_sql` adds `AND NOT EXISTS (SELECT 1 FROM <partner> hp WHERE
  (hp.<date_col> AT TIME ZONE 'America/New_York')::date = (t.event_dt AT TIME ZONE
  'America/New_York')::date)` to the DELETE and to the GUARDED count `--verify`
  reads. The unguarded plan count keeps the date predicate alone (plan is "older
  than the window"; `held` in the audit row is the difference). Both sides compare a
  local date in `BUSINESS_TIMEZONE`, never the session's `::date`.
* `_annotate_and_order` treats `day_hold_with` as a second ordering dependency, so
  the partner is deleted FIRST (raw: `raw_pos.transactions` index 20 <
  `raw_timeclock.events` 24; source: `pos.transactions` 20 < `timeclock.events` 24)
  and the guard reads the partner rows this run actually left behind. A day whose
  last sale is deleted in this run loses its punches in the same run.
* `without_absent` skips the held relation while its partner is absent (the guard
  names the partner table), the same "every relation its SQL names is there" rule
  that covers `parent` mode.
* `held_by` names the partner, so a held day reports `held=2,
  held_by=[raw_pos.transactions]` instead of an unexplained shortfall.

**Cost.** Only punch rows: 288–316 rows/day against 1,702–5,794
`pos.transactions` on the same slot. The band that formed before the fix cannot be
repaired (no punch row exists to reconstruct); the verisim-side floor is raised to
**2026-11-29** (verisim card `t_98abc60f`), and that band clears on its own clock:
the latest `pos.returns` row referencing any 11-16…11-28 transaction is
**`2026-12-11 23:30-05`** (655 transactions), so the first source run whose cutoff
(`today - 31`, local midnight) is past it is the **2027-01-12** run, and the
`raw_pos` (32-day) copy goes on **2027-01-13** — the floor can then return to
`1900-01-01`.

**Proving it fires.** `test_retention_guard_live.py` §9 builds a scratch schema —
an old sale held by a `returns` row inside the window with TWO punches on its
business day, an old sale that goes with two punches, and punches on a day with no
sale — on TEXT dates (EDW) and `timestamptz` (source), and calls `apply()` on a
list that gives `timeclock.events` FIRST, so the derived order does the work: the
order must be returns → transactions → events; the held day's sale and its two
punches survive; the free day's punches and the sale-less day go; the report reads
`planned 5 / deleted 3 / held 2, held_by [<transactions>]`; `verify` reports 0
remaining; the TEETH control (the same guarded count with `day_hold_with` stripped)
reports the 2 held punches as deletable; and one more run after the return ages out
takes the return, the sale and both punches together. `test_retention_registry.py`
check 30 pins the declaration, the mapped source names (`timeclock.events` /
`pos.transactions`), the SQL shape, both delete orders with a refuse-without-key
control, and the absent-partner skip.

**The EDW-side assertion (t_c44e95bd).** SEMA-35 had no data-lab mirror when the
band was found — the EDW stayed green on it, which is why only verisim's harness saw
it. `tests/assert_raw_trading_day_has_a_punch_stream.sql` (grocery,
`severity='error'`) now asserts the direction on the raw layer: every completed
business day (`America/New_York`, explicit `AT TIME ZONE` on the TEXT columns behind
the same `^[0-9]{4}-[0-9]{2}-[0-9]{2}` regex guard `date_expr` applies) on or after
the floor var `punchless_day_since` that has ≥1 `raw_pos.transactions` row must have
≥1 `raw_timeclock.events` row. **Same business day only** — a punch on a neighbouring
day does not satisfy it, because the prune works day by day and a ±N-day tolerance
would hide exactly the half day a bad cutoff deletes. The floor (`dbt_project.yml`,
default **2026-11-28**, the first raw punch day) excludes the closed band above:
measured on test/107, 2026-12-30, the test returns **0 rows** at the default floor and
**13** at `1900-01-01` (2026-11-15 … 2026-11-27, the same 8 … 1,611 sale counts, 0
punches each), and prod/109 returns **0** at any floor. It can go to `1900-01-01`
after the 2027-01-13 00:00 EDW run — the same clearance clock as the `SEMA35_FLOOR`
raise, with the test's own verdict as the condition. The test refs no model: it is
selected by `dbt_test_sources` (`--select source:*`) off its `source()` parents, the
way the source-level yml tests are, and `test_dbt_grocery_test_order.py` case 3d
models that edge (`source:*` selects a standalone test whose SQL reads a source).

### 3f. A relation whose state is DERIVED elsewhere is pruned WITH its re-derive (t_0e8e2bc7 → t_65c17e10)

Every rule above makes a row's **neighbourhood** atomic. None of them makes a
**derivation** atomic, and one relation in this registry is derived:

> `pos.loyalty_members.points_balance` = `SUM(points_earned - points_redeemed)` over
> the member's whole ledger (verisim HARD-43), and each ledger row's `balance_after` =
> that same running sum up to it (HARD-42).

Both are computed by the generator's batch writer, from the ledger it holds. Delete a
ledger row at the source and nothing re-derives either one: the survivors keep a
balance that still counts the deleted row, and the member column keeps it forever if
the member never shops again. That is not a hole a repair can close — the row that
carries the evidence is gone.

**Measured, and missed by every guard.** dev/106, 2026-12-07, one `--target source`
delete at 01:26:12 (window 31) took **one** row —
`32453747-007c-4757-bab0-0f4500000001`, 42 points, its member's *oldest*. That is a
legitimate **prefix** for the §3d suffix rule (no older row survived), and the result
was:

| check | offenders | shape |
|---|---|---|
| HARD-40 (sign / never negative) | 0 | — |
| HARD-42 (prefix sum from zero, `(COALESCE(transaction_dt,-inf), pt_id)`) | **76** | one member, constant **+42** on every surviving row |
| HARD-43 (`points_balance` = ledger total) | **1** | `84354ef6-…`: 4,940 vs 4,898 |

…and `assert_loyalty_points_balance` stayed **green**: it is PAIRWISE and carves out
each member's first surviving row, which is precisely the carve-out the suffix rule
relies on. A per-member constant shift is invisible to it *by construction*, so the
pairwise green was never evidence about the absolute form. The drift was still there
~5.7 h later (re-measured 12:10Z; the delete's `01:26:12` is `06:26Z`).

**The hold, and why it was necessary.** In 2026-12-07 there was NO source-side
re-derive to call: measured, 0 functions in `pos`/`control`/`public`; the recompute
lived in the generator (`settle_loyalty_ledger`), ran only for the members a batch
touched, and was reachable only through the generator. So `SOURCE_HELD` in
`apply_retention.py` named the relation and the source half never deleted it, at any
grain or window: the contract read, the window refusal and the FK parent guard all
still ran (a held child **keeps its transaction**, which is the source's own FK rule),
every other relation was pruned as before, and the EDW half was unchanged — it prunes a
mirror with no derived state over it. A run reported the hold in the log, the JSON
report and `--verify` (`skipped — held at source`), and `--table <held> --target
source` was a refusal. The price was **155** ledger rows and **149** `pos.transactions`
rows older than a 31-day cutoff (14 MB of ledger in a 561 MB source).

**The reversal (verisim 1ee373a, PR #114; t_fc63e4f3).** verisim now publishes the
entry point and states the obligation in its contract, so the hold is gone:

```sql
SELECT rows_rechained, redemptions_reduced, members_rebalanced
  FROM pos.rechain_loyalty_ledger(ARRAY[<member ids>]::uuid[]);
```

* it re-chains each named member's **surviving** rows from zero, in the ledger's one
  canonical order `(COALESCE(transaction_dt, '-infinity'), pt_id)`, and **clamps** a
  redemption the chain can no longer fund — the AMOUNT moves, so it can rewrite
  `points_redeemed`;
* it re-sets `pos.loyalty_members.points_balance` to the chain end, **0 when no row
  remains** (so a member whose rows were ALL taken must be in the list), `updated_at`
  only where the value changed; `tier` is deliberately untouched (a delete can only
  lower a balance, and the generator's tier rule is raise-only);
* set-based, **idempotent** (a second call writes 0/0/0), `SECURITY INVOKER`, delivered
  by `schema.sql`, migration `009_loyalty_rechain.sql` and a boot-time ensure — i.e. by
  the IMAGE, not by the data. `CONTRACT_VERSION` stays **1**: the key is additive and
  the reader is a `key -> value` dict.

**What the tool does now.** The delete and its repair are ONE transaction
(`apply_ledger_prune`):

1. `DELETE … RETURNING t.member_id`, deduped — the affected members come from the
   statement that took the rows, not from a second scan that could disagree with it
   (null member ids are dropped: they are not a chain anyone can re-derive). The
   statement is `delete_sql(item, family)`, i.e. the SAME FK/family/chain-guarded
   DELETE every other relation runs: the re-derive replaces the need to HOLD the
   relation, not the need to respect its neighbours. `t.` is required — the DELETE
   takes `USING pos.transactions`, which has a `member_id` of its own;
2. `SELECT pos.rechain_loyalty_ledger(ARRAY[…])` **immediately after** the delete, on
   the same cursor, same transaction — the function cannot commit on its own;
3. verisim's own **HARD-40/42/43** predicates are asserted on the source (the bodies
   are reproduced in `apply_retention.py` from
   `grocery/generator/sql/check_cross_schema_integrity.sql`, because a harness in
   another process cannot see this transaction's uncommitted rows) and the run commits
   only when all three are 0 — otherwise the delete AND the re-derive are rolled back
   together and the run refuses, quoting the offenders and the before-counts;
4. the call is recorded in the run's audit row (`ops.retention_runs.detail`): the three
   counts, every member id, the clamped rows, how many candidates the guards HELD
   (`held`, `held_by` — §3c holds a ledger row whose sale has an in-window return), and
   the before/after invariant counts.
   That is the only record of what the repair touched, and it is what a re-pull or a
   re-run needs;
5. when the function is **absent** — a slot whose image predates 1ee373a — `--apply`
   **FAILS CLOSED** with a refusal naming
   `control.generator_contract.source_delete_requires_rederive`. There is no fall-back
   to a hold: a prune without the repair is exactly the stranded drift this section is
   about. `SELECT to_regprocedure('pos.rechain_loyalty_ledger(uuid[])') IS NOT NULL`
   is the pre-flight: true on dev/106 and test/107 after their 2026-12-07 reimages
   (both now run images that include 1ee373a); a slot whose image predates it answers
   false, and there `--apply` refuses — which is the designed answer.

**The price the design charges is a trickle; the 155-row run was a DEFECT.** The
first `--apply` run after the reversal (`manual__t_65c17e10_first`, 2026-12-07,
31-day window) deleted **155** ledger rows and re-chained **115** members —
`rows_rechained` **6,854**, `redemptions_reduced` **40**, `members_rebalanced`
**80**, `clamped_rows_deleted` 0 — and left HARD-40/42/43 at **0** before and
after. **That run is not what the guarded design does, and its numbers are not the
policy's price.** The first deployed `apply_ledger_prune` called
`delete_sql(item)` with no registry, so `_statement` emitted no FK, no family
(§3c) and no chain (§3d) clause: it took 155 rows the family rule holds. Measured:
all 155 have a transaction that is family-recent — of the 445 transactions older
than the cutoff, **all 445 carry a return dated on or after it** (each has exactly
one return, none dated before the cutoff) — so the guarded candidate count at this
window is **0**.

* **Damage, measured.** 155 ledger rows (0.33 % of 46,807) removed one window
  early (transaction dates **2026-10-30…11-05** against a **2026-11-06** cutoff),
  40 redemption amounts clamped early and 80 member balances re-set early. Derived
  state stayed consistent (HARD-40/42/43 = 0/0/0, no FK orphan, no dbt identity
  broken): the absolute form is what HARD-42/43 assert, and the re-derive ran.
* **Recoverable.** The EDW raw mirror holds **156** `pt_id`s absent from the
  source ledger, **155** of them dated 2026-10-30…11-05 (25/38/10/20/8/34/20 per
  day, +1 on 11-06), with `points_earned`/`points_redeemed`/`balance_after`
  intact. Restoring them on a dev slot is a policy call; nothing depends on it.
* **Fixed in the same commit.** `delete_sql(item, family)` — plus
  `RETURNING t.member_id`, the `AmbiguousColumn` the unguarded version had masked
  (the DELETE takes `USING pos.transactions`, which has a `member_id` of its own).
  Both are pinned by check 26's AST assertions and their red controls, and by the
  live suite's family-held row.

The `redemptions_reduced = 40` above is the vendor clamp rewriting a business
amount (`points_redeemed`); it only moves for members whose surviving chain can no
longer fund every redemption. The card that published the function measured 0 on a
4-day scratch directory; on this 31-day window it is 40 rows of 46,807 (0.09 %).

**Idempotent in production, not only in a fixture.** The next run planned **0** ledger
rows (nothing older than the window) and deleted none — and a direct second call of the
function for the same 115 member ids (read back out of the audit row) answered
`0 / 0 / 0` with no `updated_at` and no row count moved. That is the property the
function promises, measured on the slot.

**Why the next nights will mostly plan 0.** The ledger is a child of `pos.transactions`,
so §3c's family rule applies to it: a ledger row is held while ANY member of its family
is inside the window, and a sale can be refunded up to 21 days after it. Measured on
dev/106: of the 445 transactions older than the 31-day cutoff, **all 445 carry a
return dated on or after it** (one each, none dated before the cutoff), so their ledger
rows are family-held — the guarded candidate count is **0**, and every run after the
fix took nothing. That is the policy working, not a regression: the re-enabled prune
takes the rows whose sale AND whose returns have aged out, which at a 31-day window is
a thin trickle. (A count of **434** appears in earlier notes: it is the number of
old transactions whose return is already older than the 21-day refund horizon,
`return_dt < now() - 21 days` — 445 minus the 11 returns dated 2026-11-16/17. The
family rule holds on `return_dt >= cutoff`, which is 445 of 445.)

**The one measured boundary: a clamp to exactly zero.** If a prune leaves a redemption
whose funding is entirely gone, the chain can fund 0 of it and the row becomes
(0 earned, 0 redeemed) — which HARD-40 flags BY DEFINITION (one direction per row).
Leaving it would be a permanent source-invariant violation that nothing would ever
repair, so the run deletes those rows and records the count and their ids as
`clamped_rows_deleted` in the same audit `detail`.

The predicate is deliberately **wider** than "the rows the call left all-zero": it is
`member_id IN (the members this run re-chained) AND points_earned = 0 AND
points_redeemed = 0 AND balance_after = 0`, so it also removes a pre-existing all-zero
row of one of those members, whether the call touched it or not. **That is an explicit
policy decision this tool makes** — the card mandates the re-derive and the clamp, not
the deletion of the zeroed row, and verisim's review of
`pos.rechain_loyalty_ledger` flagged the clamp's (0,0) output as exactly such a call —
and it is bounded to the members the run re-chained. HARD-42/43 are untouched by it: a
zero row contributes 0 to both. Measured on the first real run: **0** such rows (40
redemptions were cut back, none to zero). A reviewer should read `redemptions_reduced`
before concluding anything about HARD-40 from a scratch fixture.

**Proving it.** `test_retention_registry.py`'s check 26 pins the reversal and the
wiring: the hold is GONE (`SOURCE_HELD` and `held_count` absent, no entry carrying
`source_hold`), the source registry marks **exactly** the ledger with the re-derive
descriptor (contract key, function, call, member column, HARD-40/42/43), the asserted
invariants are the source's own predicates, the EDW still prunes the ledger with its
chain descriptor, `apply()` branches to `apply_ledger_prune(family=family)` **before**
it commits, the DELETE is `delete_sql(item, family)` and RETURNs a **qualified**
member id, the re-derive runs **after** it on the **same cursor**, and the invariants
are read after the repair and raised on; the pure refusal names the contract key when
the function is missing, `--table` narrowing keeps the re-derive, and a non-derived
relation carries no descriptor.

The wiring is read from the **AST**, not from `inspect.getsource` substrings. The
first version matched substrings, and `apply_ledger_prune`'s docstring names
`delete_sql(item, family)` and `RETURNING` — so mutating the code back to the
unguarded `delete_sql(item)` (the defect above) still printed "all passed", and so did
moving the invariant read above the DELETE. `prune_wiring_problems()` parses the
module and matches nodes; `prune_wiring_controls()` then feeds it **four mutations**
of the shipped source (unguarded DELETE, `family=None` at the call, unqualified
RETURNING, `after = before`) and fails unless each is reported. A pin that cannot fire
is not a pin. Measured on dev/106: **63/63**.

`test_retention_guard_live.py`'s `check_source_rederive` runs the REAL entry through the
REAL `apply()` against a scratch schema with a scratch function (the shipped one
operates on `pos.*`, so pointing it at a fixture would be wrong at best): the shipped
function is callable and answers `0/0/0` for an empty array; the source starts at
HARD-40/42/43 = 0; the prune deletes 3 rows, passes **exactly the deleted member's
uuid** to the function, records the call's counts on the run, and **leaves the fourth
row alone** — a second member whose transaction is OLD but whose RETURN is inside the
window, which §3c holds and which an unguarded DELETE would take (so the guard is
visible as a row count, not only as code); a second run deletes nothing, re-chains
nobody and calls nothing; and
the same entry pointed at a function that does not exist **REFUSES**, naming
`source_delete_requires_rederive`, with all four rows still there. Measured on dev/106:
**48/48**.

**The `LIVE_KEYS` decision.** `CONTRACT_VERSION` stays `1` because the key is additive
and the reader is a `key -> value` dict. `test_source_window_contract.py` gained
`source_delete_requires_rederive` in `LIVE_KEYS` (and in its static `CONTRACT` literal)
in the same commit that made `apply_retention.py` read it — so a publisher-side rename
reds the suite instead of silently disabling the fail-closed check. Measured on
dev/106 against the live 5-row table: **79/79**.

**Repairing what already drifted, before the function existed.** The one-off
`verisim/grocery/scripts/fix_loyalty_balance_after_source.sql` (verisim `3d5e184`,
sha256 `0bb29240…`) re-chained every member's survivor rows from zero and re-set
`points_balance`; where the chain could not fund a redemption it cut the **redemption
amount** back rather than leaving a negative balance. Applied to dev/106 on 2026-12-07
with a snapshot taken first (`ops.ledger_backup_20261207_t0e8e2bc7`): `UPDATE 3` ledger
rows (2 `balance_after`, 1 `points_redeemed` −42), `UPDATE 0` member rows, then
HARD-40/42/43 all **0** and a second pass writing nothing. It is no longer needed for
this class: `pos.rechain_loyalty_ledger` IS that repair, scoped to the members a delete
took, called by the delete. The script remains as the account of how the drift was
healed while the delete was off.

**What lifted the hold, in the end.** Exactly what this section asked for: a callable
source-side re-derive (`pos.rechain_loyalty_ledger(uuid[])`, verisim 1ee373a / PR #114)
plus a contract statement that an external delete requires it
(`source_delete_requires_rederive`). The tool reads the key, calls the function, asserts
the three invariants, and refuses when the function is absent — so the relation is
prunable at the source again, on an image that carries the function, and nowhere else.

**A note on the other source-side failures.** The same harness reports **SEMA-33**
(60 transactions whose header no longer agrees with its surviving lines, 2026-10-24…29)
and **SEMA-35** (13 days with sales and no punch stream, 2026-10-24…11-05). Both are
residue from deletes made before the family (§3c) and day (§3e) rules landed: the
offenders' own dates are ≥32 days old, but each family is held by a `pos.returns` row
still inside the window, and the dbt side quarantines both halves of the band
(`pos_header_lines_since` = 2026-10-30 for SEMA-33, §3c; `punchless_day_since` =
2026-11-28 for SEMA-35, `assert_raw_trading_day_has_a_punch_stream`, §3e-bis). They
are not repaired by this change and
are carded separately; HARD-40/42/43 are the checks this section is about.

Neither band is a standing population — both are on a clock. Measured on **dev/106,
2026-12-07** with the source's own SQL, using the cutoff arithmetic in §3c (a holding
row dated X goes on the first run on or after X + 32 days at the source's 31-day
window, X + 33 in the EDW's 32-day one):

| band | held rows | holding `pos.returns` | source clears | `raw_pos` clears |
|---|---|---|---|---|
| SEMA-33 | 60 headers, 2026-10-24…10-29 | 2026-11-06 … 2026-11-11 23:30-05 | **2026-12-13** | **2026-12-14** |
| SEMA-35 | 445 POS rows over 13 days, 2026-10-24…11-05 | 2026-11-06 … 2026-11-17 23:30-05 | **2026-12-19** | **2026-12-20** |

Every one of the 505 rows has such a return (0 rows without one in either band) and no
`inv.stockout_events` row is newer than its return, so the returns are the only thing
holding them. The dbt header test is a separate clock from both: it reads the EDW's own
population, measured 2026-12-07 at var = `1900-01-01` as **75** offenders — 53 of the
SEMA-33 60 plus 22 transaction ids the source no longer holds at all (raw residue with
its own returns; the failing set's raw returns run to 2026-11-09 23:30-05, the 53's
maximum, while the 22 raw-only ids run to 2026-11-05) — so it can go green on the
2026-12-12 EDW run, before the source's last family goes. That is why its var's
condition is a green run of the test rather than a date (`dbt_project.yml`).

**The relation a BOOT re-creates: `pos.price_history` (t_58ba4f1d).** §3f's rule is
about a VALUE derived by the generator from rows a prune removed. This one is coarser:
the generator re-created the ROWS themselves on every start, so the source prune was a
treadmill.

`pos.seed_price_history` walked 90 days of backdated `price_history` whenever **no row
was older than 90 days** — precisely the state a 31-day prune leaves. Measured on
dev/106, 2026-12-07: the 13:03 source run deleted **4,455** rows older than the
2026-11-06 cutoff (and 155 ledger rows, which did not return — §3f's re-derive); the
container was recreated at 13:32 (`first_run=0`) and by **13:50** 4,455 rows were back
with `min(changed_at)` **2026-09-08** (exactly 90 days) and nothing older. It was not
one restart: the source DB's `ops.retention_runs` records **4,455 planned, 4,455
deleted** on each of 2026-12-01, 12-05, 12-06 and three times on 12-07 (00:02, 07:13,
13:03). And it was the only relation of the run that deleted at all — the dry run
immediately before this card's apply planned **12,270 rows across 15 relations**,
every other one held by §3c's family guard (0 deleted), while `pos.price_history` has
no registry child for anyone to hold it.

**The fix, and why the entry stays.** verisim `4527b0f` (PR #116, t_a8d65c28) makes the
seed a ONE-TIME BOOTSTRAP: it inserts the walk only when `pos.price_history` is EMPTY.
A prune leaves the window's rows behind, so the table is non-empty and a start writes
nothing, while a fresh database still gets the full 90 days. So `pos.price_history`
stays in the **SOURCE** registry — no hold, no reversal, no `SOURCE_HELD` — and the boot
log is how a reader tells which predicate the image carries: `INFO models.pos —
price_history is not empty; skipping bootstrap seed` on a fixed image (measured on
`sha256:f1db2c01…`, 2026-12-07, and again on a generator restart at 19:57:46Z). An image
older than 4527b0f brings the treadmill back; the answer is to move the image, not to
hold the relation in this tool (the rows are re-created, not derived).

**Proved end to end, and `--verify` stays honest.** dev/106, 2026-12-07, 19:57Z:
`--target source --verify` read `FAIL … pos.price_history 4,455 STILL THERE` (rc 1);
`--apply --target source --allow-source-delete` took the 4,455 (planned = deleted;
every other relation 0 deleted, held); `--verify` returned rc 0;
`supervisorctl restart generator` at 19:57:46Z logged the skip line and left the count
at **19,893** with `min(changed_at)` `2026-11-07 00:00` and **0** rows below the cutoff;
`--verify` was rc 0 again. An ordinary restart can no longer make the nightly
`apply → verify` red on this relation. The band was dumped before the delete
(`/root/ph_band_t_58ba4f1d.csv.gz` on dev/106, 4,455 rows, 145 KB) because it is
mirrored nowhere: `raw_pos.price_history` held 12,466 rows with `min(changed_at)`
2026-11-07, so none of the 4,455 had an EDW copy — they were 34 to 90 days old, outside
both windows, and existed only because of the seeded treadmill.

### 3g. The re-derive is MIRRORED into the EDW (t_228c84fa)

§3f makes the source's delete and its repair ONE transaction. It does not make the EDW's
copy of that relation agree with the repaired source, and no ingest route can: the relation
is landed by an **incremental** route watermarked on `created_at`, while the repair
REWRITES `balance_after` — and can cut `points_redeemed` by the clamp — **in place**. A
rewrite keeps `created_at`, so the ingest copied each row once and from then on the EDW
holds the generation that was current at that instant. The EDW copy drifts into a
**mixture of generations**, and it does so quietly: a per-member constant shift is
invisible to a pairwise test by construction (§3f), so the green test was never evidence
about the absolute form.

**Measured, dev/106 2026-12-09.** The source's `pos.loyalty_point_transactions` held
**45,748** rows and was pairwise-consistent — the nightly prune had re-chained it (the
source's `ops.retention_runs` records 1,092 rows deleted on 12-08 and 1,446 on 12-09, each
with the re-derive in `detail`). Raw `raw_pos.loyalty_point_transactions` held **47,720**
rows (the EDW keeps a day more): across the 28 affected members **215** rows no longer
existed at the source, and **1,939 of the 1,969** rows both sides shared carried a
different `balance_after`. `assert_loyalty_points_balance` reported **29** rows, and every
one is a member's NEWEST row carrying the generation the source had when it was read,
against a predecessor read before an earlier prune. The source, the staging model and the
test were all correct; the EDW copy was the mixture. ONE `full` reload of the relation
(45,748 distinct rows landed vs 45,748 advertised) took the assertion to **0** — same
staging model, same test.

So `grocery_retention` ends with a **mirror**, `refresh_rederived`, running
`tools/refresh_rederived_relations.py`: it reloads every relation in
`apply_retention.SOURCE_REDERIVE` (today `raw_pos.loyalty_point_transactions` alone)
through that relation's own ingest route with `strategy="full"` — the operator heal path
(`grocery_ingest_api.ingest_table`), so the read, the paging and the reconciliation are the
ingest's, not a second implementation of them. **A reload, not a wider window:** the shift
is ABSOLUTE — the chain is re-chained from zero, so it moves rows the ingest read weeks
ago, and no watermark, lookback or reach can reach them. Only re-reading the relation can,
and only the source can compute the values its repair wrote. "Full" here means TRUNCATE
then re-read from the retention floor to far-future, not "the whole source table": the
start is floored at `grocery_retention_raw_days`, because an unfloored reload would refill
history the policy already deleted — including children whose parents it deleted
(t_dcc91646).

**What it refuses** — all of it before anything is truncated, because a reload truncates
first:

* a `--table` that is not in `SOURCE_REDERIVE`: **rc 2, before any connection is opened**
  (`raw_pos.transactions` is not a relation the prune re-derives, and reloading it would be
  an unasked-for truncate);
* a source it **cannot count**: a blind reload truncates before finding out what the source
  will serve;
* a source that reports **0 rows**: an empty or half-provisioned source must not empty the
  EDW copy and heal nothing.

**It carries the row's PARENTS with it.** A mirror moves the child's read instant forward,
so the routes it references must move forward too — `REFERENCING_ROUTES` is the ingest's
declaration of exactly that, and it reads child-first for this reason. Measured on dev/106
2026-12-09 08:11Z: mirroring the ledger alone left one row (`5adb77a4-…`, parent
transaction `49e61a70-…`, both written 01:57 ET) whose parent had not been read since
06:01Z, and `assert_loyalty_activity_uses_business_clock` reported 2 rows over it. So after
the reload the tool re-reads each referenced route the way ITS OWN registry entry says
(incremental stays incremental — only the re-derived relation needs a reload), **parents
last, in a TOPOLOGICAL order**. Today that is six routes:
`pos_loyalty_point_transactions → pos_loyalty_members → pos_customers → pos_transactions →
hr_employees → hr_locations`.

The order is topological and **not a DFS pre-order** (t_7182a9d9): a pre-order is a
topological order only while the ancestor graph is a tree, and today's is not one. The
subgraph reachable from the re-derived route is **6 routes and 6 edges** — a tree of six
nodes would have five — and it already contains a diamond: `hr_locations` is reachable by
two paths, `pos_transactions → hr_locations` and
`pos_transactions → hr_employees → hr_locations`, so `pos_transactions` has two parents.
The first version was a pre-order over each node's parents in sorted order; on the fixture
above (`A→B, A→C, B→D, C→D`) it emitted `A, B, D, C` and read the parent `D` before the
child `C`, which re-opens the same orphan class. The two orders agree on today's graph only
by the TIE-BREAK: the pre-order visits `hr_employees` before `hr_locations`, which happens
to be a valid topological order. Walk the same parents in reverse-sorted order and it emits
`pos_loyalty_point_transactions → pos_transactions → hr_locations → hr_employees`, violating
the edge (`hr_employees`, `hr_locations`) — so today's agreement is alphabetical, and a
rename or an edge move would end it. That is why the scope is read from the registry
instead of hardcoded. The implementation is Kahn's algorithm over the subgraph reachable
from the re-derived route, with the old pre-order kept only as the TIE-BREAK: only a shape
where the pre-order emits a parent before its child is reordered. Today's diamond is not
that shape — the tie-break happens to save it, which is why today's six-route order is
unchanged. A cycle in `REFERENCING_ROUTES` is a `RuntimeError`, not an order. The module
docstring and `read_order()`'s docstring say the same thing — the graph is not a tree and
the diamond is already here, not a future risk (corrected by 24cce78 under t_09ed0fc0).

**The gate, the report, the timeout.** `verify_source >> refresh_rederived` — the mirror is
the one task behind the source half's verify, and it must never run against a source whose
prune did not commit its repair (the delete commits only with HARD-40/42/43 at 0, §3f). The
task writes `/opt/airflow/data/retention-refresh.json`, named by `--run-id '{{ run_id }}'`
from the DAG, with one entry per relation: `status` (`refreshed` / `refused` / `failed`),
`source_rows`, the rows written, and the parent routes it covered. Its `execution_timeout`
is **60 minutes**, above the DAG's 30-minute default and the same override
`apply_raw_retention` and `apply_source_retention` carry, because it re-reads the ledger (a
full reload) plus its five referenced routes. `--dry-run` and `--table`
make it safe to rehearse by hand:

```bash
# what would be reloaded, nothing written
docker exec airflow-worker python /opt/airflow/dags/tools/refresh_rederived_relations.py --dry-run
```

**The failure that made it red 2/2 while every other task was green (t_ede10b7c).** Under
Airflow 3 a task subprocess sees
`AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=airflow-db-not-allowed:///`
(`supervisor.py:block_orm_access` rewrites it), and the SQLAlchemy this image ships rejects
the hyphen in that scheme — so **merely importing** `airflow` raised `ArgumentError: Could
not parse SQLAlchemy URL from given URL string`, and `route_of()` imports
`grocery_ingest_api`, which imports `airflow.operators.python`. Measured on dev/106
2026-12-13: `refresh_rederived` failed 2/2 at `grocery_ingest_api.py:104`, before this tool
did any work, with every other task in the run green (they never import airflow). So the
tool rewrites the sentinel **at import**, not in `main()` — every path into
`grocery_ingest_api` is lazy, and a late rewrite would leave a future caller that never
reaches `main()` exposed — to a parseable, never-connecting DSN
(`postgresql+psycopg2://blocked@127.0.0.1:1/blocked`). The metastore stays blocked exactly
as Airflow intended: this tool never opens it, and an accidental connect fails as fast as
the sentinel would. `airflow_db_not_allowed:///` is NOT an option — SQLAlchemy then fails
on the unknown dialect at engine construction.

**Proving it.** `test_retention_registry.py` check 27 pins the mirror: the tool exists,
reads `SOURCE_REDERIVE`, asks for `strategy="full"` **at the call site** (from the AST,
with the kwarg-drop mutation as its control, because the literal also sits in the module
docstring), the DAG runs it, and `source_verify >> refresh` gates it. Check 28 pins the DSN
rewrite as a mechanism, so it runs anywhere — no airflow, no database, no slot. Check 29
exercises `read_order()` on the diamond fixture (`A → B → C → D`, against the old
pre-order's `A → B → D → C`) and on the deployed graph's 73 edges: the six-route order
above, 0 edges violated, and a deliberately reversed copy reported as broken. Measured on
db8a223: **71/71**.

### 4. A relation that is not loaded yet is skipped, not a crash

Provisioning and the e2e both `drop schema raw_* cascade` and load again, and a slot on a
stale source image never gets the relations its API does not serve. The first scheduled
run after such a cycle failed outright (`plan`, test/107 2026-11-15 18:17:
`psycopg2.errors.UndefinedTable: relation "raw_pos.transactions" does not exist`). Every
mode on **both** halves now asks the catalog which relations exist and skips the absent
ones, dropping them from the parents' guard clauses as well — a `NOT EXISTS` against an
absent table is the same crash one level down. The report names what was skipped
(`absent_relations`), so a green run on a half-loaded slot is explainable rather than
silent.

The two halves fail differently and the fix has to cover both:

* **EDW** — the count/delete SQL runs against a relation the ingest has not created
  yet: `UndefinedTable`, mid-`plan()` (the measured failure above).
* **source** — `preflight_source_columns` reads `information_schema`, which has no
  columns for a table that does not exist, so an absent relation reads as *every
  column it names is missing* and the run refuses with a sentence about a schema
  mismatch. Pruning by presence before the preflight is what makes that check mean
  what it says (t_010b12d5).

A run that can see none of the layer it is responsible for is not an error: it reports
nothing to do yet (`absent_relations` = the whole registry, 0 rows planned) and exits 0.
That is the shape a fresh provision's catch-up run must have, and it is what
`e2e-testing/full-cycle.sh` phase 6 now asserts instead of hoping for.

**Presence is a snapshot, and the layer is being built underneath it.** A parent-mode
entry has no business date of its own — its statement is `parent_key IN (SELECT … FROM
<parent>)` — so it needs BOTH ends present, and an entry is skipped when either is
missing. That was learned the hard way: on test/107 the catch-up `plan` asked the
catalog at 00:17:45.97, was told 21 relations were absent and 7 present, and then died
on `raw_pos.transactions` — a relation its own snapshot had just called present a
moment before (the ingest had created `raw_pos.loyalty_point_transactions` and not yet
its parent). Every count/delete/verify statement therefore runs inside a savepoint and
an `UndefinedTable` (SQLSTATE 42P01) skips that relation with a note instead of the
run: the same red-for-a-table-that-is-not-there-yet defect, one timestamp later.

`apply` commits per relation, so a skipped one costs nothing already deleted; the JSON
report carries `"skipped": "relation absent"` on the row, and `verify` uses the same
field so a green verify on a half-built slot cannot be read as "the delete reached
everywhere".

### 5. The run waits for the loads, because it deletes what they write

`grocery_retention` opens with `wait_for_loads_at_rest` (`loads_at_rest`): a
reschedule sensor that returns true only when no `grocery_ingest_api` /
`grocery_complete_pipeline` / `grocery_dbt` run is running or queued in the metadata DB.
`grocery_dbt` is in `LOAD_DAGS` because of the mirror (§3g): `refresh_rederived` TRUNCATEs
the re-derived relation before re-reading it, and a dbt run holding that relation is the one
reader a truncate must not overlap. The umbrella triggers `grocery_dbt`, so on a normal tick
this costs nothing — it is the manual run it protects.

This is the other half of §4, and it is the half that makes a fresh slot's run
*correct* rather than merely non-crashing. The ingest lands a table's whole source
history into `raw_*`; the policy deletes the part outside the window. Serialised,
the trim sticks. Overlapped, on test/107 2026-11-15 19:29 ET:

* `plan` was green (the absent relations were skipped), `apply_raw_retention`
  deleted 1,301 rows from the five relations the ingest had already created, and
  `verify` then found rows older than the cutoff in one of them — the ingest's
  COPY of that table landed after the delete. A green plan and a red verify is the
  worst combination available: it reads as "the policy ran".
* the source half has the same shape from the other side: it deletes rows the
  ingest is reading, and the ingest's reach guard counts what the source held when
  its window started.

`mode="reschedule"` means the wait costs no worker slot, and `timeout=3h` is sized
to dev/106's 85-minute ingest: a wait that long is a load problem, not a busy slot.
Unpausing a scheduled DAG still fires the catch-up run immediately; it now waits
instead of racing (`e2e-testing/full-cycle.sh` phase 6 drains it and asserts it
ended `success`).

### Proving the guard fires

Two suites, both plain scripts (no pytest):

```bash
# offline: the edges, the derived order, the window floor, the dbt drift
python3 airflow/dags/tests/test_retention_registry.py

# live: the guard FIRES — a scratch schema, a parent outside the window and a child
# inside it, HELD and named in the report; then the child ages out and both go; then
# an orphan is found and pruned
docker exec airflow-worker python /opt/airflow/dags/tests/test_retention_guard_live.py

# the ingest side of the floor: the clamp, the date-only shape, and the refusal of a
# DAG-param window that lies entirely below the window (needs the worker image)
docker exec airflow-worker python /opt/airflow/dags/tests/test_ingest_retention_floor.py

# the published contract read through the READER, against the real table: the four key
# spellings, contract_version, the floor arithmetic, and the refusal at window < min.
# REQUIRE_SOURCE_CONTRACT=1 turns "no source here" from a skip into a failure — the e2e
# cycle sets it, because that is the run where the source is guaranteed up.
docker exec -e REQUIRE_SOURCE_CONTRACT=1 airflow-worker \
  python /opt/airflow/dags/tests/test_source_window_contract.py
```

The live suite prints the held line and asserts on it, and it touches only
`retention_selftest` (created and dropped in the run). The ingest suite opens no
connection at all — it exercises the two helpers `grocery_ingest_api` builds its windows
from.

**The e2e cycle runs these through the battery (t_9f0a2072).** `full-cycle.sh`
**phase 8a-vii** executes `run_all.py --tier static --tier worker` in
`airflow-worker` with `REQUIRE_SOURCE_CONTRACT=1`, so `test_retention_registry.py`
and `test_source_window_contract.py` are gates without anyone typing them; the live
half (`test_retention_guard_live.py`) runs in **phase 8b-iv** as part of
`--tier live`. The phase fails on a non-zero exit and quotes the battery's
`TOTAL:` line, so a red guard is visible in the cycle log and not only inside
`verify_seed.out`. Run the commands above by hand when you want one suite's full
output.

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

* The DAG runs daily at **05:00 UTC** (= 00:00 ET in EST, UTC-5; 01:00 ET in EDT,
  UTC-4 — Airflow's cron is UTC here, see `airflow/README.md`), after the 00:00 UTC
  pipeline run and clear of the 06:00 one, `max_active_runs=1` (retention is a
  writer).
* `--max-rows` (default 5,000,000) refuses a plan larger than it: a window typo that
  would take a whole table is a failure, not a delete. `--days 0` is refused outright.
* Dry-run any change to the registry first:
  `docker exec airflow-worker python /opt/airflow/dags/tools/apply_retention.py --profiles-dir /opt/airflow/dbt --dry-run --days 32`
  (a dry run below the floor is allowed and reports what that policy would take; only
  `--apply`/`--verify` are refused below it)
* Adding a table to the registry is a policy change: it needs a `date_col` that is
  genuinely a business event time and the relation must be a fact table. Its position in
  the list does not matter for correctness — both halves derive the delete order from
  their FK graph (the source from `pg_constraint`, the EDW from `RAW_FK_EDGES`) — but a
  new table with children needs its edges added there, or the EDW deletes the parent
  first and the suite's drift check fails (t_dcc91646).
