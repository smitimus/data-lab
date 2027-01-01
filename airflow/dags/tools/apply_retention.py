#!/usr/bin/env python3
"""
apply_retention.py — delete-by-date retention for the grocery EDW (t_bfeb43d3)
=============================================================================

    # what would go, for the policy window (30 days)
    python /opt/airflow/dags/tools/apply_retention.py --dry-run

    # do it, and write the audit rows
    python /opt/airflow/dags/tools/apply_retention.py --apply

    # prove it: nothing older than the cutoff is left
    python /opt/airflow/dags/tools/apply_retention.py --verify

WHY THIS EXISTS
---------------
Nothing on either slot ever deleted anything. `dbt --full-refresh` is not
retention — it re-materialises the *current* window of what raw already holds —
so every day the generator ever produced was kept in raw and again in the
intermediates, forever. On 2026-11-15 that was 15 GB of EDW on dev/106 against
8 GB free, and 97 % of it was raw + intermediate (`mart` was 148 MB).

The lever is therefore the RAW layer, and only the raw layer:

* `raw_*` are dlt-landed TABLES. Delete a row here and it is gone; nothing
  regenerates it (the ingest watermark is forward-only on the max loaded date).
* `intermediate` and `mart` are `+materialized: table` rebuilt from raw on every
  `dbt run`, so deleting there is a no-op that costs a full rebuild — its window
  is *inherited* from raw, by construction. See docs/RETENTION.md.
* `staging` is views (no storage), `snapshot` is small append-only SCD2.

WHAT IS DELIBERATELY NOT IN THE REGISTRY
----------------------------------------
Dimension / current-state tables are never in this registry and must never be
added: `products`, `departments`, `coupons`, `combo_deals`, `customers`,
`loyalty_members`, `suppliers`, `stock_levels`, `supplier_delivery_schedules`,
`employees`, `locations`, `trucks`. They are the *current* value of a thing, not
an event: aging one out deletes the entity, and every fact that joins to it
loses its dimension. A row's `created_at` on a dimension is when the entity was
first created, not when anything happened, so a date cutoff is meaningless there.

SAFETY
------
* Every relation is named in this file (REGISTRY) — never derived from argv —
  so a table cannot be deleted from a typo on the command line.
* All raw columns are TEXT (dlt landed them as text). The cutoff comparison
  casts them to timestamptz behind a regex guard, so one malformed value cannot
  abort the whole statement and cannot be silently deleted either: a value that
  does not start with a date is simply not matched.
* `--max-rows` (default 5,000,000) refuses a run whose plan exceeds it. A window
  typo (`--days 0`) that would take the whole table is a failure, not a delete.
* One transaction per relation, and the row count is read back and recorded in
  `ops.retention_runs` per relation, so the audit trail is the row count that was
  actually deleted rather than the number the plan predicted.
* `--target source` (the verisim source DB) is DRY-RUN ONLY unless
  `--allow-source-delete` is passed, and even then it refuses a window below the
  generator's published contract. That mirror is written by the generator's own
  backfill, so what makes a delete there permanent is the generator's OWN bound:
  `control.generator_contract.min_source_retention_days` (t_6bd8199e) is the
  smallest window that cannot touch a day the generator may still write, and
  `--days` below it is a REFUSAL, not a warning. An unreadable contract (a
  container that has not published it yet, or a source DB that predates it) is
  also a refusal — the safe direction is not deleting the history of a source
  whose writer cannot be bounded. See docs/RETENTION.md. The connection is built
  from the `VERISIM_DB_*` variables the ingest already uses (same defaults, same
  service name), so no separate DSN has to be configured on a slot; `--dsn` and
  `VERISIM_SOURCE_DSN` override it.

THE FOREIGN-KEY CONTRACT (t_dcc91646)
-------------------------------------
Both halves delete children before parents and hold a parent back while a child
still names it. The source half reads that graph from `pg_constraint`; the raw
layer has no constraints at all, so `RAW_FK_EDGES` declares the same edges and
the order is DERIVED from it (`apply_raw_graph`) rather than hand-kept. Two
window rules go with it:

* the EDW's window must stay ABOVE the source's (`--days 32` against the source's
  31). The ingest can re-read anything the source still holds, so a tighter EDW
  window leaves a permanent band in which a child the source can still serve is
  older than the cutoff while its parent is not. `--apply`/`--verify` REFUSE a
  window below that floor;
* `--prune-orphans` repairs what the pre-guard runs already broke (10,561 rows on
  test/107): child rows whose parent this policy has deleted. It deletes nothing
  by date and is reported, like every other mode, per relation.

…and a family is deleted whole or not at all (t_713d0342). Holding the parent while
the child survives is FK-safe but not enough: on test/107 2026-11-30 the source half
held `pos.transactions` `a640fd4a` (subtotal 14.74) by ONE line of 7.82 and deleted
its sibling, so the header no longer agreed with its lines — the row verisim's
`SEMA-33` went red on. A row is now deleted only when NOTHING in its family (the
connected component of the registry's edges: its descendants, plus the subtree of
every ancestor) is inside the window. The held rows come back on a later run, so the
window converges per family instead of per row. `family_guard_sql` documents how the
predicate is built (and why it is uncorrelated).

…and a DAY is deleted whole, or not at all (t_b3ab4bc4). The family and chain rules
make a row's *neighbourhood* atomic; this one makes its *day* atomic, because the
cutoff used to be an instant (`now() - make_interval(days => N)`) over relations whose
integrity invariant is per day. Measured on dev/106, 2026-12-07: an off-schedule EDW
apply at 01:25:16 with the 32-day window cut `raw_timeclock.events` at
`2026-11-05 01:25:16-05` and deleted the two `clock_in` rows of 11-05 while their
`clock_out` siblings survived, which reddened `assert_timeclock_pairs` on the next run
(`FAIL 2`, critical tier). Before the day-grain fix below the nightly DAG missed this
only by LUCK — it is scheduled at 05:00 UTC (`0 5 * * *`, evaluated in UTC), which is
00:00 ET in EST (UTC-5) and 01:00 ET in EDT (UTC-4), so its EST cutoffs landed at
`00:00:0x` local, on a day boundary (measured EST cutoffs `00:00:03.5`…`00:00:06.9`,
every one taking exactly one whole day) — while an EDT night lands at `01:00:0x`,
inside the day; and a manual run, a DST shift from 00:00 to 01:00, a scheduler slip or
a day whose first punch is after the slip breaks the luck. So the cutoff is now
**truncated to the start of the business day**
(`cutoff_sql`), every registry entry declares its `grain`, and the audit row records
the instant each relation was actually cut at. The price is at most 23 hours of extra
retention per relation and it is the safe direction: the day that is kept is kept
whole.

…and a PUNCH STREAM is deleted only with its trading day (t_f87dd254; verisim
SEMA-35). The family (§3c) and chain (§3d) rules hold a slice of an OLD trading day
back — an old transaction whose return is still inside the window, and by the chain
rule every later ledger row of that member, which in turn holds their transactions —
while `timeclock.events` has no FK edge to `pos.transactions` and those days' punches
were deleted as soon as the cutoff passed them. On test/107 that left **13 punch-less
trading days 2026-11-16 … 2026-11-28** with 1…2,257 surviving POS rows each, above
verisim's `SEMA35_FLOOR` and with `prod/109` at 0 (measured 2026-12-30). The trade is
one relation: `raw_timeclock.events` declares `day_hold_with: raw_pos.transactions`,
and its delete refuses any row whose business day still has a row in the partner AFTER
the partner's own delete (`day_hold_guard_sql`) — so the partner is ordered first and
a day loses its punches only when it has no sales left. It costs the punch rows of
those days only: 288–316 rows/day, against 1,702–5,794 transactions/day on the same
slot.

…and a relation whose DERIVED state lives in another table is pruned only together
with the source-side re-derive that repairs it (t_0e8e2bc7 → t_65c17e10). The three
rules above make a row's neighbourhood atomic and the chain rule keeps the identity
BETWEEN consecutive rows, but neither can keep an ABSOLUTE one. verisim DERIVES two
things from `pos.loyalty_point_transactions`: each surviving row's `balance_after`
(its HARD-42 — the member's running sum from zero) and
`pos.loyalty_members.points_balance` (its HARD-43 — the member's ledger total). Delete
a member's OLDEST row and every survivor keeps a balance that still counts it, and no
later row records what was there. Measured on dev/106 2026-12-07 after ONE row (42
points, `32453747-007c-4757-bab0-0f4500000001`) was taken by the `t_8c0c6bbf` proof
run: HARD-42 **76** offenders (one member, constant delta +42) and HARD-43 **1**
member (`84354ef6-…`: 4,940 against a ledger total of 4,898), still there ~5.7 h later
with every dbt test GREEN — `assert_loyalty_points_balance` is PAIRWISE and carves out
each member's first surviving row, which is exactly the carve-out the chain rule
relies on, so it cannot be evidence for the absolute form. The relation was therefore
HELD at the source (`SOURCE_HELD`, t_0e8e2bc7), because no source-side entry point
existed to recompute either column.

The hold is lifted. verisim 1ee373a (PR #114) publishes that entry point and states
the obligation in `control.generator_contract`:

    source_delete_requires_rederive = pos.rechain_loyalty_ledger(uuid[])

So the source half prunes the ledger again, and every prune carries its repair:

* the DELETE collects the affected members from the statement itself
  (`RETURNING member_id`, deduped) — not a second scan, which could disagree with
  what was actually taken;
* `pos.rechain_loyalty_ledger(ARRAY[…])` runs in the SAME transaction, immediately
  after the delete (the function cannot commit on its own). It re-chains each named
  member's survivors from zero in `(COALESCE(transaction_dt, '-infinity'), pt_id)`
  order, cuts back a redemption the chain can no longer fund — the AMOUNT moves, it
  can rewrite `points_redeemed` — and re-sets `points_balance`, to 0 when no row
  remains. Set-based and idempotent: a second call writes 0/0/0. The counts and the
  member ids are recorded in the run's audit row (`detail`), because they are the
  only record of what the repair touched;
* the run then asserts verisim's own HARD-40/42/43 predicates on the source and
  COMMITS only when all three are 0; otherwise the whole prune is rolled back. A
  redemption the clamp cuts to exactly zero leaves a (0 earned, 0 redeemed) row that
  HARD-40 flags BY DEFINITION (one direction per row). So every all-zero row of a
  member this run re-chained is deleted in the same transaction and recorded as
  `clamped_rows_deleted` — ANY such row, pre-existing or left behind by the clamp:
  the predicate is deliberately wider than "the rows the call zeroed" (§3f of
  `docs/RETENTION.md`). HARD-42/43 are untouched by that delete: a zero row
  contributes 0 to both;
* the function ships in the image, not the data: `to_regprocedure` answers false on
  a source whose image predates 1ee373a, and there `--apply` FAILS CLOSED with a
  refusal that names `source_delete_requires_rederive` instead of deleting and
  leaving the drift. There is no silent fall-back to the old hold.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import quote

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

# The EDW connection is resolved by `tools/edw.py`, the ONE owner of the EDW
# credential (t_e80cce98): it yaml-loads dbt's own profiles.yml, renders the
# `env_var(...)` password and refuses an empty credential. This imports it rather
# than forking it, so a rotation cannot reach this consumer and miss another.
#
# Imported defensively so this module stays importable WITHOUT the runtime stack:
# the registry and the SQL it builds are pure, and
# `airflow/dags/tests/test_retention_registry.py` checks them on a host that has no
# psycopg2/pyyaml at all. A missing driver must fail at connect() time with a
# sentence, not at import time with a traceback.
try:
    from edw import PROFILES_DIR, PROFILE_NAME, connect  # noqa: E402
except Exception:  # pragma: no cover - the static-check path
    PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
    PROFILE_NAME = "grocery"

    def connect(*_args, **_kwargs):
        raise RuntimeError(
            "the EDW credential owner (`tools/edw.py`) is not importable here — "
            "retention runs inside the airflow worker image (`docker exec "
            "airflow-worker python /opt/airflow/dags/tools/apply_retention.py …`)")


DEFAULT_RAW_DAYS = 32
# THE CUTOFF'S GRAIN (t_b3ab4bc4)
# --------------------------------
# A retention window is a length of time, but what it ages out is not: every relation
# in this registry is a per-DAY fact feed, and the dbt tests that assert its integrity
# group by a day (`assert_timeclock_pairs` by `(employee_id, event_date)`,
# `assert_lost_sales_ledger_matches_event_feed` by `(location, product, demand_date)`).
# So the cutoff is truncated to the start of the day and a day is deleted whole or not
# at all. `"instant"` — the old rule, `now() - N days` to the microsecond — is kept
# expressible per entry (the registry carries `grain`), but it is only correct for a
# relation whose invariant is row-sized, and no relation here is.
#
# The day is the BUSINESS day, and the models' `event_dt::date` groups in the session
# timezone, so this names the zone explicitly instead of inheriting it: on every slot
# the EDW's `TimeZone` is America/New_York (from `TZ` in `global.env`, written into
# `postgresql.conf` at initdb), and the live suite asserts the two agree rather than
# assuming it.
BUSINESS_TIMEZONE = "America/New_York"
GRAIN_DAY = "day"
GRAIN_INSTANT = "instant"
CUTOFF_GRAINS = (GRAIN_DAY, GRAIN_INSTANT)
DEFAULT_GRAIN = GRAIN_DAY
# The smallest window that cannot race the generator's own backfill (its published
# `min_source_retention_days` today). Used only when `--target source` is given no
# `--days` AND the contract is unreadable — in which case an --apply run refuses
# anyway; a dry run then prints a plan at the documented minimum instead of at the
# EDW's 32, which would be refused.
DEFAULT_SOURCE_DAYS = 31
# …and the EDW's window must stay ABOVE the source's (t_dcc91646). The ingest can
# re-read anything the source still holds, so a tighter EDW window leaves a band in
# which a child the source can still serve is older than the EDW cutoff while its
# parent is not — permanently, because the parent is never re-read. Measured on
# test/107: EDW 30 against source 31, and 639 stockout events dated Oct 15/16
# re-entered raw 25 minutes after the 30-day run had deleted their parents.
MIN_EDW_OVER_SOURCE_DAYS = 1
DEFAULT_MAX_ROWS = 5_000_000
AUDIT_SCHEMA = "ops"
AUDIT_TABLE = "retention_runs"
# PostgreSQL `undefined_table`. A relation the ingest has not created yet (or one
# the catalog snapshot saw a moment before the statement did) is this, not a
# defect in the run: see `exec_or_absent`.
UNDEFINED_TABLE = "42P01"

# Every relation is `schema.table` in the EDW, and the same relation exists in the
# verisim source under `table`'s own schema (raw_pos.transactions -> pos.transactions).
#   mode="date"   -> delete rows whose `date_col` is older than the cutoff
#   mode="parent" -> no business date of its own (a bare line-item child); delete
#                    rows whose `parent_key` matches a parent row older than the
#                    cutoff. Children come before parents in this list.
#   grain         -> WHICH cutoff the entry cuts on (t_b3ab4bc4). `"day"` truncates
#                    `now() - N days` to the start of the business day, so a whole
#                    day is deleted or none of it; `"instant"` is the old, tighter
#                    rule. Declared on EVERY entry so the choice is visible where it
#                    applies — see "A DAY IS DELETED WHOLE, OR NOT AT ALL" above and
#                    `cutoff_sql`. Every relation here carries a per-day integrity
#                    invariant (a day's punches pair, a day's ledger matches its event
#                    feed, a day's schedules are the roster), so every one is `"day"`;
#                    the registry test refuses `"instant"` without a `note` saying why.
RELATION_REGISTRY: tuple[dict, ...] = (
    # --- POS ---------------------------------------------------------------
    {"rel": "raw_pos.transaction_items", "date_col": "transaction_dt",
     "grain": "day"},
    {"rel": "raw_pos.return_items", "date_col": "return_dt", "grain": "day"},
    # `created_at` is NOT a business date on these raw tables: dlt lands the API
    # rows and a full-refresh rewrites the table, so created_at is the LOAD time
    # (measured on test 2026-11-15: min(created_at) = 2026-10-25 on every table
    # while its business dates reach back to 2026-09-25). A retention rule on it
    # is a silent no-op — the point of the dry run that found this. The points
    # ledger has no date of its own, so it ages with its transaction (and goes
    # before it: children first).
    {"rel": "raw_pos.loyalty_point_transactions", "mode": "parent",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id",
     "parent_date_col": "transaction_dt", "grain": "day",
     # A CHAIN, not a bag of independent rows: `balance_after` is the running
     # balance of the member's priced rows in `(transaction_dt, pt_id)` order, so
     # deleting an INTERIOR row makes every surviving row after it unreconcilable
     # forever (t_8c0c6bbf). See `chain_guard_sql`.
     "chain": {"partition": "member_id", "tiebreak": "pt_id"},
     "note": "300 of 54,677 rows carry a NULL transaction_id (points earned "
             "without a purchase) and are therefore never deleted"},
    {"rel": "raw_pos.transactions", "date_col": "transaction_dt", "grain": "day"},
    {"rel": "raw_pos.returns", "date_col": "return_dt", "grain": "day"},
    # THE SOURCE PRUNE HERE IS A TREADMILL UNLESS THE GENERATOR'S SEED IS A
    # ONE-TIME BOOTSTRAP (t_58ba4f1d). `pos.seed_price_history` used to walk 90
    # days of backdated rows whenever no row was older than 90 days — exactly the
    # state a 31-day prune leaves — so a restart undid the delete: measured on
    # dev/106 2026-12-07, 4,455 rows below the 2026-11-06 cutoff were deleted at
    # 13:03, the container was recreated at 13:32 (first_run=0) and by 13:50 4,455
    # rows were back (min(changed_at) 2026-09-08), and the audit table records
    # 4,455 planned+deleted on 12-01, 12-05, 12-06 and three times on 12-07.
    # verisim 4527b0f (PR #116, t_a8d65c28) seeds only when the table is
    # EMPTY, so the entry STAYS — the prune now holds, and the boot log says which
    # predicate the image carries. A pre-4527b0f image brings the treadmill back;
    # do not answer that with a SOURCE_HELD (§3f: the rows are re-created by the
    # generator, not derived from rows a prune removed).
    {"rel": "raw_pos.price_history", "date_col": "changed_at", "grain": "day",
     "note": "the SOURCE prune survives a restart only while the generator seeds "
             "this relation just when it is EMPTY (verisim 4527b0f); a pre-4527b0f "
             "image re-seeds 90 days whenever no row is older than 90 days"},
    # --- online ------------------------------------------------------------
    {"rel": "raw_online.order_items", "date_col": "placed_dt", "grain": "day"},
    {"rel": "raw_online.order_events", "date_col": "event_dt", "grain": "day"},
    {"rel": "raw_online.orders", "date_col": "placed_dt", "grain": "day"},
    # --- store ordering ----------------------------------------------------
    {"rel": "raw_ordering.store_order_items", "mode": "parent",
     "parent": "raw_ordering.store_orders", "parent_key": "order_id",
     "parent_date_col": "order_dt", "grain": "day"},
    {"rel": "raw_ordering.store_orders", "date_col": "order_dt", "grain": "day"},
    # --- fulfillment -------------------------------------------------------
    {"rel": "raw_fulfillment.items", "mode": "parent",
     "parent": "raw_fulfillment.orders", "parent_key": "fulfillment_id",
     "parent_date_col": "started_at", "grain": "day"},
    # `started_at`, not `created_at`: see the note on the points ledger — on a raw
    # table created_at is the load time. started_at is the pick's own time
    # (populated on 6,849/6,849 rows on test, reaching back to 2026-09-28).
    {"rel": "raw_fulfillment.orders", "date_col": "started_at", "grain": "day"},
    # --- transport ---------------------------------------------------------
    {"rel": "raw_transport.load_items", "mode": "parent",
     "parent": "raw_transport.loads", "parent_key": "load_id",
     "parent_date_col": "departed_at", "grain": "day"},
    {"rel": "raw_transport.loads", "date_col": "departed_at", "grain": "day"},
    # --- inventory ---------------------------------------------------------
    {"rel": "raw_inv.receipt_items", "date_col": "received_dt", "grain": "day"},
    {"rel": "raw_inv.receipts", "date_col": "received_dt", "grain": "day"},
    {"rel": "raw_inv.stockout_events", "date_col": "event_dt", "grain": "day"},
    {"rel": "raw_inv.shrinkage_events", "date_col": "recorded_at", "grain": "day"},
    {"rel": "raw_inv.dsd_delivery_items", "date_col": "delivery_date",
     "grain": "day"},
    {"rel": "raw_inv.dsd_deliveries", "date_col": "delivery_date", "grain": "day"},
    {"rel": "raw_inv.short_ship_events", "date_col": "event_dt", "grain": "day"},
    {"rel": "raw_inv.supplier_credit_memos", "date_col": "submitted_dt",
     "grain": "day"},
    {"rel": "raw_inv.sku_demand_daily", "date_col": "demand_date", "grain": "day",
     "note": "the generator ACCUMULATES into a row while the day is inside the "
             "ingest reach; a day old enough to be outside it is safe to drop"},
    # --- labour / clock ----------------------------------------------------
    {"rel": "raw_hr.schedules", "date_col": "scheduled_date", "grain": "day"},
    # THE PUNCH STREAM AGES WITH ITS TRADING DAY (t_f87dd254; verisim SEMA-35).
    # `timeclock.events` has no FK edge to `pos.transactions`, so the family rule
    # (§3c) cannot see it: an old day whose transactions are held by a return or the
    # chain rule kept its sales and lost its punches as soon as the cutoff passed.
    # Measured on test/107 2026-12-30: 13 punch-less trading days 2026-11-16…11-28
    # (1…2,257 POS rows each, 0 punches; `pos.transactions` min 11-16 vs
    # `timeclock.events` min 11-29). `day_hold_with` names the partner whose day the
    # rows may not leave: no punch of day D is deleted while ANY `pos.transactions`
    # row of day D survives the same run (`day_hold_guard_sql`), and the partner is
    # ordered first (`_annotate_and_order`). A day with no sales left still leaves
    # the window on schedule.
    {"rel": "raw_timeclock.events", "date_col": "event_dt", "grain": "day",
     "day_hold_with": "raw_pos.transactions",
     "note": "a day with sales has a punch stream: held while any pos.transactions "
             "row of that business day survives (SEMA-35, t_f87dd254)"},
    # --- pricing / ads -----------------------------------------------------
    {"rel": "raw_pricing.ad_items", "mode": "parent",
     "parent": "raw_pricing.weekly_ads", "parent_key": "ad_id",
     "parent_date_col": "start_date", "grain": "day"},
    {"rel": "raw_pricing.weekly_ads", "date_col": "start_date", "grain": "day"},
)

# Relations that are DERIVED from the same registry for the verisim source DB.
# The source schemas mirror the EDW's raw_* schemas minus the prefix, with the
# same column names (verified on test 2026-11-15: pos.transactions.transaction_dt,
# inv.stockout_events.event_dt), so the mapping is a name transform, not a table.
SOURCE_SCHEMA_MAP = {
    "raw_pos": "pos",
    "raw_online": "online",
    "raw_ordering": "ordering",
    "raw_fulfillment": "fulfillment",
    "raw_transport": "transport",
    "raw_inv": "inv",
    "raw_hr": "hr",
    "raw_timeclock": "timeclock",
    "raw_pricing": "pricing",
}

# …but "same column names" is only true for the columns the API PROJECTS, and the
# source is a normalised schema while dlt lands a flattened payload. Five child
# tables therefore have no business date at all on the source side, and the first
# real `--target source --dry-run` died on the very first one
# (`column "transaction_dt" does not exist` on pos.transaction_items — measured on
# test 2026-11-15, t_6bd8199e). They are children of a parent that DOES carry the
# date, so the fix is the parent mode this registry already supports, not a new
# concept.
#
# Keyed by the EDW relation name so the two registries stay comparable entry for
# entry; applied BEFORE the schema-name mapping, so `parent` is mapped exactly
# like every other entry.
SOURCE_OVERRIDES: dict[str, dict] = {
    # pos.transaction_items has transaction_id + product_id/quantity/… and no
    # transaction_dt: it ages with its transaction (and goes first: children first).
    "raw_pos.transaction_items": {"mode": "parent",
                                  "parent": "raw_pos.transactions",
                                  "parent_key": "transaction_id",
                                  "parent_date_col": "transaction_dt"},
    "raw_pos.return_items": {"mode": "parent",
                             "parent": "raw_pos.returns",
                             "parent_key": "return_id",
                             "parent_date_col": "return_dt"},
    "raw_online.order_items": {"mode": "parent",
                               "parent": "raw_online.orders",
                               "parent_key": "order_id",
                               "parent_date_col": "placed_dt"},
    "raw_inv.receipt_items": {"mode": "parent",
                              "parent": "raw_inv.receipts",
                              "parent_key": "receipt_id",
                              "parent_date_col": "received_dt"},
    "raw_inv.dsd_delivery_items": {"mode": "parent",
                                   "parent": "raw_inv.dsd_deliveries",
                                   "parent_key": "dsd_delivery_id",
                                   "parent_date_col": "delivery_date"},
}

# THE SOURCE-SIDE RE-DERIVE a delete on a DERIVED-STATE relation must call
# (t_65c17e10; verisim 1ee373a / PR #114 publishes the function and states the
# obligation in `control.generator_contract`). Keyed by the EDW relation name, like
# the registry, and applied by `resolve_registry` the same way `SOURCE_OVERRIDES` is —
# so the EDW entry stays exactly as it is (a raw mirror has no derived state over it
# and needs no re-derive).
#
# The test is not "does this table look dangerous" but "does something DERIVE a value
# from the rows this delete would remove, and can that value be re-derived
# afterwards". `pos.loyalty_point_transactions` fails the second half on its own —
# verisim derives each surviving row's `balance_after` (HARD-42) and the member's
# `points_balance` (HARD-43) from the whole chain, and a prefix delete shifts every
# survivor by a constant that no later row records — and passes it only with the
# published function: `apply_ledger_prune` collects the members from the DELETE's own
# `RETURNING`, calls the function in the SAME transaction, and asserts HARD-40/42/43
# before it commits. A source image without the function is a REFUSAL
# (`source_rederive_refusal`), never a silent fall-back to a hold.
SOURCE_REDERIVE: dict[str, dict] = {
    "raw_pos.loyalty_point_transactions": {
        "contract_key": "source_delete_requires_rederive",
        "function": "pos.rechain_loyalty_ledger(uuid[])",
        # The members travel as text and are cast per element: the delete's
        # `RETURNING member_id` is a uuid, and a `text[] -> uuid[]` cast does not
        # exist, so `unnest(...)::uuid` is the one place the conversion happens.
        "call": ("pos.rechain_loyalty_ledger("
                 "ARRAY(SELECT unnest(%(members)s::text[])::uuid))"),
        "member_col": "member_id",
        "invariants": ("HARD-40", "HARD-42", "HARD-43"),
    },
}


# --------------------------------------------------------------------------- #
# The raw layer's foreign keys (t_dcc91646)
# --------------------------------------------------------------------------- #
# dlt lands the raw layer as TABLES WITH NO CONSTRAINTS, so no catalog in the EDW
# can tell this tool which relation holds which — and retention is the only thing
# that deletes rows there, so it is the only thing that can break an edge. A
# per-relation date delete orphans a child whose own date is inside the window
# while its parent's is not: a return may be dated up to 21 days after the sale it
# refunds, and an order event is hours after the order was placed. Measured on
# test/107 2026-11-15, one 30-day EDW run left 9,736 `raw_pos.return_items` ->
# `raw_pos.transactions`, 639 `raw_inv.stockout_events` -> `raw_online.orders`,
# 167 `raw_online.order_events` -> `raw_online.orders` and 19
# `raw_inv.supplier_credit_memos` -> `raw_inv.short_ship_events`; the next
# `grocery_ingest_api` run then REFUSED the 806 online ones as "a parent this load
# did not land", and nothing about it was timing-specific.
#
# WHAT THIS TUPLE IS. The raw payload IS the verisim schema, flattened: same
# relations, same key column names, plus each child's copy of its parent's business
# date. So the authoritative edge list is that schema's foreign keys, restricted to
# the relations this registry deletes — and that is what
# `airflow/dags/tests/test_retention_registry.py` checks this tuple against, in both
# directions, deriving the committed statement of the same edges from the dbt
# staging `relationships` tests (`models/staging/*.yml`). A new FK there without a
# decision here fails the suite; an edge here that dbt does not test is listed in
# `EDGES_WITHOUT_DBT_TEST` with its reason and fails the suite the moment dbt gains
# the test.
#
# WHY A MAP AND NOT THE REGISTRY ORDER. On the source half the running order was
# hand-kept and wrong — `pos.transaction_items` was listed before `pos.return_items`
# and the first delete raised ForeignKeyViolation (t_6159aa95). The EDW has no FK
# to raise, so the same mistake there is silent: a parent deleted before its child
# leaves an orphan instead of an error. The order is therefore DERIVED from this
# tuple by `apply_raw_graph`, and the tuple itself is checked against the catalog.
RAW_FK_EDGES: tuple[dict, ...] = (
    # --- POS ---------------------------------------------------------------
    {"child": "raw_pos.transaction_items", "fk_col": "transaction_id",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id"},
    {"child": "raw_pos.return_items", "fk_col": "return_id",
     "parent": "raw_pos.returns", "parent_key": "return_id"},
    {"child": "raw_pos.return_items", "fk_col": "transaction_item_id",
     "parent": "raw_pos.transaction_items", "parent_key": "item_id"},
    # Not an FK at the source — `pos.return_items` has no `transaction_id` — but the
    # payload flattens the return's transaction onto the line, and the 9,736-row
    # class above is exactly this edge.
    {"child": "raw_pos.return_items", "fk_col": "transaction_id",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id"},
    {"child": "raw_pos.returns", "fk_col": "transaction_id",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id"},
    {"child": "raw_pos.loyalty_point_transactions", "fk_col": "transaction_id",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id"},
    # --- online ------------------------------------------------------------
    {"child": "raw_online.order_items", "fk_col": "order_id",
     "parent": "raw_online.orders", "parent_key": "order_id"},
    {"child": "raw_online.order_events", "fk_col": "order_id",
     "parent": "raw_online.orders", "parent_key": "order_id"},
    # --- store ordering ----------------------------------------------------
    {"child": "raw_ordering.store_order_items", "fk_col": "order_id",
     "parent": "raw_ordering.store_orders", "parent_key": "order_id"},
    # --- fulfillment -------------------------------------------------------
    {"child": "raw_fulfillment.items", "fk_col": "fulfillment_id",
     "parent": "raw_fulfillment.orders", "parent_key": "fulfillment_id"},
    {"child": "raw_fulfillment.orders", "fk_col": "store_order_id",
     "parent": "raw_ordering.store_orders", "parent_key": "order_id"},
    # --- transport ---------------------------------------------------------
    {"child": "raw_transport.load_items", "fk_col": "load_id",
     "parent": "raw_transport.loads", "parent_key": "load_id"},
    {"child": "raw_transport.load_items", "fk_col": "fulfillment_id",
     "parent": "raw_fulfillment.orders", "parent_key": "fulfillment_id"},
    {"child": "raw_transport.load_items", "fk_col": "store_order_id",
     "parent": "raw_ordering.store_orders", "parent_key": "order_id"},
    # `inv.receipts.load_id` is not an FK at the source (a receipt can arrive
    # without a load), but when it is populated the load row is its parent.
    {"child": "raw_inv.receipts", "fk_col": "load_id",
     "parent": "raw_transport.loads", "parent_key": "load_id"},
    # --- inventory ---------------------------------------------------------
    {"child": "raw_inv.receipt_items", "fk_col": "receipt_id",
     "parent": "raw_inv.receipts", "parent_key": "receipt_id"},
    {"child": "raw_inv.stockout_events", "fk_col": "online_order_id",
     "parent": "raw_online.orders", "parent_key": "order_id"},
    {"child": "raw_inv.stockout_events", "fk_col": "pos_transaction_id",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id"},
    {"child": "raw_inv.supplier_credit_memos", "fk_col": "short_ship_id",
     "parent": "raw_inv.short_ship_events", "parent_key": "short_ship_id"},
    {"child": "raw_inv.dsd_delivery_items", "fk_col": "dsd_delivery_id",
     "parent": "raw_inv.dsd_deliveries", "parent_key": "dsd_delivery_id"},
    {"child": "raw_inv.short_ship_events", "fk_col": "fulfillment_id",
     "parent": "raw_fulfillment.orders", "parent_key": "fulfillment_id"},
    {"child": "raw_inv.short_ship_events", "fk_col": "fulfillment_item_id",
     "parent": "raw_fulfillment.items", "parent_key": "item_id"},
    # --- pricing -----------------------------------------------------------
    {"child": "raw_pricing.ad_items", "fk_col": "ad_id",
     "parent": "raw_pricing.weekly_ads", "parent_key": "ad_id"},
)

# Edges with no dbt `relationships` test to derive them from, with the reason each
# one is still enforced here. The suite REQUIRES this set to be exactly the declared
# edges minus the ones staging tests: an entry here whose edge dbt has since gained
# a test is a stale exemption, and an edge dbt does not test that is missing here is
# an unreviewed hole.
EDGES_WITHOUT_DBT_TEST: dict[tuple[str, str], str] = {
    ("raw_pos.return_items", "raw_pos.transactions"):
        "the payload carries the return's transaction_id; pos.return_items has no "
        "such column at the source, so there is no FK to test (9,736 orphans "
        "measured after the first EDW run)",
    ("raw_inv.receipts", "raw_transport.loads"):
        "inv.receipts.load_id is nullable and not a source FK (a receipt can arrive "
        "without a load); no staging relationships test exists",
}


# --------------------------------------------------------------------------- #
# The full-mirror hold (t_2fa53569)
# --------------------------------------------------------------------------- #
# `RAW_FK_EDGES` above is the retention guard's edge list. The OTHER writer that
# deletes rows from the raw layer is the ingest's `full` strategy: it TRUNCATEs the
# relation and reloads whatever the source route serves. The two disagreed about
# what must be kept, and on test/107 2026-12-31 that asymmetry orphaned 120 children:
#
#   * the EDW retention (32 days, 00:00 EST) HELD 8 `raw_fulfillment.orders` rows
#     below its cutoff — 3 of them because 120 surviving `raw_inv.short_ship_events`
#     children named them (`ops.retention_runs` planned 8 / deleted 0);
#   * the SOURCE retention (31 days, +1 minute) deleted those 3 parents, and the
#     00:24 full reload of `fulfillment.orders` TRUNCATEd the raw table and reloaded
#     only what the source still served. The 3 parents vanished while the 120
#     children stayed -> `relationships_stg_inv_short_ship_events_fulfillment_id…`
#     and `…fulfillment_item_id…` (error severity) FAIL 120, and the pipeline's
#     `prune_orphans` then deleted the 120 children plus 30 credit memos as orphans;
#   * the same edge exists for every `full` parent: `raw_fulfillment.items` (named by
#     `short_ship_events.fulfillment_item_id`), `raw_ordering.store_orders`,
#     `raw_transport.loads` (named by `raw_inv.receipts.load_id`), and
#     `raw_pricing.weekly_ads`.
#
# The seam is the reload — not the staging test and not the prune. A `full` load is
# a mirror of what the source serves, but it is not a second retention policy: it
# must not drop a row a surviving raw child still names. That is the same condition
# the retention guard holds a parent on (`blocking_children_sql`), over the same
# edge list, so the two writers cannot disagree about a parent. The reload keeps
# those rows across its TRUNCATE and puts back the ones the source did not serve;
# a row the source dropped that NOTHING references is still dropped, so the mirror
# keeps its job. A child relation that is absent is skipped (to_regclass first) for
# the same reason `plan()` asks the catalog: a reseed or an older source image
# leaves holes, and a load must not die on one.
#
# What this does NOT do: it does not keep a row the source pruned merely because the
# family rule held it with no children naming it. Nothing references such a row, so
# no FK is broken and no dbt test can see the difference; the family rule is a
# convergence property of the EDW's DELETE, not a claim against the source.


def _q_rel(rel: str) -> str:
    """`schema.table` → `"schema"."table"` (identifiers are fixed, never user text)."""
    return ".".join(f'"{part}"' for part in rel.split("."))


def full_reload_hold_edges(rel: str, edges=None) -> list[dict]:
    """The FK edges that make `rel` a PARENT, i.e. what a TRUNCATE of it could orphan.

    Derived from `RAW_FK_EDGES`, never from a second list: `RAW_FK_EDGES` is the
    edge contract the staging `relationships` tests are checked against
    (`airflow/dags/tests/test_retention_registry.py`), so a new FK lands in both
    places at once. A self-edge (a relation that is its own parent) and duplicate
    (child, fk, parent_key) entries are dropped. `edges=` lets a scratch-schema test
    pass its own remapped edge (the live suite's shape).
    """
    out: list[dict] = []
    seen: set[tuple[str, str, str]] = set()
    for edge in (RAW_FK_EDGES if edges is None else edges):
        if edge["parent"] != rel or edge["child"] == rel:
            continue
        key = (edge["child"], edge["fk_col"], edge["parent_key"])
        if key in seen:
            continue
        seen.add(key)
        out.append(edge)
    return out


def hold_referenced_parents(conn, rel: str, temp_table: str | None = None,
                            log=print, edges=None) -> dict | None:
    """Copy the rows of `rel` a surviving raw child names into a session temp table.

    Called BEFORE a `full` reload TRUNCATEs `rel`. Returns
    `{"table", "rows", "children"}` or None when there is nothing to hold (no
    incoming edge, no child relation present, or no referenced row).

    The condition is READ FROM THE DATA as it stands: `EXISTS (a child row)` over
    every edge in `full_reload_hold_edges(rel)`, with no date bound — retention's
    `blocking_children_sql` holds a parent on exactly "a surviving child exists",
    so the mirror and the policy agree row for row. A NULL/empty FK never matches
    (`= NULL` is not true), which is what keeps the nullable-parent children
    (`inv.receipts.load_id`, the DSD half of `short_ship_events`) from holding
    anything.
    """
    edges = full_reload_hold_edges(rel, edges)
    if not edges:
        return None
    name = temp_table or ("_hold_" + rel.replace(".", "_"))
    with conn.cursor() as cur:
        present = []
        for edge in edges:
            cur.execute("SELECT to_regclass(%s)", (edge["child"],))
            if cur.fetchone()[0] is None:
                continue
            present.append(edge)
        if not present:
            return None
        cond = " OR ".join(
            f"EXISTS (SELECT 1 FROM {_q_rel(e['child'])} c "
            f"WHERE c.\"{e['fk_col']}\" = p.\"{e['parent_key']}\")"
            for e in present
        )
        cur.execute(f'DROP TABLE IF EXISTS "{name}"')
        cur.execute(
            f'CREATE TEMP TABLE "{name}" AS '
            f'SELECT p.* FROM {_q_rel(rel)} p WHERE {cond}'
        )
        cur.execute(f'SELECT count(*) FROM "{name}"')
        rows = cur.fetchone()[0]
        if not rows:
            cur.execute(f'DROP TABLE IF EXISTS "{name}"')
    conn.commit()
    if not rows:
        return None
    children = sorted({e["child"] for e in present})
    log(f"  holding {rows} row(s) of {rel} a surviving child still names "
        f"({', '.join(children)}) — the full reload will keep them if the source "
        f"no longer serves them (t_2fa53569)")
    return {"table": name, "rows": rows, "children": children}


def restore_held_parents(conn, rel: str, held: dict | None, pk_col,
                         log=print) -> int:
    """Put back the held rows a `full` reload did not land (by primary key).

    Called AFTER the pages are loaded. Rows the source served are already in the
    table (the PK check skips them); the rest are re-inserted with the columns both
    the temp table and the raw table carry — a column a mid-load schema-drift ALTER
    added stays NULL on a held row rather than failing the insert. `_sdc_*` audit
    columns come back with their ORIGINAL values: the row came from that earlier
    extraction, and rewriting the clock would be a lie about when it was read.

    Returns the number of rows re-inserted.
    """
    if not held:
        return 0
    name = held["table"]
    pks = [pk_col] if isinstance(pk_col, str) else list(pk_col)
    with conn.cursor() as cur:
        cur.execute(f'SELECT * FROM "{name}" LIMIT 0')
        temp_order = [d[0] for d in cur.description]
        schema, table = rel.split(".", 1)
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            " WHERE table_schema = %s AND table_name = %s",
            (schema, table),
        )
        raw_cols = {r[0] for r in cur.fetchall()}
        # Every temp-table column the raw table also carries, in temp order.
        cols = [c for c in temp_order if c in raw_cols]
        missing = [c for c in pks if c not in cols]
        if missing:
            raise RuntimeError(
                f"cannot restore held rows of {rel}: primary key column(s) "
                f"{missing} are not in the hold table ({name})"
            )
        col_sql = ", ".join(f'"{c}"' for c in cols)
        sel_sql = ", ".join(f'h."{c}"' for c in cols)
        key_match = " AND ".join(f'r."{c}" = h."{c}"' for c in pks)
        cur.execute(
            f'INSERT INTO {_q_rel(rel)} ({col_sql}) '
            f'SELECT {sel_sql} FROM "{name}" h '
            f'WHERE NOT EXISTS (SELECT 1 FROM {_q_rel(rel)} r WHERE {key_match}) '
            f'ON CONFLICT DO NOTHING'
        )
        restored = cur.rowcount
        cur.execute(f'DROP TABLE IF EXISTS "{name}"')
    conn.commit()
    if restored:
        log(f"  restored {restored} held row(s) of {rel} the full reload could not "
            f"serve (kept for the children that name them — t_2fa53569)")
    return restored


def preflight_source_columns(conn, registry: list[dict]) -> list[str]:
    """Every table/column this registry will reference, checked against the DB.

    A registry entry is written against the EDW's *shape* (a flattened payload
    where every child carries its parent's business date). The source is a
    normalised schema, so an entry can be well-formed, mapped to the right
    schema, and still name a column that does not exist there — which is exactly
    what `--target source` did before this check existed: an UndefinedColumn
    traceback in the middle of `plan()`, after some relations had already been
    counted. A preflight makes it one sentence naming every missing column, and
    it runs before anything is deleted.
    """
    wanted = []
    for item in registry:
        schema, _, table = item["rel"].partition(".")
        if is_parent_mode(item):
            p_schema, _, p_table = item["parent"].partition(".")
            wanted.append((schema, table, item["parent_key"]))
            wanted.append((p_schema, p_table, item["parent_key"]))
            wanted.append((p_schema, p_table, item["parent_date_col"]))
        else:
            wanted.append((schema, table, item["date_col"]))
    schemas = sorted({w[0] for w in wanted})
    with conn.cursor() as cur:
        cur.execute(
            "SELECT table_schema, table_name, column_name "
            "  FROM information_schema.columns "
            " WHERE table_schema = ANY(%s)", (schemas,))
        have = {(row[0], row[1], row[2]) for row in cur.fetchall()}
    return sorted({f"{s}.{t}.{c}" for (s, t, c) in wanted if (s, t, c) not in have})


def apply_source_graph(conn, registry: list[dict]) -> list[dict]:
    """Give every source entry its FK children, then return children-first order.

    The source is a real schema with foreign keys; dlt's raw tables have none. The
    two things that follow are done from the CATALOG rather than from a hand-kept
    list, because a hand-kept order is what failed here: the registry's EDW order
    puts `pos.transaction_items` before `pos.return_items`, which is correct where
    there are no constraints and a `ForeignKeyViolation` where there are.

      1. each entry is annotated with the registry relations that reference it
         (`blocking_children`), so `count_sql`/`delete_sql` can refuse to delete a
         parent that still has a child;
      2. the list is ordered so every child is processed before its parent.

    The guard is keyed on the FK's own referenced column, never on the parent's
    primary key. Three of the 28 source relations have a COMPOSITE primary key
    (`fulfillment.orders` and `online.orders` are `(fulfillment_id, order_id)`,
    `inv.sku_demand_daily` is `(location_id, product_id, demand_date)`), and every FK
    into them points at ONE column of it — `online.orders.order_id` is referenced by
    `online.order_items`, `online.order_events` and `inv.stockout_events`. The first
    version compared the FK's parent column against `pk_cols[rel][0]`, i.e. against
    whichever PK column the catalog happened to return first, so whether a parent was
    guarded at all depended on catalog row order. Measured on test/107 2026-11-15:
    that order happened to favour all three, so the two implementations agree on the
    full registry (12 guarded relations, 22 FKs — probe in this card's handoff); the
    `pk_unsupported` flag meant to refuse composite-PK parents was checked BEFORE the
    graph set it, so it could never fire, and it would have been wrong if it had:
    a composite-PK parent is guardable exactly when its FKs are single-column.

    What is NOT guardable is a multi-column FK: `NOT EXISTS (... bc.<one column> = ...)`
    cannot express it, and the old code dropped such FKs silently (they did not match
    `array_length(conkey, 1) = 1`), which is the same hole one level down. Those are
    now a REFUSAL.
    """
    rels = {entry["rel"] for entry in registry}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT cn.nspname || '.' || c.relname AS child, ca.attname AS child_col, "
            "       pn.nspname || '.' || p.relname AS parent, pa.attname AS parent_col, "
            "       array_length(k.conkey, 1) AS ncols "
            "  FROM pg_constraint k "
            "  JOIN pg_class c  ON c.oid  = k.conrelid "
            "  JOIN pg_namespace cn ON cn.oid = c.relnamespace "
            "  JOIN pg_class p  ON p.oid  = k.confrelid "
            "  JOIN pg_namespace pn ON pn.oid = p.relnamespace "
            "  JOIN pg_attribute ca ON ca.attrelid = k.conrelid  AND ca.attnum = k.conkey[1] "
            "  JOIN pg_attribute pa ON pa.attrelid = k.confrelid AND pa.attnum = k.confkey[1] "
            " WHERE k.contype = 'f' "
            "   AND k.conrelid <> k.confrelid")
        fks = []
        composite_fks = []
        for child, child_col, parent, parent_col, ncols in cur.fetchall():
            if child not in rels or parent not in rels:
                continue
            if ncols and ncols > 1:
                composite_fks.append(f"{child} -> {parent} ({ncols} columns)")
            else:
                fks.append((child, child_col, parent, parent_col))

    if composite_fks:
        raise SystemExit(
            "REFUSED: the source DB has composite foreign key(s) into relations "
            f"this registry deletes: {', '.join(sorted(composite_fks))}. The "
            "parent guard is a single-column `NOT EXISTS`, so these cannot be "
            "honoured; deleting would raise a ForeignKeyViolation mid-run, after "
            "earlier relations were committed. Add explicit handling before "
            "enabling the source delete on that schema (t_6159aa95).")

    for entry in registry:
        entry.pop("blocking_children", None)
        entry["blocking_children"] = [
            {"rel": child, "fk_col": child_col, "pk_col": parent_col}
            for child, child_col, parent, parent_col in fks
            if parent == entry["rel"]
        ]

    return _annotate_and_order(registry, "source DB's")


def _annotate_and_order(registry: list[dict], what: str) -> list[dict]:
    """Children-first delete order for an already-annotated registry.

    An entry is emitted once every registry relation that references it has been
    emitted. Deterministic (registry order breaks ties), and a cycle is a refusal
    rather than a guess. Shared by both halves: the EDW's edges are DECLARED
    (`RAW_FK_EDGES`, the raw layer has no catalog) and the source's are read from
    `pg_constraint` — the ordering rule is the same and must stay the same, because
    the two halves delete the same relations hours apart.
    """
    order = [entry["rel"] for entry in registry]
    by_rel = {entry["rel"]: entry for entry in registry}
    emitted: list[str] = []
    while len(emitted) < len(order):
        progressed = False
        for rel in order:
            if rel in emitted:
                continue
            deps = {c["rel"] for c in by_rel[rel].get("blocking_children", [])}
            # A relation that is HELD WITH another relation's day (t_f87dd254) has
            # to be deleted AFTER it: its guard asks whether the partner still has a
            # row on the same business day, and that answer is only what the run
            # leaves behind once the partner's own delete has run. Adding it to the
            # dependency set (rather than to `blocking_children`) orders the pair
            # without a column-level FK clause that does not exist.
            if by_rel[rel].get("day_hold_with") in by_rel:
                deps.add(by_rel[rel]["day_hold_with"])
            if deps <= set(emitted):
                emitted.append(rel)
                progressed = True
        if not progressed:
            remaining = [rel for rel in order if rel not in emitted]
            raise SystemExit(
                f"REFUSED: the {what} foreign keys form a cycle among "
                f"{', '.join(remaining)} — no order deletes them safely. Resolve "
                "the cycle in the schema, or add the relation to a policy that "
                "does not need ordering (t_6bd8199e).")
    return [by_rel[rel] for rel in emitted]


def apply_raw_graph(registry: list[dict]) -> list[dict]:
    """The raw layer's guard and delete order, derived from `RAW_FK_EDGES`.

    Same two things the source half gets from the catalog — every entry annotated
    with the registry relations that reference it, and the list ordered children
    first — except that the edges are DECLARED, because dlt lands raw without
    constraints. Called with the FULL registry and filtered to `--table`
    afterwards, for the reason `apply_source_graph` documents: a graph computed
    over the requested subset alone cannot see the children outside it and would
    delete a parent they still reference (t_6159aa95).

    A declared edge whose child or parent this policy does not delete is a refusal,
    not a skipped row: an edge is listed in `RAW_FK_EDGES` only because both ends
    age out, so one that does not is either a typo or a parent that has quietly been
    added to the registry (or removed from it) without its children.
    """
    rels = {e["rel"] for e in registry}
    unknown = sorted(
        {e["child"] for e in RAW_FK_EDGES if e["child"] not in rels}
        | {e["parent"] for e in RAW_FK_EDGES if e["parent"] not in rels}
    )
    if unknown:
        raise SystemExit(
            "REFUSED: RAW_FK_EDGES names relation(s) this registry does not delete: "
            f"{', '.join(unknown)}. An edge is declared there only when BOTH ends age "
            "out — a parent that is never deleted cannot be orphaned by this policy, "
            "so the edge belongs in neither list (t_dcc91646).")
    fks = [(e["child"], e["fk_col"], e["parent"], e["parent_key"])
           for e in RAW_FK_EDGES]
    for entry in registry:
        entry.pop("blocking_children", None)
        entry["blocking_children"] = [
            {"rel": child, "fk_col": child_col, "pk_col": parent_col}
            for child, child_col, parent, parent_col in fks
            if parent == entry["rel"]
        ]
    return _annotate_and_order(registry, "raw layer's")


def to_source_name(relation: str) -> str:
    schema, _, table = relation.partition(".")
    mapped = SOURCE_SCHEMA_MAP.get(schema)
    if mapped is None:
        raise KeyError(f"{relation}: no verisim source schema mapped for {schema!r}")
    return f"{mapped}.{table}"


# --------------------------------------------------------------------------- #
# The generator's published contract (t_6bd8199e)
# --------------------------------------------------------------------------- #
# The verisim generator bounds its own backfill: it never writes a day older than
# `today - backfill_window_days`, and it publishes that number — plus the ordering
# rule derived from it — into `control.generator_contract` IN THE SOURCE DB, on
# boot and whenever it changes:
#
#     backfill_window_days       30
#     backfill_floor_date        2026-10-16      (moves daily)
#     min_source_retention_days  31              (= window + 1)
#
# `min_source_retention_days` is the number this job enforces: it is window + 1
# because a retention window is a cutoff INSTANT (`now() - N days`) while the
# generator's floor is a DATE (midnight), so equal windows would delete the
# morning of the one day the generator still considers writable — the exact race
# that made source retention unsafe in the first place.
#
# Both sides read the same row, so neither has to restate the other's window: the
# ordering lives in a table, not in prose.
CONTRACT_SCHEMA = "control"
CONTRACT_TABLE = "generator_contract"
CONTRACT_WINDOW = "backfill_window_days"
CONTRACT_MIN_RETENTION = "min_source_retention_days"


def read_source_contract(conn) -> dict:
    """The generator's published contract as ``key -> value``; ``{}`` if absent.

    A missing table is not an error here: it means this source DB's generator
    predates the contract (or has not booted yet), which the caller turns into a
    refusal rather than a guess. The rollback matters — a failed statement
    otherwise aborts the transaction every later statement of the run inherits.
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT contract_key, contract_value "
                f"FROM {CONTRACT_SCHEMA}.{CONTRACT_TABLE}")
            return {row[0]: row[1] for row in cur.fetchall()}
    except Exception:
        conn.rollback()
        return {}


def source_window_refusal(contract: dict, days: int) -> str | None:
    """Why `days` may not be applied to the source DB, or None if it may.

    Fail-closed on purpose. Everything this function guards is a delete that
    cannot be undone by this tool: if the generator's bound is unknown, the safe
    answer is "do not delete", and saying so with the numbers is what makes the
    next run fixable.
    """
    if not contract:
        return (
            "REFUSED: --target source cannot verify the generator's backfill "
            f"window — {CONTRACT_SCHEMA}.{CONTRACT_TABLE} is absent or empty in "
            "the source DB. The generator publishes "
            f"{CONTRACT_MIN_RETENTION} there on boot (verisim t_6bd8199e); until "
            "it does, a delete here could remove a day its backfill re-creates, "
            "or a day it is mid-write of. Run dry until the source reports the "
            "contract.")
    raw = contract.get(CONTRACT_MIN_RETENTION)
    try:
        minimum = int(raw)
    except (TypeError, ValueError):
        return (
            f"REFUSED: {CONTRACT_SCHEMA}.{CONTRACT_TABLE}.{CONTRACT_MIN_RETENTION}"
            f" is {raw!r}, not a number — cannot order the windows.")
    if days < minimum:
        window = contract.get(CONTRACT_WINDOW, "?")
        return (
            f"REFUSED: --days {days} is below the source DB's "
            f"{CONTRACT_MIN_RETENTION}={minimum} (the generator's backfill "
            f"window is {window} days). A smaller window deletes a day the "
            f"generator may still write: its floor is today - {window} and a "
            f"retention cutoff of now() - {days}d lands inside it, so the "
            f"backfill would re-create — or be mid-write of — the day the "
            f"delete just took. Use --days {minimum} or more (verisim "
            f"t_6bd8199e).")
    return None


def edw_window_floor(contract: dict | None) -> tuple[int, str]:
    """The smallest EDW window this policy may use, and where the number came from.

    The EDW's window has to stay ABOVE the window the source DB keeps, because the
    ingest can re-read anything the source still holds: with EDW 30 against source
    31 there is a one-day band in which a child the source can still serve is older
    than the EDW cutoff while its parent is not, and the parent is never re-read —
    so the orphan is permanent. The generator publishes the source's floor
    (`min_source_retention_days`); when it cannot be read the documented constant is
    used, which is the same number today.
    """
    raw = (contract or {}).get(CONTRACT_MIN_RETENTION)
    try:
        source_min = int(raw)
        origin = f"the source contract's {CONTRACT_MIN_RETENTION}={source_min}"
    except (TypeError, ValueError):
        source_min = DEFAULT_SOURCE_DAYS
        origin = f"the documented {CONTRACT_MIN_RETENTION} default {DEFAULT_SOURCE_DAYS}"
    return source_min + MIN_EDW_OVER_SOURCE_DAYS, origin


def edw_window_refusal(contract: dict | None, days: int) -> str | None:
    """Why `days` may not be applied to (or verified against) the EDW.

    A REFUSAL rather than a warning: the band this closes is invisible in the
    delete's own output — the run reports success and leaves rows that make the
    next ingest fail with "a parent this load did not land" (measured, t_dcc91646).
    """
    floor, origin = edw_window_floor(contract)
    if days >= floor:
        return None
    return (
        f"REFUSED: --days {days} is below the EDW's floor of {floor} "
        f"({origin} + {MIN_EDW_OVER_SOURCE_DAYS}). The ingest has no lower bound of "
        f"its own: a backdating reach, a full reload or a DAG-param window can "
        f"re-read anything the source still holds, so a tighter EDW window leaves a "
        f"permanent band in which a child the source still serves is older than the "
        f"cutoff while its parent is not — the orphans that made the next ingest "
        f"refuse. Use --days {floor} or more (docs/RETENTION.md, t_dcc91646)."
    )


def read_source_contract_best_effort(log=print) -> dict | None:
    """The source DB's published contract, or None when it cannot be read.

    Used by the EDW half to order the two windows. This is the ONE place on the EDW
    path that reaches the source DB, and it is deliberately not fatal: the future is
    enforced against the documented constant first (in `main`, before any
    connection), and this only tightens it when the generator has widened its own
    window. It says so in the log either way, so a run whose floor came from the
    constant is not mistaken for one that read the contract.
    """
    try:
        conn = connect(profiles_dir=PROFILES_DIR, dsn=source_dsn(),
                       profile_name=PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        log(f"source contract — not readable ({type(exc).__name__}: {exc}); the "
            f"documented floor of {DEFAULT_SOURCE_DAYS + MIN_EDW_OVER_SOURCE_DAYS} "
            f"day(s) applies")
        return None
    try:
        contract = read_source_contract(conn)
    finally:
        conn.close()
    return contract or None


# --------------------------------------------------------------------------- #
# SQL
# --------------------------------------------------------------------------- #
def date_expr(col: str, typed: bool = False) -> str:
    """A TEXT column as timestamptz, or NULL when it does not hold a date.

    Every raw column is text: dlt lands the API's JSON as text and the ingest DAG
    does not retype it. A bare `col::timestamptz` over 7 million rows turns one
    malformed value into `invalid input syntax for type timestamp` for the whole
    statement, so the cast is behind a regex guard. A non-date value casts to
    NULL and therefore never compares less-than the cutoff — it is kept, not
    deleted, which is the safe direction for a retention job.

    `typed=True` is the verisim source DB, where the same column is already a
    real `timestamp with time zone` / `date`. There the guard is not merely
    unnecessary, it is an error: `timestamp ~ text` has no operator, so every
    relation failed on the first source dry run (t_6bd8199e). The source is
    written by the generator itself, so there is no malformed-text case to guard.
    """
    if typed:
        return col
    return (f"(CASE WHEN {col} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' "
            f"THEN ({col})::timestamptz END)")


def is_parent_mode(item: dict) -> bool:
    return item.get("mode", "date") == "parent"


def count_sql(item: dict, guard: bool = True,
              registry: list[dict] | None = None) -> str:
    """Count what this entry would delete.

    `guard=False` counts the rows the DATE/PARENT predicate selects, which is the
    right number for a plan: a parent's guard is evaluated against the state before
    its children are deleted, so a guarded count at plan time reports 0 for every
    parent and makes the plan look like it is deleting nothing. `apply()` reports
    the row count the DELETE actually took, which is the audit number.
    """
    return _statement(item, "SELECT count(*)", guard=guard, registry=registry)


def delete_sql(item: dict, registry: list[dict] | None = None) -> str:
    return _statement(item, "DELETE", guard=True, registry=registry)


# The parent's own alias, joined only for a CHAIN relation: the chain's order is
# `(parent date column, tiebreak)`, so the row being judged needs its parent's date
# as well as the sibling's. `DELETE` cannot JOIN — PostgreSQL takes `USING` there —
# so `_statement` emits the link as a WHERE term in that case and as an ON in the
# count. Same rows either way, which is what keeps plan == delete.
PARENT_ALIAS = "tp"


def _statement(item: dict, head: str, guard: bool,
               registry: list[dict] | None = None) -> str:
    """One statement, shared by the plan's count and the delete it authorises."""
    typed = bool(item.get("typed_dates"))
    alias = "t"
    if is_parent_mode(item):
        cond = (f"{alias}.{item['parent_key']} IN ("
                f"  SELECT p.{item['parent_key']} FROM {item['parent']} p "
                f"  WHERE {date_expr('p.' + item['parent_date_col'], typed)} < %(cutoff)s)")
    else:
        cond = f"{date_expr(alias + '.' + item['date_col'], typed)} < %(cutoff)s"
    body = f"{head} FROM {item['rel']} {alias}"
    if item.get("chain") and registry and item["rel"] in {e["rel"] for e in registry}:
        # Inner join, so a row whose parent is absent (a payload row with a NULL
        # transaction_id) is outside the chain and outside this statement — it is
        # already outside the parent-mode predicate above.
        link = (f"{PARENT_ALIAS}.{item['parent_key']}"
                f" = {alias}.{item['parent_key']}")
        if head == "DELETE":
            body += f" USING {item['parent']} {PARENT_ALIAS}"
            cond = f"{link} AND {cond}"
        else:
            body += (f" JOIN {item['parent']} {PARENT_ALIAS} ON {link}")
    if guard:
        cond += blocking_children_sql(item, alias)
        cond += family_guard_sql(item, alias, registry)
        cond += chain_guard_sql(item, alias, registry)
        cond += day_hold_guard_sql(item, alias, registry)
    return f"{body} WHERE {cond}"


def blocking_children_sql(item: dict, alias: str = "t") -> str:
    """`AND NOT EXISTS (<a surviving child>)`, one clause per FK child.

    Both halves carry it, for the same reason and from different sources. The raw
    layer has no foreign keys at all (`RAW_FK_EDGES` is the declared edge list), so
    without the guard a per-relation date delete silently orphans a child whose own
    date is still inside the window — the 9,736 + 639 + 167 + 19 rows measured on
    test/107 (t_dcc91646). The source DB is a real schema — `pos.return_items`
    references `pos.transactions`' items, `inv.supplier_credit_memos` references
    `inv.short_ship_events`, and a return can be dated up to 21 days after the sale
    it refunds — so without the guard the delete hits `ForeignKeyViolation` on the
    FIRST relation (measured on test 2026-11-15: `pos.transaction_items` ←
    `return_items`).

    The rule that keeps it consistent without inventing a cascade policy: a parent
    row is deleted only when no child row still references it. Children are
    processed first (see `_annotate_and_order`), so by the time a parent is
    considered, every child that was itself outside the window is gone — and the
    few that are still inside it keep their parent, which is the only way a
    FK-constrained schema can age a parent out. Those leftovers are picked up by a
    later run once the child ages out, so the window converges instead of leaking.
    On the raw layer the same rule is what keeps a self-consistent window: a parent
    is HELD, not deleted, and `apply()` reports the held count and the child that
    held it.

    `count_sql` carries the same clause, so the plan, the delete and `--verify`
    all measure the same thing: what this policy may delete NOW.

    This clause is deliberately the SKEPTICAL half of the family rule (t_713d0342):
    it holds a parent while ANY child row still names it, whatever the reason that
    child is still there. That is what makes the FK safe on its own; the symmetric
    half — a child is not deleted while its family survives — is
    `family_guard_sql` below, and both are needed: holding the parent while its
    unreferenced siblings are deleted leaves a header whose lines no longer add up
    to it (SEMA-33 on test/107, 2026-11-30).
    """
    clauses = []
    for child in item.get("blocking_children", []):
        clauses.append(
            f" AND NOT EXISTS (SELECT 1 FROM {child['rel']} bc"
            f" WHERE bc.{child['fk_col']} = {alias}.{child['pk_col']})")
    return "".join(clauses)


# --------------------------------------------------------------------------- #
# The family rule (t_713d0342)
# --------------------------------------------------------------------------- #
# A parent that a living child still names is HELD, not deleted — but the rows a
# retention run takes are not independent, they are FAMILIES: a transaction and its
# lines, an order and its items and its lifecycle events. The FK guard above keeps
# the header, and on test/107's 2026-11-30 source run that is exactly what produced
# a header no longer consistent with its lines:
#
#   pos.transaction_items   planned 24, deleted 23   (one line held by a live return)
#   pos.transactions        planned  5, deleted  4   (its parent, held by that line)
#
# The surviving transaction `a640fd4a` kept `subtotal 14.74` and ONE line of 7.82 —
# the other line (1 * 6.92, still in the EDW's raw copy) had been deleted, because
# the guard is ROW-scoped: it held the referenced line, and took its unreferenced
# siblings. `online.orders` 1 planned / 0 deleted on the same run is the same shape
# one level up: the order was held by five `order_events` dated inside the window
# while its ten `order_items` were deleted underneath it.
#
# The rule that makes a family atomic, without deleting a row that is itself
# inside the retention window:
#
#   a row is deleted only if NOTHING in its family is inside the window.
#
# "Its family" is the connected component of the registry's FK graph — the row's
# own descendant subtree, plus the subtree of every ancestor it hangs from. Since
# an ancestor's subtree contains every sibling branch, a recent row anywhere in the
# family holds all of it: the siblings, the parent, and the parent's other children.
# Everything held comes back on a later run when the family ages out, so the window
# still converges — it just converges per family instead of per row.
#
# Only the row's UPWARD paths are enumerated: the component is the union of the
# subtrees of the row's roots, so one nested `EXISTS ... WHERE <recent in subtree>`
# per path to a root covers it, with no down-then-up traversal and no recursion
# through the mutual parent/child dependency (which has no well-founded SQL form).
def parents_of(registry: list[dict]) -> dict[str, list[dict]]:
    """child relation -> the edges that point at it (`fk_col` lives on the child)."""
    parents: dict[str, list[dict]] = {e["rel"]: [] for e in registry}
    for entry in registry:
        for child in entry.get("blocking_children") or []:
            parents.setdefault(child["rel"], []).append(
                {"rel": entry["rel"], "fk_col": child["fk_col"],
                 "pk_col": child["pk_col"]})
    return parents


def upward_paths(rel: str, parents: dict[str, list[dict]]) -> list[list[dict]]:
    """Every simple path from `rel` up to a relation with no parent (a root).

    All of them, not just one: a relation with several parents (`return_items`
    hangs off `returns`, `transaction_items` AND `transactions`) belongs to every
    one of their families, and each has to be old for it to go. `seen` makes a
    cycle terminate instead of recursing; the order itself is refused earlier, in
    `_annotate_and_order`.
    """
    def walk(node: str, seen: set[str]) -> list[list[dict]]:
        out: list[list[dict]] = []
        for step in parents.get(node) or []:
            if step["rel"] in seen:
                continue
            rest = walk(step["rel"], seen | {step["rel"]})
            out.extend([[step] + r for r in rest] if rest else [[step]])
        return out

    return walk(rel, {rel})


def family_roots(rel: str, registry: list[dict]) -> list[str]:
    """The relations at the top of this relation's family (itself, if it has none)."""
    return sorted({path[-1]["rel"] for path in upward_paths(rel, parents_of(registry))})


class _Aliases:
    """Fresh aliases for the nested clauses.

    A repeated alias in a nested subquery does not shadow the outer one in SQL —
    it silently correlates the inner predicate to the outer row, which would make
    the guard answer the wrong question while still parsing.
    """

    def __init__(self) -> None:
        self._n = 0

    def next(self, base: str) -> str:
        self._n += 1
        return f"{base}{self._n}"


def _family_recent_keys_sql(path: list[dict], by_rel: dict[str, dict],
                            aliases: "_Aliases") -> str:
    """`SELECT <first parent's key> … UNION …` — every row of the row's immediate
    parent that belongs to a family with a row inside the window.

    The key is the IMMEDIATE parent's (`path[0]`), because that is what the row
    being deleted joins to; the recency test walks the rest of the path up to the
    root and then down its whole subtree. Deliberately UNCORRELATED with the row
    being deleted: PostgreSQL hashes this set once per statement, so the guard costs
    one hash probe per row instead of a rescan of the child tables. The nested
    `EXISTS` spelling of the same predicate is a nested loop over tables that have
    no index on their foreign keys, which on test/107's 502k-row
    `raw_pos.transaction_items` did not finish in a minute (measured 2026-11-30).

    Nothing in a parent-mode relation can be recent — that is why it is parent-mode
    — so only date-carrying relations contribute a member, and the root's own row
    is always one of them.
    """
    root = path[-1]["rel"]
    up_aliases = [aliases.next("p") for _ in path]
    up = f"FROM {path[0]['rel']} {up_aliases[0]}"
    for i in range(1, len(path)):
        up += (f" JOIN {path[i]['rel']} {up_aliases[i]}"
               f" ON {up_aliases[i]}.{path[i]['pk_col']}"
               f" = {up_aliases[i - 1]}.{path[i]['fk_col']}")
    select = f"SELECT {up_aliases[0]}.{path[0]['pk_col']} AS k"
    root_alias = up_aliases[-1]

    def recent(rel: str, alias: str) -> str:
        entry = by_rel[rel]
        return (f"{date_expr(alias + '.' + entry['date_col'], bool(entry.get('typed_dates')))}"
                f" >= %(cutoff)s")

    members: list[str] = []
    if not is_parent_mode(by_rel[root]):
        members.append(f"{select} {up} WHERE {recent(root, root_alias)}")

    def walk(rel: str, joins: str, alias: str, depth: int,
             seen: frozenset[str]) -> None:
        for child in by_rel[rel].get("blocking_children") or []:
            if child["rel"] not in by_rel or child["rel"] in seen or depth > 8:
                continue
            nested = aliases.next("f")
            step = (f" JOIN {child['rel']} {nested}"
                    f" ON {nested}.{child['fk_col']} = {alias}.{child['pk_col']}")
            if not is_parent_mode(by_rel[child["rel"]]):
                members.append(f"{select} {up}{joins}{step}"
                               f" WHERE {recent(child['rel'], nested)}")
            walk(child["rel"], joins + step, nested, depth + 1, seen | {rel})

    walk(root, "", root_alias, 0, frozenset({root}))
    return " UNION ".join(members)


def family_guard_sql(item: dict, alias: str = "t",
                     registry: list[dict] | None = None) -> str:
    """`AND NOT EXISTS (<a recent row in this row's family>)`, one clause per path.

    The symmetric half of `blocking_children_sql`, and the half that keeps a
    header and its lines consistent: a row is not deleted if any row connected to
    it through the registry's edges is still inside the window. A ROOT relation
    needs no clause here — `blocking_children_sql` already holds it while any
    child remains, and its children are now themselves held by this clause.

    `registry=None` means "no graph available": an entry on its own cannot see its
    family, so the guard is empty rather than wrong. Every real run passes the
    graph that `apply_raw_graph`/`apply_source_graph` annotated.
    """
    if not registry:
        return ""
    by_rel = {e["rel"]: e for e in registry}
    if item["rel"] not in by_rel:
        return ""
    aliases = _Aliases()
    clauses: list[str] = []
    for path in upward_paths(item["rel"], parents_of(registry)):
        if path[-1]["rel"] not in by_rel:
            continue
        keys = _family_recent_keys_sql(path, by_rel, aliases)
        if not keys:
            # Nothing in this family carries a business date, so nothing in it can
            # be "inside the window": the clause would be a tautology.
            continue
        fam = aliases.next("k")
        clauses.append(
            f" AND NOT EXISTS (SELECT 1 FROM ({keys}) {fam}"
            f" WHERE {fam}.k = {alias}.{path[0]['fk_col']})")
    return "".join(clauses)


# --------------------------------------------------------------------------- #
# The chain rule (t_8c0c6bbf)
# --------------------------------------------------------------------------- #
# The family rule makes a SET of rows atomic. Some relations are not sets — they are
# SEQUENCES, and the identity a downstream test asserts holds only between
# CONSECUTIVE rows. `raw_pos.loyalty_point_transactions` is the one that matters: its
# `balance_after` is the member's running balance in `(transaction_dt, pt_id)` order,
# so `balance_after[i] = balance_after[i-1] + earned[i] - redeemed[i]`
# (`dbt/tests/assert_loyalty_points_balance.sql`, ERROR tier since t_0410bc7a).
#
# Deleting an INTERIOR row breaks that permanently: the value on every surviving row
# after the hole still includes the deleted row's points, and nothing in the ledger
# records what they were, so no later run can reconcile them. That is what happened
# on dev/106 at 2026-12-07 00:02:46 — the source run deleted 1,261
# `pos.transactions` and 495 `pos.loyalty_point_transactions`, and 92 of the 188
# rows the staging test then reported were holes it left behind. The two rows either
# side of a hole are inside the window; only the row between them was old, so the
# per-relation and family predicates both said "delete". The family rule cannot see
# this: the hole spans two DIFFERENT transactions of one member, which are siblings
# in time, not in the FK graph.
#
# The rule, the exact analogue of "a family is deleted whole, or not at all":
#
#   a chain row is deleted only if NO OLDER ROW OF ITS CHAIN SURVIVES.
#
# A chain therefore ages out as a SUFFIX: the surviving rows are always a contiguous
# tail, and the identity holds across all of them — the first surviving row has no
# predecessor to be compared with, which is the same carve-out the test already
# makes for a member's first priced row. `balance_after` needs no re-derivation.
#
# "Survives" is the row's OWN guard, which is why no fixpoint is needed: a row is
# deleted iff its parent is old AND its parent's family has nothing inside the
# window, so it survives iff its parent's key is in that family's recent-key set
# (the parent's own row is a member of that set when it is itself recent). One
# subquery over that set answers both questions.
#
# The price is the same as the family rule's and it converges the same way: while a
# member's oldest survivable row is held by a recent return, that member's whole
# older history is held with it, and the run after the blocker ages out takes the
# block in one go. Measured on dev/106 (2026-12-07, 31-day window): the 495-row hole
# is 1 day's expiry band of one member cohort, not a standing population.
_CHAIN_FLOOR = "TIMESTAMPTZ '-infinity'"


def chain_guard_sql(item: dict, alias: str = "t",
                    registry: list[dict] | None = None) -> str:
    """`AND NOT EXISTS (<an older row of this row's chain that survives>)`.

    Empty for every relation without a `chain` descriptor, and for a call with no
    graph (an entry on its own cannot see its family, so it cannot say what
    survives — the same fail-open shape `family_guard_sql` uses for a relation it
    cannot place).

    The order is the ledger's ONE canonical order — the parent's date, then the
    tiebreak column — and `pt_id` breaks ties only inside one instant. A NULL
    instant sorts to `-infinity`, which is the source's own rule for a row that
    names no transaction; here it only means "treat an unorderable sibling as
    older", i.e. hold, which is the safe direction for a delete.
    """
    chain = item.get("chain")
    if not chain or not registry or not is_parent_mode(item):
        return ""
    by_rel = {e["rel"]: e for e in registry}
    if item["rel"] not in by_rel:
        return ""
    typed = bool(item.get("typed_dates"))
    parent, key, date_col = item["parent"], item["parent_key"], item["parent_date_col"]
    tie, partition = chain["tiebreak"], chain["partition"]

    def instant(col: str) -> str:
        return f"COALESCE({date_expr(col, typed)}, {_CHAIN_FLOOR})"

    order = (f"ROW({instant('sp.' + date_col)}, s.{tie})"
             f" < ROW({instant(PARENT_ALIAS + '.' + date_col)}, {alias}.{tie})")
    aliases = _Aliases()
    clauses: list[str] = []
    for path in upward_paths(item["rel"], parents_of(registry)):
        if path[-1]["rel"] not in by_rel:
            continue
        keys = _family_recent_keys_sql(path, by_rel, aliases)
        if not keys:
            continue
        fam = aliases.next("c")
        clauses.append(
            f" AND NOT EXISTS (SELECT 1 FROM {item['rel']} s"
            f" JOIN {parent} sp ON sp.{key} = s.{key}"
            f" WHERE s.{partition} = {alias}.{partition}"
            f"   AND {order}"
            f"   AND EXISTS (SELECT 1 FROM ({keys}) {fam}"
            f"                WHERE {fam}.k = sp.{key}))")
    return "".join(clauses)


def day_hold_guard_sql(item: dict, alias: str = "t",
                       registry: list[dict] | None = None) -> str:
    """`AND NOT EXISTS (<a partner row on the same BUSINESS day>)` (t_f87dd254).

    The punch stream is the half of verisim's SEMA-35 that the family rule (§3c)
    cannot hold: `timeclock.events` has no column naming a transaction, so no edge in
    the FK graph connects it to `pos.transactions`. An old day whose transactions
    survive (a return inside the window, or the chain rule §3d pinning a member's
    newer ledger rows) therefore lost its punches as soon as the cutoff passed —
    measured on test/107 2026-12-30: 13 punch-less trading days 2026-11-16…11-28
    with 1…2,257 surviving sales rows, `timeclock.events` min 11-29.

    The declaration lives on the entry that must be HELD (`day_hold_with`), and the
    clause reads the partner's CURRENT rows: the partner is ordered first by
    `_annotate_and_order`, so by the time this DELETE runs the rows that remain are
    the ones the run left behind. A whole day is held or released together because
    every row of day D sees the same partner rows; and a day whose last sale was
    deleted in this run loses its punches in the same run.

    Both sides are compared as a local DATE in `BUSINESS_TIMEZONE`, never as raw
    `::date`: the models and `cutoff_sql` group the business day in that zone, and
    the session's TimeZone is not the authority (a UTC session would put the day
    boundary at 19:00 local). A NULL/unparseable date casts to NULL on both sides,
    so `own = other` is NULL, the NOT EXISTS is true, and the row falls through to
    the date predicate — which `date_expr` has already kept for the same reason.

    Empty when the entry declares no `day_hold_with`, when no graph is supplied, or
    when the partner is not in the graph — the same fail-open shape `family_guard_sql`
    uses for a relation it cannot place. An absent partner has no rows to hold with
    (`without_absent` drops the entry's need for it, and the partner cannot be
    deleted while the relation it holds is still there in a `--table` run's graph).
    """
    partner = item.get("day_hold_with")
    if not partner or not registry:
        return ""
    by_rel = {e["rel"]: e for e in registry}
    if item["rel"] not in by_rel or partner not in by_rel:
        return ""
    p = by_rel[partner]
    if is_parent_mode(p) or not p.get("date_col"):
        return ""

    def local_day(col: str, typed: bool) -> str:
        return (f"({date_expr(col, typed)}"
                f" AT TIME ZONE '{BUSINESS_TIMEZONE}')::date")

    own = local_day(alias + "." + item["date_col"], bool(item.get("typed_dates")))
    other = local_day("hp." + p["date_col"], bool(p.get("typed_dates")))
    return (f" AND NOT EXISTS (SELECT 1 FROM {partner} hp"
            f" WHERE {other} = {own})")


def grain_of(item: dict) -> str:
    """The cutoff grain of one registry entry, or a refusal.

    `DEFAULT_GRAIN` covers a dict built in memory (a scratch-schema copy, a test
    fixture); the shipped registry declares it on every entry and
    `test_retention_registry.py` refuses an entry that does not.
    """
    grain = item.get("grain", DEFAULT_GRAIN)
    if grain not in CUTOFF_GRAINS:
        raise SystemExit(
            f"REFUSED: {item.get('rel', '<entry>')} declares grain={grain!r}; the "
            f"cutoff is either {GRAIN_DAY!r} (a whole business day at a time) or "
            f"{GRAIN_INSTANT!r} (a row-sized instant). A third grain is a new "
            f"policy, not a typo to guess at (t_b3ab4bc4).")
    return grain


def cutoff_sql(days: int, grain: str = DEFAULT_GRAIN) -> str:
    """The cutoff for a window of `days`, at the entry's grain.

    `make_interval` keeps the value a bound parameter: no f-string builds a number
    into the statement, so `--days` cannot become SQL.

    `grain="day"` truncates in `BUSINESS_TIMEZONE` and converts back, so the result
    is the timestamptz of local midnight `days` ago — DST-correct via the zone
    database, and independent of the session's `TimeZone` GUC (a session that
    defaulted to UTC would otherwise put the boundary at 19:00 local, inside the
    business day, and split it in a way no test would attribute to this file).

    `grain="instant"` is the pre-t_b3ab4bc4 rule and exists for the mutation control
    in the live suite: the SAME statement with an instant cutoff is what splits a
    day, and a green guard that cannot be made to split one proves nothing.
    """
    base = f"now() - make_interval(days => {int(days)})"
    if grain == GRAIN_INSTANT:
        return base
    if grain != GRAIN_DAY:
        raise SystemExit(
            f"REFUSED: unknown cutoff grain {grain!r} — expected one of "
            f"{', '.join(CUTOFF_GRAINS)} (t_b3ab4bc4).")
    # The parentheses around `base` are LOAD-BEARING: `AT TIME ZONE` binds tighter
    # than the binary `-`, so `now() - make_interval(...) AT TIME ZONE 'z'` is
    # `now() - ((interval) AT TIME ZONE 'z')` — which PostgreSQL refuses with
    # `function timezone(unknown, interval) does not exist`. The live suite is what
    # caught that, not a dry run: an f-string of SQL is only proved by executing it.
    return (f"date_trunc('day', ({base}) AT TIME ZONE '{BUSINESS_TIMEZONE}')"
            f" AT TIME ZONE '{BUSINESS_TIMEZONE}'")


def cutoff_for(cur, cache: dict, days: int, item: dict):
    """The cutoff instant for THIS entry, from a per-grain cache.

    One statement per distinct grain in the run (today: one), not one per entry and
    not one for the whole run: a run-wide cutoff is exactly the defect this closes,
    and the audit row then records the instant the relation was actually cut at — a
    day-grained row reads `00:00:00-05`, which is what makes `ops.retention_runs`
    say which shape each relation used.
    """
    grain = grain_of(item)
    if grain not in cache:
        cur.execute(f"SELECT {cutoff_sql(days, grain)}")
        cache[grain] = cur.fetchone()[0]
    return cache[grain]


def _cutoff_summary(rows: list[dict]) -> str:
    """`day cutoff 2026-11-05T00:00:00-05:00` — the cutoff(s) a run actually used.

    Per distinct (grain, cutoff) pair, so a mixed-grain run is visible rather than
    reported as though it had one cutoff for every relation — the assumption this
    card removed.
    """
    seen: list[str] = []
    for row in rows:
        shape = (f"{row.get('grain', DEFAULT_GRAIN)} cutoff "
                 f"{(row.get('cutoff') or '')[:19]}")
        if shape not in seen:
            seen.append(shape)
    return ", ".join(seen) if seen else "no relation"


def relations_present(conn, registry: list[dict]) -> set[str]:
    """Which of these relations exist on THIS slot right now.

    A slot's raw layer is not necessarily complete. Provisioning and the e2e both
    `drop schema raw_* cascade` and load again, and a slot on a stale image never
    gets the relations its API does not serve (the ingest's degrade rule makes that
    a classified condition, not a failure). The first scheduled run after such a
    cycle died with `psycopg2.errors.UndefinedTable: relation "raw_pos.transactions"
    does not exist` (test/107, 2026-11-15 18:17, `plan` task) — a red DAG for a table
    that simply was not loaded yet.

    An absent relation has no rows, so it can neither be deleted from nor hold a
    parent back. Skipping it — and dropping it from the parents' guard clauses — is
    the only correct reading, and it is what keeps a nightly run green on a slot
    that is being rebuilt.
    """
    if not registry:
        return set()
    rels = [e["rel"] for e in registry]
    with conn.cursor() as cur:
        cur.execute("SELECT rel FROM unnest(%s::text[]) AS rel "
                    "WHERE to_regclass(rel) IS NOT NULL", [rels])
        return {row[0] for row in cur.fetchall()}


def without_absent(registry: list[dict], present: set[str]) -> tuple[list[dict], list[str]]:
    """Split the registry into the relations this run may touch and the absent ones.

    Pure, so the suite can check it. An entry survives only when EVERY relation its
    SQL names is there:

      * its own `rel` — the table the count/delete runs against;
      * its `parent`, for a `mode="parent"` child. That entry has no business
        date of its own, so its statement is
        `parent_key IN (SELECT … FROM <parent>)` and an absent parent crashes it
        exactly as an absent self would. Measured on test/107 2026-11-15, one
        relation past the original fix: the ingest had created
        `raw_pos.loyalty_point_transactions` but not `raw_pos.transactions` yet,
        the child passed the presence check, and `plan` died on
        `relation "raw_pos.transactions" does not exist`. Presence is a snapshot
        of a layer that is being BUILT in the same minutes, so it has to be
        applied to both ends of every entry;
      * its `day_hold_with` partner (t_f87dd254): the guard clause names that
        relation, so an absent partner is an UndefinedTable on the next DELETE.
        Skipping the entry is also the safe direction — where the partner has not
        been created yet there are no partner rows to hold any day with, and
        deleting the held relation first is the one thing this rule exists to
        prevent.

    An absent child is also dropped from every parent's `blocking_children` — a
    `NOT EXISTS (SELECT 1 FROM <absent>)` is the same crash one level down.

    `skipped` is the relations that are absent, deduplicated and in registry
    order, so a parent that is both an entry of its own and the missing half of a
    child is named once.
    """
    kept, absent = [], []
    for entry in registry:
        needed = [entry["rel"]]
        if entry.get("parent"):
            needed.append(entry["parent"])
        if entry.get("day_hold_with"):
            needed.append(entry["day_hold_with"])
        missing = [rel for rel in needed if rel not in present]
        for rel in missing:
            if rel not in absent:
                absent.append(rel)
        if missing:
            continue
        entry["blocking_children"] = [c for c in entry.get("blocking_children") or []
                                      if c["rel"] in present]
        kept.append(entry)
    return kept, absent


def is_absent_relation(exc: BaseException) -> bool:
    """`the table this statement names is not there`, from the driver's own code.

    PostgreSQL's `undefined_table` is SQLSTATE 42P01, which psycopg2 exposes as
    `pgcode` and `errors.UndefinedTable`. The class-name check is the fallback for
    a driver/stub that does not carry the code.
    """
    return (getattr(exc, "pgcode", None) == UNDEFINED_TABLE
            or type(exc).__name__ == "UndefinedTable")


def exec_or_absent(cur, sql: str, params=None) -> bool:
    """Run one statement; ``False`` when the relation it names is not there.

    A presence snapshot is not enough on its own, because the layer it asks about
    is being BUILT while the run executes: on a fresh provision the catch-up run's
    `plan` asks the catalog at 00:17:45.97 and the ingest creates tables
    underneath it in the same second. Presence answered "21 relations absent, 7
    present" on test/107 — and the statement on the next line still died, on the
    PARENT of one of the seven (see `without_absent`). A crashed run is a red
    slot; a skipped relation is a note.

    So the statement has the last word, and a savepoint keeps the failure from
    aborting the run's transaction (which `apply` would otherwise lose, having
    already committed the relations before it).

    The savepoint statements go through a SECOND cursor: `RELEASE SAVEPOINT` is a
    statement, and running it on `cur` would discard the result set `cur` is about
    to be asked for (`ProgrammingError: no results to fetch` — measured on test/107
    with the first version of this helper).
    """
    ctl = cur.connection.cursor()
    try:
        ctl.execute("SAVEPOINT retention_step")
        try:
            cur.execute(sql, params)
        except Exception as exc:                          # noqa: BLE001 - classified
            if not is_absent_relation(exc):
                raise
            ctl.execute("ROLLBACK TO SAVEPOINT retention_step")
            return False
        ctl.execute("RELEASE SAVEPOINT retention_step")
        return True
    finally:
        ctl.close()


def _orphan_predicate(edge: dict) -> str:
    """`this child row names a parent that is not there`, for one declared edge.

    `IS NOT NULL` is not enough on the raw layer: every column is TEXT and dlt
    lands an absent JSON key as an empty string as often as NULL, so a bare
    `NOT IN (parent)` would classify every child row with no parent key as an
    orphan and delete it. Both shapes are excluded, which is the safe direction for
    a repair — a row that names no parent cannot be a pruned-parent child.
    """
    fk = edge["fk_col"]
    return (f"c.{fk} IS NOT NULL AND c.{fk} <> '' "
            f"AND NOT EXISTS (SELECT 1 FROM {edge['parent']} p "
            f"                 WHERE p.{edge['parent_key']} = c.{fk})")


def orphan_edges(registry: list[dict], edges=None) -> list[dict]:
    """The declared edges whose BOTH ends this registry deletes, in delete order.

    Children-first, from the same derived order `apply_raw_graph` returns: pruning
    a child can make its own children orphans in the same pass, so the inner-most
    generation has to be measured first (see `prune_orphans`, which iterates to a
    fixed point because a registry is not a forest).

    `edges` defaults to `RAW_FK_EDGES`; it is a parameter so a test can hand in the
    same edges remapped onto a scratch schema (test_retention_guard_live.py) without
    a second copy of the graph or a `--schema` switch in the CLI.
    """
    rels = {e["rel"] for e in registry}
    order = {e["rel"]: i for i, e in enumerate(registry)}
    source = RAW_FK_EDGES if edges is None else edges
    out = [e for e in source if e["child"] in rels and e["parent"] in rels]
    return sorted(out, key=lambda e: order.get(e["child"], len(order)))


def plan_orphans(conn, registry: list[dict], edges=None) -> list[dict]:
    """How many child rows currently name a parent raw does not hold, per edge."""
    rows = []
    with conn.cursor() as cur:
        for edge in orphan_edges(registry, edges):
            cur.execute(f"SELECT count(*) FROM {edge['child']} c "
                        f"WHERE {_orphan_predicate(edge)}")
            n = cur.fetchone()[0]
            rows.append({"child": edge["child"], "fk": edge["fk_col"],
                         "parent": edge["parent"], "parent_key": edge["parent_key"],
                         "orphans": n})
    return rows


def prune_orphans(conn, registry: list[dict], max_rows: int,
                  log=print, edges=None) -> list[dict]:
    """Delete child rows whose parent this policy has already dropped.

    The repair for rows that predate the guard (t_dcc91646 measured 10,561 on
    test/107). After `apply_raw_graph` lands, retention cannot CREATE this class
    any more — a parent is held while a child lives — and the ingest cannot land it
    either (it floors every window at this window's cutoff), so what remains is
    history: rows the pre-guard runs already orphaned.

    Iterated to a fixed point, because pruning a child that is itself a parent can
    orphan its own children. Each pass is child-first, so a chain resolves in one
    pass; the loop bound is a safety net, not the mechanism.
    """
    totals: dict[tuple, dict] = {}
    for _pass in range(5):
        deleted_any = 0
        with conn.cursor() as cur:
            for edge in orphan_edges(registry, edges):
                cur.execute(f"SELECT count(*) FROM {edge['child']} c "
                            f"WHERE {_orphan_predicate(edge)}")
                found = cur.fetchone()[0]
                key = (edge["child"], edge["fk_col"], edge["parent"])
                slot = totals.setdefault(key, {
                    "child": edge["child"], "fk": edge["fk_col"],
                    "parent": edge["parent"], "parent_key": edge["parent_key"],
                    "orphans": 0, "deleted": 0})
                slot["orphans"] = max(slot["orphans"], found)
                if not found:
                    continue
                if found > max_rows:
                    raise SystemExit(
                        f"REFUSED: {edge['child']} holds {found:,} "
                        f"orphan row(s), over --max-rows {max_rows:,}. That is a "
                        f"load defect, not a repair — nothing was pruned.")
                cur.execute(f"DELETE FROM {edge['child']} c "
                            f"WHERE {_orphan_predicate(edge)}")
                deleted_any += cur.rowcount
                slot["deleted"] += cur.rowcount
                log(f"  {edge['child']:34s} {cur.rowcount:,} orphan(s) deleted "
                    f"({edge['fk_col']} not in {edge['parent']})")
        conn.commit()
        if not deleted_any:
            break
    return list(totals.values())


# --------------------------------------------------------------------------- #
# operations
# --------------------------------------------------------------------------- #
def resolve_registry(target: str, only: list[str] | None = None) -> list[dict]:
    out = []
    for item in RELATION_REGISTRY:
        entry = dict(item)
        if target == "source":
            # Before the name mapping: the override speaks EDW names.
            override = SOURCE_OVERRIDES.get(item["rel"])
            if override:
                entry.update(override)
                if is_parent_mode(entry):
                    # The EDW entry's `date_col` is the flattened payload's copy of
                    # the parent's date. On the source that column does not exist,
                    # so it must not survive into the plan's `by` label either —
                    # a report that names a column the run does not use is how this
                    # mismatch stayed invisible until a real dry run (t_6bd8199e).
                    entry.pop("date_col", None)
            entry["rel"] = to_source_name(entry["rel"])
            if is_parent_mode(entry):
                entry["parent"] = to_source_name(entry["parent"])
            if entry.get("day_hold_with"):
                # Same name transform as `parent`: the partner is a registry
                # relation, so on the source it is `pos.transactions`, not
                # `raw_pos.transactions` (t_f87dd254).
                entry["day_hold_with"] = to_source_name(entry["day_hold_with"])
            # A derived-state relation keeps its place in the graph AND its delete:
            # what it gains is the repair that has to run with it. Set AFTER the
            # mapping, because `plan`/`apply` key off `item["rel"]` (source names).
            rederive = SOURCE_REDERIVE.get(item["rel"])
            if rederive:
                entry["rederive"] = dict(rederive)

            # The source DB's columns are REAL timestamp/date types, not the text
            # dlt lands. The regex-guarded cast below is for the EDW only; applied
            # to a timestamptz it is `operator does not exist: timestamp with time
            # zone ~ unknown` (measured on the first source dry run, t_6bd8199e).
            entry["typed_dates"] = True
        if only and entry["rel"] not in only and item["rel"] not in only:
            continue
        out.append(entry)
    if only:
        known = {e["rel"] for e in out} | {i["rel"] for i in RELATION_REGISTRY}
        missing = [r for r in only if r not in known]
        if missing:
            raise SystemExit(
                f"--table {missing[0]!r} is not in the retention registry. The "
                f"registry is the policy: a table is added here (with a reason) "
                f"or it is not deleted. Known: {', '.join(sorted(known))}")
    return out


# --------------------------------------------------------------------------- #
# The source-side invariants a ledger prune must leave at zero (t_65c17e10)
# --------------------------------------------------------------------------- #
# Verbatim from verisim's `grocery/generator/sql/check_cross_schema_integrity.sql`
# (the file is GENERATED from `grocery/generator/tests/cross_schema_integrity.py`, so
# the module is the source of truth and this is its published form). They are
# reproduced here rather than shelled out for because they run inside the delete's
# transaction, on the delete's own connection: a harness in another process cannot
# see the rows this transaction has not committed yet, and `--apply` has to refuse
# BEFORE it commits or the drift is permanent.
#
# `SOURCE_INVARIANTS` is the subset this tool is accountable for. Each body must be
# a self-contained SELECT that returns one row per offending whatever; `count(*)`
# over it is the number, and the rows themselves are what the refusal quotes.
SOURCE_INVARIANTS: dict[str, str] = {
    # One direction per row, and never a negative balance. A row that both earns and
    # redeems double-counts the event; a (0, 0) row is the third shape — the one a
    # clamp leaves when a redemption's funding is entirely gone — and it is a
    # violation by definition, which is why `apply_ledger_prune` removes those rows.
    "HARD-40": (
        "SELECT pt_id, member_id, points_earned, points_redeemed, balance_after"
        "  FROM pos.loyalty_point_transactions"
        " WHERE (points_earned > 0) = (points_redeemed > 0)"
        "    OR balance_after < 0"),
    # `balance_after` is the member's prefix sum from zero, in the ledger's canonical
    # order. The completed-day filter is the harness's own: a row's prefix is entirely
    # in the past, so today's rows are excluded rather than checked against a chain
    # realtime is still extending.
    "HARD-42": (
        "SELECT pt_id, member_id, balance_after, chain"
        "  FROM ("
        "    SELECT lpt.pt_id, lpt.member_id, lpt.balance_after,"
        "           SUM(lpt.points_earned - lpt.points_redeemed) OVER ("
        "               PARTITION BY lpt.member_id"
        "               ORDER BY COALESCE(t.transaction_dt,"
        "                                 TIMESTAMPTZ '-infinity'),"
        "                        lpt.pt_id"
        "               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
        "           ) AS chain"
        "      FROM pos.loyalty_point_transactions lpt"
        "      LEFT JOIN pos.transactions t"
        "             ON t.transaction_id = lpt.transaction_id"
        "     WHERE t.transaction_dt IS NULL"
        "        OR t.transaction_dt < CURRENT_DATE"
        "  ) s"
        " WHERE balance_after <> chain"),
    # `points_balance` is DERIVED — the member's ledger total, 0 when no row remains.
    "HARD-43": (
        "SELECT lm.member_id, lm.points_balance,"
        "       COALESCE(l.total, 0) AS ledger_total"
        "  FROM pos.loyalty_members lm"
        "  LEFT JOIN ("
        "      SELECT lpt.member_id,"
        "             SUM(lpt.points_earned - lpt.points_redeemed)::INT AS total"
        "        FROM pos.loyalty_point_transactions lpt"
        "       GROUP BY lpt.member_id"
        "  ) l ON l.member_id = lm.member_id"
        " WHERE lm.points_balance <> COALESCE(l.total, 0)"),
}


def source_rederive_present(cur, descriptor: dict) -> bool:
    """Does the source image publish the re-derive the contract names?"""
    cur.execute("SELECT to_regprocedure(%s) IS NOT NULL",
                (descriptor["function"],))
    return bool(cur.fetchone()[0])


def source_rederive_refusal(descriptor: dict, present: bool | None) -> str | None:
    """Why an `--apply` at the source may not proceed, or None when it may.

    Fail-closed, and named after the CONTRACT KEY rather than after the table: the
    operator's next step is to find out why the source does not carry a function its
    own contract says it publishes (a stale image — the function ships with verisim
    1ee373a, not with the data). Deleting first and reporting later is exactly the
    stranded HARD-42/43 drift the function exists to repair.
    """
    if present:
        return None
    key = descriptor["contract_key"]
    return (
        f"REFUSED: {descriptor['function']} does not exist in the source DB, and "
        f"{CONTRACT_SCHEMA}.{CONTRACT_TABLE}.{key} names it as the repair this "
        f"tool's ledger prune requires. Deleting `pos.loyalty_point_transactions` "
        f"without it strands verisim's HARD-42 (`balance_after`) and HARD-43 "
        f"(`points_balance`) drift with nothing able to re-derive it (measured on "
        f"dev/106: ONE 42-point row left 76 HARD-42 offenders and 1 HARD-43 member). "
        f"The function ships in the SOURCE IMAGE — verisim 1ee373a, PR #114 — so "
        f"re-pin the image and re-run; docs/RETENTION.md §3f. Nothing was deleted.")


def source_invariant_offenders(cur, limit: int = 20) -> dict:
    """`{name: {'offenders': n, 'sample': [...]}}` for `SOURCE_INVARIANTS`.

    `limit=0` counts without reading any rows (the before-picture); the sample is what
    a refusal quotes, capped because a drift is usually one member and one constant.
    """
    found: dict[str, dict] = {}
    for name, sql in SOURCE_INVARIANTS.items():
        cur.execute(f"SELECT count(*) FROM ({sql}) o")
        n = cur.fetchone()[0]
        sample: list[list[str]] = []
        if n and limit:
            cur.execute(f"SELECT * FROM ({sql}) o LIMIT %s", (limit,))
            sample = [[str(value) for value in row] for row in cur.fetchall()]
        found[name] = {"offenders": n, "sample": sample}
    return found


def apply_ledger_prune(cur, item: dict, cutoff, planned: int, descriptor: dict,
                       family: list[dict] | None = None, log=print) -> dict:
    """DELETE the rows, re-chain the members it took, and assert the invariants.

    Runs inside `apply`'s transaction on `apply`'s cursor, so the delete and the
    re-derive commit or roll back together: a committed delete with no re-derive is
    exactly the HARD-42/43 drift this path exists to prevent. The function cannot
    commit on its own, and PostgreSQL's `WITH del AS (DELETE … RETURNING …) SELECT`
    is how the affected member ids come from the statement that took them instead of
    from a second scan that could disagree with it.

    `family` is the graph the DELETE's own guards are built over — the FK parent guard,
    the family rule (§3c) and the chain rule (§3d). It is NOT optional in production:
    an unguarded delete here would take a row the family rule holds (its transaction
    still has a live return or stockout event) and re-chain the survivor around a hole.
    The statement is `delete_sql(item, family)`, the same one the generic path runs.

    Returns the row `apply()` records — `deleted` is the window's own count;
    `rederive` carries the call's counts, the member ids and the clamped rows, and is
    written to `ops.retention_runs.detail`.
    """
    present = source_rederive_present(cur, descriptor)
    refusal = source_rederive_refusal(descriptor, present)
    if refusal:
        raise SystemExit(refusal)

    before = source_invariant_offenders(cur, limit=0)
    member = descriptor["member_col"]
    statement = delete_sql(item, family)
    # `t.` is not decoration: a chain relation's DELETE takes `USING <parent>`, and
    # `pos.transactions` carries a `member_id` of its own, so a bare `RETURNING
    # member_id` is `AmbiguousColumn` (measured on dev/106 with the guards on).
    cur.execute(
        f"WITH del AS ({statement} RETURNING t.{member})"
        f" SELECT count(*),"
        f"        array_agg(DISTINCT {member}::text)"
        f"          FILTER (WHERE {member} IS NOT NULL)"
        f"   FROM del",
        {"cutoff": cutoff})
    deleted, members = cur.fetchone()
    members = sorted(members or [])

    counts = {"rows_rechained": 0, "redemptions_reduced": 0, "members_rebalanced": 0}
    if members:
        cur.execute(
            "SELECT rows_rechained, redemptions_reduced, members_rebalanced"
            f"  FROM {descriptor['call']}",
            {"members": members})
        counts = dict(zip(("rows_rechained", "redemptions_reduced",
                           "members_rebalanced"), cur.fetchone()))

    # A redemption the clamp cut to exactly zero is a (0,0) row, which HARD-40 flags
    # by definition. Scoped to the members this run re-chained, but deliberately WIDER
    # than "the rows the call zeroed": it also removes a pre-existing all-zero row of
    # one of those members — an explicit policy decision, documented in §3f of
    # docs/RETENTION.md. HARD-42/43 are untouched (a zero row contributes 0 to both).
    clamped: list[str] = []
    if members:
        cur.execute(
            "DELETE FROM pos.loyalty_point_transactions lpt"
            " WHERE lpt.member_id = ANY(ARRAY(SELECT unnest(%(members)s::text[])::uuid))"
            "   AND lpt.points_earned = 0"
            "   AND lpt.points_redeemed = 0"
            "   AND lpt.balance_after = 0"
            " RETURNING lpt.pt_id",
            {"members": members})
        clamped = sorted(str(row[0]) for row in cur.fetchall())

    after = source_invariant_offenders(cur, limit=20)
    dirty = {name: found for name, found in after.items() if found["offenders"]}
    if dirty:
        detail = "; ".join(
            f"{name} {found['offenders']} offender(s) (before this run: "
            f"{before[name]['offenders']}) e.g. {found['sample'][:3]}"
            for name, found in sorted(dirty.items()))
        raise SystemExit(
            f"REFUSED: the ledger prune + {descriptor['function']} left the source "
            f"breaking its own invariants — {detail}. The DELETE and the re-derive "
            f"were rolled back together; nothing was committed. If a count was "
            f"already non-zero BEFORE the run, this is a pre-existing source defect "
            f"(the verisim harness is the reference: "
            f"`python -m generator.tests.cross_schema_integrity <source-dsn>`).")

    # How many candidates the guards HELD. §3c holds a ledger row whose sale has a
    # return inside the window, which at a 31-day window is the common case, so
    # `planned - deleted` would otherwise be an unexplained shortfall. Recorded in the
    # audit detail (the same fact every other relation reports as `held`/`held_by`).
    held_by = sorted({c["rel"] for c in item.get("blocking_children") or []}
                     | set(family_roots(item["rel"], family or []))
                     | ({item["day_hold_with"]} if item.get("day_hold_with") else set()))
    return {"relation": item["rel"], "cutoff": cutoff.isoformat(),
            "grain": grain_of(item), "planned": planned, "deleted": deleted,
            "rederive": {"function": descriptor["function"],
                         "contract_key": descriptor["contract_key"],
                         "member_count": len(members),
                         "members": members,
                         "counts": counts,
                         "clamped_rows_deleted": clamped,
                         "held": planned - deleted,
                         "held_by": held_by,
                         "invariants": after,
                         "invariants_before": before}}


def plan(conn, registry: list[dict], days: int, log=print) -> list[dict]:
    rows = []
    with conn.cursor() as cur:
        cutoffs: dict = {}
        for item in registry:
            # Per ENTRY, not once per run: a run-wide cutoff is what cut inside a day
            # and split it (t_b3ab4bc4). `cutoff_for` keeps it to one statement per
            # distinct grain.
            cutoff = cutoff_for(cur, cutoffs, days, item)
            # Unguarded: the plan is "what is older than the window", and a parent
            # held by a surviving child becomes deletable in the same run, once
            # that child is gone (children are processed first).
            if not exec_or_absent(cur, count_sql(item, guard=False),
                                  {"cutoff": cutoff}):
                # Not there yet — the ingest is still building this layer. The
                # run reports it and moves on: a red slot for a table that does
                # not exist yet is the defect this whole path exists to avoid.
                rows.append({
                    "relation": item["rel"],
                    "mode": item.get("mode", "date"),
                    "by": item.get("date_col") or item.get("parent"),
                    "grain": grain_of(item),
                    "cutoff": cutoff.isoformat(),
                    "planned": 0,
                    "skipped": "relation absent",
                })
                log(f"  {item['rel']:38s} skipped — not there (yet)")
                continue
            planned = cur.fetchone()[0]
            rows.append({
                "relation": item["rel"],
                "mode": item.get("mode", "date"),
                "by": item.get("date_col") or item.get("parent"),
                "grain": grain_of(item),
                "cutoff": cutoff.isoformat(),
                "planned": planned,
            })
    return rows


def apply(conn, registry: list[dict], days: int, max_rows: int,
          log=print, family: list[dict] | None = None) -> list[dict]:
    rows = []
    family = registry if family is None else family
    with conn.cursor() as cur:
        cutoffs: dict = {}
        for item in registry:
            cutoff = cutoff_for(cur, cutoffs, days, item)
            # The candidate count (unguarded) is what `--max-rows` guards: it is
            # "everything older than the window on this relation", independent of
            # whether a child currently holds some of it.
            if not exec_or_absent(cur, count_sql(item, guard=False),
                                  {"cutoff": cutoff}):
                # The layer is still being built under this run (see
                # `exec_or_absent`). Nothing to delete from a table that is not
                # there; a savepoint already cleared the failure, so the relations
                # before this one stay committed.
                rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                             "grain": grain_of(item),
                             "planned": 0, "deleted": 0,
                             "skipped": "relation absent"})
                log(f"  {item['rel']:38s} skipped — not there (yet)")
                continue
            planned = cur.fetchone()[0]
            guarded = bool(item.get("blocking_children"))
            if planned == 0 and not guarded:
                rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                             "grain": grain_of(item),
                             "planned": 0, "deleted": 0})
                log(f"  {item['rel']:38s} 0 (nothing older than the window)")
                continue
            if planned > max_rows:
                raise SystemExit(
                    f"REFUSED: {item['rel']} would delete {planned:,} rows, over "
                    f"--max-rows {max_rows:,}. That is a window/threshold error, "
                    f"not a retention run. Nothing was deleted.")
            if item.get("rederive"):
                # A derived-state relation: the delete and the repair that has to
                # run with it are ONE statement pair, committed together or not at
                # all (`apply_ledger_prune`, t_65c17e10). `family` is passed because
                # the DELETE carries the same FK/family/chain guards as every other
                # relation — the repair replaces the need to HOLD the relation, not
                # the need to respect its neighbours.
                row = apply_ledger_prune(cur, item, cutoff, planned,
                                         item["rederive"], family=family, log=log)
                conn.commit()
                rows.append(row)
                rd = row["rederive"]
                rc = rd["counts"]
                log(f"  {item['rel']:38s} {row['deleted']:,} deleted, "
                    f"re-chained {rc['rows_rechained']:,} row(s) for "
                    f"{rd['member_count']} member(s) — "
                    f"{rc['redemptions_reduced']:,} redemption(s) cut back, "
                    f"{rc['members_rebalanced']:,} balance(s) re-set; "
                    f"HARD-40/42/43 = 0"
                    + (f", {rd['held']:,} HELD by a surviving family member "
                       f"({', '.join(rd['held_by'])})" if rd.get("held") else "")
                    + (f", {len(rd['clamped_rows_deleted'])} clamped row(s) removed"
                       if rd["clamped_rows_deleted"] else ""))
                continue
            if not exec_or_absent(cur, delete_sql(item, family), {"cutoff": cutoff}):
                rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                             "grain": grain_of(item),
                             "planned": planned, "deleted": 0,
                             "skipped": "relation absent"})
                log(f"  {item['rel']:38s} skipped — not there (yet)")
                continue
            deleted = cur.rowcount
            conn.commit()
            row = {"relation": item["rel"], "cutoff": cutoff.isoformat(),
                   "grain": grain_of(item),
                   "planned": planned, "deleted": deleted}
            held_by = sorted({c["rel"] for c in item.get("blocking_children") or []}
                             | set(family_roots(item["rel"], family))
                             | ({item["day_hold_with"]}
                                if item.get("day_hold_with") else set()))
            if held_by:
                # The difference is not a rounding artefact: it is the rows this
                # policy could not take because a child inside the window still
                # names them, or because a row anywhere in the family is inside
                # the window (t_713d0342). Reporting it (and naming the relation
                # that held it) is what makes "held" a fact in the audit trail
                # instead of a silent shortfall — and it is what a test can assert
                # on (t_dcc91646).
                row["held"] = planned - deleted
                row["held_by"] = held_by
            rows.append(row)
            held_note = (f", {row['held']:,} HELD by a surviving family member "
                         f"({', '.join(row['held_by'])})" if row.get("held") else "")
            log(f"  {item['rel']:38s} {deleted:,} deleted{held_note}")
    return rows


def verify(conn, registry: list[dict], days: int,
           family: list[dict] | None = None) -> list[dict]:
    """Prove the delete landed: nothing older than the cutoff may remain.

    On the source DB the count carries the same "no surviving child" guard the
    delete carries (see `blocking_children_sql`), so a row that is older than the
    cutoff but still holds a child that is inside the window is not a failure —
    it is the FK-constrained answer, and a later run takes it. The same is true of
    a row held by any other member of its family (`family_guard_sql`, t_713d0342).
    A plain "nothing older than the cutoff exists" assertion would be red on every
    source run by construction.
    """
    rows = []
    family = registry if family is None else family
    with conn.cursor() as cur:
        cutoffs: dict = {}
        for item in registry:
            cutoff = cutoff_for(cur, cutoffs, days, item)
            if not exec_or_absent(cur, count_sql(item, registry=family),
                                  {"cutoff": cutoff}):
                # Absent, not clean: report it as skipped so a green verify cannot
                # be mistaken for "the delete reached everywhere" (see
                # `exec_or_absent`).
                rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                             "grain": grain_of(item),
                             "remaining_older_than_cutoff": 0,
                             "skipped": "relation absent"})
                continue
            remaining = cur.fetchone()[0]
            rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                         "grain": grain_of(item),
                         "remaining_older_than_cutoff": remaining})
    return rows


def ensure_audit_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"CREATE SCHEMA IF NOT EXISTS {AUDIT_SCHEMA};"
            f"CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.{AUDIT_TABLE} ("
            "  run_id        text        NOT NULL,"
            "  layer         text        NOT NULL,"
            "  target        text        NOT NULL,"
            "  relation      text        NOT NULL,"
            "  cutoff        timestamptz NOT NULL,"
            "  window_days   integer     NOT NULL,"
            "  rows_planned  bigint      NOT NULL,"
            "  rows_deleted  bigint      NOT NULL,"
            "  detail        jsonb,"
            "  recorded_at   timestamptz NOT NULL DEFAULT now()"
            ");"
            # A slot whose audit table predates the re-derive (t_65c17e10) keeps its
            # rows: `detail` is where the re-chain's counts and member ids live, and
            # ADD COLUMN IF NOT EXISTS is the only migration this table has ever had.
            f"ALTER TABLE {AUDIT_SCHEMA}.{AUDIT_TABLE} "
            "  ADD COLUMN IF NOT EXISTS detail jsonb;"
            f"CREATE INDEX IF NOT EXISTS {AUDIT_TABLE}_recorded_at_idx "
            f"  ON {AUDIT_SCHEMA}.{AUDIT_TABLE} (recorded_at);"
        )
    conn.commit()


def record(conn, run_id: str, target: str, days: int, rows: list[dict]) -> None:
    ensure_audit_table(conn)
    with conn.cursor() as cur:
        for row in rows:
            cur.execute(
                f"INSERT INTO {AUDIT_SCHEMA}.{AUDIT_TABLE} "
                "(run_id, layer, target, relation, cutoff, window_days, "
                " rows_planned, rows_deleted, detail) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (run_id, "raw", target, row["relation"], row["cutoff"], days,
                 row.get("planned", 0), row.get("deleted", 0),
                 json.dumps(row["rederive"], default=str)
                 if row.get("rederive") else None),
            )
    conn.commit()


# --------------------------------------------------------------------------- #
# The source DSN (t_6159aa95)
# --------------------------------------------------------------------------- #
# `--target source` needs an address and a credential for the verisim source DB,
# and the pipeline already has both: `grocery_ingest_api.VERISIM_DB` builds them
# from `VERISIM_DB_{HOST,PORT,NAME,USER,PASSWORD}` with the same defaults below,
# and reaches the source by Docker service name on `datalab_shared`. So this tool
# reads the SAME variables instead of asking an operator to configure a second,
# independently-drifting copy of the credential.
#
# Why it matters (measured on test/107, 2026-11-15): no `VERISIM_*` variable was
# set in the airflow worker at all — the ingest worked because of these code
# defaults — so the previous `VERISIM_SOURCE_DSN`-or-refuse requirement meant the
# nightly `report_source_window` task exited 1 every night under `|| true` and
# reported nothing, for as long as it existed. A credential that is required but
# configured nowhere is not a safe default; it is a no-op with a paper trail.
#
# `VERISIM_SOURCE_DSN` wins when it IS set (a slot that pins the source somewhere
# else), and `--dsn` wins over both.
SOURCE_DB_ENV = {
    "host": ("VERISIM_DB_HOST", "verisim-grocery"),
    "port": ("VERISIM_DB_PORT", "5432"),
    "dbname": ("VERISIM_DB_NAME", "grocery"),
    "user": ("VERISIM_DB_USER", "verisim"),
    "password": ("VERISIM_DB_PASSWORD", "verisim"),
}


def source_db_target() -> dict:
    """The source DB's parts, from `VERISIM_DB_*` with the ingest's own defaults."""
    return {k: os.environ.get(var, default)
            for k, (var, default) in SOURCE_DB_ENV.items()}


def source_dsn(explicit: str | None = None) -> str:
    """`--dsn`, else `VERISIM_SOURCE_DSN`, else a DSN built from `VERISIM_DB_*`.

    Values are quoted because a password is not a URL: an unquoted `@`, `/` or `:`
    in one silently becomes a different host or database, or fails to parse at
    connect() time with a message about the wrong thing.
    """
    if explicit:
        return explicit
    pinned = os.environ.get("VERISIM_SOURCE_DSN")
    if pinned:
        return pinned
    t = source_db_target()
    return (f"postgresql://{quote(t['user'], safe='')}:{quote(t['password'], safe='')}"
            f"@{t['host']}:{t['port']}/{t['dbname']}")


def describe_source() -> str:
    """`host:port/dbname` — the safe half, for a log line. Never the credential."""
    t = source_db_target()
    if os.environ.get("VERISIM_SOURCE_DSN"):
        return "VERISIM_SOURCE_DSN"
    return f"{t['host']}:{t['port']}/{t['dbname']} (VERISIM_DB_* defaults)"


# --------------------------------------------------------------------------- #
# The interlock: is a load writing the layers this job deletes from?
# --------------------------------------------------------------------------- #
# `grocery_retention` must not overlap `grocery_ingest_api`. The ingest lands a
# table's whole source history into `raw_*` while this tool deletes the part of it
# outside the window, and on the source it is the reader of the rows this tool
# deletes. Overlapping them is two statements disagreeing about what the layer
# holds. Measured on a fresh test/107 (t_010b12d5): with the two catch-up runs
# created seconds apart, `plan` asked the catalog about a raw layer that was still
# being created (one red run per provision — and the absent-relation rule above is
# the defence in depth for that window, not a substitute for serialising), and
# when the LOAD won the race `verify` found rows older than the cutoff that the
# ingest's COPY had landed after the delete.
#
# The question is "is a load run in flight", and the authoritative store is
# Airflow's metadata database. Three ways to reach it are closed, each measured on
# test/107:
#
#   * the ORM (`DagRun`, `create_session`) — Airflow 3 refuses it from task code:
#     `RuntimeError: Direct database access via the ORM is not allowed in
#     Airflow 3.0`;
#   * `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` — a task's environment carries the
#     sentinel `airflow-db-not-allowed:///` on purpose, so the configured
#     connection string is not even a DSN;
#   * the REST API — a task has no token, and the API server is the thing most
#     likely to be busy while a load is in flight.
#
# What is left is the fact the e2e's own at-rest guard is built on: the metadata db
# is a SIBLING DATABASE on the same PostgreSQL server as the EDW
# (`postgres:5432/airflow` next to `postgres:5432/grocery`), reached with the
# connection the dbt profile already carries. So this reuses that host/port/user/
# password and swaps only the database name — no second copy of a credential, and
# nothing that can drift from `profiles.yml` without failing loudly.
METADATA_DB_ENV = "AIRFLOW_METADATA_DB"
METADATA_DB_DEFAULT = "airflow"


def metadata_conn(profiles_dir: str | None = None, profile_name: str = PROFILE_NAME):
    """Open the Airflow metadata db as a sibling of the EDW (see above)."""
    dbname = os.environ.get(METADATA_DB_ENV, METADATA_DB_DEFAULT)
    try:
        # The same credential and TLS policy as the EDW, with only the database
        # name swapped — resolved by edw.py, never copied here.
        return connect(profiles_dir=profiles_dir, profile_name=profile_name,
                       dbname=dbname)
    except Exception as exc:                              # noqa: BLE001 - loud
        raise RuntimeError(
            f"cannot read the Airflow metadata db {dbname!r} as a sibling of the "
            f"EDW ({type(exc).__name__}: {exc}). The retention gate cannot tell "
            "whether a load is in flight, and deleting blind is worse than "
            "waiting — set " + METADATA_DB_ENV + " if the metadata db is not a "
            "sibling of the EDW on that server."
        ) from exc


def loads_in_flight(conn, dag_ids) -> list[tuple[str, str, str]]:
    """`(dag_id, run_id, state)` for every in-flight run of `dag_ids`."""
    with conn.cursor() as cur:
        cur.execute(
            "select dag_id, run_id, state from dag_run "
            " where dag_id = any(%s) and state in ('running','queued') "
            " order by start_date", (list(dag_ids),))
        return [(row[0], row[1], row[2]) for row in cur.fetchall()]


def loads_in_flight_now(dag_ids, profiles_dir: str | None = None):
    """`loads_in_flight` on a fresh connection, for a sensor's poke."""
    conn = metadata_conn(profiles_dir)
    try:
        return loads_in_flight(conn, dag_ids)
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="delete-by-date retention for the grocery EDW",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true",
                      help="report what would be deleted (default)")
    mode.add_argument("--apply", action="store_true", help="delete")
    mode.add_argument("--verify", action="store_true",
                      help="assert nothing older than the cutoff remains")
    p.add_argument("--days", type=int, default=None,
                   help=f"raw-window in days (default {DEFAULT_RAW_DAYS})")
    p.add_argument("--target", choices=("edw", "source"), default="edw",
                   help="edw = the grocery EDW (default); source = the verisim "
                        "source DB, which is dry-run only without "
                        "--allow-source-delete")
    p.add_argument("--allow-source-delete", action="store_true",
                   help="permit --apply --target source")
    p.add_argument("--table", action="append", default=None,
                   help="restrict to a relation named in the registry (repeatable)")
    p.add_argument("--prune-orphans", action="store_true",
                   help="repair mode: report (or, with --apply, delete) child rows "
                        "whose parent this policy has already deleted — the rows "
                        "that predate the parent guard (t_dcc91646)")
    p.add_argument("--max-rows", type=int, default=DEFAULT_MAX_ROWS)
    p.add_argument("--run-id", default=os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "manual"))
    p.add_argument("--dsn", default=None, help="override the EDW DSN")
    p.add_argument("--profiles-dir", default=PROFILES_DIR)
    p.add_argument("--json", dest="json_path", default=None,
                   help="write the report here as well as printing it")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    days = DEFAULT_RAW_DAYS if args.days is None else args.days
    if days < 1:
        raise SystemExit(f"REFUSED: --days {days} is not a window. A retention "
                         f"window of zero days deletes everything.")

    dry_run = not (args.apply or args.verify)
    if args.prune_orphans and (args.target == "source" or args.verify):
        raise SystemExit(
            "REFUSED: --prune-orphans is a raw-layer repair (the EDW has no foreign "
            "keys, so an orphan there is silent). The source DB's edges are real "
            "constraints and its delete order already keeps them; point this at the "
            "EDW with --dry-run or --apply.")
    if args.target == "source" and args.apply and not args.allow_source_delete:
        raise SystemExit(
            "REFUSED: the verisim source DB is written by the generator's own "
            "backfill, which can re-create a window this job deleted. Its "
            "retention has to be coordinated with the generator — run dry here, "
            "and pass --allow-source-delete only after that is decided "
            "(docs/RETENTION.md).")
    # The EDW's window must stay above the source's (see `edw_window_refusal`).
    # The constant half of that floor needs no database, so a `--days` below it is
    # refused here — before a connection is opened, and on a host with no driver.
    # A dry run is NOT refused: "what would a 30-day policy take" is a legitimate
    # question, and answering it deletes nothing.
    if args.target == "edw" and not args.prune_orphans and (args.apply or args.verify):
        refusal = edw_window_refusal(None, days)
        if refusal:
            raise SystemExit(refusal)

    registry = resolve_registry(args.target, args.table)

    # The graph a relation's FAMILY is computed over (t_713d0342). It stays the
    # FULL registry — `--table` narrows what is deleted, not what is connected —
    # and every entry is the same dict object, so annotating one annotates both.
    family_graph: list[dict] | None = None

    # `--target source` and the EDW are two different servers with two different
    # credentials; `source_dsn` prefers `--dsn`, then `VERISIM_SOURCE_DSN`, then the
    # `VERISIM_DB_*` variables the ingest already uses (t_6159aa95). The EDW path is
    # unchanged: dbt's profiles.yml.
    dsn = source_dsn(args.dsn) if args.target == "source" else args.dsn

    conn = connect(profiles_dir=args.profiles_dir, dsn=dsn,
                   profile_name=PROFILE_NAME)
    conn.autocommit = False
    report = {"target": args.target, "window_days": days, "mode": "dry-run",
              "relations": []}
    try:
        # ── the EDW half's own guard, order and window ──────────────────────
        if args.target == "edw":
            # The raw layer has no catalog to read: its edges are DECLARED
            # (`RAW_FK_EDGES`), so the guard and the order come from the map — and
            # from the FULL registry, then filtered to `--table`, for exactly the
            # reason the source half documents below (t_6159aa95). Without this the
            # EDW delete is per-relation by date and a child whose own date is
            # inside the window outlives its parent (t_dcc91646: 10,561 rows).
            graph = apply_raw_graph(resolve_registry("edw"))
            targets = graph
            if args.table:
                wanted = {e["rel"] for e in registry}
                targets = [e for e in graph if e["rel"] in wanted]

            # A relation the ingest has not created on this slot yet (a reseed, a
            # fresh provision, a stale source image) is SKIPPED, not a crash: see
            # `relations_present`. The guard clauses that name it are dropped with
            # it, so the parents' statements stay valid.
            present = relations_present(conn, graph)
            registry, absent = without_absent(targets, present)
            # …and the FAMILY graph keeps the relations outside `--table`: a
            # targeted run still has to know that the row it is deleting belongs to
            # a family whose other members are present (t_713d0342).
            family_graph, _ = without_absent(graph, present)
            report["absent_relations"] = absent
            if absent:
                print(f"absent on this slot — skipped ({len(absent)}): "
                      f"{', '.join(absent)}")

            # Reported AFTER the prune so the order and the guards describe the
            # run that follows, not the registry it started from: a reader of
            # `retention-plan.json` on a half-loaded slot must not find a relation
            # in `edw_delete_order` that `absent_relations` says was skipped.
            report["edw_delete_order"] = [e["rel"] for e in registry]
            report["edw_parent_guards"] = {
                e["rel"]: [c["rel"] for c in e.get("blocking_children") or []]
                for e in registry if e.get("blocking_children")}
            report["edw_day_hold_guards"] = {
                e["rel"]: e["day_hold_with"]
                for e in registry if e.get("day_hold_with")}


            if not args.prune_orphans:
                # The contract half of the window floor: it can only TIGHTEN the
                # constant checked above, and it says which number it used.
                contract = (read_source_contract_best_effort()
                            if (args.apply or args.verify) else None)
                floor, origin = edw_window_floor(contract)
                report["edw_window_floor"] = {"days": floor, "origin": origin}
                report["source_contract"] = contract
                print(f"edw window — {days}d, floor {floor}d ({origin})")
                if args.apply or args.verify:
                    refusal = edw_window_refusal(contract, days)
                    if refusal:
                        report["refused"] = refusal
                        raise SystemExit(refusal)

        # The source-DB contract, read on every source run — before the plan, so
        # the numbers are printed next to it, and before any delete, where it is
        # a hard refusal (t_6bd8199e). It is recorded in the JSON report either
        # way: the nightly report task then carries the ordering, not just counts.
        if args.target == "source":
            print(f"source db — {describe_source()}")
            contract = read_source_contract(conn)
            report["source_contract"] = contract
            if contract:
                print(f"source contract — backfill_window_days="
                      f"{contract.get(CONTRACT_WINDOW, '?')} "
                      f"min_source_retention_days="
                      f"{contract.get(CONTRACT_MIN_RETENTION, '?')}")
            else:
                print(f"source contract — NOT PUBLISHED "
                      f"({CONTRACT_SCHEMA}.{CONTRACT_TABLE} absent or empty): "
                      f"a source --apply run will refuse")

            # An unset `--days` on the source means "the smallest window that
            # cannot race the generator", which is exactly what the contract
            # publishes. Falling back to the EDW's 30 would refuse every bare
            # source run for a reason the operator did not choose.
            if args.days is None:
                try:
                    days = int(str(contract.get(CONTRACT_MIN_RETENTION)))
                except (TypeError, ValueError):
                    days = DEFAULT_SOURCE_DAYS
                report["window_days"] = days
                print(f"source window — --days not given: using "
                      f"{CONTRACT_MIN_RETENTION}={days} from the contract"
                      if contract else
                      f"source window — --days not given: defaulting to {days}")

            if args.apply:
                refusal = source_window_refusal(contract, days)
                if refusal:
                    report["refused"] = refusal
                    raise SystemExit(refusal)

            # ── a relation the generator has not created yet is SKIPPED ────────
            # The same rule the EDW half applies (`relations_present`), for the
            # same measured reason: a slot is provisioned and reseeded while its
            # databases are still filling, and a scheduled run that fires in that
            # window must report "nothing to do yet" rather than red the slot
            # (t_010b12d5).
            #
            # On the source the failure looks different to the EDW's and worse:
            # `preflight_source_columns` asks `information_schema`, which has no
            # columns at all for a relation that does not exist, so an absent
            # relation reads as "every column it names is missing" and the run
            # REFUSES with a sentence about a schema mismatch that is not the
            # problem. Pruning by presence FIRST is what makes the preflight mean
            # what it says.
            #
            # The window, the guard and the order all come from the pruned
            # registry: an absent child must stop holding its parent (a
            # `NOT EXISTS` against an absent table is the same crash one level
            # down), and an absent parent must leave the plan.
            full = resolve_registry("source")
            present = relations_present(conn, full)
            full, absent = without_absent(full, present)
            registry = [e for e in registry if e["rel"] in present]
            report["absent_relations"] = absent
            if absent:
                print(f"absent on this source — skipped ({len(absent)}): "
                      f"{', '.join(absent)}")

            # The registry is written against the EDW's shape; check it against
            # the source's before counting or deleting anything (t_6bd8199e).
            missing = preflight_source_columns(conn, registry)
            report["source_missing_columns"] = missing
            if missing:
                raise SystemExit(
                    f"REFUSED: {len(missing)} column(s) the registry references "
                    f"do not exist in the source DB: {', '.join(missing)}. The "
                    f"EDW's raw relations carry a flattened payload (each child "
                    f"row repeats its parent's business date); the source is "
                    f"normalised. Add a SOURCE_OVERRIDES entry for the relation "
                    f"and its parent instead of inventing the column.")

            # …and its foreign keys decide the ORDER and the parent guard: the
            # source is constrained, the EDW's raw tables are not. This runs
            # BEFORE any count or delete, and it is the step that can REFUSE
            # (composite FK) or refuse a cyclic graph.
            #
            # Built from the FULL registry (pruned by presence, above), then
            # filtered to `--table`: the guard is
            # `NOT EXISTS (<child>)`, so a graph computed over the requested subset
            # alone would not know the children outside it and would delete a parent
            # they still reference — the ForeignKeyViolation this guard exists to
            # prevent, re-introduced by a targeted run.
            graph = apply_source_graph(conn, full)
            family_graph = graph
            if args.table:
                wanted = {e["rel"] for e in registry}
                graph = [e for e in graph if e["rel"] in wanted]
            registry = graph
            # The source-side re-derive is part of the IMAGE, and the contract says so:
            # check it BEFORE any delete, and refuse `--apply` when it is missing
            # rather than pruning a derived-state relation and leaving the drift
            # (`source_rederive_refusal`, t_65c17e10). A dry run reports the same fact
            # and exits 0 — "what would a prune take" is still a legitimate question.
            for entry in [e for e in registry if e.get("rederive")]:
                descriptor = entry["rederive"]
                cur = conn.cursor()
                try:
                    present = source_rederive_present(cur, descriptor)
                finally:
                    cur.close()
                contract_value = (contract or {}).get(descriptor["contract_key"])
                report["source_rederive"] = {
                    "relation": entry["rel"],
                    "function": descriptor["function"],
                    "contract_key": descriptor["contract_key"],
                    "contract_value": contract_value,
                    "present": present,
                    "invariants": list(descriptor["invariants"]),
                }
                print(f"source re-derive — {descriptor['function']}: "
                      f"{'present' if present else 'ABSENT'}; "
                      f"{descriptor['contract_key']} = {contract_value!r}")
                if args.apply:
                    refusal = source_rederive_refusal(descriptor, present)
                    if refusal:
                        report["refused"] = refusal
                        raise SystemExit(refusal)
            report["source_delete_order"] = [e["rel"] for e in registry]
            report["source_parent_guards"] = {
                e["rel"]: [c["rel"] for c in e.get("blocking_children") or []]
                for e in registry if e.get("blocking_children")}
            report["source_day_hold_guards"] = {
                e["rel"]: e["day_hold_with"]
                for e in registry if e.get("day_hold_with")}


        if args.prune_orphans:
            # The repair for rows the pre-guard runs already orphaned. It deletes
            # NOTHING by date: an orphan names a parent that is already gone, so it
            # is out of the policy's window by construction.
            found = plan_orphans(conn, registry)
            report["orphans"] = found
            total_orphans = sum(r["orphans"] for r in found)
            if dry_run:
                report["mode"] = "prune-plan"
                print(f"retention orphan plan — target=edw "
                      f"({total_orphans:,} row(s) name a parent that is not there)")
                for r in found:
                    print(f"  {r['child']:34s} {r['orphans']:>12,}  "
                          f"{r['fk']} not in {r['parent']}")
            else:
                print(f"retention orphan prune — target=edw ({total_orphans:,} row(s))")
                done = prune_orphans(conn, registry, args.max_rows)
                record(conn, args.run_id, args.target, 0, [
                    {"relation": r["child"],
                     "cutoff": datetime.now(timezone.utc),
                     "planned": r["orphans"], "deleted": r["deleted"]}
                    for r in done])
                report["mode"] = "prune"
                report["orphans"] = done
                report["rows_deleted"] = sum(r["deleted"] for r in done)
                print(f"retention orphan prune — {report['rows_deleted']:,} row(s) "
                      f"deleted, recorded in {AUDIT_SCHEMA}.{AUDIT_TABLE} "
                      f"(window_days = 0 marks a prune) run_id={args.run_id}")
                if report["rows_deleted"]:
                    print(f"WARNING: {report['rows_deleted']:,} orphan row(s) existed "
                          "BEFORE this run. The parent guard and the ingest's "
                          "retention floor are what stop new ones; a count that "
                          "comes back is a load defect (t_dcc91646).",
                          file=sys.stderr)
        elif args.verify:
            rows = verify(conn, registry, days, family=family_graph)
            report["mode"] = "verify"
            report["relations"] = rows
            dirty = [r for r in rows if r["remaining_older_than_cutoff"]]
            print(f"retention verify — target={args.target} window={days}d "
                  f"({_cutoff_summary(rows)})")
            for r in rows:
                if r.get("skipped"):
                    print(f"  {r['relation']:38s} {'—':>12}  skipped — {r['skipped']}")
                    continue
                flag = "STILL THERE" if r["remaining_older_than_cutoff"] else "clean"
                print(f"  {r['relation']:38s} {r['remaining_older_than_cutoff']:>12,}  {flag}")
            report["ok"] = not dirty
            if dirty:
                print(f"FAIL: {len(dirty)} relation(s) still hold rows older than "
                      f"the cutoff", file=sys.stderr)
        else:
            planned = plan(conn, registry, days)
            total = sum(r["planned"] for r in planned)
            if dry_run:
                report["relations"] = planned
                print(f"retention plan — target={args.target} window={days}d "
                      f"({total:,} rows; {_cutoff_summary(planned)})")
                for r in planned:
                    print(f"  {r['relation']:38s} {r['planned']:>12,}  by {r['by']}")
            else:
                print(f"retention apply — target={args.target} window={days}d")
                done = apply(conn, registry, days, args.max_rows,
                             family=family_graph)
                record(conn, args.run_id, args.target, days, done)
                report["mode"] = "apply"
                report["relations"] = done
                report["rows_deleted"] = sum(r["deleted"] for r in done)
                print(f"retention apply — {report['rows_deleted']:,} rows deleted, "
                      f"recorded in {AUDIT_SCHEMA}.{AUDIT_TABLE} "
                      f"run_id={args.run_id} ({_cutoff_summary(done)})")
        report["total"] = sum(r.get("planned", 0) for r in report["relations"])
    finally:
        conn.close()

    if args.json_path:
        with open(args.json_path, "w") as fh:
            json.dump(report, fh, indent=2, default=str)
    return 0 if report.get("ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
