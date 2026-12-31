"""
Grocery Ingest — API Method DAG
================================
Ingests grocery source data from the Verisim HTTP API into the EDW raw schemas.
This is the sole ingestion path into the EDW (Meltano has been removed from the stack).

Strategy per table:
  - Full refresh: TRUNCATE raw table then reload all rows via paginated API calls. A
    row a surviving raw child still names is HELD across the reload
    (t_2fa53569 — `apply_retention.hold_referenced_parents` /
    `restore_held_parents`): the source keeps its own, narrower window, so a parent
    the EDW retention held can be absent from what the reload fetches, and truncating
    it would orphan every child naming it.
  - Incremental: query MAX(watermark_col) from raw table, fetch records created
    after that timestamp. Falls back to 365 days ago on an empty table.

Read order: a route that references another relation is read BEFORE the route
that serves it (REFERENCING_ROUTES, wired as task dependencies below). Every
read is a snapshot of a live source, so a child route read after its parent can
pick up a generator tick the parent's window had already closed over — events
whose orders never landed, and a failing staging FK test on a healthy ingest.
The referenced route's window then ends where its referencing routes' reads ended
(`cut_from`), not at its own task start: both sides of a foreign key are judged
at one instant, so the tick that would otherwise fall between them cannot. A cut
is that INSTANT, never a window bound: a DAG-param reload's `end_dt` is a
coverage bound (2000-01-01 → 2100-01-01) that nothing was read at, so a param
window reports its own read end as its cut instead (`operator_bound` in
`ingest_table`, and the refusal in `_assert_cut_is_an_instant`).

One pair needs a third thing on top of the read order and the cut, because its
rows MUTATE after they are inserted: an online order's `status` moves long after
its `created_at`, so a window anchored on the insert clock can neither see a
state change on a row the watermark passed (the row is never re-read) nor be
bounded by the child's read instant safely (an order excluded for having moved
after it would sit below the next insert-clock watermark, i.e. lost, not
delayed). Such a route is declared in `AS_OF_ROUTES`, anchored on the clock that
moves with the mutation, and bounded by the instant its referencing route read
to — `[MAX(<state clock>), the child's cut]`, both ends from one instant, so the
state the parent holds matches the snapshot boundary the child was read at. That
bound is an EXCLUSION on a clock that keeps moving, so the rows it excludes are
loaded immediately after the load (`_repair_as_of_gap`) and the outcome is
measured (`_assert_as_of_children_resolve`): without it, every order that ticked
between the child's read and its own would leave children in raw with no parent —
see AS_OF_CHILD_KEYS.

The source (Verisim HTTP API + source DB) is addressed by Docker service name on
the shared network — see the `datalab_shared` network in
verisim-grocery/compose.yaml. It is deliberately not derived from the host's
`IP` env var: a stale IP makes the ingest read another instance's dataset
instead of failing (t_05b48b69).

The DAG ends with `verify_raw_vs_source`, an invariant that compares every raw
table's row count against its source relation and fails the run when the EDW
holds more rows than the source. See SOURCE_RELATIONS for the mapping.

Absent routes — the rule this DAG applies when the source does not serve one
(t_d46546ec)
-------------------------------------------------------------------------------
A route can be missing from the source in two different ways, and this DAG
treats them differently on purpose:

* **200 with a flag** (`DEGRADING_PAYLOAD_FLAGS`: `/grocery/pos/customers`,
  `/grocery/inventory/stockout-events`, `/grocery/inventory/sku-demand-daily`).
  The source TELLS us the relation is absent. The load **refuses** — a `full`
  load truncates before it fetches, so honouring an empty body would wipe a good
  raw table and leave a populated-looking empty relation behind.
* **404, route not registered.** There is no body at all. If the relation's dbt
  staging model is written to survive its absence (`raw_relation_exists()` in
  `models/staging/*.sql`), the load **SKIPS**: no `raw_*` table is created, the
  staging model builds as a typed empty set, and the dependent marts emit ZERO
  rows. If the staging model does NOT degrade, the load still **fails** — that
  absence would break `dbt parse` for the whole staging layer, since
  `dbt run --select staging` is one invocation.

So the classification is derived, never listed here: `_assert_route_served`
reuses `verisim_readiness.degrading_raw_relations()`, the same set the readiness
sensor classifies with, so the gate and the load cannot disagree about one
relation. A hand-maintained list is what t_17927141 exists to prevent. When the
set cannot be derived (unreadable dbt project) it is EMPTY and every 404 route
keeps failing — the load never relaxes its own rule on missing evidence.

Nothing about a skip is silent. The task logs a WARNING naming the relation, and
`verify_raw_vs_source` reports the slot as DEGRADED with each relation named —
while still failing on excess or skew, so a stale-image slot cannot hide a real
reconciliation failure. `dbt source freshness` independently goes red on the
absent relations. The durable fix is the source serving them (Verisim
t_bed5eab3); this rule makes a stale slot degraded-but-working rather than
wedged.

For a full historical backfill, pass DAG params:
  {"start_dt": "2026-01-01T00:00:00", "end_dt": "2026-03-22T23:59:59"}
Incremental tables will use those bounds instead of the watermark.

Tables: 34 across 9 schemas.

Schedule: None — trigger manually or via Airflow API.
"""
from __future__ import annotations

import logging
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg2
import psycopg2.extras
import requests
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from pipeline_dag import build_dag

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Connection config
# ---------------------------------------------------------------------------

import os
import sys

# `apply_retention.py` owns the retention POLICY — which relation ages on which
# business-date column, for how long, and which relations have no business date at
# all. The reconciliation at the bottom of this DAG has to know exactly that to
# compare inside the window both layers keep (t_9c97de35), so it imports the
# registry instead of carrying a second copy of those columns: a table added to the
# retention policy and not to the invariant (or the reverse) is then a parse-time
# error here rather than a quiet asymmetry between two hand-kept lists.
#
# The import is unconditional. The module is pure at import time (its driver import
# is already behind a try/except of its own), and a missing `tools/` means the DAG
# cannot know what a row's age is — which must be loud, not a silent fall back to
# whole-table comparison.
_TOOLS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
if not os.path.isdir(_TOOLS_DIR):
    # A probe copy of this file lives outside the bundle (the suites support
    # `GIA_DAG_PATH=/tmp/…` to exercise an un-deployed revision) — it must still
    # find the real tool rather than fail to import.
    _TOOLS_DIR = "/opt/airflow/dags/tools"
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)
import apply_retention  # noqa: E402  (path set above)
# The EDW credential/connection owner (t_e80cce98). Imported here, once, so every
# connection in this DAG — and every module that imports this one — goes through
# the same resolver instead of building its own dict.
from edw import connect as edw_connect  # noqa: E402  (path set above)

# Response format: JSON, deliberately — this loader does not use the CSV export
# (verisim t_e1a82c0c added `?format=csv` as middleware on every data route).
#
# Recorded as a decision rather than left implicit, because the CSV export is
# genuinely better for some workloads and someone will reasonably propose it. It
# does not fit this loader, for three reasons that are all load-bearing:
#
#   1. This loader's correctness argument rests on the JSON `total`. It probes the
#      window twice (before and after the fetch), reconciles distinct primary keys
#      against `min(before, after)`, and fails the task on a shortfall — which is
#      how the 271 lost online.order_events rows were caught even though the API
#      kept reporting a matching count. CSV moves pagination into response headers
#      (`X-Total`, `X-Limit`, `X-Offset`, `X-Rows-Exported`), so every one of those
#      checks would have to be rewritten against headers rather than the body.
#   2. The `total` is what lets `_fetch_all` size its window split before issuing
#      a request (`ceil(total / limit)` sub-windows). A CSV page carries no count
#      in-band, so sizing would cost an extra round trip per split.
#   3. It buys nothing here. The export is for ad-hoc analysis and for bulk-loading
#      a file-reading warehouse. This loader streams pages into Postgres with a
#      PK upsert and a schema-drift gate that needs the per-row column set of a
#      JSON object — a CSV row is a string, so `_detect_schema_drift` and
#      `_coerce` would both have to be rebuilt around it.
#
# Measured against the image these routes are not on yet (sha256:39f53c44):
# `?format=csv` returned the JSON envelope unchanged, so switching would have been
# a silent no-op that looked like it worked. Revisit if a file-based bulk path is
# ever wanted — that is a different loader, not a flag on this one.

# ---------------------------------------------------------------------------
# Source address — the Verisim instance that belongs to THIS stack
# ---------------------------------------------------------------------------
# Resolved by Docker service name over the shared network (see the
# `datalab_shared` network in verisim-grocery/compose.yaml). Both the HTTP API
# and the source DB are addressed this way, and deliberately NOT through the
# host's `IP` env var.
#
# Why: `IP` is a host-specific value baked into the container environment when
# the container is created. When it goes stale the ingest does not fail — it
# quietly reads a *different* instance's dataset and writes it into our EDW as
# if it were ours (t_05b48b69, 2026-09-21: the worker still carried
# IP=192.168.1.7 from the host being replaced, so a fresh dev instance ingested
# 1,136,360 transactions from the old instance while its own source held
# 98,112 — and then spent hours pulling that instance's 6.6M transaction_items).
# Service DNS cannot drift: it resolves inside the stack or the task fails.
VERISIM_API_URL = os.getenv("VERISIM_API_URL", "http://verisim-grocery:8000")
# NOTE: this source DB has NO sslmode, deliberately (t_2cecee9b).
#
# The shared EDW was moved to verify-full TLS in that card, but this connection
# points at the verisim-grocery container's own embedded Postgres, which still
# reports `ssl = off` (measured on dev, 2026-10-01) and is published on
# 0.0.0.0:5499. Adding sslmode=verify-full here would therefore FAIL every
# ingest with a certificate error — the failure mode would be "the pipeline
# stopped", which is much worse than the cleartext it would prevent, and it
# would be a failure I introduced by editing a dict I could not fix properly.
#
# So this is a documented residual, not an oversight:
#   * The source DB lives inside the verisim release image (pinned by digest in
#     verisim-grocery/compose.yaml). This repo cannot enable ssl=on on it or
#     ship a pg_hba.conf for it — that is a change to the verisim image, owned
#     by verisim-dev.
#   * Its credential is the `verisim` role, not the `postgres` superuser, so the
#     blast radius of a sniff is smaller than the EDW's.
#   * The `datalab_shared` bridge that carries it also carries the EDW, so the
#     amplifier (a compromised container on that network) is the same one the
#     EDW side now mitigates.
#
# Closing it properly needs a verisim card: enable ssl=on with a certificate the
# worker trusts, then add sslmode here. Until then this connection is cleartext
# and the fact should be visible rather than implied safe.
VERISIM_DB = {
    "host": os.getenv("VERISIM_DB_HOST", "verisim-grocery"),
    "port": int(os.getenv("VERISIM_DB_PORT", "5432")),
    "dbname": os.getenv("VERISIM_DB_NAME", "grocery"),
    "user": os.getenv("VERISIM_DB_USER", "verisim"),
    "password": os.getenv("VERISIM_DB_PASSWORD", "verisim"),
}

# The EDW credential has ONE owner: `tools/edw.py` (t_e80cce98). This DAG used to
# carry an `EDW_CONN` dict — host, port, user, an env-read password and the
# sslmode/sslrootcert pair — which is how t_521f96b2's rotation reached this file
# and missed three others (t_f4bd4e9b). It is gone: `_edw_conn()` asks edw.py,
# which reads dbt's own `profiles.yml`, so the host, the credential and the TLS
# policy (`sslmode=verify-full` + the CA path, t_2cecee9b) cannot drift between
# the transform and the load.
PAGE_SIZE = 1000  # legacy default page size; the effective page is probed per route (_effective_limit)
PREFERRED_LIMIT = 10_000  # largest page this API accepts on most routes (422 above it, measured)
API_MAX_LIMIT = 1000  # every route accepts this page size — last resort for the probe
PAGE_OVERLAP_FRACTION = 20  # consecutive pages overlap by 1/N of the page size — a boundary trip-wire, not the completeness guarantee (see _fetch_pages)
SMALL_TABLE_THRESHOLD = API_MAX_LIMIT  # kept for compatibility: page size below which one request suffices
MAX_PAGES = 10_000  # safety cap: fail if pagination exceeds this (infinite loop guard for volatile endpoints)
DISTINCT_TRACK_MAX = 1_000_000  # primary keys held in memory to verify a load landed everything the source advertised
STRANDED_REPORT_MAX = 2_000  # source rows below a reach held in memory to NAME the ones raw is missing
_PAGE_LIMIT_CACHE: dict = {}  # path -> largest `limit` the route accepts (probed once)
_WINDOW_CACHE: dict = {}  # path -> (start_param, end_param) the route accepts, or None
_ROUTE_PARAMS_CACHE: dict = {}  # path -> set of query parameters the route declares (None = spec unreadable)
WINDOW_FAR_FUTURE = "2100-01-01"  # end bound for a full load: history tables hold future-dated rows (schedules)
# How far a read cut may sit ahead of this worker's clock before it is refused.
# A cut is an INSTANT a read provably ended at, so it can never be in the
# future — see `_assert_cut_is_an_instant`. The slack is for the same-second
# case and for a cut taken on a task that started while this one was parsing.
CUT_FUTURE_SLACK = timedelta(minutes=5)
INCREMENTAL_FALLBACK_DAYS = 365  # lookback when raw table is empty
RETENTION_FLOOR_DAYS = 32  # oldest date raw may hold — grocery_retention's window (t_dcc91646)
RETENTION_DAYS_VARIABLE = "grocery_retention_raw_days"
FETCH_RETRIES = 4  # attempts per page request before failing the task (no partial-load-on-error)
FETCH_RETRY_BACKOFF = 2.0  # seconds; exponential per attempt, capped at 30s

# ---------------------------------------------------------------------------
# Reach-back: for a watermark the route's window cannot express
# ---------------------------------------------------------------------------
# An incremental load's start bound is `MAX(watermark_col)` of the raw table.
# That is only sound when the source stamps the column with the *insert* time
# and never moves a row backwards. A column that DOES move backwards is a
# *backdating* watermark: the watermark a run holds is then its newest row,
# while the batch that inserted it carries most of its rows in the past, so
# every row a later batch backdates below the watermark is below the window of
# every subsequent run — forever, and nothing notices, because the run
# reconciliation only knows the *requested window's* advertised total (a row
# never inside the window was never advertised) and verify_raw_vs_source is
# one-sided. The fix for that shape is a bounded reach-back, listed per table
# in INCREMENTAL_LOOKBACK_DAYS below.
#
# THERE ARE TWO SHAPES, and the second one is why this registry has six entries.
# The first is a BACKDATING watermark: the column itself moves backwards. The
# second is a MISMATCHED CLOCK: the watermark is monotone and immutable — the
# insert clock, the best case the section above describes — but the route's bound
# parameter filters a DIFFERENT column, so subtracting days from the watermark and
# handing the result to the route is arithmetic across two clocks. That is the
# vendor feeds (t_bfe3692b): `created_at` is what they watermark on and what the
# route serves, while `start_date`/`end_date` filter `delivery_date` and
# `start_dt`/`end_dt` filter `event_dt`. A row the source inserts late for an
# earlier business day is therefore below a window whose start is READ AS a
# business date, and the watermark — walking forward on the insert clock — never
# comes back for it. The reach heals it for the same reason it heals the first
# shape: the start moves back far enough that every business date the source can
# still re-write is inside the window, so the row's relation to the watermark
# stops mattering.
#
# Which shape a table has is decided by the ROUTE, so read the route's filter
# (`verisim base/api/main.py`) before deciding anything. `WHERE d.delivery_date >=
# %s` with `d.created_at` in the payload is the second shape. `WHERE
# m.created_at::date >= %s` is a window on the watermark's own clock and needs no
# entry at all.
#
# The pair this mechanism was built for is off it as of t_b474c79e, and the
# history is worth keeping because it is what justifies the registry entries:
# `pos.returns.return_dt` is backdated by
# `verisim-grocery:/app/generator/models/returns.py` —
#
#     return_dt = txn_dt + timedelta(days=random.randint(AGE_MIN_DAYS=2, 21))
#     if return_dt > sim_dt: return_dt = sim_dt
#
# with `txn_dt` a transaction aged 2-14 days — so t_4788529f reached 21 days
# back of the watermark (the generator's own maximum offset) to reach the
# backdated half of a nightly batch. That was a stopgap: bounded, but it
# re-reads N days of `return_dt` density (~750 rows/day on the dev source,
# ~16k rows / ~16 requests a night) to catch a delta of a few hundred rows.
#
# Both return routes now expose the *insert* clock instead — `created_after` /
# `created_before` filtering `pos.returns.created_at` (`DEFAULT NOW()`, written
# by the same statement as the row), shipped as verisim `373cbe3` (t_5d2e2ab0)
# — so both tables watermark on `created_at` and the delta is the batch itself.
# The measured case for the switch, on the dev source's newest batch (80
# returns / 109 lines inserted 2026-09-21T07:08:27Z, `return_dt` spanning back
# to 2026-08-24): the old `[MAX(return_dt), now]` window reached 53/80 returns
# and 74/109 lines; the created_at window reached 80/80 and 109/109, with
# `total` matching SQL exactly (probe by verisim-dev, t_5d2e2ab0).
#
# What the entries empty at that switch, and why the mechanism stays: the shape
# recurs, and this is the only tested implementation of it.
# The recurrence is no longer hypothetical. `pos.transactions.transaction_dt`
# and `online.orders.placed_dt` are backdated the same way after any backfill
# (measured by verisim-dev on a fresh local seed: 89320 of 92741 transactions
# and 10699 of 11062 orders more than a day below the table's own last insert),
# and on the dev slot a POS gap-fill did land the losing rows — 10 transactions
# and 129 lines below raw's watermark, the source of the live dbt WARN
# `relationships_stg_pos_loyalty_point_transactions...`. That was fixed the same
# way as the returns (t_886f7d67) rather than by registering an entry here:
# every table this mechanism was built for is now on its route's insert clock,
# and a bounded window is a heal, not a guarantee — a reseed/backfill burst that
# backdates further than N in one wall-clock stretch lands below it, and is what
# the param-driven full reload is for (airflow/README.md → "Forcing a full
# reload"). Register one here only for a watermark column whose route still has
# no insert clock; the entry is config (watermark_col, api_start_param,
# api_end_param) and has to shift the *configured* bounds.
#
# ---------------------------------------------------------------------------
# t_64da90fb registered the first entry, on the last route still on a backdating
# date column with no insert clock: `/grocery/timeclock/events`.
# ---------------------------------------------------------------------------
# `timeclock.events.event_dt` is business time — the simulated instant a punch
# belongs to — and the source writes rows BELOW the newest row on that clock in
# two ways that are both legitimate:
#
#   * realtime: `generate_events()` stamps each tick's rows with
#     `simulation_dt.replace(minute=random.randint(0, 59))`, so a row written at
#     00:58 can carry 00:05 — below a watermark another employee's 00:58 row has
#     already set;
#   * any late write: a repaired or re-generated employee-day (the backfill's
#     `generate_day_events` for a past day, or a pair completed after the fact)
#     is stamped with that day's timestamps, not with the moment it was written.
#
# Measured on dev 106 while the loss was LIVE (2026-09-30: source 11008 rows
# against raw's 11006, 0 raw-only keys): the two invisible rows are one
# employee-day on 2026-09-27 — clock_in 00:25 / clock_out 01:04, INSERTed at
# 18:16:35 that evening, i.e. ~17h below a watermark that had already passed
# 16:13. They are a MATCHED pair, so `assert_timeclock_pairs` was green on both
# sides and the staging suite was clean: this shape is invisible to every gate
# the stack had (the run reconciliation only knows the requested window's
# advertised total, and verify_raw_vs_source fails on excess only).
#
# The reach is 365 days = this DAG's own history horizon (INCREMENTAL_FALLBACK_DAYS,
# and the width the documented full reload uses). The row that can be backdated
# deepest is the OLDEST day the source can re-write, which is bounded by how much
# history the source holds — so a small static N would rot as a deployment ages,
# while 365 covers any source younger than a year. It is cheap here specifically:
# this table's whole history is ~11k rows, so the window walk takes 2 requests
# (measured on dev 106: the pre-change run fetched 3 rows in 1 request, the
# post-change run 11008 rows in 2, 0.9s of the task's ~2s).
#
# THE REACH IS CLAMPED AT THE RETENTION FLOOR (t_dcc91646). 365 days is wider than
# the raw layer is allowed to keep, so unclamped it re-reads rows the policy has
# deleted — including children whose parents it deleted, which is how 639 stockout
# events and 167 order events re-entered raw after the first EDW retention run and
# made the next load refuse. `_retention_floor_start` raises the start to
# `now - grocery_retention_raw_days`, which is still months more than the watermark
# alone can bound.
#
# SO A REACH LONGER THAN THE RETENTION WINDOW NEVER WIDENS THE FETCH, BY
# CONSTRUCTION (t_ef10217e). The reach is deliberately NOT derived from the
# retention policy — it stays 365 days — and the consequence is the one thing a
# reader of the window log has to know: for any watermark older than the policy
# window, `max(watermark - reach, now - RETENTION_DAYS)` IS the floor, and for a
# watermark inside it the watermark itself is, so the reach moves the start in
# neither case. That is fine, and it is not a leftover: the reach is what bounds
# the residue band `[retention floor, window start)` that
# `_assert_no_stranded_rows` measures — the only place a row the reach cannot
# carry is ever detected — and it is what covers the source's whole span of the
# watermark clock (test 4e). Deriving it from retention would shrink that band to
# nothing and make both assertions vacuous. The subtraction is still exercised
# (test 2e-iii widens the floor for one drive), so a slot that raises
# `grocery_retention_raw_days` above the reach gets the arithmetic, not the floor.
#
# What the reach still cannot take is guarded, not assumed:
# `_assert_no_stranded_rows` runs after every load of a registered table and
# fails it when the source holds a row below the reach that was already written
# when this run read — the one residue the mechanism cannot heal.
INCREMENTAL_LOOKBACK_DAYS: dict[str, int] = {
    "timeclock_events": 365,
    "inv_stockout_events": 365,
    "inv_sku_demand_daily": 365,
    # ── The vendor inventory feeds: the reach RETIRED here (t_bfe3692b) ───────
    #
    # Until 2026-10-25 these three were the SECOND shape at the top of this
    # section, and they are worth keeping on the record because the shape recurs:
    # their watermark was the insert clock (`created_at`, exact and immutable),
    # while the route's bound params filtered a BUSINESS column —
    #
    #   route                  bound params          the filter those params hit
    #   short-ship-events      start_dt/end_dt       se.event_dt
    #   dsd-deliveries         start_date/end_date   d.delivery_date
    #   dsd-delivery-items     start_date/end_date   d.delivery_date (parent join)
    #
    # — so the number computed from the watermark was read as a business date.
    # Because the 30-day backfill writes a month of history at the wall clock it
    # ran at, EVERY row sat above its own business date, and the unreached window
    # was therefore EMPTY of history rather than merely narrow. MEASURED on CT107,
    # 2026-10-25, watermark 2026-10-25T16:29:43-04:00:
    #
    #   window today..today       dsd_delivery_items 0    dsd_deliveries 0   shorts 88
    #   window 365 days back      dsd_delivery_items 207  dsd_deliveries 52  shorts 2022
    #
    # with 52/52 deliveries, 207/207 items and 2022/2022 shorts having
    # `created_at::date > business date` (max lag 30 / 30 / 27 days). The 25 items
    # and 216 shorts a run-1 full reload missed while the generator was still
    # writing were then unreachable from run 2 onward — permanently, silently, and
    # with `verify_raw_vs_source` green, because that check is one-sided by design
    # and a shortfall is not a failure to it.
    #
    # The 365-day reach was the compensating control. It is GONE as of verisim
    # `13cf437` (t_70051ceb), which gives all three routes `created_after` /
    # `created_before` filtering the row's OWN insert clock — `d.created_at`, the
    # ITEM's `i.created_at`, `se.created_at` — additive to the business windows and
    # applied in both the count and the page query. The window is now cut on the
    # clock the watermark moves on, so `[MAX(created_at), now]` is exact and there
    # is nothing to reach back to. Their TABLE_CONFIGS entries carry the new bound
    # names; tests/test_incremental_watermarks.py 1h pins them, and 4c measures the
    # live route's `total` against the source's own SQL for the same window.
    #
    # Do not re-register them: a reach would re-read 207 / 52 / 2022 rows on every
    # run to buy a guarantee the window already gives, and check 2a forbids it.
    #
    # ── ...and the FOURTH vendor feed stays out, deliberately ────────────────
    #
    # `/grocery/inventory/supplier-credit-memos` filters `m.created_at::date`: the
    # SAME clock its table watermarks on. The start bound is therefore the
    # watermark's own date, which re-reads that entire day, so a memo inserted later
    # the same day is fetched by the very next run. There is nothing for a reach to
    # reach. Measured on CT107 2026-10-25: the today-only window returns all 746
    # rows, the same count a 365-day window returns, because the backfill wrote
    # every memo at the wall clock it ran at. tests/test_incremental_watermarks.py
    # 2e pins this as a NON-entry: a reach here would re-read the whole table to
    # buy nothing.
}

# The source relation's INSERT clock for every table registered above, as a
# column name on its `SOURCE_RELATIONS` entry: what `_assert_no_stranded_rows`
# reads to tell a row that already existed when this run read the source from
# one the source wrote since (`created_at` is `DEFAULT NOW()`, written by the
# same statement as the row). A registration without a clock here cannot be
# guarded at all, so it is a configuration error and fails at DAG parse time.
BACKDATING_SOURCE_CLOCKS: dict[str, str] = {
    "timeclock_events": "created_at",
    # `created_at` is DEFAULT NOW() on both lost-sales tables (generator
    # schema.sql), which is what this guard wants to read — but NEITHER route
    # serves it. `/grocery/inventory/stockout-events` returns stockout_id,
    # channel, the parents, quantities, prices, event_dt and scenario_tag;
    # `/grocery/inventory/sku-demand-daily` returns the six measures, line_count
    # and last_updated. So the guard reads the insert clock off the SOURCE table
    # (which has the column) while the window is set by the route's business
    # clock. That is exactly the timeclock_events arrangement, and it is a
    # verisim-side gap: serving `created_at` on both routes is the durable fix
    # (carded from t_a965bdb0's offer) and would let both tables move off the
    # 365-day reach. Until then the reach is what makes a late write land.
    "inv_stockout_events": "created_at",
    "inv_sku_demand_daily": "last_updated",
    # The three vendor inventory feeds left this dict with their reach (t_bfe3692b
    # → verisim t_70051ceb): their routes now cut the window on `created_at`, the
    # watermark's own clock, so the "is a source row older than my reach" question
    # no longer exists for them. Every entry left is the backdating shape — a
    # watermark column the source writes BELOW itself — which is the only reason a
    # reach, and therefore this guard, is still registered anywhere.
    # inv_supplier_credit_memos stays out of both dicts: its route filters
    # `m.created_at::date`, so its window already sits on the watermark's clock and
    # a reach would only re-read history the exact window returns.
}

# The column on the SOURCE relation that the reach window is CUT on — the clock a
# stranded row sits below, and therefore the clock `_assert_no_stranded_rows` has
# to measure with. One entry per registered table, enforced at parse time below.
#
# It is not the watermark column in general (t_bfe3692b). `_assert_no_stranded_rows`
# counts source rows `clock < window_start`, where `window_start = watermark - N
# days`. For a table the source writes BELOW its own watermark column — the
# backdating shape, which is all that is registered today — the two coincide and
# the guard's original `watermark_col` measure is right. For a table whose
# watermark is exact but whose route filtered a DIFFERENT column they did not:
# subtracting the reach in `delivery_date` / `event_dt` space while measuring
# `created_at < watermark - 365d` asks whether the SOURCE is more than a year old
# (never, on a fresh seed) while the loss the reach exists for is a row whose
# BUSINESS date fell below the window. Reading the wrong clock there turned the
# guard into a no-op for exactly the tables that had just lost rows.
#
# Today every entry names the same column twice. The only instance of the other
# shape was the three vendor inventory feeds, and they now cut their window on
# `created_at` — their routes serve `created_after`/`created_before` (verisim
# `13cf437`, t_70051ceb) — so their reach came out of INCREMENTAL_LOOKBACK_DAYS
# and their entry came out of here. The pair form and the guard's `window_clock`
# argument are KEPT on purpose: the shape has now recurred twice, this is the
# tested implementation of it, and a future route that filters something other
# than its insert clock needs the registration rather than a redesign.
#
# Each entry is (source SQL expression, raw column). The two are not always the
# same string: `inv.dsd_delivery_items` has no `delivery_date` of its own — the
# route joins the parent to filter on it — so its source side was a correlated
# lookup of the parent's date while the raw side read the `delivery_date` the
# payload carried. A bare column name there is a hard `UndefinedColumn` at load
# time (measured: the first run of that failed the items task on `column
# "delivery_date" does not exist`), which is why tests/
# test_incremental_watermarks.py 4f runs every expression against the live source
# instead of trusting it.
REACH_WINDOW_CLOCKS: dict[str, tuple[str, str]] = {
    "timeclock_events": ("event_dt", "event_dt"),
    "inv_stockout_events": ("event_dt", "event_dt"),
    "inv_sku_demand_daily": ("demand_date", "demand_date"),
}

_missing_window_clocks = sorted(t for t in INCREMENTAL_LOOKBACK_DAYS
                                if t not in REACH_WINDOW_CLOCKS)
if _missing_window_clocks:
    raise ValueError(
        "REACH_WINDOW_CLOCKS is missing the column each reach window is cut on "
        "for lookback-registered table(s): " + ", ".join(_missing_window_clocks)
        + " — without it the guard measures the wrong clock and reports 'ok' over "
          "the rows the reach cannot carry (t_bfe3692b)."
    )

_missing_clocks = sorted(t for t in INCREMENTAL_LOOKBACK_DAYS
                         if t not in BACKDATING_SOURCE_CLOCKS)
if _missing_clocks:
    raise ValueError(
        "BACKDATING_SOURCE_CLOCKS is missing the source insert clock for "
        "lookback-registered table(s): " + ", ".join(_missing_clocks)
    )

# ---------------------------------------------------------------------------
# Single-writer lock — one loader per raw table, enforced in the database
# ---------------------------------------------------------------------------
# Every raw table is TRUNCATEd (or dropped) before it is refilled, so two loaders
# on one table destroy each other: the second empties what the first is filling,
# neither finishes, and anything sampling in between (a verify, an e2e gate) gets
# a verdict about a moving platform. That is what happened on 2026-09-21: a
# manual pipeline run and a second loader's rebuild worked raw_pos.transactions
# in the same minutes, and a gate run read the empty window as "raw empty-ish
# (0)" (t_657cebc3).
#
# `max_active_runs=1` on this DAG only keeps two DagRuns of *this DAG on this
# scheduler* apart. It cannot see a hand-run loader, a second Airflow aimed at
# the same EDW, an `airflow tasks test` run, or the documented raw-layer
# recovery (`drop schema raw_* cascade`). So the invariant lives where every
# writer has to pass: PostgreSQL.
#
# Each ingest task takes a session-level advisory lock on its own table and holds
# it for the whole task (acquire → ensure table → truncate → page-load → release
# when the connection closes). Same table: the second loader waits, then fails
# loudly with the holder named. Different tables: no interaction at all, so pool
# concurrency still buys throughput.
INGEST_LOCK_NAMESPACE = 0x646C6974  # 'dlit' — advisory-lock class for this loader
INGEST_LOCK_WAIT_S = 900  # seconds a task waits for a competing loader before failing
INGEST_LOCK_POLL_S = 5  # seconds between pg_try_advisory_lock attempts

# ---------------------------------------------------------------------------
# Table registry
# Each entry: (task_id, api_path, raw_schema, raw_table, pk_col,
#              strategy, watermark_col, api_start_param, api_end_param)
#
# strategy "full"        — TRUNCATE + reload all rows (no time filter)
# strategy "incremental" — fetch rows since MAX(watermark_col) in raw table
#
# `pk_col` is a column name, or a TUPLE of column names for the one table whose
# source key is composite (`inv_sku_demand_daily`). It names the key the raw
# table is created with and the `ON CONFLICT` target the upsert uses, so it must
# be the source's real key — see `_pk_cols` for why a single-column stand-in on
# a composite key is silent corruption rather than a loud failure.
# ---------------------------------------------------------------------------

TABLE_CONFIGS = [
    # ── HR ──────────────────────────────────────────────────────────────────
    ("hr_locations",    "/grocery/hr/locations",
     "raw_hr",  "locations",  "location_id",
     "full", None, None, None),

    ("hr_employees",    "/grocery/hr/employees",
     "raw_hr",  "employees",  "employee_id",
     "full", None, None, None),

    ("hr_schedules",    "/grocery/hr/schedules",
     "raw_hr",  "schedules",  "schedule_id",
     "full", None, None, None),

    # ── POS ─────────────────────────────────────────────────────────────────
    ("pos_departments", "/grocery/pos/departments",
     "raw_pos", "departments", "department_id",
     "full", None, None, None),

    ("pos_products",    "/grocery/pos/products",
     "raw_pos", "products",   "product_id",
     "full", None, None, None),

    # Incremental on changed_at since t_34d4d575. price_history is an append-only
    # price-change log — models/pos.py INSERTs a row on every price change with
    # changed_at defaulting to NOW(), and nothing updates or deletes it — so the
    # watermark is monotone in insert order and immutable afterwards, which is
    # what an incremental load needs. Measured on dev 2026-09-21: 7455 rows /
    # 8 page requests / 1.2 s in the 06:28 run became 65 rows in 1 request /
    # 0.2 s in the 06:44 run (7 requests counting the probes).
    # It also removes a gap a truncate-and-reload leaves behind: this table grows
    # continuously (~50 rows in the 16 minutes between the 06:28 and 06:44 runs),
    # and the 06:28 full reload had already lost the ones generated while it ran —
    # raw held 7455 of the source's 7500, and re-reading the next run's snapshot
    # cannot recover them either. The `>=` window does: after the 06:44 run the
    # raw table held every key the source had at the watermark, 0 missing, 0 stale.
    # Trade-off (see the online_order_items entry): a missed delta is not healed
    # by the next run. Force the history back in with the DAG params — the
    # recipe is in airflow/README.md ("Forcing a full reload").
    ("pos_price_history", "/grocery/pos/price-history",
     "raw_pos", "price_history", "price_history_id",
     "incremental", "changed_at", "start_dt", "end_dt"),

    # `active_only=false` — mirror the WHOLE relation, retired coupons included
    # (t_8f7268ae). The route defaults to `active_only=true`, and that default
    # made the EDW unable to resolve its own foreign key for the same reason it
    # did for deals: `seed_coupons` flips `is_active = FALSE` once `valid_until`
    # passes and never deletes the row, precisely because its redemptions stay
    # on disk. A coupon that redeemed legitimately and then retired on schedule
    # would vanish from this response while the transaction_items referencing it
    # stayed — and unlike the deals case it would vanish *silently in the
    # snapshot too*: `snap_pos_coupons` records changes the EDW observes, so a
    # coupon that drops out of the load produces neither a new version nor an
    # invalidation. `hard_deletes='invalidate'` cannot help, because the row was
    # never there to invalidate.
    #
    # Measured on the dev slot, 2026-10-04, rather than carried across from the
    # deals (the ingest comment used to defer this for exactly that reason):
    #   /grocery/pos/coupons                  8 rows
    #   ?active_only=false                     8 rows (whole relation)
    #   transaction_items with a coupon_id     308,543 over 8 distinct coupons
    #   unresolvable                            0
    # So there is no existing attribution defect to repair, and the source has an
    # enforced FK (`transaction_items_coupon_id_fkey`) with 0 orphans — every
    # reference is servable, which is what makes the subset ours rather than the
    # source's. It is forward-looking only because every coupon window currently
    # runs to 2027-09-21, so nothing has retired yet.
    #
    # It was never a source gap, so the subset had to stop being deliberate: this
    # route leaves SOURCE_PARTIAL, and the `coupon_id` relationships test in
    # staging.yml returns to `severity: error`.
    #
    # The retired rows are only distinguishable because the route projects
    # `is_active` — it has done since the initial release (verisim 4d606ff), so
    # unlike the deals case there is no load-order dependency on a newer image:
    # `raw_pos.coupons.is_active` is written by every load that has ever run
    # against this route, and `stg_pos_coupons` already carries the column.
    #
    # COUNTED AND PAGEABLE since verisim 2f38b64 (t_e3008391, t_0f5225d0). This
    # was the LAST route in the API whose `limit` could silently truncate a read:
    # `limit` le=1000, no `offset`, a bare list with no `total`. It now answers
    # `{data, total, limit, offset}`, honours `offset` and orders on the primary
    # key, so this load is reconciled by count like any other. The relation is
    # still far below one page (8 named coupons, and `seed_coupons` retires the
    # expired ones rather than accumulating them) — but "it fits today" was never
    # the proof, and a shortfall against `pos.coupons` is now a real failure
    # instead of a subset this set excuses (SOURCE_PARTIAL, below).
    ("pos_coupons", "/grocery/pos/coupons?active_only=false",
     "raw_pos", "coupons",    "coupon_id",
     "full", None, None, None),

    # `active_only=false` — mirror the WHOLE relation, retired deals included
    # (t_27c2dcf7). The route defaults to `active_only=true`, and that default
    # made the EDW unable to resolve its own foreign key: `seed_combo_deals`
    # flips `is_active = FALSE` once `valid_until` passes and never deletes the
    # row, precisely because its redemptions stay on disk, so a deal used
    # legitimately on 2026-08-22 and retired on 2026-08-29 vanished from this
    # response while the ~56k transaction_items referencing it stayed. Measured on
    # the test slot: 4 rows served by default, 8 with `active_only=false`, and
    # 56,036 of 68,194 deal references unresolvable against the default —
    # `dbt test --select stg_pos_transaction_items` reported
    # `WARN 56036 relationships_..._deal_id_...fkey`.
    #
    # It was never a source gap. `transaction_items.deal_id` has an enforced FK
    # (`transaction_items_deal_id_fkey`) and orphans inside the source are 0;
    # every reference is servable. So the subset had to stop being deliberate:
    # this route is no longer in SOURCE_PARTIAL, and the `deal_id` relationships
    # test in staging.yml is back to `severity: error`.
    #
    # The retired rows are only distinguishable because the route projects
    # `is_active` (verisim 68fdea4, which mirrors what the coupons route always
    # projected). `_upsert_rows` inserts the intersection of the raw table's
    # columns and the API's keys, so without `raw_pos.combo_deals.is_active` the
    # field is dropped and 8 rows would read as 8 live deals — every
    # "active promotions" count silently doubling. That is the load-order
    # dependency: the column has to exist in raw before this parameter is
    # flipped, which is why `stg_pos_combo_deals` carries it and both slots need
    # the verisim image first.
    ("pos_combo_deals", "/grocery/pos/combo-deals?active_only=false",
     "raw_pos", "combo_deals", "deal_id",
     "full", None, None, None),

    # The customer / household master dimension (verisim t_2ffb43a0). One row per
    # HOUSEHOLD, linked from pos.loyalty_members.customer_id — three hops from a
    # transaction, and deliberately no transactions.customer_id (verisim
    # cross_schema_relationship_map.md §3a).
    #
    # `full`, like every other state/master route here: household attributes are
    # STATE, not events. A household_size renegotiated or a segment re-drawn would
    # never be re-read by an incremental load, and a stale segment silently
    # mis-buckets every household under it. The route caps at limit=5000, so a
    # full load pages.
    #
    # READ ORDER MATTERS and is declared in REFERENCING_ROUTES. `child >> parent`
    # in the DAG body means the CHILD reads first, so the declared edge
    # `("pos_loyalty_members", "pos_customers")` reads as: the loyalty-cards
    # route reads BEFORE this one. That is the correct orientation and it is
    # backwards from the intuitive one — pos.customers is the root the cards
    # reference, so it reads AFTER them, and the parent's window (a full load, so
    # the whole table) then necessarily contains every customer_id its children
    # could have picked up. Read the other way round and the cards land
    # customer_ids against a dimension that has not been read yet, which trips
    # every household assertion in staging on data that is merely late.
    #
    # THE ABSENCE IS NOT A 404, and that is what makes this entry different from
    # the six vendor routes of t_57b1a1ab. Those are unregistered and answer 404,
    # so the readiness sensor blocks the whole ingest and the failure is loud.
    # This route IS registered and answers HTTP 200 with
    #   {"data": [], "total": 0, "customers_dimension_present": false}
    # — verisim `_has_customers_table` probes the catalog so a rolling deploy
    # keeps serving the other tables. So an empty body here is a VALID PAYLOAD and
    # must never be loaded as "zero customers": `_assert_payload_present` reads
    # the flag BEFORE this load truncates, because accepting it would wipe a good
    # dimension and leave the warehouse holding an empty relation named like a
    # populated one.
    ("pos_customers", "/grocery/pos/customers",
     "raw_pos", "customers", "customer_id",
     "full", None, None, None),

    ("pos_loyalty_members", "/grocery/pos/loyalty-members",
     "raw_pos", "loyalty_members", "member_id",
     "full", None, None, None),

    ("pos_loyalty_point_transactions", "/grocery/pos/loyalty-point-transactions",
     "raw_pos", "loyalty_point_transactions", "pt_id",
     "incremental", "created_at", "start_dt", "end_dt"),

    # Incremental on the INSERT clock since t_886f7d67 (source side: verisim
    # `4ec85ec`, card t_6d2ebc52) — the same switch as the return tables above,
    # for the same reason, on the table that motivated the whole mechanism.
    # `transaction_dt` is BACKDATED by the source's backfill path: `main.py`
    # replays a day hour by hour and calls `pos.generate_pos_transactions(...,
    # sim_dt=hour boundary)`, so a whole hour's batch is INSERTed at tick time
    # carrying the hour it belongs to. Measured on the dev slot before this
    # change: source 95031 transactions against raw 95009, of which 10 sat
    # at-or-below raw's own MAX(transaction_dt)
    # (2026-09-21T03:24:18.390145-04) and no `[watermark, now]` window could
    # ever reach them — the gap-fill batches inserted at 03:19:17 and 03:50:34,
    # each carrying `transaction_dt` 00:00/01:00/02:00 — plus 129 of that
    # table's 550069 lines. One of the 10
    # (`837b2ab3-8ccd-4ebc-88ad-cf93dfed8ce2`) is the live dbt WARN
    # `relationships_stg_pos_loyalty_point_transactions...`: the loyalty-point
    # row is on the insert clock and loaded fine, the transaction it references
    # was not (t_b474c79e filed this, rather than fixing it there).
    #
    # Healed *before* the switch, by a one-off `full` run on this entry
    # (truncate + re-read the whole relation: an exact mirror, per entry)
    # rather than by the param-driven recipe, which applies its 100-year window
    # to every incremental table in the run. After the heal: 95031 of 95031
    # rows key-for-key against the source, 0 missing / 0 stale, and `created_at`
    # present for every row (the payload auto-ALTER in `_detect_schema_drift`
    # adds it as TEXT) — which is why the switch's own transition branch did not
    # fire for this pair.
    #
    # Caveat, unchanged in shape: a params-driven run reads the hardcoded
    # `params_conf["start_dt"]/["end_dt"]` keys and now applies them to
    # `created_after`/`created_before` (harmless for the documented
    # `2000-01-01 → 2100-01-01` full reload). `/grocery/pos/transactions` used to
    # *require* `start_dt`/`end_dt`; verisim `4ec85ec` relaxed both to optional,
    # which is what made this swap a two-field change instead of a 422.
    ("pos_transactions", "/grocery/pos/transactions",
     "raw_pos", "transactions", "transaction_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Same switch, same window (t_886f7d67). The route returns the header's
    # `created_at` with every line: a transaction line has no timestamp of its
    # own, so the only clock it used to inherit was the backdated
    # `transaction_dt` — and the 129 lines that were missing from raw belonged
    # to the 10 unreachable transactions above. The column reaches the raw table
    # with the first load of this route (`_detect_schema_drift` ALTERs it in as
    # TEXT); here the heal delivered it, so this entry watermarks on it from its
    # first post-switch run.
    ("pos_transaction_items", "/grocery/pos/transaction-items",
     "raw_pos", "transaction_items", "item_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Incremental on the INSERT clock since t_b474c79e (source side: verisim
    # `373cbe3`, card t_5d2e2ab0). `created_after`/`created_before` filter
    # `pos.returns.created_at` — `DEFAULT NOW()`, written by the same statement
    # as the row — so the watermark is monotone in insert order and immutable
    # afterwards, and the window's delta is the batch itself. That is the
    # property `return_dt` does not have: the route still offers it as
    # `start_dt`/`end_dt`, and it is still backdated by the generator
    # (`return_dt = txn_dt + randint(2, 21)`, clamped), which is why the
    # watermark moved off it — a `[MAX(return_dt), now]` window reached 53 of
    # the 80 returns in the source's 2026-09-21T07:08:27Z batch, and the 21-day
    # lookback t_4788529f put under it re-read ~16k rows a night to reach them.
    # Read INCREMENTAL_LOOKBACK_DAYS' comment before reaching for that shape
    # again: every entry left there is a route with no insert clock to move to,
    # and this is why.
    #
    # Known caveat, read off the code and pinned by the suite rather than
    # discovered in production: the DAG-param branch reads the hardcoded
    # `params_conf["start_dt"]/["end_dt"]` keys, so a *params-driven*
    # run of this table applies those two values to `created_after`/
    # `created_before` — i.e. it bounds the insert clock, not `return_dt`.
    # Harmless for the documented full reload (`2000-01-01 → 2100-01-01` covers
    # every row that exists, and `_fetch_all` bisects the window), but it is not
    # a caller-supplied created_at window and it no longer means what it meant
    # for the `return_dt` tables. A narrow historical `return_dt` window is a
    # `full`-strategy load, not a params run of this entry. Verisim offered a
    # params-style created_at window on request (t_5d2e2ab0); until then this is
    # the shape.
    ("pos_returns", "/grocery/pos/returns",
     "raw_pos", "returns", "return_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Same switch, same window (t_b474c79e). The route returns `r.created_at`
    # with every line — added in verisim `373cbe3` for exactly this reason: a
    # return line has no timestamp of its own, and the only time it used to
    # inherit was the header's backdated `return_dt`. The column reaches the raw
    # table with the first load of this route (the payload column auto-ALTER in
    # `_detect_schema_drift` adds it as TEXT), and `_get_watermark` can only read
    # it from the run *after* that one — see the missing-watermark branch in
    # `ingest_table`, which is the transition this entry took.
    ("pos_return_items", "/grocery/pos/return-items",
     "raw_pos", "return_items", "return_item_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Online (e-commerce orders, t_24fae529) ──────────────────────────────
    # History first, because it is what justifies each step, then the entry.
    # It was incremental on the INSERT clock from t_886f7d67 (source side:
    # verisim `4ec85ec`, card t_6d2ebc52) — the same switch as the POS pair
    # above, taken off `placed_dt`, the watermark from t_34d4d575. `placed_dt` is
    # the tick time in steady state, and that is exactly what made it look safe.
    # It is not: the source's
    # backfill path replays a day hour by hour (`main.py` →
    # `online.generate_online_orders(conn, cfg, sim_dt, ...)` with `sim_dt` at
    # the hour boundary, and the INSERT writes `placed_dt = sim_dt`), so a
    # gap-fill lands orders *below* MAX(placed_dt) and a `[watermark, now]`
    # window loses them permanently — the run reconciliation only knows the
    # requested window's advertised total, and `verify_raw_vs_source` fails on
    # excess only.
    # `created_at` is `DEFAULT NOW()`, written by the same statement as the row:
    # monotone in insert order and immutable, so the delta is the batch itself.
    # Measured before that switch on the dev slot: this table had NO such gap
    # (11080 orders / 210114 lines, key-for-key identical to the source), so
    # nothing was healed here and this is the pair that took the transition
    # branch (no `created_at` column in raw yet → bounded fallback + WARNING,
    # then watermark) rather than being healed first. The insert clock was the
    # right fix for the backdating defect; it is simply not the right clock for a
    # row whose STATE moves, which is the next switch.
    # Watermark moved from the insert clock to the STATE clock in t_5a16129f:
    # `updated_after`/`updated_before` on `updated_at`, which verisim `e9bd295`
    # (card t_51bbc12e) added to the payload and the window. Two defects, one
    # cause — the insert clock cannot express "as of":
    #
    #   * it cannot see a state change. `created_at` is fixed at insert, so once
    #     a newer order has moved the watermark past an older row, that row is
    #     never re-read: an order loaded as 'placed' keeps that status in raw
    #     forever. Nothing asserted on it (the reconcile test looks for completed
    #     orders, not stale ones), and the events route being a FULL reload hid
    #     it — the state was as fresh as the last full read of the pair.
    #   * it cannot be bounded safely. The completion residual (t_7e427ee6 →
    #     t_5a16129f) is an order that completes *while this route is being
    #     read*: it satisfies `created_before=<cut>` (it was created long before)
    #     and lands as 'completed' while its terminal event, inserted after the
    #     cut, is not read until the next run — 5 rows on the test slot's
    #     2026-09-21T21:22:29Z fresh seed, healed by the next events read, which
    #     is what made it look like a flake. Excluding it needs the cut on the
    #     end bound; doing that on the insert clock loses the row instead of
    #     delaying it (its `created_at` is below the next watermark).
    #
    # `updated_at` is what a watermark needs: `DEFAULT NOW()`, written by the
    # same statement that writes the row, and bumped by every lifecycle step —
    # so it is monotone in state-change order and immutable between changes.
    # That it moves with the STATE and not only with inserts is what makes the
    # delta complete: an old row whose status just changed is picked up, which
    # is the answer to the first bullet above.
    #
    # And it is the child's clock for the same row: the generator stamps a status
    # change and the event that explains it in ONE transaction, so
    # `updated_at == MAX(online.order_events.created_at)` for every order —
    # measured on the dev slot 2026-09-21: 39243 of 39243 orders, 0 differing.
    # verisim `80b3e0f` pins that source-side; without it this switch would be
    # unsound, because a transition that did not bump `updated_at` would be
    # invisible to every subsequent run. That equality is what makes the window
    # `[MAX(updated_at) in raw, the events route's read cut]` (AS_OF_ROUTES)
    # safe: no order is loaded ahead of the event that explains it, and none is
    # left behind.
    #
    # The route still accepts `created_after`/`created_before` (`created_at`);
    # this config deliberately does not use them. `updated_*` is the load's
    # window, and a DAG-param run applies `start_dt` to `updated_after` and the
    # child's cut to `updated_before` (see the as-of branch in `ingest_table`).
    ("online_orders", "/grocery/online/orders",
     "raw_online", "orders", "order_id",
     "incremental", "updated_at", "updated_after", "updated_before"),

    # Incremental since t_34d4d575, on the insert clock since t_886f7d67 (the
    # same switch as its header — the line has no timestamp of its own, so the
    # route joins `o.created_at` from `online.orders` and returns it per row).
    #
    # Why the table went incremental at all (t_34d4d575, still true): before
    # verisim ee9c73a (t_d7892e10) the route offered no window at all, so a
    # whole-table reload was the only load available (t_7c88f2f9) — 210114 rows,
    # the largest raw table in the EDW. The header+line pair is INSERTed in one
    # transaction; the lifecycle only moves the *header*'s status and never
    # touches `placed_dt`/`created_at`.
    #
    # Trade-off, stated because it is not free: each full reload healed any past
    # gap on every run; this load does not, and a missed delta stays missed.
    # Two things keep that honest — the run reconciliation still fails the task
    # when the requested window advertises more rows than landed, and
    # verify_raw_vs_source still fails when the raw table holds rows the source
    # does not (a reseeded source under a populated raw table is the case a
    # watermark load cannot see). To put the whole history back in, pass the DAG
    # params; the recipe and its measured cost are in airflow/README.md →
    # "Forcing a full reload" (measured 2026-09-21: 265 requests / 36.9 s for this
    # table, and the whole ingest 1691 requests / 117.7 s).
    #
    # Its window END is not its own task start since t_5a16129f: it is
    # `online_order_events`'s read instant (SNAPSHOT_BOUND_ROUTES), so the whole
    # online cluster — the events, these lines, and the order they belong to — is
    # judged at one instant. The clock and the watermark are unchanged: `created_at`
    # is still what this route loads and watermarks on, and a line inserted after
    # the instant is read by the next run.
    ("online_order_items", "/grocery/online/order-items",
     "raw_online", "order_items", "item_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Incremental on the INSERT clock since t_5a16129f (source side: verisim
    # `e9bd295`, card t_51bbc12e), where it used to be a FULL reload.
    #
    # There was no clock to watermark on before that, and the reason is worth
    # keeping: `online.order_events.created_at` has existed since the online
    # channel landed (`0cfd0ed`) and the generator writes it (`DEFAULT NOW()`,
    # same statement as the row) — what was missing was the ROUTE: `/grocery/
    # online/order-events` declared no window on it and returned no such column,
    # so a configured window was silently ignored and a full reload was the only
    # load the source offered (measured 2026-09-21: 184165 rows on the dev slot,
    # 60797 on the test slot's fresh seed).
    #
    # That cost more than bytes. A `full` route ignores the read cut (it reads
    # the whole table, so its cut is its last read rather than an instant both
    # windows can end at), so the read order t_7e427ee6 put in place was only
    # half wired for this pair: the events route read past the instant the orders
    # window closed at, and an order completing inside that gap landed as
    # 'completed' with its event still unread. Windowed, this route's cut IS the
    # instant the orders route is bounded by (AS_OF_ROUTES), so the two routes
    # are judged at one point in time instead of at two.
    #
    # `created_at` is `DEFAULT NOW()`, written by the same statement as the row:
    # monotone in insert order and immutable, the property a watermark needs.
    # No `created_at` column is in the raw table yet (this route has never
    # returned one), so the FIRST run with this config takes the
    # missing-watermark transition branch in `ingest_table` — a bounded fallback
    # window with a WARNING naming the column, which is also the load that
    # delivers the column via the payload ALTER in `_detect_schema_drift`. The
    # watermark is used from the run after that one. On a fresh seed the table is
    # empty, so the other fallback branch fires instead and the column arrives
    # with the first payload; either way the history is inside the 365-day
    # horizon (the source seeds ~30 days).
    ("online_order_events", "/grocery/online/order-events",
     "raw_online", "order_events", "event_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Timeclock ────────────────────────────────────────────────────────────
    # Incremental on `event_dt` — the BUSINESS clock (the simulated instant a
    # punch belongs to), the one watermark left on a route with no insert clock.
    # The source writes below it two ways (per-tick minute randomisation in
    # `generate_events`, and every late/backfilled write stamped with its own
    # past day), so this entry carries the only INCREMENTAL_LOOKBACK_DAYS
    # registration — read the constant for the mechanism, the live measurement
    # (dev 106, 2026-09-30: source 11008 / raw 11006, a matched pair nobody's
    # invariant could see) and the reach — and `_assert_no_stranded_rows` guards
    # the residue after every load.
    #
    # The durable fix is the same switch the other five tables took (t_886f7d67,
    # t_b474c79e): `timeclock.events.created_at` is `DEFAULT NOW()` in the source
    # table, but the route neither filters on nor returns it — that is verisim's
    # half (carded from t_a965bdb0's offer), and it would let this entry drop the
    # reach again. Until then the reach is what makes a late write land at all.
    ("timeclock_events", "/grocery/timeclock/events",
     "raw_timeclock", "events", "event_id",
     "incremental", "event_dt", "start_dt", "end_dt"),

    # ── Ordering ─────────────────────────────────────────────────────────────
    ("ordering_store_orders", "/grocery/ordering/orders",
     "raw_ordering", "store_orders", "order_id",
     "full", None, None, None),

    ("ordering_store_order_items", "/grocery/ordering/order-items",
     "raw_ordering", "store_order_items", "item_id",
     "full", None, None, None),

    # ── Fulfillment ──────────────────────────────────────────────────────────
    ("fulfillment_orders", "/grocery/fulfillment/orders",
     "raw_fulfillment", "orders", "fulfillment_id",
     "full", None, None, None),

    ("fulfillment_items", "/grocery/fulfillment/items",
     "raw_fulfillment", "items", "item_id",
     "full", None, None, None),

    # ── Transport ────────────────────────────────────────────────────────────
    ("transport_trucks", "/grocery/transport/trucks",
     "raw_transport", "trucks", "truck_id",
     "full", None, None, None),

    ("transport_loads", "/grocery/transport/loads",
     "raw_transport", "loads", "load_id",
     "full", None, None, None),

    ("transport_load_items", "/grocery/transport/load-items",
     "raw_transport", "load_items", "item_id",
     "full", None, None, None),

    # ── Inventory ────────────────────────────────────────────────────────────
    ("inv_products", "/grocery/inventory/products",
     "raw_inv", "products", "inv_product_id",
     "full", None, None, None),

    ("inv_stock_levels", "/grocery/inventory/stock-levels",
     "raw_inv", "stock_levels", "stock_id",
     "full", None, None, None),

    ("inv_receipts", "/grocery/inventory/receipts",
     "raw_inv", "receipts", "receipt_id",
     "incremental", "received_dt", "start_dt", "end_dt"),

    ("inv_receipt_items", "/grocery/inventory/receipt-items",
     "raw_inv", "receipt_items", "receipt_item_id",
     "incremental", "received_dt", "start_dt", "end_dt"),

    ("inv_shrinkage_events", "/grocery/inventory/shrinkage-events",
     "raw_inv", "shrinkage_events", "shrinkage_id",
     "incremental", "recorded_at", "start_dt", "end_dt"),

    # ── Lost sales / stockout ledger (t_959cd040) ────────────────────────────
    # The generator stopped booking revenue for items the shelf did not have
    # and writes what it could NOT sell here instead. One row per sale line the
    # shelf could not fully cover.
    #
    # `event_dt` is a BUSINESS clock and it BACKDATES: a realtime tick writes it
    # at the simulated instant, and a backfill hour writes it for the hour it is
    # generating, so the source holds rows below today's watermark that arrive
    # after the previous run read past them. That is precisely the shape
    # `timeclock_events` is registered for, so this entry carries the
    # INCREMENTAL_LOOKBACK_DAYS registration and `_assert_no_stranded_rows`
    # guards the residue. Watermarking on `created_at` (DEFAULT NOW(), the
    # insert clock) would be the durable fix — and it is NOT available here:
    # the route serves `stockout_id, channel, ..., event_dt, scenario_tag` and
    # no `created_at`, exactly the verisim-side gap that keeps timeclock on its
    # reach. See BACKDATING_SOURCE_CLOCKS.
    ("inv_stockout_events", "/grocery/inventory/stockout-events",
     "raw_inv", "stockout_events", "stockout_id",
     "incremental", "event_dt", "start_dt", "end_dt"),

    # The per store-SKU-day demand ledger: requested / fulfilled / lost units and
    # the lost value, one row per (location, product, day). This is what a
    # safety-stock or stock-cover model reads.
    #
    # COMPOSITE KEY. The source PK is `(location_id, product_id, demand_date)`
    # (generator schema.sql) and the route serves no surrogate to stand in for
    # it, so `pk_col` is the tuple and the loader keys the raw table on all
    # three. Naming one of them alone would be silent corruption, not a loud
    # failure: `ON CONFLICT (product_id)` would make every store-SKU-day UPDATE
    # the row that landed first for that product, keeping one row per product
    # and dropping the store and day dimensions with no error anywhere. See
    # `_pk_cols`.
    #
    # `demand_date` backdates for the same reason `event_dt` does — a backfill
    # hour writes the day it is generating — and the generator ACCUMULATES into
    # this row (`ON CONFLICT ... DO UPDATE SET requested_units = requested_units
    # + EXCLUDED.requested_units`). That accumulator is why the reach matters
    # here in a second way: a row whose same-day increment arrived after the
    # window closed is not merely late, it is a row whose totals are wrong by
    # exactly that increment, forever, because a later window re-reads it only
    # if the day is still inside the reach.
    ("inv_sku_demand_daily", "/grocery/inventory/sku-demand-daily",
     "raw_inv", "sku_demand_daily", ("location_id", "product_id", "demand_date"),
     "incremental", "demand_date", "start_date", "end_date"),

    # ── Vendor tables (verisim t_57b1a1ab) ───────────────────────────────────
    # Six new relations plus a supplier_id FK on inv.products. NOT on inv.receipts:
    # that column does not exist in the grocery schema and never will (verisim
    # t_7d966a37 — see stg_inv_receipts.sql and the NOT-declared note further down).
    # These are the first inv tables where the VENDOR is the subject: before this
    # card a short pick was silently dropped from every receipt
    # (`transport.receive_delivered_loads` selects `WHERE fi.pick_status =
    # 'picked'`), so a vendor who could not fill a line left no trace at all and
    # the vendor was a display string. These six routes are what make
    # mart_vendor_performance buildable.
    #
    # `inv.suppliers` is a whole-table route: vendor terms are state, not events.
    # A `full` load is also the only correct strategy here — an incremental load on
    # any clock would never re-read a vendor whose credit_window_days was
    # renegotiated, and a stale terms row silently under- or over-states every
    # claim deadline derived from it. The route caps at limit=2000, which is far
    # above any plausible vendor count, so a full load is one request.
    ("inv_suppliers", "/grocery/inventory/suppliers",
     "raw_inv", "suppliers", "supplier_id",
     "full", None, None, None),

    # vendor x store x weekday. Also state, not events: a schedule row exists
    # whether or not this week's delivery has happened yet, so `full` again —
    # watermarking it on a delivery clock would drop the schedule for a
    # vendor-store pair that has not been visited yet, and SEMA-26 (a delivery
    # lands on a weekday its schedule visits) would then have nothing to check
    # against. The route has NO date filter at all, only supplier_id/location_id.
    ("inv_supplier_delivery_schedules",
     "/grocery/inventory/supplier-delivery-schedules",
     "raw_inv", "supplier_delivery_schedules", "schedule_id",
     "full", None, None, None),

    # Inbound-shortage feed: one row per line a VENDOR could not fill. An EVENT
    # feed, so incremental — and watermarked on the INSERT clock (`created_at`),
    # not on `event_dt`, even though `event_dt` is the business clock and the route
    # filters on it.
    #
    # That is not a compromise, it is the correct choice, and the difference from
    # inv_stockout_events is worth stating because the two rows look identical from
    # outside. `event_dt` backdates: a realtime tick writes it at the simulated
    # instant and a backfill hour writes it for the hour being generated, so the
    # source holds rows below today's watermark that arrive after the previous run
    # read past them. The stockout route does NOT serve `created_at`, so that table
    # has to anchor on the business clock and buy a 365-day reach to cover the gap
    # (INCREMENTAL_LOOKBACK_DAYS).
    #
    # THIS route serves `created_at` AND filters on it since verisim `13cf437`
    # (t_70051ceb): `created_after`/`created_before` cut the window on
    # `se.created_at`, the row's own insert clock, which is also the watermark
    # column — so `[MAX(created_at), now]` is exact and there is no reach.
    #
    # Before that commit the window was `start_dt`/`end_dt`, and those filter
    # `se.event_dt` — a business clock, and one the generator backdates: a realtime
    # tick stamps the simulated minute and a backfill hour stamps the hour it is
    # generating. The watermark walked forward on the insert clock while the
    # window's start was compared against `event_dt`, so a short written late for
    # an earlier day fell below it for good — measured on CT107 2026-10-25 at
    # watermark 16:29:43Z: an event_dt-today window returned 88 of the 2022 rows, a
    # 365-day window returned all 2022. Serving a clock is not filtering on it, and
    # that is why the 365-day reach existed. Both went when the route could name
    # its own clock. `start_dt`/`end_dt` remain on the route (a business-date
    # window a caller may still ask for); the DAG does not send them, because a
    # window on a clock the watermark does not move on is exactly the mismatch this
    # entry used to compensate for.
    ("inv_short_ship_events", "/grocery/inventory/short-ship-events",
     "raw_inv", "short_ship_events", "short_ship_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Credit claims. Events, incremental on the INSERT clock.
    #
    # ON THE CLOCK, which is the one real decision in this entry. The route's own
    # `start_date` / `end_date` filters read `m.created_at::date` — there is no
    # business timestamp on a memo other than claim_deadline, which is a DEADLINE
    # and not the day the claim arose. So created_at is both what the route accepts
    # and the right anchor, and the two agree.
    #
    # NO REACH, and it is the one vendor feed of the four that needs none
    # (t_bfe3692b): the route filters `m.created_at::date`, the clock the table
    # watermarks on, so the window start is the watermark's own date and that whole
    # day is re-read. Measured on CT107 2026-10-25 — the today-only window returns
    # all 746 rows, the same count as a 365-day window.
    #
    # THE RESIDUAL, stated rather than papered over. A memo's STATUS MUTATES long
    # after insert: open -> submitted -> paid / rejected, and the generator re-writes
    # a memo as it ages towards expiry. An insert-clock watermark therefore fetches
    # each memo ONCE, on the run that saw it born, and never learns that the vendor
    # paid it — so `memo_status` in raw can lag the source and every claims-aging
    # figure in mart_vendor_performance is then a report on claims AS FILED rather
    # than as they stand. The durable fix is watermarking on the served
    # `updated_at` (the column exists at the source and the route serves it), which
    # is exactly the AS_OF_ROUTES shape `online_orders` already declares for its
    # status clock. That is a follow-up, deliberately not taken here: adding this
    # route to AS_OF_ROUTES needs the `updated_after`/`updated_before` bound params,
    # which the route does not accept today.
    ("inv_supplier_credit_memos", "/grocery/inventory/supplier-credit-memos",
     "raw_inv", "supplier_credit_memos", "credit_memo_id",
     "incremental", "created_at", "start_date", "end_date"),

    # DSD drops and their lines. Events, incremental on the INSERT clock —
    # `created_after`/`created_before` filter `d.created_at` since verisim
    # `13cf437` (t_70051ceb), the same clock the watermark moves on, so the delta
    # is exact with no reach. Before that commit the bound params were
    # `start_date`/`end_date` (the business `delivery_date`), and the 365-day
    # reach existed because those two clocks differ: a drop the source inserts
    # late for an earlier delivery day sat below a start bound read as a delivery
    # date, and the insert-clock watermark never looked back at it (t_bfe3692b).
    # The route still offers `start_date`/`end_date`; the DAG no longer sends
    # them, and does not need to.
    ("inv_dsd_deliveries", "/grocery/inventory/dsd-deliveries",
     "raw_inv", "dsd_deliveries", "dsd_delivery_id",
     "incremental", "created_at", "created_after", "created_before"),

    # DSD LINES. Composite key at the SOURCE? No — dsd_item_id is the primary key
    # and UNIQUE (dsd_delivery_id, product_id) is a separate constraint. So a
    # single-column `dsd_item_id` is correct here and is NOT the silent-corruption
    # case that inv_sku_demand_daily is. Narrowing it to the pair would be wrong in
    # the other direction: two rows sharing a (delivery, product) cannot exist.
    #
    # The window is cut on the LINE's own insert clock — `i.created_at`, not the
    # parent's — which is what verisim `13cf437` (t_70051ceb) added to this route;
    # it is also the parameterised fixture the parent card measured against. The
    # business filter on this route is the PARENT's `d.delivery_date`, joined in,
    # which is why the two clocks differed at all: a line inserted late for an
    # older drop used to be unreachable (t_bfe3692b registered a 365-day reach for
    # it). Now the watermark and the window name the same clock and that reach is
    # gone. The declared read order (items after deliveries) still keeps a line
    # from arriving without the delivery it belongs to.
    ("inv_dsd_delivery_items", "/grocery/inventory/dsd-delivery-items",
     "raw_inv", "dsd_delivery_items", "dsd_item_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Pricing ──────────────────────────────────────────────────────────────
    ("pricing_weekly_ads", "/grocery/pricing/weekly-ads",
     "raw_pricing", "weekly_ads", "ad_id",
     "full", None, None, None),

    ("pricing_ad_items", "/grocery/pricing/ad-items",
     "raw_pricing", "ad_items", "ad_item_id",
     "full", None, None, None),
]

# ---------------------------------------------------------------------------
# Reconciliation contract: raw table → source relation
# ---------------------------------------------------------------------------
# The raw table each task fills and the Verisim relation that task is supposed
# to be a copy of. This is what makes the post-ingest invariant
# (verify_raw_vs_source) possible: without an explicit mapping there is no way
# to tell "loaded fewer rows because the endpoint filters" from "loaded a
# different instance's data".
#
# When adding a table to TABLE_CONFIGS, add it here too — the module asserts
# the two stay in sync, so a miss fails at DAG parse time rather than silently
# leaving a table unreconciled.
#
# The API path is NOT a reliable derivation of this: the endpoints spell tables
# with hyphens and the mapping is not 1:1 by name
# (ordering/order-items → ordering.store_order_items).
SOURCE_RELATIONS = {
    # task_id                         source relation
    "hr_locations":                   "hr.locations",
    "hr_employees":                   "hr.employees",
    "hr_schedules":                   "hr.schedules",
    "pos_departments":                "pos.departments",
    "pos_products":                   "pos.products",
    "pos_price_history":              "pos.price_history",
    "pos_coupons":                    "pos.coupons",
    "pos_combo_deals":                "pos.combo_deals",
    "pos_customers":                  "pos.customers",
    "pos_loyalty_members":            "pos.loyalty_members",
    "pos_loyalty_point_transactions": "pos.loyalty_point_transactions",
    "pos_transactions":               "pos.transactions",
    "pos_transaction_items":          "pos.transaction_items",
    "pos_returns":                    "pos.returns",
    "pos_return_items":               "pos.return_items",
    "online_orders":                  "online.orders",
    "online_order_items":             "online.order_items",
    "online_order_events":            "online.order_events",
    "timeclock_events":               "timeclock.events",
    "ordering_store_orders":          "ordering.store_orders",
    "ordering_store_order_items":     "ordering.store_order_items",
    "fulfillment_orders":             "fulfillment.orders",
    "fulfillment_items":              "fulfillment.items",
    "transport_trucks":               "transport.trucks",
    "transport_loads":                "transport.loads",
    "transport_load_items":           "transport.load_items",
    "inv_products":                   "inv.products",
    "inv_stock_levels":               "inv.stock_levels",
    "inv_receipts":                   "inv.receipts",
    "inv_receipt_items":              "inv.receipt_items",
    "inv_shrinkage_events":           "inv.shrinkage_events",
    "inv_stockout_events":            "inv.stockout_events",
    "inv_sku_demand_daily":           "inv.sku_demand_daily",
    "inv_suppliers":                  "inv.suppliers",
    "inv_supplier_delivery_schedules": "inv.supplier_delivery_schedules",
    "inv_short_ship_events":          "inv.short_ship_events",
    "inv_supplier_credit_memos":      "inv.supplier_credit_memos",
    "inv_dsd_deliveries":             "inv.dsd_deliveries",
    "inv_dsd_delivery_items":         "inv.dsd_delivery_items",
    "pricing_weekly_ads":             "pricing.weekly_ads",
    "pricing_ad_items":               "pricing.ad_items",
}

# Endpoints that intentionally serve a SUBSET of their source relation
# (`active_only=True` by default in the Verisim API). For these a shortfall is
# expected and is only reported; an *excess* is always a failure.
#
# EMPTY, and deliberately so. Both members left, each for the same measured
# reason: their route defaults to `active_only=true`, so a promotion retired
# after it was used dropped out of the response while the transaction_items
# referencing it stayed. That is a gap in OUR mirror, not in the source — the
# source enforces the FK and has 0 orphans, so every reference is servable.
#
#   pos_combo_deals  t_27c2dcf7 — 56,036 unresolvable deal_ids of 68,194.
#   pos_coupons      t_8f7268ae — measured before changing anything rather than
#                     assumed from the deals: 8 coupons served either way today,
#                     308,543 coupon-tagged items, 0 unresolvable. No existing
#                     defect to repair; the case was forward-looking, because
#                     every coupon window runs to 2027-09-21 so nothing has
#                     retired yet. What retired IS real is the consequence:
#                     `snap_pos_coupons` is blind to a retirement it never
#                     loads, so a coupon would have left the SCD2 history as a
#                     MISSING KEY rather than as a version with
#                     `is_active = false`.
#
# Both routes are now called with `active_only=false`, so the EDW mirrors the
# whole relation and these tables reconcile like any other.
#
# WHAT MEMBERSHIP HAS AND HAS NOT EVER DONE, because it is easy to over-read this
# set in both directions. It is empty, so there is nothing to say about the
# present — but removing a name is not what makes a shortfall loud for a route
# whose payload is a bare list. Until verisim 2f38b64 `pos_coupons` returned a
# BARE LIST, not a `{data, total}` envelope, so `_probe_window` returned None for
# it, leaving `expected` None and skipping the landed-vs-advertised reconciliation
# in `ingest_table` entirely; and with no `total` in the response,
# `_assert_complete`'s advertised-row check was inert for it too. That route is
# counted now (below), so no configured route carries that gap.
#
# THAT GAP IS CLOSED IN THE READ, not by a count (t_6b215e70). Four configured
# routes report no `total` — `hr_locations`, `pos_departments`, `pos_combo_deals`,
# `transport_trucks` — and every one of them returns the whole relation with no
# `limit` at all, so there is nothing a cap could truncate.
# `inv_receipts` used to be the member that mattered — its route capped at
# `limit<=1000`, declared no `offset` and reported no `total`, so a 32-day window
# holding 6804 receipts landed as ONE full page of 1000 and the task went green
# (297k orphaned receipt_items overnight). The source fixed that route (verisim
# acd6784): it now declares `offset` and advertises `total`, so its loads are
# reconciled by count at every leaf and it is no longer in this set (measured
# 6807/6807 on test/107, t_f8ff244a). `pos_coupons` was the last capping route and
# got the same fix (verisim 2f38b64, t_0f5225d0): `{data, total=8, limit, offset}`,
# disjoint pages, `limit=1001` -> 422. No route in the API now caps a read without
# also advertising `total` and accepting `offset`.
# `_fetch_all` still treats a full page from a count-less route as UNPROVEN and
# splits the window until every leaf comes back short (or refuses, if the window
# cannot shrink) — completeness is a property of the read, so no post-hoc count is
# needed, and the rule stays as the guard for the next route to grow a cap without
# a count. A shortfall on these tables is therefore still not what
# `verify_raw_vs_source` asserts (it counts EXCESS over its own connection), but a
# truncated read can no longer reach it: the load fails first.
SOURCE_PARTIAL: set[str] = set()

_unmapped = sorted(c[0] for c in TABLE_CONFIGS if c[0] not in SOURCE_RELATIONS)
if _unmapped:
    raise ValueError(
        "SOURCE_RELATIONS is missing entries for configured table(s): "
        + ", ".join(_unmapped)
    )


# ---------------------------------------------------------------------------
# Read order — a route that references another relation is read BEFORE it
# ---------------------------------------------------------------------------
# Every route is read independently and each read is a point-in-time snapshot of
# a live source, so a row can only carry a foreign key whose parent was already
# committed when that route was read. Read the child AFTER the parent and it can
# pick up a generator tick the parent's window had already closed over: the
# events land, their orders never do, and dbt's `relationships` test fails the
# pipeline on a perfectly healthy ingest.
#
# Measured on the dev slot, 2026-09-21 (the dev instance ticks every 30 s):
#   online_orders        14:00:05.98 → 14:00:10.27   incremental, window ends at
#                                                    its own task start (now_iso)
#   online_order_events  14:00:09.72 → 14:00:28.90   FULL reload — no window, so
#                                                    it pages past its own start
# The events route began 3.7 s after the orders route and reloaded 145k rows for
# 19 s, so it read ticks at 14:00:13 and 14:00:27 that the orders window (closed
# at 14:00:05.98) could not see. Result: 8 staged events with no staged order and
# `relationships_stg_online_order_events_order_id__order_id__ref_stg_online_orders_`
# red on a fresh seed — nightly failure, and mild because marts still build
# (t_7e427ee6; on the test slot the same shape was 10 events at 20:04:13.717).
#
# Reading the child FIRST closes it: the parent's read then ends after everything
# the child could have seen, so every parent the child loaded is inside the
# parent's window — its upper bound is that later read, and its lower bound is
# either `MAX(watermark)` in raw (above which every unseen row necessarily sits:
# an unloaded parent's insert clock is newer than every loaded one, or the
# incremental invariant that made the watermark sound was already broken) or, for
# a `full` reload, a fresh mirror of the source. The reverse skew — a parent with
# no child yet — is the benign direction; the next run delivers the child.
#
# The upper bound is not the parent's own task start though: that is a scheduling
# gap *later* than the child's read, and it makes the foreign key hold by
# accident of scheduling rather than by construction. A parent's window ends
# where its children's reads ended (`cut_from` in `ingest_table`) — the latest of
# them, so it still reads past everything that references it.
#
# The list is exactly the cross-route FK edges the dbt staging suite asserts,
# master data included — the generator also hires employees, adds loyalty
# members and re-seeds coupons mid-run, so a master read early is stale in the
# same way. That suite is the cross-route `relationships` tests in
# airflow/dbt/grocery/models/staging/staging.yml, plus ONE edge asserted by a
# singular test instead (the customer dimension, below: a `relationships` test
# there is vacuous on a pre-card slot, so assert_customer_households_resolve
# carries it). `dags/tests/test_load_order.py` fails when this list drifts from
# that suite, which is deliberate: the FK test is only assertable because this
# read order makes it true. Add a dbt FK test, declare its read order here.
REFERENCING_ROUTES = [
    # child route (read first)          parent route (read after)
    # ── POS ─────────────────────────────────────────────────────────────────
    ("pos_transaction_items",           "pos_transactions"),
    ("pos_loyalty_point_transactions",  "pos_transactions"),
    ("pos_returns",                     "pos_transactions"),
    ("pos_return_items",                "pos_returns"),
    ("pos_return_items",                "pos_transaction_items"),
    # The promotions a line was discounted by (coupon_id / deal_id, surfaced on
    # stg_pos_transaction_items by t_f0bdffaf). Child first, as everywhere else:
    # the items route reads, then each promo route reloads its table, so every
    # coupon/deal those lines reference is in raw before the lines are staged.
    # The dbt side of the DEAL edge is `severity: error` (t_27c2dcf7): the route
    # is now called with `active_only=false`, so raw_pos.combo_deals holds every
    # deal the source still has, retired ones included, and the only thing this
    # edge can observe is a genuinely missing parent. It was `severity: warn`
    # while the route mirrored only the active slice, which is what let 56,036
    # unresolvable deal_ids sit in the EDW reading as "a real gap in the source"
    # — it was not: the source enforces the FK and has 0 orphans. The COUPON edge
    # returned to `error` in t_8f7268ae on the same reasoning, but measured on
    # coupons rather than assumed from the deals: 8 rows served either way, 0
    # unresolvable, so flipping the severity was not masking a live defect —
    # nothing had retired yet. It stays a real assertion now that the mirror is
    # complete, and it is the assertion that would have caught a retirement the
    # EDW failed to load.
    # Declaring both edges is what leaves each one measuring the source and
    # nothing else: undeclared, whether the parent is in raw at all is scheduling
    # luck (t_27132746, on the FK tests 1c9a833 added).
    ("pos_transaction_items",           "pos_coupons"),
    ("pos_transaction_items",           "pos_combo_deals"),
    ("pos_products",                    "pos_departments"),
    ("pos_loyalty_point_transactions",  "pos_loyalty_members"),
    # A recorded price change names the product it was a price FOR (t_3f078e61
    # added the `relationships` test on stg_pos_price_history.product_id the
    # same commit that dropped the name->id recovery join, so this FK is the
    # source's own rather than a staging artefact). Child first, like every other
    # edge into pos_products below: the price-history route reads, then products
    # re-mirrors, so every product_id a price change could have picked up is in
    # raw before the price history is staged.
    #
    # This edge is not cosmetic. `pos_products` is a `full` reload, so undeclared
    # the only thing making it true is which task the scheduler happened to start
    # first — and pos.price_history rows are written when a product's price MOVES,
    # so a change landing inside that scheduling gap is read against a products
    # table that has not been re-mirrored since before the product existed. The
    # generator writes the product before its price history, so the source never
    # orphans; only the EDW's read order can, which is the defect class t_7e427ee6
    # closed for the online pair. Declared here so the gap is closed by
    # construction rather than by luck (t_86f02ee8).
    ("pos_price_history",               "pos_products"),
    # The customer dimension (verisim t_2ffb43a0). pos.customers references
    # nothing, so it is a ROOT; the cards reference it, and `child >> parent` in
    # the DAG body means the child reads first — so the cards read BEFORE it.
    # This is the same orientation as the inv.suppliers vendor root below, and the
    # same reason it is load-bearing: read the other way round and
    # pos.loyalty_members lands customer_ids against a dimension that has not been
    # read yet, which trips every household assertion in staging on data that is
    # merely late.
    #
    # The dbt side of this edge is asserted by assert_customer_households_resolve
    # .sql (HARD-29 / SEMA-15) rather than by a `relationships` test, because a
    # relationships test here is vacuous and misleading on a pre-card slot: the
    # dimension is empty and every card's customer_id is a typed NULL from the
    # compile-time probe, so it would pass without checking anything. A singular
    # test is SQL, so its edge is not machine-readable the way a `relationships`
    # test's is — test_load_order.py cannot derive it from staging.yml, which is
    # what made 1c ("no edge the dbt suite does not assert") fail here for a
    # suite that DOES assert it (t_86f02ee8). The edge is therefore credited
    # through that suite's SINGULAR_TEST_EDGES, and its new check 1g holds the
    # credit to that file: the test has to exist and has to ref both routes.
    # Dropping this entry instead would also have broken
    # check_ingest_registry.py 8b, which pins this exact edge from both ends.
    ("pos_loyalty_members",             "pos_customers"),
    # ── Online ──────────────────────────────────────────────────────────────
    ("online_order_items",              "online_orders"),
    ("online_order_events",             "online_orders"),
    # ── Ordering → fulfillment → transport ──────────────────────────────────
    ("ordering_store_order_items",      "ordering_store_orders"),
    ("fulfillment_orders",              "ordering_store_orders"),
    ("fulfillment_items",               "fulfillment_orders"),
    ("transport_load_items",            "transport_loads"),
    ("transport_load_items",            "fulfillment_orders"),
    ("transport_load_items",            "ordering_store_orders"),
    ("transport_loads",                 "transport_trucks"),
    # ── Inventory / pricing ─────────────────────────────────────────────────
    ("inv_receipt_items",               "inv_receipts"),
    # inv.receipts.load_id → transport.loads (t_98eca7f2). The receipt's parent is
    # one of our own loads, and this pair is in the RETENTION registry
    # (`apply_retention.RAW_FK_EDGES`, one of its 23 edges) — so it is a prune edge
    # whether or not staging ever exposes the column: a receipt whose load_id names
    # a load raw does not hold yet is a SOURCE-VALID row the nightly prune would
    # delete ("a green run that leaves something the prune then removes",
    # t_6b215e70/§3b), and `--prune-orphans` would call it a load defect.
    #
    # Measured on test/107 (2026-11-16, task_instance history): 9 of 9 complete runs
    # had `transport_loads` FINISH before `inv_receipts` started — the wrong order,
    # decided by task-creation order because `transport_loads` is a `full` reload.
    # In the 02:50Z replay that gap produced 3 such orphans from a single generator
    # tick (received_dt 2026-11-15T21:36:21 ET), every load_id present in the
    # source, and the edge closed to 0 as soon as the loads re-mirror landed.
    # Declared, the receipts read is always followed in the SAME run by the loads
    # re-mirror, so every load a receipt could have picked up is in raw by
    # construction instead of by luck (same reasoning as pos_price_history above).
    #
    # THIS IS THE ONE EDGE THE DBT SUITE CANNOT ASSERT, and it is recorded there
    # rather than here: `stg_inv_receipts` drops `load_id` on purpose (the receipt's
    # vendor belongs to its LINES — see that model), and the FK is nullable and not
    # a source FK, so the registry already lists the pair in
    # `EDGES_WITHOUT_DBT_TEST`. `dags/tests/test_load_order.py` credits this
    # declaration from that entry (1h) instead of from staging.yml, and holds the
    # credit to a stated reason — not to an exemption anyone can add silently.
    ("inv_receipts",                    "transport_loads"),
    ("inv_products",                    "pos_products"),
    ("inv_stock_levels",                "pos_products"),
    ("inv_receipt_items",               "pos_products"),
    ("inv_shrinkage_events",            "pos_products"),
    ("pricing_ad_items",                "pricing_weekly_ads"),
    ("pricing_ad_items",                "pos_products"),
    # ── Product / item rows reference the products they were sold as ────────
    ("pos_transaction_items",           "pos_products"),
    ("online_order_items",              "pos_products"),
    ("ordering_store_order_items",      "pos_products"),
    ("fulfillment_items",               "pos_products"),
    # ── Master data those routes reference ──────────────────────────────────
    ("hr_employees",                    "hr_locations"),
    ("hr_schedules",                    "hr_employees"),
    ("hr_schedules",                    "hr_locations"),
    ("timeclock_events",                "hr_employees"),
    ("timeclock_events",                "hr_locations"),
    ("pos_transactions",                "hr_employees"),
    ("pos_transactions",                "hr_locations"),
    ("pos_returns",                     "hr_locations"),
    ("online_orders",                   "hr_locations"),
    ("ordering_store_orders",           "hr_locations"),
    ("fulfillment_orders",              "hr_locations"),
    ("transport_loads",                 "hr_employees"),
    ("transport_loads",                 "hr_locations"),
    ("inv_stock_levels",                "hr_locations"),
    ("inv_receipts",                    "hr_locations"),
    ("inv_shrinkage_events",            "hr_locations"),
    # Lost-sales ledger (t_959cd040). Read order mirrors the FK edges the dbt
    # suite asserts, and the parentage is asymmetric on purpose:
    #   * a stockout row's product_id / location_id are NOT NULL FKs to
    #     pos.products and hr.locations;
    #   * its pos_transaction_id / online_order_id are OPTIONAL — exactly one is
    #     set on a parented row and NEITHER is set on a walk-away (a basket the
    #     shelf could not cover at all is not written as a sale, because
    #     pos.transaction_items carries CHECK (quantity > 0)). The dbt suite
    #     therefore tests those two columns with `relationships` guarded to the
    #     rows where they are not null, and this ordering is what makes even that
    #     weaker assertion true: a parented stockout's sale is always already in
    #     raw when the stockout route reads.
    ("inv_stockout_events",             "pos_transactions"),
    ("inv_stockout_events",             "online_orders"),
    ("inv_stockout_events",             "pos_products"),
    ("inv_stockout_events",             "hr_locations"),
    ("inv_sku_demand_daily",            "pos_products"),
    ("inv_sku_demand_daily",            "hr_locations"),
    # Vendor tables (t_57b1a1ab). These edges are the ingest-side mirror of the
    # dbt `relationships` tests declared in staging.yml: a route that references
    # another route's table must read AFTER it, or the referenced row is not yet
    # in raw and the FK assertion fails on data that is simply late.
    #
    # The parentage mirrors the source's own FKs, and they are not symmetric:
    #   * inv.suppliers is a ROOT — it references nothing, so it reads first and
    #     everything else reads after it. This is the edge that matters most: all
    #     five other vendor tables carry a NOT NULL supplier_id, so if suppliers
    #     reads after them, five tasks land orphan rows in the same run.
    #   * short_ship_events / credit_memos / dsd_deliveries all carry NOT NULL
    #     product_id and location_id, like every other inv table above.
    #   * dsd_delivery_items carries a NOT NULL dsd_delivery_id pointing at a
    #     delivery, so it reads after inv_dsd_deliveries.
    #   * short_ship_events carries fulfillment_id / fulfillment_item_id, which are
    #     NULLABLE and tied to detected_source by the source's
    #     `short_ship_requires_its_parents` CHECK: a 'receiving' short (our dock)
    #     has BOTH, a 'dsd_delivery' short (the vendor's own truck at our shelf)
    #     has NEITHER (verisim t_d74d67a3). The two edges below are kept for the
    #     receiving half, and this is an ordering rule, NOT a nullability contract:
    #     the raw landzone is built from the API payload as all-TEXT with only the
    #     primary key NOT NULL, so a JSON null lands as NULL and must keep doing so
    #     (measured on test 107: 289 of 2,633 rows carry neither parent, by design).
    #   * dsd_deliveries carries a NOT NULL schedule_id, so it reads after
    #     inv_supplier_delivery_schedules.
    #   * credit_memos carries a NOT NULL short_ship_id, so it reads after
    #     inv_short_ship_events.
    #
    # NOT declared here: anything pointing at inv.suppliers FROM receipts. That
    # route has no header vendor and never will (verisim t_7d966a37: 0 of 78 rows
    # carry supplier_id or supplier_name, every receipt is one of our own loads, and
    # 75 of 78 span 2-5 product vendors), so there is nothing to order.
    #
    # inv.products IS declared (t_21e1d7c0). It was not, and that was a defect, not
    # a fact: since verisim t_ed802fa6 the products route serves `supplier_id`, so a
    # product can land in raw citing a vendor that the older of two reads did not
    # carry. Child first, like every other edge into inv_suppliers: the products
    # route reads, then suppliers re-mirrors, so every supplier_id a product could
    # have picked up is already in raw when the products are staged.
    #
    # Why it matters even though `suppliers` is a `full` load: undeclared, the two
    # routes' order is task-creation order, and when suppliers happened to read
    # first a product created in the gap cited a vendor absent from that run's
    # raw_inv.suppliers. dbt then reports that product as `supplier_id_unresolvable`
    # in assert_inv_product_supplier_name_matches — a red caused purely by the walk
    # order, not by a data gap (the t_e20c65d8 class), plus a window in which the
    # products→vendors join silently drops it. The next run heals the raw, so the
    # only durable harm is the spurious red; the edge is what removes it.
    #
    # The dbt-side assertion this edge makes true is that SINGULAR test, not a
    # `relationships` test on stg_inv_products.supplier_id — staging.yml has none
    # there deliberately (it would be vacuous on a pre-card slot). Hence
    # test_load_order.py credits this edge through SINGULAR_TEST_EDGES, and 1g holds
    # that credit to the test file that earns it: it must ref BOTH staging models.
    ("inv_products",                    "inv_suppliers"),
    ("inv_short_ship_events",           "inv_suppliers"),
    ("inv_short_ship_events",           "pos_products"),
    ("inv_short_ship_events",           "hr_locations"),
    ("inv_short_ship_events",           "fulfillment_orders"),
    ("inv_short_ship_events",           "fulfillment_items"),
    # The schedule is a leaf — it references suppliers and locations and nothing
    # else — so it reads as soon as both are in raw and long before any delivery
    # that depends on it.
    ("inv_supplier_delivery_schedules", "inv_suppliers"),
    ("inv_supplier_delivery_schedules", "hr_locations"),
    ("inv_supplier_credit_memos",       "inv_suppliers"),
    ("inv_supplier_credit_memos",       "inv_short_ship_events"),
    ("inv_supplier_credit_memos",       "pos_products"),
    ("inv_supplier_credit_memos",       "hr_locations"),
    ("inv_dsd_deliveries",              "inv_suppliers"),
    ("inv_dsd_deliveries",              "inv_supplier_delivery_schedules"),
    ("inv_dsd_deliveries",              "hr_locations"),
    ("inv_dsd_delivery_items",          "inv_dsd_deliveries"),
    ("inv_dsd_delivery_items",          "inv_suppliers"),
    ("inv_dsd_delivery_items",          "pos_products"),
    ("inv_dsd_delivery_items",          "hr_locations"),
]

_routes = {c[0] for c in TABLE_CONFIGS}
# The registry entry by route name. The post-load repairs below address a route
# by name (the same name REFERENCING_ROUTES and AS_OF_ROUTES use) and need its
# path, raw relation, primary key and window bounds, so they read this rather
# than re-declaring any of it.
_route_config = {c[0]: c for c in TABLE_CONFIGS}
_unknown_routes = sorted({t for pair in REFERENCING_ROUTES for t in pair} - _routes)
if _unknown_routes:
    raise ValueError(
        "REFERENCING_ROUTES names task(s) that TABLE_CONFIGS does not declare: "
        + ", ".join(_unknown_routes)
    )


# ---------------------------------------------------------------------------
# Every edge the RETENTION registry prunes on must be ordered here (t_98eca7f2)
# ---------------------------------------------------------------------------
# `grocery_retention` deletes by date over `apply_retention.RAW_FK_EDGES`, and the
# raw layer has no constraints to stop it. So an edge the registry treats as an FK
# but this file leaves unordered is not a cosmetic gap: the child lands citing a
# parent that may not be in raw, and the prune then treats a source-valid row as an
# orphan (deletes it) — or keeps a parent it should not because the guard sees a
# child. Either way the run is green. That is the class t_6b215e70/§3b closed for
# the receipts cap, and the reason `inv_receipts → transport_loads` is declared
# above: 9 of 9 runs on test/107 had the loads read first.
#
# The test is TRANSITIVE, because Airflow dependencies are: a chain such as
# `pos_return_items → pos_transaction_items → pos_transactions` already orders the
# flattened `return_items.transaction_id` edge (one of the registry's 23) without
# declaring that pair twice. The check therefore asks the same question the prune
# asks — "can the child have read before its parent?" — of the graph, not of the
# literal pair list.
#
# It runs at IMPORT, like the route check just above, so a missing edge fails the
# DAG parse (and every gate that imports it) instead of the 05:00Z prune. Edges
# whose two ends are the SAME route have no read order to declare and are skipped;
# an end that is not an ingest route is skipped too, because this DAG is not the
# reader for it (the registry is allowed to grow an edge for another loader) — the
# suite reports that split so the skip cannot hide a route-end edge.
def _registry_edge_routes(edge):
    """RAW_FK_EDGES entry → (child route, parent route), the `<schema>_<table>` name.

    `RAW_FK_EDGES` names raw RELATIONS; `TABLE_CONFIGS` and this file name ROUTES.
    The raw relation's name is the route's: `raw_inv.receipts` → `inv_receipts`,
    `raw_ordering.store_orders` → `ordering_store_orders`.
    """
    def route(relation):
        schema, _, table = relation.partition(".")
        return f"{schema[4:]}_{table}" if schema.startswith("raw_") else relation

    return route(edge["child"]), route(edge["parent"])


def _read_order_paths():
    downstream = {}
    for child_route, parent_route in REFERENCING_ROUTES:
        downstream.setdefault(child_route, set()).add(parent_route)
    return downstream


def _reads_before(downstream, start, goal):
    """True when `start` reaches `goal` through the declared read order."""
    seen, stack = set(), [start]
    while stack:
        node = stack.pop()
        if node == goal:
            return True
        if node in seen:
            continue
        seen.add(node)
        stack.extend(downstream.get(node, ()))
    return False


_read_order = _read_order_paths()
_registry_edges_ordered = 0
_unordered_registry_edges = []
for _edge in apply_retention.RAW_FK_EDGES:
    _child_route, _parent_route = _registry_edge_routes(_edge)
    if _child_route == _parent_route:
        continue  # one route loads both ends: there is no read order to declare
    if _child_route not in _routes or _parent_route not in _routes:
        continue  # not this DAG's read to order (reported by test_load_order 2e)
    if not _reads_before(_read_order, _child_route, _parent_route):
        _unordered_registry_edges.append(
            f'{_edge["child"]}.{_edge["fk_col"]} -> {_edge["parent"]} '
            f"(route {_child_route} -> {_parent_route})"
        )
    else:
        _registry_edges_ordered += 1
if _unordered_registry_edges:
    raise ValueError(
        "REFERENCING_ROUTES leaves retention-registry edge(s) unordered, so the raw "
        "prune could delete a source-valid child (declare the pair, child first): "
        + "; ".join(_unordered_registry_edges)
    )


# ---------------------------------------------------------------------------
# As-of routes — a referenced route whose rows MUTATE after they are inserted
# ---------------------------------------------------------------------------
# The read cut above is enough when a row's state is fixed at insert: an event
# read by instant B has a parent whose insert clock is inside the parent's
# `[MAX(created_at), B]` window, so whichever run loads the parent, both sides of
# the foreign key agree.
#
# It is not enough for `online_orders`. The generator mutates that row's status
# long after the insert (placed → confirmed → picking → picked_up/delivered), so
# there is a state to be "as of" that an insert clock cannot express, and the
# pair fails in both directions on a live source:
#
#   * `assert_online_orders_reconcile` — an order that completes *while the
#     orders route is being read* is 'completed' in the row and its terminal
#     event is not in the events read (that read finished at B, the order moved
#     after B). 5 rows on the test slot's 2026-09-21T21:22:29Z fresh seed; the
#     next events read healed it, which is what made it look like a flake. This
#     is the residual t_7e427ee6 filed and t_5a16129f closes.
#   * the mirror image: a `created_at` watermark moves past an old row and that
#     row is never re-read, so a status change on it stays wrong in raw forever.
#
# So a route like that is declared here, with the clock that moves when the row's
# state does, and is read as `[MAX(<state clock> in raw), the instant its
# referencing route read to]`:
#
#   * the LOWER bound is the state clock, so a status change is a delta like any
#     other and no row is ever left behind (the second bullet above);
#   * the UPPER bound is the cut of the route named in `bounded_by` — that
#     route's own window end, i.e. one instant captured before either route read
#     — so the parent holds no state newer than the child's snapshot (the first
#     bullet).
#
# The provider is named rather than "the latest of my children's cuts": the pair
# is only judged at one instant if the bound IS the child's window end. Taking
# the max over the children (what a plain `cut_from` route does) would let a
# sibling child that started a second later push the bound past the window the
# events were actually read in — reintroducing exactly the residual, in miniature.
#
# The state clock has to be what a watermark needs — written in the same statement
# as the row, monotone, immutable between changes — and, for the bound to mean
# what it says, equal to the CHILD's clock for that row: the generator writes a
# status change and the event that explains it in one transaction, so
# `updated_at == MAX(online.order_events.created_at)` per order (measured on the
# dev slot 2026-09-21: 39243 of 39243 orders, 0 differing). verisim `80b3e0f`
# (card t_51bbc12e) pins that source-side — a transition that stopped bumping
# `updated_at` would make this window silently incomplete.
#
# `dags/tests/test_load_order.py` (section 5) and
# `dags/tests/test_incremental_watermarks.py` (section 5) fail when this
# declaration, its `TABLE_CONFIGS` entry, `REFERENCING_ROUTES` and the DAG wiring
# drift apart.
AS_OF_ROUTES = {
    # route whose rows mutate  ->  the clock that moves with the mutation, the
    # window bounds it must be configured with, and the route whose read instant
    # bounds it (which must be read FIRST — see REFERENCING_ROUTES)
    "online_orders": {
        "state_clock": "updated_at",
        "bounds": ("updated_after", "updated_before"),
        "bounded_by": "online_order_events",
    },
}

# A route whose window has to end at ANOTHER route's read instant without
# referencing it. An as-of pair is one cluster judged at one instant (see above);
# every route in that cluster ends its window there, whatever clock it watermarks
# on.
#
# Only `online_order_items` needs this, and the reason is the FK it carries INTO
# the cluster. The cluster's instant is `online_order_events`'s window end (the
# state route's own instant, `AS_OF_ROUTES`). `online_orders` ends there, so an
# item route ending at its own task start — a few seconds later — can hand over a
# row the orders window cannot see: an order INSERTed after the instant, in the
# same transaction as the item that references it. The item is loaded, its order is
# not, and no later run re-reads it — an insert clock does not look back. That is
# the orphan class t_7e427ee6 closed by ordering the reads, arriving through the
# one edge whose bound is a specific instant rather than the latest child's read.
# (It held on the dev slot by accident of task creation order — items is declared
# before events, so it started first. Accident is what t_7e427ee6's comment calls
# out as not good enough.)
#
# Ending at the instant instead is safe in the other direction: this route
# watermarks on `created_at`, immutable and monotone, so an item inserted between
# the instant and its own read is DELAYED to the next run — its insert clock is
# above the next watermark — rather than lost. Same property that lets every other
# insert-clock route end at a cut.
#
# Wired like a `cut_from` edge (contract in the route's own config, edge in the
# DAG body, read order asserted): `dags/tests/test_load_order.py` 6a–6d.
SNAPSHOT_BOUND_ROUTES = {
    # route that ends at an instant  ->  the route whose read instant it is
    "online_order_items": "online_order_events",
}

_unknown_instant_routes = sorted(
    (set(SNAPSHOT_BOUND_ROUTES) | set(SNAPSHOT_BOUND_ROUTES.values())) - _routes
)
if _unknown_instant_routes:
    raise ValueError(
        "SNAPSHOT_BOUND_ROUTES names task(s) that TABLE_CONFIGS does not "
        "declare: " + ", ".join(_unknown_instant_routes)
    )


# ---------------------------------------------------------------------------
# As-of completeness — the foreign keys INTO an as-of route
# ---------------------------------------------------------------------------
# `AS_OF_ROUTES` bounds the parent load at its children's read instant, and that
# bound is an EXCLUSION on the one clock that moves: an order whose status ticks
# after the instant is filtered out of the parent read. Its children are not
# filtered that way — `online.order_events` / `online.order_items` rows are
# insert-clock rows, immutable, so the ones written before the instant are
# loaded — and the run can therefore end holding child rows whose parent it
# deliberately did not load. That is a dangling foreign key in raw, which is
# exactly what the staging `relationships` tests fail on.
#
# Measured on CT107, 2026-10-25 (ingest manual__2026-10-25T19:18:49Z, first load
# of a fresh raw table):
#
#   cut (`online_order_events` read instant)  2026-10-25T19:18:53.753696Z
#   order 6380 e653efce-... `updated_at`      2026-10-25T19:19:23.518891Z (+30s)
#   its rows in raw    2 order_events, 2 order_items, 13 stockout_events
#   its row in raw                                     — ABSENT
#
# The next run heals it (a state-clock watermark re-reads anything that moved
# after the previous bound), but the EDW is judged at rest, between the ingest
# and the dbt tests, so "delayed by one run" is a red suite. On a fresh table it
# is worse than delayed: an order that exists at the cut and ticks after it is
# absent entirely, and every child row it already had stays.
#
# So the bound is kept — it is what protects `assert_online_orders_reconcile` —
# and the tail it excluded is loaded immediately afterwards by
# `_repair_as_of_gap`, whose result is MEASURED, not assumed, by
# `_assert_as_of_children_resolve`. This map is the FK list that guard walks:
# as-of route -> (child route, the column in the child's RAW table holding the
# parent key). Only declared referencing edges can appear here; an edge nothing
# pins the read order of would be a guard measuring scheduling luck.
AS_OF_CHILD_KEYS = {
    "online_orders": (
        ("online_order_events", "order_id"),
        ("online_order_items", "order_id"),
        ("inv_stockout_events", "online_order_id"),
    ),
}

_undeclared_fk_edges = sorted(
    {(child, parent) for parent, keys in AS_OF_CHILD_KEYS.items()
     for child, _col in keys} - set(REFERENCING_ROUTES)
)
if _undeclared_fk_edges:
    raise ValueError(
        "AS_OF_CHILD_KEYS names FK edge(s) REFERENCING_ROUTES does not declare "
        "(child, parent): "
        + ", ".join(f"{c}->{p}" for c, p in _undeclared_fk_edges)
    )
_unknown_fk_parents = sorted(set(AS_OF_CHILD_KEYS) - set(AS_OF_ROUTES))
if _unknown_fk_parents:
    raise ValueError(
        "AS_OF_CHILD_KEYS names route(s) that AS_OF_ROUTES does not declare: "
        + ", ".join(_unknown_fk_parents)
    )
for _parent in AS_OF_CHILD_KEYS:
    _pk = _route_config[_parent][4]
    if not isinstance(_pk, str):
        raise ValueError(
            f"AS_OF_CHILD_KEYS cannot guard {_parent}: its primary key is "
            f"{_pk!r}, and the guard compares one column against one column"
        )


# ---------------------------------------------------------------------------
# Row-clock invariants — a clock band whose geometry is a fact of the business
# ---------------------------------------------------------------------------
# `online.orders.completed_dt` is not a sampled duration: it is the instant the
# lifecycle pass advanced the row, so it can never precede `placed_dt` and can
# never land later than `placed_dt + online.max_fulfillment_hours`. The source
# enforces the floor at three layers (verisim t_c9ea180f: the pass refuses rows
# its own clock has not reached, completion is gated forward by the promise, and
# `CHECK online_orders_completed_after_placed` makes the database reject it) and
# the ceiling since verisim t_e1278564 (a pass past the window derives the
# order's instants from the order, and `migrations/006_online_order_ceiling.sql`
# repaired the rows earlier images wrote).
# The raw landzone cannot: `_ensure_table` builds every column as TEXT from the
# API JSON, so there is no constraint to inherit and no type to lean on. A source
# that regresses — or a raw row the source repaired past the ingest watermark —
# therefore lands here silently, and it did: 2 rows on each slot before the fix.
#
# A row in this direction is not a rounding artefact. Every duration, SLA and
# on-time metric reads it as a negative: `mart_online_fulfillment`'s
# `avg_hours_to_fulfil` / `avg_minutes_late`, and `GET /grocery/online/summary`'s
# `avg_fulfillment_hours` (verisim `base/api/main.py`, `avg(completed_dt -
# placed_dt)`), which is exactly the defect that produced this registry.
#
# So it is measured after the load in the shape the other guards use: the COUNT
# is the test, the offending keys are what names it, and the load FAILS. Failing
# the ingest (rather than only the later dbt run) is what puts the rows and the
# table in the task log of the run that produced them, and the EDW is judged at
# rest — `assert_online_orders_reconcile` would go red on this data afterwards
# anyway.
#
# The CEILING half of the band is carried here too, as a third registry element
# (the allowed span). It was left out while the source still produced the shape:
# `completed_dt = sim_dt` is only a completion while the generator's timeline is
# contiguous, so the pass that sees a hole stamps the replay date as the
# completion (verisim t_e1278564 — 56 rows over 24 h and 20 over 48 h on
# test/107, worst 37 days) and a loader guard would have failed those loads over
# a carded source defect. The source now clamps a jumped completion inside
# `placed_dt + online.max_fulfillment_hours` and derives the order's instants from
# the order itself past that point, `migrations/006_online_order_ceiling.sql`
# repaired the rows the earlier images wrote, and TIME-05 asserts the same band in
# the generator's integrity sweep — so the argument is gone. Keeping it here is
# the point of the guard: the failure names the rows and the relation in the task
# log of the run that landed them.
#
# The ceiling comparison is STRICT (`>`), and that is load-bearing: the source's
# repair clamps a jumped completion to EXACTLY `placed_dt + span` (60 orders on
# test/107, `max(completed_dt - placed_dt) = 1 day` in raw and staging
# afterwards), so `>=` would turn the repair itself into violations. The dbt
# assertion `tests/assert_online_orders_completion_ceiling.sql` reads the same
# span from `var('online_order_max_fulfillment_hours', 24)` and is at `error`
# since t_dd1ed0d8, so the two are the same invariant at load and at rest.
#
# An empty string is the raw layer's NULL — a row that has not completed has no
# completion clock — so it is excluded rather than compared. The key is the
# relation's own primary key (`_route_config[task_id][4]`), never a guess.
#
# The span is a `timedelta`, and its value has to stay equal to the source's
# `online.max_fulfillment_hours` (verisim `grocery/config.yaml`) and to the dbt
# var's default: one promise, three readers. Raise all three together.
ONLINE_ORDER_MAX_FULFILLMENT_HOURS = 24

RAW_ROW_CLOCK_ORDER = {
    # task_id -> ((later column, earlier column, allowed span), ...)
    #   later must be >= earlier, and later must be <= earlier + span
    #   (`None` for the span = the pair carries no ceiling)
    "online_orders": ((
        "completed_dt", "placed_dt",
        timedelta(hours=ONLINE_ORDER_MAX_FULFILLMENT_HOURS),
    ),),
}

_unknown_clock_routes = sorted(set(RAW_ROW_CLOCK_ORDER) - _routes)
if _unknown_clock_routes:
    raise ValueError(
        "RAW_ROW_CLOCK_ORDER names task(s) TABLE_CONFIGS does not declare: "
        + ", ".join(_unknown_clock_routes)
    )



# Schema prefix → TaskGroup label
_PREFIX_TO_GROUP = {
    "hr_": "hr",
    "pos_": "pos",
    "timeclock_": "timeclock",
    "ordering_": "ordering",
    "fulfillment_": "fulfillment",
    "transport_": "transport",
    "inv_": "inv",
    "pricing_": "pricing",
    "online_": "online",
}


def _schema_group(task_id: str) -> str:
    for prefix, group in _PREFIX_TO_GROUP.items():
        if task_id.startswith(prefix):
            return group
    return "other"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _edw_conn():
    # edw.py refuses an unresolved credential before opening a socket and names the
    # variable and the files that supply it — an auth failure 40 tasks into the
    # ingest is a much worse diagnostic than a refusal here (t_f4bd4e9b).
    return edw_connect()


def _raw_columns(conn, schema: str, table: str) -> list:
    """Return non-_sdc column names for the raw table in ordinal order."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
              AND column_name NOT LIKE '_sdc%%'
            ORDER BY ordinal_position
        """, [schema, table])
        return [r[0] for r in cur.fetchall()]


def _get_watermark(conn, schema: str, table: str, col: str) -> str:
    """MAX(col) from raw table; falls back to INCREMENTAL_FALLBACK_DAYS ago."""
    with conn.cursor() as cur:
        cur.execute(f'SELECT MAX("{col}") FROM "{schema}"."{table}"')
        result = cur.fetchone()[0]
    if result is None:
        fb = datetime.now(timezone.utc) - timedelta(days=INCREMENTAL_FALLBACK_DAYS)
        return fb.isoformat()
    return result.isoformat() if isinstance(result, datetime) else str(result)


def _request_page(url: str, p: dict, timeout_s: int, path: str) -> requests.Response:
    """GET one page, retrying transport errors and 5xx. Raises RuntimeError when
    retries are exhausted — a partial load must never look like success."""
    last_err = None
    for attempt in range(1, FETCH_RETRIES + 1):
        try:
            resp = requests.get(url, params=p, timeout=timeout_s)
        except requests.RequestException as exc:
            last_err = f"{type(exc).__name__}: {exc}"
        else:
            if resp.status_code < 500:
                return resp
            last_err = f"HTTP {resp.status_code}"
        if attempt < FETCH_RETRIES:
            sleep_s = min(FETCH_RETRY_BACKOFF * (2 ** (attempt - 1)), 30)
            log.warning(
                "  %s: %s on offset=%s (attempt %d/%d) — retrying in %.0fs",
                path, last_err, p.get("offset"), attempt, FETCH_RETRIES, sleep_s,
            )
            time.sleep(sleep_s)
    raise RuntimeError(
        f"{path}: API request failed after {FETCH_RETRIES} attempts "
        f"(offset={p.get('offset')}) — last error: {last_err}"
    )


# ---------------------------------------------------------------------------
# Absent routes — a 404 the load SKIPS instead of failing (t_d46546ec)
# ---------------------------------------------------------------------------
#
# THE ASYMMETRY THIS CLOSES. `DEGRADING_PAYLOAD_FLAGS` above covers exactly the
# routes that answer 200 with a flag; there was no equivalent for a route that
# does not serve the path at all. So the DAG had a guard for "the source TOLD us
# the relation is absent" and none for "the source DOES NOT SERVE this route",
# and every 404 route failed its load with an HTTPError from `_probe_window`.
# Measured on CT106, six of them (t_57b1a1ab's vendor relations): three `failed`
# after two tries each and three `upstream_failed`, and the run's histogram was
# `success 29, upstream_failed 10, failed 3`.
#
# WHY THE FLAG GUARD'S RATIONALE DOES NOT TRANSFER — this is the design question,
# so it is worth stating rather than pattern-matching on "degrading route".
# `_assert_payload_present` REFUSES because a `full` load TRUNCATEs first: the
# payload carries rows for a relation that exists, so honouring an empty body
# would wipe a good raw table and leave a populated-looking empty relation. A 404
# is stronger than that — there is no body at all, no rows, nothing to truncate
# INTO — so the "would wipe a good table" argument does not carry. What a 404
# does cost is the raw table itself: no table is created, and every dependent
# staging model degrades to a typed empty set. That is precisely the state a slot
# pinned to an older source image is already in, so the skip is not a new hazard
# — it is the honest description of one.
#
# WHY IT MUST BE CLASSIFIED AGAINST THE dbt STAGING MODELS AND NOT JUST SKIPPED.
# Skipping is only correct when something downstream is BUILT to survive the
# absence. `raw_relation_exists()` in models/staging/*.sql is that declaration:
# the model compiles to a typed empty set, so `dbt parse` and
# `dbt run --select staging` still succeed. A 404 whose staging model does NOT
# degrade takes the whole staging layer down (`dbt run --select staging` is ONE
# invocation), so that route must keep FAILING — this is the same split
# `verisim_readiness.evaluate_readiness` makes on the sensor side, and it reads
# the SAME derived set rather than a second hand-kept list.
#
# THE SET IS REUSED, NOT RE-DERIVED AND NOT LISTED. `verisim_readiness
# .degrading_raw_relations()` returns `(frozenset, reason)` keyed on the raw
# relation name (`raw_inv.suppliers`) — both sides already publish that key — and
# derives it on every call from two artefacts: the `raw_relation_exists(...)`
# guards in the dbt tree, and this module's own `DEGRADING_PAYLOAD_FLAGS`. A
# hand-maintained list of the six is exactly what t_17927141 exists to prevent:
# it went stale once already and turned a five-table drift into an outage.
#
# Coupling note (the card asked for this to be flagged if it felt too tight): the
# ingest does not otherwise read the dbt tree. The alternative was to have the
# SENSOR hand its verdict to the load — an XCom from `wait_for_verisim_readiness`
# carrying the classification. That was rejected: the ingest DAG can be triggered
# directly (it is `schedule=None`, and every recovery recipe and manual reload
# triggers the child), so a run can legitimately have no sensor verdict to read,
# and a load that skipped only when a *different* task had spoken would fail open
# on exactly the paths that need it. Importing the classifier costs one dbt
# directory walk, cached in-process, and fails CLOSED — see `_degrade_class()`.
#
# WHAT THIS IS NOT. It is not a substitute for the source serving these routes.
# The durable fix is the Verisim merge (t_bed5eab3); until a slot is redeployed
# onto an image that has them, these marts hold zero rows, which is the safe
# direction: a vendor mart over an absent short-ship feed must not report a 100%
# fill rate for every vendor in the estate.
#
# WHY THERE IS NO RUN-SCOPED "SKIPPED" REGISTRY HERE. An earlier draft of this
# section kept a module-level dict of the routes skipped in this process, for
# `verify_raw_vs_source` to read. It was removed on purpose: that task runs with
# trigger_rule="all_done" in a DIFFERENT task and, in practice, a different
# worker process, so the dict would usually be empty exactly when it mattered —
# a registry that reports "no skips" on a slot with six would be worse than none,
# because it reads as evidence. The absence is instead re-derived where it is
# reported, from the same two sources that classify it in the first place: the
# source DB (a relation that cannot be counted) crossed with the derived degrade
# set. That is a statement about the slot, not about one task's memory.


def _degrade_class() -> tuple[frozenset[str], str | None]:
    """The set of raw relations whose staging model survives their absence.

    Delegates to `verisim_readiness.degrading_raw_relations()` rather than
    re-deriving it, so the sensor and the load cannot classify one relation two
    ways. Import is lazy and failure-tolerant on purpose: this module is
    imported at DAG-parse time by two DAGs, and a hard import error here would
    remove them from the Airflow UI entirely.

    On failure this returns an EMPTY set plus the reason — FAIL CLOSED. A load
    that skips a route it cannot classify would leave `raw_*` missing and every
    dependent mart empty on a slot where the staging model might not degrade,
    which is the failure this whole rule exists to avoid. With an empty set every
    404 route keeps failing exactly as it did before t_d46546ec.
    """
    try:
        from verisim_readiness import degrading_raw_relations
    except Exception as exc:                                         # noqa: BLE001
        return frozenset(), f"{type(exc).__name__}: {exc}"
    try:
        return degrading_raw_relations()
    except Exception as exc:                                         # noqa: BLE001
        return frozenset(), f"{type(exc).__name__}: {exc}"


def _assert_route_served(task_id: str, api_path: str, raw_relation: str) -> bool:
    """Should this load be SKIPPED because the source does not serve the route?

    Returns True only for an HTTP 404 on a relation whose dbt staging model is
    written to survive its absence (`raw_relation_exists`), and raises for the
    case that must keep failing. Every other status returns False and the load
    proceeds exactly as it did before this function existed.

    ONE PROBE, BEFORE THE `full` BRANCH EMPTIES THE RAW TABLE — the route's own
    first request at `limit=1`, for the same ordering reason
    `_assert_payload_present` probes before it truncates: a `full` load empties
    the raw table and only then discovers what the source serves, so a probe
    after the truncate is too late to save a good table. A 404 is a stronger
    absence than a flag — there is no body at all, nothing to mistake for an
    empty table.

    WHERE IT SITS, precisely, because "before the truncate" is a narrower claim
    than "first". The call is after the per-table advisory lock, `_ensure_schema`
    and the missing-pk `DROP`, and that is deliberate:
      * the lock is session-scoped and released when the task ends either way, so
        a skipped load takes and gives it back with no other task delayed;
      * `_ensure_schema` may create an empty `raw_*` SCHEMA. That is a namespace,
        not a table, and `verify_raw_vs_source` reads a relation's existence from
        its columns, so an empty schema is indistinguishable from an absent one —
        which is the correct reading here;
      * the missing-pk `DROP` only fires when the table exists AND lacks its
        configured key column, i.e. a table with the WRONG schema that the load
        was going to recreate anyway. It cannot fire on the good table this guard
        exists to protect.
    Moving the call above them would buy nothing and would skip the wiring checks
    (`AS_OF_ROUTES` / `SNAPSHOT_BOUND_ROUTES`), which must keep raising on a
    miswiring whether or not the route happens to be absent.

    Statuses that are NOT an absence, and stay loud:
      * a 4xx other than 404 — THIS DAG asking wrongly (a forgotten required
        parameter, say). That is a defect here, and silently skipping it would
        turn a routing bug into six empty marts.
      * a 5xx or an unreachable host — transport trouble. The load's own first
        page fails with the real error, which is the honest report.
    """
    try:
        resp = _request_page(f"{VERISIM_API_URL}{api_path}",
                             {"limit": 1, "offset": 0}, 60, api_path)
    except Exception as exc:                                         # noqa: BLE001
        log.info("[%s] could not probe %s (%s) — leaving the decision to the "
                 "load's own first request", task_id, api_path, exc)
        return False
    if resp.status_code != 404:
        return False
    degrade_set, degrade_note = _degrade_class()
    if raw_relation not in degrade_set:
        # Not classified: keep failing. This is the half of the rule that must
        # NOT be relaxed — there the absence breaks `dbt parse` for the whole
        # staging layer, and a silently skipped load would move that failure
        # from a named relation at the sensor to an opaque missing-parent error
        # deep inside dbt.
        raise RuntimeError(
            f"[{task_id}] {api_path} answers HTTP 404 — this source image does not "
            f"serve the route, and there is no {raw_relation} raw table. Its "
            f"dbt staging model does NOT degrade (it is not in the derived "
            f"degrade set{': ' + degrade_note if degrade_note else ''}), so "
            f"skipping this load would take the whole staging layer down — "
            f"`dbt run --select staging` is one invocation. Refusing to load: "
            f"redeploy this slot onto a current verisim image and wipe+reseed "
            f"the data dir (schema.sql only runs on an empty database), then "
            f"re-run. If this relation's staging model SHOULD degrade, add a "
            f"raw_relation_exists() guard to it — the classification is derived "
            f"from the dbt tree, not listed here."
        )
    log.warning(
        "[%s] SKIPPING: %s answers HTTP 404 and %s degrades in dbt "
        "(raw_relation_exists), so no raw_* table is created and its staging "
        "model builds as a typed empty set. This slot's source predates the "
        "relation — redeploy onto a current verisim image and wipe+reseed the "
        "data dir to load it. The marts over this relation will hold ZERO rows, "
        "which is the safe direction; they must not be read as an empty vendor "
        "book. verify_raw_vs_source reports this slot as DEGRADED, naming it.",
        task_id, api_path, raw_relation,
    )
    return True


# ---------------------------------------------------------------------------
# Degrading payloads — routes that answer 200 with an EMPTY body and a flag
# ---------------------------------------------------------------------------
#
# Some verisim routes do not answer 404 when the relation behind them is absent.
# They answer HTTP 200, `{"data": [], "total": 0}` and a boolean saying WHY the
# body is empty — deliberately, so that a rolling deploy keeps serving every other
# table while one slot is still on an older image:
#
#   * /grocery/pos/customers            → customers_dimension_present
#     (verisim t_2ffb43a0, `base/api/main.py::_has_customers_table`)
#   * /grocery/inventory/stockout-events → available   (t_959cd040)
#   * /grocery/inventory/sku-demand-daily → available   (t_959cd040)
#
# WHY THIS NEEDS A GUARD RATHER THAN THE OBVIOUS HANDLING. Every other route in
# this DAG is allowed to serve zero rows, and an empty page is a legitimate load
# outcome: nothing is created, the task succeeds, and a downstream relation that
# does not exist yet fails to parse nowhere. These routes are different in exactly
# one respect — the empty body is NOT a statement that the table is empty, it is a
# statement that the table is not THERE. Loading it as data is the one move that
# converts a missing dimension into a populated-looking empty one:
#
#   * a `full` load TRUNCATEs the raw table before it fetches, so a
#     `customers_dimension_present: false` payload would wipe a good dimension and
#     leave the mart building on an empty one — a working slot destroyed by a
#     source that had merely gone backwards;
#   * `_ensure_table` creates the raw table from the FIRST PAGE, so an empty first
#     page either creates nothing (staging then fails to parse) or, with a
#     half-degraded source, creates it from a page that has no household rows in
#     it.
#
# Either way the EDW ends up holding a relation named `customers` that is empty,
# and every downstream reader — a freshness check, a row-count band, a segment
# report — reads it as "this source has no households", which is a confident
# answer to a question nobody asked. So the load REFUSES instead, and says what to
# do about it.
#
# It refuses rather than skipping, and that is a choice worth stating. A `full`
# load that skips leaves a stale raw table that every consumer reads as current;
# failing the task makes the pipeline red and the reason legible, which is the
# same trade the six vendor routes of t_57b1a1ab make by 404-ing. The difference
# here is that this failure is CORRECT on a slot whose source predates the card —
# the dimension genuinely is not there — so the message names the supported fix
# (redeploy onto a current image and wipe+reseed the data dir) rather than leaving
# the operator to discover it.
#
# The flag is read from the ENVELOPE, so it is one extra `limit=1` request per
# table per run. That is not free and not worth caching across runs: the answer
# flips the moment someone re-bootstraps the data dir, and a cached "absent" would
# keep refusing a slot that is now perfectly healthy. The probe is taken with the
# same parameters the load uses, so a filtered probe cannot disagree with an
# unfiltered load.
DEGRADING_PAYLOAD_FLAGS = {
    "pos_customers": "customers_dimension_present",
    "inv_stockout_events": "available",
    "inv_sku_demand_daily": "available",
}


def _probe_payload_flag(path: str, flag: str, params: dict) -> bool | None:
    """Is the relation behind `path` actually there? One `limit=1` request.

    Returns True/False from the flag, or None when the route does not carry it —
    which callers treat as "not a degrading route", not as "absent". A route that
    does not send the flag is exactly as healthy as it was before this check
    existed, so the None branch must never refuse.

    `limit=1` rather than 0 because every route here validates `limit` against a
    lower bound of 1 (`Query(500, le=5000)`), so 0 is a 422 and a transport error
    would be indistinguishable from a refusal.
    """
    try:
        resp = _request_page(f"{VERISIM_API_URL}{path}",
                             {**params, "limit": 1, "offset": 0}, 60, path)
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:                                         # noqa: BLE001
        # Transport trouble is NOT an absence. `_request_page` already retried
        # and raised, so by here the source is unreachable rather than degraded —
        # and the load below will fail on its own first page with that same error,
        # which is the honest report. Returning None here keeps this probe from
        # turning a network blip into a "your data dir is stale" message.
        log.info("[%s] could not read the %s flag (%s) — leaving the decision to "
                 "the load's own first page", path, flag, exc)
        return None
    if not isinstance(payload, dict) or flag not in payload:
        return None
    return payload[flag] is True


def _assert_payload_present(task_id: str, path: str) -> None:
    """Refuse a load whose source says the relation behind the route is absent.

    Called from the `full` branch BEFORE its truncate, which is the only place
    the ordering matters: a `full` load empties the raw table and only then
    discovers what the source will serve, so a probe taken after the fetch is
    already too late.

    Every route not in DEGRADING_PAYLOAD_FLAGS returns immediately without a
    request, so the cost is three `limit=1` calls per run.
    """
    flag = DEGRADING_PAYLOAD_FLAGS.get(task_id)
    if flag is None:
        return
    absent = _probe_payload_flag(path, flag, {})
    if absent is not False:
        return
    raise RuntimeError(
        f"[{task_id}] {path} served an empty page with {flag}=false: this data dir "
        f"does not carry the relation behind this route, so the empty body is a "
        f"statement that the table is ABSENT, not that it is empty. Refusing to "
        f"load it — a `full` load truncates first, so accepting it would wipe a "
        f"good raw table and leave the warehouse holding an empty relation named "
        f"like a populated one, and every freshness check and segment report "
        f"downstream would read that as a real answer. On the source side a "
        f"schema.sql change only reaches a FRESH bootstrap: redeploy this slot "
        f"onto a current verisim image and wipe+reseed the data dir, then re-run. "
        f"Until then the dbt staging models degrade to typed empty sets "
        f"(stg_pos_customers via raw_relation_exists()), so `dbt run` and `dbt "
        f"test` still work — it is only the ingest that cannot complete."
    )


def _detect_schema_drift(conn, schema: str, table: str,
                         api_cols: list, raw_cols: list, task_id: str) -> list:
    """Harden the verisim<->dbt cross-repo contract against schema drift.

    Columns present in the API payload but missing in the raw table are added
    as TEXT (ALTER) with a WARNING — the dbt staging model must be updated in
    lockstep. Columns in raw but missing from the API response are logged as
    drift (data for them will land as NULL). Returns the refreshed column list.
    """
    api_cols = [c for c in api_cols if not c.startswith("_sdc")]
    new_cols = [c for c in api_cols if c not in raw_cols]
    missing_on_api_side = [c for c in raw_cols if c not in api_cols]
    if new_cols:
        with conn.cursor() as cur:
            for c in new_cols:
                cur.execute(f'ALTER TABLE "{schema}"."{table}" ADD COLUMN "{c}" TEXT')
        conn.commit()
        log.warning(
            "[%s] SCHEMA DRIFT: %s.%s — %d new API column(s) added via ALTER: %s. "
            "Update the dbt staging model in lockstep.",
            task_id, schema, table, len(new_cols), ", ".join(new_cols),
        )
        raw_cols = _raw_columns(conn, schema, table)
    if missing_on_api_side:
        log.warning(
            "[%s] SCHEMA DRIFT: %s.%s — %d raw column(s) absent from API payload "
            "(rename/removal?): %s",
            task_id, schema, table, len(missing_on_api_side),
            ", ".join(missing_on_api_side),
        )
    return raw_cols


def _assert_complete(path: str, consumed: int, snapshot_total, seen: int) -> None:
    """Fail loudly when pagination ended before the API's advertised row count."""
    if snapshot_total is not None and consumed < snapshot_total:
        raise RuntimeError(
            f"{path}: pagination stopped after {consumed} rows but API reported "
            f"total={snapshot_total} (offset={seen}) — refusing partial load"
        )


def _parse_window(val: str):
    """Parse an API window bound: date-only ('2026-09-21') or ISO ('...T00:00-04:00')."""
    if len(val) == 10 and val[4] == "-" and val[7] == "-":
        return datetime.strptime(val, "%Y-%m-%d"), True
    return datetime.fromisoformat(val), False


def _fmt_param(val: str, param: str | None) -> str:
    """Format a bound for the endpoint: `*_date` params take YYYY-MM-DD, others ISO."""
    return val[:10] if param and param.endswith("_date") else val


def _fmt_window(dt: datetime, date_only: bool) -> str:
    return dt.strftime("%Y-%m-%d") if date_only else dt.isoformat()


# ---------------------------------------------------------------------------
# The retention floor — the oldest date raw may hold (t_dcc91646)
# ---------------------------------------------------------------------------
# `grocery_retention` deletes raw rows older than its window (32 days by default)
# and the raw layer has NO foreign keys, so a load that reads below that window
# re-creates rows whose parent the policy has already dropped. Measured on
# test/107: 639 `inv.stockout_events` dated Oct 15/16 re-entered raw 25 minutes
# after the 30-day run deleted them, 167 `online.order_events` joined them, and the
# next `ingest_online.online_orders` refused with "806 child row(s) name a parent
# this load did not land". The reach below is what crossed the line
# (`inv_stockout_events` reaches 365 days back), so the fix is a FLOOR on every
# window this DAG builds rather than a new rule per route: nothing older than the
# EDW's retention window is requested, so nothing older can land.
#
# It is ONE knob with two consumers — the retention DAG's
# `grocery_retention_raw_days` Variable — so the loader cannot read deeper than the
# policy keeps. Every window this DAG builds is floored: the watermark delta, the
# 365-day reach, the two fallback windows, a full reload's start param and a
# DAG-param window. A `full` route that declares NO window cannot be floored at the
# fetch (it truncates and reloads whatever the source holds, today 44 days against a
# 32-day policy), and it does not need to be: both ends of every full edge are full,
# so the reload restores parents and children at the same depth — a property
# `test_retention_registry.py` pins, because a full CHILD over an incremental parent
# is exactly the shape that would orphan. The window it leaves above raw is deleted
# by the next retention run.
#
# The floor is not a ceiling on correctness: `verify_raw_vs_source` fails on EXCESS
# only, and `_assert_no_stranded_rows` is scoped to `[floor, window start)`, so a
# load that lands less than the source holds is the policy working, not a loss.
_RETENTION_FLOOR_CACHE: int | None = None


def _retention_floor_days() -> int:
    """`grocery_retention_raw_days`, or the pinned constant when unreachable.

    Read at run time so a slot that widens the policy widens the loader with it.
    Cached per process: 41 tasks would otherwise each open a metadata connection.
    """
    global _RETENTION_FLOOR_CACHE
    if _RETENTION_FLOOR_CACHE is None:
        try:
            from airflow.models import Variable
            _RETENTION_FLOOR_CACHE = int(
                Variable.get(RETENTION_DAYS_VARIABLE, default_var=RETENTION_FLOOR_DAYS))
        except Exception:                                  # noqa: BLE001 - diagnostic
            _RETENTION_FLOOR_CACHE = RETENTION_FLOOR_DAYS
    return _RETENTION_FLOOR_CACHE


def _retention_floor() -> datetime:
    return datetime.now(timezone.utc) - timedelta(days=_retention_floor_days())


def _retention_floor_start(task_id: str, start: str, what: str) -> str:
    """Raise a window start to the retention floor, and say so when it bites.

    `start` keeps its shape (date-only stays date-only: some routes take
    `*_date` params), because the floor is a BOUND, not a reformat. An unparseable
    start is returned unchanged — `_fmt_param`/the route will reject it with its own
    message, and guessing a window here would hide that.
    """
    floor = _retention_floor()
    try:
        start_dt, date_only = _parse_window(start)
    except (TypeError, ValueError):
        return start
    if start_dt.tzinfo is None:
        start_dt = start_dt.replace(tzinfo=timezone.utc)
    if start_dt >= floor:
        return start
    clamped = _fmt_window(floor, date_only)
    log.info(
        "[%s] retention floor: the %s start %s is below the %d day(s) raw keeps "
        "(oldest kept %s) — reading from %s instead, so no row older than the "
        "policy's window can re-enter raw with its parent already deleted "
        "(t_dcc91646)", task_id, what, start, _retention_floor_days(), clamped, clamped)
    return clamped


def _assert_window_survives_the_floor(task_id: str, requested_start: str,
                                      start: str, end: str) -> None:
    """Refuse a DAG-param window that the floor has left empty.

    An operator window that lies ENTIRELY below the floor asks for history the policy
    has deleted. Serving it as an inverted window would send `start > end` to the route
    (an HTTP 400, or 0 rows that read as an empty period); naming the floor is the only
    answer that tells the operator what to change. An unparseable bound is the route's
    refusal to make, not this function's.
    """
    try:
        start_dt, _ = _parse_window(start)
        end_dt, _ = _parse_window(end)
    except (TypeError, ValueError):
        return
    if start_dt.tzinfo is None:
        start_dt = start_dt.replace(tzinfo=timezone.utc)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=timezone.utc)
    if start_dt <= end_dt:
        return
    raise RuntimeError(
        f"[{task_id}] the requested window ({requested_start} → {end}) lies entirely "
        f"below the retention floor: raw keeps {_retention_floor_days()} day(s), so "
        f"this load may not read below {start}. Widening the window is not possible "
        f"from here — raise `{RETENTION_DAYS_VARIABLE}` on this slot if that history "
        f"is really needed (t_dcc91646).")


def _effective_limit(path: str, params: dict | None = None) -> int:
    """Largest `limit` this endpoint accepts — probed once per route, then cached.

    The DAG used to hard-code a 1000-row cap (a comment claimed the API returned
    422 above it). It does not: most routes accept 10000 and a few accept 5000
    (`/grocery/pos/loyalty-members`), while 20000 is refused. Fewer, larger pages
    mean fewer requests, and they also mean fewer of the overlap repeats that
    `_fetch_pages` deliberately buys; for a table that fits in one page they remove
    paging entirely.

    t_7c88f2f9 also justified this as "10x fewer chances for the source's unstable
    ORDER BY to lose a row". That half of the reason is gone — the source's ORDER
    BY is a total order as of verisim t_d7892e10 and paging is complete by
    construction (see _fetch_pages) — but the request saving stands on its own, so
    the probe stays.

    The probe carries the caller's filter parameters: routes whose window is a
    required parameter used to answer 422 to a bare `limit`/`offset` request,
    which would otherwise look like "this route accepts no page size above
    1000". No route requires a window any more — `/grocery/pos/transactions`
    was the last one and both of its bounds became optional in verisim
    `4ec85ec` (t_6d2ebc52) — but the reason to pass them is unchanged: the
    window is part of what the route accepts, and the page size is probed
    against the request the loader will actually make.
    """
    if path in _PAGE_LIMIT_CACHE:
        return _PAGE_LIMIT_CACHE[path]
    base = dict(params or {})
    for limit in (PREFERRED_LIMIT, 5000, API_MAX_LIMIT):
        try:
            resp = _request_page(f"{VERISIM_API_URL}{path}",
                                 {**base, "limit": limit, "offset": 0}, 120, path)
        except Exception:                                            # noqa: BLE001
            break  # transport trouble: fall through to the conservative page size
        if resp.status_code < 400:
            log.info("%s: page size %d accepted (using it for every request)", path, limit)
            _PAGE_LIMIT_CACHE[path] = limit
            return limit
    log.warning("%s: no probed page size accepted — falling back to %d rows/request",
                path, API_MAX_LIMIT)
    _PAGE_LIMIT_CACHE[path] = API_MAX_LIMIT
    return API_MAX_LIMIT


def _spec_path_matches(spec_path: str, request_path: str) -> bool:
    """Does OpenAPI path `spec_path` serve `request_path`?

    Most grocery routes are declared with an industry placeholder
    (`/{industry}/pos/transactions`) while the ingest calls the concrete form
    (`/grocery/pos/transactions`), so an exact string compare finds nothing and
    marks a perfectly good window as unsupported.

    A `request_path` may carry inline query parameters (a TABLE_CONFIGS entry
    pins a route's behaviour that way — `pos_combo_deals` uses
    `?active_only=false`, t_27c2dcf7). The spec only describes the path, so the
    query is stripped before the segment compare; otherwise the last segment
    becomes `combo-deals?active_only=false`, matches nothing, and this function
    silently reports the route as declaring no query parameters.
    """
    request_path = request_path.split("?", 1)[0]
    spec_parts = spec_path.strip("/").split("/")
    req_parts = request_path.strip("/").split("/")
    if len(spec_parts) != len(req_parts):
        return False
    return all(part == req or (part.startswith("{") and part.endswith("}"))
               for part, req in zip(spec_parts, req_parts))


def _route_query_params(path: str) -> set | None:
    """Query parameters this route declares, from the API's own OpenAPI document.

    Matches concrete and templated spec paths. Cached per path. Returns None when
    the document cannot be read, which callers treat as "unknown" (trust the
    config) rather than "no parameters" (do not).
    """
    if path in _ROUTE_PARAMS_CACHE:
        return _ROUTE_PARAMS_CACHE[path]
    names: set | None = None
    try:
        resp = _request_page(f"{VERISIM_API_URL}/openapi.json", {}, 60, "/openapi.json")
        resp.raise_for_status()
        names = set()
        for spec_path, methods in resp.json().get("paths", {}).items():
            if not _spec_path_matches(spec_path, path):
                continue
            for method in methods.values():
                if not isinstance(method, dict):
                    continue
                names |= {p.get("name") for p in method.get("parameters", [])
                          if p.get("in") == "query"}
    except Exception as exc:                                         # noqa: BLE001
        log.info("%s: could not read the OpenAPI spec (%s)", path, exc)
    _ROUTE_PARAMS_CACHE[path] = names
    return names


def _route_takes(path: str, param: str) -> bool | None:
    """Does this route DECLARE a query parameter? None when the spec is unreadable.

    This is the difference between a route that pages and one that only caps.
    FastAPI ignores an unknown query parameter silently, so an `offset` sent to a
    route that does not declare one changes nothing at all — measured on
    `/grocery/inventory/receipts` before verisim acd6784 (t_6b215e70): `offset=900`
    and `offset=1000` returned the same 1000 rows as `offset=0`, and the payload was
    a bare list with no `total`. A loader that pages such a route re-reads its first
    page forever; a loader that trusts one full page as the whole window loses every
    row past the cap (6804 receipts landed as 1000). That route declares `offset`
    now, and `/grocery/pos/coupons` — the last capping route — advertises `total`
    and honours `offset` since verisim 2f38b64 (t_0f5225d0). No configured route
    has this shape today; the answer here must not depend on which route is which,
    which is why the check reads the route's own spec rather than a list of names.

    `None` (unknown) is treated by the caller as "cannot page", because the
    window that gets split instead is complete either way.
    """
    names = _route_query_params(path)
    return None if names is None else param in names


def _window_can_split(lo, hi, depth: int, depth_cap: int, date_only: bool) -> bool:
    """Is there a strictly smaller sub-window left to ask this route for?

    A `*_date` route cannot be asked for less than a day — both bounds format to
    the same date, so a "split" of a one-day window is the same request again.
    Every instant parameter can go down to the second. `depth_cap` bounds the
    walk on a pathological clock.
    """
    if lo >= hi or depth >= depth_cap:
        return False
    if date_only:
        return (hi - lo) > timedelta(days=1)
    return (hi - lo).total_seconds() >= 1


def _split_window(lo, hi, pieces: int) -> list:
    """Cut [lo, hi] into `pieces` contiguous, inclusive sub-windows."""
    span = (hi - lo) / pieces
    edges = [lo + span * i for i in range(pieces + 1)]
    edges[0], edges[-1] = lo, hi
    return list(zip(edges, edges[1:]))


def _partition(lo, hi, pieces: int, lo_sent: str, hi_sent: str,
               date_only: bool) -> list[tuple]:
    """Cut [lo, hi] into sub-windows that PARTITION the window actually requested.

    Returns `(lo, hi, lo_sent, hi_sent)` per piece: the two datetimes are what the
    arithmetic and the split decisions use, and the two strings are what the route
    is ASKED for. The outer edges keep the PARENT'S own strings — `lo_sent` on the
    first piece, `hi_sent` on the last — and only the interior edges are derived,
    which are emitted with an explicit offset so the route reads them as the
    instants computed here.

    Why the outer edges are not re-formatted (t_4fd1809a). A bound can arrive with
    no UTC offset, and `_fetch_all` reads such a bound as UTC for its arithmetic
    while the SOURCE reads it in its own session timezone: on test/107 the same
    request `end_dt=2026-11-16T01:16:47` covers up to 06:16:47Z (the source's
    session timezone is America/New_York) and advertises 107,530 rows, while the
    same instant written `+00:00` covers 107,425. Re-formatting an outer edge into
    UTC therefore asks for a DIFFERENT — shorter — window than the parent asked
    for, and everything in between is advertised by every probe and reachable by
    no leaf. Measured on the 32-day param window that opened this card: 107,435
    advertised, 107,425 reachable, and the 10 rows in the seam were exactly the
    rows written between the naive bound's UTC reading and the read instant.

    Keeping the parent's strings makes the partition exact by construction,
    whatever footing the route gives a bound: the union of the children IS the
    parent's request, with no assumption about how the route parses it.
    """
    splits = _split_window(lo, hi, pieces)
    last = len(splits) - 1
    return [
        (a, b,
         lo_sent if i == 0 else _fmt_window(a, date_only),
         hi_sent if i == last else _fmt_window(b, date_only))
        for i, (a, b) in enumerate(splits)
    ]


def _discover_window(path: str) -> tuple[str, str] | None:
    """Window parameters this route accepts even though TABLE_CONFIGS names none.

    Read from the API's own OpenAPI document and cached per path. Several routes
    take start/end filters the ingest config does not use — `/grocery/hr/schedules`
    takes `start_date`/`end_date` and `/grocery/online/order-events` takes
    `start_dt`/`end_dt`.

    Status after t_4f3f46fd. t_7c88f2f9 introduced this to keep *whole-table* loads
    complete: the source's views then paged with `ORDER BY <non-unique column>
    LIMIT/OFFSET`, so fetching a window in one request was the only way to load
    those routes without loss (hr_schedules lost 5 of 2094 rows, order-events 271
    of 59161). The source fixed that ordering (verisim t_d7892e10, which also gave
    this route family its PK tiebreakers), so the premise was re-measured on the
    fixed build from inside this DAG: plain consecutive offsets at limit=1000 with
    **no** overlap returned exactly `total` distinct primary keys on the first
    pass — 23 walks, five routes, zero shortfalls, identical second passes. A
    whole-table route therefore pages now and this function is not consulted for
    it; and if one is ever promoted here again by accident, `ingest_table` logs
    the decision instead of taking it silently. The cost of the old behaviour is
    what settled it: on `/grocery/online/order-items` the bisection spent 1153
    HTTP requests over 210114 rows against ~85 for the pager.

    It remains reachable for an `incremental` route that does not declare its own
    window — there the window is the load's semantics (the watermark delta), not a
    way around a page boundary.

    Returns None when the route has no such pair (or the spec cannot be read) —
    callers then page and rely on the load reconciliation.
    """
    if path in _WINDOW_CACHE:
        return _WINDOW_CACHE[path]
    found: tuple[str, str] | None = None
    names = _route_query_params(path)
    if names:
        for pair in (("start_dt", "end_dt"), ("start_date", "end_date")):
            if set(pair) <= names:
                found = pair
                break
    _WINDOW_CACHE[path] = found
    return found


def _probe_window(path: str, params: dict) -> int | None:
    """How many rows the API says this filter holds — one cheap request (limit=1).

    Returns None when the endpoint does not report a `total` (nothing to verify
    against, and no way to size a split).
    """
    url = f"{VERISIM_API_URL}{path}"
    resp = _request_page(url, {**params, "limit": 1, "offset": 0}, 60, path)
    resp.raise_for_status()
    data = resp.json()
    total = data.get("total") if isinstance(data, dict) else None
    return total if isinstance(total, int) else None


def _fetch_all(path: str, params: dict, start_key: str, end_key: str,
               single_limit: int | None = None, ledger: list | None = None):
    """Yield every row matching `params` without ever paging inside a window.

    Why this exists (t_7c88f2f9): the source views page with
    `ORDER BY <non-unique column> LIMIT %s OFFSET %s` — e.g. `ORDER BY e.event_dt
    DESC` for timeclock/order events. Over a non-unique sort key Postgres may
    order tied rows differently per query, so the same row can land in two pages
    (and another row in neither). Measured on the dev source with the ingest's own
    window and limit=1000: `/grocery/online/order-events` reported total=59161 and
    returned 59161 rows in 60 pages, but only 58890 of them were distinct — 271
    rows arrived twice and 271 distinct rows were never returned by any page. The
    PK upsert absorbed the duplicates and the row count still matched `total`, so
    the raw table silently ended up 271 rows short (delivered -14, picked_up -6,
    confirmed -107, ... — exactly the 271), which surfaced downstream as 19 orders
    with no terminal event and one unpaired clock-in.

    Fetching a window in a single request (offset=0) has no boundary to cross, so
    it cannot lose a row. Where a window is larger than one response can carry,
    split it into `ceil(total / limit)` sub-windows and recurse; each leaf is
    fetched whole. Termination: every split strictly shrinks the window, and a
    window that cannot shrink further (0-width, or day granularity for a
    `*_date` parameter) falls back to the offset pager with a warning.

    A route that reports NO `total` (a bare JSON list — no configured route is one
    any more: the four left serve the whole relation with no `limit` at all, and
    `/grocery/pos/coupons`, the last one that also capped, advertises `total` and
    accepts `offset` since verisim 2f38b64) cannot be verified after the fact at
    all, so the proof has to
    come from the response itself: **a short page**. A window is complete when the
    source returned fewer rows than the page size, because that is the only response
    a capped route cannot truncate. A FULL page from such a route proves nothing — a
    window holding exactly `limit` rows and a window cut off at `limit` are
    byte-for-byte the same answer — so the window is split and each half asked
    separately (t_6b215e70: the 32-day receipts window held 6804 rows against a
    1000-row cap, and the single full page landed as the whole window; that route
    advertises `total` since verisim acd6784, see the branch below). Where the route
    also declares `offset` the pager is cheaper and does the same thing (it stops on
    a short page too). Where neither lever exists and the window cannot shrink (a
    one-second or one-day window that still returns a full page), the load REFUSES: a
    page it cannot prove complete is a failure, never a success with a short row
    count.

    A route that DOES report a `total` is reconciled by it instead, at every leaf: one
    request when `total <= limit`, otherwise the window is partitioned into
    `ceil(total/limit)` pieces and recursed, each leaf proved against its own
    advertised count, with the whole-window probe re-read at the end. Measured on
    `/grocery/inventory/receipts` after acd6784 (t_f8ff244a): 6807 rows, 13 leaves,
    the largest 714 rows, every leaf one request, `reconciliation ok — 6807 distinct
    rows landed vs 6807 advertised`. Nothing in that walk is inferred from page
    length.

    Status after t_4f3f46fd. The source's ORDER BY is now a total order (verisim
    t_d7892e10), so this is no longer the only way to load a windowed route
    completely — plain offset paging reaches `total` distinct rows on the first
    pass (see _fetch_pages). The function is kept unchanged: it is still the right
    shape for a *filtered* window, which is what every route whose config declares
    a window uses (one request when the window fits, no page boundaries at all),
    and its last-resort fallback is no longer a risk. What changed is who reaches
    it: a whole-table route that merely *accepts* a window no longer bisects one
    (`ingest_table` gates _discover_window to non-`full` strategies). That gating
    is where the cost was — `ceil(total/limit)` pieces are spread over the whole
    configured span (2000-01-01..2100-01-01) and the one piece holding the data is
    then recursed down to day granularity — 1155 HTTP requests to load 210114
    order items, against 45 for the pager at the adjacent change to
    PAGE_OVERLAP_FRACTION. The two were measured together and land together.

    What a split is allowed to change (t_4fd1809a). A split may not narrow the
    window the caller asked for, and the reason it could is worth stating: the
    bounds a DAG-param load passes are usually NAIVE (`end_dt=2026-11-16T01:16:47`),
    the arithmetic here reads a naive bound as UTC, and the SOURCE reads it in its
    own session timezone — 06:16:47Z on test/107, five hours past the instant this
    function believed in. Re-formatting the outer edges of a split into UTC
    therefore derived leaves that stopped five hours short of the request: every
    probe advertised 107,435 rows, the leaves could reach 107,425, and the 10 rows
    in between were in no leaf at all. So every piece keeps its PARENT'S OWN bound
    strings at the two outer edges (`_partition`), and the union of the leaves is
    exactly the request whatever footing the route gives it. Interior edges are
    still derived, and still emitted with an explicit offset.

    `ledger`, when a list is passed, receives one entry per leaf — the strings that
    were asked for, the route's `advertised` total and the rows yielded — so a
    load that comes up short can say whether a PAGE was truncated or a part of the
    window was never asked for (see `_explain_shortfall`).
    """
    if not single_limit:
        single_limit = _effective_limit(path, params)
    start_raw, end_raw = params[start_key], params[end_key]
    start_dt, date_only = _parse_window(start_raw)
    end_dt, _ = _parse_window(end_raw)
    # A bound that arrives with NO offset (both bounds of a DAG-param window usually
    # do) is read below as UTC for the arithmetic while the SOURCE reads it in its
    # own session timezone — so the window this function derives is NOT the window
    # the route serves, and the gap between them is the whole of t_4fd1809a. That
    # reading is not rewritten (a naive bound means whatever the source's session
    # timezone says it means, and that is the only place it is defined); the split
    # keeps the caller's own strings at every leaf's outer edges instead (see
    # `_partition`). Say it out loud, because nothing else in the log lets a reader
    # know the two readings differ.
    naive_bounds = [k for k, v in ((start_key, start_dt), (end_key, end_dt))
                    if v.tzinfo is None]
    # The two bounds can arrive on different FOOTING, and every comparison and
    # subtraction below is between them. A DAG-param window's `start_dt` is
    # whatever the operator typed — usually naive (`2000-01-01T00:00:00`) — while
    # a window END that is a READ INSTANT (`cut_from`, or this task's own read
    # start) always carries an offset. Parsed as they arrive, the two cannot be
    # compared: `TypeError: can't compare offset-naive and offset-aware
    # datetimes`, measured as the first param run of t_53815d68 (the items route,
    # 119345 rows, task failed — the end had just become an instant; while the
    # operator's 2100-01-01 end was naive too, the mix never happened).
    #
    # So the naive side is read as UTC **for the arithmetic only**. The value SENT
    # for a bound the caller supplied is not rewritten (see `depth == 0` below):
    # a naive bound means whatever the source's session timezone says it means,
    # and that is the only place the reading is defined. Derived split points are
    # new instants this function invents, so they are emitted in UTC and stay
    # contiguous with each other.
    if (start_dt.tzinfo is None) != (end_dt.tzinfo is None):
        if start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=timezone.utc)
        else:
            end_dt = end_dt.replace(tzinfo=timezone.utc)
    url = f"{VERISIM_API_URL}{path}"

    if naive_bounds:
        log.info("%s: window bound(s) %s carry no UTC offset — the source reads them "
                 "in its own session timezone, so this split keeps the requested "
                 "bounds at every leaf's outer edges rather than re-formatting them",
                 path, ", ".join(naive_bounds))

    stack = [(start_dt, end_dt, start_raw, end_raw, 0)]
    depth_cap = 60
    # A route that reports no `total` once reports none for every window, so the
    # per-node probe is skipped after the first answer instead of paying one
    # request per split.
    no_total = False
    while stack:
        lo, hi, lo_sent, hi_sent, depth = stack.pop()
        # The strings this node was ASKED for. At the root they are the caller's
        # own bounds; below it they are the parent's partition edges, whose outer
        # two keep the caller's strings (see _partition) so the union of the leaves
        # is exactly the window that was requested.
        sub = {**params, start_key: lo_sent, end_key: hi_sent}
        total = None if no_total else _probe_window(path, sub)
        if total == 0:
            continue

        if total is None:
            # The route advertises no row count, so no post-hoc comparison exists:
            # the ONLY proof that this window was read whole is a SHORT PAGE. A
            # full page is not a fact about the window — a window holding exactly
            # `limit` rows and a window holding 6,804 rows cut off at `limit` look
            # identical in the payload (this is how t_6b215e70 lost 5,804 receipts
            # and left ~297k receipt_items orphaned every night).
            resp = _request_page(url, {**sub, "limit": single_limit, "offset": 0},
                                 120, path)
            resp.raise_for_status()
            data = resp.json()
            page = data if isinstance(data, list) else data.get("data", [])
            no_total = True
            if len(page) < single_limit:
                if page:
                    log.info(
                        "%s: window %s..%s → %d rows (short page: complete)",
                        path, sub[start_key], sub[end_key], len(page))
                    _ledger_add(ledger, lo_sent, hi_sent, None, len(page))
                    yield page
                continue
            log.warning(
                "%s: window %s..%s returned a FULL page of %d rows and the route "
                "advertises no `total` — a window that exactly fits and a window "
                "that was TRUNCATED are indistinguishable here, so this page "
                "proves nothing on its own (t_6b215e70)",
                path, sub[start_key], sub[end_key], single_limit)
            if _route_takes(path, "offset"):
                log.info("%s: route declares `offset` — paging to a short page "
                         "rather than trusting the full one", path)
                got = 0
                for page in _fetch_pages(path, sub, max_page_fetch=single_limit):
                    got += len(page)
                    yield page
                _ledger_add(ledger, lo_sent, hi_sent, None, got, paged=True)
                continue
            if not _window_can_split(lo, hi, depth, depth_cap, date_only):
                raise RuntimeError(
                    f"{path}: window {sub[start_key]}..{sub[end_key]} returned a "
                    f"full page of {single_limit} rows, the route advertises no "
                    f"`total`, declares no `offset`, and the window cannot be "
                    f"split further — refusing to report a page it cannot prove "
                    f"complete (see t_6b215e70)")
            for a, b, a_sent, b_sent in reversed(
                    _partition(lo, hi, 2, lo_sent, hi_sent, date_only)):
                stack.append((a, b, a_sent, b_sent, depth + 1))
            continue

        if total <= single_limit:
            # One request, offset=0: complete by construction — the source says the
            # window holds fewer rows than a page carries.
            resp = _request_page(url, {**sub, "limit": single_limit, "offset": 0},
                                 120, path)
            resp.raise_for_status()
            data = resp.json()
            page = data if isinstance(data, list) else data.get("data", [])
            if page:
                log.info("%s: window %s..%s → %d rows (single request)",
                         path, sub[start_key], sub[end_key], len(page))
                _ledger_add(ledger, lo_sent, hi_sent, total, len(page))
                yield page
            continue

        if not _window_can_split(lo, hi, depth, depth_cap, date_only):
            log.warning(
                "%s: window %s..%s holds %d rows (> %d) and cannot be split "
                "further — falling back to offset paging (complete by "
                "construction since the source's ORDER BY became a total order, "
                "verisim t_d7892e10; the load reconciliation still fails the task "
                "if a row turns out to be unreachable)", path, sub[start_key],
                sub[end_key], total, single_limit,
            )
            got = 0
            for page in _fetch_pages(path, sub):
                got += len(page)
                yield page
            _ledger_add(ledger, lo_sent, hi_sent, total, got, paged=True)
            continue

        pieces = max(2, -(-total // single_limit))  # ceil
        pieces = min(pieces, 4096)
        for a, b, a_sent, b_sent in reversed(
                _partition(lo, hi, pieces, lo_sent, hi_sent, date_only)):
            stack.append((a, b, a_sent, b_sent, depth + 1))


def _ledger_add(ledger, lo_sent, hi_sent, advertised, rows, paged: bool = False) -> None:
    """Record one leaf of a `_fetch_all` walk: what was asked for, what came back.

    `advertised` is the route's own `total` for that leaf (None when the route
    reports none) and `rows` is what the leaf actually yielded. A leaf whose
    `rows` is SHORT of its `advertised` is a truncated page; a walk whose leaves
    all match yet whose union is short of the whole-window probe is a COVERAGE
    gap. The two want different fixes, and before t_4fd1809a the refusal could
    not tell them apart — it printed three counts and left the reader to guess.
    """
    if ledger is None:
        return
    ledger.append({"lo": lo_sent, "hi": hi_sent, "advertised": advertised,
                   "rows": rows, "paged": paged})


def _fetch_pages(path: str, params: dict, max_page_fetch: int | None = None):
    """Generator: yield one page of rows at a time, never accumulating all rows in memory.

    Consecutive pages deliberately **overlap** by 1/PAGE_OVERLAP_FRACTION of the
    page size, so a row sitting on a page boundary is requested twice (the
    primary-key upsert makes the repetition harmless). See "why the overlap is
    still here" below — it is a guard, not the completeness mechanism.

    Pagination stops when one of these conditions is met (checked in order):
    1. Empty page → source has no more data (return)
    2. Page has fewer rows than requested → last page (return)
    3. Page count exceeds MAX_PAGES → RuntimeError (infinite-loop guard)
    4. offset >= snapshot_total from the API's `total` field → boundary reached (return)

    The page size is the largest the route accepts (see _effective_limit), so a
    table that fits in one page is fetched whole and never crosses a boundary.

    Transport errors and 5xx responses are retried (see _request_page) and raise
    RuntimeError once retries are exhausted. If the API advertised a `total` and
    pagination ends with fewer rows than that snapshot, RuntimeError is raised —
    silently-dropped rows are a partial load posing as success.

    Why the overlap is still here, and why it is 1/20 and not 1/2 (t_4f3f46fd).

    The overlap was introduced at 1/2 by t_7c88f2f9, when the source views paged
    with `ORDER BY <non-unique column> LIMIT/OFFSET`: a tie cluster straddling a
    page boundary could be pushed into the previous page, so a row was never
    returned by any page while `total` still matched (measured then: 332 of 5986
    loyalty members, 273 of 7140 price-history rows, 5 of 2094 hr_schedules rows).
    It was never what made those loads complete — `pos_loyalty_members` holds 5647
    of its 5989 rows on one `points_balance` and its route caps pages at 5000, so
    no overlap could cover that cluster, and the load reconciliation was always
    the thing that caught the loss.

    The source fixed the ORDER BY on 2026-09-21 (verisim t_d7892e10: every
    paginated route's ORDER BY now ends on the table's primary key). The tie
    clusters themselves are unchanged — re-measured from inside this DAG, the
    widest are still 5647 (loyalty-members), 1907 (order-items), 495
    (price-history), 307 (order-events), 100 (return-items), 59 (schedules) — so
    the failure mode is still reachable if that ordering regresses. Against the
    fixed build, 23 consecutive-offset walks at limit=1000 with **no** overlap
    returned exactly `total` distinct primary keys on the first pass, on all six
    routes that used to lose rows, with identical primary-key sets on every repeat
    (order-events 59161, loyalty-members 5989, price-history 7420, return-items
    13490, schedules 2094, order-items 210114).

    Paging is therefore complete by construction and the reconciliation is the
    guarantee; this overlap is only a boundary trip-wire. It is kept small because
    a half-page overlap is a real cost once whole-table routes page (see
    ingest_table): measured back to back on the dev source, generator frozen,
    identical key sets in every arm —

        online/order-items   210114 rows  bisection: 1155 req  88.6 MB  17.2 s
                                        overlap 1/2:  84 req 117.2 MB  23.7 s
                                        overlap 1/20: 45 req  62.1 MB  12.8 s
        online/order-events   59161 rows  bisection:   87 req  11.9 MB   2.9 s
                                        overlap 1/2:  23 req  22.7 MB   3.3 s
                                        overlap 1/20: 13 req  12.4 MB   1.9 s
        pos/price-history      7445 rows  bisection:  105 req   2.7 MB   1.0 s
                                        overlap 1/2:  14 req   2.7 MB   0.5 s
                                        overlap 1/20:  8 req   1.5 MB   0.3 s

    Half a page doubled the bytes of every paged table (417614 rows fetched for
    210114 distinct on order-items) and, with the bisection gone, made whole-table
    loads slower than the bisection they replaced. 1/20 keeps the boundary row
    duplicated between two requests without paying for rows that are not distinct.
    """
    url = f"{VERISIM_API_URL}{path}"
    page_limit = max_page_fetch or _effective_limit(path, params)
    step = max(1, page_limit - page_limit // PAGE_OVERLAP_FRACTION)
    offset = 0
    snapshot_total = None
    pages = 0
    fetched = 0
    timeout_s = 120
    log.info("%s: paging with limit=%d, step=%d (pages overlap by %d rows)",
             path, page_limit, step, page_limit - step)

    while True:
        p = {**params, "limit": page_limit, "offset": offset}
        resp = _request_page(url, p, timeout_s, path)
        resp.raise_for_status()
        data = resp.json()
        page = data if isinstance(data, list) else data.get("data", [])

        # Capture the snapshot total from the first API response if available
        if snapshot_total is None and isinstance(data, dict) and "total" in data:
            snapshot_total = data["total"]
            log.info("  %s: API reports total=%d rows", path, snapshot_total)

        if not page:
            _assert_complete(path, fetched, snapshot_total, offset)
            return

        pages += 1
        if pages > MAX_PAGES:
            raise RuntimeError(
                f"{path}: pagination exceeded {MAX_PAGES} pages — "
                f"infinite loop detected on volatile endpoint (offset={offset})"
            )

        fetched += len(page)
        log.info("  %s: fetched %d rows (offset=%d, page=%d)", path, len(page), offset, pages)
        yield page

        # Last page: returned fewer rows than requested
        if len(page) < page_limit:
            _assert_complete(path, fetched, snapshot_total, offset + len(page))
            return

        offset += step

        # Snapshot boundary: we've consumed all rows that existed when we started
        if snapshot_total is not None and offset >= snapshot_total:
            log.info("  %s: reached snapshot boundary (offset=%d, total=%d)", path, offset, snapshot_total)
            return


def _coerce(val: Any) -> Any:
    if isinstance(val, (dict, list)):
        import json
        return json.dumps(val)
    return val


def _ingest_lock_key(raw_schema: str, raw_table: str) -> str:
    """Lock key for one raw table (`classid` is the module constant)."""
    return f"{raw_schema}.{raw_table}"


def _holder_of_table_lock(conn, key: str) -> str:
    """Best-effort "who holds this lock" for a failure message. Never raises.

    Runs on a fresh connection so a diagnostic can never abort the caller's
    transaction (a failed statement would leave its session unusable).

    Matches on the two lock keys only. The third column (`objsubid`) is not part
    of the key here: this cluster reports `objsubid = 2` even for the
    `pg_advisory_lock(int4, int4)` form, so filtering on the documented `1` finds
    nothing while the lock is held — which is exactly how this diagnostic first
    read "not in pg_locks" for a lock it was holding (t_657cebc3, test 3f).
    """
    try:
        probe = _edw_conn()
        try:
            with probe.cursor() as cur:
                cur.execute(
                    """
                    select coalesce(nullif(a.application_name, ''), '?')
                           || ' pid ' || l.pid
                    from pg_locks l
                    join pg_stat_activity a on a.pid = l.pid
                    where l.locktype = 'advisory'
                      and l.classid = %s::oid
                      and l.objid = hashtext(%s)::oid
                      and l.granted
                    """,
                    (INGEST_LOCK_NAMESPACE, key),
                )
                rows = [r[0] for r in cur.fetchall()]
        finally:
            probe.close()
    except Exception as exc:  # noqa: BLE001 — diagnostics must not mask the real error
        return f"holder unknown ({exc.__class__.__name__})"
    if not rows:
        return "holder not in pg_locks (lock taken by a session that has since gone)"
    return "held by " + ", ".join(rows)


def _acquire_table_lock(conn, raw_schema: str, raw_table: str, task_id: str) -> None:
    """Take the single-writer lock for one raw table, or fail loudly.

    Session-scoped on purpose: this task commits once per page, and a
    transaction-scoped lock would be released at the first commit — exactly when
    the table is half-loaded and most vulnerable. The lock dies with the
    connection, so a killed task or worker cannot leave the table locked.

    Waiting is bounded (`INGEST_LOCK_WAIT_S`): a loader that can never win must
    die saying which table and who holds it, not hang until the task's
    execution_timeout takes the whole run down with it.

    Raises RuntimeError when the wait expires.
    """
    key = _ingest_lock_key(raw_schema, raw_table)
    deadline = time.monotonic() + INGEST_LOCK_WAIT_S
    waited = False
    while True:
        with conn.cursor() as cur:
            cur.execute(
                "select pg_try_advisory_lock(%s, hashtext(%s))",
                (INGEST_LOCK_NAMESPACE, key),
            )
            acquired = cur.fetchone()[0]
        if acquired:
            if waited:
                log.info("[%s] acquired ingest lock for %s (had to wait)", task_id, key)
            return
        if not waited:
            waited = True
            log.warning(
                "[%s] another loader holds %s — waiting up to %ss (%s)",
                task_id, key, INGEST_LOCK_WAIT_S, _holder_of_table_lock(conn, key),
            )
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"refusing to load {key}: another ingest has held its writer lock for "
                f"more than {INGEST_LOCK_WAIT_S}s — {_holder_of_table_lock(conn, key)}. "
                "Two loaders on one raw table destroy each other; serialise the runs "
                "instead (AGENTS.md: 'one writer on the raw layer')."
            )
        time.sleep(INGEST_LOCK_POLL_S)


def _ensure_schema(conn, schema: str) -> None:
    """Create the schema if absent, serialised against concurrent creators.

    `CREATE SCHEMA IF NOT EXISTS` is NOT race-safe in PostgreSQL: the existence
    check runs before the namespace is locked, so two tasks that create the same
    schema at the same instant can both pass it and one then dies on
    pg_namespace_nspname_index. Every ingest task does this before it touches a
    table, and a schema like `raw_pos` has nine tasks under it, so at pool
    concurrency > 1 the race is the norm rather than an edge case. Two fresh
    loads on 2026-09-21 (t_7c88f2f9) each lost two tasks to it:

        duplicate key value violates unique constraint "pg_namespace_nspname_index"
        DETAIL:  Key (nspname)=(raw_inv) already exists.

    (inv_shrinkage_events + fulfillment_orders, then hr_locations +
    pricing_weekly_ads — all four green on their retry, i.e. a coin flip inside a
    run whose whole purpose is to be reproducible.)

    A transaction-scoped advisory lock per schema name makes the loser of the
    race wait for the winner and then find the schema already there. Both call
    sites go through here so the class stays fixed; callers commit.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (schema,))
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')


def _pk_cols(pk_col) -> list:
    """The primary-key columns of a table, from its registry entry.

    `pk_col` is a string for every table that has a surrogate key. It is a TUPLE
    for the one table whose source key is composite: `inv.sku_demand_daily` is
    keyed `(location_id, product_id, demand_date)` in the generator's schema.sql
    and the API route serves no surrogate to stand in for it.

    Supporting a tuple here rather than inlining a second loader is deliberate.
    The failure a single-column stand-in would cause is silent and expensive: name
    one of the three columns as the key and `ON CONFLICT (x)` makes every row of
    a store-SKU-day UPDATE the row of whichever row landed first for it, so the
    table keeps one row per key column and the day/other-column distinctions are
    lost with no error anywhere. Nothing downstream would notice — the model
    still builds, the row count is plausible — until a stock-cover number is
    wrong for reasons no test names.
    """
    if isinstance(pk_col, str):
        return [pk_col]
    if isinstance(pk_col, (tuple, list)) and pk_col:
        return list(pk_col)
    raise ValueError(f"pk_col must be a column name or a non-empty tuple of names, got {pk_col!r}")


def _row_key(row: dict, pk_col) -> str:
    """One row's primary key as a single string, for the landed-row reconciliation.

    The reconciliation counts DISTINCT keys, because an unstable page order
    returns duplicates in place of the rows it skipped (`_fetch_pages`). For a
    composite key the components are joined with a separator that cannot occur
    inside a UUID or a `YYYY-MM-DD` date, so two different keys cannot collide
    into one — `|U+241F` is deliberate: a collision here would show up as "the
    API advertised N rows, N distinct keys landed" while the table is missing
    rows, which is precisely the silent-loss shape this check exists to catch.
    """
    keys = _pk_cols(pk_col)
    if len(keys) == 1:
        return str(row.get(keys[0]))
    return "\u241f".join(str(row.get(k)) for k in keys)


def _ensure_table(conn, schema: str, table: str, pk_col, sample_row: dict) -> None:
    """Create schema and table from a sample API row if they don't exist."""
    cols = [c for c in sample_row.keys() if not c.startswith("_sdc")]
    col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
    keys = _pk_cols(pk_col)
    key_sql = ", ".join(f'"{c}"' for c in keys)
    _ensure_schema(conn, schema)
    with conn.cursor() as cur:
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (
                {col_defs},
                "_sdc_extracted_at" TEXT,
                "_sdc_batched_at"   TEXT,
                "_sdc_deleted_at"   TEXT,
                PRIMARY KEY ({key_sql})
            )
        """)
    conn.commit()


def _upsert_rows(conn, schema: str, table: str, rows: list,
                 pk_col, raw_cols: list, extracted_at: str) -> int:
    """Upsert rows into raw table; sets _sdc metadata columns. Returns count."""
    if not rows:
        return 0

    # Only insert columns present in both the raw table schema and the API response.
    # (After _detect_schema_drift ran on the first page, a drop here means the API
    # grew a column mid-pagination — log it loudly instead of swallowing it.)
    api_keys = set()
    for row in rows[:50]:
        api_keys.update(k for k in row.keys() if not k.startswith("_sdc"))
    insert_cols = [c for c in raw_cols if c in api_keys]
    dropped_cols = sorted(api_keys - set(raw_cols))
    if dropped_cols:
        log.warning(
            "  %s.%s: %d API column(s) not in raw table (dropped this page): %s",
            schema, table, len(dropped_cols), ", ".join(dropped_cols),
        )
    all_cols = insert_cols + ["_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"]

    key_cols = _pk_cols(pk_col)
    key_set = set(key_cols)
    col_sql = ", ".join(f'"{c}"' for c in all_cols)
    val_sql = ", ".join(["%s"] * len(all_cols))
    upd_sql = ", ".join(
        f'"{c}" = EXCLUDED."{c}"'
        for c in all_cols
        if c not in key_set
    )
    key_sql = ", ".join(f'"{c}"' for c in key_cols)
    sql = (
        f'INSERT INTO "{schema}"."{table}" ({col_sql}) VALUES ({val_sql}) '
        f'ON CONFLICT ({key_sql}) DO UPDATE SET {upd_sql}'
    )

    records = [
        [_coerce(row.get(c)) for c in insert_cols] + [extracted_at, extracted_at, None]
        for row in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, records, page_size=500)
    conn.commit()
    return len(records)


# ---------------------------------------------------------------------------
# The reach guard — what a backdating watermark cannot take is measured
# ---------------------------------------------------------------------------

def _source_conn():
    """A read-only connection to the source's own tables (VERISIM_DB).

    The API is the load path. This is for the question the API cannot answer:
    whether a row exists in the source that no window this load reads can carry
    (the reach guard below). It is the same address the post-ingest invariant
    reads, for the same reason — a count has to come from the relation, not from
    an endpoint that may filter.
    """
    conn = psycopg2.connect(**VERISIM_DB)
    conn.set_session(readonly=True)
    return conn


def _stranded_rows(candidates: list, present: set) -> list:
    """Pure half of the reach guard: the candidate rows raw holds no copy of.

    `candidates` are (watermark, insert clock, primary key) tuples read from the
    source below the reach, newest first; `present` is the set of primary keys raw
    holds among the same slice. The difference is the loss, which is why the guard
    can name it rather than only count it — the house rule for a data-integrity
    finding is the offending keys, and the first live run of this check proved the
    point: with the reach deliberately set to a day, the counts said "2 short" while
    the row list (then "the newest below the reach") named two rows that were NOT
    the missing ones.

    Append-only is the property that makes a shortfall a loss rather than a source
    mutation, and it is a property of this relation, not a hope: the generator only
    ever INSERTs into `timeclock.events` and neither the API nor the model deletes
    from it — measured on dev 106 (2026-09-30) against the live loss: 11008 source
    ids vs 11006 raw ids, and **0** raw-only keys.

    Kept separate from the querying so the rule is unit-testable (see
    dags/tests/test_incremental_watermarks.py section 7).
    """
    return [c for c in candidates if c[2] not in present]


def _assert_no_stranded_rows(task_id: str, source_relation: str, insert_clock: str,
                             conn, raw_schema: str, raw_table: str, pk_col,
                             watermark_col: str, window_start: str,
                             window_end: str,
                             window_clock: tuple | None = None,
                             retention_floor=None) -> None:
    """Fail the load when a source row sits below the reach it just read.

    A registered table's window is `[watermark - N days, now]`
    (INCREMENTAL_LOOKBACK_DAYS). A source row below that start is not in this
    window, and it is not in any later one either — the watermark only moves
    forward — so such a row can only ever be repaired by hand. That is the one
    hole the reach leaves, and it is exactly the hole the reach cannot measure
    for itself: the run reconciliation only knows the *requested window's*
    advertised total (a row that never entered a window was never advertised),
    and `verify_raw_vs_source` fails on excess only.

    So it is measured here, against the source's own table:

      * how many source rows sit below the reach and were already written when
        this run's reads ended (`<window clock> < window_start` and
        `<insert_clock> < window_end`). The window clock is the one the reach was
        subtracted on — a column of the relation, or a correlated lookup of the
        parent's when the relation has none (REACH_WINDOW_CLOCKS);
      * how many raw rows sit below the reach;
      * and, over the newest `STRANDED_REPORT_MAX` of those source rows, which
        primary keys raw does not hold.

    The insert-clock bound is what keeps a LIVE source from false-alarming: a row
    the source writes while this load is running belongs to the next run, whose
    window starts one watermark further on and whose reach still covers it.

    The load fails when either measure disagrees — the count is the complete test
    under append-only, the key set is what names the loss (and catches a source
    that mutates rows, where the counts alone can be fooled).

    This is the assertion the card asked for in place of a pairing invariant —
    and the reason it is not a pairing one: pairing cannot see this loss at all.
    The live case was a MATCHED clock_in/clock_out pair (dev 106, 2026-09-27,
    written 18:16:35 stamped 00:25/01:04), so `assert_timeclock_pairs` passed in
    both layers while raw was two rows short of the source. The unit a loss shows
    up in is a row, so the check counts rows.
    """
    # The clock to compare against `window_start` is the one the reach was
    # SUBTRACTED on, which is the watermark column only when the route's window is
    # cut there (`window_clock`, REACH_WINDOW_CLOCKS). Passing the watermark column
    # unconditionally is the bug this argument exists to close: on the three vendor
    # inventory feeds it asked "is the source older than a year" instead of "is this
    # row's business date below the reach", and answered `ok` either way
    # (t_bfe3692b). Those three no longer register a reach at all — their routes
    # gained the insert-clock window in t_70051ceb — so every registration today
    # passes a clock equal to its watermark; the argument stays because the shape
    # recurs and this is the tested implementation of it.
    #
    # That clock is a TIMESTAMPTZ on timeclock.events and stockout_events but a
    # DATE on sku_demand_daily (`demand_date`), and comparing a DATE against
    # `%s::timestamptz` is a Postgres error rather than a comparison. Cast both
    # sides to timestamptz on the way into the comparison instead, which is
    # correct for both: a DATE at midnight cast to timestamptz is still that day,
    # and the reach is measured in days anyway.
    # `(source expression, raw column)`: the expression is what the SOURCE is
    # compared on (it may be a correlated lookup when the relation has no such
    # column), the raw column is what the EDW table carries from the payload.
    #
    # THE BAND THIS GUARDS IS [retention floor, window_start) — not `everything
    # below the window`. Rows below the retention floor are not a loss: retention
    # DELETED them on purpose, and the reach is now clamped to the floor precisely
    # so the loader cannot put them back (t_dcc91646). Counting them would make
    # every load of a floored table fail for the policy working — measured on
    # test/107, where raw held nothing older than the 30-day cutoff while the
    # source still held 14 days of it. The teeth stay: a row between the floor and
    # the window start is one the reach SHOULD have covered and did not.
    source_clock, raw_clock = window_clock or (watermark_col, watermark_col)
    wm = f"({source_clock})::timestamptz"
    floor = retention_floor if retention_floor is not None else _retention_floor()
    floor_iso = floor.isoformat() if isinstance(floor, datetime) else str(floor)
    src = _source_conn()
    try:
        with src.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM {source_relation} "
                f"WHERE {wm} < %s::timestamptz "
                f"  AND {wm} >= %s::timestamptz "
                f"  AND {insert_clock} < %s::timestamptz",
                [window_start, floor_iso, window_end],
            )
            source_below = cur.fetchone()[0]
            if not source_below:
                # The steady state for a source younger than the reach: nothing
                # sits below it at all, so there is nothing to compare or name.
                log.info("[%s] reach guard ok — no %s row between the retention "
                         "floor %s and the window start %s", task_id, source_relation,
                         floor_iso, window_start)
                return
            # One key expression for the source row and for the raw row, so the
            # two sides are joined on the same thing. Composite keys are joined
            # with the same separator `_row_key` uses, so the guard names a loss
            # with a key an operator can paste into a WHERE clause.
            key_expr = " || '\u241f' || ".join(
                f"{c}::text" for c in _pk_cols(pk_col))
            cur.execute(
                f"SELECT {wm}::text, {insert_clock}::text, {key_expr} "
                f"FROM {source_relation} "
                f"WHERE {wm} < %s::timestamptz "
                f"  AND {wm} >= %s::timestamptz "
                f"  AND {insert_clock} < %s::timestamptz "
                f"ORDER BY {wm} DESC LIMIT %s",
                [window_start, floor_iso, window_end, STRANDED_REPORT_MAX],
            )
            candidates = cur.fetchall()
    finally:
        src.close()

    # The same key expression the source side selected, applied to raw — the two
    # sides have to be built from the SAME expression or the comparison is between
    # two different strings and `present` is empty for every candidate, which the
    # guard would then report as the source being short on a table that is fine.
    raw_key_expr = " || '\u241f' || ".join(f'"{c}"::text' for c in _pk_cols(pk_col))
    with conn.cursor() as cur:
        cur.execute(
            f'SELECT COUNT(*) FROM "{raw_schema}"."{raw_table}" '
            f'WHERE ("{raw_clock}"::timestamptz) < %s::timestamptz '
            f'  AND ("{raw_clock}"::timestamptz) >= %s::timestamptz',
            [window_start, floor_iso],
        )
        raw_below = cur.fetchone()[0]
        cur.execute(
            f'SELECT {raw_key_expr} FROM "{raw_schema}"."{raw_table}" '
            f'WHERE {raw_key_expr} = ANY(%s)',
            [[c[2] for c in candidates]],
        )
        present = {r[0] for r in cur.fetchall()}

    missing = _stranded_rows(candidates, present)
    shortfall = max(0, source_below - raw_below)
    if not missing and not shortfall:
        log.info("[%s] reach guard ok — %d row(s) between the retention floor %s and "
                 "the window start %s, all present in raw", task_id, source_below,
                 floor_iso, window_start)
        return

    key_names = "/".join(_pk_cols(pk_col))
    detail = "; ".join(f"{key_names}={key} at {mark} (written {clock})"
                       for mark, clock, key in missing[:5])
    raise RuntimeError(
        f"[{task_id}] the source is {shortfall} row(s) SHORT of raw below this "
        f"load's reach ({len(missing)} of the newest {len(candidates)} missing): "
        f"{source_relation} holds {source_below} row(s) with "
        f"{raw_clock} < {window_start} and >= the retention floor {floor_iso} "
        f"already written when this run's reads ended ({window_end}), and "
        f"{raw_schema}.{raw_table} holds {raw_below} "
        f"in that band. The reach is "
        f"{INCREMENTAL_LOOKBACK_DAYS.get(task_id)} day(s) "
        f"(INCREMENTAL_LOOKBACK_DAYS) and the watermark only moves forward, so no "
        f"later run will fetch them either. Missing row(s): "
        f"{detail or 'beyond the newest ' + str(STRANDED_REPORT_MAX) + ' — widen '
                 'the report cap to name them'}. "
        f"Remedy: widen the reach for this table (or move it onto its route's "
        f"insert clock), then re-read the day(s) — airflow/README.md → "
        f"\"Forcing a full reload\", or e2e-testing/repair-timeclock-break-pairs.sh "
        f"for a timeclock day."
    )


# ---------------------------------------------------------------------------
# As-of gap repair — the tail the snapshot bound excluded
# ---------------------------------------------------------------------------

def _load_gap_window(route: str, start: str, end: str, conn, why: str) -> int:
    """Fetch one already-bounded window of `route` and upsert it.

    Used only by `_repair_as_of_gap`, so it is deliberately narrow: the window is
    given, the table must already exist (the main load of the same route created
    it), and the returned count is what landed in raw, not what was fetched. It
    shares the loader's own primitives — `_effective_limit`, `_fetch_all`,
    `_detect_schema_drift`, `_upsert_rows` — so a repair cannot drift into a
    second, differently-behaved load path.
    """
    (_tid, path, schema, table, pk_col,
     _strategy, _clock, start_param, end_param) = _route_config[route]
    params = {start_param: _fmt_param(start, start_param),
              end_param: _fmt_param(end, end_param)}
    raw_cols = _raw_columns(conn, schema, table)
    if not raw_cols:
        raise RuntimeError(
            f"[{route}] gap repair refused: {schema}.{table} does not exist, so "
            f"there is no main load for the {why} window to extend. The repair "
            "runs after the load of the same route — a missing table here means "
            "the main load never created it."
        )
    limit = _effective_limit(path, params)
    expected = _probe_window(path, params)
    written = 0
    for page in _fetch_all(path, params, start_param, end_param, single_limit=limit):
        raw_cols = _detect_schema_drift(
            conn, schema, table, list(page[0].keys()), raw_cols, route)
        written += _upsert_rows(conn, schema, table, page, pk_col, raw_cols,
                                datetime.now(timezone.utc).isoformat())
    log.info("[%s] gap repair: %s%s..%s (%s) — %d row(s) landed, %s advertised",
             route, path, params[start_param], params[end_param], why,
             written, "nothing" if expected is None else str(expected))
    return written


def _assert_cut_is_an_instant(task_id: str, provider: str, raw_cut: str,
                              parsed: datetime) -> None:
    """Refuse a read cut that cannot be one: a bound wearing a cut's clothes.

    A cut is the INSTANT a route's reads provably ended at (see the `cut` return
    at the end of `ingest_table` and the `cut_from` contract above). Nothing can
    have been read in the future, so a cut later than this worker's clock is a
    window BOUND being advertised as if it were an instant — the failure this
    check exists for is a DAG-param reload: `{"start_dt": "2000-01-01T00:00:00",
    "end_dt": "2100-01-01T00:00:00"}` used to hand `2100-01-01` on as the
    events route's cut, the parent took it as its as-of upper bound, and its
    window then had no bound at all, so an order that completed between the two
    reads landed `completed` with its terminal event one run behind (t_53815d68:
    4 rows on the card's CT107 run, 16 on this fix's baseline reload — the count
    is the length of that run's read gap, not a constant).

    The param branch below is what makes this unreachable; this is the second
    lock, and it fails the task loudly rather than letting a consumer use a
    bound that says nothing about what was read. The slack admits the ordinary
    same-second case (two tasks on one worker) and nothing wider.
    """
    if parsed <= datetime.now(timezone.utc) + CUT_FUTURE_SLACK:
        return
    raise RuntimeError(
        f"[{task_id}] {provider} returned a read cut of {raw_cut}, which is in "
        f"the future — a cut is the instant that route's reads ended at, and "
        f"nothing was read at {raw_cut}. This is a window BOUND advertised as a "
        f"cut (a DAG-param window end is a coverage bound, not an instant: see "
        f"the param branch of ingest_table). Refusing to load: a bound of "
        f"{raw_cut} is no bound at all, and an as-of route using it loads state "
        f"the child's snapshot cannot explain."
    )


def _repair_as_of_gap(task_id: str, as_of: dict, read_cut: str | None, conn) -> dict:
    """Load what the as-of bound excluded, in the order that makes it consistent.

    The bound `[MAX(<state clock>), the child's read instant]` is an exclusion on
    a clock that keeps moving, so the parent load can omit a row its children
    already reference (see AS_OF_CHILD_KEYS). Two things are needed, in this
    order:

      1. **The parent, with no upper bound at all.** Any bound here re-creates
         the same exclusion one instant later, so the window is
         `[read_cut, ∞)` on the state clock: every row whose state has moved
         since the snapshot is in it, which is precisely the set the children's
         rows can reference. Using `<now>` as the end would leave a row that
         ticks between that instant and the fetch excluded-but-referenced again.
      2. **The child that shares the state clock, bounded by an instant captured
         AFTER (1).** The generator writes a status change and the event that
         explains it in one transaction (`updated_at == MAX(order_events.
         created_at)` per order), so an order loaded in (1) as 'completed' has
         its terminal event below this instant and the row lands with it. The
         bound is an insert clock, so a row above it is DELAYED to the next run
         (immutable clock, above the next watermark) rather than lost.

    Note what this does to the route's coverage: after the repair raw holds
    states NEWER than the snapshot instant. That is the trade this design picks —
    a foreign key that resolves, paid for by one order's state being a few seconds
    ahead of its neighbours' — and the alternative (a bound that is honoured
    exactly) is the dangling child this repair exists to remove. `assert_online_
    orders_reconcile` stays satisfied because (2) follows (1); that pairing, not
    the bound alone, is what makes it true.
    """
    if not read_cut:
        raise RuntimeError(
            f"[{task_id}] as-of gap repair has no snapshot instant to start from"
        )
    state_clock = as_of["state_clock"]
    child_route = as_of["bounded_by"]

    # What the bound actually cost, measured before the tail is loaded — every
    # child row counted here is a row this run would otherwise ship dangling.
    # It is a log line, not a decision: the repair runs either way (a stale
    # dangling row from an earlier run is healed by the same pass).
    orphans_before = _as_of_orphan_counts(task_id, conn)
    if orphans_before:
        log.warning(
            "[%s] the as-of instant %s left %d child row(s) naming a parent this "
            "load excluded (%s) — loading the tail", task_id, read_cut,
            sum(v[0] for v in orphans_before.values()),
            ", ".join(f"{c}:{v[0]}" for c, v in sorted(orphans_before.items())),
        )

    parents = _load_gap_window(
        task_id, read_cut, WINDOW_FAR_FUTURE, conn,
        f"{state_clock} past the snapshot instant {read_cut}")

    # Captured AFTER the parent read: everything (1) loaded has its state change
    # at or below the parent read, and therefore its event below this bound.
    child_end = datetime.now(timezone.utc).isoformat()
    children = _load_gap_window(
        child_route, read_cut, child_end, conn,
        f"written after the instant its parent state was read at {read_cut}")

    return {"parents": parents, "children": children, "child_route": child_route,
            "orphans_before": orphans_before}


def _as_of_orphan_counts(task_id: str, conn) -> dict:
    """Every child row of an as-of route that names a parent raw does not hold.

    Returns `{child route: (rows, fk column, min key, max key)}`, empty when the
    load is consistent. One query per declared edge (see AS_OF_CHILD_KEYS), and a
    child relation absent from this slot is skipped with a log line rather than
    treated as a failure — the degrade rule (t_d46546ec) makes an absent relation a
    classified condition, and staging models degrade for exactly those. It cannot
    hide a broken edge here: an absent child table has no rows to orphan.

    Two callers, deliberately: `_repair_as_of_gap` logs the count BEFORE it loads
    the excluded tail (so the log says how much the bound actually cost, rather
    than implying zero), and `_assert_as_of_children_resolve` fails the load when
    it is still non-zero afterwards.
    """
    parent = _route_config[task_id]
    p_schema, p_table, p_pk = parent[2], parent[3], parent[4]
    missing = {}
    for child_route, fk_col in AS_OF_CHILD_KEYS.get(task_id, ()):
        child = _route_config[child_route]
        c_schema, c_table = child[2], child[3]
        if not _raw_columns(conn, c_schema, c_table):
            log.info("[%s] as-of FK guard: %s.%s is absent on this slot, nothing "
                     "to resolve", task_id, c_schema, c_table)
            continue
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT count(*), min("{fk_col}"), max("{fk_col}") '
                f'FROM "{c_schema}"."{c_table}" '
                f'WHERE "{fk_col}" IS NOT NULL AND "{fk_col}" NOT IN '
                f'(SELECT "{p_pk}" FROM "{p_schema}"."{p_table}")'
            )
            n, lo, hi = cur.fetchone()
        if n:
            missing[child_route] = (n, fk_col, lo, hi)
    return missing


def _assert_as_of_children_resolve(task_id: str, conn) -> None:
    """Fail the load when a child of an as-of route names a parent raw lacks.

    The repair above is a claim; this is the measurement of it, in the same shape
    as `_assert_no_stranded_rows`: the number is what fails the task, the keys are
    what names the loss. It is the assertion that would have caught the CT107
    defect on the run that created it (17 child rows, one order, exit 0).
    """
    missing = _as_of_orphan_counts(task_id, conn)
    if missing:
        parent = _route_config[task_id]
        p_schema, p_table = parent[2], parent[3]
        detail = "; ".join(
            f"{c} holds {n} row(s) whose {fk} is not in "
            f"{p_schema}.{p_table} (e.g. {lo}{'…' + str(hi) if hi != lo else ''})"
            for c, (n, fk, lo, hi) in sorted(missing.items())
        )
        raise RuntimeError(
            f"[{task_id}] {sum(v[0] for v in missing.values())} child row(s) name "
            f"a parent this load did not land: {detail}. The as-of bound excludes "
            "every row whose state clock moved after the children's read instant, "
            "so the repair in `_repair_as_of_gap` has to load that tail; a "
            "shortfall here means it did not (or that a child route read further "
            "than the repair covered). Refusing to report a load with dangling "
            "foreign keys as success — the staging `relationships` tests would "
            "fail on this data. NOTE: a child row OLDER than the retention floor "
            f"({_retention_floor_days()} days, `{RETENTION_DAYS_VARIABLE}`) cannot "
            "be explained this way — no read goes below that floor — so a key in "
            "that generation is either a pre-floor row or a defect in the floor "
            "itself (t_dcc91646)."
        )
    log.info("[%s] as-of FK guard ok — every child row resolves to a loaded "
             "parent", task_id)


def _span_label(span: timedelta) -> str:
    """A span the way an operator reads it in a log line: `24 h`, `90 min`."""
    minutes = int(round(span.total_seconds() / 60))
    if minutes % 60 == 0:
        return f"{minutes // 60} h"
    return f"{minutes} min"


def _assert_row_clock_order(task_id: str, conn, raw_schema: str,
                            raw_table: str) -> None:
    """Fail the load when a registered clock pair is out of order in raw.

    Reads `RAW_ROW_CLOCK_ORDER` for this route and measures, in the relation the
    load just wrote, both edges of the band the pair declares: every row whose
    `later` clock precedes its `earlier` one, and — when the pair carries a span
    — every row whose `later` clock is more than that span after its `earlier`
    one. Both columns are cast on the operand, because the raw landzone is all
    TEXT and a text comparison of ISO timestamps would be a different (and
    mostly coincidentally right) test. The ceiling side is a STRICT `>` against
    `earlier + span`, since the source's repair clamps a jumped completion to
    exactly that instant.

    Same reporting shape as `_assert_no_stranded_rows` and
    `_assert_as_of_children_resolve`: the count is the complete test, the keys
    are what names the loss, and a relation that carries neither column is
    logged and skipped rather than raising UndefinedColumn — absence is a
    classified condition on this slot (the degrade rule), and an absent column
    pair has no rows to violate.

    Unmeasurable is NOT passed: if the probe itself fails (a value the cast
    cannot parse, a lock timeout), the connection is rolled back and the load
    raises. "I could not check" must never read as "the clock is fine".
    """
    pairs = RAW_ROW_CLOCK_ORDER.get(task_id, ())
    if not pairs:
        return
    cols = set(_raw_columns(conn, raw_schema, raw_table))
    pk_cols = _pk_cols(_route_config[task_id][4])
    for later, earlier, span in pairs:
        if later not in cols or earlier not in cols:
            log.info(
                "[%s] row-clock guard: %s.%s carries no %s/%s pair on this "
                "slot — nothing to check (%d columns)",
                task_id, raw_schema, raw_table, later, earlier, len(cols))
            continue
        # The raw layer's NULL is the empty string, and a NULL comparison would
        # silently drop the row: exclude blanks explicitly, on both sides.
        blank = f'"{later}" <> \'\' AND "{earlier}" <> \'\''
        # One entry per edge of the band: (label, predicate, params,
        # worst_is_min, advice). `worst_is_min` is which extreme of
        # `later - earlier` the reader would call the worst — the most negative
        # gap for the floor, the largest overshoot for the ceiling.
        checks: list[tuple[str, str, list | None, bool, str]] = [(
            f"{later} BEFORE {earlier}",
            f'{blank} AND "{later}"::timestamptz < "{earlier}"::timestamptz',
            None,
            True,
            "A completion clock cannot precede the thing it completes, and "
            "every duration/SLA metric on this table reads it as a negative. "
            "The source enforces this (online_orders_completed_after_placed, "
            "verisim t_c9ea180f) and raw carries no constraint of its own, so "
            "this is either a source that regressed or raw rows the source "
            "repaired past the ingest watermark — re-read the affected orders "
            "with the DAG's start_dt param (a wide window) once the source is "
            "fixed. Refusing to load rows that make `avg(completed_dt - "
            "placed_dt)` negative.",
        )]
        if span is not None:
            # STRICT `>`: the source's repair clamps a jumped completion to
            # exactly `placed_dt + span`, so `>=` would flag the repair itself.
            checks.append((
                f"{later} MORE THAN {_span_label(span)} AFTER {earlier}",
                f'{blank} AND "{later}"::timestamptz > "{earlier}"::timestamptz '
                f'+ %s',
                [span],
                False,
                "A completion clock cannot land outside the order's own "
                "lifecycle window, and every duration/SLA metric on this table "
                "reads the excess as a delivery that took days. The source "
                "guarantees the band now (online.max_fulfillment_hours, verisim "
                "t_e1278564) and its boot migration 006_online_order_ceiling.sql "
                "repaired the rows earlier images wrote, so this is either a "
                "regressed source or a slot still running an image older than "
                "that migration — check `docker exec verisim-grocery ls "
                "/app/migrations` for 006_ and re-read the affected orders with "
                "the DAG's start_dt param once the slot is current. Refusing to "
                "load completions outside the lifecycle window.",
            ))
        for label, predicate, params, worst_is_min, advice in checks:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f'SELECT COUNT(*), '
                        f'       MIN("{later}"::timestamptz - "{earlier}"::timestamptz), '
                        f'       MAX("{later}"::timestamptz - "{earlier}"::timestamptz) '
                        f'FROM "{raw_schema}"."{raw_table}" WHERE {predicate}',
                        params,
                    )
                    n, lo, hi = cur.fetchone()
                    worst, least = (lo, hi) if worst_is_min else (hi, lo)
                    keys = []
                    if n:
                        key_expr = ", ".join(f'"{c}"' for c in pk_cols)
                        cur.execute(
                            f'SELECT {key_expr}, "{later}", "{earlier}" '
                            f'FROM "{raw_schema}"."{raw_table}" '
                            f'WHERE {predicate} '
                            f'ORDER BY ("{later}"::timestamptz - '
                            f'"{earlier}"::timestamptz) '
                            f'{"ASC" if worst_is_min else "DESC"}, {key_expr} '
                            f'LIMIT %s',
                            list(params or []) + [min(STRANDED_REPORT_MAX, 50)],
                        )
                        keys = [
                            "/".join(str(v) for v in row[:len(pk_cols)])
                            + f" ({row[len(pk_cols)]} < {row[len(pk_cols) + 1]})"
                            for row in cur.fetchall()
                        ]
            except psycopg2.Error as exc:
                # A failed statement aborts the transaction; clear it before
                # raising so the error an operator reads is this one, not the
                # next one.
                conn.rollback()
                raise RuntimeError(
                    f"[{task_id}] row-clock guard could not measure "
                    f"{raw_schema}.{raw_table} ({label}): {exc}. "
                    "Refusing to report the load as success with the invariant "
                    "unmeasured."
                ) from exc

            if not n:
                log.info("[%s] row-clock guard ok — no row in %s.%s has %s",
                         task_id, raw_schema, raw_table, label.lower())
                continue
            listed = "; ".join(keys)
            more = "" if n <= len(keys) else f" (+{n - len(keys)} more)"
            raise RuntimeError(
                f"[{task_id}] {n} row(s) in {raw_schema}.{raw_table} have "
                f"{label} (worst {worst}, least-bad {least}): {listed}{more}. "
                f"{advice}"
            )


# ---------------------------------------------------------------------------
# Naming a shortfall — what the refusal owes the next reader (t_4fd1809a)
# ---------------------------------------------------------------------------
SHORTFALL_KEY_REPORT_MAX = 20      # keys named in the log, in order of clock
SHORTFALL_BUCKET_REPORT_MAX = 8    # minute buckets drawn from the missing keys
SHORTFALL_BUCKET_SCAN_MAX = 100_000  # missing keys bucketed, at most
SHORTFALL_SCAN_MAX = 500_000       # source rows read to name the loss, at most


def _source_keys_missing(task_id: str, relation: str, pk_col, clock_col: str,
                         params: dict, start_key: str, end_key: str,
                         seen_pks: set, scan_max: int = SHORTFALL_SCAN_MAX) -> dict:
    """Name the source rows in the requested window that the load never reached.

    Reads the SOURCE relation with the SAME bound strings the route was given, so
    the footing is the route's: a naive bound means what the source's session
    timezone says it means here too. That is the whole point of the diagnostic —
    it reproduces the window the source SERVED, not the one this module's own
    arithmetic believed in, which on t_4fd1809a differed by five hours and 10 rows.

    Returns `{"count", "scanned", "truncated", "sample", "buckets"}`:
      * `count`     — missing keys found (before the sample cap),
      * `sample`    — up to SHORTFALL_KEY_REPORT_MAX `(clock, key)` pairs, oldest first,
      * `buckets`   — `(minute, count)` for the missing keys, busiest first, so the
                      seam is visible as a shape rather than re-derived by hand.
    Never raises: a diagnostic that fails must not mask the shortfall it explains.
    """
    key_expr = " || '\u241f' || ".join(f"({c})::text" for c in _pk_cols(pk_col))
    clock = f"({clock_col})::timestamptz"
    out = {"count": 0, "scanned": 0, "truncated": False, "sample": [], "buckets": [],
           "error": None}
    missing: list[tuple] = []
    minutes: list[str] = []
    try:
        src = _source_conn()
        try:
            with src.cursor(name="shortfall_scan") as cur:
                cur.itersize = 20_000
                cur.execute(
                    f"SELECT {clock}::text, {key_expr} FROM {relation} "
                    f"WHERE {clock} >= %s::timestamptz "
                    f"  AND {clock} <= %s::timestamptz",
                    [params[start_key], params[end_key]],
                )
                for clock_txt, key in cur:
                    out["scanned"] += 1
                    if out["scanned"] > scan_max:
                        out["truncated"] = True
                        break
                    if key in seen_pks:
                        continue
                    out["count"] += 1
                    if len(missing) < SHORTFALL_KEY_REPORT_MAX:
                        missing.append((clock_txt, key))
                    if len(minutes) < SHORTFALL_BUCKET_SCAN_MAX:
                        minutes.append(clock_txt[:16])
        finally:
            src.close()
    except Exception as exc:                                   # noqa: BLE001 - diagnostic
        out["error"] = f"{type(exc).__name__}: {exc}"
        return out
    out["sample"] = missing
    counts: dict[str, int] = {}
    for minute in minutes:
        counts[minute] = counts.get(minute, 0) + 1
    out["buckets"] = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[
        :SHORTFALL_BUCKET_REPORT_MAX]
    return out


def _explain_shortfall(task_id: str, api_path: str, params: dict, start_key: str,
                       end_key: str, advertised: int, landed: int,
                       ledger: list | None, relation: str | None = None,
                       pk_col=None, clock_col: str | None = None,
                       seen_pks: set | None = None) -> str:
    """One paragraph that says WHERE a load came up short, not just how much.

    The refusal used to carry three counts and leave the seam to be re-derived by
    hand; on t_4fd1809a that meant re-implementing the fetch to find out that the
    rows were not truncated out of a page but simply never asked for. So:

      * the leaf ledger decides TRUNCATION vs COVERAGE — a leaf that returned less
        than the route advertised for it is a page problem, and the leaves are
        named; if every leaf matched its advertised total, no page lost a row and
        the loss is in what the walk asked for;
      * the requested bounds are quoted with their FOOTING, because a naive bound
        is read in the source's session timezone while this module's arithmetic
        reads it as UTC — the discrepancy that produced this incident;
      * and, when a source clock is registered, the missing keys themselves are
        named (bounded) with the minute buckets they fall into.

    Returns the multi-line detail; the caller logs it and puts the first line in
    the exception so Airflow's UI stays readable.
    """
    lines = [
        f"[{task_id}] {api_path}: source advertised {advertised} rows for "
        f"{start_key}={params[start_key]!r}..{end_key}={params[end_key]!r}, "
        f"{landed} distinct keys were reached — short by {advertised - landed}."
    ]

    naive = [k for k, v in ((start_key, params[start_key]), (end_key, params[end_key]))
             if isinstance(v, str) and _is_naive_bound(v)]
    if naive:
        lines.append(
            f"  FOOTING: bound(s) {', '.join(naive)} carry NO UTC offset. The route "
            "reads such a bound in the source's own session timezone; this module's "
            "split arithmetic reads it as UTC. When the two disagree the walk covers "
            "less than the request, with nothing in the payload to show it.")

    if ledger:
        short = [e for e in ledger
                 if e["advertised"] is not None and e["rows"] < e["advertised"]]
        total_adv = sum(e["advertised"] for e in ledger if e["advertised"] is not None)
        total_rows = sum(e["rows"] for e in ledger)
        lines.append(
            f"  LEAVES: {len(ledger)} leaf window(s), {total_rows} row(s) returned "
            f"against {total_adv} advertised across the leaves that report a total "
            f"({advertised - total_adv:+d} vs the whole-window probe — the leaves "
            "asked for that much less than was requested).")
        if short:
            lines.append(
                f"  VERDICT: TRUNCATION — {len(short)} leaf window(s) returned fewer "
                "rows than the route advertised for that same window:")
            for e in short[:5]:
                lines.append(f"    {e['lo']}..{e['hi']}: advertised {e['advertised']}, "
                             f"got {e['rows']}")
        else:
            lines.append(
                "  VERDICT: COVERAGE — every leaf returned exactly what the route "
                "advertised for it, so no page was truncated: the rows are in a part "
                "of the requested window that no leaf ever asked for.")
            if ledger:
                last = ledger[-1]
                lines.append(
                    f"    the walk's last leaf ends at {last['hi']!r}; the requested "
                    f"window ends at {params[end_key]!r}")

    if relation and pk_col is not None and clock_col and seen_pks is not None:
        found = _source_keys_missing(task_id, relation, pk_col, clock_col,
                                     params, start_key, end_key, seen_pks)
        if found["error"]:
            lines.append(f"  KEYS: could not name them ({found['error']}).")
        elif not found["count"]:
            lines.append(
                f"  KEYS: the source holds no key in this window that raw does not "
                f"({found['scanned']} source row(s) compared) — the source moved "
                "between the read and this check.")
        else:
            note = " (scan capped)" if found["truncated"] else ""
            lines.append(
                f"  KEYS: {found['count']} source row(s) in the window were never "
                f"reached{note}; first {min(len(found['sample']), 5)}:")
            for clock_txt, key in found["sample"][:5]:
                lines.append(f"    {key}  ({clock_col}={clock_txt})")
            if found["buckets"]:
                lines.append("  BUCKETS (minute, missing rows): " + ", ".join(
                    f"{minute}={n}" for minute, n in found["buckets"]))
    return "\n".join(lines)


def _is_naive_bound(val: str) -> bool:
    """Does this bound carry no UTC offset (so the source reads it locally)?"""
    try:
        parsed, date_only = _parse_window(val)
    except (TypeError, ValueError):
        return False
    return not date_only and parsed.tzinfo is None


# ---------------------------------------------------------------------------
# Core callable — one PythonOperator per table calls this
# ---------------------------------------------------------------------------

def ingest_table(
    task_id: str,
    api_path: str,
    raw_schema: str,
    raw_table: str,
    pk_col: str,
    strategy: str,
    watermark_col,
    api_start_param,
    api_end_param,
    cut_from=(),
    **context,
) -> dict:
    params_conf = context.get("params") or {}
    now_iso = datetime.now(timezone.utc).isoformat()

    # This table's reach-back registration (INCREMENTAL_LOOKBACK_DAYS), read once
    # here so the post-load reach guard can see it whatever branch the window
    # computation below takes.
    lookback_days = INCREMENTAL_LOOKBACK_DAYS.get(task_id)

    # The run's read cut. A referencing route reads before the route it
    # references (REFERENCING_ROUTES in the DAG body), so the referenced route's
    # window has to END where its referencing routes' reads ended — not at its own
    # task start, which is a scheduling gap later than them. Both invariants the
    # online pair is judged on need the two routes to share one instant:
    #   * an event that was read must find its parent order loaded → the parent's
    #     coverage has to REACH the child's read end;
    #   * a completed order that was loaded must find its final event loaded →
    #     the parent's coverage must NOT PASS the child's read end.
    # Read in that order and the gap between them is the whole defect; read in
    # this one and it is the last thing that is left of it. `cut_from` names the
    # tasks that reference this route; each returns the instant its own read
    # ended, and this route's window ends at the LATEST of them — a referenced
    # route reads at least as far as everything that references it, which is what
    # the foreign keys need (an event's parent is loaded because the parent read
    # past the events read; the earliest child's end would leave the events route
    # reading past the orders window, measured: 29 orphans on the dev slot). A
    # route nothing references keeps its own task start (the previous behaviour),
    # and a `full` route ignores the cut: it reads the whole table, so it already
    # covers any cut its children can report.
    #
    # An AS_OF_ROUTES route is stricter: it does not take the LATEST of its
    # children's cuts but the cut of the one that shares its clock
    # (`bounded_by`), because its window is anchored on a STATE clock and the
    # bound has to be the instant the child's window ended at, not a sibling's
    # later start. See AS_OF_ROUTES.
    as_of = AS_OF_ROUTES.get(task_id)
    instant = SNAPSHOT_BOUND_ROUTES.get(task_id)
    if as_of and as_of["bounded_by"] not in cut_from:
        # A wiring error, not a data condition: the route would be read as a
        # state snapshot with no snapshot boundary — the residual AS_OF_ROUTES
        # exists to close — and every later run would inherit whatever it loaded.
        raise RuntimeError(
            f"[{task_id}] is declared as-of ({as_of['state_clock']}) but "
            f"{as_of['bounded_by']} is not one of its cut providers "
            f"(cut_from={list(cut_from) or 'none'}), so its window end would fall "
            "back to this task's own start. Refusing to load: fix the "
            "AS_OF_ROUTES/REFERENCING_ROUTES wiring in the DAG body."
        )
    if instant and instant not in cut_from:
        # Same class of wiring error: this route has to end at another route's
        # read instant (the FK cluster is judged there), and its own task start
        # is a later instant the routes it must agree with cannot see.
        raise RuntimeError(
            f"[{task_id}] is declared snapshot-bound to {instant} but "
            f"{instant} is not one of its cut providers "
            f"(cut_from={list(cut_from) or 'none'}), so its window end would fall "
            "back to this task's own start. Refusing to load: fix the "
            "SNAPSHOT_BOUND_ROUTES wiring in the DAG body."
        )
    read_cut = None
    if cut_from:
        # `cut_from` names routes the way TABLE_CONFIGS and REFERENCING_ROUTES do,
        # but XCom is keyed on the rendered task_id — TaskGroup namespacing
        # prefixes it (`ingest_online.online_order_events`). Resolve against the
        # DAG's own tasks so a rename cannot silently degrade to the fallback.
        by_route = {t.task_id.rsplit(".", 1)[-1]: t.task_id
                    for t in context["dag"].tasks}
        unknown = sorted(set(cut_from) - set(by_route))
        if unknown:
            log.warning("[%s] cut_from names task(s) this DAG does not have: %s",
                        task_id, ", ".join(unknown))
        named = [(name, by_route[name]) for name in cut_from if name in by_route]
        pulled = context["ti"].xcom_pull(task_ids=[t for _, t in named]) if named else None
        if not isinstance(pulled, list):
            pulled = [pulled] if named else []
        cuts = {}
        for (name, _task_id), value in zip(named, pulled):
            raw_cut = value.get("cut") if isinstance(value, dict) else None
            if not raw_cut:
                continue
            try:
                parsed = datetime.fromisoformat(raw_cut)
            except (TypeError, ValueError):
                log.warning("[%s] unparseable read cut %r from a referencing task",
                            task_id, raw_cut)
                continue
            cuts[name] = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc),
                          raw_cut)
            # A cut is an instant, so one in the future is a bound mislabelled
            # as a cut — refuse it here, before any consumer can use it as a
            # window end. See `_assert_cut_is_an_instant`.
            _assert_cut_is_an_instant(task_id, name, raw_cut, cuts[name][0])
        if as_of:
            # An as-of route's bound is not a choice between its children: it is
            # the window end of the one that shares its clock. Without it the load
            # would be a state read with no snapshot boundary — the residual
            # AS_OF_ROUTES exists to close — so it refuses rather than falling
            # back to its own task start.
            provider = as_of["bounded_by"]
            if provider not in cuts:
                raise RuntimeError(
                    f"[{task_id}] is declared as-of ({as_of['state_clock']}) but "
                    f"{provider} returned no read cut, so its window end would fall "
                    f"back to this task's own start and the state it loads need not "
                    f"match {provider}'s snapshot. Refusing to load: fix the "
                    "AS_OF_ROUTES/REFERENCING_ROUTES wiring in the DAG body."
                )
            read_cut = cuts[provider][1]
            log.info("[%s] as-of bound: %s takes the window end of %s (%s) — its own "
                     "task start is deliberately NOT used", task_id,
                     as_of["state_clock"], provider, read_cut)
        elif instant:
            # The same refusal, for the FK side of the cluster: this route ends
            # where the state route's instant is, so an insert-clock row it loads
            # cannot reference a parent the state-bounded window does not carry.
            if instant not in cuts:
                raise RuntimeError(
                    f"[{task_id}] is declared snapshot-bound to {instant} but "
                    f"{instant} returned no read cut, so its window end would fall "
                    f"back to this task's own start and it could load a row whose "
                    f"parent {instant} did not read. Refusing to load: fix the "
                    "SNAPSHOT_BOUND_ROUTES wiring in the DAG body."
                )
            read_cut = cuts[instant][1]
            log.info("[%s] snapshot bound: %s ends at %s's read instant (%s) — its "
                     "own task start is deliberately NOT used", task_id,
                     watermark_col, instant, read_cut)
        elif cuts:
            read_cut = max(cuts.values())[1]
        else:
            log.warning(
                "[%s] none of %s returned a read cut — this window ends at this "
                "task's own start instead, so a generator tick landing between "
                "their reads and this one can be loaded as a parent whose child "
                "row its referencing route did not read",
                task_id, ", ".join(cut_from),
            )

    conn = _edw_conn()
    try:
        # Single-writer lock first, and for the whole task: the DROP/TRUNCATE
        # below is exactly what two loaders of one table cannot both do. Taken
        # before _ensure_schema so the lock order is always table → schema.
        _acquire_table_lock(conn, raw_schema, raw_table, task_id)

        # Ensure schema exists before any table operation. Goes through
        # _ensure_schema so concurrent tasks for the same schema (raw_pos has
        # nine) cannot both pass the existence check and collide on
        # pg_namespace_nspname_index — see the note there.
        _ensure_schema(conn, raw_schema)
        conn.commit()

        raw_cols = _raw_columns(conn, raw_schema, raw_table)
        table_exists = bool(raw_cols)
        log.info("[%s] raw table columns: %s", task_id, raw_cols)

        # If the table exists but the key column(s) are absent (e.g. created by a
        # different tool with a different schema), drop it so _ensure_table
        # recreates it correctly. Checked per component: a composite key needs
        # every column present, and a missing one would otherwise reach
        # `ON CONFLICT (a, b, c)` and fail with a Postgres error naming a
        # column the operator has never heard of.
        missing_keys = [c for c in _pk_cols(pk_col) if c not in raw_cols]
        if table_exists and missing_keys:
            with conn.cursor() as cur:
                cur.execute(f'DROP TABLE "{raw_schema}"."{raw_table}" CASCADE')
            conn.commit()
            log.info("[%s] dropped %s.%s (pk column(s) missing — wrong schema): %s",
                     task_id, raw_schema, raw_table, ", ".join(missing_keys))
            raw_cols = []
            table_exists = False

        # `end` is an incremental load's coverage end (its window end); a
        # whole-table load has none. Initialised here so the cut returned at the
        # end of the task is total whatever the config says. `start` is the same
        # for the reach guard: only the incremental branches set it.
        start = None
        end = None
        # True when `end` is the OPERATOR's coverage bound (a DAG-param window)
        # rather than an instant this load read to. The two are not the same
        # thing, and only one of them can be a read cut: see the `cut` return at
        # the end of this function.
        operator_bound = False
        # A `full` reload's held parent rows (t_2fa53569): the rows of this
        # relation a surviving raw child names, copied before the TRUNCATE and
        # put back after the pages if the source no longer serves them. None for
        # every relation no declared FK edge makes a parent.
        hold = None

        # Before the truncate and before the window is computed, for the same
        # ordering reason as `_assert_payload_present`: a route the source does
        # not serve at all must be recognised BEFORE anything destructive, and
        # an incremental route's window would otherwise return "nothing in this
        # range" — indistinguishable from an absent relation — and report
        # success. Unlike that guard, which refuses on an empty 200 body, this
        # one may SKIP, but only for a relation whose staging model is written
        # to survive the absence (derived, never listed). See the section above.
        if _assert_route_served(task_id, api_path, f"{raw_schema}.{raw_table}"):
            skipped_at = datetime.now(timezone.utc).isoformat()
            log.info("[%s] load skipped — the source does not serve %s and %s.%s "
                     "degrades in dbt. Returning a zero-row result carrying this "
                     "task's own read instant as the cut, so any route that "
                     "references it (REFERENCING_ROUTES) still has an instant to "
                     "window against instead of falling back to its own start.",
                     task_id, api_path, raw_schema, raw_table)
            return {
                "task_id": task_id,
                "rows": 0,
                # The `cut` contract: a referencing route takes the LATEST of its
                # children's read ends as its window end. A skipped route read
                # NOTHING, so it has no coverage to report — but it also read no
                # row that could be a missing parent, and an incremental route
                # downstream would otherwise be told to run to the moment this
                # task started. Returning its own start is the honest "this route
                # covers nothing, treat it as having read nothing at all": every
                # other route's window still ends at a real read instant.
                "cut": skipped_at,
                "skipped_absent": True,
                "raw_relation": f"{raw_schema}.{raw_table}",
            }

        if strategy == "full":
            # BEFORE the truncate, not on the first page. The damage this check
            # exists to prevent is the truncate itself: a `full` load empties the
            # raw table and only then discovers what the source will serve, so
            # probing after the fetch is already too late — the good dimension is
            # gone and the load has nothing to put back. One `limit=1` request on
            # the three degrading routes buys the ordering; every other route
            # skips it entirely (DEGRADING_PAYLOAD_FLAGS has no entry).
            _assert_payload_present(task_id, api_path)
            if table_exists:
                # BEFORE the truncate: keep the rows a surviving raw child still
                # names (t_2fa53569). The source has its own, narrower retention
                # window, so a parent the EDW retention HELD can be absent from
                # what this reload is about to fetch; truncating then drops it
                # and the children naming it become orphans the staging
                # `relationships` tests (error severity) fail on. The edge list
                # is `apply_retention.RAW_FK_EDGES` — the same contract the
                # retention guard holds a parent on, so the two writers of this
                # layer cannot disagree. See
                # `apply_retention.hold_referenced_parents`.
                hold = apply_retention.hold_referenced_parents(
                    conn, f"{raw_schema}.{raw_table}", log=log.info)
                with conn.cursor() as cur:
                    cur.execute(f'TRUNCATE "{raw_schema}"."{raw_table}"')
                conn.commit()
                log.info("[%s] truncated %s.%s for full reload", task_id, raw_schema, raw_table)
            # If the endpoint requires date params, pass a wide window covering all history
            if api_start_param:
                # End bound is deliberately far in the future, not "today": a full
                # load means every row the source holds, and history tables carry
                # future-dated rows — hr.schedules keeps a week of shifts ahead,
                # and a `today` bound silently dropped 631 of its 2094 rows
                # (t_7c88f2f9).
                #
                # The START is floored at the retention window, because "every row
                # the source holds" is deeper than the raw layer is allowed to keep
                # (t_dcc91646): this branch truncates first, so an unfloored reload
                # refills the table with history the policy already deleted — and
                # with children whose parents it deleted.
                fetch_params: dict = {api_start_param:
                                      _retention_floor_start(task_id, "2000-01-01",
                                                             "full reload"),
                                      api_end_param: WINDOW_FAR_FUTURE}
                log.info("[%s] full reload with date window %s → %s",
                         task_id, fetch_params[api_start_param], WINDOW_FAR_FUTURE)
            else:
                fetch_params = {}

        else:  # incremental
            # An incremental route never truncates, so the damage this check
            # prevents is smaller here — no good rows are destroyed — but it is
            # the same wrong reading: a window that returns nothing because the
            # RELATION is absent looks identical to a window with no rows in it,
            # and the load reports success. So it refuses here too, before the
            # window is built. Both of the two incremental routes in
            # DEGRADING_PAYLOAD_FLAGS are the t_959cd040 feeds, which is why
            # their staging models have always had to degrade.
            _assert_payload_present(task_id, api_path)
            if params_conf.get("start_dt") and params_conf.get("end_dt"):
                start = params_conf["start_dt"]
                end = params_conf["end_dt"]
                # A DAG-param window is an operator's "re-read this period", and the
                # period may reach below the retention window — which is exactly the
                # history the policy deleted and the ingest must not put back
                # (t_dcc91646). Floored here rather than refused: the request is
                # still served for everything inside the window.
                start_was = start
                start = _retention_floor_start(task_id, start, "param window")
                floored = start != start_was
                if floored:
                    _assert_window_survives_the_floor(task_id, start_was, start, end)
                if as_of or instant:
                    # Even a param-driven reload keeps an as-of or snapshot-bound
                    # route's END at the instant the route it shares the cluster
                    # with read to. Capping the end cannot narrow the reload: that
                    # route is windowed (test_load_order.py 5d/6c) and a param run
                    # gives it the same `end_dt`, so its window covers the whole
                    # history the operator asked for — its CUT, however, is its
                    # own read instant (see `operator_bound` below), and this
                    # route's state has to stop where that snapshot stopped. It is
                    # what keeps a wide-window run from loading a state newer than
                    # the events snapshot it was read against — or an item whose
                    # order that snapshot does not carry.
                    end = read_cut
                else:
                    # An ordinary route's `end_dt` is a COVERAGE bound: it says
                    # which rows the reload must reach back over, not an instant
                    # anything was read at. Advertising it as this load's read cut
                    # is what made a wide-window reload inconsistent (t_53815d68):
                    # `online_order_events` returned 2100-01-01 as its cut,
                    # `online_orders` took it as its as-of upper bound, and an
                    # order that completed between the two reads landed
                    # `completed` with its terminal event one run behind — 4 rows,
                    # and `assert_online_orders_reconcile` red after a green
                    # 42/42 reload. The window below still sends `end_dt`; only
                    # the cut differs (see the return at the end of this task).
                    operator_bound = True
                log.info("[%s] param window: %s → %s%s%s", task_id, start, end,
                         " (start floored at the retention window)" if floored else "",
                         " (end held at the cluster instant; the cut stays this "
                         "task's read instant)" if (as_of or instant)
                         else " (end_dt is a coverage bound — the read cut this "
                              "task hands on is its own read instant)")
            elif table_exists and watermark_col in raw_cols:
                start = _get_watermark(conn, raw_schema, raw_table, watermark_col)
                end = read_cut or now_iso
                if lookback_days:
                    # The watermark alone cannot bound this table's window: the
                    # column is backdated by the generator, so the rows that
                    # decide the delta may sit *below* the watermark and the
                    # window reaches back past it (see the constant's comment and
                    # REACH_WINDOW_CLOCKS). Re-upserting the trailing window is
                    # deliberate — the PK upsert makes it idempotent, and it is
                    # what heals a partial load left by an earlier run, or a row
                    # the source wrote late for an earlier day. Three tables carry
                    # a reach today, all of them on a backdated date column; the
                    # residue it cannot reach is what `_assert_no_stranded_rows`
                    # fails on after the load.
                    wm_dt, date_only = _parse_window(start)
                    start = _fmt_window(wm_dt - timedelta(days=lookback_days),
                                        date_only)
                    # The floor is the final word on the start, in BOTH branches: a
                    # 365-day reach crosses the retention window by construction, and
                    # that is the measured mechanism that re-landed 806 orphaned child
                    # rows (t_dcc91646). Applied before the log so the line names the
                    # window this load will actually request.
                    start = _retention_floor_start(task_id, start, "reach window")
                    log.info("[%s] reaching %d day(s) back of the %s watermark — "
                             "window %s → %s (the window is cut on %s)", task_id,
                             lookback_days, watermark_col, start, end,
                             REACH_WINDOW_CLOCKS[task_id][1])
                else:
                    start = _retention_floor_start(task_id, start, "watermark window")
                    log.info("[%s] watermark window: %s → %s%s", task_id, start, end,
                             f" [read cut from {', '.join(cut_from)}]" if read_cut else "")
            elif table_exists:
                # Populated table, no usable watermark: it does not hold the
                # column this config watermarks on. That is a transition, not a
                # steady state — it happens on the first run after a table
                # adopts a new watermark column, which reaches the raw table
                # only with the load that carries it (added by
                # `_detect_schema_drift` as TEXT during the fetch).
                # It has fired twice: `created_at` on return_items (t_b474c79e)
                # and on the online pair (t_886f7d67 — the POS pair never
                # reached it, because the gap heal that preceded their switch
                # was itself a load of the new payload and delivered the column).
                # There is no delta to compute, so the load takes the same
                # bounded fallback a brand-new table takes, and the column is in
                # place for the next run.
                #
                # Bounded is the word that matters: a row older than the fallback
                # horizon is outside this window and every later one, so this
                # branch is only complete when the table's whole history sits
                # inside the horizon (true for the returns tables — every row of
                # both is an insert of the current day — and for the four
                # backdated tables: their sources are minutes-to-hours old
                # datasets whose earliest insert is the seed of the same day).
                # Otherwise the adoption owes a param-driven full reload
                # (airflow/README.md → "Forcing a full reload") or a one-off
                # `full` run: nothing here would notice the shortfall, because
                # the run reconciliation only knows the *requested window's*
                # advertised total and verify_raw_vs_source fails on excess only.
                # Verify an adoption against the source key-for-key rather than
                # by row count.
                fb = datetime.now(timezone.utc) - timedelta(days=INCREMENTAL_FALLBACK_DAYS)
                start = _retention_floor_start(
                    task_id, fb.isoformat(), f"{INCREMENTAL_FALLBACK_DAYS}-day fallback")
                end = read_cut or now_iso
                log.warning(
                    "[%s] %s.%s has rows but no %s column to watermark on — "
                    "falling back to the last %d days (%s → %s). Only a "
                    "transition (the adoption of a new watermark column) reaches "
                    "this branch; check that the table's history is inside the "
                    "horizon, and full-reload it if not",
                    task_id, raw_schema, raw_table, watermark_col,
                    INCREMENTAL_FALLBACK_DAYS, start, end,
                )
            else:
                fb = datetime.now(timezone.utc) - timedelta(days=INCREMENTAL_FALLBACK_DAYS)
                start = _retention_floor_start(
                    task_id, fb.isoformat(), f"{INCREMENTAL_FALLBACK_DAYS}-day fallback")
                end = read_cut or now_iso
                log.info("[%s] no table yet — fallback window: %s → %s", task_id, start, end)

            # Some endpoints expect date-only (YYYY-MM-DD) not full ISO timestamps
            fetch_params = {
                api_start_param: _fmt_param(start, api_start_param),
                api_end_param:   _fmt_param(end,   api_end_param),
            }

        # Fetch mode. Where a window is available, fetch window-at-a-time
        # (_fetch_all): paging *inside* a window is not safe against the source
        # views' non-unique ORDER BY, and the loss is invisible because the API's
        # own row count still matches. A route whose config names no window is
        # checked against the API's OpenAPI document (_discover_window) — several
        # accept one the config does not use. What is left can only be paged:
        # those pages overlap by design (_fetch_pages) and the reconciliation
        # below still fails the task if a row cannot be reached at all.
        #
        # That second sentence is history as of t_4f3f46fd. Discovery existed to
        # keep *whole-table* loads complete while the source's paging was lossy;
        # the source fixed its ORDER BY (verisim t_d7892e10), and the premise was
        # re-measured on the fixed build from inside this DAG: 23 consecutive-
        # offset walks at limit=1000 with no overlap returned exactly `total`
        # distinct primary keys on every pass, on all six routes that used to lose
        # rows. So a `full` route now pages and no longer bisects a window it did
        # not declare. A route whose *config* declares a window keeps the windowed
        # load: there the window is the load's own semantics (a watermark delta),
        # not a way around a page boundary.
        #
        # This gating and PAGE_OVERLAP_FRACTION were decided together and have to
        # land together: handing whole tables to the pager while it still paid a
        # half-page overlap was *worse* than the bisection it replaced (measured,
        # generator frozen, same 210114 distinct keys every arm — order-items
        # bisection 1155 req/88.6 MB/17.2 s, paging@1/2 84 req/117.2 MB/23.7 s,
        # paging@1/20 45 req/62.1 MB/12.8 s; order-events 87/11.9 MB/2.9 s vs
        # 13/12.4 MB/1.9 s). Only the pair beats both predecessors on requests,
        # bytes and time.
        window_keys = (api_start_param, api_end_param) if (
            api_start_param and api_end_param) else None
        if window_keys:
            # Only trust the configured window if the route really declares those
            # parameters. FastAPI silently ignores unknown query parameters, so a
            # config that names a window the route does not accept looks like a
            # windowed fetch while returning the whole table for every "window" —
            # `online_order_items` did exactly that and spent its run splitting a
            # year into 43 pieces that each reported all 210114 rows.
            route_params = _route_query_params(api_path)
            if route_params is not None and not set(window_keys) <= route_params:
                log.warning(
                    "[%s] config declares %s/%s but %s does not accept them "
                    "(route params: %s) — paging with overlap instead of paging "
                    "inside a window that does not filter",
                    task_id, api_start_param, api_end_param, api_path,
                    ", ".join(sorted(route_params)) or "none")
                window_keys = None
        if window_keys is None and strategy != "full":
            window_keys = _discover_window(api_path)
            if window_keys:
                start_key, end_key = window_keys
                lo_dt = datetime.now(timezone.utc) - timedelta(
                    days=INCREMENTAL_FALLBACK_DAYS)
                lo = ("2000-01-01" if strategy == "full" else lo_dt.isoformat())
                hi = WINDOW_FAR_FUTURE if strategy == "full" else now_iso
                fetch_params = {
                    start_key: _fmt_param(lo, start_key),
                    end_key:   _fmt_param(hi, end_key),
                }
                log.info("[%s] route accepts %s/%s — fetching %s → %s instead of paging",
                         task_id, start_key, end_key,
                         fetch_params[start_key], fetch_params[end_key])
        if window_keys is None and strategy == "full":
            declared_window = _discover_window(api_path)
            if declared_window:
                log.info(
                    "[%s] %s accepts %s/%s but this is a whole-table load — paging "
                    "instead of bisecting a window (t_4f3f46fd: the source's ORDER "
                    "BY is a total order since verisim t_d7892e10, so paging is "
                    "complete by construction and costs 45 requests where the "
                    "bisection cost 1155)",
                    task_id, api_path, declared_window[0], declared_window[1])
        limit = _effective_limit(api_path, fetch_params)
        expected = _probe_window(api_path, fetch_params)
        if expected is not None:
            log.info("[%s] source reports %d rows for the requested window",
                     task_id, expected)
        elif window_keys:
            # A count-less route cannot be reconciled after the fact, so the READ
            # has to prove itself: every window this load asks for must end on a
            # short page, and a full page is split rather than trusted
            # (t_6b215e70). Say so, so a green run states which proof it used.
            log.info(
                "[%s] %s advertises no `total` (bare list) — completeness is proven "
                "by the read itself: each window must end on a page shorter than %d "
                "rows, and a full page is split until it does",
                task_id, api_path, limit)
        # The leaf ledger: one entry per window the walk actually asked for, so a
        # shortfall can say whether a PAGE came back truncated or a part of the
        # window was never requested (t_4fd1809a, see _explain_shortfall).
        ledger: list = []
        page_iter = (
            _fetch_all(api_path, fetch_params, *window_keys, single_limit=limit,
                       ledger=ledger)
            if window_keys
            else _fetch_pages(api_path, fetch_params, max_page_fetch=limit)
        )

        # Stream page-by-page into Postgres — never hold the full dataset in memory.
        # The PK set is kept only to verify the load landed what the source
        # advertised (distinct keys, so repeated rows from an unstable page order
        # cannot inflate the count); above the cap we skip the check and say so.
        written = 0
        page_num = 0
        seen_pks: set | None = set()
        for page in page_iter:
            if not table_exists:
                _ensure_table(conn, raw_schema, raw_table, pk_col, page[0])
                raw_cols = _raw_columns(conn, raw_schema, raw_table)
                table_exists = True
                log.info("[%s] created table %s.%s", task_id, raw_schema, raw_table)
            else:
                # Schema-drift gate: API payload columns must be a superset check
                # against raw columns — new ones ALTER+warn, vanished ones warn.
                api_cols = list(page[0].keys())
                raw_cols = _detect_schema_drift(
                    conn, raw_schema, raw_table, api_cols, raw_cols, task_id
                )
            if seen_pks is not None:
                seen_pks.update(_row_key(r, pk_col) for r in page)
                if len(seen_pks) > DISTINCT_TRACK_MAX:
                    log.warning(
                        "[%s] more than %d distinct keys — stopping the landed-row "
                        "reconciliation for this table", task_id, DISTINCT_TRACK_MAX)
                    seen_pks = None
            n = _upsert_rows(conn, raw_schema, raw_table, page, pk_col, raw_cols, now_iso)
            written += n
            page_num += 1
            log.info("[%s] page %d: inserted %d rows (total so far: %d)", task_id, page_num, n, written)

        if hold:
            # AFTER the pages: put back the held rows the source no longer serves
            # (t_2fa53569). Rows the reload landed are skipped by primary key, so
            # this only ever adds a parent a surviving child still names.
            written += apply_retention.restore_held_parents(
                conn, f"{raw_schema}.{raw_table}", hold, pk_col, log=log.info)

        # Every row-bearing read is behind us — the reconciliation probes below
        # count rows, they do not load them — so this is the instant up to which
        # this load provably saw the source. That is the cut this route hands to
        # the routes it references (see `cut_from`).
        read_end = datetime.now(timezone.utc)

        # Reconciliation: every row the source advertised for this window has to be
        # in the table. Measured against distinct keys rather than fetched rows,
        # because an unstable page order returns duplicates in place of the rows it
        # skipped — that is exactly how 271 rows of online.order_events went missing
        # on 2026-09-21 while every count still agreed. Re-probing afterwards keeps a
        # mid-run source rewrite (the generator does replace windows) from looking
        # like loss: the bar is the lower of the two probes.
        if expected is not None and seen_pks is not None:
            expected_after = _probe_window(api_path, fetch_params)
            bar = expected if expected_after is None else min(expected, expected_after)
            landed = len(seen_pks)
            if landed < bar and task_id in SOURCE_PARTIAL:
                # `active_only` endpoints serve a subset of their relation by
                # design, so a shortfall here is expected (see SOURCE_PARTIAL —
                # now empty: pos_combo_deals left in t_27c2dcf7 and pos_coupons
                # in t_8f7268ae, both of which now have to land every advertised
                # row like every other table). NOTE the route behind a name in
                # this set must also report a `total`, or `_probe_window` returns
                # None and `expected` is None and this whole branch is never
                # reached — which was pos_coupons until verisim 2f38b64 made it
                # counted, and is the reason every member of this set is gated on
                # a count these days.
                log.info("[%s] subset endpoint — %d distinct rows landed vs %d "
                         "advertised; shortfall expected, not a failure",
                         task_id, landed, bar)
            elif landed < bar:
                # Say WHERE, not just how much (t_4fd1809a). The count triple this
                # used to carry was true and unusable: the next reader had to
                # re-implement the fetch to find out that the 10 rows were never
                # truncated out of a page at all — the walk had simply stopped
                # asking five hours early, because a naive window bound is read in
                # the source's session timezone while this module's arithmetic read
                # it as UTC. `_explain_shortfall` decides TRUNCATION vs COVERAGE from
                # the leaf ledger and names the missing keys from the source.
                if window_keys:
                    detail = _explain_shortfall(
                        task_id, api_path, fetch_params, window_keys[0], window_keys[1],
                        bar, landed, ledger,
                        relation=SOURCE_RELATIONS.get(task_id),
                        pk_col=pk_col,
                        clock_col=(REACH_WINDOW_CLOCKS.get(task_id, (None,))[0]
                                   or watermark_col),
                        seen_pks=seen_pks,
                    )
                else:
                    # A whole-table paged read has no window to partition, so every
                    # row the route advertises was in some page request: the loss is
                    # a page that came back short (or a page it never reached), and
                    # the page log above is the evidence.
                    detail = (
                        f"[{task_id}] {api_path}: paged read, no window — "
                        f"{landed} distinct keys landed against {bar} advertised. "
                        "Every advertised row was inside some page request, so this "
                        "is a page-level loss, not a window the walk never asked "
                        "for: check the page log above for a short page or a "
                        "truncated tail.")
                for line in detail.splitlines():
                    log.error(line)
                raise RuntimeError(
                    f"[{task_id}] {api_path}: source advertised {bar} rows for the "
                    f"requested window (probes {expected}/{expected_after}) but only "
                    f"{landed} distinct rows could be loaded — {bar - landed} row(s) "
                    f"are unreachable through the API's paging. Refusing to report a "
                    f"partial load as success (see _fetch_all).\n{detail}"
                )
            else:
                log.info("[%s] reconciliation ok — %d distinct rows landed vs %d advertised",
                         task_id, landed, bar)

        # The reach guard (see _assert_no_stranded_rows). Only the registered
        # tables can lose a row this way — their watermark is a date column the
        # source moves backwards — and the check is against the source's own
        # table, because neither the window reconciliation above nor
        # verify_raw_vs_source can see a row that never entered a window.
        if strategy == "incremental" and lookback_days and start and end:
            _assert_no_stranded_rows(
                task_id, SOURCE_RELATIONS[task_id],
                BACKDATING_SOURCE_CLOCKS[task_id], conn,
                raw_schema, raw_table, pk_col, watermark_col, start, end,
                window_clock=REACH_WINDOW_CLOCKS[task_id],
                retention_floor=_retention_floor(),
            )

        # As-of completeness (see AS_OF_CHILD_KEYS). The window above is bounded
        # by the children's read instant, which EXCLUDES every row whose state
        # clock moved after it — while those rows' already-written children are
        # in raw. Load that tail now, then measure that nothing is left dangling.
        if as_of:
            repair = _repair_as_of_gap(task_id, as_of, read_cut, conn)
            log.info("[%s] as-of gap repair — %d row(s) with %s past the snapshot "
                     "instant %s, %d %s row(s) explaining them; %d child row(s) "
                     "were dangling before the repair",
                     task_id, repair["parents"], as_of["state_clock"], read_cut,
                     repair["children"], repair["child_route"],
                     sum(v[0] for v in repair["orphans_before"].values()))
            _assert_as_of_children_resolve(task_id, conn)
            written += repair["parents"] + repair["children"]

        # Row-clock invariants (see RAW_ROW_CLOCK_ORDER). Last, so it measures
        # what this load actually left in the table — including the as-of tail
        # repair above, which re-reads orders outside the window.
        _assert_row_clock_order(task_id, conn, raw_schema, raw_table)

        log.info("[%s] done — %d total rows written to %s.%s", task_id, written, raw_schema, raw_table)

        # The cut this route offers the routes it references. An incremental
        # load's coverage ends at its window end (`end`) when that end IS an
        # instant this load read to: rows newer than it are filtered out of the
        # load even though they were physically read — which is exactly the
        # bound an as-of consumer needs. A whole-table load has no window, so its
        # coverage ends where its reads did — everything it read, it read before
        # `read_end`.
        #
        # The operator's DAG-param `end_dt` is NOT such an instant (`end` came
        # from `params_conf`, see `operator_bound`): it is a coverage bound, and
        # a 2100-01-01 "cut" is no bound at all for the route that consumes it.
        # A param window therefore reports the instant its own reads ended, the
        # same answer a full load gives and by the same argument. Keeping
        # `end_dt` here is what let a wide-window reload land an order
        # `completed` with its terminal event unread (t_53815d68).
        if strategy != "incremental" or operator_bound:
            cut = read_end.isoformat()
        else:
            cut = end or read_end.isoformat()
        return {
            "task_id": task_id,
            "rows": written,
            "cut": cut,
        }

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Post-ingest invariant — raw vs source row counts
# ---------------------------------------------------------------------------

def _source_counts(relations: list) -> tuple:
    """count(*) per source relation, read from the Verisim source DB.

    Returns (counts, errors): a relation that cannot be counted maps to None in
    counts and carries its reason in errors. A source image older than this
    DAG's table registry — or a wrong mapping — must surface as a named contract
    violation, not as a psycopg2 traceback in the middle of the invariant.
    """
    conn = psycopg2.connect(**VERISIM_DB)
    counts, errors = {}, {}
    try:
        for rel in relations:
            try:
                with conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {rel}")
                    counts[rel] = cur.fetchone()[0]
            except psycopg2.Error as exc:
                # The failed statement aborts the transaction; clear it or every
                # following COUNT dies with InFailedSqlTransaction.
                conn.rollback()
                reason = str(exc).strip().splitlines()[0]
                counts[rel] = None
                errors[rel] = reason
                log.warning("[verify] source relation %s is unreadable: %s", rel, reason)
    finally:
        conn.close()
    return counts, errors


def _assert_api_is_this_source() -> None:
    """Cheap identity probe: the API and the source DB must be the same instance.

    Both are resolved by service name, so this only fires if something has
    re-pointed one of them (an override, a stray env var, a second Verisim).
    It would not have caught t_05b48b69 on its own — that ingest used one host
    for both — but it makes a split-horizon source address loud instead of
    silent. hr.locations is static, so the counts are stable enough to compare.
    """
    resp = requests.get(f"{VERISIM_API_URL}/grocery/hr/locations", timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    api_n = len(payload if isinstance(payload, list) else payload.get("data", []))
    db_n, db_err = _source_counts(["hr.locations"])
    if db_err:
        raise RuntimeError(
            f"source DB at {VERISIM_DB['host']}:{VERISIM_DB['port']} does not expose "
            f"hr.locations: {db_err['hr.locations']}"
        )
    db_n = db_n["hr.locations"]
    if api_n != db_n:
        raise RuntimeError(
            f"source address mismatch: {VERISIM_API_URL}/grocery/hr/locations reports "
            f"{api_n} locations but the source DB at {VERISIM_DB['host']}:{VERISIM_DB['port']} "
            f"holds {db_n} — the API and the DB are different instances"
        )
    log.info(
        "[verify] source identity ok — %s and %s:%s agree (hr.locations=%d)",
        VERISIM_API_URL, VERISIM_DB["host"], VERISIM_DB["port"], api_n,
    )


# ---------------------------------------------------------------------------
# The reconciliation WINDOW — raw keeps 32 days, the source keeps 31 (t_9c97de35)
# ---------------------------------------------------------------------------
# WHAT WAS WRONG. Both channels compared WHOLE TABLES, and the two layers do not
# hold the same span of history by design: `grocery_retention` keeps 32 days of raw
# and 31 days of the source (`docs/RETENTION.md`; the EDW's window is deliberately
# the wider one so the ingest can always re-read what the source still holds). The
# source half also HOLDS a parent while a child inside the window still names it, so
# on test/107 `pos.transactions` legitimately reaches back to 2026-10-02 (45 days)
# for rows whose returns are still in-window. Whole-table comparison therefore calls
# a healthy slot a generation straddle: measured 2026-11-16T01:00Z on test/107
# (Gitea `4b9d9bb`), 10 of 41 tables failed with
#
#     raw_pos.transactions  143 keys not at source (121085 match)
#     raw_inv.stockout_events  761 keys not at source (200478 match)
#     ... 8 more
#
# and EVERY offending key in all ten tables was dated on or before 2026-10-15, i.e.
# at or below the source's own 31-day cutoff (`now()` was 2026-11-16 02:2xZ). Not one
# was inside the window the source is required to keep. The verdict was arithmetic
# on two different spans, not a finding — and because this task is the DAG's only
# leaf, it reded every nightly run on a healthy slot and made a REAL straddle
# indistinguishable from the noise.
#
# THE RULE NOW. Both channels compare inside the window both layers keep, and the
# boundary is the SOURCE's own retention window — the span the source is required to
# hold, so the only span whose rows must all be present on both sides:
#
#   * a raw row whose business date is PROVABLY older than the source's cutoff
#     (`now() - <source days>`, the policy boundary, not the effective one) may be
#     absent at the source: retention is allowed to have deleted it, and raw keeps a
#     wider window on purpose. It is reported, never counted;
#   * a raw row INSIDE that window that the source does not have is still fatal, and
#     is the case the "different generation" sentence always claimed to describe
#     (a foreign instance, a reload underneath the raw layer, an upsert that became
#     an append);
#   * a relation with NO business date (13 dimensions and masters — `pos.products`,
#     `hr.employees`, `inv.stock_levels`, …) is never aged by either layer, so it
#     keeps the whole-table comparison. `UNDATED_RELATIONS` declares them and the
#     check below refuses to parse if that declaration and the retention registry
#     do not together cover every configured route — a new dated table cannot
#     silently fall back to whole-table and re-open this defect.
#
# "Provably older" is `date < cutoff`, computed on the source's policy boundary. A
# row whose age cannot be established (no date, or a raw TEXT value that does not
# parse) is NOT excused: `COALESCE(NOT (...), TRUE)` keeps it in the comparison,
# because a NULL in a WHERE clause would quietly drop it from both sides.
SOURCE_RETENTION_VARIABLE = "grocery_retention_source_days"

# Every configured route that has NO business date at all. `pos.customers`,
# `pos.loyalty_members`, `inv.stock_levels` and the small masters are dimensions: a
# date cutoff over them would delete the entity and take every fact that joins to
# it, so neither layer ages them and both must agree on the whole table.
UNDATED_RELATIONS = frozenset({
    "raw_hr.employees",
    "raw_hr.locations",
    "raw_inv.products",
    "raw_inv.stock_levels",
    "raw_inv.supplier_delivery_schedules",
    "raw_inv.suppliers",
    "raw_pos.combo_deals",
    "raw_pos.coupons",
    "raw_pos.customers",
    "raw_pos.departments",
    "raw_pos.loyalty_members",
    "raw_pos.products",
    "raw_transport.trucks",
})


def _source_window_days(variable_days=None, contract: dict | None = None) -> tuple[int, str]:
    """How many days the SOURCE is required to keep, and where that number came from.

    Two places know it and neither is authoritative on its own: the Airflow Variable
    the retention DAG actually applies (`grocery_retention_source_days`, default 31)
    and the bound the generator publishes in its own DB
    (`control.generator_contract.min_source_retention_days`). The LARGEST wins, and
    that direction is the safe one: the benign band is "older than the cutoff", so a
    larger window makes the band SMALLER and the guard stricter. If either source of
    truth says the source must still hold a row, its absence is not excused.

    Unreadable/unset falls through to the documented default, so a fresh slot or an
    older image cannot fail this check on a missing knob.
    """
    candidates = []
    for raw, label in (
        (variable_days, f"the Airflow Variable {SOURCE_RETENTION_VARIABLE}"),
        ((contract or {}).get(apply_retention.CONTRACT_MIN_RETENTION),
         f"the source's published {apply_retention.CONTRACT_SCHEMA}."
         f"{apply_retention.CONTRACT_TABLE}.{apply_retention.CONTRACT_MIN_RETENTION}"),
    ):
        if raw is None:
            continue
        try:
            days = int(raw)
        except (TypeError, ValueError):
            continue
        if days > 0:
            candidates.append((days, label))
    if not candidates:
        return (apply_retention.DEFAULT_SOURCE_DAYS,
                f"the documented default ({apply_retention.DEFAULT_SOURCE_DAYS} day(s)) — "
                f"neither the Variable nor the source contract was readable")
    days, label = max(candidates)
    return days, f"{label} ({days} day(s))"


def _source_contract() -> dict | None:
    """The bound the generator publishes about itself, or None when unreadable.

    Best effort on purpose: an older source image (or a container that has not
    booted yet) publishes nothing, and this check must then fall back to the
    documented default rather than red every run over a missing knob. The window it
    returns is only ever used to make the benign band SMALLER (see
    `_source_window_days`), so failing to read it costs nothing but strictness.
    """
    try:
        conn = _source_conn()
    except Exception as exc:                                   # noqa: BLE001 - diagnostic
        log.warning("[verify] source contract unreadable (%s: %s) — falling back to the "
                    "Airflow Variable / documented default", type(exc).__name__, exc)
        return None
    try:
        contract = apply_retention.read_source_contract(conn)
    except Exception as exc:                                   # noqa: BLE001 - diagnostic
        log.warning("[verify] source contract read failed (%s: %s) — falling back to the "
                    "Airflow Variable / documented default", type(exc).__name__, exc)
        return None
    finally:
        conn.close()
    return contract or None


def _windowed_counts(cur, items: list, cutoff) -> dict:
    """{label: in-window row count} for the relations the registry dates.

    `items` is [(label, "schema"."table" or relation, predicate)] where the predicate
    is already built for that side by `_in_window_sql`, so this runs on the source
    exactly the rule the raw side runs: one COUNT per dated relation, over the table
    the whole-table count already reads. An unreadable relation is left out of the
    result; its entry then falls back to whole-table counting, and the count
    channel's own `missing` arm reports the unreadable source relation.
    """
    out = {}
    for label, relation, predicate in items:
        try:
            cur.execute(f"SELECT COUNT(*) FILTER (WHERE {predicate}) "
                        f"FROM {relation} t", {"cutoff": cutoff})
            out[label] = cur.fetchone()[0]
        except psycopg2.Error as exc:
            cur.connection.rollback()
            reason = str(exc).strip().splitlines()[0]
            log.warning("[verify] in-window count skipped for %s — %s", relation, reason)
    return out


def _older_than_cutoff(item: dict, alias: str = "t") -> str:
    """SQL boolean: this row's business date is older than `%(cutoff)s`.

    Built from the retention registry's own entry, so `apply_retention`'s two modes
    carry over exactly: a dated relation compares its own column, a parent-mode one
    (no date of its own — the points ledger, the bare line-item children) joins its
    parent's. The columns are ALWAYS alias-qualified: a parent-mode predicate is
    `t.key IN (SELECT p.key FROM parent p …)` and an unqualified `key` there would
    resolve to the inner `p` — the predicate would then be true for every row.
    """
    typed = bool(item.get("typed_dates"))
    if apply_retention.is_parent_mode(item):
        return (f"{alias}.{item['parent_key']} IN ("
                f"SELECT p.{item['parent_key']} FROM {item['parent']} p "
                f"WHERE {apply_retention.date_expr('p.' + item['parent_date_col'], typed)} "
                f"< %(cutoff)s)")
    return (f"{apply_retention.date_expr(alias + '.' + item['date_col'], typed)} "
            f"< %(cutoff)s")


def _in_window_sql(item: dict, alias: str = "t") -> str:
    """SQL predicate: NOT provably older than the cutoff — see `_older_than_cutoff`.

    `COALESCE(..., TRUE)` is load-bearing. `NOT (NULL < cutoff)` is NULL, and a WHERE
    clause drops NULL — so a row with no business date (or, on the raw side, a TEXT
    value that does not parse as one) would silently leave the comparison on BOTH
    sides. On the KEY channel such a row is never excused: its key must be at the
    source, which is the only thing that can explain it.
    """
    return f"COALESCE(NOT ({_older_than_cutoff(item, alias)}), TRUE)"


def _dated_in_window_sql(item: dict, alias: str = "t") -> str:
    """SQL predicate for the COUNT channel: dated, and inside the cutoff.

    Deliberately NARROWER than `_in_window_sql`, and the difference is the point: a
    row whose age cannot be established cannot be counted into a comparison against
    the source, because the source may legitimately hold its twin below the cutoff
    while raw lost the date in the payload. Measured on test/107 2026-11-16: exactly
    one `raw_inv.supplier_credit_memos` row has a NULL `submitted_dt` while the source
    holds that KEY with a real date below the cutoff — counting it as "inside the
    window" made a healthy slot read as one row of excess. What is excluded here is
    NOT dropped: the key channel still requires every one of those rows' keys to be at
    the source, so an undated FOREIGN row still fails the run.
    """
    typed = bool(item.get("typed_dates"))
    if apply_retention.is_parent_mode(item):
        return (f"{alias}.{item['parent_key']} IN ("
                f"SELECT p.{item['parent_key']} FROM {item['parent']} p "
                f"WHERE {apply_retention.date_expr('p.' + item['parent_date_col'], typed)} "
                f">= %(cutoff)s)")
    return (f"{apply_retention.date_expr(alias + '.' + item['date_col'], typed)} "
            f">= %(cutoff)s")


def _window_predicates() -> tuple[dict, dict, dict, dict]:
    """The four maps: (raw key, source key, raw count, source count) predicates.

    The key channel uses `_in_window_sql` (undated rows included, so a foreign row is
    never excused); the count channel uses `_dated_in_window_sql` (only rows whose age
    is known). Both sides of each rule come from ONE registry entry, so the raw column
    and the source column cannot drift apart; the source entries are the same registry
    with `SOURCE_OVERRIDES` applied and real column types —
    the tool's own `resolve_registry("source")`.
    """
    edw = apply_retention.RELATION_REGISTRY
    src = apply_retention.resolve_registry("source")
    return ({i["rel"]: _in_window_sql(i) for i in edw},
            {i["rel"]: _in_window_sql(i) for i in src},
            {i["rel"]: _dated_in_window_sql(i) for i in edw},
            {i["rel"]: _dated_in_window_sql(i) for i in src})


_RAW_WINDOW_SQL, _SRC_WINDOW_SQL, _RAW_WINDOW_COUNT_SQL, _SRC_WINDOW_COUNT_SQL = (
    _window_predicates())

# Parse-time coverage: every configured route is either aged by the retention policy
# (and therefore compared inside the window) or declared undated above. Without this,
# a route added to TABLE_CONFIGS and not to the registry would fall back to a
# whole-table comparison and re-open exactly the defect this section closes.
_CONFIGURED_RELATIONS = {f"{cfg[2]}.{cfg[3]}" for cfg in TABLE_CONFIGS}
_undated_extra = sorted(UNDATED_RELATIONS - _CONFIGURED_RELATIONS)
_undated_overlap = sorted(UNDATED_RELATIONS & set(_RAW_WINDOW_SQL))
_uncovered = sorted(_CONFIGURED_RELATIONS - set(_RAW_WINDOW_SQL) - UNDATED_RELATIONS)
if _undated_extra or _undated_overlap or _uncovered:
    raise ValueError(
        "verify_raw_vs_source cannot decide which rows both layers must keep — "
        f"{_uncovered} declared in neither apply_retention.RELATION_REGISTRY nor "
        f"UNDATED_RELATIONS; {_undated_extra} declared undated but not configured; "
        f"{_undated_overlap} declared BOTH undated and aged. Every route is one or "
        "the other (t_9c97de35)."
    )


def _reconcile(rows: list, src: dict, keys: dict | None = None,
               windowed: dict | None = None) -> tuple:
    """Pure decision half of the invariant: classify reconciled rows.

    rows: [(task_id, raw_schema, raw_table, relation, raw_count_or_None)]
    src:  {source relation: source row count}
    keys: {source relation: (raw_only_keys, src_only_keys, raw_distinct,
           src_distinct[, raw_only_keys_below_the_window])} for the tables whose
           PRIMARY KEYS were compared — the optional third channel that catches
           generation skew (see `_skew_message`). A relation absent from it simply
           gets no key verdict, which is what keeps this function testable without a
           source. `raw_only_keys` counts only the keys INSIDE the window both
           layers keep; the fifth element is the benign band, reported not failed.
    windowed: {source relation: (raw_in_window, source_in_window)} — the counts both
           channels are decided on (t_9c97de35). A relation absent from it is
           compared whole-table, which is the correct rule for an undated dimension
           and is also what the unit suite exercises without a database.

    Returns (excess, missing, skew) where excess is
    [(task_id, raw relation, source relation, raw_count, source_count)] for every
    raw table holding MORE rows than its source WITHIN THE WINDOW, missing lists
    source relations that could not be read (a broken mapping, not a data problem),
    and skew lists tables whose counts agreed but whose keys did not.
    Kept separate from the querying so the rule itself is unit-testable.
    """
    excess, missing, skew = [], [], []
    for task_id, raw_schema, raw_table, relation, raw_n in rows:
        if src.get(relation) is None:
            missing.append(relation)
            continue
        # The span both layers keep, when the registry can date the relation.
        raw_cmp, src_cmp = raw_n, src[relation]
        if windowed and relation in windowed:
            w_raw, w_src = windowed[relation][:2]
            if w_raw is not None and w_src is not None:
                raw_cmp, src_cmp = w_raw, w_src
        if raw_cmp is not None and raw_cmp > src_cmp:
            excess.append(
                (task_id, f"{raw_schema}.{raw_table}", relation, raw_cmp, src_cmp)
            )
        # A tolerated shortfall still gets its keys compared: the gate that admits
        # a table to the key check is |delta| <= tolerance, which a shortfall
        # inside tolerance satisfies. Only the excess case skips it.
        if keys and relation in keys:
            entry = keys[relation]
            raw_only, src_only, raw_distinct, src_distinct = entry[:4]
            aged_only = entry[4] if len(entry) > 4 else 0
            # ONLY raw_only can fail the run. src_only is the source having grown
            # since this load read its window, which is the normal state of a live
            # source and is exactly the shortfall the count check has always
            # tolerated — failing on it would make the guard fail every run
            # (measured on the test slot, 2026-10-04: all 12 key-differing tables
            # had raw_only EMPTY and src_only holding the rows the source wrote
            # during the run). raw_only is the one that cannot be argued away: a
            # primary key this stack holds, dated INSIDE the window the source is
            # required to keep, that the source does not have. Keys dated below that
            # window are in `aged_only` — retention may have deleted them, so they
            # are reported and never failed (t_9c97de35).
            if raw_only:
                skew.append(
                    (task_id, f"{raw_schema}.{raw_table}", relation,
                     raw_distinct, src_distinct, raw_only, src_only, aged_only)
                )
    return excess, missing, skew


KEY_SKEW_NAME_MAX = 3  # offending keys named per table in the failure message
# The gate for the primary-key comparison (t_fff49913), as a fraction of the
# source count. A table is admitted when |raw - source| <= this fraction, which
# is exactly the shape a COUNT-ONLY check declares "reconciled" and cannot
# otherwise see. Measured on the test slot 2026-10-04: every honest table sat at
# a delta of 0-160 rows on sources of 4-7380 (largest honest ratio 0.35% on
# sku_demand_daily), so 2% + the 50-row floor separates the honest from the
# reseeded without a tuning knob per table.
#
# Deliberately NOT a fraction of the RAW count: the interesting failures are the
# ones where raw and source are the same SIZE, and a raw-relative fraction would
# behave identically there while being wrong for the tables that do differ.
KEY_SKEW_TOLERANCE_FRACTION = 0.02
KEY_SKEW_TOLERANCE_FLOOR = 50  # rows of slack, so a tiny source cannot gate on a single row


def _key_expr(cols: list) -> str:
    """One key expression usable on BOTH sides of the comparison.

    `::text` on every component is load-bearing, not cosmetic. The source's key
    columns are `uuid` and `date` (measured on dev 2026-10-04: 36 uuid columns, 1
    date, across all 41 registered relations) while every raw column is TEXT,
    because the raw tables are created from the API's JSON payload. Comparing the
    raw TEXT against a source `uuid` with `=` is a type error, so both sides must
    be rendered the same way. Postgres renders `uuid::text` lowercase-canonical
    and `date::text` as YYYY-MM-DD, which is the spelling the API serialised the
    uuid as — so the text forms are directly comparable.

    The component separator is U+241F, the same one `_row_key` uses and for the
    same reason: it cannot occur inside a uuid or a date, so a composite key
    cannot collapse two different keys into one string.
    """
    return " || '\u241f' || ".join(f'"{c}"::text' for c in cols)


def _compare_keys(edw, src, rows: list, src_counts: dict,
                  cutoff=None, windowed: dict | None = None) -> dict:
    """Primary-key containment for every table whose counts already agree.

    Returns {relation: (raw_only_keys, src_only_keys, raw_distinct, src_distinct,
    raw_only_keys_below_the_window)} — and only for tables where the two sides
    actually DIFFER, so an absent relation means either "keys matched" or "not
    key-checked"; the caller reads absence as "no verdict", which is what keeps this
    an enhancement to the count check rather than a second thing that fails alone.

    WHICH KEYS COUNT (t_9c97de35). `raw_only_keys` holds only the keys whose business
    date is INSIDE the window the source is required to keep (`cutoff`). A raw key
    dated below that cutoff is not evidence of anything: the source's own retention
    deletes rows there and the raw layer keeps a wider window by policy (32 days
    against the source's 31), so it goes to the fifth element and is reported, never
    failed. On test/107 2026-11-16 every one of the 5,644 "keys not at source" across
    the ten flagged tables was in that band, which is the entire reason this split
    exists. A relation the registry cannot date (an undated dimension) has no band:
    every key is in-window and the comparison is whole-table, as before.

    Why only raw_only can fail the run: `src_only` is the source having grown since
    this load closed its window, which is the normal state of a live source and the
    same tolerated shortfall the count check has always allowed. Measured on the test
    slot 2026-10-04, all 12 tables whose key sets differed had raw_only EMPTY and
    src_only holding 1-243 rows written during the run — so treating src_only as a
    failure would fail every single run. `raw_only` is the unambiguous direction: a
    primary key this stack holds, inside that window, that the source does not have.

    A table that fails to be read on either side, or that the tolerance gate
    excludes, is simply absent. The gate reads the WINDOWED counts when it has them,
    because that is the comparison the verdict is about — the aged band must not
    widen a table's way into or out of the key check.
    """
    out = {}
    src_cur = src.cursor()
    edw_cur = edw.cursor()
    for task_id, raw_schema, raw_table, relation, raw_n in rows:
        source_n = src_counts.get(relation)
        if raw_n is None or source_n is None:
            continue
        gate_raw, gate_src = raw_n, source_n
        if windowed and relation in windowed:
            w_raw, w_src = windowed[relation][:2]
            if w_raw is not None and w_src is not None:
                gate_raw, gate_src = w_raw, w_src
        limit = max(int(gate_src * KEY_SKEW_TOLERANCE_FRACTION), KEY_SKEW_TOLERANCE_FLOOR)
        if abs(gate_raw - gate_src) > limit:
            continue
        cfg = next((c for c in TABLE_CONFIGS if c[0] == task_id), None)
        if cfg is None:
            continue
        expr = _key_expr(_pk_cols(cfg[4]))
        in_window = _RAW_WINDOW_SQL.get(f"{raw_schema}.{raw_table}")
        raw_sql = f'SELECT {expr} AS k FROM "{raw_schema}"."{raw_table}" t'
        params = None
        if in_window:
            raw_sql = (f'SELECT {expr} AS k, {in_window} AS in_window '
                       f'FROM "{raw_schema}"."{raw_table}" t')
            params = {"cutoff": cutoff}
        try:
            src_cur.execute(f"SELECT {expr} FROM {relation}")
            src_keys = {r[0] for r in src_cur.fetchall()}
            edw_cur.execute(raw_sql, params)
            raw_rows = edw_cur.fetchall()
        except psycopg2.Error as exc:
            # Either side failing leaves its transaction aborted; roll both back
            # so the counts already gathered stay usable and this table is
            # reported as unchecked rather than crashing the invariant.
            src.rollback()
            edw.rollback()
            reason = str(exc).strip().splitlines()[0]
            log.warning("[verify] key comparison skipped for %s — %s", relation, reason)
            continue
        raw_keys = {r[0] for r in raw_rows}
        if in_window:
            in_keys = {r[0] for r in raw_rows if r[1]}
            below = raw_keys - in_keys
        else:
            in_keys, below = raw_keys, set()
        raw_only = in_keys - src_keys
        raw_only_below = below - src_keys
        if not raw_only and not raw_only_below and in_keys == src_keys:
            continue
        out[relation] = (
            raw_only, src_keys - raw_keys, len(in_keys), len(src_keys),
            raw_only_below,
        )
    src_cur.close()
    edw_cur.close()
    return out


def _window_phrase(window: tuple | None) -> str:
    """The clause that says WHICH span a verdict was measured over.

    Absent for a caller (the unit suite) that has no cutoff — the sentence then reads
    exactly as it did before, which is what keeps the pre-existing checks meaningful.
    """
    if not window:
        return ""
    days, origin = window
    return (f" within the window both layers are required to keep (the source's own "
            f"{days}-day retention cutoff, from {origin})")


def _skew_message(skew: list, rows_checked: int, window: tuple | None = None) -> str:
    """The message for a table holding primary keys the source does not have."""
    detail = "; ".join(
        f"{raw_rel} holds {len(raw_only)} row(s) keyed {sorted(raw_only)[:KEY_SKEW_NAME_MAX]} "
        f"that {rel} does not have (of its {raw_distinct} in-window key(s))"
        + (f", while {len(aged_only)} further key(s) are below the cutoff and are "
           f"expected there" if aged_only else "")
        for (_t, raw_rel, rel, raw_distinct, _src_distinct, raw_only, _src_only,
             *rest) in skew
        for aged_only in [rest[0] if rest else set()]
    )
    return (
        f"raw tables hold rows the source does not have{_window_phrase(window)}, "
        f"at a matching row COUNT ({len(skew)} of {rows_checked} table(s)): {detail}. "
        f"A primary key this stack holds INSIDE the span the source is required to "
        f"keep, that the source does not have, cannot be explained by the source "
        f"growing mid-run or by its retention — it means the raw layer is a different "
        f"generation of the source (a reseed or a reload underneath it), so every "
        f"downstream model built on those tables straddles two sources. The fix is a "
        f"full reload, not a rerun: see airflow/README.md (\"Forcing a full reload\")."
    )


def _excess_message(excess: list, rows_checked: int, window: tuple | None = None) -> str:
    detail = "; ".join(
        f"{raw_rel} has {raw_n} rows but {rel} holds only {src_n} ({raw_n / src_n:.1f}x)"
        if src_n else
        f"{raw_rel} has {raw_n} rows but {rel} is empty"
        for _, raw_rel, rel, raw_n, src_n in excess
    )
    return (
        f"raw tables hold rows that are not in the source ({len(excess)} of "
        f"{rows_checked} table(s)){_window_phrase(window)}: {detail} — source API "
        f"{VERISIM_API_URL}, source DB "
        f"{VERISIM_DB['host']}:{VERISIM_DB['port']}. The ingest is reading a "
        f"different instance than this stack owns, or appending instead of upserting."
    )


def _missing_message(missing: list, src_errors: dict, rows_checked: int) -> str:
    detail = "; ".join(
        f"{rel} ({src_errors.get(rel, 'not returned by the source')})"
        for rel in sorted(set(missing))
    )
    return (
        f"reconciliation contract broken — {len(set(missing))} of {rows_checked} source "
        f"relation(s) unreadable at {VERISIM_DB['host']}:{VERISIM_DB['port']}: {detail}. "
        f"The source's schema is behind this DAG's table registry "
        f"(SOURCE_RELATIONS), or a mapping is wrong."
    )


def _combined_message(excess: list, skew: list, missing: list, src_errors: dict,
                      rows_checked: int, window: tuple | None = None) -> str:
    """ONE failure that reports every channel at once (t_fff49913).

    The task used to raise `missing` first and return, so while any registry
    relation was unreadable the excess branch never ran. The live run
    manual__tc_wm_20261004T111537Z failed naming 6 `inv.*` relations while
    holding five excess tables it never mentioned — 70545 vs 7205 on
    price_history, 1225500 vs 86028 on transactions, and three more at 15x-56x.
    The counts were in the `[verify]` log table one line above the raise; an
    operator was shown one problem and shielded from five.

    Order within the message is the triage order, not the detection order: skew
    first (the raw layer is quietly wrong and everything downstream inherits
    it), then excess (the raw layer holds rows the source has never had), then
    the contract break (a wiring problem that also BLINDS the two checks above,
    so it is last and says so).
    """
    parts = []
    if skew:
        parts.append(_skew_message(skew, rows_checked, window))
    if excess:
        parts.append(_excess_message(excess, rows_checked, window))
    if missing:
        parts.append(_missing_message(missing, src_errors, rows_checked))
        parts.append(
            "NOTE: the unreadable relation(s) above also blind the count and key "
            "comparisons for every other table, so the counts they did report are "
            "the whole picture only for the relations that DID answer."
        )
    return " | ".join(parts)


# ---------------------------------------------------------------------------
# Run state: a failed load must not leave the run GREEN
# ---------------------------------------------------------------------------
# Airflow derives a DAG run's terminal state from its LEAF task instances only.
# Measured on **Airflow 3.3.0**: airflow/models/dagrun.py,
# `DagRun._tis_for_dagrun_state()` -> `is_effective_leaf()` -> `leaf_tis`, and
# `dag_run.state` is computed from what that returns. Every ingest task in this
# DAG feeds `verify_raw_vs_source`, which is therefore the ONLY leaf — so this
# task's own state IS the run's state. It must keep trigger_rule="all_done" (the
# invariant has to measure `raw` precisely when a sibling failed), and that is
# what makes the shape possible: one ingest task fails, `all_done` still runs the
# invariant, the invariant's own checks pass (a short COUNT is not its failure
# condition, by design), and the run reports `success` over a short table.
#
# Measured on CT107, 2026-10-25, run manual__2026-10-25T21:01:59.854076+00:00:
# 1 task `failed`, 6 `upstream_failed`, 35 `success` -> dag_run.state = success,
# with raw_inv.dsd_deliveries left at 46 of 52 rows. `grocery_complete_pipeline`
# triggers the transform phase on this DAG's success and `pipeline_alerts` reports
# this bit, so the wrong state propagated into both.
#
# The fix is one extra channel in this leaf, not a change to the graph: a sibling
# that did not finish its work is a failed run, reported together with the
# invariant's own findings. The guard stays correct if a later Airflow changes
# the derivation (a run with a failed task should never be green) — it just stops
# being the only thing holding the run state up, so re-measure before removing it.
AIRFLOW_LEAF_ONLY_RUN_STATE_DERIVATION = "3.3.0"

# Terminal task states that mean the task did not do its job. `upstream_failed`
# is included because its table therefore never loaded either. `skipped` is NOT:
# no route in this DAG is on a branch that skips, so a skipped ingest task would
# be a different defect, and calling it a failed run would be a guess.
_FAILED_RUN_STATES = ("failed", "upstream_failed")

# How many task names each list carries before it is summarised. The counts stay
# exact either way; this only keeps a 42-task failure message readable.
_FAILED_RUN_NAME_MAX = 8

# The id this module gives the leaf task. The guard skips its own task instance by
# this id, and the operator below is built from it, so the two cannot drift.
_VERIFY_TASK_ID = "verify_raw_vs_source"


def _state_name(state) -> str:
    """A task-state value as its bare name, whatever shape Airflow hands over.

    Airflow 3.3 stores `TaskInstanceState`; `str()` on that enum can render as
    `TaskInstanceState.FAILED`, and `.value` is the spelling every comparison
    here means. The same normalisation test_freshness_history.py needed for
    `trigger_rule`.
    """
    return str(getattr(state, "value", state) or "")


def _run_task_failures(context, self_task_id: str) -> list:
    """[(task_id, state)] for the tasks in THIS run that did not do their job.

    Reads the run's own task instances rather than the source: the question is
    "did every sibling load its table on this run", and the task instances are
    the only record of that. Valid to read at any point in this task, because
    `trigger_rule="all_done"` means every sibling is already terminal when it
    starts — which is also why the state cannot change underneath the read.

    Returns [] when the context carries no `dag_run`: that is a direct callable
    invocation (the unit suite calls it with no context at all), not a task run —
    every real execution context has one. Raises if the run exists but its task
    instances cannot be read, because "I could not check" must never be reported
    as "everything was fine".
    """
    dag_run = (context or {}).get("dag_run")
    if dag_run is None:
        log.warning(
            "[verify] no dag_run in the execution context, so the run-state guard "
            "cannot check whether a sibling task failed. This is a direct callable "
            "invocation, not a task run (a real execution context always carries one)."
        )
        return []

    failures = []
    for task_id, state in _run_task_states(context, dag_run):
        if task_id == self_task_id:
            continue
        name = _state_name(state)
        if name in _FAILED_RUN_STATES:
            failures.append((task_id, name))
    return sorted(failures)


def _run_task_states(context, dag_run) -> list:
    """[(task_id, state)] for every task instance of this run.

    THREE facts measured on Airflow 3.3.0 decide this shape, in this order:

      1. the execution context's `dag_run` is the **task SDK's** DagRun and has no
         `get_task_instances` — `AttributeError` on CT107, run
         `manual__2026-10-25T22:24:28.376833+00:00`;
      2. the ORM cannot be touched from inside a task at all: importing
         `airflow.models.taskinstance` + `create_session` and querying raises
         `RuntimeError: Direct database access via the ORM is not allowed in
         Airflow 3.0` — measured on the next run,
         `manual__2026-10-25T22:32:18.371220+00:00`;
      3. the SDK's own client read is `context["ti"].get_task_states(dag_id=…,
         run_ids=[…])`, the call `ExternalTaskSensor` itself makes on Airflow 3
         (`airflow/providers/standard/sensors/external_task.py:335`). It returns
         `{run_id: {task_id: state}}` over the API server, so no ORM is involved.

    So: ask an object that can answer (the ORM DagRun an Airflow 2 context — or the
    unit suite — hands over), then the SDK client, and fail closed if neither can.
    A guard that cannot read the run must never report green.
    """
    getter = getattr(dag_run, "get_task_instances", None)
    if callable(getter):
        try:
            return [(ti.task_id, getattr(ti, "state", None)) for ti in getter()]
        except Exception as exc:  # a read failure must not read as a green run
            raise RuntimeError(
                f"[verify] cannot read the task instances of run "
                f"{getattr(dag_run, 'run_id', '?')!r} ({exc!r}), so it cannot prove "
                f"that every load in this run succeeded. Failing closed: a run state "
                f"derived from this task would be a guess."
            ) from exc

    ti = (context or {}).get("ti")
    run_id = getattr(dag_run, "run_id", None) or getattr(ti, "run_id", None)
    dag_id = getattr(ti, "dag_id", None) or getattr(dag_run, "dag_id", None)
    client = getattr(ti, "get_task_states", None)
    if callable(client) and dag_id and run_id:
        try:
            per_run = client(dag_id=dag_id, run_ids=[run_id])
        except Exception as exc:  # a read failure must not read as a green run
            raise RuntimeError(
                f"[verify] the task SDK could not list the task instances of run "
                f"{run_id!r} ({exc!r}), so this task cannot prove that every load in "
                f"this run succeeded. Failing closed: a run state derived from this "
                f"task would be a guess."
            ) from exc
        return [(task_id, _state_name(state))
                for task_id, state in ((per_run or {}).get(run_id) or {}).items()]

    raise RuntimeError(
        f"[verify] cannot list this run's task instances: the context's dag_run has "
        f"no get_task_instances() and its task instance has no get_task_states() "
        f"(dag_id={dag_id!r}, run_id={run_id!r}). Failing closed: a run state derived "
        f"from this task would be a guess."
    )


def _name_list(names: list) -> str:
    """The names, capped at _FAILED_RUN_NAME_MAX with the remainder counted."""
    shown = names[:_FAILED_RUN_NAME_MAX]
    more = len(names) - len(shown)
    return ", ".join(shown) + (f" (+{more} more)" if more else "")


def _failed_run_message(failures: list, table_state: dict, rows_checked: int) -> str:
    """The run-state channel: who failed, what it left in `raw`, and why this task says so.

    `table_state` maps a route name to `(raw_relation, raw_rows, source_rows)` as
    read by this very run, so the failure carries the evidence an operator needs
    (`raw_inv.dsd_deliveries 46/52`) instead of only a task name.
    """
    failed = [t for t, s in failures if s == "failed"]
    upstream = [t for t, s in failures if s == "upstream_failed"]

    parts = []
    if failed:
        parts.append(f"{len(failed)} ingest task(s) FAILED: {_name_list(failed)}")
    if upstream:
        parts.append(
            f"{len(upstream)} task(s) are upstream_failed and never loaded their "
            f"table: {_name_list(upstream)}"
        )

    evidence = []
    for task_id, _state in failures:
        entry = table_state.get(task_id.rsplit(".", 1)[-1])
        if entry is None:
            continue
        raw_rel, raw_n, src_n = entry
        if raw_n is None:
            evidence.append(f"{raw_rel} ABSENT")
        else:
            evidence.append(f"{raw_rel} {raw_n}/{'?' if src_n is None else src_n}")
    if evidence:
        parts.append("raw after this run: " + ", ".join(evidence))

    return (
        "; ".join(parts)
        + ". This task is the DAG's only leaf, so Airflow "
        f"{AIRFLOW_LEAF_ONLY_RUN_STATE_DERIVATION} derives the whole run's state from "
        "it — leaf task instances only — and its trigger_rule=all_done deliberately "
        "runs it even after a sibling fails. Without this check the run would report "
        "success over a partial load. Fix the task(s) above and re-run; the DAG run is "
        "failed by the load, not by the reconciliation."
    )


def verify_raw_vs_source(source_days=None, **context) -> None:
    """Fail the ingest when a raw table disagrees with its source relation.

    THREE channels, all reported in one failure (t_fff49913):

    1. EXCESS — the raw table holds MORE rows than its source, INSIDE THE WINDOW
       both layers are required to keep (t_9c97de35). The rule is one-sided on
       purpose. The source is live: it only ever grows while a run is in flight, so
       the source count read *after* the load is always >= the count that was
       available to fetch, and a faithful load can never exceed it. Re-reading a
       page cannot inflate a raw table either — the upsert is keyed on the primary
       key. An excess therefore means exactly one of:

         * the ingest read a different Verisim instance than the one this stack
           owns (t_05b48b69 — 1,136,360 foreign rows against a 98,112-row source),
         * the raw table was loaded from a source that was reloaded underneath it,
         * a future change broke the upsert back into a blind append.

    2. SKEW — the counts AGREE and the rows do not. A count-only check declares
       this "reconciled" forever, and it is the state that let a whole EDW layer
       straddle two source generations: raw_pos.products held 495 rows against a
       495-row source and shared not one primary key. Only a key comparison sees
       it, so when the counts land within KEY_SKEW_TOLERANCE_FRACTION the keys
       are compared too.

    3. MISSING — a registry relation the source cannot be read from. A wiring
       or image problem, not a data problem, and it BLINDS channels 1 and 2 for
       every table whose relation would have answered.

    All three were previously raised one at a time with `missing` first, so a
    contract break hid every excess and every skew behind it (t_fff49913,
    run manual__tc_wm_20261004T111537Z: 6 unreadable inv.* relations reported,
    five excess tables at 9.8x-56xx never mentioned).

    THE WINDOW (t_9c97de35). Both data channels compare inside the span both layers
    are required to keep — `now() - <source retention days>`, the boundary the
    source's own retention policy deletes at — because the raw layer deliberately
    keeps one day MORE (32 against 31, docs/RETENTION.md) and the source half holds
    a parent while an in-window child still names it. Whole-table comparison made
    that arithmetic into a verdict: on test/107 2026-11-16T01:00Z it failed 10 of 41
    tables ("a different generation of the source") where every offending key was
    dated at or below the source's cutoff and none was inside it. A raw key dated
    below the cutoff is reported and never failed; a raw key dated INSIDE it that
    the source does not have still fails, which is the real straddle. Relations with
    no business date (13 dimensions — `UNDATED_RELATIONS`) are compared whole-table,
    because neither layer ages them. `source_days` is the Airflow Variable the
    retention DAG applies, passed in by the operator; the source's own published
    contract can only make the window wider (see `_source_window_days`).

    Shortfalls in COUNT are logged but not failed: a load interrupted by a live
    source is not an invariant violation, and two promo routes used to serve a
    subset of their relation by design (SOURCE_PARTIAL, empty since t_27c2dcf7
    and t_8f7268ae). Partial loads are otherwise fatal in _assert_complete, which
    compares rows written against the API's own total — but note that is inert
    for a route returning a bare list rather than a {data, total} envelope,
    which `/grocery/pos/combo-deals` still does (`/grocery/pos/coupons` stopped
    at verisim 2f38b64 and is reconciled by count now).

    Plus a fourth, orthogonal channel — RUN STATE (t_17137bf4). A task instance
    in this run that is `failed` or `upstream_failed` is checked first and, when
    present, fails this task with the task names and the row counts they left
    behind. It is not a data check: it exists because this task is the DAG's only
    leaf and carries `trigger_rule="all_done"`, so Airflow (3.3.0) derives the
    whole run's state from IT — and a green run over a table that never loaded is
    the one verdict that outranks every finding below. See
    `_run_task_failures` / `_failed_run_message`. The three data channels still
    all run and are still reported in the same failure, so the guard adds a
    message, never a blind spot.
    """
    _assert_api_is_this_source()

    # Read the run's own task instances FIRST, before any data work: with
    # `all_done` every sibling is already terminal, so the answer cannot change
    # while the checks below run — and a run that did not load every table is the
    # reason it will fail, even if every data check passes.
    ti = (context or {}).get("ti")
    run_failures = _run_task_failures(
        context, getattr(ti, "task_id", None) or _VERIFY_TASK_ID
    )
    if run_failures:
        log.error(
            "[verify] RUN STATE: %d task(s) did not complete — %s. This task is the "
            "DAG's only leaf (Airflow %s derives run state from leaves), so it must "
            "fail for the run to report the partial load.",
            len(run_failures),
            "; ".join(f"{tid}={state}" for tid, state in run_failures),
            AIRFLOW_LEAF_ONLY_RUN_STATE_DERIVATION,
        )

    # The window both layers must keep, decided from POLICY (the Variable the
    # retention DAG applies and the bound the source publishes about itself), never
    # from what the two tables happen to hold — an observed min date would let a
    # source that lost history define its own innocence.
    window = _source_window_days(source_days, _source_contract())
    window_days, window_origin = window

    edw = _edw_conn()
    rows = []
    raw_windowed = {}
    try:
        with edw.cursor() as cur:
            # The window this reconciliation counts in, and DELIBERATELY the
            # un-truncated INSTANT form of it (t_b3ab4bc4). `cutoff_sql` defaults to
            # the day grain the retention policy now deletes on, and that is the
            # wrong shape HERE: the parity rule asks "does the EDW hold a key the
            # source lacks, inside the span BOTH layers are required to keep", and
            # the EDW is deliberately one day wider than the source — so the
            # boundary day is out of scope by construction. Truncating this window to
            # a day pulls that whole day in and fails the run on rows the source's
            # own retention legitimately took. Measured on dev/106, 2026-12-07: with
            # a day-truncated window the check failed on exactly the rows the
            # source's instant-grained run had removed four seconds into 2026-11-06
            # (4 `pos.transactions`, 21 `pos.transaction_items`, 34
            # `online.order_events`, 1 ledger row, 1 stockout event, 4 DSD deliveries,
            # and the whole 11-06 day of `inv.sku_demand_daily` — 1,485 rows — whose
            # `demand_date` is midnight). One day inside keeps the window honest and
            # makes no claim about a day this policy does not require.
            cur.execute(f"SELECT "
                        f"{apply_retention.cutoff_sql(window_days, apply_retention.GRAIN_INSTANT)}")
            cutoff = cur.fetchone()[0]
            raw_items = []
            for cfg in TABLE_CONFIGS:
                task_id, raw_schema, raw_table = cfg[0], cfg[2], cfg[3]
                relation = SOURCE_RELATIONS[task_id]
                cur.execute("""
                    SELECT COUNT(*) FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                """, [raw_schema, raw_table])
                raw_n = None
                if cur.fetchone()[0]:
                    cur.execute(f'SELECT COUNT(*) FROM "{raw_schema}"."{raw_table}"')
                    raw_n = cur.fetchone()[0]
                rows.append((task_id, raw_schema, raw_table, relation, raw_n))
                predicate = _RAW_WINDOW_COUNT_SQL.get(f"{raw_schema}.{raw_table}")
                if raw_n is not None and predicate:
                    raw_items.append(
                        (relation, f'"{raw_schema}"."{raw_table}"', predicate))
            raw_windowed = _windowed_counts(cur, raw_items, cutoff)

        src, src_errors = _source_counts([r[3] for r in rows])

        # The key comparison needs BOTH sides open: raw keys from the EDW,
        # source keys from the source DB. A read-only source connection is the
        # same one the reach guard uses (see `_source_conn`).
        log.info("[verify] comparing primary keys for every table whose counts agree "
                 "(tolerance %.1f%% or %d rows)",
                 KEY_SKEW_TOLERANCE_FRACTION * 100, KEY_SKEW_TOLERANCE_FLOOR)
        src_conn = _source_conn()
        try:
            with src_conn.cursor() as cur:
                src_windowed = _windowed_counts(
                    cur,
                    [(rel, rel, _SRC_WINDOW_COUNT_SQL[rel])
                     for rel in src if rel in _SRC_WINDOW_COUNT_SQL],
                    cutoff,
                )
            windowed = {}
            for _task_id, _raw_schema, _raw_table, relation, _raw_n in rows:
                if relation in raw_windowed and relation in src_windowed:
                    windowed[relation] = (raw_windowed[relation], src_windowed[relation])
            key_diffs = _compare_keys(edw, src_conn, rows, src,
                                      cutoff=cutoff, windowed=windowed)
        finally:
            src_conn.close()
    finally:
        edw.close()

    log.info("[verify] window: both layers compared inside the span the source is "
             "required to keep — cutoff %s (%s). %d of %d relation(s) have no business "
             "date and are compared whole-table.",
             cutoff.isoformat(), window_origin,
             sum(1 for r in rows if f"{r[1]}.{r[2]}" in UNDATED_RELATIONS), len(rows))
    log.info("[verify] raw vs source row counts (excess INSIDE the window is the "
             "failure condition; 'out' = rows the count channel does not compare — "
             "dated below the cutoff, or with no readable date)")
    log.info("[verify]   %-32s %-34s %10s %10s %8s %9s",
             "task", "source relation", "raw", "source", "out", "delta")
    for task_id, _, _, relation, raw_n in rows:
        source_n = src.get(relation)
        if source_n is None or raw_n is None:
            log.info("[verify]   %-32s %-34s %10s %10s %8s %9s", task_id, relation,
                     "ABSENT" if raw_n is None else raw_n,
                     "?" if source_n is None else source_n, "-", "-")
            continue
        w_raw = raw_windowed.get(relation)
        w_src = raw_windowed.get(relation) is not None and relation in src_windowed
        in_raw = raw_n if w_raw is None else w_raw
        in_src = source_n if not w_src else src_windowed[relation]
        note = "  <- subset endpoint" if task_id in SOURCE_PARTIAL else ""
        log.info("[verify]   %-32s %-34s %10d %10d %8s %+9d%s",
                 task_id, relation, in_raw, in_src,
                 "-" if w_raw is None else raw_n - w_raw, in_raw - in_src, note)

    excess, missing, skew = _reconcile(rows, src, key_diffs, windowed=windowed)

    # Split the `missing` channel: a relation that is unreadable because THIS
    # SLOT'S SOURCE PREDATES IT, and whose staging model is written to survive the
    # absence, is a DEGRADED fact about the source — the same class the readiness
    # gate classifies (t_d46546ec) — not a wiring defect. Measured on CT106: all
    # six of t_57b1a1ab's vendor relations are `to_regclass`-ABSENT in the source
    # DB, so they land in `missing` even on a perfectly healthy ingest, and the
    # old code raised on them, which kept `grocery_complete_pipeline`'s
    # `ingest` task red and made `transform` (triggered with wait_for_completion)
    # unreachable — the marts could never build. Before t_8a8b798e the gate
    # blocked on the same six, so this channel was never exercised with them in it.
    #
    # They are NOT silently dropped: every one is named in the verdict and in the
    # `ok` line, and the degraded-but-green verdict is only reachable while the
    # OTHER two channels are clean — a degraded slot that also holds an excess or
    # a skew still fails, loudly, with both. So the failure modes this invariant
    # exists to catch (a split-horizon source, a reseed under the raw layer) keep
    # failing on a stale-image slot exactly as before.
    #
    # Keyed raw-relation -> source-relation, because the degrade set is keyed on
    # the RAW name and `missing` holds SOURCE names; they are different string
    # spaces (`raw_inv.suppliers` vs `inv.suppliers`) and matching one against the
    # other would classify nothing.
    degraded_rels = {
        f"{raw_schema}.{raw_table}": relation
        for task_id, raw_schema, raw_table, relation, _raw_n in rows
        if relation in missing and f"{raw_schema}.{raw_table}" in _degrade_class()[0]
    }
    degraded_sources = set(degraded_rels.values())
    missing = [rel for rel in missing if rel not in degraded_sources]

    for entry in skew:
        _tid, raw_rel, rel, raw_d, src_d, raw_only, _src_only = entry[:7]
        aged_only = entry[7] if len(entry) > 7 else set()
        log.error("[verify] SKEW %s vs %s — %d of its %d in-window key(s) are not at "
                  "the source (%d key(s) at the source in the same window)%s: %s",
                  raw_rel, rel, len(raw_only), raw_d, src_d,
                  (f" [{len(aged_only)} further key(s) below the cutoff are expected "
                   f"and are NOT counted]") if aged_only else "",
                  sorted(raw_only)[:KEY_SKEW_NAME_MAX])

    if run_failures or excess or missing or skew:
        # One failure, every channel — the run-state guard first (it names the cause
        # and the tables it left short), then the invariant's own findings. Neither
        # arm hides the other: a failed load on an otherwise-reconciled raw layer
        # says so explicitly instead of reading as a data problem.
        table_state = {
            task_id: (f"{raw_schema}.{raw_table}", raw_n, src.get(relation))
            for task_id, raw_schema, raw_table, relation, raw_n in rows
        }
        parts = []
        if run_failures:
            parts.append(_failed_run_message(run_failures, table_state, len(rows)))
        if excess or missing or skew:
            parts.append(_combined_message(excess, skew, missing, src_errors, len(rows),
                                           window))
        else:
            parts.append(
                f"The invariant's own checks (excess, key skew, contract break) passed "
                f"over all {len(rows)} registry relation(s): this run is failed by the "
                f"load, not by the reconciliation."
            )
        raise RuntimeError(" | ".join(parts))

    if degraded_rels:
        # Loud, and not a failure. An operator reading a green DAG needs to know
        # six marts are holding zero rows because the source does not have the
        # relations at all — not because there are no vendors in the estate.
        log.warning(
            "[verify] DEGRADED: %d of %d source relation(s) do not exist on this "
            "slot's source and their staging models degrade to typed empty sets, "
            "so their loads were skipped and no raw_* table was created: %s. "
            "Every mart over these relations holds ZERO rows — read that as "
            "'this source image predates the relation', never as an empty "
            "business (an absent short-ship feed is not a 100%% fill rate). Fix: "
            "redeploy onto a current verisim image and wipe+reseed the data dir. "
            "This is reported, not tolerated: a slot on a stale image is visibly "
            "degraded rather than silently empty.",
            len(degraded_rels), len(rows),
            "; ".join(f"{raw} <- {rel}" for raw, rel in sorted(degraded_rels.items())),
        )

    log.info("[verify] ok — inside the window the source is required to keep "
             "(%s), every raw table holds no row the source lacks, at or below its "
             "source row count; %d table(s) checked, %d compared whole-table (no "
             "business date), primary keys compared within %.0f%% / %d rows%s",
             window_origin, len(rows), len(UNDATED_RELATIONS),
             KEY_SKEW_TOLERANCE_FRACTION * 100, KEY_SKEW_TOLERANCE_FLOOR,
             f", {len(degraded_rels)} degraded (source predates them)"
             if degraded_rels else "")


# ---------------------------------------------------------------------------
# DAG — group configs by schema, build one TaskGroup per schema
# ---------------------------------------------------------------------------

# Pre-group the table configs by schema label
grouped: dict = defaultdict(list)
for cfg in TABLE_CONFIGS:
    grouped[_schema_group(cfg[0])].append(cfg)

default_args = {"retries": 1}

# DERIVED, never typed by hand (t_b332c9f7). The description used to say "34
# tables, 9 schemas" as a literal, and it was already wrong the moment a card
# added a route — a DAG description that undercounts its own tasks is worse than
# no description, because it reads as a checked fact. Both numbers now come from
# TABLE_CONFIGS, so adding a route updates the sentence in the same commit.
_TABLE_COUNT = len(TABLE_CONFIGS)
_SCHEMA_COUNT = len({c[2] for c in TABLE_CONFIGS})

with build_dag(
    dag_id="grocery_ingest_api",
    description=(
        f"API-based ingestion grocery source → EDW raw "
        f"({_TABLE_COUNT} tables, {_SCHEMA_COUNT} schemas). "
        "Alternative to Meltano tap-postgres. Pass {start_dt, end_dt} params "
        "for incremental backfill override."
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    # LOAD-BEARING — do not remove (t_657cebc3). The ingest truncates before it
    # reloads, so two runs of this DAG destroy each other. This line guards one
    # scheduler; the per-table advisory lock in ingest_table guards the data
    # (a second Airflow, a hand-run loader, the raw-layer recovery recipe).
    max_active_runs=1,
    max_active_tasks=4,
    params={"start_dt": None, "end_dt": None},
    tags=["grocery", "api", "ingest", "granular"],
) as dag:

    # The run's read cut: each route that something references takes the earliest
    # read end of its referencing routes as the end of its own window (see
    # `cut_from` in ingest_table), so the two sides of a foreign key are judged at
    # one instant rather than across a scheduling gap.
    cut_from: dict = {}
    for child_route, parent_route in REFERENCING_ROUTES:
        cut_from.setdefault(parent_route, set()).add(child_route)
    # A snapshot-bound route ends at another route's instant on an edge that is
    # not a foreign key (SNAPSHOT_BOUND_ROUTES): same mechanism, so the route it
    # depends on is read first and the bound is one run's instant rather than a
    # sibling's own start.
    for route, instant_route in SNAPSHOT_BOUND_ROUTES.items():
        cut_from.setdefault(route, set()).add(instant_route)

    ingest_tasks = []
    for schema, table_list in grouped.items():
        with TaskGroup(group_id=f"ingest_{schema}"):
            for (tid, api_path, raw_schema, raw_table, pk_col,
                 strategy, watermark_col, api_start_param, api_end_param) in table_list:
                ingest_tasks.append(PythonOperator(
                    task_id=tid,
                    python_callable=ingest_table,
                    op_kwargs={
                        "task_id": tid,
                        "api_path": api_path,
                        "raw_schema": raw_schema,
                        "raw_table": raw_table,
                        "pk_col": pk_col,
                        "strategy": strategy,
                        "watermark_col": watermark_col,
                        "api_start_param": api_start_param,
                        "api_end_param": api_end_param,
                        "cut_from": sorted(cut_from.get(tid, ())),
                    },
                    execution_timeout=timedelta(minutes=60),
                ))

    # Read order (see REFERENCING_ROUTES): a referencing route finishes reading
    # before the route it references starts, so the referenced route's window
    # covers every parent row its children could have picked up. Airflow
    # dependencies are transitive here, so a chain like
    # `pos_return_items → pos_transaction_items → pos_transactions` is ordered
    # by declaring the two adjacent edges only.
    # TaskGroup namespacing prefixes the task_id (`ingest_pos.pos_transactions`),
    # so key the lookup on the last component — the route name — and assert the
    # mapping is 1:1 so a name collision cannot silently drop an edge.
    by_task_id = {t.task_id.rsplit(".", 1)[-1]: t for t in ingest_tasks}
    assert len(by_task_id) == len(ingest_tasks), "route names collide after TaskGroup prefixes"
    for child_route, parent_route in REFERENCING_ROUTES:
        by_task_id[child_route] >> by_task_id[parent_route]
    # ... and the snapshot-bound route is read after the route whose instant it
    # ends at (SNAPSHOT_BOUND_ROUTES), which is what makes its cut available.
    for route, instant_route in SNAPSHOT_BOUND_ROUTES.items():
        by_task_id[instant_route] >> by_task_id[route]

    # Runs whatever the ingest tasks did (all_done): the invariant exists to
    # fail loudly, so it must not be skipped because a sibling already failed.
    # trigger_rule is a string to avoid importing TriggerRule from a path that
    # moved between Airflow 2 and 3.
    #
    # This task is also the DAG's ONLY leaf, which makes its state the run's state
    # (Airflow 3.3.0 derives run state from leaf task instances). `all_done` is
    # what creates the hole the callable now closes: a failed sibling does not skip
    # this task, so without the run-state channel inside it a failed load leaves the
    # run GREEN (t_17137bf4). Keep `all_done` — an all_success rule would skip the
    # invariant exactly when a partial load most needs measuring — and keep this
    # task the only leaf, or run state stops being decided here.
    verify = PythonOperator(
        task_id=_VERIFY_TASK_ID,
        python_callable=verify_raw_vs_source,
        trigger_rule="all_done",
        # The window both channels compare inside (t_9c97de35). Rendered from the
        # same Variable the retention DAG applies, with the same documented default,
        # so the two DAGs cannot disagree about how long the source keeps a row; an
        # unset Variable on a fresh slot falls back instead of reding the run.
        op_kwargs={
            "source_days": ("{{ var.value.get('" + SOURCE_RETENTION_VARIABLE + "', "
                            + str(apply_retention.DEFAULT_SOURCE_DAYS) + ") }}"),
        },
        execution_timeout=timedelta(minutes=15),
    )
    ingest_tasks >> verify
