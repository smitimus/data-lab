#!/usr/bin/env python3
"""
Incremental watermark tests — the insert clock on the backdated tables, and the
state clock on the mutating one
=================================================================================
Run INSIDE the airflow-worker container (needs airflow importable, and reaches
both the source API and the source DB over the shared network for the live
checks):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_incremental_watermarks.py

No pytest required — plain asserts, exit code 0 = pass.

Supersedes test_incremental_lookback.py (t_4788529f), which pinned the bounded
21-day reach-back `pos_returns` / `pos_return_items` used while their only window
was the backdated `return_dt`.

What it proves, and why each part is load-bearing:

  1. Configuration. Six tables used to watermark on a date column the generator
     backdates. Five of them now watermark on the INSERT clock (`created_at`,
     `DEFAULT NOW()` written by the same statement as the row) and window it with
     `created_after`/`created_before` (verisim `373cbe3` for the returns,
     `4ec85ec` for the POS pair). A refactor that puts any of them back on
     `return_dt` / `transaction_dt` / `placed_dt` silently reintroduces the defect
     this replaced: those columns are stamped with the simulated time a batch
     belongs to, not the moment it was written, so a window anchored at their
     MAX() cannot see the backdated half of a batch. Measured on the dev slot: 53
     of the source's 80 returns in the 2026-09-21T07:08:27Z batch, and 10
     transactions / 129 lines of a POS gap-fill that sat below raw's own
     MAX(transaction_dt) and was the source of a live dbt WARN.

     The sixth, `online_orders`, is on the STATE clock (`updated_at`,
     `updated_after`/`updated_before`) since t_5a16129f, because its status moves
     long after the insert: an insert clock cannot see a state change on a row
     the watermark has passed, and it cannot be bounded by the child's read
     instant without losing the row instead of delaying it. Same shape of check
     (`clock_sets()`), different clock — see section 5 for what is specific to it.

     The three vendor inventory feeds joined this set in t_70051ceb. They always
     watermark on `created_at`; what they lacked was a route that could FILTER it,
     which is item 2's business. `WANT` — the shape all eight `LIVE_ROUTES` entries
     must carry — is the regression pin, and 1h re-states it per feed.

  2. The bounded reach-back is registered for exactly the tables whose window
     cannot be cut on their watermark's clock, and there are two ways to be one
     of those — only the first is registered today. A BACKDATING watermark — the
     column itself moves backwards (`timeclock_events`, `inv_stockout_events`,
     `inv_sku_demand_daily`, t_64da90fb / t_959cd040). And a MISMATCHED CLOCK —
     the watermark is exact and immutable but the route's bound parameter filters
     a different column, so the window is read as a business date while the
     watermark walks the insert clock. The three vendor inventory feeds were that
     second shape (t_bfe3692b: measured on CT107, a today-only window returned 0
     dsd items / 0 deliveries / 88 shorts against the source's 207 / 52 / 2022)
     and they were cured at the source instead: verisim `13cf437` (t_70051ceb)
     gave all three routes `created_after`/`created_before` on their own insert
     clock, so the reach, the backdating-clock declaration and the window-clock
     declaration all came out together — pinned by 1h/1i and 7o, and the live
     filter by 4c. Any entry is a deliberate, documented heal: the one vendor feed
     whose route already filtered its watermark clock (`inv_supplier_credit_memos`,
     `m.created_at::date`) is pinned as a non-entry, and a registration whose
     source insert clock is not declared cannot be guarded at all, so all three
     shapes are pinned here. The reach also has to cover the source's own span of
     the watermark column (4e): a backdated row can be stamped as old as the
     oldest day the source holds.

  3. Behaviour, driven through `ingest_table` with the DB and HTTP seams stubbed
     (no EDW, no source, nothing written):
       - each table fetches `[max(watermark - reach, now - RETENTION_DAYS),
         bound]` on its own configured bound names. The retention floor
         (t_dcc91646) is why the start is not simply the watermark: an OLD
         watermark is read from `now - grocery_retention_raw_days`, and the load
         says so (3a/3a-iii); a FRESH one is passed through untouched and
         silently (3a-ii). Both arms are driven because only one is reachable per
         watermark, and a suite that pins one of them is half a test
         (t_ef10217e);
       - a populated table whose watermark column has not reached the raw table
         yet (the first load after an adoption) falls back to the bounded horizon
         *and says so at WARNING* naming the column, instead of raising
         UndefinedColumn or loading a narrower window;
       - an explicit DAG-param window (`{"start_dt", "end_dt"}`) is passed
         through onto the configured bounds — the documented full reload, and the
         one caveat the config comments carry — except that an as-of or
         snapshot-bound route holds its END at the cluster's instant (5f/6f);
       - the CUT a param-window load hands on is its own read instant, not the
         operator's `end_dt` (5g/5h): `end_dt` is a coverage bound, and a
         2100-01-01 "cut" deletes the as-of bound of every route that takes it
         (t_53815d68). A cut that is not an instant is refused outright (5i/6g);
       - the reach-back mechanism still shifts a window when a table IS
         registered in `INCREMENTAL_LOOKBACK_DAYS`, so the retained branch is
         proven working rather than dead code — and its ARITHMETIC is exercised
         too, by widening the retention window for one drive (2e-iii): with
         retention > reach the subtraction is what the load sends and no floor
         is named. 2d-ii records why no slot is in that state today.

  4. Live contract (needs the source). Every route really declares the bounds its
     config uses **and** really filters on them: FastAPI silently ignores unknown
     query parameters, so a config naming a bound the route does not implement
     looks like a windowed fetch while returning the whole table — the failure
     mode that cost `online_order_items` a run of 43 fake windows. Filtering is
     checked against the source DB, not against the spec: for a CLOSED window
     (`*_before` in the past) the route's advertised `total` must equal the
     source's own SQL count of that window, which a route that ignored the bounds
     cannot match. For the three vendor inventory feeds this is the claim the
     whole change rests on — the route filters its OWN `created_at` — and the
     second window in 4c (`[max-30m, max-15m]`, expected 0) is the one the old
     routes fail, because they accepted the pair and ignored it.

  5. As-of behaviour (t_5a16129f). A route whose rows mutate is bounded by the read
     instant of the child that shares its clock — the cut of the route named in
     `AS_OF_ROUTES[...]["bounded_by"]`, NOT the latest of its children's cuts
     (5b/5d), with a state-clock start (5c), and it refuses to load at all when
     that cut is missing rather than silently widening to its own task start
     (5e). A param-driven reload holds the same bound (5f) and hands that instant
     on as its own cut (5g) — the operator's `end_dt` is a coverage bound, never
     a cut, and the route that PROVIDES the cut says so too (5h). A cut that is
     not an instant (a far-future bound) is refused rather than used as a window
     end (5i). 5j drives the windowed fetcher itself, because `drive()` stubs it:
     a param window now has one naive bound (the operator's start) and one aware
     one (the read instant), and splitting it must not raise.

  6. Snapshot-bound behaviour (t_5a16129f). The insert-clock route of the same
     cluster ends at that same instant (`SNAPSHOT_BOUND_ROUTES`) instead of at its
     own task start, so the rows it loads cannot reference a parent the
     state-bounded window does not carry (6b), while it keeps its own clock and
     watermark (6c) and hands the same instant on (6d). No instant, no load (6e);
     a param-driven reload holds it (6f) and a far-future one is refused (6g).

  7. The reach guard (t_64da90fb). The residue a bounded reach cannot take is
     measured rather than assumed: `_assert_no_stranded_rows` fails the load when
     the source holds a row below the reach that was already written when the run
     read. The pure decision (7a-7c), the query-then-raise behaviour over stubbed
     source/EDW connections (7d-7e), and that the guard is wired into the
     registered table's load — and only that one (7f-7g). The live case it exists
     for was a MATCHED clock_in/clock_out pair that left raw two rows short while
     `assert_timeclock_pairs` passed in both layers: pairing cannot see it, a row
     count can. 7l-7m drive the mismatched-clock form of the guard directly (its
     one shipped instance retired in t_70051ceb), 7n that the load passes the
     registry's clock, and 7o what the three vendor feeds do instead of reaching:
     fetch `[MAX(created_at), now]` unshifted with no business-date bound at all.

  8. The as-of tail repair (t_e20c65d8). An as-of bound is an EXCLUSION on a clock
     that moves, so the rows it excludes have to be loaded straight afterwards or
     the children already read against them dangle. Section 9 pins the two windows
     the repair uses — the parent from the snapshot instant with NO upper bound,
     then the child that shares its clock bounded by an instant captured after that
     read — the FK map it walks, and the guard that fails the load when a child
     still names a parent raw lacks. Measured on CT107 2026-10-25: cut
     19:18:53.753696Z, order 6380 `updated_at` 19:19:23.518891Z, 17 child rows in
     raw naming an order raw did not hold, task exit 0.

 10. The row-clock guard (t_03d5ae59; ceiling t_dd1ed0d8). `completed_dt` is a
     clock, not a sampled duration, so an order is completed inside the source's
     own lifecycle window — never before `placed_dt`, never later than
     `placed_dt + online.max_fulfillment_hours` (24 h) — and raw is all TEXT, so
     it inherits none of the source's enforcement. `_assert_row_clock_order`
     measures both edges of a registered clock band in the relation the load just
     wrote and fails the task with the count, the worst gap and the offending keys
     (10a-10d, 10k-10l); a clean table passes with one query per edge (10e); an
     absent column pair is skipped under the degrade rule (10f); an unregistered
     route is a no-op (10g); an unmeasurable probe fails the load rather than
     reading as clean (10h); every load hands it its own relation, so the
     registry — not the caller — scopes the check (10i-10j); the ceiling is
     compared STRICTLY, so the source's clamp AT the boundary stays legal (10l);
     a pair registered without a span carries no ceiling (10m); and the live band
     holds on both sides of the pipe, source and raw, with the two measurements
     agreeing (10n-10p).
"""
from __future__ import annotations

import importlib.util
import json
import logging
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
sys.path.insert(0, DAGS_DIR)

SOURCE_URL = os.environ.get("VERISIM_API_URL", "http://verisim-grocery:8000")

# task_id -> the route the live checks hit, and the source SQL the window is
# counted with. The header relation's `created_at` is the clock for the five
# POS/online entries; the two item routes join it (neither table has a timestamp
# of its own). The three vendor inventory feeds count their OWN `created_at`,
# which is exactly what their routes filter since t_70051ceb.
# `online_orders` left this set in t_5a16129f — its clock is the STATE clock
# (`updated_at`), see STATE_CLOCK_ROUTES below; it is still configured
# incremental on a clock the generator writes in the same statement as the row.
LIVE_ROUTES = {
    "pos_transactions": (
        "/grocery/pos/transactions",
        "select max(created_at) from pos.transactions",
        "select count(*) from pos.transactions"
        " where created_at >= %(a)s::timestamptz and created_at <= %(b)s::timestamptz",
        "pos.transactions",
    ),
    "pos_transaction_items": (
        "/grocery/pos/transaction-items",
        "select max(created_at) from pos.transactions",
        "select count(*) from pos.transaction_items i"
        " join pos.transactions t using (transaction_id)"
        " where t.created_at >= %(a)s::timestamptz and t.created_at <= %(b)s::timestamptz",
        "pos.transaction_items",
    ),
    "pos_returns": (
        "/grocery/pos/returns",
        "select max(created_at) from pos.returns",
        "select count(*) from pos.returns"
        " where created_at >= %(a)s::timestamptz and created_at <= %(b)s::timestamptz",
        "pos.returns",
    ),
    "pos_return_items": (
        "/grocery/pos/return-items",
        "select max(created_at) from pos.returns",
        "select count(*) from pos.return_items i join pos.returns r using (return_id)"
        " where r.created_at >= %(a)s::timestamptz and r.created_at <= %(b)s::timestamptz",
        "pos.return_items",
    ),
    "online_order_items": (
        "/grocery/online/order-items",
        "select max(created_at) from online.orders",
        "select count(*) from online.order_items i join online.orders o using (order_id)"
        " where o.created_at >= %(a)s::timestamptz and o.created_at <= %(b)s::timestamptz",
        "online.order_items",
    ),
    # The vendor inventory feeds (t_70051ceb). Their routes cut the window on the
    # row's OWN insert clock — `d.created_at`, the ITEM's `i.created_at`,
    # `se.created_at` — so each count is a plain filter on its own table, with no
    # parent join: the item feed's clock is the line's, not the drop's. Before
    # that commit these three were windowed on the BUSINESS date
    # (`d.delivery_date`, `se.event_dt`), which is what made a late-inserted row
    # unreachable and what 4c below proves is no longer the case.
    "inv_dsd_deliveries": (
        "/grocery/inventory/dsd-deliveries",
        "select max(created_at) from inv.dsd_deliveries",
        "select count(*) from inv.dsd_deliveries"
        " where created_at >= %(a)s::timestamptz and created_at <= %(b)s::timestamptz",
        "inv.dsd_deliveries",
    ),
    "inv_dsd_delivery_items": (
        "/grocery/inventory/dsd-delivery-items",
        "select max(created_at) from inv.dsd_delivery_items",
        "select count(*) from inv.dsd_delivery_items"
        " where created_at >= %(a)s::timestamptz and created_at <= %(b)s::timestamptz",
        "inv.dsd_delivery_items",
    ),
    "inv_short_ship_events": (
        "/grocery/inventory/short-ship-events",
        "select max(created_at) from inv.short_ship_events",
        "select count(*) from inv.short_ship_events"
        " where created_at >= %(a)s::timestamptz and created_at <= %(b)s::timestamptz",
        "inv.short_ship_events",
    ),
}

# The routes whose rows MUTATE after insert watermark on the clock that moves
# with the mutation instead (t_5a16129f, AS_OF_ROUTES in the DAG). Same shape of
# check — configured on its clock, bounded by the child's read instant — but the
# window is anchored on `updated_at`, so a state change is a delta and an old row
# is never left stale.
STATE_CLOCK_ROUTES = {
    "online_orders": (
        "/grocery/online/orders",
        "select max(updated_at) from online.orders",
        "select count(*) from online.orders"
        " where updated_at >= %(a)s::timestamptz and updated_at <= %(b)s::timestamptz",
        "online.orders",
    ),
}

# The insert-clock shape every entry in LIVE_ROUTES must be configured with —
# including the three vendor inventory feeds, whose routes only started serving
# it in verisim 13cf437 (t_70051ceb). This is the regression pin: a table whose
# route offers an insert-clock window and is configured back onto
# `start_date`/`start_dt` has traded an exact delta for a reach again.
WANT = ("incremental", "created_at", "created_after", "created_before")

# The state-clock shape the mutating tables must be configured with.
WANT_STATE = ("incremental", "updated_at", "updated_after", "updated_before")

# The backdating date columns that must NOT drive a watermark on these tables.
BACKDATING = {"return_dt", "transaction_dt", "placed_dt"}

# The business-date window each route still offers, which the insert-clock move
# did NOT take away: verisim added the pair additively, and a caller may still
# ask for `delivery_date` / `event_dt`. The DAG no longer sends it (its window is
# the insert clock), but the route must keep declaring it — dropping it would be
# a source-contract change nobody asked for. Checked live as 4b.
BUSINESS_BOUNDS = {
    "inv_short_ship_events": ("start_dt", "end_dt"),
    "inv_dsd_deliveries": ("start_date", "end_date"),
    "inv_dsd_delivery_items": ("start_date", "end_date"),
}
DEFAULT_BUSINESS_BOUNDS = ("start_dt", "end_dt")

# The reach registry with the reason each entry needs one (t_bfe3692b):
#   task_id                watermark    start param   end param     clock the      kind
#                                                                window is CUT on
# There are exactly two reasons a window cannot reach a row the source wrote:
#   'backdating' — the watermark IS the clock the window is cut on, and that clock
#                  moves backwards (the generator stamps a batch with the instant it
#                  is simulating, which for a backfill hour is in the past);
#   'mismatched' — the watermark is exact and immutable, but the route's bound
#                  parameter filters a DIFFERENT column, so the number computed
#                  from the watermark is read as a business date.
# Both need the same heal; neither is expressible as "the watermark is created_at".
#
# EVERY entry below is 'backdating' today. The three vendor inventory feeds were
# the only 'mismatched' instance, and they left this registry when their routes
# gained the insert-clock window (verisim 13cf437 / t_70051ceb) — see 1h/1i. The
# 'mismatched' machinery (the pair form in REACH_WINDOW_CLOCKS and the guard's
# `window_clock`) stays: the shape has recurred twice, and 7l/7m still drive it.
REACH_SHAPES = {
    "timeclock_events":     ("event_dt",    "start_dt",   "end_dt",   "event_dt",
                             "backdating"),
    "inv_stockout_events":  ("event_dt",    "start_dt",   "end_dt",   "event_dt",
                             "backdating"),
    "inv_sku_demand_daily": ("demand_date", "start_date", "end_date", "demand_date",
                             "backdating"),
}

# The three vendor inventory feeds that used to register a reach, named so the
# retirement is checked directly rather than inferred from an empty set
# (t_70051ceb). `INCREMENTAL_LOOKBACK_DAYS`, `BACKDATING_SOURCE_CLOCKS` and
# `REACH_WINDOW_CLOCKS` are cross-checked at DAG parse time, so a *partial*
# re-registration fails there — but a fully re-added 365-day reach would parse
# fine, and 2a would only notice the missing justification tuple. 1i names them.
RETIRED_REACHES = ("inv_dsd_deliveries", "inv_dsd_delivery_items",
                   "inv_short_ship_events")

PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *a, **k):
        return None

    def fetchone(self):
        return (None,)

    def fetchall(self):
        return []


class _FakeConn:
    """Enough connection for the incremental path: no DDL, no reads."""

    def cursor(self):
        return _FakeCursor()

    def commit(self):
        pass

    def close(self):
        pass


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


class _ScriptedCursor:
    """Cursor for the reach guard: fetches pop its connection's answer queue.

    `fetchone` answers a scalar count, `fetchall` a scripted list of row-tuples
    (the guard's "name the rows" query) — each answer is one queue entry.
    """

    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.queries.append((sql, params))

    def fetchone(self):
        return self.conn.answers.pop(0)

    def fetchall(self):
        return self.conn.answers.pop(0)


class _ScriptedConn:
    """A stub connection whose cursors answer from a scripted queue of rows.

    Used for the reach guard, which needs a source connection and the EDW one:
    nothing is written, and each fetch returns the next scripted entry (a tuple
    for `fetchone`, a list of tuples for `fetchall`), so the check can drive the
    count/compare/raise path without a database.
    """

    def __init__(self, answers):
        self.answers = list(answers)
        self.queries = []
        self.closed = False
        self.rolled_back = False

    def cursor(self):
        return _ScriptedCursor(self)

    def close(self):
        self.closed = True

    def rollback(self):
        # The reach guard rolls back after an unreadable relation so a failed
        # statement cannot leave every later query on this connection in
        # InFailedSqlTransaction; the stub records it so a check can prove the
        # rollback happened rather than assuming it.
        self.rolled_back = True

    def set_session(self, **kwargs):
        pass


# The bounds the routes declare in /openapi.json (checked live as check 4a).
ROUTE_PARAMS = {"start_dt", "end_dt", "created_after", "created_before",
                "updated_after", "updated_before"}

# (label, routes, the shape their config must have) — the two clock kinds this
# suite guards. Insert clock first: it is the set the rest of the file is about.
def clock_sets():
    return (("insert clock", LIVE_ROUTES, WANT),
            ("state clock", STATE_CLOCK_ROUTES, WANT_STATE))


def as_of_kwargs(mod, task_id, cut_instant, sibling_instant=None):
    """The DAG body's cut wiring for one route, in the form `drive` takes it.

    Empty for the ordinary routes (they take their own task start as the window
    end). For an as-of route: every child it declares as a cut provider, with the
    named `bounded_by` returning `cut_instant` — and any sibling child returning
    `sibling_instant`, which the route must NOT take (see section 5b). For a
    snapshot-bound route: the one route whose instant it ends at (section 6).
    """
    snap = dict(getattr(mod, "SNAPSHOT_BOUND_ROUTES", {}) or {})
    if task_id in snap:
        provider = snap[task_id]
        return {"cut_from": [provider], "cuts": {provider: cut_instant}}
    decl = dict(getattr(mod, "AS_OF_ROUTES", {}) or {})
    if task_id not in decl:
        return {}
    provider = decl[task_id]["bounded_by"]
    children = [c for c, p in mod.REFERENCING_ROUTES if p == task_id]
    cuts = {c: cut_instant for c in children}
    if sibling_instant is not None:
        cuts.update({c: sibling_instant for c in children if c != provider})
    return {"cut_from": children, "cuts": cuts}


def drive(mod, task_id, watermark, params=None, raw_cols=None, log_capture=None,
          cut_from=None, cuts=None, capture=None, expect_error=False):
    """Run ingest_table's window computation for one configured entry, DB + HTTP stubbed.

    The entry is looked up in TABLE_CONFIGS and driven with its own strategy,
    watermark column and bound names, so the test exercises the configuration
    that ships rather than a hand-built tuple. `raw_cols` overrides the raw
    table's column list — that is what decides between the watermark branch and
    the transition fallback.

    `cut_from` / `cuts` emulate the DAG body: the routes this one takes its read
    cut from, and the instant each returned. Without them the cut path is
    skipped entirely (an as-of route refuses to run that way — see section 5).

    Returns the `fetch_params` the loader would have sent to the API. `capture`,
    if given, is filled with the same plus the task's returned read cut and any
    exception raised (with `expect_error`, which is how the as-of refusal is
    asserted).
    """
    captured = {}
    saved = {name: getattr(mod, name) for name in (
        "_edw_conn", "_acquire_table_lock", "_ensure_schema",
        "_raw_columns", "_get_watermark", "_route_query_params",
        "_effective_limit", "_probe_window", "_fetch_all", "_fetch_pages",
        "_assert_no_stranded_rows", "_repair_as_of_gap",
        "_assert_as_of_children_resolve", "_assert_row_clock_order",
    )}

    # The reach guard is stubbed, not skipped: whether a load runs it at all is
    # part of what this suite pins (section 7f/7g). Its own behaviour is driven
    # directly in 7d/7e.
    guard_calls = []

    def fake_guard(*args, **kwargs):
        # `args` keeps the existing positional assertions readable; the keyword
        # `window_clock` is the clock the reach was subtracted on and is checked
        # in 7m, because passing it is what makes the guard measure the right one.
        guard_calls.append(args)
        captured.setdefault("guard_kwargs", []).append(dict(kwargs))

    def fake_fetch_all(path, params, start_key, end_key, single_limit=None,
                       ledger=None):
        # `ledger` is the shortfall diagnostic's per-leaf record (t_4fd1809a); the
        # stub drives no leaves, so there is nothing to record into it.
        captured["fetch_params"] = dict(params)
        return iter(())

    def fake_fetch_pages(path, params, max_page_fetch=None):
        captured["fetch_params"] = dict(params)
        return iter(())

    cfg = next(c for c in mod.TABLE_CONFIGS if c[0] == task_id)
    (_tid, api_path, raw_schema, raw_table, pk_col,
     strategy, watermark_col, api_start_param, api_end_param) = cfg

    cf = tuple(cut_from or ())
    cut_by_route = dict(cuts or {})

    class _FakeTask:
        """Only `task_id` is read off a DAG task (the XCom key resolution)."""

        def __init__(self, name):
            self.task_id = f"ingest.{name}"

    class _FakeDag:
        tasks = [_FakeTask(name) for name in sorted(set(cf) | set(cut_by_route))]

    class _FakeTi:
        def xcom_pull(self, task_ids=None, **kwargs):
            # Aligned with the request, the way Airflow returns it.
            return [{"cut": cut_by_route.get(tid.rsplit(".", 1)[-1])}
                    for tid in (task_ids or [])]

    mod._edw_conn = lambda: _FakeConn()
    mod._acquire_table_lock = lambda *a, **k: None
    mod._ensure_schema = lambda *a, **k: None
    # A populated table: the column list is what decides whether the watermark
    # branch (below) or the transition fallback is taken. For a COMPOSITE key
    # the synthetic list has to spell out every component — `[pk_col, …]` would
    # put a tuple in the column list and the table would then read as missing
    # its own key, which is exactly the "wrong schema, drop it" branch.
    cols = raw_cols if raw_cols is not None else list(mod._pk_cols(pk_col)) + [watermark_col]
    mod._raw_columns = lambda *a, **k: list(cols)
    mod._get_watermark = lambda *a, **k: watermark
    mod._route_query_params = lambda path: set(ROUTE_PARAMS)
    mod._effective_limit = lambda *a, **k: 1000
    mod._probe_window = lambda *a, **k: None
    mod._fetch_all = fake_fetch_all
    mod._fetch_pages = fake_fetch_pages
    mod._assert_no_stranded_rows = fake_guard

    # The as-of tail repair (section 9) runs after the load, i.e. after the
    # `fetch_params` above were captured. Sections 5/6 measure the main window, so
    # the repair is stubbed here and driven on its own below — otherwise the fake
    # `_fetch_all` would report the repair's window as the load's.
    repair_calls = []

    def fake_repair(task_id, as_of, read_cut, conn):
        repair_calls.append({"task_id": task_id, "as_of": dict(as_of),
                             "read_cut": read_cut})
        return {"parents": 0, "children": 0, "child_route": as_of["bounded_by"],
                "orphans_before": {}}

    mod._repair_as_of_gap = fake_repair
    mod._assert_as_of_children_resolve = lambda *a, **k: None

    # The row-clock guard (section 10) also runs after the load. Stubbed here so
    # the window tests do not need a real relation — whether a load runs it at all
    # is pinned in 10f/10g, its own behaviour in 10b–10e.
    clock_calls = []

    def fake_clock(task_id, conn, raw_schema, raw_table):
        clock_calls.append((task_id, raw_schema, raw_table))

    mod._assert_row_clock_order = fake_clock
    if log_capture is not None:
        logging.getLogger("gia_watermarks").addHandler(log_capture)
    try:
        result = mod.ingest_table(
            task_id=task_id, api_path=api_path,
            raw_schema=raw_schema, raw_table=raw_table, pk_col=pk_col,
            strategy=strategy, watermark_col=watermark_col,
            api_start_param=api_start_param, api_end_param=api_end_param,
            cut_from=cf, params=params or {},
            dag=_FakeDag(), ti=_FakeTi(),
        )
        captured["cut"] = (result or {}).get("cut")
    except Exception as exc:  # noqa: BLE001 — the caller decides
        if not expect_error:
            raise
        captured["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if log_capture is not None:
            logging.getLogger("gia_watermarks").removeHandler(log_capture)
        for name, fn in saved.items():
            setattr(mod, name, fn)
    captured["guard_calls"] = guard_calls
    captured["repair_calls"] = repair_calls
    captured["clock_calls"] = clock_calls
    if capture is not None:
        capture.update(captured)
    return captured.get("fetch_params", {})


def source_conn(mod):
    import psycopg2
    conn = psycopg2.connect(**mod.VERISIM_DB)
    conn.set_session(readonly=True)
    return conn


def api_total(path, params):
    url = f"{SOURCE_URL}{path}?{urllib.parse.urlencode({**params, 'limit': 1, 'offset': 0})}"
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r).get("total")


# ---------------------------------------------------------------------------
# The retention floor (t_dcc91646), and the window start it decides
# ---------------------------------------------------------------------------
# `ingest_table` floors EVERY window it builds — the watermark delta, the reach,
# both fallbacks and a DAG-param start — at `now - grocery_retention_raw_days`:
# raw may not hold a row older than the policy window, and a load that reads
# below it re-creates rows whose parent retention has already deleted. So the
# start a load requests is `max(watermark - reach, now - RETENTION_DAYS)`, and
# an expectation of the bare watermark is only right on a slot where the floor
# does not bind — never, for a fixture watermark older than the policy window.
#
# The expectations below therefore come from the LOADER's own floor, not from a
# re-derived copy of the arithmetic, and both arms are driven: the OLD fixture
# watermark (2026-09-21), where the floor binds and the load must read from it
# and say so, and a FRESH one (yesterday), where it does not bind and the
# watermark must go through untouched and silently. A flat expectation — always
# the floor, or always the watermark — reddens on the other arm.

def retention_floor(mod):
    """The floor the running loader applies, read from the loader itself."""
    return mod._retention_floor()


def floor_start(mod, watermark, reach_days=0):
    """`max(watermark - reach_days, now - RETENTION_DAYS)` — `ingest_table`'s rule."""
    start, _ = mod._parse_window(watermark)
    return max(start - timedelta(days=reach_days), mod._retention_floor())


def start_is(mod, got, want, tolerance=timedelta(seconds=120)):
    """True when the requested `got` start is `want`, up to clock drift.

    The floor is `now - N days`, evaluated by the loader a moment before this
    comparison, so two calls are never equal to the microsecond. `tolerance`
    covers that, and the day-truncation of a `*_date` bound (no route driven
    here takes one — every bound below is ISO).
    """
    if not isinstance(got, str) or not got:
        return False
    try:
        start, _ = mod._parse_window(got)
    except (TypeError, ValueError):
        return False
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    return abs(start - want) <= tolerance


def main():
    gia = load(f"{DAGS_DIR}/grocery_ingest_api.py", "gia_watermarks")

    configs = {c[0]: c for c in gia.TABLE_CONFIGS}
    lookback = gia.INCREMENTAL_LOOKBACK_DAYS
    sets = clock_sets()

    # ------------------------------------------------------------------
    # 1. configuration — eight tables on the insert clock, one on the state clock
    # ------------------------------------------------------------------
    for label, routes, want in sets:
        for task_id in routes:
            cfg = configs.get(task_id)
            check(f"1a {task_id} is configured", cfg is not None)
            if cfg is None:
                continue
            got = (cfg[5], cfg[6], cfg[7], cfg[8])
            check(f"1b {task_id} is incremental on the {label} "
                  f"(strategy, watermark, bounds) == {want}", got == want, f"got={got}")
            check(f"1c {task_id} does not watermark on a backdating date column",
                  cfg[6] not in BACKDATING and cfg[7] not in ("start_dt", "end_dt"),
                  f"watermark={cfg[6]} bounds={cfg[7]}/{cfg[8]}")

    check("1d every registry entry carries a 9-field config",
          all(len(c) == 9 for c in gia.TABLE_CONFIGS))
    check("1e no table is configured `incremental` without a watermark column",
          all(c[6] for c in gia.TABLE_CONFIGS if c[5] == "incremental"))
    # 1f used to say "created_at is not a backdating watermark — no entry reaches
    # back of it", and that is the assertion t_bfe3692b falsified: a registered
    # table may watermark on `created_at` precisely BECAUSE its route's filter is
    # on another clock. The reachable question is not which column the watermark
    # is, it is whether the window can be cut on it — so the shape is declared per
    # table in REACH_SHAPES and this check reads the declaration rather than
    # guessing from the column name.
    check("1f every registered reach declares one of the two reasons a window "
          "cannot reach a row, and its columns match that reason",
          all(kind in ("backdating", "mismatched")
              and (filt != wm if kind == "mismatched" else filt == wm)
              for wm, _sp, _ep, filt, kind in REACH_SHAPES.values()),
          str({t: v for t, v in REACH_SHAPES.items()
               if (v[3] != v[0]) != (v[4] == "mismatched")}))
    check("1g the as-of declaration names the config the route really has",
          all((configs.get(r, (None,) * 9)[5], configs.get(r, (None,) * 9)[6],
               configs.get(r, (None,) * 9)[7], configs.get(r, (None,) * 9)[8])
              == ("incremental", d.get("state_clock"), *d.get("bounds", ()))
              for r, d in (getattr(gia, "AS_OF_ROUTES", {}) or {}).items()),
          str(getattr(gia, "AS_OF_ROUTES", None)))
    # 1h. THE REGRESSION THIS CHANGE EXISTS FOR (t_70051ceb): the three vendor
    # inventory feeds cut their window on the insert clock, because that is what
    # their routes now offer. A window named `start_date` / `start_dt` there goes
    # back to filtering a BUSINESS date while the watermark walks the insert
    # clock — a row inserted late for an earlier business day then sits below the
    # watermark forever, which is the loss t_bfe3692b measured (25 items / 216
    # shorts) and the reason a 365-day reach had to be paid for. Reverting any one
    # of these tuples fails here.
    for task_id in RETIRED_REACHES:
        cfg = configs.get(task_id, (None,) * 9)
        check(f"1h {task_id} cuts its window on the insert clock "
              f"(strategy, watermark, bounds) == {WANT}",
              tuple(cfg[5:9]) == WANT, f"got={tuple(cfg[5:9])}")

    # 1i. ...and with the window exact, the reach and its two supporting
    # registrations are gone together. The three dicts are cross-checked at parse
    # time, so this is also the statement that the DAG parses because they were
    # removed as a set rather than one at a time.
    leaked = [f"{task_id}:{dict_name}"
              for task_id in RETIRED_REACHES
              for dict_name, registry in (
                  ("INCREMENTAL_LOOKBACK_DAYS",
                   getattr(gia, "INCREMENTAL_LOOKBACK_DAYS", {})),
                  ("BACKDATING_SOURCE_CLOCKS",
                   getattr(gia, "BACKDATING_SOURCE_CLOCKS", {})),
                  ("REACH_WINDOW_CLOCKS",
                   getattr(gia, "REACH_WINDOW_CLOCKS", {})),
              )
              if task_id in registry]
    check("1i no vendor inventory feed carries a reach, a backdating clock or a "
          "window clock any more", not leaked, str(leaked))

    # ------------------------------------------------------------------
    # 2. the bounded reach-back: registered for exactly the tables that need it
    # ------------------------------------------------------------------
    # t_64da90fb. The registry was empty while every table with a backdating
    # watermark sat on its route's insert clock.
    #
    # t_959cd040 added two more and t_bfe3692b added the three vendor feeds; those
    # three LEFT again in t_70051ceb, when verisim gave their routes the
    # insert-clock window (`created_after`/`created_before`), so the membership is
    # three: what matters is the shape of the requirement, not the size of the set.
    # A table qualifies when its window cannot be cut on the clock its watermark
    # moves on — today that means a BACKDATING business clock the source writes
    # below itself (`timeclock_events` on event_dt, `inv_stockout_events` on
    # event_dt, `inv_sku_demand_daily` on demand_date). The other qualifying shape
    # — watermark on the insert clock while the route's bound parameter filters a
    # business column — is what the vendor feeds were, and the fix for it is
    # source-side: a route that can name its own clock needs no reach at all.
    #
    # So this pins the RULE, not a literal member list, because the literal form
    # fails the moment another table legitimately qualifies — and a test that
    # must be edited to record a correct change is a test that will be edited to
    # accommodate an incorrect one. What it still forbids is a registration whose
    # window IS on its watermark's clock (a reach there would re-widen a window
    # that is already exact and re-read history for nothing): 1f reads the
    # declared shapes, and 2e pins the one vendor feed that must stay out.
    check("2a the reach-back is registered for exactly the tables whose window "
          "cannot be cut on their watermark, each with its route's own bound names",
          all(configs.get(t, (None,) * 9)[5:9] == ("incremental", wm, sp, ep)
              for t, (wm, sp, ep, _filt, _kind) in REACH_SHAPES.items())
          and set(lookback) == set(REACH_SHAPES),
          f"registered={sorted(lookback)} expected={sorted(REACH_SHAPES)}")
    # ...and no table outside that set snuck in undeclared: a new entry needs a
    # tuple here and a justification in TABLE_CONFIGS, not just a dict key.
    check("2a' every registered reach has a tuple here justifying it",
          set(lookback) <= set(REACH_SHAPES),
          str(sorted(set(lookback) - set(REACH_SHAPES))))
    # The one vendor feed whose window IS its watermark's clock, pinned as a
    # non-entry: its route filters `m.created_at::date`, so the start bound is the
    # watermark's own date and the day is re-read without a reach. Registering it
    # would be the harmless-looking mistake — 365 days of a 746-row table on every
    # run to buy nothing — and 2a would call it a missing tuple.
    check("2e the vendor feed whose route filters its watermark clock carries no "
          "reach",
          "inv_supplier_credit_memos" not in lookback
          and configs.get("inv_supplier_credit_memos", (None,) * 9)[5:9]
          == ("incremental", "created_at", "start_date", "end_date"),
          str(configs.get("inv_supplier_credit_memos")))
    # Every registered reach must name the column its window is cut on. The guard
    # subtracts the reach from a watermark and then compares source rows against
    # `window_start`; comparing the WATERMARK column there is only right when the
    # window is cut on it. On the vendor feeds it is not, and measuring the
    # watermark clock instead asks "is the source older than a year" — always no —
    # so the guard would report ok over the exact rows no window can carry
    # (t_bfe3692b). The declaration is what the load passes in.
    # The declaration is a PAIR: (the expression the source is compared on, the raw
    # column that carries the same value). They differed for one of the retired
    # entries — inv.dsd_delivery_items has no delivery_date of its own, so its
    # source side was a correlated lookup of the parent's — and a bare column name
    # there was a hard UndefinedColumn at load time rather than a quiet
    # mis-measure, which is what 4f proves against the live source for whichever
    # expressions are registered.
    check("2f every registered reach declares the clock its window is cut on, the "
          "raw column that carries it matches the registry, and the source side is "
          "either that column or an expression",
          all(isinstance(gia.REACH_WINDOW_CLOCKS.get(t), tuple)
              and len(gia.REACH_WINDOW_CLOCKS[t]) == 2
              and gia.REACH_WINDOW_CLOCKS[t][1] == shape[3]
              and gia.REACH_WINDOW_CLOCKS[t][0]
              for t, shape in REACH_SHAPES.items())
          and set(gia.REACH_WINDOW_CLOCKS) == set(REACH_SHAPES),
          str({t: (gia.REACH_WINDOW_CLOCKS.get(t), REACH_SHAPES[t][3])
               for t in REACH_SHAPES
               if not isinstance(gia.REACH_WINDOW_CLOCKS.get(t), tuple)
               or len(gia.REACH_WINDOW_CLOCKS[t]) != 2
               or gia.REACH_WINDOW_CLOCKS[t][1] != REACH_SHAPES[t][3]}))
    cfg = configs.get("timeclock_events", (None,) * 9)
    check("2b the registered table is the backdating one (watermark event_dt, "
          "date-column bounds, no insert clock of its own)",
          (cfg[5], cfg[6], cfg[7], cfg[8])
          == ("incremental", "event_dt", "start_dt", "end_dt"),
          f"{cfg[5:9]}")
    check("2c every registered table declares its source insert clock — the guard "
          "cannot measure the residue without one",
          all(t in gia.BACKDATING_SOURCE_CLOCKS for t in lookback),
          str(gia.BACKDATING_SOURCE_CLOCKS))
    check("2d the reach is at least this DAG's own history horizon (1 year), so it "
          "covers any source younger than that",
          bool(lookback) and all(d >= 365 for d in lookback.values()), str(lookback))
    # 2d-ii. The consequence, said out loud because it is structural rather than a
    # stale expectation (t_ef10217e): every registered reach is LONGER than the
    # retention window, so `max(watermark - reach, now - RETENTION_DAYS)` is the
    # floor for any watermark older than the policy window — for a table loaded
    # an hour ago as much as for a month-old one. The reach is therefore inert as
    # a fetch widener BY CONSTRUCTION. It is kept, and NOT derived from the
    # retention policy, for the two jobs it still does: it bounds the band
    # `[floor, window start)` that `_assert_no_stranded_rows` measures (7d/7e),
    # and it covers the source's whole span of the watermark clock (4e). Deriving
    # it from retention would make both of those vacuous.
    check("2d-ii every registered reach is longer than the retention window, so the "
          "floor — not the reach — sets the fetch start; the reach still bounds the "
          "stranded-row band and the source's span",
          all(d > gia._retention_floor_days() for d in lookback.values()),
          f"reach={lookback} retention={gia._retention_floor_days()}d")

    # Two fixtures, because only ONE arm of the floor is reachable per watermark:
    # an OLD watermark the floor clamps, and a FRESH one it leaves alone.
    # `cut_now` is the read instant an as-of or snapshot-bound route is handed —
    # in production that is the sibling's read, i.e. now, never a neighbour of a
    # stale watermark (pairing the two would invert the window).
    wm = "2026-09-21T00:59:45.810233-04:00"
    wm_fresh = (datetime.now(timezone.utc)
                - timedelta(days=1)).replace(microsecond=0).isoformat()
    cut_now = (datetime.now(timezone.utc)
               - timedelta(minutes=2)).replace(microsecond=0).isoformat()

    # The mechanism, driven on the table that actually uses it: the window is
    # [max(watermark - reach, floor), now]. (It used to be proven on a hand-picked
    # stand-in because the registry was empty; now the shipped registration is the
    # proof.)
    cap = _Capture()
    got = drive(gia, "timeclock_events", wm, log_capture=cap)
    want_start = floor_start(gia, wm, lookback["timeclock_events"])
    want_reach = (datetime.fromisoformat(wm)
                  - timedelta(days=lookback["timeclock_events"])).isoformat()
    check("2e the registered table fetches [max(watermark - reach, retention "
          "floor), now]",
          start_is(gia, got.get("start_dt"), want_start),
          f"start_dt={got.get('start_dt')} want={want_start.isoformat()}")
    # ... and the branch that subtracts a reach says which bound won: it names the
    # start the reach produced, the policy window, and the start it read instead.
    # 2d-ii says the floor always wins for this reach; this is the loader SAYING so.
    floor_lines = [r.getMessage() for r in cap.records
                   if "retention floor" in r.getMessage()]
    check("2e-ii ... and the reach branch says the floor won, naming the start the "
          "reach produced (`watermark - reach`) and the policy window",
          len(floor_lines) == 1 and "reach window" in floor_lines[0]
          and want_reach in floor_lines[0]
          and f"{gia._retention_floor_days()} day(s)" in floor_lines[0],
          " | ".join(floor_lines)[:300] or "no floor line logged")
    # 2e-iii. The OTHER arm of the same branch, reachable only on a slot whose
    # retention window is WIDER than the reach (none is, by 2d-ii): then
    # `watermark - reach` is above the floor and the subtraction itself is what
    # the load sends, with no floor line. Without this the arithmetic that the
    # reach exists for is unobservable — which is the state t_ef10217e found.
    saved_floor = gia._retention_floor
    setattr(gia, "_retention_floor",
            lambda: datetime.now(timezone.utc) - timedelta(days=1200))
    try:
        cap = _Capture()
        got = drive(gia, "timeclock_events", wm, log_capture=cap)
    finally:
        setattr(gia, "_retention_floor", saved_floor)
    check("2e-iii with a retention window wider than the reach, the reach is what "
          "the load sends — the subtraction is exercised, not just floored",
          got.get("start_dt") == want_reach
          and not [r for r in cap.records if "retention floor" in r.getMessage()],
          f"start_dt={got.get('start_dt')} want={want_reach}")

    # ------------------------------------------------------------------
    # 3. behaviour — the window the loader actually requests
    # ------------------------------------------------------------------
    # The end bound is driven with the cut the DAG body would supply: empty for
    # the ordinary routes (they end at their own task start), the child's instant
    # for an as-of route — a read instant, i.e. now (`cut_now`).
    for label, routes, want in sets:
        for task_id in routes:
            start_param, end_param = configs[task_id][7], configs[task_id][8]
            got = drive(gia, task_id, wm, **as_of_kwargs(gia, task_id, cut_now))
            check(f"3a {task_id} fetches [max(watermark, retention floor), now] on "
                  f"its configured bounds — the stale watermark is floored, not sent",
                  start_is(gia, got.get(start_param),
                           max(datetime.fromisoformat(wm), retention_floor(gia)))
                  and end_param in got
                  and "start_dt" not in got and "end_dt" not in got,
                  str(got))
            end = got.get(end_param, "")
            check(f"3b {task_id} keeps the end bound after the watermark",
                  end and datetime.fromisoformat(end) > datetime.fromisoformat(wm),
                  f"{end_param}={end}")
        # 3a-ii. The other arm. A watermark INSIDE the retention window is sent
        # untouched and logs nothing: the floor is a lower bound, not a
        # reformatting. This is what a flat "always the floor" expectation
        # reddens on, and it is the arm every ordinary daily run takes.
        for task_id in routes:
            start_param, end_param = configs[task_id][7], configs[task_id][8]
            cap = _Capture()
            got = drive(gia, task_id, wm_fresh, log_capture=cap,
                        **as_of_kwargs(gia, task_id, cut_now))
            shifts = [r.getMessage() for r in cap.records
                      if "retention floor" in r.getMessage()]
            check(f"3a-ii {task_id} with a FRESH watermark sends it unshifted and "
                  f"logs no floor shift",
                  got.get(start_param) == wm_fresh
                  and end_param in got and not shifts,
                  f"{start_param}={got.get(start_param)} want={wm_fresh} "
                  f"floor_lines={len(shifts)}")

    # 3a-iii. And when it does bite, it says so: the requested start, the policy
    # window and the start it read instead. A silent shift is a window an
    # operator cannot recognise in the task log.
    cap = _Capture()
    drive(gia, "pos_transactions", wm, log_capture=cap)
    named = [r.getMessage() for r in cap.records if "retention floor" in r.getMessage()]
    check("3a-iii a floored watermark window says so — naming the requested start, "
          "the policy window and the start it read instead",
          len(named) == 1 and wm in named[0]
          and f"{gia._retention_floor_days()} day(s)" in named[0]
          and "watermark window" in named[0],
          " | ".join(named)[:300] or "no floor line logged")

    # A populated table whose watermark column has not reached the raw table yet
    # (the first load after an adoption) cannot watermark: it must fall back —
    # visibly — rather than raise UndefinedColumn or load a narrower window.
    # It fired for `pos_return_items` (t_b474c79e) and for the online pair
    # (t_886f7d67); the POS pair was healed before its switch, so it never did.
    # `online_order_events` takes it on the first run after t_5a16129f (its
    # `created_at` is new in the payload) and `online_orders` on its first run
    # after the clock moved to `updated_at`.
    for label, routes, want in sets:
        for task_id in routes:
            cfg = configs[task_id]
            cap = _Capture()
            got = drive(gia, task_id, wm, raw_cols=[cfg[4], "some_date_col"],
                        log_capture=cap, **as_of_kwargs(gia, task_id, cut_now))
            start_param = cfg[7]
            start = got.get(start_param, "")
            # The fallback horizon is 365 days, i.e. also below the retention
            # window, so the floor is the start that reaches the route — the same
            # `max(...)` rule as every other branch, not a special case.
            horizon = (datetime.now(timezone.utc)
                       - timedelta(days=gia.INCREMENTAL_FALLBACK_DAYS))
            check(f"3c {task_id}: a raw table without {cfg[6]} falls back to the "
                  f"bounded horizon — floored at the retention window — instead of "
                  f"raising",
                  start_is(gia, start, max(horizon, retention_floor(gia))),
                  f"{start_param}={start}")
            warned = [r.getMessage() for r in cap.records if r.levelno >= logging.WARNING]
            check(f"3d {task_id}: the fallback is announced at WARNING with the "
                  f"column named",
                  any(cfg[6] in m and "watermark" in m for m in warned),
                  " | ".join(warned)[:200] or "no warning logged")

    # Explicit DAG params still win — the documented full-reload recipe. They
    # now land on the configured bounds (the caveat the config comments carry):
    # harmless for 2000->2100, but it is not a date-column window any more.
    #
    # The END is the operator's only for the ordinary routes. An as-of or
    # snapshot-bound route holds it at its cluster's read instant instead
    # (5f/6f), which is the whole point of section 5: its window must not carry
    # state newer than the snapshot it is judged against. Its START is still the
    # operator's, which is what makes the reload cover everything.
    params = {"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}
    # The cluster's instant, for the routes that hold their end. A real instant
    # and not the param end: since t_53815d68 the provider's CUT is its own read
    # instant under a param window, so this is what a cluster route receives.
    cluster_cut = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    for label, routes, want in sets:
        for task_id in routes:
            held = (task_id in (getattr(gia, "AS_OF_ROUTES", {}) or {})
                    or task_id in (getattr(gia, "SNAPSHOT_BOUND_ROUTES", {}) or {}))
            want_end = cluster_cut if held else params["end_dt"]
            got = drive(gia, task_id, wm, params=params,
                        **as_of_kwargs(gia, task_id, cluster_cut, cluster_cut))
            check(f"3e {task_id}: an explicit param window is passed through onto "
                  f"its configured bounds — its START floored at the retention "
                  f"window, since a reload may not re-read raw history the policy "
                  f"has deleted"
                  + (" — except the END, which stays the cluster's instant"
                     if held else ""),
                  start_is(gia, got.get(configs[task_id][7]), retention_floor(gia))
                  and got.get(configs[task_id][8]) == want_end, str(got))

    # ------------------------------------------------------------------
    # 4. live contract — the routes really declare the bounds, and really filter
    # ------------------------------------------------------------------
    spec = None
    spec_err = "openapi.json not read"
    try:
        with urllib.request.urlopen(f"{SOURCE_URL}/openapi.json", timeout=15) as r:
            spec = json.load(r)
    except Exception as exc:  # noqa: BLE001 — report, don't crash the suite
        spec_err = f"{type(exc).__name__}: {exc}"

    conn = None
    db_err = "source DB not read"
    try:
        conn = source_conn(gia)
    except Exception as exc:  # noqa: BLE001
        db_err = f"{type(exc).__name__}: {exc}"

    for label, routes, want in sets:
        a_param, b_param = want[2], want[3]
        for task_id, (path, mx_sql, cnt_sql, rel) in routes.items():
            biz_start, biz_end = BUSINESS_BOUNDS.get(task_id, DEFAULT_BUSINESS_BOUNDS)
            if spec is None:
                check(f"4a {path} declares {a_param}/{b_param}", False, spec_err)
                check(f"4b {path} still declares {biz_start}/{biz_end}", False, spec_err)
                continue
            names = None
            for spec_path, methods in spec.get("paths", {}).items():
                a = spec_path.strip("/").split("/")
                b = path.strip("/").split("/")
                if len(a) == len(b) and all(x == y or (x.startswith("{") and x.endswith("}"))
                                            for x, y in zip(a, b)):
                    names = set()
                    for method in methods.values():
                        if isinstance(method, dict):
                            names |= {p.get("name") for p in method.get("parameters", [])
                                      if p.get("in") == "query"}
            check(f"4a {path} declares {a_param}/{b_param}",
                  names is not None and {a_param, b_param} <= names,
                  str(sorted(names)) if names else "route not in the spec")
            check(f"4b {path} still declares {biz_start}/{biz_end} (the "
                  f"business-date window, unchanged by the insert-clock move)",
                  names is not None and {biz_start, biz_end} <= names,
                  str(sorted(names)) if names else "route not in the spec")
            if label == "state clock":
                # The insert clock stays on the route even though the window
                # moved off it — a reader that wants "rows inserted since" can
                # still ask, and dropping it would be a source-contract change.
                check(f"4d {path} still declares created_after/created_before",
                      names is not None
                      and {"created_after", "created_before"} <= names,
                      str(sorted(names)) if names else "route not in the spec")

            if conn is None:
                check(f"4c {path} really filters on {a_param}/{b_param}", False, db_err)
                continue
            # A CLOSED window, so the expected count cannot move under the check:
            # `total` for it must equal the source's own SQL count. A route that
            # ignored the bounds would answer with the whole table's count instead.
            try:
                with conn.cursor() as cur:
                    cur.execute(mx_sql)
                    mx = cur.fetchone()[0]
                    cur.execute(cnt_sql, {"a": mx, "b": mx})
                    sql_tie = cur.fetchone()[0]
                    cur.execute(cnt_sql, {"a": mx - timedelta(minutes=30), "b": mx})
                    sql_30 = cur.fetchone()[0]
                    cur.execute(cnt_sql, {"a": mx - timedelta(minutes=30),
                                          "b": mx - timedelta(minutes=15)})
                    sql_old = cur.fetchone()[0]
                    cur.execute(f"select count(*) from {rel}")
                    whole = cur.fetchone()[0]
                api_30 = api_total(path, {a_param: (mx - timedelta(minutes=30)).isoformat(),
                                          b_param: mx.isoformat()})
                api_old = api_total(path, {a_param: (mx - timedelta(minutes=30)).isoformat(),
                                           b_param: (mx - timedelta(minutes=15)).isoformat()})
                check(f"4c {path} really filters on {a_param}/{b_param} "
                      f"([max-30m, max]: api={api_30} sql={sql_30}; "
                      f"[max-30m, max-15m]: api={api_old} sql={sql_old}; "
                      f"whole table={whole}, tie cluster={sql_tie})",
                      api_30 == sql_30 and api_old == sql_old and api_30 > 0)
            except Exception as exc:  # noqa: BLE001
                check(f"4c {path} really filters on {a_param}/{b_param}", False,
                      f"{type(exc).__name__}: {exc}")

    # 4e. The reach has to cover the source's own span of the watermark column:
    # a row can be backdated no deeper than the OLDEST day the source holds, so a
    # source that has outgrown the reach is the one case no future window heals.
    # `_assert_no_stranded_rows` fails the load on it rather than hiding it; this
    # check is the configuration's side of the same fact.
    #
    # ROLLBACK ON AN UNREADABLE RELATION, deliberately. A source predating a
    # registered table is the normal state, not a defect: `schema.sql` only runs
    # on an empty database, so a slot reaches a new relation only via a
    # wipe+reseed or a fresh deploy, and both slots are on an image pinned before
    # `inv.stockout_events` / `inv.sku_demand_daily` existed. Without the
    # rollback the failed statement leaves the transaction in
    # InFailedSqlTransaction and EVERY LATER 4e reports the same error — so a
    # slot missing one table reported `timeclock_events` as failing too, which is
    # both false and the fastest way to make someone distrust the check.
    #
    # Such a relation is reported as SKIPPED, distinct from a pass: it means
    # "nothing to measure", and the honest reading is that this slot has not been
    # regenerated since the table was added.
    for task_id, days in sorted(lookback.items()):
        if conn is None:
            check(f"4e {task_id}'s reach covers the source's whole span", False, db_err)
            continue
        wm_col = configs[task_id][6]
        rel = gia.SOURCE_RELATIONS[task_id]
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT min({wm_col}), max({wm_col}) FROM {rel}")
                lo, hi = cur.fetchone()
        except Exception as exc:  # noqa: BLE001
            conn.rollback()
            # An UndefinedTable is recognised by its SQLSTATE class name rather
            # than by `psycopg2.errors.UndefinedTable`: this module imports
            # psycopg2 lazily inside the block that opens `conn`, so the errors
            # namespace may not be bound at this point, and the class name is
            # the same thing the exception already carries in `type(exc).__name__`
            # on every psycopg2 version the worker has.
            if type(exc).__name__ == "UndefinedTable":
                print(f"SKIP 4e {task_id}'s reach vs the source's {wm_col} span — "
                      f"{rel} does not exist on this source (the slot predates the "
                      f"table; nothing to measure)")
                continue
            check(f"4e {task_id}'s reach covers the source's whole span", False,
                  f"{type(exc).__name__}: {exc}")
            continue
        span_days = (hi - lo).total_seconds() / 86400.0
        check(f"4e {task_id}'s reach ({days}d) covers the source's whole "
              f"{wm_col} span ({lo} → {hi} = {span_days:.1f}d)",
              days >= span_days, f"reach={days}d span={span_days:.1f}d")

    # 4f. The reach's source-side expression must be QUERYABLE on the live source.
    # It was a column name for five of the six entries the vendor feeds were in,
    # and a correlated lookup of the parent's business date for
    # `inv_dsd_delivery_items`, which has no `delivery_date` of its own. The first
    # shipping run of that expression raised `column "delivery_date" does not
    # exist` and failed the task, so "the guard measures the right clock" is only
    # true if the clock can be read at all — assert the shape here rather than
    # discovering it on the next reseed. All three entries today are plain
    # columns, so this is cheap; it is kept because the pair form is still
    # supported (7l drives the expression case directly).
    for task_id in sorted(lookback):
        if conn is None:
            check(f"4f {task_id}'s window clock is queryable on the source", False,
                  db_err)
            continue
        expr = gia.REACH_WINDOW_CLOCKS[task_id][0]
        rel = gia.SOURCE_RELATIONS[task_id]
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT min(({expr})), max(({expr})) FROM {rel}")
                lo, hi = cur.fetchone()
        except Exception as exc:  # noqa: BLE001
            conn.rollback()
            if type(exc).__name__ == "UndefinedTable":
                print(f"SKIP 4f {task_id}'s window clock — {rel} does not exist on "
                      f"this source (the slot predates the table)")
                continue
            check(f"4f {task_id}'s window clock is queryable on the source", False,
                  f"{type(exc).__name__}: {exc}")
            continue
        check(f"4f {task_id}'s window clock is queryable on the source "
              f"({expr[:48]}{'…' if len(expr) > 48 else ''}) — span {lo} → {hi}",
              lo is not None or hi is None, f"{lo} → {hi}")

    # ------------------------------------------------------------------
    # 5. as-of behaviour (t_5a16129f) — a route whose rows mutate is bounded by
    #    the read instant of the child that shares its clock, and refuses to run
    #    without it
    # ------------------------------------------------------------------
    as_of = dict(getattr(gia, "AS_OF_ROUTES", {}) or {})
    check("5a the as-of set is declared", bool(as_of), str(as_of))

    # The documented full-reload window, used by every param case below. Its
    # `end_dt` is the operator's COVERAGE bound — the value a load must never
    # report as its read cut (5g/5h).
    param_end = "2100-01-01T00:00:00"

    # Sections 5/6 drive the as-of and snapshot-bound routes with the FRESH
    # watermark: their window is anchored on a clock that is read NOW, so pairing
    # it with a two-month-old fixture would invert the window (start floored at
    # `now - RETENTION_DAYS`, end at a cut five minutes after the old watermark).
    # The floor-shift arm on these same routes is 3a's, which asserts the start
    # and nothing about the end.
    cut_fresh = (datetime.fromisoformat(wm_fresh)
                 + timedelta(minutes=5)).isoformat()

    for route, decl in sorted(as_of.items()):
        cfg = configs.get(route)
        provider = decl.get("bounded_by")
        end_param = cfg[8] if cfg else None
        # The provider's instant, and a SIBLING child's instant five minutes
        # later: the route must take the provider's, not the latest of its cuts.
        provider_cut = cut_fresh
        sibling_cut = (datetime.fromisoformat(wm_fresh)
                       + timedelta(minutes=10)).isoformat()
        cap = {}
        got = drive(gia, route, wm_fresh,
                    **as_of_kwargs(gia, route, provider_cut, sibling_cut),
                    capture=cap)
        check(f"5b {route}'s window ends at {provider}'s cut, not the latest of "
              f"its children's",
              got.get(end_param) == provider_cut,
              f"{end_param}={got.get(end_param)} provider={provider_cut} "
              f"sibling={sibling_cut}")
        check(f"5c {route}'s window starts at its {decl.get('state_clock')} "
              f"watermark — a fresh one, so the floor does not bind and nothing is "
              f"shifted — so a state change on an old row is a delta",
              got.get(cfg[7] if cfg else None) == wm_fresh,
              f"{cfg[7] if cfg else None}={got.get(cfg[7] if cfg else None)} "
              f"want={wm_fresh}")
        check(f"5d {route}'s returned cut is its own window end — the instant the "
              f"routes that reference IT are bounded by",
              cap.get("cut") == provider_cut, f"cut={cap.get('cut')}")
        # No provider cut: the bound would fall back to this task's own start,
        # which is precisely the residual AS_OF_ROUTES exists to close. It has to
        # refuse, not load.
        cap = {}
        drive(gia, route, wm, cut_from=[], capture=cap, expect_error=True)
        check(f"5e {route} refuses to load with no {provider} cut (no silent "
              f"fallback to its own task start)",
              bool(cap.get("error")), f"error={cap.get('error')}")
        # A param-driven reload keeps the same bound (checked in 3e with the real
        # value; here with a param end LATER than the provider's instant, which is
        # what a wide-window run asks for). A real instant, not the param end: the
        # provider's cut IS its read instant under a param window (5h).
        cap = {}
        got = drive(gia, route, wm_fresh,
                    params={"start_dt": "2000-01-01T00:00:00",
                            "end_dt": param_end},
                    **as_of_kwargs(gia, route, provider_cut, sibling_cut),
                    capture=cap)
        check(f"5f {route} holds its end at the as-of instant even on a param-driven "
              f"reload",
              got.get(end_param) == provider_cut, f"{end_param}={got.get(end_param)}")
        # ... and hands that instant on as its own cut. Its window really did end
        # at the provider's read, so that is its coverage; the operator's
        # `end_dt` is a coverage bound and would report a window end nothing was
        # read at (t_53815d68).
        check(f"5g {route}'s cut on a param-driven reload is the as-of instant, "
              f"not the operator's end_dt",
              cap.get("cut") == provider_cut,
              f"cut={cap.get('cut')} provider={provider_cut} end_dt={param_end}")

    # 5h. The PROVIDER side of the same rule, and the defect this section was
    # extended for (t_53815d68). `online_order_events` is an ordinary incremental
    # route: under a param window its window END is `end_dt` (2000→2100), and
    # that value used to be handed on as its read cut — so `online_orders`, which
    # takes that cut as its as-of upper bound, had no bound at all. An order that
    # completed between the two reads then landed `completed` with its terminal
    # event one run behind: 4 rows on CT107, `assert_online_orders_reconcile`
    # red after a green 42/42 reload, healed only by the NEXT run. The cut must
    # be an instant this load's reads ended at, which is what a full reload
    # reports for the same reason.
    for route, decl in sorted(as_of.items()):
        provider = decl.get("bounded_by")
        if configs.get(provider) is None:
            check(f"5h {provider} is a configured route", False,
                  f"{provider} not in TABLE_CONFIGS")
            continue
        started = datetime.now(timezone.utc)
        cap = {}
        # No cut_from: the provider is a leaf, and that is the point — nothing
        # bounds it, so its own window end is all it has to report.
        got = drive(gia, provider, wm,
                    params={"start_dt": "2000-01-01T00:00:00",
                            "end_dt": param_end},
                    capture=cap)
        finished = datetime.now(timezone.utc)
        cut = cap.get("cut")
        parsed = None
        try:
            parsed = datetime.fromisoformat(cut) if isinstance(cut, str) else None
        except ValueError:
            parsed = None
        check(f"5h {provider}'s cut under a param window is its own read instant, "
              f"not the operator's end_dt",
              cut not in (None, param_end) and parsed is not None
              and started - timedelta(seconds=1) <= parsed
              <= finished + timedelta(seconds=1),
              f"cut={cut} end_dt={param_end} drove {started.isoformat()} → "
              f"{finished.isoformat()}")
        # The reload itself still covers everything: only the CUT moved, so a
        # wide window keeps meaning what the README says it means. Its START is
        # the retention floor, not the operator's 2000-01-01 — the same `max(...)`
        # rule as every other branch, and the reason a full reload no longer
        # refills raw with history the policy deleted (t_dcc91646).
        check(f"5h-ii {provider}'s param window still sends the operator's END "
              f"bound — with the START floored at the retention window (the fix "
              f"moved the cut, not the coverage)",
              start_is(gia, got.get(configs[provider][7]), retention_floor(gia))
              and got.get(configs[provider][8]) == param_end, str(got))
        break

    # 5i. A cut that is not an instant is refused, not used. A route advertising
    # a far-future bound as its cut is the shape that produced the defect above,
    # and a consumer that uses it ends its window nowhere. Nothing can have been
    # read in the future, so this is a misconfiguration of the CUT, and the load
    # fails loudly instead of landing state the child's snapshot cannot explain.
    now_cut = datetime.now(timezone.utc) - timedelta(seconds=5)
    far_cut = f"{gia.WINDOW_FAR_FUTURE}T00:00:00"
    accepted = True
    try:
        gia._assert_cut_is_an_instant("probe_route", "probe_provider",
                                      now_cut.isoformat(), now_cut)
    except Exception as exc:  # noqa: BLE001 — the guard must not fire here
        accepted = f"{type(exc).__name__}: {exc}"
    check("5i a real instant passes the cut guard (the check is not vacuous)",
          accepted is True, str(accepted))
    refused = ""
    try:
        gia._assert_cut_is_an_instant("probe_route", "probe_provider",
                                      far_cut,
                                      datetime.fromisoformat(far_cut).replace(
                                          tzinfo=timezone.utc))
    except Exception as exc:  # noqa: BLE001 — it has to raise
        refused = f"{type(exc).__name__}: {exc}"
    check(f"5i-ii a far-future cut ({far_cut}) is refused as a read instant",
          "RuntimeError" in refused and "in the future" in refused, refused)
    for route, decl in sorted(as_of.items()):
        provider = decl.get("bounded_by")
        cap = {}
        drive(gia, route, wm, **as_of_kwargs(gia, route, far_cut),
              capture=cap, expect_error=True)
        check(f"5i-iii {route} refuses to load with a {far_cut} cut from "
              f"{provider} rather than taking it as its as-of bound",
              bool(cap.get("error")) and "in the future" in str(cap.get("error")),
              f"error={cap.get('error')}")

    # 5j. The windowed FETCHER, which `drive()` stubs and therefore cannot cover.
    # Making the cut an instant is what put the two bounds of a param window on
    # different footing: the operator's `start_dt` is naive
    # (`2000-01-01T00:00:00`) and the window end is now an aware read instant, and
    # `_fetch_all` splits a window by comparing them. Measured on the first param
    # run of this fix (CT107 items route, 119345 rows): `TypeError: can't compare
    # offset-naive and offset-aware datetimes`, task failed. Drive it over both
    # shapes and require a fetch, not a crash.
    def fetcher_survives(start_raw, end_raw):
        seen = []
        calls = {"n": 0}

        def fake_probe(path, params):
            calls["n"] += 1
            return 3 if calls["n"] == 1 else 1  # force exactly one split

        class _Resp:
            def raise_for_status(self):
                pass

            def json(self):
                return []

        def fake_page(url, params, timeout, path):
            seen.append(dict(params))
            return _Resp()

        saved = {n: getattr(gia, n) for n in ("_probe_window", "_request_page",
                                              "_effective_limit")}
        try:
            # setattr, not attribute assignment: the module is loaded dynamically
            # and is not the one this file's `import` statements call `gia`.
            setattr(gia, "_probe_window", fake_probe)
            setattr(gia, "_request_page", fake_page)
            setattr(gia, "_effective_limit", lambda *a, **k: 1)
            err = ""
            try:
                list(gia._fetch_all("/probe", {"created_after": start_raw,
                                               "created_before": end_raw},
                                    "created_after", "created_before", single_limit=1))
            except Exception as exc:  # noqa: BLE001 — the failure IS the check
                err = f"{type(exc).__name__}: {exc}"
        finally:
            for name, fn in saved.items():
                setattr(gia, name, fn)
        return err, seen

    aware_end = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    for label, start_raw, end_raw in (
        ("naive start / aware end", "2000-01-01T00:00:00", aware_end),
        ("aware start / naive end", aware_end, "2100-01-01T00:00:00"),
    ):
        err, seen = fetcher_survives(start_raw, end_raw)
        check(f"5j a window with a {label} splits without a naive/aware TypeError "
              f"(the param end is an instant since t_53815d68)",
              err == "" and seen,
              err or f"{len(seen)} request(s), first={seen[0] if seen else None}")
        check(f"5j-ii ... and the derived split bounds it sends are instants "
              f"({label})",
              bool(seen) and all("T" in str(p.get("created_after"))
                                 and "T" in str(p.get("created_before"))
                                 for p in seen),
              f"{seen[0] if seen else None}")

    # ------------------------------------------------------------------
    # 6. snapshot-bound behaviour (t_5a16129f) — the insert-clock route of the
    #    same cluster ends at the state route's instant too, so an item it loads
    #    cannot reference an order the state-bounded window does not carry
    # ------------------------------------------------------------------
    snap = dict(getattr(gia, "SNAPSHOT_BOUND_ROUTES", {}) or {})
    check("6a the snapshot-bound set is declared", bool(snap), str(snap))

    for route, instant_route in sorted(snap.items()):
        cfg = configs.get(route)
        end_param = cfg[8] if cfg else None
        instant_cut = cut_fresh
        cap = {}
        got = drive(gia, route, wm_fresh,
                    **as_of_kwargs(gia, route, instant_cut), capture=cap)
        # Not its own task start: the bound IS the instant, so the row it loads
        # and the row the state route loaded were read at one point in time.
        check(f"6b {route}'s window ends at {instant_route}'s read instant, not its "
              f"own task start",
              got.get(end_param) == instant_cut,
              f"{end_param}={got.get(end_param)} instant={instant_cut}")
        # ... while its own clock is untouched: it still loads and watermarks on
        # the column its config names (a row after the instant is delayed, not
        # lost — its insert clock is above the next watermark).
        check(f"6c {route} still windows on its own clock ({cfg[6] if cfg else None}) "
              f"from its own watermark — fresh, so the floor does not bind",
              cfg is not None and got.get(cfg[7]) == wm_fresh,
              f"{cfg[7] if cfg else None}={got.get(cfg[7] if cfg else None)} "
              f"want={wm_fresh}")
        check(f"6d {route}'s returned cut is that same instant — the cluster's one "
              f"instant",
              cap.get("cut") == instant_cut, f"cut={cap.get('cut')}")
        # No cut from the instant route: the bound would fall back to this
        # task's own start, which is what puts an order outside the window its
        # item is in. It has to refuse, not load.
        cap = {}
        drive(gia, route, wm, cut_from=[], capture=cap, expect_error=True)
        check(f"6e {route} refuses to load with no {instant_route} cut (no silent "
              f"fallback to its own task start)",
              bool(cap.get("error")), f"error={cap.get('error')}")
        cap = {}
        got = drive(gia, route, wm,
                    params={"start_dt": "2000-01-01T00:00:00",
                            "end_dt": "2100-01-01T00:00:00"},
                    **as_of_kwargs(gia, route, instant_cut),
                    capture=cap)
        check(f"6f {route} holds its end at the instant even on a param-driven reload",
              got.get(end_param) == instant_cut, f"{end_param}={got.get(end_param)}")
        check(f"6f-ii {route}'s cut on a param-driven reload is that instant, not "
              f"the operator's end_dt",
              cap.get("cut") == instant_cut, f"cut={cap.get('cut')}")
        # A far-future "instant" is refused here too: this route's whole wiring is
        # that the row it loads and the row the state route loaded were read at
        # ONE point in time, and 2100-01-01 is not a point anything was read at.
        cap = {}
        drive(gia, route, wm, **as_of_kwargs(gia, route, far_cut),
              capture=cap, expect_error=True)
        check(f"6g {route} refuses to load with a {far_cut} instant from "
              f"{instant_route}",
              bool(cap.get("error")) and "in the future" in str(cap.get("error")),
              f"error={cap.get('error')}")

    # ------------------------------------------------------------------
    # 7. the reach guard (t_64da90fb) — the residue the reach cannot take is
    #    measured, not assumed
    # ------------------------------------------------------------------
    # 7a-7c: the pure decision. Append-only is what makes a shortfall a loss rather
    # than a source mutation — measured on dev 106 against the live loss: 11008
    # source ids, 11006 raw ids, 0 raw-only keys. The check is on KEYS, not counts:
    # the first live run of the guard (see probe-reach-guard.py) showed a count-only
    # message naming rows that were not the missing ones.
    check("7a a source row below the reach that raw does not hold is stranded",
          [c[2] for c in gia._stranded_rows(
              [("d1", "t1", "k1"), ("d2", "t2", "k2")], {"k1"})] == ["k2"],
          str(gia._stranded_rows([("d1", "t1", "k1"), ("d2", "t2", "k2")], {"k1"})))
    check("7b a raw table holding every one of them is not short",
          gia._stranded_rows([("d", "t", "k")], {"k"}) == []
          and gia._stranded_rows([], set()) == [])
    check("7c the candidates keep their newest-first order, so the named rows are "
          "the newest loss",
          [c[2] for c in gia._stranded_rows(
              [("d1", "t1", "k1"), ("d2", "t2", "k2"), ("d3", "t3", "k3")], {"k2"})]
          == ["k1", "k3"])

    # 7d-7g: the query-then-raise behaviour, over stubbed connections. The window
    # bounds are the real ones from the dev 106 loss so the SQL is driven with the
    # shape it sees in production (a raw watermark carrying an offset).
    win_start = "2026-09-30T00:59:39.001639-04:00"
    win_end = "2026-09-30T18:13:40.168904+00:00"

    def guard_with(source_answers, edw_answers, floor=None):
        src = _ScriptedConn(source_answers)
        edw = _ScriptedConn(edw_answers)
        # setattr, not attribute assignment: the module is loaded dynamically.
        saved = getattr(gia, "_source_conn", None)
        setattr(gia, "_source_conn", lambda: src)
        try:
            gia._assert_no_stranded_rows(
                "timeclock_events", "timeclock.events", "created_at", edw,
                "raw_timeclock", "events", "event_id", "event_dt", win_start, win_end,
                retention_floor=floor)
        except Exception as exc:  # noqa: BLE001 — the caller decides
            return f"{type(exc).__name__}: {exc}", src, edw
        finally:
            if saved is None:
                delattr(gia, "_source_conn")
            else:
                setattr(gia, "_source_conn", saved)
        return None, src, edw

    the_two = [("2026-09-27 00:25:00-04", "2026-09-27 18:16:35-04", "k1"),
               ("2026-09-27 01:04:00-04", "2026-09-27 18:16:35-04", "k2")]
    # The band is [retention floor, window start), not `everything below the
    # window` (t_dcc91646): a row below the floor is one retention deleted on
    # purpose, and counting it would red every load of a floored table for the
    # policy working. Pinned with an explicit floor so the SQL is exact rather
    # than a moving `now - N days`.
    probe_floor = datetime(2026, 10, 20, tzinfo=timezone.utc)
    err, src, edw = guard_with([(2,), the_two], [(0,), []], floor=probe_floor)
    check("7d a stranded row fails the load, naming the key, the row, the reach and "
          "the way out",
          err is not None and "event_id=k1" in err and "2026-09-27 00:25:00-04" in err
          and "365 day(s)" in err and "full reload" in err and src.closed,
          str(err)[:240])
    check("7e ... and it compared this run's own window bounds against the source — "
          "in the band [retention floor, window start) — then asked raw for the "
          "candidates",
          any(p == [win_start, probe_floor.isoformat(), win_end]
              for _, p in src.queries if p)
          and any("ANY" in sql for sql, _ in edw.queries),
          str([p for _, p in src.queries if p]))

    err, src, edw = guard_with([(2,), the_two], [(2,), [("k1",), ("k2",)]])
    check("7f a raw table holding them passes silently", err is None, str(err))

    err, src, edw = guard_with([(0,)], [])
    check("7g with nothing below the reach the raw side is not even queried",
          err is None and not edw.queries, str(edw.queries))

    # A count shortfall with no candidate to name (the strand is wider than the
    # report cap) still fails, and says so rather than printing nothing.
    err, src, edw = guard_with([(3,), [("d", "t", "k1")]], [(1,), [("k1",)]])
    check("7h a shortfall whose missing rows are beyond the report cap still fails "
          "and says the cap hid them",
          err is not None and "beyond the newest" in err, str(err)[:200])

    # 7i-7k: the wiring. Only a table with a reach can have a residue below it, so
    # only that load runs the guard — and it runs it against the relation and
    # insert clock the registry names, not a guess.
    cap = {}
    drive(gia, "timeclock_events", wm, capture=cap)
    check("7i the registered table's load runs the reach guard",
          bool(cap.get("guard_calls")), str(cap.get("guard_calls"))[:200])
    check("7j ... against its registered source relation, insert clock and key",
          bool(cap.get("guard_calls"))
          and cap["guard_calls"][0][1] == "timeclock.events"
          and cap["guard_calls"][0][2] == "created_at"
          and cap["guard_calls"][0][6] == "event_id",
          str(cap.get("guard_calls"))[:200])
    cap = {}
    drive(gia, "pos_price_history", wm, capture=cap)
    check("7k a table with no registration does not run it",
          not cap.get("guard_calls"), str(cap.get("guard_calls")))

    # 7l-7m: WHICH clock the guard measures (t_bfe3692b). This is the difference
    # between a guard and a decoration on a mismatched-clock table: there the
    # watermark is `created_at` while the reach is subtracted in `delivery_date` /
    # `event_dt` space, so a source row dated below the reach but inserted this
    # morning is invisible to a `created_at < window_start` test and obvious to a
    # `delivery_date < window_start` one. No shipped entry is that shape any more
    # (t_70051ceb moved the vendor feeds onto the insert clock), so this drives the
    # guard directly: it is the executable spec for the pair form that
    # REACH_WINDOW_CLOCKS keeps for the next route of that shape.
    src = _ScriptedConn([(1,), [("2026-10-22", "2026-10-25 20:00:00-04", "k9")]])
    edw = _ScriptedConn([(0,), []])
    saved = getattr(gia, "_source_conn")
    setattr(gia, "_source_conn", lambda: src)
    try:
        try:
            gia._assert_no_stranded_rows(
                "inv_dsd_delivery_items", "inv.dsd_delivery_items", "created_at", edw,
                "raw_inv", "dsd_delivery_items", "dsd_item_id", "created_at",
                win_start, win_end,
                window_clock=("delivery_date", "delivery_date"))
            err = None
        except Exception as exc:  # noqa: BLE001 — a refusal is the pass condition
            err = f"{type(exc).__name__}: {exc}"
    finally:
        setattr(gia, "_source_conn", saved)
    src_sql = src.queries[0][0] if src.queries else ""
    raw_sql = edw.queries[0][0] if edw.queries else ""
    check("7l the guard compares the clock the reach was subtracted on, not the "
          "watermark column — delivery_date on both sides, never created_at",
          "(delivery_date)::timestamptz <" in src_sql
          and "(created_at)::timestamptz <" not in src_sql
          and "\"delivery_date\"::timestamptz" in raw_sql,
          f"source={src_sql[:120]} raw={raw_sql[:120]}")
    check("7m ... and it names the loss on that clock, so the message an operator "
          "reads points at the business date the window could not reach",
          err is not None and "delivery_date <" in err and "dsd_item_id=k9" in err,
          str(err)[:240])

    # 7n: the wiring hands the registered clock to the guard. Every registration
    # left is a backdating one, so the value equals the watermark column — and
    # that is the assertion: the load passes the REGISTRY's clock, not a
    # hardcoded one.
    cap = {}
    drive(gia, "timeclock_events", wm, capture=cap)
    check("7n a registered load hands the guard its registered window clock",
          bool(cap.get("guard_kwargs"))
          and cap["guard_kwargs"][0].get("window_clock")
          == gia.REACH_WINDOW_CLOCKS["timeclock_events"],
          str(cap.get("guard_kwargs")))
    # 7o: what REPLACED the reach on the three vendor feeds (t_70051ceb). Each
    # fetches [MAX(created_at), now] on the insert-clock bound names with nothing
    # subtracted, and sends no business-date parameter at all: the window is cut
    # on the clock the watermark moves on, which is the property the 365-day reach
    # was standing in for. This is the behavioural half of 1h — 1h pins the tuple
    # in TABLE_CONFIGS, this pins what the tuple makes the loader do.
    for task_id in RETIRED_REACHES:
        got = drive(gia, task_id, wm)
        check(f"7o {task_id} fetches [max(MAX(created_at), retention floor), now] on "
              f"created_after/created_before, subtracting no reach, sending no "
              f"business-date bound",
              start_is(gia, got.get("created_after"),
                       max(datetime.fromisoformat(wm), retention_floor(gia)))
              and "created_before" in got
              and not ({"start_date", "end_date", "start_dt", "end_dt"} & set(got))
              and task_id not in gia.INCREMENTAL_LOOKBACK_DAYS,
              str(got))

    # ------------------------------------------------------------------
    # 8. the composite key (t_959cd040) — inv.sku_demand_daily
    # ------------------------------------------------------------------
    # One source table in this registry has no surrogate key: sku_demand_daily is
    # keyed (location_id, product_id, demand_date) and the route serves no id to
    # stand in for it. `_pk_cols`/`_row_key` are the whole of the support, and
    # the failure a single-column stand-in would cause is SILENT — ON CONFLICT
    # (product_id) makes every store-SKU-day update whichever row landed first
    # for that product, so the table keeps one row per product and the store and
    # day dimensions are gone with nothing anywhere reporting an error. These
    # pin the properties that make that impossible.
    COMPOSITE = ("location_id", "product_id", "demand_date")

    def raises(fn, *args):
        try:
            fn(*args)
        except Exception:  # noqa: BLE001 — any refusal is the point
            return True
        return False

    check("8a _pk_cols passes a string key through as a one-element list "
          "(back-compat for the other 33 tables)",
          gia._pk_cols("stockout_id") == ["stockout_id"])
    check("8b _pk_cols takes a composite key apart in order",
          gia._pk_cols(COMPOSITE) == list(COMPOSITE))
    check("8c _pk_cols refuses an empty or malformed key rather than defaulting — "
          "a silent default would build a table with no key at all",
          raises(gia._pk_cols, ()) and raises(gia._pk_cols, None)
          and raises(gia._pk_cols, ()))

    # Distinctness of the joined key is what the landed-row reconciliation
    # depends on. A separator that could occur inside a component would make two
    # different store-SKU-days read as one key, and the run would then report
    # "N advertised, N distinct landed" while the table is short — the precise
    # silent-loss shape `_fetch_pages` and `_assert_complete` exist to catch.
    r_a = dict(zip(COMPOSITE, ("L1", "P1", "2026-10-01")))
    r_b = dict(zip(COMPOSITE, ("L1", "P1", "2026-10-02")))
    r_c = dict(zip(COMPOSITE, ("L1P1", "2026-10-01", "x")))
    keys = [gia._row_key(r, COMPOSITE) for r in (r_a, r_b, r_c)]
    check("8d a composite key renders distinctly per component",
          len(set(keys)) == 3, str(keys))
    check("8e the same values in a different column order are DIFFERENT keys — "
          "the components are positional, so this is what catches a key "
          "expression assembled in the wrong order",
          gia._row_key(r_a, COMPOSITE) != gia._row_key(r_a, tuple(reversed(COMPOSITE))))
    check("8f a single-column key still renders as the bare value (the 33 other "
          "tables' reconciliation is unchanged)",
          gia._row_key({"stockout_id": "abc"}, "stockout_id") == "abc")
    check("8g a None component is still rendered, so an unset key cannot alias "
          "another unset key across rows",
          gia._row_key({"location_id": None, "product_id": None,
                         "demand_date": None}, COMPOSITE)
          == gia._row_key({"location_id": None, "product_id": None,
                           "demand_date": None}, COMPOSITE)
          and "\u241f" in gia._row_key({"location_id": None, "product_id": None,
                                        "demand_date": None}, COMPOSITE))

    # The registry entry itself: a tuple, on the three columns the source's
    # schema.sql declares, and not a string. A string here is the silent
    # corruption, so it is worth a check that reads the entry rather than
    # trusting the comment beside it.
    check("8h sku_demand_daily is registered on the composite key, not one column",
          tuple(configs["inv_sku_demand_daily"][4]) == COMPOSITE,
          str(configs["inv_sku_demand_daily"][4]))
    check("8i stockout_events stays on its surrogate key",
          configs["inv_stockout_events"][4] == "stockout_id")
    check("8j exactly one table needs the composite path — every other pk_col is "
          "a string, so the branch is not silently taken somewhere else",
          [c[0] for c in gia.TABLE_CONFIGS if not isinstance(c[4], str)]
          == ["inv_sku_demand_daily"],
          str([c[0] for c in gia.TABLE_CONFIGS if not isinstance(c[4], str)]))

    # And the guard has to be driven with the tuple without raising: 7d-7h drove
    # it with a string key, so the composite branch of the same function is
    # otherwise untested.
    src = _ScriptedConn([(1,), [("2026-10-01", "2026-10-02T00:00:00+00:00",
                                 "L1\u241fP1\u241f2026-10-01")]])
    edw = _ScriptedConn([(1,), []])
    saved = getattr(gia, "_source_conn")
    setattr(gia, "_source_conn", lambda: src)
    try:
        gia._assert_no_stranded_rows(
            "inv_sku_demand_daily", "inv.sku_demand_daily", "last_updated", edw,
            "raw_inv", "sku_demand_daily", COMPOSITE, "demand_date", win_start, win_end)
        composite_err = None
    except Exception as exc:  # noqa: BLE001 — the caller decides
        composite_err = f"{type(exc).__name__}: {exc}"
    finally:
        setattr(gia, "_source_conn", saved)
    check("8k the reach guard runs on a composite key and a DATE watermark — "
          "`demand_date < %s::timestamptz` is a Postgres error without the cast, "
          "and the raw-side key must be built from the same expression as the "
          "source side or every candidate looks absent",
          composite_err is not None and "does not exist" not in composite_err
          and "L1\u241fP1\u241f2026-10-01" in composite_err,
          str(composite_err)[:300])

    # ------------------------------------------------------------------
    # 9. the as-of tail repair (t_e20c65d8) — what the state bound excludes
    # ------------------------------------------------------------------
    # An as-of window is bounded at the children's read instant, and that bound is
    # an EXCLUSION on the clock that moves: a row whose state ticks after the
    # instant is filtered out of the parent load while the child rows already
    # written against it stay in raw. Measured on CT107, 2026-10-25: the cut was
    # 19:18:53.753696Z, order 6380 e653efce-... ticked `updated_at` at
    # 19:19:23.518891Z (+30s), and the run ended with 2 order_events + 2
    # order_items + 13 stockouts in raw naming an order raw did not hold — 3
    # staging `relationships` tests red on an ingest that reported success.
    #
    # The bound is kept (it is what protects `assert_online_orders_reconcile`) and
    # the excluded tail is loaded straight after it: the parent with NO upper bound
    # — any bound re-creates the same exclusion one instant later — then the child
    # that shares its clock, bounded by an instant captured AFTER that read, so a
    # state loaded as 'completed' still has its terminal event below the bound.
    fk_map = dict(getattr(gia, "AS_OF_CHILD_KEYS", {}) or {})
    check("9a every as-of route declares the FK set the guard walks",
          set(fk_map) == set(as_of),
          f"{sorted(fk_map)} vs {sorted(as_of)}")
    online_fk = dict(fk_map.get("online_orders", ()))
    check("9b the online FK set names exactly the three child routes the staging "
          "suite asserts, on the columns raw really holds",
          sorted(online_fk) == ["inv_stockout_events", "online_order_events",
                                "online_order_items"]
          and online_fk.get("online_order_items") == "order_id"
          and online_fk.get("online_order_events") == "order_id"
          and online_fk.get("inv_stockout_events") == "online_order_id",
          str(online_fk))

    # 9c/9d: the two windows and the order they are read in.
    gap_calls = []
    saved_gap = getattr(gia, "_load_gap_window")

    def fake_gap(route, start, end, conn, why):
        gap_calls.append({"route": route, "start": start, "end": end,
                          "saw_parent": bool(gap_calls)})
        return 7

    setattr(gia, "_load_gap_window", fake_gap)
    saved_cols = getattr(gia, "_raw_columns")
    setattr(gia, "_raw_columns", lambda *a, **k: ["order_id"])
    tail_cut = "2026-10-25T19:18:53.753696+00:00"
    try:
        stats = gia._repair_as_of_gap(
            "online_orders", as_of["online_orders"], tail_cut,
            _ScriptedConn([(0, None, None)] * 3))
    finally:
        setattr(gia, "_load_gap_window", saved_gap)
        setattr(gia, "_raw_columns", saved_cols)
    parent_call = gap_calls[0] if gap_calls else {}
    child_call = gap_calls[1] if len(gap_calls) > 1 else {}
    check("9c the parent tail is read from the snapshot instant with NO upper "
          "bound — using now as the end would exclude the row that ticks between "
          "that instant and the fetch, which is the same dangling child again",
          parent_call.get("route") == "online_orders"
          and parent_call.get("start") == tail_cut
          and parent_call.get("end") == gia.WINDOW_FAR_FUTURE,
          str(parent_call)[:240])
    check("9d the child that shares the state clock is read SECOND, from the same "
          "instant, ending at a bound captured after the parent read",
          child_call.get("route") == "online_order_events"
          and child_call.get("start") == tail_cut
          and child_call.get("saw_parent") is True
          and child_call.get("end") not in (None, tail_cut, gia.WINDOW_FAR_FUTURE)
          and datetime.fromisoformat(child_call["end"])
              > datetime.fromisoformat(tail_cut)
          and stats.get("child_route") == "online_order_events",
          str(child_call)[:240])
    check("9e the repair refuses rather than widening when the load has no "
          "snapshot instant to start from",
          raises(gia._repair_as_of_gap, "online_orders",
                 as_of["online_orders"], None, None))

    # 9f-9h: the measurement. The guard is what would have failed the CT107 run
    # instead of shipping 17 dangling child rows and a green task.
    def fk_guard_with(answers, cols=("order_id",)):
        edw = _ScriptedConn(answers)
        saved_cols = getattr(gia, "_raw_columns")
        setattr(gia, "_raw_columns", lambda *a, **k: list(cols))
        try:
            gia._assert_as_of_children_resolve("online_orders", edw)
        except Exception as exc:  # noqa: BLE001 — the caller decides
            return f"{type(exc).__name__}: {exc}", edw
        finally:
            setattr(gia, "_raw_columns", saved_cols)
        return None, edw

    err, edw = fk_guard_with([(0, None, None)] * 3)
    check("9f a resolved set passes, one query per declared child",
          err is None and len(edw.queries) == 3, str(err)[:200])
    err, edw = fk_guard_with([(2, "e653efce-4819-48f2-a000-0b8e33e5a038",
                            "e653efce-4819-48f2-a000-0b8e33e5a038"),
                           (2, "e653efce-4819-48f2-a000-0b8e33e5a038",
                            "e653efce-4819-48f2-a000-0b8e33e5a038"),
                           (13, "e653efce-4819-48f2-a000-0b8e33e5a038",
                            "e653efce-4819-48f2-a000-0b8e33e5a038")])
    check("9g the CT107 shape fails the load, naming the child, the count and the "
          "order — not a green task over 17 dangling rows",
          err is not None and "17 child row(s)" in err
          and "inv_stockout_events" in err
          and "e653efce-4819-48f2-a000-0b8e33e5a038" in err,
          str(err)[:300])
    err, edw = fk_guard_with([(0, None, None)], cols=())
    check("9h a child relation absent from this slot is skipped, not queried — the "
          "degrade rule makes absence a classified condition, and an absent table "
          "has no rows to orphan",
          err is None and not edw.queries, str(edw.queries)[:200])

    # 9k: the number the repair logs is the cost of the bound, measured BEFORE it
    # loads the tail — the figure an operator can line up against the dbt errors.
    gap_calls.clear()
    setattr(gia, "_load_gap_window", fake_gap)
    setattr(gia, "_raw_columns", lambda *a, **k: ["order_id"])
    try:
        stats = gia._repair_as_of_gap(
            "online_orders", as_of["online_orders"], tail_cut,
            _ScriptedConn([(2, "e653efce-4819-48f2-a000-0b8e33e5a038",
                            "e653efce-4819-48f2-a000-0b8e33e5a038")] * 3))
    finally:
        setattr(gia, "_load_gap_window", saved_gap)
        setattr(gia, "_raw_columns", saved_cols)
    before = stats.get("orphans_before") or {}
    check("9k the repair reports how many child rows the bound left dangling, "
          "before it fixes them — the cost of the instant, not an assumption",
          len(before) == 3 and sum(v[0] for v in before.values()) == 6,
          str(before)[:240])

    # 9i/9j: the wiring — the repair runs on the as-of route's load and nowhere else.
    cap = {}
    drive(gia, "online_orders", wm, capture=cap,
          **as_of_kwargs(gia, "online_orders", tail_cut))
    repair_calls = cap.get("repair_calls") or []
    check("9i the as-of route's load runs the repair, with the same instant it "
          "bounded its own window at",
          len(repair_calls) == 1
          and repair_calls[0]["read_cut"] == tail_cut
          and repair_calls[0]["task_id"] == "online_orders",
          str(repair_calls)[:240])
    cap = {}
    drive(gia, "pos_transactions", wm, capture=cap)
    check("9j a route that is not as-of does not run it (its window has no "
          "exclusion to repair)",
          not cap.get("repair_calls"), str(cap.get("repair_calls"))[:200])

    # ------------------------------------------------------------------
    # 10. the row-clock guard (t_03d5ae59, ceiling t_dd1ed0d8) — a completion
    #     lands inside the order's own lifecycle window, measured in raw after
    #     the load
    # ------------------------------------------------------------------
    # The source enforces the floor (verisim t_c9ea180f: the pass refuses rows
    # its own clock has not reached, the promise gates completion forward, and
    # `online_orders_completed_after_placed` makes the database reject it) and now
    # the ceiling too (t_e1278564: a pass past `placed_dt + 24 h` derives the
    # order's instants from the order, and `006_online_order_ceiling.sql` clamped
    # what the earlier images wrote — 60 orders on test/107).
    # Raw cannot inherit any of it — every landzone column is TEXT from the API
    # JSON — so the EDW-side measurement is the whole guarantee, and 2 negative
    # rows per slot had already landed before the first fix. Neither direction is a
    # rounding artefact: they are what `mart_online_fulfillment` and
    # `GET /grocery/online/summary` publish as `avg_hours_to_fulfil` /
    # `avg_minutes_late` / `avg_fulfillment_hours`.
    clock = dict(getattr(gia, "RAW_ROW_CLOCK_ORDER", {}) or {})
    check("10a the row-clock registry names exactly online_orders' completion "
          "against its placement, with the source's lifecycle window as the "
          "span — on columns the relation really has",
          clock == {"online_orders": ((
              "completed_dt", "placed_dt", timedelta(hours=24)),)}
          and getattr(gia, "ONLINE_ORDER_MAX_FULFILLMENT_HOURS", None) == 24,
          f"{clock} hours={getattr(gia, 'ONLINE_ORDER_MAX_FULFILLMENT_HOURS', None)}")
    check("10b ... and every route it names is a configured table, so the guard "
          "is never selected by a task id that does not exist",
          set(clock) <= set(configs), str(sorted(set(clock) - set(configs))))

    def clock_guard_with(answers, cols=("order_id", "placed_dt", "completed_dt")):
        """Drive the guard against a scripted EDW connection (nothing written)."""
        edw = _ScriptedConn(answers)
        saved_cols = getattr(gia, "_raw_columns")
        setattr(gia, "_raw_columns", lambda *a, **k: list(cols))
        try:
            gia._assert_row_clock_order("online_orders", edw, "raw_online", "orders")
        except Exception as exc:  # noqa: BLE001 — the caller decides
            return f"{type(exc).__name__}: {exc}", edw
        finally:
            setattr(gia, "_raw_columns", saved_cols)
        return None, edw

    # The pre-card shape, measured on the EDW: 2 rows, one at the reported
    # worst -20 h 46 m (verisim's 988-row population on dev).
    err, edw = clock_guard_with([
        (2, "-1 day 20:46:00", "-00:05:00"),
        [("4c1f0a2e-7b9d-4a55-9d33-2b1f9f0e6a11", "2026-11-14 13:00:00-05",
          "2026-11-13 16:14:00-05"),
         ("bd0e5f77-1a44-4b0e-8a1c-6f0e2c9d7b22", "2026-11-14 11:20:00-05",
          "2026-11-14 11:15:00-05")],
    ])
    check("10c a row completed before it was placed fails the load, naming the "
          "count, the worst gap and the offending keys",
          err is not None and "2 row(s)" in err
          and "completed_dt BEFORE placed_dt" in err
          and "-1 day 20:46:00" in err
          and "4c1f0a2e-7b9d-4a55-9d33-2b1f9f0e6a11" in err,
          str(err)[:300])
    sql = edw.queries[1][0] if len(edw.queries) > 1 else ""
    check("10d ... and it compared the two clocks as TIMESTAMPTZ with the raw "
          "layer's empty-string NULL excluded — a text comparison of ISO "
          "timestamps is a different test that is mostly coincidentally right",
          '"completed_dt"::timestamptz < "placed_dt"::timestamptz' in sql
          and "\"completed_dt\" <> ''" in sql and "\"placed_dt\" <> ''" in sql,
          sql[:240])

    # 10e: a clean table costs one query per edge — the floor, and the ceiling
    # when the pair carries a span — and asks for keys on neither. The log lines
    # are part of the proof: they are how an operator reads "both edges measured"
    # in a green load.
    log_cap = _Capture()
    gia_log = logging.getLogger("gia_watermarks")
    gia_log.addHandler(log_cap)
    try:
        err, edw = clock_guard_with([(0, None, None), (0, None, None)])
    finally:
        gia_log.removeHandler(log_cap)
    said = " | ".join(r.getMessage() for r in log_cap.records)
    check("10e a clean table passes silently with one query per edge (floor and "
          "ceiling), never asks for keys, and says which edge it measured",
          err is None and len(edw.queries) == 2
          and all("COUNT(*)" in sql for sql, _ in edw.queries)
          and "completed_dt before placed_dt" in said
          and "completed_dt more than 24 h after placed_dt" in said,
          f"{err} {[q[0][:50] for q in edw.queries]} log={said[:180]}")

    err, edw = clock_guard_with([(0, None, None)], cols=("order_id",))
    check("10f a relation that carries neither clock column is skipped, not "
          "queried — the degrade rule makes absence a classified condition, and "
          "an absent pair has no row to violate",
          err is None and not edw.queries, str(edw.queries)[:200])

    saved_cols = getattr(gia, "_raw_columns")
    unregistered = _ScriptedConn([])
    setattr(gia, "_raw_columns", lambda *a, **k: ["order_id", "placed_dt", "completed_dt"])
    try:
        gia._assert_row_clock_order("pos_transactions", unregistered,
                                    "raw_pos", "transactions")
        unregistered_err = None
    except Exception as exc:  # noqa: BLE001 — the caller decides
        unregistered_err = f"{type(exc).__name__}: {exc}"
    finally:
        setattr(gia, "_raw_columns", saved_cols)
    check("10g a route the registry does not name is a no-op — no query, no "
          "column probe, no raise",
          unregistered_err is None and not unregistered.queries,
          f"{unregistered_err} {unregistered.queries}"[:200])

    class _BoomConn:
        """A connection whose cursor raises the way a bad cast does."""

        def __init__(self):
            self.rolled_back = False

        def cursor(self):
            raise gia.psycopg2.Error("invalid input syntax for type timestamp")

        def rollback(self):
            self.rolled_back = True

    boom = _BoomConn()
    saved_cols = getattr(gia, "_raw_columns")
    setattr(gia, "_raw_columns", lambda *a, **k: ["order_id", "placed_dt", "completed_dt"])
    try:
        gia._assert_row_clock_order("online_orders", boom, "raw_online", "orders")
        boom_err = None
    except Exception as exc:  # noqa: BLE001 — the caller decides
        boom_err = f"{type(exc).__name__}: {exc}"
    finally:
        setattr(gia, "_raw_columns", saved_cols)
    check("10h an unmeasurable probe fails the load and says so, after rolling "
          "the aborted transaction back — 'could not check' must never read as "
          "'the clock is fine'",
          boom_err is not None and "could not measure" in boom_err
          and boom.rolled_back, f"{boom_err} rolled_back={boom.rolled_back}")

    # 10i/10j: the wiring. The guard runs on EVERY load and the registry decides
    # which ones check something — so it is handed the route's own relation, not
    # a hardcoded one, and a route outside the registry costs nothing (10g).
    cap = {}
    drive(gia, "online_orders", wm, capture=cap,
          **as_of_kwargs(gia, "online_orders", tail_cut))
    check("10i the online_orders load runs the row-clock guard against "
          "raw_online.orders",
          cap.get("clock_calls") == [("online_orders", "raw_online", "orders")],
          str(cap.get("clock_calls"))[:200])
    cap = {}
    drive(gia, "pos_transactions", wm, capture=cap)
    check("10j ... and every other load is handed its own relation, so the "
          "registry — not the caller — is what scopes the check",
          cap.get("clock_calls") == [("pos_transactions", "raw_pos", "transactions")],
          str(cap.get("clock_calls"))[:200])

    # 10k/10l: the ceiling edge. The shape is the pre-fix 107 population's worst
    # row (37 days 02:00 past placement) plus one that only just crossed the
    # boundary — the second matters because the number the message has to show is
    # the WORST overshoot (the largest), not the smallest.
    err, edw = clock_guard_with([
        (0, None, None),
        (2, "1 day 00:05:00", "37 days 02:00:00"),
        [("8b2d5c14-3f0e-4a71-9c88-5d1e2f0a7b31",
          "2026-11-15 22:00:00-05", "2026-10-09 20:00:00-04"),
         ("c50a7e93-1b6d-42f8-8e07-9a3c4d5f6b02",
          "2026-11-15 21:40:00-05", "2026-11-14 21:35:00-05")],
    ])
    check("10k a completion past the registered span fails the load, naming the "
          "count, the WORST overshoot (the largest, not the smallest) and the "
          "offending keys",
          err is not None and "2 row(s)" in err
          and "completed_dt MORE THAN 24 h AFTER placed_dt" in err
          and "worst 37 days 02:00:00" in err
          and "8b2d5c14-3f0e-4a71-9c88-5d1e2f0a7b31" in err
          and "lifecycle window" in err,
          str(err)[:400])
    sql, params = edw.queries[-1] if edw.queries else ("", None)
    check("10l ... and it compared the clocks as TIMESTAMPTZ against "
          "`earlier + span` with a STRICT `>` (never `>=`), binding the span the "
          "registry carries — the source's repair clamps a jumped completion to "
          "exactly the boundary, so `>=` would flag the repair itself",
          '"completed_dt"::timestamptz > "placed_dt"::timestamptz + %s' in sql
          and ">=" not in sql
          and params == [timedelta(hours=24), 50],
          f"{sql[:220]} params={params}")

    # 10m: a pair registered with no span carries no ceiling — one query, not two.
    # Proven on a doctored copy of the registry so the shipped tuple is untouched.
    saved_clock = getattr(gia, "RAW_ROW_CLOCK_ORDER")
    setattr(gia, "RAW_ROW_CLOCK_ORDER",
            {"online_orders": (("completed_dt", "placed_dt", None),)})
    try:
        err, edw = clock_guard_with([(0, None, None)])
        floor_only = (err, len(edw.queries))
    finally:
        setattr(gia, "RAW_ROW_CLOCK_ORDER", saved_clock)
    check("10m a pair registered without a span carries no ceiling — the floor "
          "still runs, and the pair costs one query instead of two",
          floor_only[0] is None and floor_only[1] == 1,
          f"{floor_only[0]} queries={floor_only[1]}")

    # 10n/10o: the live band, both sides of the pipe. The unit checks above prove
    # the guard FIRES; these prove the DATA is inside the band it now enforces —
    # the source (whose clamp is verisim t_e1278564 + the 006 boot migration) and
    # the raw copy the loader wrote. The at-boundary count is reported because it
    # is the proof that a strict `>` is the right comparison: those rows exist and
    # none of them is a violation.
    hours = int(gia.ONLINE_ORDER_MAX_FULFILLMENT_HOURS)

    def _band(cur, rel, text_casts: bool):
        if text_casts:
            row_ok = f"completed_dt <> '' and placed_dt <> ''"
            dt, pt = "completed_dt::timestamptz", "placed_dt::timestamptz"
        else:
            row_ok = "completed_dt is not null and placed_dt is not null"
            dt, pt = "completed_dt", "placed_dt"
        cur.execute(
            f"select count(*) filter (where {dt} < {pt}), "
            f"       count(*) filter (where {dt} > {pt} + interval '{hours} hours'), "
            f"       count(*) filter (where {dt} = {pt} + interval '{hours} hours'), "
            f"       max({dt} - {pt}) "
            f"  from {rel} where {row_ok}")
        return cur.fetchone()

    src_note = "source DB not read"
    before = over = boundary = worst = None
    if conn is not None:
        try:
            with conn.cursor() as cur:
                cur.execute("select to_regclass('online.orders') is not null")
                present = cur.fetchone()[0]
                if present:
                    before, over, boundary, worst = _band(cur, "online.orders", False)
                    src_note = "online.orders"
                else:
                    src_note = "online.orders absent on this source (degrade)"
        except Exception as exc:  # noqa: BLE001 — report, don't crash the suite
            src_note = f"{type(exc).__name__}: {exc}"
    check("10n the SOURCE's own completions are inside the band the guard "
          f"enforces — 0 before placed_dt, 0 more than {hours} h after it "
          "(verisim t_e1278564's clamp + the 006 boot migration)",
          before == 0 and over == 0,
          f"{src_note} before_placed={before} over{hours}h={over} "
          f"exactly_at_boundary={boundary} worst={worst}")

    edw_conn = None
    raw_note = "EDW not read"
    raw_before = raw_over = raw_boundary = raw_worst = None
    try:
        edw_conn = gia._edw_conn()
        edw_conn.set_session(readonly=True)
        with edw_conn.cursor() as cur:
            cur.execute("select to_regclass('raw_online.orders') is not null")
            if cur.fetchone()[0]:
                raw_before, raw_over, raw_boundary, raw_worst = _band(
                    cur, "raw_online.orders", True)
                raw_note = "raw_online.orders"
            else:
                raw_note = "raw_online.orders absent on this slot (degrade)"
    except Exception as exc:  # noqa: BLE001 — report, don't crash the suite
        raw_note = f"{type(exc).__name__}: {exc}"
    finally:
        if edw_conn is not None:
            edw_conn.close()
    check("10o ... and the RAW copy the loader wrote is inside it too — the "
          "measurement the guard itself makes, on the landzone's TEXT columns",
          raw_before == 0 and raw_over == 0,
          f"{raw_note} before_placed={raw_before} over{hours}h={raw_over} "
          f"exactly_at_boundary={raw_boundary} worst={raw_worst}")
    check("10p ... and the two measurements agree, so the loader is not reading a "
          "different band than the source writes — a timezone or cast defect would "
          "show up as raw outside the band while the source is inside it",
          raw_before == before and raw_over == over,
          f"source=({before},{over}) raw=({raw_before},{raw_over}) "
          f"at_boundary source={boundary} raw={raw_boundary}")

    if conn is not None:
        conn.close()

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("FAILED: " + ", ".join(FAIL))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
