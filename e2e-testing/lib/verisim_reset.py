#!/usr/bin/env python3
"""Drive the Verisim destructive re-seed and wait for the source to be ingestible.

Why this exists
---------------
Verisim gained ``POST /{industry}/generator/reset`` (verisim card t_e1a82c0c), a
destructive re-seed: with ``confirm=WIPE_AND_RESEED`` it clears every *generated*
relation (pos.transactions, online.*, inv.receipts, …) and re-arms a 30-day
backfill, keeping reference data (locations, employees, products, …). That is the
one operation that can invalidate a built EDW from underneath it, and therefore the
one operation the e2e full cycle has to be able to drive on demand — "give me fresh
mock data, then prove the pipeline still rebuilds and still reconciles against it".

What this deliberately does NOT do
----------------------------------
It does not re-implement "wait until the backfill is done". ``verisim_readiness``
already owns that question, and it owns it correctly: generator mode, the
backfill-progress probe, AND a non-empty probe of all 32 relations this repo
ingests, with the empty-vs-unloaded distinction that keeps a permanently-empty
relation from stalling the gate forever. A second, weaker wait here would be a
second place for the first-run race to reappear, so this module imports that gate
and defers to it.

The raw-layer consequence (the load-bearing part)
-------------------------------------------------
A reset invalidates the EDW. Two mechanisms, and the second is the dangerous one:

1. ``strategy="full"`` ingest tables are TRUNCATEd and reloaded, so they self-heal.
2. ``strategy="incremental"`` tables are a PK upsert over
   ``MAX(watermark_col)..now``. After a reset the source re-generates 30 days of
   history under FRESH primary keys, but the raw table's watermark is the
   *pre-reset* maximum — which sits at the end of the old history. So the next
   ingest's window is ``[pre-reset max, now]``: it fetches almost nothing and keeps
   100% of the rows the reset just destroyed upstream.

That second case does not trip ``verify_raw_vs_source``. That invariant is
excess-only and compares COUNTS, and a pre-reset EDW and a post-reset source are the
same magnitude (both ~30 days) — so the EDW can hold entirely the OLD dataset, every
gate green, and nothing reports a stale platform. The repair is the one already
documented in airflow/README.md ("Recovering from an excess"): drop every raw schema
and let the ingest rebuild. ``verisim-reset-cycle.sh`` does exactly that between
the reset and the re-ingest. This module refuses to run a reset without saying so,
so the drop cannot be skipped by someone who wires up only the happy path.

Capability detection
--------------------
These routes are NOT on every published image. They landed on verisim branch
``t_e1a82c0c-api-gaps`` (commits 1b94417, 19ed1f8, 54ed50a) and are absent from the
image this was written against (measured: ``/grocery/stats/range`` and
``/grocery/generator/reset`` both HTTP 404, and ``?format=csv`` returns the JSON
envelope unchanged). So a reset cycle against an older image must FAIL LOUDLY and
name the reason, never silently skip — a "reset cycle" that quietly did not reset
would certify a rebuild of the data that was already there, which is exactly the
false assurance this module exists to prevent.

CLI (run inside a container that shares the source's network — airflow-worker;
only airflow/dags and airflow/dbt are bind-mounted there, so this file is `docker
cp`'d in by the caller):

    python verisim_reset.py --probe                    # capability only, no writes
    python verisim_reset.py --reset --backfill-days 30 # destructive

Exit codes:
    0  ready (or, with --probe, capable)
    2  bad usage
    3  the running image does not serve these routes  (nothing was changed)
    4  the reset did not take, or the source never became ready
    5  a destructive precondition was not met (a load is in flight)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any

import requests

# ---------------------------------------------------------------------------
# Where things are
# ---------------------------------------------------------------------------

# Same address discipline as grocery_ingest_api and verisim_readiness: the Docker
# service name over the shared network, never the host IP. A stale IP makes the
# reset wipe a DIFFERENT instance's data (t_05b48b69) — and unlike an ingest, a
# destructive reset there is not recoverable by re-running the pipeline.
DEFAULT_API_BASE = "http://verisim-grocery:8000"
API_BASE = os.getenv("VERISIM_API_URL") or DEFAULT_API_BASE
INDUSTRY = os.getenv("VERISIM_INDUSTRY", "grocery")

REQUEST_TIMEOUT_S = float(os.getenv("VERISIM_PROBE_TIMEOUT_S", "20"))

# The reset POST is SYNCHRONOUS: the endpoint runs the whole wipe (27 tables, child
# first) in one transaction on the source's own connection and answers only after it
# commits. It is therefore sized by how much generated data the slot holds, not by how
# fast the route is.
#
# Measured on CT107 2026-11-22 against the 1.3.8 image, on a data dir holding 2.36M
# generated rows: `DELETE FROM fulfillment.items` alone ran for 3m19s inside the
# transaction. The 120 s floor this used to have therefore expired mid-wipe and the
# caller reported `reset request failed in transport (ReadTimeout)` while the server
# was still deleting — and then went on to drop the raw layer and rebuild against a
# half-wiped source. The disposable container the module was written against held
# 50,230 rows and wiped in 0.67 s, which is why 120 s looked generous.
#
# 60 min, and deliberately generous: the measured wipe was still inside its first
# table (of 27) after 4 minutes on this slot, and dev/106 holds a longer history than
# test/107 does. The cost of a high ceiling is a slower failure; the cost of a low one
# is a caller that treats a live DELETE as "the reset did not happen".
# Override with VERISIM_RESET_TIMEOUT_S on a bigger slot.
RESET_TIMEOUT_S = float(os.getenv("VERISIM_RESET_TIMEOUT_S", "3600"))

# The token the route requires. Named here so the refusal below can quote it and a
# caller cannot "fix" a 422 by dropping the parameter.
RESET_CONFIRM_TOKEN = "WIPE_AND_RESEED"

DEFAULT_BACKFILL_DAYS = 30

# Row count that proves the source regenerated history. Matches the floor
# full-cycle.sh's own backfill phase uses, so the two gates cannot disagree about
# what "backfilled" means.
BACKFILL_ROW_FLOOR = 50_000

# Exit codes (see the module docstring).
EXIT_OK = 0
EXIT_USAGE = 2
EXIT_NO_ROUTE = 3
EXIT_NOT_READY = 4
EXIT_UNSAFE = 5

# Where the branch that adds these routes lives, for the refusal message. Named in
# the failure so an operator does not have to go looking for it.
ROUTE_SOURCE = ("verisim branch t_e1a82c0c-api-gaps (commits 1b94417, 19ed1f8, "
                "54ed50a) — must be on main and a `latest` published")

# Relations a reset destroys. Listed so the refusal and the success message can
# name what was touched, and so the post-reset wipe check can prove the reset
# actually cleared generated data rather than reference data.
#
# `inv.stock_levels` is deliberately NOT here. It is SEED-ONLY state on the source
# side: `inventory.seed_inventory()` creates it once inside `seed_all()`, so a reset
# that emptied it would leave the generator writing stockouts and zero sales
# permanently (verisim measured 62,628 stockout events and no transactions). It sits
# in REFERENCE_RELATIONS below, and `assert_wipe_took` fails the run if a reset
# reports clearing it.
GENERATED_RELATIONS = [
    "pos.transactions", "pos.transaction_items", "pos.returns", "pos.return_items",
    "pos.loyalty_point_transactions", "online.orders", "online.order_items",
    "online.order_events", "timeclock.events", "inv.receipts", "inv.receipt_items",
    "inv.shrinkage_events", "inv.stockout_events",
    "inv.sku_demand_daily", "transport.loads", "transport.load_items",
    "fulfillment.orders", "fulfillment.items", "ordering.store_orders",
    "ordering.store_order_items", "hr.schedules", "control.generation_stats",
]

# Reference data a reset KEEPS. Proving these survive is what distinguishes "reset"
# from "wipe everything" — a reset that also destroyed products and locations would
# make the rebuild meaningless as a test of the reference-data path.
# Mirrors verisim's REFERENCE_TABLES["grocery"] (generator_reset.py) so the two
# lists cannot drift: `pos.deals` used to be here and does not exist (it is
# `pos.combo_deals`). `inv.suppliers` is not in verisim's list but is reference data
# all the same (it is absent from GROCERY_GENERATED_TABLES), and the card that asked
# for this cycle names it explicitly.
REFERENCE_RELATIONS = [
    "hr.locations", "hr.employees", "pos.products", "pos.departments",
    "pos.customers", "pos.coupons", "pos.combo_deals", "transport.trucks",
    "pricing.weekly_ads", "pricing.ad_items", "inv.stock_levels", "inv.suppliers",
    "pos.loyalty_members",
]

# The ONE reference relation allowed to move across a reset, and the reason: replayed
# sales sign new loyalty members up, so it only ever grows (measured 561 -> 830 by one
# run and 845 -> 1385 by another; it never shrinks). Asserting it unchanged would fail
# a healthy reset for correct behaviour.
REPLENISHED_REFERENCE = {"pos.loyalty_members"}


def log(msg: str) -> None:
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def _get(path: str, params: dict | None = None) -> tuple[int | None, Any, str | None]:
    """GET ``path`` → ``(status, json_body, error)``. status None = transport error."""
    url = f"{API_BASE}{path}"
    try:
        resp = requests.get(url, params=dict(params or {}), timeout=REQUEST_TIMEOUT_S)
    except requests.RequestException as exc:
        return None, None, f"{type(exc).__name__}: {exc}"
    try:
        payload = resp.json()
    except ValueError:
        payload = None
    if not isinstance(payload, (dict, list)):
        payload = None
    return resp.status_code, payload, None


def _post(path: str, params: dict | None = None,
          json_body: Any = None,
          timeout: float = RESET_TIMEOUT_S) -> tuple[int | None, Any, str | None]:
    url = f"{API_BASE}{path}"
    try:
        resp = requests.post(url, params=dict(params or {}), json=json_body,
                             timeout=timeout)
    except requests.RequestException as exc:
        return None, None, f"{type(exc).__name__}: {exc}"
    try:
        payload = resp.json()
    except ValueError:
        payload = None
    if not isinstance(payload, (dict, list)):
        payload = None
    return resp.status_code, payload, None


# ---------------------------------------------------------------------------
# Capability
# ---------------------------------------------------------------------------

def probe_capability() -> tuple[bool, str]:
    """Does this image serve ``generator/reset``? → ``(capable, reason)``.

    ``stats/range`` and the CSV middleware are deliberately NOT probed: they are not
    needed to drive a reset cycle, and ``reset`` is the single route whose absence
    makes the cycle meaningless. A capability check that demanded unrelated routes
    would refuse a reset cycle on an image that can perfectly well perform one.
    """
    path = f"/{INDUSTRY}/generator/reset"
    status, payload, error = _get(path)  # GET on a POST-only route: 405 means served
    if status is None:
        return False, (f"verisim API unreachable at {API_BASE} ({error}) — the reset "
                       f"cycle needs a live source and will not guess")
    if status == 404:
        return False, (
            f"{API_BASE}{path} is HTTP 404 — this image does not serve "
            f"{path}. The routes come from {ROUTE_SOURCE}. Re-pin the verisim image "
            f"to a build that has them, then re-run. Nothing was changed.")
    if status == 405:
        return True, f"{path} is served (405 on GET = POST-only route, as expected)"
    if 400 <= status < 500:
        return True, f"{path} is served (HTTP {status} on GET)"
    return False, (f"{API_BASE}{path} answered HTTP {status} — cannot establish that "
                   f"the reset route exists, so refusing rather than assuming")


# ---------------------------------------------------------------------------
# The reset itself
# ---------------------------------------------------------------------------

def source_counts(relations: list[str]) -> dict[str, int | None]:
    """count(*) per relation, read over the API's own paginated data routes.

    Deliberately NOT a direct DB connection: this module runs where the API is
    reachable and may not have source-DB credentials, and reading the same rows
    through the route the ingest reads keeps the pre/post comparison on one axis.
    A relation with no data route (or an unreadable one) maps to None and is
    reported, never silently treated as zero — "the wipe emptied it" and "we could
    not read it" are different findings.
    """
    # relation → data route. Only the ones a reset destroys that also have a route;
    # control.* and inv.stockout_events are covered by the source-DB check in the
    # shell script instead.
    routes = {
        "pos.transactions":        f"/{INDUSTRY}/pos/transactions",
        "pos.transaction_items":   f"/{INDUSTRY}/pos/transaction-items",
        "pos.returns":             f"/{INDUSTRY}/pos/returns",
        "pos.return_items":        f"/{INDUSTRY}/pos/return-items",
        "pos.loyalty_point_transactions":
                                  f"/{INDUSTRY}/pos/loyalty-point-transactions",
        "online.orders":           f"/{INDUSTRY}/online/orders",
        "online.order_items":      f"/{INDUSTRY}/online/order-items",
        "online.order_events":     f"/{INDUSTRY}/online/order-events",
        "timeclock.events":        f"/{INDUSTRY}/timeclock/events",
        "inv.receipts":            f"/{INDUSTRY}/inventory/receipts",
        "inv.receipt_items":       f"/{INDUSTRY}/inventory/receipt-items",
        "inv.stock_levels":        f"/{INDUSTRY}/inventory/stock-levels",
        "inv.shrinkage_events":    f"/{INDUSTRY}/inventory/shrinkage-events",
        "transport.loads":         f"/{INDUSTRY}/transport/loads",
        "transport.load_items":    f"/{INDUSTRY}/transport/load-items",
        "fulfillment.orders":      f"/{INDUSTRY}/fulfillment/orders",
        "fulfillment.items":       f"/{INDUSTRY}/fulfillment/items",
        "ordering.store_orders":   f"/{INDUSTRY}/ordering/orders",
        "ordering.store_order_items": f"/{INDUSTRY}/ordering/order-items",
        "hr.schedules":            f"/{INDUSTRY}/hr/schedules",
        # reference data — read with the same mechanism so the pre/post comparison
        # stays on one axis (see REFERENCE_RELATIONS / assert_reference_intact)
        "hr.locations":            f"/{INDUSTRY}/hr/locations",
        "hr.employees":            f"/{INDUSTRY}/hr/employees",
        "pos.products":            f"/{INDUSTRY}/pos/products",
        "pos.departments":         f"/{INDUSTRY}/pos/departments",
        "pos.customers":           f"/{INDUSTRY}/pos/customers",
        "pos.coupons":             f"/{INDUSTRY}/pos/coupons",
        "pos.combo_deals":         f"/{INDUSTRY}/pos/combo-deals",
        "pos.loyalty_members":     f"/{INDUSTRY}/pos/loyalty-members",
        "transport.trucks":        f"/{INDUSTRY}/transport/trucks",
        "pricing.weekly_ads":      f"/{INDUSTRY}/pricing/weekly-ads",
        "pricing.ad_items":        f"/{INDUSTRY}/pricing/ad-items",
        "inv.suppliers":           f"/{INDUSTRY}/inventory/suppliers",
    }
    out: dict[str, int | None] = {}
    for rel in relations:
        path = routes.get(rel)
        if path is None:
            out[rel] = None
            continue
        status, payload, _ = _get(path, {"limit": 1, "offset": 0})
        if status != 200:
            out[rel] = None
            continue
        if isinstance(payload, list):
            # The small reference routes (hr/locations, pos/departments,
            # pos/combo-deals, transport/trucks) are NOT paginated: they answer a bare
            # JSON array and ignore limit/offset. len() is the whole table for them —
            # measured 2026-11-22 on test/107, where `?limit=1` still returned every
            # row. The paginated ones carry `total`, which is the exact count.
            out[rel] = len(payload)
            continue
        if not isinstance(payload, dict):
            out[rel] = None
            continue
        total = payload.get("total")
        out[rel] = total if isinstance(total, int) else None
    return out


def do_reset(backfill_days: int) -> tuple[bool, str, dict | None]:
    """POST the reset. → ``(ok, reason, response_payload)``. Destructive: gate first."""
    path = f"/{INDUSTRY}/generator/reset"
    params = {"confirm": RESET_CONFIRM_TOKEN, "backfill_days": backfill_days}
    log(f"  RESET: POST {path}?confirm={RESET_CONFIRM_TOKEN}&backfill_days={backfill_days}")
    status, payload, error = _post(path, params=params)
    if status is None:
        # The wipe is synchronous, so a transport failure does not mean "nothing
        # happened" — it means we stopped listening. Say which, so the caller does not
        # drop the raw layer while a DELETE is still open on the source.
        return False, (f"reset request failed in transport ({error}). The wipe is "
                       f"synchronous: the server may still be deleting "
                       f"(VERISIM_RESET_TIMEOUT_S, default {RESET_TIMEOUT_S:.0f}s)"), None
    if status == 404:
        return False, (f"{path} is HTTP 404 — the route vanished between the "
                       f"capability probe and the reset (an image pull in between?)"), None
    if status in (401, 403):
        return False, f"reset refused with HTTP {status}: {payload}", None
    if 400 <= status < 500:
        return False, (f"reset refused with HTTP {status}: {payload} — the confirm "
                       f"token must be exactly {RESET_CONFIRM_TOKEN!r}"), None
    if status >= 500:
        return False, f"reset failed with HTTP {status}: {payload}", None
    return True, f"reset accepted (HTTP {status}): {json.dumps(payload)[:400]}", (
        payload if isinstance(payload, dict) else {})


def assert_wipe_took(before: dict[str, int | None],
                     cleared: dict[str, Any] | None) -> tuple[bool, str]:
    """Prove the reset CLEARED generated data rather than leaving it in place.

    A ``reset`` that returns 200 but deletes nothing is the failure this catches:
    the cycle would then re-ingest the OLD dataset and certify it as a rebuild of
    freshly generated data.

    The authority is the route's OWN accounting — ``tables_cleared`` in the response
    body — not a re-read of ``count(*)`` after the fact. Re-reading cannot work here
    and looked like a defect the first time it ran (t_bd653ceb, 2026-11-22): the
    reset re-arms the generator in the same transaction, so by the time a second
    request lands the source is legitimately re-populating, and "47 rows" is
    indistinguishable from "47 rows it failed to delete".

    ``cleared`` maps ``schema.table`` → rows deleted. Two assertions:
      * every relation that held rows before the reset appears with a positive count
        (if it is missing, the wipe skipped it — the failure this exists for);
      * ``inv.stock_levels`` does NOT appear: it is seed-only state, and a reset that
        cleared it would leave the generator writing stockouts and no sales.
    """
    held = {rel: n for rel, n in before.items() if isinstance(n, int) and n > 0}
    if not held:
        return False, ("no generated relation held data before the reset, so this "
                       "proves nothing about the wipe — refusing to certify a reset "
                       "cycle against an already-empty source")
    if not cleared:
        return False, ("the reset answered 200 without a `tables_cleared` map, so the "
                       "server did not say what it deleted — cannot certify the wipe")

    problems: list[str] = []
    for rel, n in held.items():
        now = cleared.get(rel)
        if not isinstance(now, int):
            problems.append(f"{rel} held {n} rows before the reset and is absent from "
                            f"tables_cleared — the wipe did not cover it")
        elif now <= 0:
            problems.append(f"{rel} held {n} rows before the reset and the reset "
                            f"reports {now} deleted")
    if isinstance(cleared.get("inv.stock_levels"), int) and cleared["inv.stock_levels"] > 0:
        problems.append("the reset cleared inv.stock_levels (%s rows) — it is seed-only "
                        "state; emptying it leaves the generator writing stockouts and "
                        "no sales" % cleared["inv.stock_levels"])
    if problems:
        return False, "; ".join(problems)
    total = sum(v for v in cleared.values() if isinstance(v, int))
    return True, (f"the reset cleared every generated relation that held data "
                  f"({len(held)} checked, {total:,} rows over {len(cleared)} tables; "
                  f"inv.stock_levels untouched)")


def assert_reference_intact(before: dict[str, int | None],
                            after: dict[str, int | None]) -> tuple[bool, str]:
    """Prove the reset KEPT reference data — the other half of "reset" vs "wipe all".

    A reset that also emptied products or locations would leave the generator writing
    FK-less garbage, and the rebuild would then be certifying a broken source. Every
    reference relation must read the same count afterwards, with one documented
    exception (REPLENISHED_REFERENCE): replayed sales sign loyalty members up, so that
    one may only GROW. A shrink is still a failure — it means rows were deleted.
    """
    problems: list[str] = []
    kept: list[str] = []
    grew: list[str] = []
    for rel in sorted(before):
        n, now = before[rel], after.get(rel)
        if n is None or now is None:
            problems.append(f"{rel} is unreadable over the API (before={n}, after={now}) "
                            f"— cannot prove it survived the reset")
            continue
        if rel in REPLENISHED_REFERENCE:
            if now < n:
                problems.append(f"{rel} SHRANK across the reset ({n} -> {now}); it is "
                                f"only allowed to grow")
            elif now > n:
                grew.append(f"{rel} {n}->{now}")
            else:
                kept.append(f"{rel}={n}")
            continue
        if now != n:
            problems.append(f"{rel} changed across the reset ({n} -> {now})")
        else:
            kept.append(f"{rel}={n}")
    if problems:
        return False, "; ".join(problems)
    msg = f"{len(kept)} reference relation(s) survived unchanged: " + ", ".join(kept)
    if grew:
        msg += " (allowed to grow: " + ", ".join(grew) + ")"
    return True, msg


def wait_ready(timeout_min: int) -> tuple[bool, str]:
    """Wait until the source is ingestible, delegating to verisim_readiness.

    That gate is the one this repo already trusts in front of every ingest
    (``grocery_complete_pipeline.wait_for_verisim_readiness``). It checks the
    generator is in ``realtime``, that backfill-progress is not in progress, and
    that all 32 relations this repo ingests are served and non-empty. Re-using it
    means a reset cycle cannot certify readiness under weaker rules than a normal
    pipeline run does.
    """
    try:
        # Explicit, not left to the interpreter: `python /tmp/x.py` puts /tmp on
        # sys.path, NOT the dags directory, so the import fails on the very module
        # this defers to unless the path is added here. Mirrors what
        # verisim_readiness._DAGS_DIR does for its own three callers.
        dags_dir = os.getenv("AIRFLOW_DAGS_DIR", "/opt/airflow/dags")
        if dags_dir not in sys.path:
            sys.path.insert(0, dags_dir)
        from verisim_readiness import check  # noqa: PLC0415
    except ImportError as exc:
        return False, (
            f"cannot import verisim_readiness ({exc}). This module must run where "
            f"airflow/dags is importable — inside airflow-worker, which shares the "
            f"source's Docker network (see the module docstring).")
    deadline = time.monotonic() + timeout_min * 60
    last = "(no probe yet)"
    while True:
        ready, reason = check(INDUSTRY)
        if ready:
            return True, reason
        last = reason
        if time.monotonic() >= deadline:
            return False, f"gave up after {timeout_min} min — last probe: {reason}"
        log(f"  WAIT: not ready ({last})")
        time.sleep(30)


def main(argv: list[str] | None = None) -> int:
    # FIRST statement: `INDUSTRY` is read below (the --industry default) and written
    # below that, so Python requires the global declaration before any read in this
    # scope. Declaring it after the read is a SyntaxError, not a style nit.
    global INDUSTRY

    parser = argparse.ArgumentParser(
        description="Probe or run the Verisim destructive re-seed (t_48de0c91).")
    parser.add_argument("--probe", action="store_true",
                        help="report whether this image serves the reset route, and "
                             "exit without changing anything")
    parser.add_argument("--reset", action="store_true",
                        help="DESTRUCTIVE: wipe generated data and re-arm the backfill")
    parser.add_argument("--backfill-days", type=int, default=DEFAULT_BACKFILL_DAYS)
    parser.add_argument("--timeout-minutes", type=int, default=45)
    parser.add_argument("--industry", default=INDUSTRY)
    args = parser.parse_args(argv)

    if not args.probe and not args.reset:
        parser.error("choose --probe or --reset")

    # A module attribute, not a bare local: every route path in this module is
    # built from it.
    INDUSTRY = args.industry

    log(f"verisim_reset | api={API_BASE} industry={INDUSTRY}")

    capable, reason = probe_capability()
    log(f"  capability: {'YES' if capable else 'NO'} — {reason}")
    if not capable:
        return EXIT_NO_ROUTE
    if args.probe:
        return EXIT_OK

    # ---- destructive path -------------------------------------------------
    log(f"  RESET destroys generated data ({len(GENERATED_RELATIONS)} relations) and "
        f"keeps reference data ({len(REFERENCE_RELATIONS)}).")
    before = source_counts(GENERATED_RELATIONS)
    readable = {r: n for r, n in before.items() if n is not None}
    log(f"  pre-reset generated rows on {len(readable)} readable route(s): "
        + ", ".join(f"{r}={n}" for r, n in sorted(readable.items())))
    before_ref = source_counts(REFERENCE_RELATIONS)
    log(f"  reference rows (must survive): "
        + ", ".join(f"{r}={n}" for r, n in sorted(before_ref.items())))

    ok, why, payload = do_reset(args.backfill_days)
    log(f"  {why}")
    if not ok:
        return EXIT_NOT_READY
    if payload:
        log(f"  window: mode={payload.get('mode')} "
            f"{payload.get('backfill_start')} .. {payload.get('backfill_end')} "
            f"(backfill_days={payload.get('backfill_days')})")

    # The wipe is proved from the route's own `tables_cleared` accounting, not from a
    # re-read: the reset re-arms the generator in the same transaction, so a count
    # taken afterwards is measuring the new data too.
    cleared = (payload or {}).get("tables_cleared")
    ok, why = assert_wipe_took(before, cleared if isinstance(cleared, dict) else None)
    log(f"  wipe check: {'ok' if ok else 'FAILED'} — {why}")
    if not ok:
        return EXIT_NOT_READY

    after_ref = source_counts(REFERENCE_RELATIONS)
    ok, why = assert_reference_intact(before_ref, after_ref)
    log(f"  reference check: {'ok' if ok else 'FAILED'} — {why}")
    if not ok:
        return EXIT_NOT_READY

    log(f"  waiting for the backfill (mode=realtime, all relations non-empty), "
        f"up to {args.timeout_minutes}m …")
    ok, why = wait_ready(args.timeout_minutes)
    log(f"  ready: {'yes' if ok else 'NO'} — {why}")
    return EXIT_OK if ok else EXIT_NOT_READY


if __name__ == "__main__":
    sys.exit(main())
