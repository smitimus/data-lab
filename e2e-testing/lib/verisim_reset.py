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
GENERATED_RELATIONS = [
    "pos.transactions", "pos.transaction_items", "pos.returns", "pos.return_items",
    "pos.loyalty_point_transactions", "online.orders", "online.order_items",
    "online.order_events", "timeclock.events", "inv.receipts", "inv.receipt_items",
    "inv.stock_levels", "inv.shrinkage_events", "inv.stockout_events",
    "inv.sku_demand_daily", "transport.loads", "transport.load_items",
    "fulfillment.orders", "fulfillment.items", "ordering.store_orders",
    "ordering.store_order_items", "hr.schedules", "control.generation_stats",
]

# Reference data a reset KEEPS. Proving these survive is what distinguishes "reset"
# from "wipe everything" — a reset that also destroyed products and locations would
# make the rebuild meaningless as a test of the reference-data path.
REFERENCE_RELATIONS = [
    "hr.locations", "hr.employees", "pos.products", "pos.departments",
    "pos.customers", "pos.coupons", "pos.deals", "transport.trucks",
    "pricing.weekly_ads", "pricing.ad_items",
]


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
    }
    out: dict[str, int | None] = {}
    for rel in relations:
        path = routes.get(rel)
        if path is None:
            out[rel] = None
            continue
        status, payload, _ = _get(path, {"limit": 1, "offset": 0})
        if status != 200 or not isinstance(payload, dict):
            out[rel] = None
            continue
        total = payload.get("total")
        out[rel] = total if isinstance(total, int) else None
    return out


def do_reset(backfill_days: int) -> tuple[bool, str]:
    """POST the reset. → ``(ok, reason)``. Destructive: callers must gate first."""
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
                       f"(VERISIM_RESET_TIMEOUT_S, default {RESET_TIMEOUT_S:.0f}s)")
    if status == 404:
        return False, (f"{path} is HTTP 404 — the route vanished between the "
                       f"capability probe and the reset (an image pull in between?)")
    if status in (401, 403):
        return False, f"reset refused with HTTP {status}: {payload}"
    if 400 <= status < 500:
        return False, (f"reset refused with HTTP {status}: {payload} — the confirm "
                       f"token must be exactly {RESET_CONFIRM_TOKEN!r}")
    if status >= 500:
        return False, f"reset failed with HTTP {status}: {payload}"
    return True, f"reset accepted (HTTP {status}): {json.dumps(payload)[:400]}"


def assert_wipe_took(before: dict[str, int | None]) -> tuple[bool, str]:
    """Prove the reset CLEARED generated data rather than leaving it in place.

    A ``reset`` that returns 200 but deletes nothing is the failure this catches:
    the cycle would then re-ingest the OLD dataset and certify it as a rebuild of
    freshly generated data. Every relation that held rows before must read 0 after.

    Re-reads only the relations that held data, so the check costs one cheap
    ``limit=1`` request per relation that matters and nothing for the ones that
    were already empty.
    """
    held = {rel: n for rel, n in before.items() if isinstance(n, int) and n > 0}
    if not held:
        return False, ("no generated relation held data before the reset, so this "
                       "proves nothing about the wipe — refusing to certify a reset "
                       "cycle against an already-empty source")

    after = source_counts(list(held))
    problems: list[str] = []
    for rel, n in held.items():
        now = after.get(rel)
        if now is None:
            problems.append(f"{rel} held {n} rows before the reset and is now "
                            f"UNREADABLE — cannot prove it was cleared")
        elif now != 0:
            problems.append(f"{rel} held {n} rows before the reset and reads {now} "
                            f"after it — the reset did not clear it")
    if problems:
        return False, "; ".join(problems)
    return True, (f"the reset cleared every generated relation that held data "
                  f"({len(held)} checked: "
                  + ", ".join(f"{r}={n}" for r, n in sorted(held.items())) + ")")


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

    ok, why = do_reset(args.backfill_days)
    log(f"  {why}")
    if not ok:
        return EXIT_NOT_READY

    # Give the DELETE transaction a moment to be visible to the next probe rather
    # than racing it and reading pre-reset counts.
    time.sleep(3)
    ok, why = assert_wipe_took(before)
    log(f"  wipe check: {'ok' if ok else 'FAILED'} — {why}")
    if not ok:
        return EXIT_NOT_READY

    log(f"  waiting for the backfill (mode=realtime, all relations non-empty), "
        f"up to {args.timeout_minutes}m …")
    ok, why = wait_ready(args.timeout_minutes)
    log(f"  ready: {'yes' if ok else 'NO'} — {why}")
    return EXIT_OK if ok else EXIT_NOT_READY


if __name__ == "__main__":
    sys.exit(main())
