"""
Verisim Support source readiness gate
=====================================

The gate `support_complete_pipeline` waits behind before it triggers
`support_ingest_api` — the support-industry counterpart of `verisim_readiness.py`,
which does the same job for `grocery_complete_pipeline`.

Why it exists
-------------
`support_complete_pipeline` is a scheduled DAG (daily, `0 4 * * *`) and the
provisioning path arms it on every slot (`ARMED_DAGS`). Unpausing a scheduled DAG
starts its current interval at once, so the first run of a freshly provisioned
slot races `verisim-support`'s own bootstrap: a fresh `${CONF}/verisim-support`
backfills ~30 days and then switches to `realtime` (start.sh), and while it is
still backfilling the 14 `/support/*` routes either do not answer yet or serve an
in-progress history. `support_ingest_api` creates each raw table lazily from its
first non-empty page and `verify_raw_vs_source` reconciles it against the LIVE
source, so an ingest released too early fails on its own proof rather than
producing anything useful — the same first-run failure `verisim_readiness` was
built to turn into a wait for grocery (t_17927141).

The gate is in the umbrella DAG, not inside `support_ingest_api`, so that a manual
`support_ingest_api` trigger keeps its exact current behaviour (grocery draws the
line in the same place: `grocery_ingest_api` has no gate of its own).

What "ready" means
------------------
Ready == the source can satisfy the support ingest DAG. Concretely, all of:

1. ``GET /health``                            -> ``details.support == "healthy"``
2. ``GET /support/status``                    -> ``state.is_running`` is true and
                                                 ``state.mode == "realtime"``
                                                 (``stopped`` and ``backfill`` are
                                                 both "not ready")
3. ``GET /support/stats/backfill-progress``   -> ``in_progress`` is false
4. **every** route ``support_ingest_api.TABLE_CONFIGS`` loads answers 200 — and,
   for a table the EDW does not hold yet, advertises at least one row.

Checks 1-3 run first and cost three requests; while they fail, check 4 is skipped
for that poke, so a bootstrapping generator is not probed 14 times a minute.

Why the probe list is derived, never listed here
------------------------------------------------
It is built from ``support_ingest_api.TABLE_CONFIGS`` + ``SOURCE_RELATIONS`` (the
same registry that defines the load), so a table added to the ingest joins the
gate in the same commit and the failure reads "waiting for source relation
support.tickets" at the sensor instead of as a 404 eleven minutes into the run.
``dags/tests/test_verisim_support_readiness.py`` pins that derivation.

Failure-mode rules (fail closed)
--------------------------------
* An endpoint the source does not serve (HTTP 404) -> **not ready**, named by its
  source relation. Support's staging models hard-`source()` their relations (every
  model is 1:1 with a source table, `airflow/dbt/support/README.md`), so a missing
  relation breaks `dbt parse` for the whole layer and blocking is the only safe
  answer. The grocery gate's degrade exemption exists for models written to
  survive an absence; support has none and no such branch here.
* A 4xx that is not a 404 -> a **warning**, not a block: it is this module asking
  wrongly (probe params), not the source being unready. Named in the verdict.
* Empty rows, an unreachable endpoint, a 5xx, or a 200 with no row count -> **not
  ready when the raw table does not exist yet** (the ingest would create nothing
  and dbt staging would fail on a missing relation), and a **warning** when the
  raw table is already loaded (a fact about the source that waiting cannot change).
* The raw-table inventory is read once per poke from the EDW; if that read fails
  the gate does **not** block on emptiness (it treats every table as present), so
  the gate's own inability to probe can never wedge the pipeline.

Operational notes
-----------------
* Teardown-free: the sensor uses ``mode="reschedule"``, so waiting costs only a
  queued task.
* ``READINESS_TIMEOUT_MIN`` bounds the wait (default 120). If the source never
  becomes ready the run fails loudly in the sensor, with the last reason in the
  task log, and the next daily interval retries by itself.
* Env knobs: ``SUPPORT_API_URL`` (the same variable the ingest reads, so a slot
  pointing the ingest at another stack points the gate there too),
  ``VERISIM_SUPPORT_READINESS_TIMEOUT_MIN``,
  ``VERISIM_SUPPORT_READINESS_POKE_S``, ``VERISIM_PROBE_TIMEOUT_S``,
  ``VERISIM_SUPPORT_READINESS_LOOKBACK_DAYS``.
* CLI (inside a container that shares the source's network — airflow-worker):
      docker exec airflow-worker python /opt/airflow/dags/verisim_support_readiness.py --wait
  Exit code 0 = ready, 1 = not ready / timed out.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

import requests

log = logging.getLogger(__name__)

# The industry key the support API reports in /health's `details` map. A stale or
# mis-pointed URL is caught by its absence (the grocery API answers `grocery`).
INDUSTRY = "support"

# The SAME env var support_ingest_api reads (SUPPORT_API_URL), so the gate and the
# load always address one source. Default: the verisim-support stack on the shared
# Docker network (start.sh brings it up before airflow, t_f335d8ce) — never the
# host's IP, for the reason verisim_readiness gives (t_05b48b69).
API_BASE = os.getenv("SUPPORT_API_URL", "http://verisim-support:8000")

REQUEST_TIMEOUT_S = float(os.getenv("VERISIM_PROBE_TIMEOUT_S", "10"))
POKE_INTERVAL_S = int(os.getenv("VERISIM_SUPPORT_READINESS_POKE_S", "60"))
# 2h: comfortably longer than a fresh-host bootstrap, short enough that a
# permanently-unavailable source surfaces inside a single daily interval.
READINESS_TIMEOUT_MIN = int(os.getenv("VERISIM_SUPPORT_READINESS_TIMEOUT_MIN", "120"))

# Modes in which the source is serving complete data.
READY_MODES = ("realtime",)

# Rolling window for the date-bounded probes. The six incremental routes declare
# `created_after`/`created_before`; asking with the same span a first ingest would
# read keeps the probe parameters shaped like the real request.
LOOKBACK_DAYS = int(os.getenv("VERISIM_SUPPORT_READINESS_LOOKBACK_DAYS", "365"))

# The DAG whose table registry defines readiness. Lives beside this module in
# `dags/`; imported lazily (see _ingest_registry).
INGEST_MODULE = "support_ingest_api"

# How many offenders a verdict reason names before it summarises the rest.
REASON_LIST_LIMIT = 5

_DAGS_DIR = os.path.dirname(os.path.abspath(__file__))

_registry: tuple[list, dict] | None = None


def _ingest_registry() -> tuple[list, dict]:
    """``(TABLE_CONFIGS, SOURCE_RELATIONS)`` from the ingest DAG. Imported once.

    Lazy and failure-tolerant on purpose: this module is imported at DAG-parse
    time by ``support_complete_pipeline``, and a hard import failure here would
    remove the pipeline DAG from the Airflow UI. A failure is recorded in the
    evidence and turned into a *verdict* ("cannot verify the source against the
    ingest registry") which the sensor timeout bounds.
    """
    global _registry
    if _registry is None:
        if _DAGS_DIR not in sys.path:
            sys.path.insert(0, _DAGS_DIR)
        import importlib

        module = importlib.import_module(INGEST_MODULE)
        configs = list(module.TABLE_CONFIGS)
        relations = dict(module.SOURCE_RELATIONS)
        unmapped = sorted(c[0] for c in configs if c[0] not in relations)
        if unmapped:
            raise ValueError(
                f"{INGEST_MODULE}.SOURCE_RELATIONS has no source relation for: "
                + ", ".join(unmapped)
            )
        _registry = (configs, relations)
    return _registry


def _param_value(moment: datetime, param_name: str | None) -> str:
    """Format a window boundary the way the ingest does (``ingest_table._fmt``)."""
    iso = moment.isoformat()
    return iso[:10] if param_name and param_name.endswith("_date") else iso


def required_probes(now: datetime | None = None) -> list[tuple[str, dict, str, str, str]]:
    """Every source relation this DAG's ingest depends on, as probe descriptors.

    One entry per ``support_ingest_api.TABLE_CONFIGS`` row:
    ``(api_path, query_params, source_relation, raw_relation, task_id)``.

    ``query_params`` mirrors what ``ingest_table`` sends for that row: ``limit=1``,
    plus the rolling window for the routes that declare start/end parameters — a
    bare ``limit`` is enough for the others (both shapes measured 200 on
    prod/109, 2026-12-19).
    """
    configs, relations = _ingest_registry()
    end = now or datetime.now(timezone.utc)
    start = end - timedelta(days=LOOKBACK_DAYS)

    probes: list[tuple[str, dict, str, str, str]] = []
    for (task_id, api_path, raw_schema, raw_table, _pk_col, _strategy, _watermark,
         api_start_param, api_end_param) in configs:
        params: dict[str, Any] = {"limit": 1}
        if api_start_param:
            params[api_start_param] = _param_value(start, api_start_param)
            params[api_end_param] = _param_value(end, api_end_param)
        probes.append((
            api_path,
            params,
            relations[task_id],
            f"{raw_schema}.{raw_table}",
            task_id,
        ))
    return probes


def _raw_table_inventory() -> tuple[set[str] | None, str | None]:
    """``{'raw_support.tickets', ...}`` — the raw tables the EDW already holds.

    ``(None, reason)`` when the EDW cannot be read: the caller then treats every
    table as present (a gate that blocks because *it* cannot look something up
    would be a deadlock).
    """
    try:
        from support_ingest_api import edw_connect
    except Exception as exc:  # noqa: BLE001 — any import failure means "unknown"
        return None, f"{type(exc).__name__}: {exc}"

    try:
        conn = edw_connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT table_schema || '.' || table_name "
                    "FROM information_schema.tables "
                    "WHERE table_schema LIKE 'raw\\_%'"
                )
                return {row[0] for row in cur.fetchall()}, None
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 — EDW unreachable is not source unreadiness
        return None, f"{type(exc).__name__}: {exc}"


# ---------------------------------------------------------------------------
# Probe (I/O)
# ---------------------------------------------------------------------------

def _get(path: str, params: Mapping[str, Any] | None = None,
         timeout: float | None = None) -> tuple[int | None, Any, str | None]:
    """GET ``path`` -> ``(status_code, json_body, error)``."""
    url = f"{API_BASE}{path}"
    try:
        resp = requests.get(url, params=dict(params or {}),
                            timeout=timeout or REQUEST_TIMEOUT_S)
    except requests.RequestException as exc:
        return None, None, str(exc)
    try:
        payload = resp.json()
    except ValueError:
        payload = None
    if not isinstance(payload, (dict, list)):
        payload = None
    return resp.status_code, payload, None


def _json(path: str, params: Mapping[str, Any] | None = None,
          timeout: float | None = None) -> dict | None:
    """``_get`` for probes where any failure simply means "cannot prove readiness"."""
    status, payload, error = _get(path, params, timeout)
    if status != 200 or not isinstance(payload, dict):
        log.warning("[support-readiness] %s%s failed (status=%s%s)",
                    API_BASE, path, status, f", {error}" if error else "")
        return None
    return payload


def _total_of(payload: Any) -> int | None:
    """Row count advertised by an endpoint, or None when it advertises none.

    ``{"total": n}`` for the paginated routes, the list length for the bare-array
    master routes (``/support/hr/locations``, ``/support/queues``,
    ``/support/categories``, ``/support/training/courses`` — measured on prod/109,
    2026-12-19), and ``len(data)`` for a payload carrying ``data`` without ``total``.
    """
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict):
        total = payload.get("total")
        if isinstance(total, int):
            return total
        data = payload.get("data")
        if isinstance(data, list):
            return len(data)
    return None


def collect_evidence(timeout: float | None = None,
                     now: datetime | None = None) -> dict:
    """Gather one readiness snapshot. Pure I/O; the verdict is in evaluate_readiness."""
    evidence: dict[str, Any] = {
        "health": _json("/health", timeout=timeout),
        "status": _json(f"/{INDUSTRY}/status", timeout=timeout),
        "backfill": _json(f"/{INDUSTRY}/stats/backfill-progress", timeout=timeout),
        "probes": {},
        "probe_error": None,
        "probes_skipped": None,
        "raw_tables": None,
        "raw_tables_error": None,
    }

    try:
        probes = required_probes(now=now)
    except Exception as exc:  # noqa: BLE001 — verdict, not traceback
        evidence["probe_error"] = f"{type(exc).__name__}: {exc}"
        log.error("[support-readiness] cannot derive the required source relations "
                  "from %s: %s", INGEST_MODULE, exc)
        return evidence

    state_reason = _state_reason(evidence)
    if state_reason is not None:
        evidence["probes_skipped"] = state_reason
        log.info("[support-readiness] generator state not ready (%s) — skipping this "
                 "poke's %d source-relation probe(s)", state_reason, len(probes))
        return evidence

    for api_path, params, relation, raw_relation, task_id in probes:
        status, payload, error = _get(api_path, params, timeout)
        total = _total_of(payload) if status == 200 else None
        evidence["probes"][api_path] = {
            "task_id": task_id,
            "params": params,
            "status": status,
            "total": total,
            "relation": relation,
            "raw_table": raw_relation,
        }
        if status != 200:
            log.warning("[support-readiness] %s%s (%s) -> status=%s%s",
                        API_BASE, api_path, relation, status,
                        f" ({error})" if error else "")

    evidence["raw_tables"], evidence["raw_tables_error"] = _raw_table_inventory()
    if evidence["raw_tables_error"]:
        log.warning("[support-readiness] cannot read the EDW raw-table inventory (%s) "
                    "— an empty source endpoint is reported, not treated as "
                    "unreadiness", evidence["raw_tables_error"])

    return evidence


# ---------------------------------------------------------------------------
# Verdict (pure — no I/O, unit-testable)
# ---------------------------------------------------------------------------

def _state_reason(evidence: Mapping[str, Any]) -> str | None:
    """Reason the *generator state* is not ready, or None when it is."""
    health = evidence.get("health")
    if health is None:
        return "verisim-support API /health unreachable or non-200"
    if health.get("status") != "healthy":
        return f"verisim-support API /health status={health.get('status')!r}"
    details = health.get("details") or {}
    if details.get(INDUSTRY) != "healthy":
        return (f"verisim-support API reports {INDUSTRY}={details.get(INDUSTRY)!r} "
                f"(a mis-pointed source answers with another industry's key)")

    status = evidence.get("status")
    if status is None:
        return f"/{INDUSTRY}/status unreachable or non-200"
    state = status.get("state") or {}
    if not state:
        return f"/{INDUSTRY}/status returned no generator state"

    mode = state.get("mode")
    if not state.get("is_running"):
        return (f"generator not running (mode={mode!r}, "
                f"is_running={state.get('is_running')!r})")
    if mode not in READY_MODES:
        progress = evidence.get("backfill") or {}
        extra = ""
        if mode == "backfill" and "pct_complete" in progress:
            extra = (f" pct_complete={progress['pct_complete']}%"
                     f" days_remaining={progress.get('days_remaining')}")
        return f"generator mode={mode!r} — verisim-support still bootstrapping{extra}"

    backfill = evidence.get("backfill")
    if backfill is None:
        return f"/{INDUSTRY}/stats/backfill-progress unreachable or non-200"
    if backfill.get("in_progress"):
        return ("backfill in progress "
                f"(pct_complete={backfill.get('pct_complete')}%, "
                f"days_remaining={backfill.get('days_remaining')})")
    return None


def _capped(items: list[str]) -> str:
    shown = items[:REASON_LIST_LIMIT]
    extra = (f" (+{len(items) - REASON_LIST_LIMIT} more)"
             if len(items) > REASON_LIST_LIMIT else "")
    return ", ".join(shown) + extra


def evaluate_readiness(evidence: Mapping[str, Any]) -> tuple[bool, str]:
    """Decide readiness from an evidence dict, returning ``(ready, reason)``.

    ``reason`` always explains the verdict and carries the evidence behind it, so
    the sensor's task log is self-diagnosing (named by source relation).
    """
    state_reason = _state_reason(evidence)
    if state_reason is not None:
        return False, state_reason

    probe_error = evidence.get("probe_error")
    if probe_error:
        return False, (
            "cannot verify the source against the ingest registry "
            f"({INGEST_MODULE}): {probe_error}"
        )

    probes = evidence.get("probes") or {}
    if not probes:
        return False, (
            "no source-relation probes were collected for a ready generator — "
            f"refusing to declare readiness without checking {INGEST_MODULE}.TABLE_CONFIGS"
        )

    raw_tables = evidence.get("raw_tables")

    missing: list[str] = []
    unreachable: list[str] = []
    empty_new: list[str] = []
    empty_loaded: list[str] = []
    rejected: list[str] = []
    populated: list[str] = []

    for api_path, probe in sorted(probes.items()):
        relation = probe.get("relation") or api_path
        raw_table = probe.get("raw_table")
        probe_status = probe.get("status")
        total = probe.get("total")

        if probe_status == 404:
            # A route the source does not serve. Support staging models
            # hard-source() their relations, so there is no degrade exemption to
            # apply: a 404 here breaks `dbt parse` for the whole layer.
            missing.append(f"source relation {relation} not served ({api_path} -> HTTP 404)")
        elif probe_status is not None and 400 <= probe_status < 500:
            rejected.append(f"{api_path} (HTTP {probe_status})")
        elif probe_status != 200:
            unreachable.append(f"{relation} ({api_path} -> {probe_status!r})")
        elif total is None:
            unreachable.append(f"{relation} ({api_path} -> 200 with no row count)")
        elif total <= 0:
            if raw_tables is not None and raw_table not in raw_tables:
                empty_new.append(
                    f"source relation {relation} serving no rows yet "
                    f"({api_path} -> total=0, {raw_table} not loaded yet)")
            else:
                empty_loaded.append(f"{relation} ({api_path} -> total=0)")
        else:
            populated.append(f"{relation}={total}")

    rejected_note = ""
    if rejected:
        detail = ", ".join(rejected)
        rejected_note = ("; probe(s) rejected by the API, not treated as unreadiness "
                         f"(probe params need fixing): {detail}")
        log.warning("[support-readiness] probe(s) rejected by the API, not treated as "
                    "unreadiness (probe params need fixing): %s", detail)

    empty_note = ""
    if empty_loaded:
        detail = ", ".join(empty_loaded)
        empty_note = f"; already-loaded table(s) serving no rows (not blocking): {detail}"
        log.warning("[support-readiness] %d source relation(s) serving no rows but already "
                    "loaded into the EDW (not blocking): %s", len(empty_loaded), detail)

    problems: list[str] = []
    if missing:
        problems.append(
            f"waiting for {len(missing)} of {len(probes)} source relation(s) this DAG "
            f"ingests that the source does not serve: {_capped(missing)}")
    if unreachable:
        problems.append(
            f"{len(unreachable)} source endpoint(s) unreachable: {_capped(unreachable)}")
    if empty_new:
        problems.append(
            f"waiting for {len(empty_new)} source relation(s) serving no rows yet (their "
            "raw table would never be created, so dbt staging would fail on a missing "
            f"relation): {_capped(empty_new)}")
    if problems:
        return False, "; ".join(problems) + empty_note + rejected_note

    return True, (
        f"mode=realtime, backfill complete — all {len(populated)} source relations "
        f"this DAG ingests are served and non-empty" + empty_note + rejected_note
    )


# ---------------------------------------------------------------------------
# Sensor / CLI entry points
# ---------------------------------------------------------------------------

def check(timeout: float | None = None) -> tuple[bool, str]:
    """One probe + verdict, logged so the sensor's task log carries the reason."""
    ready, reason = evaluate_readiness(collect_evidence(timeout=timeout))
    if ready:
        log.info("[support-readiness] READY — %s", reason)
    else:
        log.warning("[support-readiness] NOT READY — %s", reason)
    return ready, reason


def is_ready() -> bool:
    """``PythonSensor`` callable: true once verisim-support is serving data."""
    return check()[0]


def wait_until_ready(timeout_min: int = READINESS_TIMEOUT_MIN,
                     interval_s: int = POKE_INTERVAL_S) -> bool:
    """Poll until ready or ``timeout_min`` elapses. Used by the CLI/harness path."""
    deadline = time.monotonic() + timeout_min * 60
    while True:
        ready, reason = check()
        if ready:
            return True
        if time.monotonic() >= deadline:
            log.error("[support-readiness] giving up after %s min — last probe: %s",
                      timeout_min, reason)
            return False
        log.info("[support-readiness] retrying in %ss", interval_s)
        time.sleep(interval_s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verisim Support source readiness probe (0 = ready, 1 = not ready).",
    )
    parser.add_argument("--wait", action="store_true",
                        help="poll until ready instead of probing once")
    parser.add_argument("--timeout-minutes", type=int, default=READINESS_TIMEOUT_MIN)
    parser.add_argument("--interval-seconds", type=int, default=POKE_INTERVAL_S)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    ready = (wait_until_ready(args.timeout_minutes, args.interval_seconds)
             if args.wait else check()[0])
    print("READY" if ready else "NOT READY")
    return 0 if ready else 1


if __name__ == "__main__":
    sys.exit(main())
