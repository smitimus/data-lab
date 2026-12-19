#!/usr/bin/env python3
"""
test_verisim_support_readiness.py — the support readiness gate's verdict logic
==============================================================================

`verisim_support_readiness.py` is the sensor `support_complete_pipeline` waits
behind before it triggers `support_ingest_api` (t_f0d87e47). Three things in it
are load-bearing and none is visible from reading a green run:

  1. **The probe list is DERIVED, never listed.** `required_probes()` walks
     `support_ingest_api.TABLE_CONFIGS` + `SOURCE_RELATIONS`, so a table added to
     the ingest joins the gate in the same commit. A hand-written list would let
     the gate pass while a route the ingest loads is missing — the failure then
     arrives as a 404 eleven minutes into a run (the grocery lesson, t_17927141).
  2. **The verdict fails closed.** 404, unreachable, a 200 with no row count, or
     an empty table not yet loaded are all "not ready" and name the relation.
     Support has NO degrade exemption (every staging model hard-`source()`s its
     relation), so a 404 here is never downgraded to a warning. A 4xx that is not
     404 is a probe-param warning, not unreadiness.
  3. **State gates the probes.** While the generator reports `backfill` or
     `stopped`, the 14 data probes are skipped rather than spent; and a
     `/health` that answers with another industry's key (`grocery`) is a
     mis-pointed source, not a ready one.

Static tier (run_all.py): stdlib only — `requests`, `airflow`, `psycopg2` are
never imported (the module is loaded with a `requests` stand-in and the probe
functions are replaced for the I/O cases). Supports both dialects of
`TABLE_CONFIGS` (9-tuple rows, the shape `support_ingest_api.py` declares).

    python3 airflow/dags/tests/test_verisim_support_readiness.py
    python3 airflow/dags/tests/run_all.py --only test_verisim_support_readiness.py
"""
from __future__ import annotations

import ast
import importlib.util
import pathlib
import sys
import types
from datetime import datetime, timezone

HERE = pathlib.Path(__file__).resolve().parent
DAGS = HERE.parent
MODULE_PATH = DAGS / "verisim_support_readiness.py"
INGEST_PATH = DAGS / "support_ingest_api.py"

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS  " if cond else "FAIL  ") + name + (f" — {detail}" if detail else ""))


# ---------------------------------------------------------------------------
# Registry truth, read from the ingest DAG's source (no Airflow import)
# ---------------------------------------------------------------------------

def _literal_assignments(path: pathlib.Path) -> dict:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    out = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id in (
                    "TABLE_CONFIGS", "SOURCE_RELATIONS", "SUPPORT_API_URL"):
                try:
                    out[target.id] = ast.literal_eval(node.value)
                except ValueError:
                    pass
    return out


def _load_readiness():
    """Import verisim_support_readiness with `requests` stubbed (static tier)."""
    if "requests" not in sys.modules:
        req = types.ModuleType("requests")

        class RequestException(Exception):
            pass

        req.RequestException = RequestException
        req.get = lambda *a, **kw: (_ for _ in ()).throw(
            AssertionError("requests.get called: this suite is offline"))
        sys.modules["requests"] = req
    spec = importlib.util.spec_from_file_location("verisim_support_readiness_ut",
                                                  MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _probe(total: int | None, status: int | None = 200, relation: str = "support.tickets",
           raw: str = "raw_support.tickets") -> dict:
    return {"task_id": relation.rsplit(".", 1)[-1], "params": {"limit": 1},
            "status": status, "total": total, "relation": relation,
            "raw_table": raw}


def _healthy_evidence(mod, n_probes: int = 14) -> dict:
    probes = {}
    for i in range(n_probes):
        probes[f"/support/route-{i}"] = _probe(10, relation=f"support.t{i}",
                                               raw=f"raw_support.t{i}")
    return {
        "health": {"status": "healthy", "details": {"support": "healthy"}},
        "status": {"state": {"is_running": True, "mode": "realtime"}},
        "backfill": {"in_progress": False},
        "probes": probes,
        "probe_error": None,
        "probes_skipped": None,
        "raw_tables": set(),
        "raw_tables_error": None,
    }


def main() -> int:
    reg = _literal_assignments(INGEST_PATH)
    configs = reg.get("TABLE_CONFIGS")
    relations = reg.get("SOURCE_RELATIONS")
    check("ingest registry: TABLE_CONFIGS is a non-empty list",
          isinstance(configs, list) and len(configs) == 14,
          f"got {len(configs) if isinstance(configs, list) else None}")
    check("ingest registry: SOURCE_RELATIONS covers every task_id",
          isinstance(relations, dict)
          and all(c[0] in relations for c in (configs or [])), "")

    mod = _load_readiness()

    # --- 1. the probe list is DERIVED --------------------------------------
    mod._registry = (configs, relations)
    now = datetime(2026, 12, 19, 18, 0, 0, tzinfo=timezone.utc)
    probes = mod.required_probes(now=now)
    check("1a required_probes returns one probe per TABLE_CONFIGS row",
          len(probes) == len(configs) == 14, f"got {len(probes)}")
    by_path = {p[0]: p for p in probes}
    shape_ok = True
    window_ok = True
    for cfg in configs:
        (task_id, api_path, schema, table, _pk, strategy, _wm,
         start_param, end_param) = cfg
        p = by_path.get(api_path)
        if p is None:
            shape_ok = False
            continue
        params, relation, raw, tid = p[1], p[2], p[3], p[4]
        if relation != relations[task_id] or raw != f"{schema}.{table}" or tid != task_id:
            shape_ok = False
        if strategy == "incremental":
            if not (start_param and end_param
                    and start_param in params and end_param in params
                    and params[start_param] < params[end_param]):
                window_ok = False
        else:
            if set(params) != {"limit"} or params["limit"] != 1:
                window_ok = False
    check("1b every probe carries its route, source relation, raw relation and task_id",
          shape_ok, "")
    check("1c the 6 incremental routes are probed with their own window params; "
          "full routes with limit only", window_ok, "")

    # The gate must not carry a route list of its own: every route it probes
    # comes from TABLE_CONFIGS. Scan the module's CODE strings (docstrings
    # stripped) so a route named in prose as a measured example is not a hit,
    # but a string literal used to probe would be.
    src = MODULE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(src)
    docstrings = {node.body[0].value for node in ast.walk(tree)
                  if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef,
                                       ast.AsyncFunctionDef))
                  and node.body and isinstance(node.body[0], ast.Expr)
                  and isinstance(node.body[0].value, ast.Constant)}
    code_strings = [node.value for node in ast.walk(tree)
                    if isinstance(node, ast.Constant) and isinstance(node.value, str)
                    and node not in docstrings]
    hardcoded = [cfg[1] for cfg in configs
                 if any(cfg[1] in s for s in code_strings)]
    check("1d no TABLE_CONFIGS route is hardcoded in the gate's own code",
          not hardcoded, f"found {hardcoded}")

    ingest_src = INGEST_PATH.read_text(encoding="utf-8")
    check("1e the gate reads the same SUPPORT_API_URL default as the ingest",
          'os.getenv("SUPPORT_API_URL", "http://verisim-support:8000")' in ingest_src
          and 'os.getenv("SUPPORT_API_URL", "http://verisim-support:8000")' in src, "")

    # --- 2. the verdict ------------------------------------------------------
    ready, reason = mod.evaluate_readiness(_healthy_evidence(mod))
    check("2a a healthy source + 14 populated routes is READY",
          ready and "mode=realtime" in reason and "14 source relations" in reason,
          reason)

    ev = _healthy_evidence(mod); ev["health"] = None
    ready, reason = mod.evaluate_readiness(ev)
    check("2b an unreachable /health is not ready", not ready and "/health" in reason,
          reason)

    ev = _healthy_evidence(mod)
    ev["health"] = {"status": "healthy", "details": {"grocery": "healthy"}}
    ready, reason = mod.evaluate_readiness(ev)
    check("2c a /health without the support key is a mis-pointed source, not ready",
          not ready and "mis-pointed" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["status"] = {"state": {"is_running": False, "mode": "realtime"}}
    ready, reason = mod.evaluate_readiness(ev)
    check("2d a stopped generator is not ready", not ready and "not running" in reason,
          reason)

    ev = _healthy_evidence(mod)
    ev["status"] = {"state": {"is_running": True, "mode": "backfill"}}
    ev["backfill"] = {"in_progress": True, "pct_complete": 40, "days_remaining": 18}
    ready, reason = mod.evaluate_readiness(ev)
    check("2e mode=backfill is not ready and says so", not ready
          and "still bootstrapping" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["backfill"] = {"in_progress": True}
    ready, reason = mod.evaluate_readiness(ev)
    check("2f an in-progress backfill is not ready even in realtime", not ready
          and "backfill in progress" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(None, status=404, relation="support.t0",
                                              raw="raw_support.t0")
    ready, reason = mod.evaluate_readiness(ev)
    check("2g a 404 blocks (no degrade exemption for support) and names the relation",
          (not ready) and "support.t0" in reason and "HTTP 404" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(None, status=None, relation="support.t0",
                                              raw="raw_support.t0")
    ready, reason = mod.evaluate_readiness(ev)
    check("2h an unreachable endpoint is not ready", not ready and "unreachable" in reason,
          reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(None, status=200, relation="support.t0",
                                              raw="raw_support.t0")
    ready, reason = mod.evaluate_readiness(ev)
    check("2i a 200 with no row count is not ready", not ready
          and "no row count" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(0, status=200, relation="support.t0",
                                              raw="raw_support.t0")
    ev["raw_tables"] = {"raw_support.t1"}  # t0 not loaded yet
    ready, reason = mod.evaluate_readiness(ev)
    check("2j an empty route whose raw table is not loaded yet blocks",
          not ready and "support.t0" in reason and "serving no rows yet" in reason,
          reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(0, status=200, relation="support.t0",
                                              raw="raw_support.t0")
    ev["raw_tables"] = {"raw_support.t0"}  # already loaded
    ready, reason = mod.evaluate_readiness(ev)
    check("2k an empty route whose raw table is already loaded is a warning, not a block",
          ready and "already-loaded" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(0, status=200, relation="support.t0",
                                              raw="raw_support.t0")
    ev["raw_tables"] = None  # EDW inventory unreadable -> treat every table as present
    ready, reason = mod.evaluate_readiness(ev)
    check("2l an unreadable EDW inventory does not block on emptiness", ready, reason)

    ev = _healthy_evidence(mod)
    ev["probes"]["/support/route-0"] = _probe(None, status=422, relation="support.t0",
                                              raw="raw_support.t0")
    ready, reason = mod.evaluate_readiness(ev)
    check("2m a non-404 4xx is a probe-param warning, not unreadiness",
          ready and "rejected" in reason, reason)

    ev = _healthy_evidence(mod)
    ev["probes"] = {}
    ev["probe_error"] = "ValueError: boom"
    ready, reason = mod.evaluate_readiness(ev)
    check("2n an unreadable ingest registry is not ready (fail closed)",
          not ready and "cannot verify the source against the ingest registry" in reason,
          reason)

    ev = _healthy_evidence(mod)
    ev["probes"] = {}
    ready, reason = mod.evaluate_readiness(ev)
    check("2o a ready generator with zero probes is not ready (never pass on no evidence)",
          not ready and "no source-relation probes" in reason, reason)

    # --- 3. state gates the probes -----------------------------------------
    ev = _healthy_evidence(mod, n_probes=0)
    ev["status"] = {"state": {"is_running": True, "mode": "backfill"}}
    mod._json = lambda path, params=None, timeout=None: (
        ev["health"] if path == "/health"
        else ev["status"] if path == "/support/status"
        else ev["backfill"])
    calls: list = []
    mod._get = lambda path, params=None, timeout=None: (calls.append(path) or (200, {"total": 1}, None))
    out = mod.collect_evidence(now=now)
    check("3a while the generator is bootstrapping no data probe is spent",
          out["probes"] == {} and calls == [] and "still bootstrapping"
          in (out["probes_skipped"] or ""), str(out["probes_skipped"]))

    ev = _healthy_evidence(mod, n_probes=0)
    mod._json = lambda path, params=None, timeout=None: (
        ev["health"] if path == "/health"
        else ev["status"] if path == "/support/status"
        else ev["backfill"])
    calls = []
    mod._get = lambda path, params=None, timeout=None: (calls.append(path) or (200, {"total": 5}, None))
    out = mod.collect_evidence(now=now)
    check("3b a ready generator probes every one of the 14 routes",
          len(out["probes"]) == 14 and len(calls) == 14, f"{len(out['probes'])} probes")

    # `_total_of`: the three payload shapes the support routes actually answer
    # (measured prod/109, 2026-12-19) + the no-count shape.
    check("3c _total_of reads total / bare list / data length / None",
          mod._total_of({"total": 7, "data": [1]}) == 7
          and mod._total_of([1, 2, 3]) == 3
          and mod._total_of({"data": [1, 2]}) == 2
          and mod._total_of({"status": "ok"}) is None, "")

    # --- 4. the sensor callable is wired to the verdict --------------------
    orig_ce = mod.collect_evidence
    mod.collect_evidence = lambda timeout=None: _healthy_evidence(mod)
    check("4a is_ready() is True on the healthy evidence", mod.is_ready() is True, "")
    bad = _healthy_evidence(mod)
    bad["backfill"] = {"in_progress": True}
    mod.collect_evidence = lambda timeout=None: bad
    check("4b is_ready() is False on a blocked evidence", mod.is_ready() is False, "")
    mod.collect_evidence = orig_ce

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
