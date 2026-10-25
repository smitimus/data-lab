#!/usr/bin/env python3
"""
Readiness-gate tests for verisim_readiness.py
=============================================
Run INSIDE the airflow-worker container (needs airflow + requests + the dags dir):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_verisim_readiness.py

No pytest required — plain asserts, exit code 0 = pass.

``evaluate_readiness`` is pure (evidence in, verdict out) by design, so every branch
that gates the pipeline is exercised here against a fabricated snapshot instead of
against the live source. The final case does probe the live source and only asserts
that the probe returns a verdict — the *value* of that verdict depends on the host.

Everything runs from ``main()`` under an ``if __name__ == "__main__"`` guard: the
Airflow DagBag imports every .py file under the dags folder (this directory is not
excluded by .airflowignore), so module-level test code would execute on every parse.

Cases:
  1. healthy snapshot                              -> ready
  2. /health unreachable                           -> not ready
  3. /health reports the industry unhealthy        -> not ready
  4. generator stopped (is_running false)          -> not ready
  5. generator backfilling (the bootstrap race)    -> not ready, reason carries pct
  6. mode realtime but targeted backfill running   -> not ready
  7. backfill-progress probe unreachable           -> not ready
  8. the probe list is DERIVED from the ingest DAG  -> one probe per TABLE_CONFIGS
     registry, names the source relation, and      (the t_17927141 anti-regression:
     mirrors the load's request shape               the old hand-maintained pair of
                                                    "critical" endpoints could not
                                                    fail this test)
  9. the t_17927141 failure itself: endpoints the  -> not ready, and the reason names
     source does not serve (HTTP 404)                  every missing SOURCE RELATION
 10. a required endpoint empty with no raw table   -> not ready (the original
     yet (the documented first-run race)               first-run failure, now for any
                                                       table instead of two)
 11. the same endpoint empty but already loaded    -> still ready, reported
 11b. empty + a DEGRADING staging model (t_f1012e61) -> still ready, reported (absence
                                                       and emptiness are one condition to
                                                       that model; blocking stalls the
                                                       whole pipeline for nothing)
 11c. empty + a NON-degrading model (control)      -> still not ready (11b must not have
                                                       simply stopped blocking)
 12. EDW raw-table inventory unreadable + empty    -> still ready (the gate must not
     endpoint                                          block on its own blindness)
 13. a probe rejected with HTTP 422 (not 404)      -> still ready, and reported
     (guard against the deadlock class: a probe bug must never block the pipeline)
 14. a required probe returning HTTP 500           -> not ready
 15. the ingest registry cannot be imported        -> not ready, says which module
 16. a ready generator with no probes at all       -> not ready (no evidence, no pass)
 17. a bootstrapping generator skips the 32 probes -> 3 requests, not 35
 18. live probe returns a verdict                  -> informational
 19. the degrade set is DERIVED, not listed        -> every raw_relation_exists guard in
                                                       models/staging/*.sql plus the
                                                       DEGRADING_PAYLOAD_FLAGS routes
 20. 404 + staging model degrades                  -> ready, relation named + warning
 21. 404 + staging model does NOT degrade          -> not ready (t_17927141 KEPT)
 22. both at once (one of each)                    -> not ready, on the non-degrading one
 23. an unreadable dbt project                     -> degrade set EMPTY, 404 blocks again
 24. every ingested relation either degrades or   -> no silent third category
     is classified blocking, and the flag routes
     agree with the dbt guards
"""
from __future__ import annotations

import importlib.util
import io
import logging
import sys

MODULE_PATH = "/opt/airflow/dags/verisim_readiness.py"
spec = importlib.util.spec_from_file_location("verisim_readiness", MODULE_PATH)
vr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vr)

INDUSTRY = vr.INDUSTRY
TXN = f"/{INDUSTRY}/pos/transactions"
LOYALTY = f"/{INDUSTRY}/pos/loyalty-point-transactions"
ONLINE_ORDERS = f"/{INDUSTRY}/online/orders"
POS_RETURNS = f"/{INDUSTRY}/pos/returns"

# The five relations the dev source image did not serve (t_17927141).
MISSING_ON_DEV = [
    (f"/{INDUSTRY}/pos/returns", "pos.returns"),
    (f"/{INDUSTRY}/pos/return-items", "pos.return_items"),
    (f"/{INDUSTRY}/online/orders", "online.orders"),
    (f"/{INDUSTRY}/online/order-items", "online.order_items"),
    (f"/{INDUSTRY}/online/order-events", "online.order_events"),
]


def probe(status: int | None, total: int | None, relation: str = "x.y",
          raw_table: str = "raw_x.y", task_id: str = "t") -> dict:
    return {"params": {"limit": 1}, "status": status, "total": total,
            "relation": relation, "raw_table": raw_table, "task_id": task_id}


def probe_map() -> dict:
    """One populated probe per source relation the ingest DAG loads."""
    return {
        path: probe(200, 1000, relation, raw_table, task_id)
        for path, _params, relation, raw_table, task_id in vr.required_probes()
    }


def healthy_evidence() -> dict:
    """A snapshot of a fully-ready source, covering every ingested relation."""
    return {
        "health": {"status": "healthy", "details": {INDUSTRY: "healthy"}},
        "status": {
            "state": {"is_running": True, "mode": "realtime"},
            "today": {"pos_today": 1234},
        },
        "backfill": {"in_progress": False},
        "probes": probe_map(),
        "probe_error": None,
        "probes_skipped": None,
        # every raw table exists (an empty page is then a fact about the source)
        "raw_tables": {p["raw_table"] for p in probe_map().values()},
        "raw_tables_error": None,
    }


class Runner:
    def __init__(self) -> None:
        self.failures: list[str] = []

    def expect(self, expected: bool, evidence: dict, label: str,
               want_in_reason: str | list[str] | None = None) -> None:
        ready, reason = vr.evaluate_readiness(evidence, INDUSTRY)
        if ready is not expected:
            self.failures.append(f"{label}: expected ready={expected}, got {ready} ({reason})")
            print(f"FAIL  {label}: expected ready={expected}, got {ready} — {reason}")
            return
        wanted = [want_in_reason] if isinstance(want_in_reason, str) else (want_in_reason or [])
        for want in wanted:
            if want not in reason:
                self.failures.append(f"{label}: reason missing {want!r} — got {reason!r}")
                print(f"FAIL  {label}: reason missing {want!r} — {reason!r}")
                return
        print(f"PASS  {label} — {reason}")

    def fail(self, label: str, detail: str) -> None:
        self.failures.append(f"{label}: {detail}")
        print(f"FAIL  {label}: {detail}")

    def note(self, label: str, detail: str) -> None:
        print(f"PASS  {label} — {detail}")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    r = Runner()

    # 1. baseline: everything healthy
    r.expect(True, healthy_evidence(), "healthy snapshot is ready")

    # 2. API down
    ev = healthy_evidence()
    ev["health"] = None
    r.expect(False, ev, "/health unreachable", "unreachable")

    # 3. API up, industry not healthy yet (mid-bootstrap)
    ev = healthy_evidence()
    ev["health"] = {"status": "healthy", "details": {INDUSTRY: "unhealthy"}}
    r.expect(False, ev, "industry unhealthy", "unhealthy")

    # 4. generator stopped
    ev = healthy_evidence()
    ev["status"]["state"] = {"is_running": False, "mode": "stopped"}
    r.expect(False, ev, "generator stopped", "not running")

    # 5. the original race: fresh host, 30-day backfill in flight
    ev = healthy_evidence()
    ev["status"]["state"] = {"is_running": True, "mode": "backfill"}
    ev["backfill"] = {"in_progress": True, "pct_complete": 12.5, "days_remaining": 27}
    ev["probes"] = {}
    ev["probes_skipped"] = "generator mode='backfill'"
    r.expect(False, ev, "generator backfilling", "still bootstrapping")
    r.expect(False, ev, "backfill reason carries progress", "pct_complete=12.5")

    # 6. /status lost the race with a targeted gap backfill
    ev = healthy_evidence()
    ev["backfill"] = {"in_progress": True, "pct_complete": 80.0, "days_remaining": 1}
    r.expect(False, ev, "targeted backfill in progress", "backfill in progress")

    # 7. backfill progress endpoint down — cannot prove readiness, so not ready
    ev = healthy_evidence()
    ev["backfill"] = None
    r.expect(False, ev, "backfill-progress unreachable", "unreachable")

    # 8. the probe list is derived from the ingest DAG's own registry (t_17927141).
    #    The old module carried two hand-picked "critical" endpoints, so this is the
    #    test that would have caught the drift that let the dev run through the gate.
    configs, relations = vr._ingest_registry()
    probes = vr.required_probes()
    probe_paths = [p[0] for p in probes]
    expected_paths = [c[1] for c in configs]
    problems = []
    if len(probes) != len(configs):
        problems.append(f"{len(probes)} probes for {len(configs)} ingested tables")
    if sorted(probe_paths) != sorted(expected_paths):
        problems.append("probe paths do not match the ingest's endpoint list")
    if len(set(probe_paths)) != len(probe_paths):
        problems.append("duplicate probe paths")
    for path, params, relation, raw_table, task_id in probes:
        if relation != relations[task_id]:
            problems.append(f"{task_id}: relation {relation!r} != SOURCE_RELATIONS entry")
        if not relation or "." not in relation:
            problems.append(f"{task_id}: relation {relation!r} is not schema-qualified")
    # request shape must mirror the load: window params exactly where the row declares
    # them, bare limit elsewhere
    for (task_id, api_path, _s, _t, _pk, _strat, _wm, start_param, end_param), entry in zip(
            configs, probes):
        _path, params, _rel, _raw, _tid = entry
        if start_param:
            if start_param not in params or end_param not in params or "limit" not in params:
                problems.append(f"{task_id}: window probe missing params ({sorted(params)})")
        elif set(params) != {"limit"}:
            problems.append(f"{task_id}: undated probe should send a bare limit, sent {sorted(params)}")
    if problems:
        r.fail("probe list derived from the ingest registry", "; ".join(problems))
    else:
        r.note("probe list derived from the ingest registry",
               f"{len(probes)} probes, one per ingested table "
               f"({len([p for p in probes if 'start_dt' in p[1]])} with a date window)")

    # 9. the t_17927141 failure: the source does not serve endpoints the DAG ingests.
    #    Every one of them must be named, by source relation, in the verdict.
    ev = healthy_evidence()
    for api_path, relation in MISSING_ON_DEV:
        ev["probes"][api_path] = probe(404, None, relation, f"raw_{relation}", relation)
    ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
    if ready:
        r.fail("missing source relations block", f"gate passed with {reason}")
    else:
        absent = [rel for _p, rel in MISSING_ON_DEV if rel not in reason]
        if absent:
            r.fail("missing source relations are named",
                   f"reason does not name {absent} — {reason}")
        elif "HTTP 404" not in reason:
            r.fail("missing source relation reason carries the status", reason)
        else:
            print(f"PASS  missing source relations block the gate and are named — {reason}")
    r.expect(False, ev, "one missing relation is enough", "online.orders")

    # 10. the documented first-run race, now for any table: the endpoint answers 200
    #     with no rows and its raw table does not exist yet, so the ingest would create
    #     nothing and dbt staging would fail on a missing relation.
    ev = healthy_evidence()
    ev["probes"][LOYALTY] = probe(200, 0, "pos.loyalty_point_transactions",
                                  "raw_pos.loyalty_point_transactions",
                                  "pos_loyalty_point_transactions")
    ev["raw_tables"].discard("raw_pos.loyalty_point_transactions")
    r.expect(False, ev, "empty source relation with no raw table blocks",
             ["loyalty-point-transactions", "total=0", "never be created"])

    # 11. the same empty endpoint once its raw table exists: a fact about the source
    #     that waiting cannot change — reported, not a reason to stall the pipeline.
    ev = healthy_evidence()
    ev["probes"][LOYALTY] = probe(200, 0, "pos.loyalty_point_transactions",
                                  "raw_pos.loyalty_point_transactions",
                                  "pos_loyalty_point_transactions")
    ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
    if not ready:
        r.fail("empty but already-loaded relation must not block", reason)
    elif "loyalty-point-transactions" not in reason:
        r.fail("empty-but-loaded relation is reported in the reason", reason)
    else:
        print(f"PASS  empty but already-loaded relation does not block, and is reported — {reason}")

    # 11b. t_f1012e61 — case 10's shape, but the relation's staging model is WRITTEN to
    #      survive its relation's absence (raw_relation_exists). To that model, absence
    #      and emptiness are the same condition: it compiles to a typed empty set either
    #      way, so blocking cannot prevent a staging failure — it only stalls the whole
    #      pipeline on a route the source keeps answering 200/total=0 for as long as the
    #      generator lives. Must be reported loudly, not blocking.
    #      Measured on CT107 2026-10-25: inv.supplier_credit_memos served 0 rows with the
    #      generator in realtime and its backfill complete, the run sat on this sensor
    #      for 50+ minutes, the EDW stayed empty, and the Superset seed aborted (exit 1)
    #      on a restart loop.
    degraded_set, _degrade_note = vr.degrading_raw_relations()
    memo_probe = next((p for p in vr.required_probes()
                       if p[2] == "inv.supplier_credit_memos"), None)
    if memo_probe is None:
        r.fail("empty + degrading staging model does not block",
               "inv.supplier_credit_memos is not in the ingest registry "
               "(grocery_ingest_api.TABLE_CONFIGS) — the t_f1012e61 case cannot run")
    elif "raw_inv.supplier_credit_memos" not in degraded_set:
        r.fail("empty + degrading staging model does not block",
               "raw_inv.supplier_credit_memos is not in the DERIVED degrade set — the "
               "raw_relation_exists guard has gone from stg_inv_supplier_credit_memos, "
               "so the gate is right to block again")
    else:
        memo_path, _p, memo_rel, memo_raw, memo_task = memo_probe
        ev = healthy_evidence()
        ev["probes"][memo_path] = probe(200, 0, memo_rel, memo_raw, memo_task)
        ev["raw_tables"].discard(memo_raw)
        ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
        if not ready:
            r.fail("empty + degrading staging model does not block", reason)
        elif "supplier_credit_memos" not in reason:
            r.fail("empty+degrading relation is named in the reason", reason)
        elif "ZERO rows" not in reason:
            r.fail("empty+degrading relation says the dependent marts will be empty",
                   reason)
        else:
            print("PASS  empty + degrading staging model does not block, and is "
                  f"reported — {reason}")

    # 11c. the CONTROL for 11b: the same emptiness on a relation whose staging model
    #      does NOT degrade must still block. Without this, 11b could be satisfied by
    #      an implementation that simply stopped blocking on every empty page.
    ev = healthy_evidence()
    ev["probes"][LOYALTY] = probe(200, 0, "pos.loyalty_point_transactions",
                                  "raw_pos.loyalty_point_transactions",
                                  "pos_loyalty_point_transactions")
    ev["raw_tables"].discard("raw_pos.loyalty_point_transactions")
    r.expect(False, ev, "empty + NON-degrading staging model still blocks",
             ["loyalty-point-transactions", "total=0"])

    # 12. EDW inventory unreadable: the gate cannot tell "not loaded yet" from "loaded",
    #     and its own blindness must not be what halts the pipeline.
    ev = healthy_evidence()
    ev["probes"][LOYALTY] = probe(200, 0, "pos.loyalty_point_transactions",
                                  "raw_pos.loyalty_point_transactions",
                                  "pos_loyalty_point_transactions")
    ev["raw_tables"] = None
    ev["raw_tables_error"] = "OperationalError: could not connect to server"
    r.expect(True, ev, "unreadable EDW inventory does not block on emptiness")

    # 13. probe rejected (HTTP 422 — e.g. a required query param this module forgot).
    #     That is our bug, not the source's: it must NOT deadlock the gate.
    ev = healthy_evidence()
    ev["probes"][TXN] = probe(422, None, "pos.transactions", "raw_pos.transactions",
                              "pos_transactions")
    captured = io.StringIO()
    handler = logging.StreamHandler(captured)
    old_level = vr.log.level
    vr.log.addHandler(handler)
    vr.log.setLevel(logging.WARNING)
    try:
        ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
        captured_text = captured.getvalue()
    finally:
        vr.log.removeHandler(handler)
        vr.log.setLevel(old_level)
    if not ready:
        r.fail("probe 422 must not block", f"got ready={ready} ({reason})")
    elif "HTTP 422" not in reason:
        r.fail("probe 422 must be reported in the verdict reason", f"reason={reason!r}")
    elif "probe params need fixing" not in captured_text:
        r.fail("probe 422 must be logged loudly", f"log={captured_text!r}")
    else:
        print(f"PASS  probe 422 does not block, and is reported — {reason}")

    # 14. a 5xx on a required probe is a real failure signal
    ev = healthy_evidence()
    ev["probes"][TXN] = probe(500, None, "pos.transactions", "raw_pos.transactions",
                              "pos_transactions")
    r.expect(False, ev, "required probe 5xx", "unreachable")

    # 15. the registry itself cannot be read: refuse to guess, and say why
    ev = healthy_evidence()
    ev["probes"] = {}
    ev["probe_error"] = "ModuleNotFoundError: No module named 'grocery_ingest_api'"
    r.expect(False, ev, "unreadable ingest registry blocks",
             ["cannot verify the source", "grocery_ingest_api"])

    # 16. a ready generator with nothing to check must not pass either
    ev = healthy_evidence()
    ev["probes"] = {}
    r.expect(False, ev, "no probes is not a pass", "refusing to declare readiness")

    # 17. a bootstrapping generator short-circuits the 32 data probes: the state checks
    #     cost three requests, and the source is not probed 32 times a minute while it
    #     builds its history.
    state_paths = {"/health", f"/{INDUSTRY}/status", f"/{INDUSTRY}/stats/backfill-progress"}
    calls: list[str] = []
    orig_json, orig_get = vr._json, vr._get

    def fake_json(path, params=None, timeout=None):
        calls.append(path)
        if path == "/health":
            return {"status": "healthy", "details": {INDUSTRY: "healthy"}}
        if path.endswith("/status"):
            return {"state": {"is_running": True, "mode": "backfill"}}
        return {"in_progress": True, "pct_complete": 3.0, "days_remaining": 29}

    def fake_get(path, params=None, timeout=None):
        calls.append(path)
        return 200, {"data": [{"x": 1}], "total": 5}, None

    vr._json, vr._get = fake_json, fake_get
    try:
        ev = vr.collect_evidence(INDUSTRY)
    finally:
        vr._json, vr._get = orig_json, orig_get
    data_calls = [c for c in calls if c not in state_paths]
    if data_calls:
        r.fail("bootstrapping short-circuits the data probes",
               f"still probed {len(data_calls)} endpoint(s): {data_calls[:3]}")
    elif not ev.get("probes_skipped"):
        r.fail("bootstrapping short-circuit is recorded", "probes_skipped is empty")
    elif len(calls) != len(state_paths):
        r.fail("bootstrapping costs three requests", f"made {len(calls)}: {calls}")
    else:
        r.note("bootstrapping generator costs 3 requests, not 35",
               f"probes_skipped={ev['probes_skipped']!r}")

    # 18. live probe: must return a verdict without raising. Host-specific value.
    live_ready, live_reason = vr.check()
    if not isinstance(live_ready, bool):
        r.fail("live probe", "check() must return a bool")
    else:
        print(f"INFO  live probe on this host: ready={live_ready} — {live_reason}")

    # ------------------------------------------------------------------------
    # t_8a8b798e — a 404 blocks only when the staging model does not degrade
    # ------------------------------------------------------------------------

    # 19. the degrade set is DERIVED from the dbt models and the ingest DAG, never
    #     listed in the gate. This test re-derives it independently (its own read of
    #     models/staging/*.sql) and compares, so a hand-list in the module would FAIL
    #     this case the moment a guard is added or removed — the t_17927141 lesson.
    import os
    import re as _re

    degraded, degrade_note = vr.degrading_raw_relations()
    staging_dir = None
    for cand in vr._DBT_PROJECT_CANDIDATES:
        if os.path.isdir(os.path.join(cand, "models", "staging")):
            staging_dir = os.path.join(cand, "models", "staging")
            break
    if staging_dir is None:
        r.fail("degrade set is derived from the dbt models",
               f"no dbt project under {list(vr._DBT_PROJECT_CANDIDATES)} — "
               "the gate cannot derive its own evidence here")
        guards: set[str] = set()
    else:
        guard_re = _re.compile(
            r"raw_relation_exists\(\s*['\"]([a-z0-9_]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]",
            _re.IGNORECASE,
        )
        guards = {
            f"{m.group(1)}.{m.group(2)}"
            for name in os.listdir(staging_dir) if name.endswith(".sql")
            for m in guard_re.finditer(
                open(os.path.join(staging_dir, name), encoding="utf-8",
                     errors="replace").read()
            )
        }
        configs, _rels = vr._ingest_registry()
        raw_of = {c[0]: f"{c[2]}.{c[3]}" for c in configs}
        flag_rows = {raw_of[t] for t in vr._DEGRADING_FLAG_TASKS if t in raw_of}
        if not guards:
            r.fail("degrade set is derived from the dbt models",
                   "no raw_relation_exists guards found in models/staging/*.sql")
        elif degrade_note:
            r.fail("degrade set is derived from the dbt models",
                   f"degrade set is incomplete: {degrade_note}")
        elif not degraded <= (guards | flag_rows):
            r.fail("degrade set is derived from the dbt models",
                   f"module reports relations with no guard: "
                   f"{sorted(degraded - (guards | flag_rows))}")
        elif not guards <= degraded:
            r.fail("degrade set is derived from the dbt models",
                   f"module misses guards present in the models: "
                   f"{sorted(guards - degraded)}")
        elif not flag_rows <= degraded:
            r.fail("degrade set is derived from the dbt models",
                   f"module misses DEGRADING_PAYLOAD_FLAGS routes: "
                   f"{sorted(flag_rows - degraded)}")
        else:
            r.note("degrade set is derived, not listed",
                   f"{len(degraded)} relation(s) = {len(guards)} dbt guard(s) "
                   f"+ {len(flag_rows)} payload-flag route(s)")

    # A probe that 404s and whose staging model degrades. Taken from the real probe
    # list so the test follows a rename instead of naming a stale relation.
    degrading_probe = next(
        (p for p in vr.required_probes() if p[3] in degraded), None)

    # 20. the case this card exists for: 404 + a staging model that degrades is a
    #     WARNING, and the relation is named in the verdict. Not a pass by silence.
    if degrading_probe is None:
        r.fail("404 + degrading staging model",
               "no ingested relation has a degrading staging model — the "
               "classification cannot be exercised")
    else:
        _path, _params, _rel, _raw, _tid = degrading_probe
        ev = healthy_evidence()
        ev["probes"][_path] = probe(404, None, _rel, _raw, _tid)
        ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
        if not ready:
            r.fail("404 + degrading staging model is a warning, not a block", reason)
        elif _rel not in reason:
            r.fail("the degraded 404 names its relation in the verdict", reason)
        elif "HTTP 404" not in reason:
            r.fail("the degraded 404 reports its status in the verdict", reason)
        elif "ZERO rows" not in reason:
            r.fail("the verdict says what the degradation costs downstream", reason)
        else:
            print(f"PASS  404 + degrading staging model is ready, named, and says "
                  f"what it costs — {reason[:200]}…")

    # 21. and the half that must NOT be relaxed: a 404 whose staging model does not
    #     degrade still blocks, because there the absence breaks dbt parse for the
    #     WHOLE staging layer (`dbt run --select staging` is one invocation).
    nondegrading = next((p for p in vr.required_probes() if p[3] not in degraded), None)
    if nondegrading is None:
        r.fail("404 + non-degrading staging model",
               "every ingested relation degrades — nothing left to prove the "
               "hard-fail survived")
    else:
        _path, _params, _rel, _raw, _tid = nondegrading
        ev = healthy_evidence()
        ev["probes"][_path] = probe(404, None, _rel, _raw, _tid)
        r.expect(False, ev, f"404 + non-degrading staging model still blocks ({_rel})",
                 [_rel, "HTTP 404"])

    # 22. both kinds in one snapshot: the non-degrading absence decides the verdict,
    #     and the degrading one is still reported rather than dropped.
    if degrading_probe and nondegrading:
        ev = healthy_evidence()
        for entry in (degrading_probe, nondegrading):
            _path, _params, _rel, _raw, _tid = entry
            ev["probes"][_path] = probe(404, None, _rel, _raw, _tid)
        ready, reason = vr.evaluate_readiness(ev, INDUSTRY)
        d_rel = degrading_probe[2]
        n_rel = nondegrading[2]
        if ready:
            r.fail("mixed 404s block on the non-degrading one",
                   f"gate passed with a non-degrading absence present: {reason}")
        elif n_rel not in reason or d_rel not in reason:
            r.fail("mixed 404s name BOTH relations",
                   f"want {n_rel!r} and {d_rel!r} — got {reason}")
        else:
            print(f"PASS  mixed 404s block on the non-degrading one and still name "
                  f"both — {reason[:200]}…")

    # 23. FAIL CLOSED: if the dbt project cannot be read the degrade set is EMPTY and
    #     the pre-t_8a8b798e hard-fail returns. A gate must never relax its own rule
    #     because it lost the evidence for that rule.
    saved_candidates, saved_source = vr._DBT_PROJECT_CANDIDATES, vr.degrade_source
    vr._DBT_PROJECT_CANDIDATES = ("/nonexistent-dbt-project",)
    vr.degrade_source = None
    try:
        empty_set, why = vr.degrading_raw_relations()
        if empty_set:
            r.fail("unreadable dbt project yields an empty degrade set",
                   f"got {sorted(empty_set)}")
        elif degrading_probe is None:
            r.note("unreadable dbt project yields an empty degrade set",
                   "no degrading probe to re-check on this slot")
        else:
            _path, _params, _rel, _raw, _tid = degrading_probe
            ev = healthy_evidence()
            ev["probes"][_path] = probe(404, None, _rel, _raw, _tid)
            r.expect(False, ev,
                     "404 blocks again when the degrade set cannot be derived", [_rel])
    finally:
        vr._DBT_PROJECT_CANDIDATES = saved_candidates
        vr.degrade_source = None
        vr.degrading_raw_relations()  # restore the real cached set for any later case

    # 24. no silent third category: a relation is classified as degrading or not, and
    #     the payload-flag routes are a SUBSET of the degrade set (they degrade), never
    #     a widening of it — a flag must not make an unguarded relation non-blocking.
    configs, _rels = vr._ingest_registry()
    raw_of = {c[0]: f"{c[2]}.{c[3]}" for c in configs}
    blocking = [c[0] for c in configs if raw_of[c[0]] not in degraded]
    flag_outside = sorted(raw_of[t] for t in vr._DEGRADING_FLAG_TASKS
                          if t in raw_of and raw_of[t] not in degraded)
    if flag_outside:
        r.fail("payload-flag routes are inside the degrade set",
               f"flagged but not degrading: {flag_outside}")
    else:
        r.note("every ingested relation classifies, flags included",
               f"{len(configs) - len(blocking)} degrade, {len(blocking)} block on "
               f"a 404, {len(vr._DEGRADING_FLAG_TASKS)} payload-flag route(s)")

    print()
    if r.failures:
        print(f"FAILED ({len(r.failures)}):")
        for f in r.failures:
            print(f"  - {f}")
        return 1
    print("All readiness-gate cases passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
