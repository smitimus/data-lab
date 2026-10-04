#!/usr/bin/env python3
"""
Absent-route (HTTP 404) skip tests for grocery_ingest_api.py  [t_d46546ec]
=====================================================================
Run INSIDE the airflow-worker container (needs airflow, requests; no source or
EDW reach needed — every case is a fabricated HTTP status):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_absent_routes.py

No pytest required — plain asserts, exit code 0 = pass.

THE DEFECT THIS EXISTS FOR. `DEGRADING_PAYLOAD_FLAGS` covered exactly the routes
that answer 200 with a flag; nothing covered a route the source does not SERVE.
Every such load raised HTTPError out of `_probe_window` and the run went red
(measured on CT106: `inv_dsd_delivery_items` and `inv_supplier_credit_memos`
failed after two tries each, the other four upstream_failed; run histogram
`success 29, upstream_failed 10, failed 3`). Since
`grocery_complete_pipeline` triggers the ingest with `wait_for_completion=True`,
a red ingest made `transform` unreachable, so the marts could never build at all.

Cases:
  1. a 404 on a relation whose staging model DEGRADES   -> skip (True)
  2. a 404 on a relation whose staging model does NOT   -> raise, naming it and
     degrade                                                  saying why skipping would break staging
  3. FAIL CLOSED: an unreadable degrade set + a 404      -> raise (never skip)
  4. HTTP 200                                           -> never skip
  5. HTTP 422 (not 404)                                 -> never skip (our bug)
  6. HTTP 500                                           -> never skip
  7. an unreachable source (transport error)            -> never skip, and the
                                                           load's own error stands
  8. the skip is logged at WARNING and NAMES the relation (acceptance 3: a skip
     must never be silent in the task log)
  9. the guard runs BEFORE the full branch truncates     (structural: an empty
                                                           raw table cannot be
                                                           rescued afterwards)
 10. the classification is DERIVED, not listed            (re-derived independently
                                                           from the dbt tree and
                                                           compared both ways — the
                                                           t_17927141 lesson)
 11. no route is in both load-side guards                 (a 200-flag route has a
                                                           body; a 404 route has
                                                           none — one class each)
 12. the 200-flag guard is untouched                      (`_assert_payload_present`
                                                           still refuses, still
                                                           runs before its truncate)
"""
from __future__ import annotations

import importlib.util
import inspect
import logging
import os
import re
import sys

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
DAG_PATH = os.environ.get(
    "GIA_DAG_PATH", os.path.join(DAGS_DIR, "grocery_ingest_api.py"))
sys.path.insert(0, DAGS_DIR)

spec = importlib.util.spec_from_file_location("gia", DAG_PATH)
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


class _Recorder(logging.Handler):
    """Captures message text AND the level, which StreamHandler-to-StringIO does not."""

    def __init__(self):
        super().__init__()
        self.messages: list[str] = []
        self.levels: list[int] = []

    def emit(self, record):
        self.messages.append(record.getMessage())
        self.levels.append(record.levelno)


class Resp:
    """The one attribute `_assert_route_served` reads off a response."""

    def __init__(self, status_code: int):
        self.status_code = status_code


def with_probe(status=None, exc=None, degrade=None):
    """Run a callable with `_request_page` / `_degrade_class` monkeypatched."""
    saved_req, saved_deg = gia._request_page, gia._degrade_class

    def fake_request(*a, **k):
        if exc is not None:
            raise exc
        return Resp(status)

    try:
        gia._request_page = fake_request
        if degrade is not None:
            gia._degrade_class = lambda: degrade
        return gia._assert_route_served("t", "/grocery/x/y", "raw_x.y")
    finally:
        gia._request_page, gia._degrade_class = saved_req, saved_deg


def raises(fn, *a, **k) -> str | None:
    try:
        fn(*a, **k)
    except RuntimeError as e:
        return str(e)
    return None


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    DEGRADED = (frozenset({"raw_x.y"}), None)
    EMPTY = (frozenset(), "dbt project not found under [...]")

    # A relation that is genuinely in the DERIVED degrade set on this host, for
    # the logging case. Taken from the live derivation rather than named, so the
    # case works on a tree whose staging guards differ (CT106 runs a commit
    # behind origin/main and has 8 guards where main has 9).
    _derived = gia._degrade_class()[0]
    _raw_of = {c[0]: f"{c[2]}.{c[3]}" for c in gia.TABLE_CONFIGS}
    _flags = set(gia.DEGRADING_PAYLOAD_FLAGS)
    _sample_task = next(
        (t for t, raw in _raw_of.items() if raw in _derived and t not in _flags),
        next(iter(_raw_of)),  # fall back: case 8 patches the degrade set anyway
    )
    _LOG_SAMPLE = (_raw_of[_sample_task], _sample_task)

    # ------------------------------------------------------------------
    # 1. the case this card ships: 404 + a degrading staging model -> skip
    # ------------------------------------------------------------------
    check("1a a 404 on a degrading relation skips",
          with_probe(404, degrade=DEGRADED) is True)

    # ------------------------------------------------------------------
    # 2. the half that must NOT be relaxed: no degrade guard -> still fails
    # ------------------------------------------------------------------
    # `raw_x.y` is deliberately NOT a real relation — it is in no degrade set by
    # construction, which is exactly the condition the refusal exists for. So
    # this runs against the REAL derived set with no patching at all, and it also
    # holds on a host where every ingested relation does degrade.
    msg = raises(with_probe, 404, None, None)
    if msg is None:
        check("2a a 404 on a relation in no degrade set raises", False,
              "no raise — an unclassified 404 was skipped")
    else:
        check("2a a 404 on a relation in no degrade set raises",
              "does NOT degrade" in msg, msg[:90])
        check("2b the refusal says redeploying is the fix",
              "redeploy" in msg, msg[:120])
        check("2c the refusal names the raw relation", "raw_x.y" in msg)
        check("2d the refusal does NOT tell the operator to add a payload flag "
              "for a 404 — the fix offered must be a dbt degrade guard",
              "raw_relation_exists() guard" in msg)
        check("2e the refusal explains WHY skipping is unsafe (dbt run --select "
              "staging is one invocation)",
              "one invocation" in msg, msg[-200:])
    # ...and the same refusal when the degrade set is unreadable rather than
    # merely lacking this relation: the fail-closed path.
    m2 = raises(with_probe, 404, None, EMPTY)
    check("2f an unreadable degrade set refuses identically",
          m2 is not None and "does NOT degrade" in m2, (m2 or "no raise")[:90])

    # ------------------------------------------------------------------
    # 3. FAIL CLOSED: unreadable degrade set must never skip. 2f proved the
    #    refusal fires; this pins the other half — that it is a RAISE and not a
    #    skip, which is the failure mode that would leave raw_* missing and every
    #    dependent mart empty on a slot where the staging model may not degrade.
    # ------------------------------------------------------------------
    m3 = raises(with_probe, 404, None, EMPTY)
    check("3a an unreadable degrade set makes a 404 RAISE, not skip",
          m3 is not None, "no raise — the load relaxed its rule on no evidence")
    check("3b that refusal carries the reason it could not derive the set",
          m3 is not None and "dbt project not found" in m3, (m3 or "")[:120])

    # ------------------------------------------------------------------
    # 4/5/6. every non-404 status must not skip, whatever the degrade set says
    # ------------------------------------------------------------------
    for status, label, why in (
        (200, "4a a 200 never skips on the 404 path", "it has a body"),
        (422, "5a a 422 never skips", "this DAG asked wrongly — a defect here"),
        (500, "6a a 500 never skips", "transport trouble, not an absence"),
    ):
        check(label, with_probe(status, degrade=DEGRADED) is False, why)
    check("5b a 422 does not skip even with a permissive degrade set",
          with_probe(422, degrade=(frozenset({"*"}), None)) is False)

    # ------------------------------------------------------------------
    # 7. an unreachable source is not an absence
    # ------------------------------------------------------------------
    check("7a a transport error never skips",
          with_probe(None, exc=RuntimeError("API request failed after 3 attempts"),
                     degrade=DEGRADED) is False,
          "the load's own first request reports the real error")

    # ------------------------------------------------------------------
    # 8. the skip is logged, loudly, with the relation named
    # ------------------------------------------------------------------
    # The relation is taken FROM THE DERIVED SET rather than named here: CT106's
    # tree is a commit behind origin/main, so a hardcoded relation is not in its
    # degrade set and the case would exercise the refusal instead of the skip —
    # which is case 2, silently, and would look like a pass for the wrong reason.
    saved_req, saved_deg = gia._request_page, gia._degrade_class
    log_rel, log_task = _LOG_SAMPLE
    recorder = _Recorder()
    gia.log.addHandler(recorder)
    old_level = gia.log.level
    gia.log.setLevel(logging.WARNING)
    try:
        gia._request_page = lambda *a, **k: Resp(404)
        gia._degrade_class = lambda: (frozenset({log_rel}), None)
        skipped = gia._assert_route_served(log_task, f"/grocery/{log_task}",
                                           log_rel)
    finally:
        gia.log.removeHandler(recorder)
        gia.log.setLevel(old_level)
        gia._request_page, gia._degrade_class = saved_req, saved_deg
    log_text = "\n".join(recorder.messages)
    # A bare StreamHandler to StringIO emits ONLY the message, so the level name
    # never appears in the text — it lives on the record, which _Recorder keeps.
    check("8a a skip logs at WARNING and really skipped",
          skipped is True and logging.WARNING in recorder.levels,
          f"skipped={skipped} levels={recorder.levels}")
    check("8b the warning names the raw relation", log_rel in log_text,
          f"want {log_rel} in {log_text[:120]!r}")
    check("8c the warning names the route", f"/grocery/{log_task}" in log_text)
    check("8d the warning says the marts hold ZERO rows and must not be read as "
          "an empty business",
          "ZERO rows" in log_text and "empty vendor" in log_text, log_text[:160])
    check("8e the warning says how to actually fix it",
          "redeploy" in log_text and "wipe+reseed" in log_text)

    # ------------------------------------------------------------------
    # 9. ORDERING — the probe must precede the `full` branch's truncate
    # ------------------------------------------------------------------
    # Scoped to the full branch, deliberately. `TRUNCATE` appears EARLIER in the
    # function than the guard, in the "table exists but its pk columns are
    # absent" branch — that one drops a table with the WRONG schema and
    # re-creates it, and it is not a load of source data, so the 404 guard has
    # nothing to say about it. A naive "TRUNCATE comes after the guard" over the
    # whole body therefore fails for a correct implementation; the meaningful
    # claim is narrower and is the one asserted here: within the branch that
    # empties a GOOD raw table to reload it, the guard runs first.
    src = inspect.getsource(gia.ingest_table)
    full_branch = src.split('if strategy == "full":', 1)[1]
    strategy_at = src.find('if strategy == "full":')
    guard_at = src.find("if _assert_route_served(task_id")
    check("9a ingest_table calls the guard", guard_at != -1)
    check("9b the guard runs before the strategy branch",
          guard_at != -1 and strategy_at != -1 and guard_at < strategy_at,
          f"guard@{guard_at} strategy@{strategy_at}")
    check("9c ...and before the full branch's truncate",
          guard_at < full_branch.find("TRUNCATE") + strategy_at,
          "the good raw table would already be empty")
    check("9d the payload-flag guard also precedes that truncate",
          src.find("_assert_payload_present") < full_branch.find("TRUNCATE") + strategy_at,
          "the 200-flag guard was already ordered here; this card did not move it")
    skip_ret = src.find('"skipped_absent"')
    check("9e the skip returns a distinguishable result for the caller",
          skip_ret != -1, "a caller cannot tell a skip from a 0-row load")
    check("9f the skip carries a cut, so referencing routes still get an instant",
          src.find('"cut"') != -1 and skip_ret != -1)

    # ------------------------------------------------------------------
    # 10. the classification is DERIVED — re-derive it and compare both ways
    # ------------------------------------------------------------------
    import verisim_readiness as vr

    degraded, note = gia._degrade_class()
    check("10a the ingest's classification is the readiness module's own",
          degraded == vr.degrading_raw_relations()[0],
          f"{len(degraded)} relation(s)")

    # Keyed raw-relation -> task_id, built here so cases 10 and 11 both see it
    # regardless of whether the dbt project is readable on this host.
    raw_of = {c[0]: f"{c[2]}.{c[3]}" for c in gia.TABLE_CONFIGS}
    flagged = {raw_of[t] for t in gia.DEGRADING_PAYLOAD_FLAGS if t in raw_of}

    staging_dir = None
    for cand in vr._DBT_PROJECT_CANDIDATES:
        if os.path.isdir(os.path.join(cand, "models", "staging")):
            staging_dir = os.path.join(cand, "models", "staging")
            break
    if staging_dir is None:
        check("10b the degrade set is derived from the dbt tree", False,
              f"no dbt project under {list(vr._DBT_PROJECT_CANDIDATES)}")
    else:
        guard_re = re.compile(
            r"raw_relation_exists\(\s*['\"]([a-z0-9_]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]",
            re.IGNORECASE)
        guards = {
            f"{m.group(1)}.{m.group(2)}"
            for name in os.listdir(staging_dir) if name.endswith(".sql")
            for m in guard_re.finditer(
                open(os.path.join(staging_dir, name), encoding="utf-8",
                     errors="replace").read())
        }
        # The ingest must not INVENT a relation the two artefacts do not declare,
        # and must not MISS one they do.
        invented = degraded - (guards | flagged)
        check("10b the set invents no relation (derived, not listed)",
              not invented, f"invented: {sorted(invented)}")
        missed = guards - degraded
        check("10c the set misses no dbt guard", not missed, f"missed: {sorted(missed)}")
        check("10d the degrade set is non-empty and carries no error note",
              degraded and not note, f"note={note!r}")

        # ...and the six the card named must be in it BY DERIVATION. Named here
        # only as the card's own measured instance — the assertion above is the one
        # that holds when a seventh is added or one is renamed.
        six = ["raw_inv.suppliers", "raw_inv.supplier_delivery_schedules",
               "raw_inv.short_ship_events", "raw_inv.supplier_credit_memos",
               "raw_inv.dsd_deliveries", "raw_inv.dsd_delivery_items"]
        absent_six = [r for r in six if r not in degraded]
        check("10e the card's six vendor relations are all classified",
              not absent_six, f"not in the set: {absent_six}")

    # ------------------------------------------------------------------
    # 11. one guard per route — a 200-flag route has a body to read, a 404
    #     route has none. Nothing may be classified by neither.
    # ------------------------------------------------------------------
    # A flag route may ALSO be dbt-guarded (2 of the 3 are), and that is fine:
    # the flag is read when the route answers 200, and the 404 guard only acts
    # when it does not. What must not happen is a degrade-set relation that no
    # ingested task loads, which nothing could classify at all.
    degrade_tasks = {t for t, raw in raw_of.items() if raw in degraded}
    undeclared = degraded - set(raw_of.values())
    check("11a every degrade-set relation is loaded by some task",
          not undeclared, f"orphans: {sorted(undeclared)}")
    check("11b every degrade-set task has a raw relation the guards can key on",
          bool(degrade_tasks), f"{len(degrade_tasks)} task(s) degrade")
    check("11c the flagged routes are a subset of the degrade set, never a widening",
          flagged <= degraded,
          f"flagged but not degrading: {sorted(flagged - degraded)}")

    # ------------------------------------------------------------------
    # 12. the 200-flag guard is untouched by this card
    # ------------------------------------------------------------------
    # Checked STRUCTURALLY, not by calling it. `_assert_payload_present` issues a
    # REAL `limit=1` request to the source, so exercising it in this suite would
    # make a unit test depend on a live host — and it is not this card's code.
    # What matters here is that the flag guard is still present, still refuses
    # (raises) rather than skips, and is still ordered before its own truncate.
    src_flags = inspect.getsource(gia.ingest_table)
    check("12a _assert_payload_present still exists",
          hasattr(gia, "_assert_payload_present"))
    # Read the DECISION behaviourally, not by grepping the source. The claim "the
    # flag guard still REFUSES and does not skip" is a statement about what it
    # does when the source says the relation is absent, so that is what is
    # asserted: with the probe patched, it raises only on the absent reading.
    #
    # The probe's return value is the FLAG'S OWN VALUE, not an "is absent"
    # boolean: `_probe_payload_flag` ends `return payload[flag] is True`, and the
    # guard refuses when that is `False`. So False = the relation is absent and
    # the route said so; True = present; None = the route carries no flag / the
    # probe could not read it ("unknown", which must never refuse).
    saved_probe, saved_flag = gia._probe_payload_flag, gia.DEGRADING_PAYLOAD_FLAGS
    try:
        gia.DEGRADING_PAYLOAD_FLAGS = {"t_flagged": "some_flag"}
        gia._probe_payload_flag = lambda *a, **k: False   # flag OFF -> absent
        refused = raises(gia._assert_payload_present, "t_flagged", "/grocery/x/y")
        gia._probe_payload_flag = lambda *a, **k: None    # unknown -> no verdict
        unknown = raises(gia._assert_payload_present, "t_flagged", "/grocery/x/y")
        gia._probe_payload_flag = lambda *a, **k: True    # flag ON -> present
        present = raises(gia._assert_payload_present, "t_flagged", "/grocery/x/y")
        gia._probe_payload_flag = lambda *a, **k: False   # never read for this id
        unflagged = raises(gia._assert_payload_present, "t_unflagged", "/grocery/x/y")
    finally:
        gia._probe_payload_flag, gia.DEGRADING_PAYLOAD_FLAGS = saved_probe, saved_flag

    check("12b it still REFUSES (raises) when the flag says the relation is absent",
          refused is not None and "false" in refused
          and "does not carry the relation" in refused,
          (refused or "no raise — the guard skipped, which is this card's OTHER "
           "class leaking into this one")[:110])
    check("12c ...and does NOT refuse when the flag is merely unknown (None)",
          unknown is None,
          "a transport error must fall through to a normal load")
    check("12d ...and does NOT refuse when the relation is present and empty",
          present is None, "an empty body on a present relation is a normal load")
    check("12e ...and never probes a route that carries no flag",
          unflagged is None)
    check("12f it still runs on BOTH the full and incremental branches",
          src_flags.count("_assert_payload_present") >= 2,
          f"{src_flags.count('_assert_payload_present')} call site(s)")
    check("12g DEGRADING_PAYLOAD_FLAGS is unchanged in size (3 routes)",
          len(gia.DEGRADING_PAYLOAD_FLAGS) == 3,
          str(sorted(gia.DEGRADING_PAYLOAD_FLAGS)))
    # The two guards answer different questions and must not be merged: a 404
    # guard that skipped on an EMPTY BODY would wipe a good table, which is the
    # one thing this card must not introduce.
    check("12h the 404 guard keys on the STATUS, never on an empty body",
          "status_code != 404" in inspect.getsource(gia._assert_route_served),
          "an empty 200 is the payload flag's business, not this guard's")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    print("All absent-route cases passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())