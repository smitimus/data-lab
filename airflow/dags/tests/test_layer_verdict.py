#!/usr/bin/env python3
"""
Layer-verdict tests (t_8136a725)
=================================
Run INSIDE an airflow container that has the dags dir (airflow-dag-processor —
the container a DAG-level callback actually executes in):

    docker exec airflow-dag-processor python /opt/airflow/dags/tests/test_layer_verdict.py

No pytest required — plain asserts, exit code 0 = pass, matching the other
suites in this directory.

What this proves, and why each part is load-bearing
---------------------------------------------------
The defect being fixed is not "an alert is missing". It is that a dbt **test**
only fires when its **task executes**, so a layer whose build failed leaves the
layer UNVERIFIED and the test silent — while the alert text says only
``reason: task_failure``, which is also what a test that ran and failed says.
Measured on CT107 2026-10-04: of 51 ``grocery_dbt`` runs in 14 days
``dbt_test_marts`` was ``upstream_failed`` once and ``failed`` 13 times.

So a test that only proves "some message was built" pins nothing. The cases
below are chosen to be falsifiable:

  1. **The four verdicts**, on real state maps taken from CT107's metadata DB —
     including the actual incident run (``manual__2026-10-04T06:03:54``).
  2. **Precedence is pinned**: when one gate never ran AND another ran and
     failed, ``unverified`` leads. Swapping this order still produces *a*
     message, so a control that asserts only "a message exists" cannot catch it.
  3. **``upstream_failed`` is the load-bearing input.** The control for case 1:
     flip that one state to ``success`` and the verdict must become ``ok``/no
     problem. A classifier that ignored the state map entirely would fail this,
     and would pass every "does it build a string" assertion.
  4. **Unknown never degrades to fine.** A session factory that raises, and a
     context with no dag_id, must both yield ``unknown`` and never ``ok``. The
     second is a control on the "worst case" default: defaulting to ``ok``
     would report a clean bill of health for an unreadable run.
  5. **The states are actually fetched.** A recording session asserts the query
     is filtered on BOTH dag_id and run_id — an unfiltered read would return a
     whole DAG's states and mislabel unrelated runs.
  6. **The alert body carries the condition**, end to end through
     ``pipeline_alerts.build_message`` with a stubbed ``layer_verdict``, so the
     wiring is proven and not just the classifier.
  7. **Wiring is real, not assumed**: ``pipeline_alerts`` actually imports
     ``layer_verdict`` in the same directory, and the alert module degrades to
     the original message if the import fails.
  8. **No secret leakage** in the verdict lines.
  9. **The Airflow-3.3 context literal is pinned against the INSTALLED source.**
     This is the case that makes the rest honest: ``pipeline_alerts`` reads
     ``context['task_instance']`` and the pre-existing suite stubs that key, so
     the shipped "names the failing task" assertion passes against a context
     Airflow never sends. Case 9 reads the installed ``dagrun.py`` and requires
     the literal to carry no ``task_instance`` — so if a future Airflow starts
     supplying one, this test says so instead of the two paths silently
     disagreeing.
"""
from __future__ import annotations

import importlib.util
import inspect
import os
import sys

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path: str, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def load_local(module_name: str):
    """Import a dags/ module by name (Airflow's DagBag puts dags/ on sys.path)."""
    return load(os.path.join(DAGS_DIR, f"{module_name}.py"), module_name)


# ---------------------------------------------------------------------------
# Real state maps, verbatim from CT107's Airflow metadata DB (2026-10-04).
# The incident run is the one this card is about: run_marts hit its 30-minute
# execution_timeout and dbt_test_marts was upstream_failed, never executed.
# ---------------------------------------------------------------------------

INCIDENT_RUN = "manual__2026-10-04T06:03:54.146334+00:00"
INCIDENT_STATES = {
    "check_source_freshness": "success",
    "dbt_test_marts": "upstream_failed",
    "dbt_test_snapshots": "success",
    "dbt_test_sources": "success",
    "dbt_test_staging": "success",
    "record_source_freshness": "success",
    "run_intermediate": "success",
    "run_marts": "failed",
    "run_snapshots": "success",
    "staging.run_staging": "success",
}

# The day before: dbt_test_marts RAN and FAILED, and so did dbt_test_staging.
# This is the case the card cannot currently distinguish from the incident.
TESTS_FAILED_RUN = "manual__2026-10-04T00:04:37.840925+00:00"
TESTS_FAILED_STATES = {
    "check_source_freshness": "success",
    "dbt_test_marts": "failed",
    "dbt_test_sources": "success",
    "dbt_test_staging": "failed",
    "run_intermediate": "success",
    "run_marts": "success",
    "staging.run_staging": "success",
}

ALL_GREEN = {
    "check_source_freshness": "success",
    "dbt_test_marts": "success",
    "dbt_test_staging": "success",
    "run_intermediate": "success",
    "run_marts": "success",
    "staging.run_staging": "success",
}


# ---------------------------------------------------------------------------
# 1. the four verdicts on real state maps
# ---------------------------------------------------------------------------

def test_classification() -> None:
    lv = load_local("layer_verdict")

    v = lv.classify(INCIDENT_STATES, dag_id="grocery_dbt", run_id=INCIDENT_RUN)
    check("1a upstream_failed gate => unverified", v.verdict == lv.VERDICT_UNVERIFIED,
          f"got {v.verdict}")
    check("1a names the mart layer", v.unverified == ("mart",), str(v.unverified))
    check("1a the headline says UNVERIFIED", "UNVERIFIED" in v.headline(),
          v.headline())
    check("1a the headline says it was never checked",
          "never ran" in v.headline(), v.headline())
    check("1a is_problem", v.is_problem)
    check("1a run_marts' own failure is not reported as a test failure",
          "mart" not in v.failed, str(v.failed))

    v2 = lv.classify(TESTS_FAILED_STATES, dag_id="grocery_dbt", run_id=TESTS_FAILED_RUN)
    check("1b a failed gate that RAN => test_failed",
          v2.verdict == lv.VERDICT_TEST_FAILED, f"got {v2.verdict}")
    check("1b names both failing layers",
          set(v2.failed) == {"mart", "staging"}, str(v2.failed))
    check("1b is distinct from unverified",
          v2.verdict != lv.VERDICT_UNVERIFIED)
    check("1b the headline does NOT claim unchecked",
          "UNVERIFIED" not in v2.headline(), v2.headline())

    v3 = lv.classify(ALL_GREEN)
    check("1c all green => ok", v3.verdict == lv.VERDICT_OK, f"got {v3.verdict}")
    check("1c ok is not a problem", not v3.is_problem)

    v4 = lv.classify(None, dag_id="grocery_dbt", run_id=INCIDENT_RUN)
    check("1d unreadable => unknown", v4.verdict == lv.VERDICT_UNKNOWN,
          f"got {v4.verdict}")
    check("1d unknown is a problem (never 'fine')", v4.is_problem)
    check("1d unknown names the layers it cannot vouch for",
          set(v4.unknown) == {"mart", "staging"}, str(v4.unknown))
    check("1d the unknown headline says NOT known to be fine",
          "NOT known to be fine" in v4.headline(), v4.headline())


# ---------------------------------------------------------------------------
# 2/3. precedence, and the control that makes case 1 falsifiable
# ---------------------------------------------------------------------------

def test_precedence_and_control() -> None:
    lv = load_local("layer_verdict")

    # Both at once: mart never ran, staging ran and failed. unverified leads,
    # because a layer with NO verdict is more dangerous than a negative one.
    both = {"dbt_test_marts": "upstream_failed", "dbt_test_staging": "failed"}
    v = lv.classify(both)
    check("2a unverified outranks test_failed", v.verdict == lv.VERDICT_UNVERIFIED,
          f"got {v.verdict}")
    check("2a the failed gate is NOT swallowed", v.failed == ("staging",),
          str(v.failed))
    check("2a both gates still listed in lines()",
          sum(1 for line in v.lines() if "dbt_test_" in line) == 2,
          str(v.lines()))

    # --- THE CONTROL. One state changed; the verdict must change with it. A
    # classifier that never read the state map would return the same answer for
    # both of these and pass every other assertion in this file.
    fixed = dict(INCIDENT_STATES)
    fixed["dbt_test_marts"] = "success"
    v_fixed = lv.classify(fixed, run_id=INCIDENT_RUN)
    check("3a CONTROL: flipping the one state changes the verdict",
          v_fixed.verdict == lv.VERDICT_OK,
          f"got {v_fixed.verdict} (a state-blind classifier cannot pass this)")
    check("3a CONTROL: and it is no longer a problem", not v_fixed.is_problem)

    # 'skipped' is also "never ran" — a gate that will never execute.
    v_skipped = lv.classify({"dbt_test_marts": "skipped", "dbt_test_staging": "success"})
    check("3b a skipped gate is UNVERIFIED, not fine",
          v_skipped.verdict == lv.VERDICT_UNVERIFIED, f"got {v_skipped.verdict}")

    # A gate absent from the map has not been reached either.
    v_absent = lv.classify({"run_marts": "success"})
    check("3c a gate not reached yet is UNVERIFIED",
          v_absent.verdict == lv.VERDICT_UNVERIFIED, f"got {v_absent.verdict}")

    # An empty map is NOT the same as None: it means a run with no tasks.
    v_empty = lv.classify({})
    check("3d an empty map is unverified, not ok",
          v_empty.verdict == lv.VERDICT_UNVERIFIED, f"got {v_empty.verdict}")


# ---------------------------------------------------------------------------
# 4. degradation is loud
# ---------------------------------------------------------------------------

def test_degradation_is_loud() -> None:
    lv = load_local("layer_verdict")

    def boom():
        raise RuntimeError("the metadata DB is unreachable")

    check("4a a raising session factory yields None, not an exception",
          lv.fetch_states("grocery_dbt", "r", session_factory=boom) is None)

    v = lv.explain({"dag_id": "grocery_dbt", "run_id": "r"}, session_factory=boom)
    check("4b and the verdict is unknown", v.verdict == lv.VERDICT_UNKNOWN,
          f"got {v.verdict}")
    check("4c unknown is never ok", v.verdict != lv.VERDICT_OK)

    # A context that cannot even name the run must not read as clean.
    for bad_ctx in ({}, None, {"dag_id": "grocery_dbt"}, {"run_id": "r"},
                    {"dag": object()}):
        vb = lv.explain(bad_ctx, session_factory=boom)
        check(f"4d degenerate context {bad_ctx!r} => unknown",
              vb.verdict == lv.VERDICT_UNKNOWN, f"got {vb.verdict}")

    # It also must not raise, ever — this runs in a callback path.
    try:
        lv.explain({"dag_id": "x", "run_id": "y"}, session_factory=boom)
        check("4e explain() never raises", True)
    except Exception as e:  # noqa: BLE001
        check("4e explain() never raises", False, f"{type(e).__name__}: {e}")

    # A dag object is read by attribute, as Airflow passes a SerializedDAG.
    class _Dag:
        dag_id = "grocery_dbt"
    v_dag = lv.explain({"dag": _Dag(), "run_id": "r"}, session_factory=boom)
    check("4f dag_id is read off the dag object",
          v_dag.dag_id == "grocery_dbt", v_dag.dag_id)


# ---------------------------------------------------------------------------
# 5. the states are really fetched, filtered by BOTH keys
#
# The stub stands in for both Airflow objects the query needs: `model` supplies
# the columns to select and filter on, `session_factory` supplies the session.
# `query` and `filter` accept anything and record what they were handed, so the
# test can assert the read is restricted to ONE dag_id + run_id pair — an
# unfiltered read would mix in other runs' states and mislabel them.
# ---------------------------------------------------------------------------

class _StubColumn:
    """A column that records the comparison made against it."""

    def __init__(self, name: str) -> None:
        self.name = name

    def __eq__(self, other):  # noqa: ANN001, ANN204
        return ("eq", self.name, other)


class _StubModel:
    """Stands in for airflow.models.taskinstance.TaskInstance."""

    task_id = _StubColumn("task_id")
    state = _StubColumn("state")
    dag_id = _StubColumn("dag_id")
    run_id = _StubColumn("run_id")


class _RecordingSession:
    """Records the query's filter arguments; returns scripted rows."""

    rows: list = []
    seen: dict = {}

    def __init__(self):
        self._rows = list(type(self).rows)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def query(self, *cols):
        _RecordingSession.seen["columns"] = cols
        return self

    def filter(self, *conds):
        seen = _RecordingSession.seen
        seen["filter_count"] = seen.get("filter_count", 0) + 1
        seen.setdefault("conds", []).extend(conds)
        return self

    def all(self):
        return list(self._rows)


def _states_session(states):
    """A session_factory returning `states` as if read from task_instance."""
    class _S(_RecordingSession):
        rows = list(states.items())
    _S.seen = {}
    return _S


def test_states_are_fetched() -> None:
    lv = load_local("layer_verdict")

    got = lv.fetch_states("grocery_dbt", INCIDENT_RUN,
                          session_factory=_states_session(INCIDENT_STATES),
                          model=_StubModel)
    check("5a the session returns the rows", got == INCIDENT_STATES, str(got))

    seen = _RecordingSession.seen
    check("5b the query is filtered (dag_id AND run_id)",
          seen.get("filter_count", 0) >= 1,
          "an unfiltered read would mix in other runs' states")
    names = sorted({c[1] for c in seen.get("conds", []) if isinstance(c, tuple)})
    check("5c the filter names dag_id and run_id, nothing else",
          names == ["dag_id", "run_id"], str(names))
    values = sorted({str(c[2]) for c in seen.get("conds", []) if isinstance(c, tuple)})
    check("5d on THIS dag's and run's ids",
          values == sorted([INCIDENT_RUN, "grocery_dbt"]), str(values))

    # explain() resolves the real TaskInstance when no model is injected, which
    # cannot happen outside an Airflow process — so the stub is passed through.
    v = lv.explain({"dag_id": "grocery_dbt", "run_id": INCIDENT_RUN},
                   session_factory=_states_session(INCIDENT_STATES),
                   model=_StubModel)
    check("5e explain() classifies what the session returned",
          v.verdict == lv.VERDICT_UNVERIFIED, f"got {v.verdict}")

    # `explain` must FORWARD its model to fetch_states. This is deliberately
    # checked with a recording double rather than by calling explain() without a
    # model: whether the real TaskInstance is importable depends on where the
    # suite runs, so "it degraded to unknown" would be an assertion about the
    # environment, not about the code.
    seen: dict = {}
    original_fetch = lv.fetch_states

    def _recording(dag_id, run_id, **kw):
        seen["dag_id"] = dag_id
        seen["run_id"] = run_id
        seen["model"] = kw.get("model")
        seen["session_factory"] = kw.get("session_factory")
        return dict(INCIDENT_STATES)

    try:
        lv.fetch_states = _recording
        v_fwd = lv.explain({"dag_id": "grocery_dbt", "run_id": INCIDENT_RUN},
                           session_factory=_states_session(INCIDENT_STATES),
                           model=_StubModel)
    finally:
        lv.fetch_states = original_fetch

    check("5g explain() forwards the model to fetch_states",
          seen.get("model") is _StubModel,
          "explain() ignoring model= breaks the injection seam entirely")
    check("5h explain() passes the context's dag_id and run_id through",
          (seen.get("dag_id"), seen.get("run_id")) == ("grocery_dbt", INCIDENT_RUN),
          f"got {seen.get('dag_id')!r}, {seen.get('run_id')!r}")
    check("5i and the forwarded call is classified",
          v_fwd.verdict == lv.VERDICT_UNVERIFIED, f"got {v_fwd.verdict}")

    # A session that blows up must NOT be mistaken for "no gate failed".
    def boom():
        raise RuntimeError("metadata DB unreachable")

    check("5f a raising session yields None", lv.fetch_states(
        "g", "r", session_factory=boom, model=_StubModel) is None)


# ---------------------------------------------------------------------------
# 6/7/8. the alert body, end to end
#
# pipeline_alerts calls layer_verdict.explain(context) with no session, i.e.
# against the live metadata DB. These cases swap the module's fetch_states for
# one returning a known state map, so what is proven is the WIRING — that the
# body is built from the classifier's verdict — not a live query. Case 6b is
# the control: the same call with a different state map produces a different
# body, so it cannot be passing because the line is hardcoded.
# ---------------------------------------------------------------------------

def _with_states(monkey, states):
    """Point layer_verdict.fetch_states at a fixed map; yield for patching."""
    import layer_verdict as lv  # noqa: PLC0415

    original = lv.fetch_states
    lv.fetch_states = lambda dag_id, run_id, **_kw: dict(states)
    return lv, original


def test_alert_body_carries_the_condition() -> None:
    alerts = load_local("pipeline_alerts")
    lv = load_local("layer_verdict")

    class _Dag:
        dag_id = "grocery_dbt"

    original = lv.fetch_states
    try:
        # The incident: dbt_test_marts upstream_failed.
        lv.fetch_states = lambda *_a, **_k: dict(INCIDENT_STATES)
        msg = alerts.build_message({"dag": _Dag(), "run_id": INCIDENT_RUN,
                                    "reason": "task_failure"})
        check("6a the body carries the layer condition",
              "layer condition:" in msg, msg.replace("\n", " | "))
        check("6b and says UNVERIFIED", "UNVERIFIED" in msg,
              msg.replace("\n", " | "))
        check("6c and still says the run failed", "DAG run failed" in msg)
        check("6d and still names the dag", "grocery_dbt" in msg)

        # CONTROL: the same code path, a different state map, a different body.
        lv.fetch_states = lambda *_a, **_k: dict(TESTS_FAILED_STATES)
        msg2 = alerts.build_message({"dag": _Dag(), "run_id": TESTS_FAILED_RUN,
                                     "reason": "task_failure"})
        check("6e a test-failure run does NOT say UNVERIFIED",
              "UNVERIFIED" not in msg2, msg2.replace("\n", " | "))
        check("6f and does say the tests failed", "FAILED its own tests" in msg2,
              msg2.replace("\n", " | "))
        check("6g the two runs produce DIFFERENT bodies — the incident is legible",
              msg != msg2)

        # Nothing implicated: no condition line at all.
        lv.fetch_states = lambda *_a, **_k: dict(ALL_GREEN)
        msg3 = alerts.build_message({"dag": _Dag(), "run_id": "green",
                                     "reason": "task_failure"})
        check("6h no condition line when nothing is implicated",
              "layer condition:" not in msg3, msg3.replace("\n", " | "))

        # Degradation: an unreadable DB says so, it does not imply health.
        lv.fetch_states = lambda *_a, **_k: None
        msg4 = alerts.build_message({"dag": _Dag(), "run_id": "x",
                                     "reason": "task_failure"})
        check("6i an unreadable state map says UNKNOWN in the body",
              "UNKNOWN" in msg4, msg4.replace("\n", " | "))
        check("6j and never claims the layer is fine",
              "no layer gate is implicated" not in msg4,
              msg4.replace("\n", " | "))
    finally:
        lv.fetch_states = original

    # 7: the import is real and resolves from the same directory.
    reloaded = importlib.import_module("layer_verdict")
    check("7a layer_verdict imports by bare name (DagBag sys.path)",
          hasattr(reloaded, "classify"))
    check("7b build_message lives on pipeline_alerts",
          alerts.build_message.__module__ == "pipeline_alerts")

    # The alert module must survive the classifier being unimportable — a
    # failure callback that raises has replaced the alert with a traceback.
    src = open(os.path.join(DAGS_DIR, "pipeline_alerts.py")).read()
    after_import = src.split("import layer_verdict")[1][:400]
    check("7c the classifier import is guarded, not bare",
          "except Exception" in after_import,
          "an uncaught ImportError in the callback path loses the alert")
    check("7d and explain() is guarded too",
          "layer_verdict.explain(context)" in src
          and "except Exception" in src.split("layer_verdict.explain(context)")[1][:300])

    # 8: secret hygiene — the verdict lines never carry the receiver URL.
    os.environ[alerts.URL_ENV] = "https://ntfy.sh/super-secret-topic-abc123"
    original = lv.fetch_states
    try:
        lv.fetch_states = lambda *_a, **_k: dict(INCIDENT_STATES)
        msg5 = alerts.build_message({"dag": _Dag(), "run_id": INCIDENT_RUN,
                                     "reason": "task_failure"})
        check("8a the URL never appears in the body",
              "super-secret-topic-abc123" not in msg5)
        check("8b and neither does its host",
              "ntfy.sh" not in msg5,
              "the host appears only in the slot line, never the URL")
    finally:
        lv.fetch_states = original
        os.environ.pop(alerts.URL_ENV, None)


# ---------------------------------------------------------------------------
# 9. pin the Airflow-3.3 callback context against the INSTALLED source
# ---------------------------------------------------------------------------

def test_airflow_context_has_no_task_instance() -> None:
    """The case that keeps the rest honest.

    pipeline_alerts._task_line reads context['task_instance'], and the shipped
    suite stubs that key — so "the message names the failing task" is proven
    against a context Airflow does not send. If Airflow ever starts supplying
    one, the two paths must not silently disagree, so read the installed source
    and report what it actually assembles.
    """
    try:
        from airflow.models import dagrun  # noqa: PLC0415
    except Exception as e:  # noqa: BLE001 — not inside the container
        print(f"SKIP 9 airflow not importable here: {type(e).__name__}")
        return

    src = inspect.getsource(dagrun)
    i = src.find("def execute_dag_callbacks")
    body = src[i:i + 3000] if i >= 0 else ""

    check("9a execute_dag_callbacks exists in the installed Airflow",
          i >= 0, f"airflow.models.dagrun has no such function (version drift)")
    check("9b it assembles the context from a literal dict",
          "context = {" in body, "context keys are no longer inspectable here")
    check("9c the context carries dag and run_id",
          '"dag"' in body and '"run_id"' in body)
    check("9d and NOT task_instance — the shipped stub-based test is vacuous",
          '"task_instance"' not in body and "'task_instance'" not in body,
          "Airflow now supplies task_instance; reconcile _task_line with it")


def main() -> None:
    test_classification()
    test_precedence_and_control()
    test_degradation_is_loud()
    test_states_are_fetched()
    test_alert_body_carries_the_condition()
    test_airflow_context_has_no_task_instance()

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()