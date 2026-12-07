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
  9. **Where a DAG-level callback actually runs is pinned against the INSTALLED
     source** — the dag processor's supervised parse child, which calls
     ``block_orm_access()`` before the callback and assembles a context that
     DOES carry a runtime task instance. The earlier version of this case read
     ``airflow.models.dagrun.execute_dag_callbacks`` (used only by ``dag.test``)
     and concluded the opposite on both counts.
 10. **The callback path is reproduced and the alert is built in it**: a child
     process runs Airflow's own ``block_orm_access()`` and then asserts that
     (a) the ORM read is refused, (b) the pre-fix read is therefore ``None``,
     (c) the SDK read carries the real verdict, and (d) the same child with no
     task instance still says ``UNKNOWN`` (the control that makes 10 honest).
 11. **The SDK reader's call shape is pinned**: ``dag_id`` + ``run_ids=[run]``
     (never ``logical_dates``), ``TaskInstanceState`` normalised to its value,
     a raising reader never optimistic, a reply for another run treated as an
     empty map (``unverified``) rather than ``ok``.
 12. **The gate set belongs to the run's DAG** (t_4f1e6e8e): a support_dbt run
     failing in ``dbt_test_intermediate`` headlines "intermediate", a grocery
     run is unchanged, and the registry is held to the DAG files so a gate that
     is not a task, an unregistered dbt DAG, or an unclassified ``dbt_test_*``
     task fails here rather than in a delivered alert.
"""
from __future__ import annotations

import importlib.util
import inspect
import os
import re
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

    # Both at once: mart never ran, staging ran and failed. In these DAGs the
    # later gate's silence is a CONSEQUENCE of the failed one (one chain), so
    # the gate that RAN leads (t_4f1e6e8e): leading with the collateral layer
    # instead names the symptom and hides the cause. The blocked layer is still
    # reported, which is what keeps this an ordering change and not a loss.
    both = {"dbt_test_marts": "upstream_failed", "dbt_test_staging": "failed"}
    v = lv.classify(both)
    check("2a a gate that RAN and failed leads over the downstream silence",
          v.verdict == lv.VERDICT_TEST_FAILED, f"got {v.verdict}")
    check("2a the failed layer is the one named", v.failed == ("staging",),
          str(v.failed))
    check("2a the blocked gate is NOT swallowed", v.unverified == ("mart",),
          str(v.unverified))
    check("2a the headline names staging, never the collateral mart layer",
          v.headline().startswith("staging ")
          and "UNVERIFIED" not in v.headline(), v.headline())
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
# 9. pin WHERE a DAG-level callback runs, against the INSTALLED source
#
# The wrong function was pinned here before: airflow.models.dagrun.
# execute_dag_callbacks, whose own docstring says it is "Only needed for
# `dag.test`". Two false conclusions were drawn from it — that the callback
# context never carries a task instance, and (implicitly) that the ORM is
# readable there. In production the scheduler sends the callback to the
# executor's callback sink and the dag processor runs it inside its supervised
# parse child, where block_orm_access() has already fired.
# ---------------------------------------------------------------------------

def test_the_callback_runs_in_a_blocked_orm_child() -> None:
    """Read the installed source and pin the process the callback runs in.

    These assertions are what make cases 10/11 necessary rather than fussy: if
    a future Airflow gives the callback child a working ORM session, 9e fails and
    this module can go back to one reader.
    """
    try:
        from airflow.dag_processing import processor as dp_processor  # noqa: PLC0415
        from airflow.models import dagrun  # noqa: PLC0415
        from airflow.sdk.execution_time import supervisor, task_runner  # noqa: PLC0415
    except Exception as e:  # noqa: BLE001 — not inside the container
        print(f"SKIP 9 airflow not importable here: {type(e).__name__}: {e}")
        return

    cb_src = inspect.getsource(dp_processor._execute_dag_callbacks)
    check("9a the DAG-level callback executes in airflow.dag_processing.processor",
          "def _execute_dag_callbacks" in cb_src)
    check("9b it prefers the runtime task instance the scheduler supplied",
          "ctx_from_server.last_ti" in cb_src and "get_template_context()" in cb_src)

    ctx_src = inspect.getsource(task_runner.RuntimeTaskInstance.get_template_context)
    check("9c so the context carries BOTH 'ti' and 'task_instance'",
          '"ti": self' in ctx_src and '"task_instance": self' in ctx_src,
          "the failure alert names the failing task on the real path because of this")

    check("9d the three-key literal is the fallback branch, not the only shape",
          "context: Context = {" in cb_src and '"run_id": request.run_id' in cb_src)

    fork_src = inspect.getsource(supervisor._fork_main)
    check("9e the supervised child calls block_orm_access() before its target",
          "block_orm_access()" in fork_src,
          "if this disappears the ORM becomes a valid reader again")

    entry_src = inspect.getsource(dp_processor._parse_file_entrypoint)
    check("9f SUPERVISOR_COMMS is set before any callback can run",
          "SUPERVISOR_COMMS" in entry_src,
          "this is what makes the SDK read available without a task instance")
    check("9g callbacks execute in that child (through _parse_file)",
          "_execute_callbacks" in inspect.getsource(dp_processor._parse_file))

    dr_src = inspect.getsource(dagrun.DagRun.execute_dag_callbacks)
    check("9h dagrun.execute_dag_callbacks is the dag.test path, not the scheduler's",
          "dag.test" in dr_src,
          "pinning this function again would re-create the original false conclusion")

    block_src = inspect.getsource(supervisor.block_orm_access)
    check("9i block_orm_access replaces settings.Session with a raiser",
          "BlockedDBSession" in block_src
          and "Direct database access via the ORM is not allowed" in
          inspect.getsource(supervisor.BlockedDBSession))

    # 9j/9k pin the INSTALLED API the callback path now depends on. Cases 10/11
    # stub `get_task_states`, so without these an Airflow rename of `run_ids`
    # (or dropping the staticmethod) would make _read_via_task_sdk raise, the
    # ORM is still blocked in that child, fetch_states -> None -> "state
    # UNKNOWN" — the exact defect this card exists for — with 89/89 green.
    check("9j RuntimeTaskInstance.get_task_states is a staticmethod",
          isinstance(inspect.getattr_static(task_runner.RuntimeTaskInstance,
                                            "get_task_states"), staticmethod),
          "layer_verdict calls it on the CLASS when the context has no ti")
    try:
        gts_params = set(inspect.signature(
            task_runner.RuntimeTaskInstance.get_task_states).parameters)
        sig_detail = f"parameters: {sorted(gts_params)}"
    except (TypeError, ValueError) as exc:  # pragma: no cover - defensive
        gts_params, sig_detail = set(), f"{type(exc).__name__}: {exc}"
    check("9k it still accepts dag_id= and run_ids= — the two we send",
          {"dag_id", "run_ids"} <= gts_params, sig_detail)


# ---------------------------------------------------------------------------
# 10. the CALLBACK PATH: the ORM blocked, the SDK read carrying the verdict
#
# Runs in a CHILD process because block_orm_access() is irreversible and would
# wreck the rest of this suite. The child applies Airflow's own function — not a
# stub that pretends to block — and then builds the real alert body.
# ---------------------------------------------------------------------------

CALLBACK_CHILD_FLAG = "--callback-child"
CB_DAG = "grocery_dbt"
CB_RUN = "manual__2026-12-05T13:20:25.875260+00:00"
CB_STATES = {"dbt_test_marts": "failed", "dbt_test_staging": "success",
             "run_marts": "upstream_failed"}


class _SdkTi:
    """A task instance whose only power is the SDK state read."""

    def __init__(self, payload, raise_with=None):
        self.payload = payload
        self.raise_with = raise_with
        self.calls = []

    def get_task_states(self, **kwargs):
        self.calls.append(kwargs)
        if self.raise_with is not None:
            raise self.raise_with
        return self.payload


class _CbDag:
    dag_id = CB_DAG


def _callback_child() -> int:
    """The child: block the ORM the way the dag processor does, then alert."""
    lv = load_local("layer_verdict")
    alerts = load_local("pipeline_alerts")

    from airflow.sdk.execution_time.supervisor import block_orm_access  # noqa: PLC0415

    block_orm_access()

    # (a) the raw read the shipped code performed — refused, not silently empty
    try:
        from airflow.models.taskinstance import TaskInstance  # noqa: PLC0415
        from airflow.utils.session import create_session  # noqa: PLC0415

        with create_session() as session:
            session.query(TaskInstance.task_id, TaskInstance.state).all()
        check("10-child-1 the ORM is BLOCKED in this process", False,
              "the query succeeded; block_orm_access did nothing")
    except Exception as exc:  # noqa: BLE001
        check("10-child-1 the ORM is BLOCKED in this process",
              "not allowed" in str(exc), f"{type(exc).__name__}: {exc}")

    # (b) so the pre-fix reader returns None here, which reads as UNKNOWN
    check("10-child-2 the ORM reader yields None in the callback process",
          lv.fetch_states(CB_DAG, CB_RUN) is None,
          "a non-None answer means the ORM was readable after all")

    ti = _SdkTi({CB_RUN: dict(CB_STATES)})

    # (c) the SDK reader, through the task instance the context carries
    got = lv.fetch_states(CB_DAG, CB_RUN, ti=ti)
    check("10-child-3 the SDK reader returns the run's real states",
          got == CB_STATES, str(got))

    verdict = lv.explain({"dag": _CbDag(), "run_id": CB_RUN, "ti": ti})
    check("10-child-4 the verdict is the real one, not UNKNOWN",
          verdict.verdict == lv.VERDICT_TEST_FAILED, f"got {verdict.verdict}")

    msg = alerts.build_message({"dag": _CbDag(), "run_id": CB_RUN,
                                "reason": "task_failure",
                                "task_instance": ti, "ti": ti})
    check("10-child-5 the ALERT BODY carries the real verdict",
          "FAILED its own tests" in msg, msg.replace("\n", " | "))
    check("10-child-6 and no longer says state UNKNOWN",
          "UNKNOWN" not in msg, msg.replace("\n", " | "))

    # (d) CONTROL: the same blocked process, no task instance anywhere. The SDK
    # read cannot run and the ORM is blocked, so the body MUST say UNKNOWN. If
    # this passed with a real verdict, case 10 would be proving nothing.
    msg_no_ti = alerts.build_message({"dag": _CbDag(), "run_id": CB_RUN,
                                      "reason": "task_failure"})
    check("10-child-7 CONTROL: without a task instance it still says UNKNOWN",
          "state UNKNOWN" in msg_no_ti, msg_no_ti.replace("\n", " | "))

    # (e) and if the SDK read itself fails here, the ORM cannot rescue it:
    # unknown, never "the layer is fine".
    msg_broke = alerts.build_message(
        {"dag": _CbDag(), "run_id": CB_RUN, "reason": "task_failure",
         "ti": _SdkTi(None, raise_with=RuntimeError("Execution API down"))})
    check("10-child-8 an SDK read failure with the ORM blocked is UNKNOWN",
          "state UNKNOWN" in msg_broke, msg_broke.replace("\n", " | "))

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed (callback child)")
    return 0 if not FAIL else 1


def test_callback_path_read() -> None:
    """Run the blocked-ORM child and require it to pass every check."""
    import subprocess  # noqa: PLC0415

    env = dict(os.environ)
    env["DAGS_DIR"] = DAGS_DIR
    proc = subprocess.run(
        [sys.executable, os.path.abspath(__file__), CALLBACK_CHILD_FLAG],
        capture_output=True, text=True, env=env, timeout=300,
    )
    for line in proc.stdout.strip().splitlines():
        print(f"  [child] {line}")
    if proc.stderr.strip():
        print(f"  [child stderr] {proc.stderr.strip()[-2000:]}")

    child_failures = [ln for ln in proc.stdout.splitlines() if ln.startswith("FAIL ")]
    check("10a the blocked-ORM callback child ran and passed",
          proc.returncode == 0 and not child_failures,
          f"exit={proc.returncode} failures={child_failures}")
    for name in ("10-child-1 the ORM is BLOCKED in this process",
                 "10-child-2 the ORM reader yields None in the callback process",
                 "10-child-3 the SDK reader returns the run's real states",
                 "10-child-4 the verdict is the real one, not UNKNOWN",
                 "10-child-5 the ALERT BODY carries the real verdict",
                 "10-child-7 CONTROL: without a task instance it still says UNKNOWN",
                 "10-child-8 an SDK read failure with the ORM blocked is UNKNOWN"):
        check(f"10b {name!r} really ran in the child",
              any(ln.startswith("PASS " + name) for ln in proc.stdout.splitlines()),
              "a skipped child check would otherwise look like a pass")


# ---------------------------------------------------------------------------
# 11. the SDK reader's shape and its degradation
# ---------------------------------------------------------------------------

class _EnumState:
    """Stands in for TaskInstanceState: a str-valued enum member."""

    def __init__(self, value):
        self.value = value

    def __str__(self):  # pragma: no cover - only if normalisation is missing
        return f"_EnumState({self.value})"


def test_sdk_reader_shape() -> None:
    lv = load_local("layer_verdict")

    ti = _SdkTi({CB_RUN: {"dbt_test_marts": _EnumState("failed"),
                          "dbt_test_staging": "success"}})
    got = lv.fetch_states(CB_DAG, CB_RUN, ti=ti)
    check("11a enum states are normalised to their value",
          got == {"dbt_test_marts": "failed", "dbt_test_staging": "success"},
          str(got))
    check("11b the reader was called once", len(ti.calls) == 1, str(ti.calls))
    call = ti.calls[0] if ti.calls else {}
    check("11c it asks for THIS dag and THIS run only",
          call.get("dag_id") == CB_DAG and call.get("run_ids") == [CB_RUN], str(call))
    check("11d and never filters on logical_dates",
          "logical_dates" not in call or call.get("logical_dates") is None, str(call))

    v = lv.explain({"dag": _CbDag(), "run_id": CB_RUN, "ti": ti})
    check("11e explain() reaches the SDK read through context['ti']",
          v.verdict == lv.VERDICT_TEST_FAILED and v.states.get("dbt_test_marts") == "failed",
          f"{v.verdict} {dict(v.states)}")

    # A raising reader must never become a clean bill of health.
    def _boom_session_11():
        raise AssertionError("the ORM session must not be touched here")

    class _StubModel11:
        task_id = state = dag_id = run_id = None

    broke = _SdkTi(None, raise_with=RuntimeError("the Execution API is down"))
    check("11f a raising SDK reader with no other reader yields None",
          lv.fetch_states(CB_DAG, CB_RUN, ti=broke,
                          session_factory=_boom_session_11, model=_StubModel11) is None)
    v_broke = lv.explain({"dag": _CbDag(), "run_id": CB_RUN, "ti": broke},
                         session_factory=_boom_session_11, model=_StubModel11)
    check("11g and the verdict is unknown, never ok", v_broke.verdict == lv.VERDICT_UNKNOWN,
          f"got {v_broke.verdict}")

    # ...and the ORM arm is a real fallback, not dead code: outside the callback
    # process (where the SDK channel does not exist) it must still answer.
    got_fallback = lv.fetch_states(
        CB_DAG, CB_RUN, ti=broke,
        session_factory=_states_session(CB_STATES), model=_StubModel11)
    check("11g2 a failing SDK read falls back to the ORM outside the callback",
          got_fallback == CB_STATES, str(got_fallback))

    # A reply that does not mention this run is an EMPTY map: the read worked,
    # the run has no task instances, and that means unverified (not ok).
    other = _SdkTi({"manual__1999-01-01T00:00:00+00:00": {"dbt_test_marts": "success"}})
    check("11h a reply for another run is an empty map, not None",
          lv.fetch_states(CB_DAG, CB_RUN, ti=other) == {})
    v_other = lv.explain({"dag": _CbDag(), "run_id": CB_RUN, "ti": other})
    check("11i and an empty map is unverified, never ok",
          v_other.verdict == lv.VERDICT_UNVERIFIED, f"got {v_other.verdict}")

    # An injected sdk_reader wins over an injected session factory: the seam is
    # usable without an Airflow install, which is how this file stays runnable.
    def _boom_session():
        raise AssertionError("the ORM session must not be touched here")

    got_seam = lv.fetch_states(CB_DAG, CB_RUN, session_factory=_boom_session,
                               sdk_reader=lambda **_kw: {CB_RUN: dict(CB_STATES)})
    check("11j an injected sdk_reader is used in preference to the ORM",
          got_seam == CB_STATES, str(got_seam))


# ---------------------------------------------------------------------------
# 12. the gate set is the RUN's DAG, not one module-level tuple (t_4f1e6e8e)
#
# The defect this pins: with a single tuple, a support_dbt run failing in
# dbt_test_intermediate — a gate grocery_dbt does not have — produced failed=()
# and the headline "mart UNVERIFIED". The mart layer was collateral, named in
# place of the layer that went red, while the red gate sat in the body under
# "other". Two directions matter and both are here: the support run now says
# "intermediate", and a GROCERY failure is unchanged — the obvious fix (adding
# the intermediate gate to a shared tuple) would have made every grocery failure
# claim "intermediate UNVERIFIED" for a task its DAG never had.
# ---------------------------------------------------------------------------

# The measured support_dbt map (dev/106, 2026-12-07, the t_d6241414 probe): the
# intermediate test step RAN and failed, so run_marts and dbt_test_marts never
# ran. Support's chain has one link more than grocery's.
SUPPORT_RUN = "manual__2026-12-07T07:29:49.240567+00:00"
SUPPORT_INTERMEDIATE_FAILED = {
    "check_source_freshness": "success",
    "dbt_test_intermediate": "failed",
    "dbt_test_marts": "upstream_failed",
    "dbt_test_sources": "success",
    "dbt_test_staging": "success",
    "run_intermediate": "success",
    "run_marts": "upstream_failed",
    "staging.run_staging": "success",
}

SUPPORT_ALL_GREEN = {
    "check_source_freshness": "success",
    "dbt_test_intermediate": "success",
    "dbt_test_marts": "success",
    "dbt_test_sources": "success",
    "dbt_test_staging": "success",
    "run_intermediate": "success",
    "run_marts": "success",
    "staging.run_staging": "success",
}


def test_the_gate_set_belongs_to_the_run_dag() -> None:
    lv = load_local("layer_verdict")

    # --- the registry's shape ---------------------------------------------
    check("12a grocery_dbt's gates are exactly its two layers",
          lv.gates_for("grocery_dbt") == (("dbt_test_marts", "mart"),
                                          ("dbt_test_staging", "staging")),
          str(lv.gates_for("grocery_dbt")))
    check("12b support_dbt declares the intermediate gate",
          ("dbt_test_intermediate", "intermediate") in lv.gates_for("support_dbt"),
          str(lv.gates_for("support_dbt")))
    check("12c grocery_dbt does NOT declare an intermediate gate",
          "intermediate" not in [layer for _, layer in lv.gates_for("grocery_dbt")],
          "a gate the DAG does not own never runs, and would read as UNVERIFIED")
    check("12d a DAG that declares nothing keeps the pair it always had",
          lv.gates_for("grocery_freshness") == lv.DEFAULT_GATES
          and lv.gates_for(None) == lv.DEFAULT_GATES,
          "the ingest/freshness/umbrella DAGs own no dbt test task")

    # --- the defect, on the run that measured it --------------------------
    v = lv.classify(SUPPORT_INTERMEDIATE_FAILED, dag_id="support_dbt",
                    run_id=SUPPORT_RUN)
    check("12e a support intermediate failure is a TEST FAILURE",
          v.verdict == lv.VERDICT_TEST_FAILED, f"got {v.verdict}")
    check("12f and it names the intermediate layer",
          v.failed == ("intermediate",), str(v.failed))
    check("12g the headline leads with intermediate",
          v.headline().startswith("intermediate "), v.headline())
    check("12h the headline does not blame the mart layer",
          "mart" not in v.headline(), v.headline())
    check("12i the mart layer it blocked is still reported, not swallowed",
          v.unverified == ("mart",), str(v.unverified))
    check("12j lines() label the intermediate task as a gate, not 'other'",
          any(ln.strip().startswith("intermediate")
              and "dbt_test_intermediate" in ln for ln in v.lines()),
          str(v.lines()))
    support_gate_ids = {tid for tid, _ in lv.gates_for("support_dbt")}
    other_ids = {ln.split()[1] for ln in v.lines() if ln.strip().startswith("other")}
    check("12k none of support_dbt's own gates is filed under 'other'",
          not (other_ids & support_gate_ids), str(sorted(other_ids & support_gate_ids)))

    # CONTROL: the same map under the grocery gate set — what one shared tuple
    # gave every run — headlines the collateral layer. Without this, 12e-12h
    # could pass for the wrong reason (an ordering change alone, say).
    v_pre = lv.classify(SUPPORT_INTERMEDIATE_FAILED, dag_id="support_dbt",
                        gates=lv.GROCERY_GATES)
    check("12l CONTROL: under the pre-fix gate set the same run says mart UNVERIFIED",
          "mart UNVERIFIED" in v_pre.headline(), v_pre.headline())

    v_green = lv.classify(SUPPORT_ALL_GREEN, dag_id="support_dbt")
    check("12m an all-green support run is ok",
          v_green.verdict == lv.VERDICT_OK, f"got {v_green.verdict}")

    # --- a grocery failure is unchanged ----------------------------------
    v_inc = lv.classify(INCIDENT_STATES, dag_id="grocery_dbt", run_id=INCIDENT_RUN)
    check("12n the grocery incident is still UNVERIFIED, naming only mart",
          v_inc.verdict == lv.VERDICT_UNVERIFIED and v_inc.unverified == ("mart",),
          f"{v_inc.verdict} {v_inc.unverified}")
    layer_labels = {ln.split()[0] for ln in v_inc.lines()}
    check("12o no grocery line is labelled with an intermediate layer",
          "intermediate" not in layer_labels
          and "intermediate" not in v_inc.headline(),
          str(sorted(layer_labels)))
    check("12p its body lists exactly the two grocery gates",
          sum(1 for ln in v_inc.lines()
              if "dbt_test_" in ln and not ln.strip().startswith("other")) == 2,
          str(v_inc.lines()))

    # --- end to end: the body, driven by the run's own dag_id -------------
    alerts = load_local("pipeline_alerts")

    class _Support:
        dag_id = "support_dbt"

    original = lv.fetch_states
    try:
        lv.fetch_states = lambda *_a, **_k: dict(SUPPORT_INTERMEDIATE_FAILED)
        msg = alerts.build_message({"dag": _Support(), "run_id": SUPPORT_RUN,
                                    "reason": "task_failure"})
        check("12q the support alert headlines the intermediate layer",
              "layer condition: intermediate FAILED its own tests" in msg,
              msg.replace("\n", " | "))
        check("12r and does not headline the blocked mart layer",
              "mart UNVERIFIED" not in msg, msg.replace("\n", " | "))
    finally:
        lv.fetch_states = original


# dbt test tasks that deliberately are NOT layer gates, with the reason. A new
# one has to be argued for here, or registered in DAG_GATES as a gate.
NON_LAYER_TEST_TASKS = {
    "dbt_test_sources": "verifies the raw/source contract, before any layer exists",
    "dbt_test_snapshots": "verifies the snapshot schema, not a layer this module names",
}


def _dag_task_inventory() -> dict[str, tuple[str, set[str]]]:
    """{dag_id: (file, {dbt_test_* task ids})} for every DAG file in DAGS_DIR.

    Text, not imports: this must hold outside a DagBag too, and the DAG modules
    construct Airflow operators. The same reading ``tools/check_dag_registry.py``
    uses, restricted to what this guard needs.
    """
    out: dict[str, tuple[str, set[str]]] = {}
    for name in sorted(os.listdir(DAGS_DIR)):
        if not name.endswith(".py"):
            continue
        src = open(os.path.join(DAGS_DIR, name), encoding="utf-8").read()
        m = re.search(r'\bdag_id="([A-Za-z0-9_]+)"', src)
        if not m:
            continue
        out[m.group(1)] = (
            name, set(re.findall(r'task_id="(dbt_test_[A-Za-z0-9_]+)"', src))
        )
    return out


def test_the_registry_matches_the_dags() -> None:
    """The registry is only better than a global tuple if it is held to the DAGs.

    Three ways the defect above comes back, one check each: a registered gate
    that is not a task of its DAG (UNVERIFIED forever, the grocery trap), a DAG
    that owns dbt test tasks but declares no gate set (classified against
    another pipeline's layers), and a dbt test task that is neither a gate nor a
    declared non-layer exception (a layer no verdict names).
    """
    lv = load_local("layer_verdict")
    inventory = _dag_task_inventory()

    check("12s the inventory found both dbt DAGs",
          {"grocery_dbt", "support_dbt"} <= set(inventory), str(sorted(inventory)))

    for dag_id, gates in sorted(lv.DAG_GATES.items()):
        found = inventory.get(dag_id)
        if found is None:
            check(f"12t {dag_id} is a DAG the inventory can see", False,
                  f"no dag_id={dag_id!r} literal under {DAGS_DIR}")
            continue
        name, tasks = found
        gate_ids = {task_id for task_id, _ in gates}
        check(f"12t {dag_id}: every registered gate is a task of {name}",
              gate_ids <= tasks,
              f"missing {sorted(gate_ids - tasks)} — a gate that is not a task "
              f"never runs and reads as UNVERIFIED")
        check(f"12u {dag_id}: every dbt test task is a gate or a declared exception",
              tasks <= gate_ids | set(NON_LAYER_TEST_TASKS),
              f"unclassified {sorted(tasks - gate_ids - set(NON_LAYER_TEST_TASKS))}")

    owning = {dag_id for dag_id, (_, tasks) in inventory.items() if tasks}
    check("12v no DAG owns dbt test tasks without declaring its gate set",
          owning <= set(lv.DAG_GATES),
          f"unregistered {sorted(owning - set(lv.DAG_GATES))}")

    check("12w the declared non-layer exceptions still exist somewhere",
          set(NON_LAYER_TEST_TASKS) <= {t for _, tasks in inventory.values()
                                        for t in tasks},
          "an exception that matches no task is a stale exemption")


def main() -> None:
    test_classification()
    test_precedence_and_control()
    test_degradation_is_loud()
    test_states_are_fetched()
    test_alert_body_carries_the_condition()
    test_the_callback_runs_in_a_blocked_orm_child()
    test_callback_path_read()
    test_sdk_reader_shape()
    test_the_gate_set_belongs_to_the_run_dag()
    test_the_registry_matches_the_dags()

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    if CALLBACK_CHILD_FLAG in sys.argv[1:]:
        sys.exit(_callback_child())
    main()