"""
Classify WHY a data-lab DAG run failed
======================================

Why this exists
---------------
``pipeline_alerts.alert_on_failure`` reports that a DAG run failed and stops
there. That is enough to know something is wrong and not enough to act on,
because Airflow reports three materially different situations with the **same**
``reason='task_failure'`` string:

1. **A test ran and said no.** ``dbt_test_marts=failed`` — the mart layer was
   verified and the verdict was negative. That is a data finding.
2. **A layer was never checked.** ``dbt_test_marts=upstream_failed`` because the
   layer it verifies could not be built. The marts were never verified against
   anything. Every downstream reader of the mart schema is now reading an
   unverified table.
3. **Something else failed entirely** — an ingest, a source gate, a webhook.

Measured on CT107 (2026-10-04, this card's probe): of 51 ``grocery_dbt`` runs in
14 days, ``dbt_test_marts`` reached a terminal verdict **50** times (37 pass /
13 fail) and was ``upstream_failed`` once. Case 2 is rare and case 1 is common —
and today an operator cannot tell them apart from the alert text, because case 2
carries no information that case 1 does not.

The specific cost, measured: ``assert_mart_catalogue_is_not_stale`` (t_51d9bdb0)
only fires when a **test task executes**. On CT107 it was ``upstream_failed`` for
a run, so a mart layer carrying a whole previous generation of product ids
(0 of 495 resolving) was never checked, and nothing said so. "A red test that
never executes protects nothing."

How the states are read (and why the obvious way does not work)
--------------------------------------------------------------
The DAG-level callback runs in ``airflow-dag-processor``: the scheduler hands a
``DagCallbackRequest`` to the executor's callback sink, and the dag processor
executes it inside the supervised child it already forks to parse DAG files
(``airflow/dag_processing/processor.py`` — ``_parse_file_entrypoint`` →
``_parse_file`` → ``_execute_callbacks`` → ``_execute_dag_callbacks``). That
child is a ``WatchedSubprocess``, and ``WatchedSubprocess._fork_main`` calls
``airflow.sdk.execution_time.supervisor.block_orm_access()`` before it runs its
target. ``block_orm_access`` deletes ``airflow.settings.Session``, replaces
``configure_orm`` with a raiser and rewrites the SQLAlchemy DSN to
``airflow-db-not-allowed:///``.

So **the metadata DB is unreadable through the ORM in exactly the process that
sends the alert**, while it is perfectly readable from ``docker exec <container>
python3`` (no supervisor, no block). Measured on dev/106 2026-12-05 inside a
real DAG-level callback: the raw query raised ``RuntimeError: Direct database
access via the ORM is not allowed in Airflow 3.0``, ``fetch_states`` therefore
returned ``None``, and every delivered alert said ``state UNKNOWN`` — including
runs whose rows were in ``task_instance`` the whole time.

The sanctioned read is the Task SDK's own: ``ti.get_task_states(dag_id=...,
run_ids=[run_id])`` → ``{run_id: {task_id: state}}``, which is the call
``ExternalTaskSensor`` makes (``airflow/providers/standard/sensors/
external_task.py::_poke_af3``). It is a staticmethod that sends ``GetTaskStates``
over ``SUPERVISOR_COMMS`` to the supervisor, which answers from the Execution
API — no metadata-DB connection, no credential of our own. Inside the callback
the context carries a runtime task instance, and the supervisor comms are open
in that child whether or not it does (``_parse_file_entrypoint`` sets
``SUPERVISOR_COMMS`` before the callback runs), so the read works in both
context shapes Airflow 3.3 can assemble.

The ORM path is kept only as the offline/fallback reader: it is what a
``docker exec … python3`` probe, a unit test with an injected session and a
pre-``block_orm_access`` process use. It is tried only when the SDK read cannot
run.

Which layers a run is judged against (the gate set is per DAG)
--------------------------------------------------------------
A gate is a task that VERIFIES a layer, and which tasks exist is a property of
the DAG that owns them: ``grocery_dbt`` verifies two layers, ``support_dbt``
verifies three (staging, intermediate, marts). So the gate lists are keyed by
``dag_id`` (``DAG_GATES``) and ``classify``/``explain`` pick the entry for the
run's own DAG. A single global tuple cannot describe both: with the support
intermediate gate in a shared tuple, every **grocery** failure would claim
"intermediate UNVERIFIED", because ``grocery_dbt`` has no such task and a gate
that does not exist in the run's DAG never runs (t_4f1e6e8e).

The gate list is resolved here rather than passed in by each DAG because the
callback Airflow stores on the DAG is a bare function
(``pipeline_dag.build_dag`` → ``pipeline_alerts.alert_on_failure``); a
``functools.partial`` carrying per-DAG arguments would have to survive DAG
serialisation. A registry keyed by ``dag_id`` keeps the DAG files plain and is
pinned against them — ``dags/tests/test_layer_verdict.py`` (case 12) fails if a
registered gate is not a task of that DAG, if a DAG with dbt test tasks is
unregistered, or if a DAG's ``dbt_test_*`` task is neither a gate nor a declared
non-layer exception. That guard is the reason this is not "one more global
tuple": the drift it prevents is exactly the defect above.

What this module deliberately does NOT do
-----------------------------------------
* It does not decide whether a run **failed**. That is Airflow's judgement and
  it is not overridden here — this only explains a failure already reported.
* It does not read mart tables or judge staleness. That is what
  ``assert_mart_catalogue_is_not_stale`` and ``ops.source_freshness_history``
  are for. This module reports whether anyone *ran* the check.
* It does not send anything. ``pipeline_alerts.notify`` owns delivery, the
  payload shapes and the secret hygiene; this only produces the words.

Degradation is loud, never optimistic
-------------------------------------
If the states cannot be read, this returns ``verdict='unknown'`` with the reason
named. It must never fall back to "no unverified layer", because that would turn
a broken query into a clean bill of health for the mart schema — the exact
inversion this module exists to prevent. ``'unknown'`` is a distinct verdict
precisely so a caller cannot treat it as 'fine'.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Sequence

# ---------------------------------------------------------------------------
# Which tasks verify which layer, PER DAG.
#
# A gate set belongs to the DAG that owns those tasks, not to this module, so it
# is declared per dag_id (t_4f1e6e8e — the module used to hold ONE tuple, and
# adding support's intermediate gate to it made every grocery failure headline
# "intermediate UNVERIFIED" for a task grocery_dbt does not have).
#
# Each entry: the Airflow task_id that VERIFIES the layer, and the human name of
# the layer it protects. The order is the order the alert body lists them in;
# the verdict does not depend on it.
# ---------------------------------------------------------------------------

GROCERY_GATES: tuple[tuple[str, str], ...] = (
    ("dbt_test_marts", "mart"),
    ("dbt_test_staging", "staging"),
)

# support_dbt runs one test step per layer (staging → intermediate → marts), so
# it has a gate for each. Its intermediate step is why this module stopped
# holding a single tuple.
SUPPORT_GATES: tuple[tuple[str, str], ...] = (
    ("dbt_test_marts", "mart"),
    ("dbt_test_intermediate", "intermediate"),
    ("dbt_test_staging", "staging"),
)

DAG_GATES: dict[str, tuple[tuple[str, str], ...]] = {
    "grocery_dbt": GROCERY_GATES,
    "support_dbt": SUPPORT_GATES,
}

# The stand-in for a DAG that declares no gate set of its own: the ingest,
# freshness, umbrella and ops DAGs own no dbt test task at all. Deliberately the
# grocery pair, which is exactly what every one of those runs was classified
# against before the sets became per-DAG — changing their alert text is not this
# guard's business. A DAG that HAS dbt test tasks must be registered above;
# dags/tests/test_layer_verdict.py case 12 fails otherwise.
DEFAULT_GATES = GROCERY_GATES


def gates_for(dag_id: str | None) -> tuple[tuple[str, str], ...]:
    """The gate set declared for ``dag_id``; the stand-in pair when it has none."""
    return DAG_GATES.get(str(dag_id or ""), DEFAULT_GATES)


# A verification task that ends in one of these actually EXECUTED. 'success'
# means it passed, 'failed' means it ran and the verdict was negative.
_RAN_LIKE = frozenset({"success", "failed"})

# The four verdicts. Every returned verdict is one of these, so a caller can
# handle them exhaustively and there is no implicit "else = fine".
VERDICT_OK = "ok"                      # no gate named here is unverified or failed
VERDICT_UNVERIFIED = "unverified"      # a verification task NEVER RAN
VERDICT_TEST_FAILED = "test_failed"    # a verification task RAN and said no
VERDICT_UNKNOWN = "unknown"            # the states could not be read

_VERDICTS = (VERDICT_OK, VERDICT_UNVERIFIED, VERDICT_TEST_FAILED,
             VERDICT_UNKNOWN)


@dataclass(frozen=True)
class RunVerdict:
    """Why a run failed, or that nothing named here is implicated."""

    verdict: str
    dag_id: str
    run_id: str
    unverified: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()
    unknown: tuple[str, ...] = ()
    states: Mapping[str, str] = field(default_factory=dict)
    # The gate set this run was judged against. Carried on the verdict so
    # lines() labels the layers of THIS DAG — reading a module-level tuple here
    # would relabel another DAG's gates as "other" (or invent layers the run
    # never had), which is the same defect one level down.
    gates: tuple[tuple[str, str], ...] = DEFAULT_GATES

    @property
    def is_problem(self) -> bool:
        return self.verdict != VERDICT_OK

    def headline(self) -> str:
        """One line for the alert body. Never empty, never vague."""
        if self.verdict == VERDICT_UNVERIFIED:
            return (f"{', '.join(self.unverified)} UNVERIFIED — the test task "
                    f"never ran, so this layer was not checked against anything")
        if self.verdict == VERDICT_TEST_FAILED:
            return (f"{', '.join(self.failed)} FAILED its own tests — the check "
                    f"ran and the verdict was negative")
        if self.verdict == VERDICT_UNKNOWN:
            return (f"{', '.join(self.unknown)} state UNKNOWN — the run's task "
                    f"states could not be read, so this is NOT known to be fine")
        return "no layer gate is implicated"

    def lines(self) -> list[str]:
        """Extra body lines: every gate's state, so nothing is silently omitted."""
        gates = dict(self.gates)
        out: list[str] = []
        for task_id, layer in self.gates:
            if task_id in self.states:
                out.append(f"  {layer:12s} {task_id:22s} {self.states[task_id]}")
        for task_id in sorted(set(self.states) - set(gates)):
            out.append(f"  {'other':12s} {task_id:22s} {self.states[task_id]}")
        return out


# ---------------------------------------------------------------------------
# Pure classification — no I/O. This is what the tests pin.
# ---------------------------------------------------------------------------

def classify(states: Mapping[str, str] | None,
             dag_id: str = "(unknown)",
             run_id: str = "(unknown)",
             gates: Sequence[tuple[str, str]] | None = None) -> RunVerdict:
    """Turn one run's ``{task_id: state}`` into a verdict.

    Pure: takes a mapping, returns a verdict, touches nothing. ``gates`` is the
    set for the DAG whose run this is; omitted, it is looked up by ``dag_id``
    (``gates_for``), so a caller that has the context never has to restate it.

    The ordering of the checks is the contract and is deliberate:

    * ``unknown`` outranks everything, because a state map we could not read is
      not evidence of anything.
    * ``test_failed`` outranks ``unverified``. When both hold — one gate ran and
      said no while another never ran — the gate that RAN is the finding, and in
      these DAGs it is also the CAUSE: every layer gate after the first sits
      downstream of it in one chain (``grocery_dbt``:
      ``dbt_test_staging`` → ``run_intermediate`` → ``run_marts`` →
      ``dbt_test_marts``; ``support_dbt`` has one more link), so a red gate
      leaves every later gate ``upstream_failed``. This order used to be the
      other way round, which headlined "mart UNVERIFIED" for a run whose actual
      finding was a red staging or intermediate test — naming the collateral
      layer and hiding the layer that went red (t_4f1e6e8e, measured: a support
      run failing in ``dbt_test_intermediate``). The gates that never ran are
      still reported — ``RunVerdict.unverified`` and ``lines()`` both list them —
      so leading with the failure swallows nothing.

    ``unverified`` therefore still catches exactly the case it exists for
    (t_d5ddfe9f): a gate task that exists in the DAG and never executed while no
    gate produced a verdict at all. That was the CT107 incident: ``run_marts``
    hit its timeout, ``dbt_test_marts`` was ``upstream_failed``, and nothing in
    the alert said the mart layer had never been checked.

    An EMPTY map is classified ``unverified``, not ``ok``. A run with no task
    instances at all — including a ``run_id`` that does not exist — has
    therefore had no layer checked, and saying so is the conservative reading.
    Verified live on CT107: a fabricated run_id returns an empty map and reports
    ``mart, staging UNVERIFIED``. That is deliberately not a distinct verdict:
    the useful property is that a bogus or vanished run can never be reported as
    healthy, and a fifth state would only give an operator another thing to
    interpret when the answer is the same — check the run_id.
    """
    gates = tuple(gates) if gates is not None else gates_for(dag_id)

    def layer_of(task_id: str) -> str:
        for tid, layer in gates:
            if tid == task_id:
                return layer
        return task_id

    # states=None is "we could not read them", which is not the same as an empty
    # map: an empty map means the run genuinely had no tasks.
    if states is None:
        return RunVerdict(verdict=VERDICT_UNKNOWN, dag_id=dag_id, run_id=run_id,
                          unknown=tuple(layer for _, layer in gates),
                          gates=gates)

    states = {str(k): str(v) for k, v in states.items()}

    unverified = tuple(
        layer_of(task_id) for task_id, _ in gates
        if states.get(task_id) not in _RAN_LIKE
    )
    failed = tuple(
        layer_of(task_id) for task_id, _ in gates
        if states.get(task_id) == "failed"
    )

    if failed:
        verdict = VERDICT_TEST_FAILED
    elif unverified:
        verdict = VERDICT_UNVERIFIED
    else:
        verdict = VERDICT_OK

    return RunVerdict(verdict=verdict, dag_id=dag_id, run_id=run_id,
                      unverified=unverified, failed=failed, states=states,
                      gates=gates)


# ---------------------------------------------------------------------------
# Reading the states (the only I/O in this module)
# ---------------------------------------------------------------------------

def _normalise_sdk_states(payload: Any, run_id: str) -> dict[str, str]:
    """``{task_id: state}`` out of ``TaskInstance.get_task_states``'s reply.

    The SDK returns ``{run_id: {task_id: state}}`` and the states may be
    ``TaskInstanceState`` members rather than strings, so both layers are
    normalised here. A reply that does not mention this run is an EMPTY map, not
    ``None``: the read succeeded and the run genuinely has no task instances
    (``classify`` reports that as ``unverified``, which is what it means).
    """
    payload = payload or {}
    run_states = payload.get(run_id) or {}
    return {str(task_id): str(getattr(state, "value", state))
            for task_id, state in run_states.items()}


def _read_via_task_sdk(dag_id: str, run_id: str, ti: Any = None,
                       sdk_reader: Callable[..., Any] | None = None) -> dict[str, str]:
    """Read the run's states through the Task SDK — the only read that works in
    the callback process. Raises if that is not possible here (no supervisor
    comms, no task instance); the caller decides what to do with that.

    Two ways in, because Airflow 3.3 assembles two callback contexts:

    * ``ti.get_task_states(...)`` — the runtime task instance the callback
      context carries when the scheduler supplied one. This is the call
      ``ExternalTaskSensor`` makes.
    * ``RuntimeTaskInstance.get_task_states(...)`` — the same staticmethod,
      reached without a context object. ``_parse_file_entrypoint`` sets
      ``SUPERVISOR_COMMS`` before any callback runs, so this arm works even for
      the three-key literal context.
    """
    reader = sdk_reader or getattr(ti, "get_task_states", None)
    if reader is None:
        from airflow.sdk.execution_time import task_runner  # noqa: PLC0415

        if getattr(task_runner, "SUPERVISOR_COMMS", None) is None:
            raise RuntimeError(
                "no Task SDK supervisor channel in this process, so the run's "
                "task states cannot be read over the Execution API"
            )
        reader = task_runner.RuntimeTaskInstance.get_task_states

    return _normalise_sdk_states(
        reader(dag_id=dag_id, run_ids=[run_id]), run_id
    )


def fetch_states(dag_id: str, run_id: str,
                 session_factory: Callable[[], Any] | None = None,
                 model: Any = None,
                 ti: Any = None,
                 sdk_reader: Callable[..., Any] | None = None) -> dict[str, str] | None:
    """``{task_id: state}`` for one run, or ``None`` if it cannot be read.

    ``None`` means "do not know", and every caller must handle it as
    ``VERDICT_UNKNOWN`` — see the module docstring. An exception is never
    allowed to escape: this runs inside Airflow's callback path, where raising
    replaces the alert with a traceback.

    Reader order, and why it is this order:

    1. ``sdk_reader`` if the caller injected one, else the Task SDK read —
       ``ti.get_task_states`` or its staticmethod twin. This is the only read
       that works where the alert is actually sent: ``block_orm_access()`` has
       already made the metadata DB unreachable through the ORM in the
       dag-processor's callback child (measured: ``RuntimeError: Direct
       database access via the ORM is not allowed in Airflow 3.0``).
    2. Airflow's own ORM session, when the SDK read cannot run at all (a
       ``docker exec … python3`` process, or a test that injects
       ``session_factory``/``model``). Injected arguments mean "use this
       reader": the ORM arm is taken directly so a test is never silently
       answered by a different arm.
    """
    if sdk_reader is not None:
        try:
            return _read_via_task_sdk(dag_id, run_id, ti=ti, sdk_reader=sdk_reader)
        except Exception:  # noqa: BLE001 — unknown, never optimistic
            return None

    if session_factory is None and model is None:
        try:
            return _read_via_task_sdk(dag_id, run_id, ti=ti)
        except Exception:  # noqa: BLE001 — not a callback process; try the ORM
            pass

    if model is None:
        try:
            from airflow.models.taskinstance import TaskInstance  # noqa: PLC0415
        except Exception:  # noqa: BLE001 — not inside an Airflow process
            return None
        model = TaskInstance

    if session_factory is None:
        try:
            from airflow.utils.session import create_session  # noqa: PLC0415
        except Exception:  # noqa: BLE001 — not inside an Airflow process
            return None
        session_factory = create_session

    try:
        with session_factory() as session:
            rows = (
                session.query(model.task_id, model.state)
                .filter(model.dag_id == dag_id,
                        model.run_id == run_id)
                .all()
            )
            return {task_id: str(state) for task_id, state in rows}
    except Exception:  # noqa: BLE001 — unknown, never optimistic
        return None


def explain(context: Mapping[str, Any] | None = None,
            session_factory: Callable[[], Any] | None = None,
            gates: Sequence[tuple[str, str]] | None = None,
            model: Any = None,
            sdk_reader: Callable[..., Any] | None = None) -> RunVerdict:
    """The whole operation: a callback context in, a verdict out.

    Tolerates every degenerate context Airflow can send (a bare dict, a missing
    dag, an unknown dag_id) because a callback must not raise. When the context
    cannot even name a DAG or run, the result is ``unknown`` — never ``ok``.

    The gate set comes from ``dag_id`` (``gates_for``): the alert knows which DAG
    failed and therefore which tasks to look for. ``gates`` stays overridable so
    a test or a probe can classify one map against another DAG's gates.

    ``ti`` is passed down because it is the handle the SDK read needs; on
    Airflow 3.3 both keys name the same runtime task instance, and a context
    without either still works (the SDK read falls back to the supervisor
    channel, the ORM read to its session).
    """
    context = context or {}
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or context.get("dag_id") or ""
    run_id = context.get("run_id") or ""
    ti = context.get("ti") or context.get("task_instance")

    gates = tuple(gates) if gates is not None else gates_for(dag_id)

    if not dag_id or not run_id:
        return RunVerdict(
            verdict=VERDICT_UNKNOWN,
            dag_id=str(dag_id) or "(unknown)",
            run_id=str(run_id) or "(unknown)",
            unknown=tuple(layer for _, layer in gates),
            gates=gates,
        )

    states = fetch_states(dag_id, run_id, session_factory=session_factory,
                          model=model, ti=ti, sdk_reader=sdk_reader)
    return classify(states, dag_id=str(dag_id), run_id=str(run_id), gates=gates)