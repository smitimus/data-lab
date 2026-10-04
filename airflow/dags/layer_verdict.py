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

Why it reads the metadata DB itself
-----------------------------------
Airflow 3.3's DAG-level callback context is built at
``airflow/models/dagrun.py::execute_dag_callbacks`` as a literal::

    context = {"dag": dag, "run_id": self.run_id}
    context["reason"] = reason

**There is no ``task_instance`` in it.** So the states that distinguish case 1
from case 2 are not in the callback's hands; this module fetches them. It uses
Airflow's own session (``airflow.utils.session.create_session``) when running
inside an Airflow process, so there is no second connection string to own, no
credential to duplicate, and no read that could disagree with the run being
reported.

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
# The layer gates this module knows how to reason about.
#
# Kept as data rather than hardcoded logic, so a new dbt layer gate is added
# here and nowhere else. Each entry: the Airflow task_id that VERIFIES the
# layer, and the human name of the layer it protects.
# ---------------------------------------------------------------------------

LAYER_GATES: tuple[tuple[str, str], ...] = (
    ("dbt_test_marts", "mart"),
    ("dbt_test_staging", "staging"),
)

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
        gates = {tid: layer for tid, layer in LAYER_GATES}
        out: list[str] = []
        for task_id, layer in LAYER_GATES:
            if task_id in self.states:
                out.append(f"  {layer:8s} {task_id:22s} {self.states[task_id]}")
        for task_id in sorted(set(self.states) - set(gates)):
            out.append(f"  {'other':8s} {task_id:22s} {self.states[task_id]}")
        return out


# ---------------------------------------------------------------------------
# Pure classification — no I/O. This is what the tests pin.
# ---------------------------------------------------------------------------

def classify(states: Mapping[str, str] | None,
             dag_id: str = "(unknown)",
             run_id: str = "(unknown)",
             gates: Sequence[tuple[str, str]] | None = None) -> RunVerdict:
    """Turn one run's ``{task_id: state}`` into a verdict.

    Pure: takes a mapping, returns a verdict, touches nothing. The ordering of
    the checks is the contract and is deliberate:

    * ``unknown`` outranks everything, because a state map we could not read is
      not evidence of anything.
    * ``unverified`` outranks ``test_failed``. When both hold — one gate ran and
      said no while another never ran — the layer nobody checked is the more
      dangerous of the two, because there is no verdict at all to act on. The
      failed gate still appears in ``RunVerdict.failed`` and in ``lines()``, so
      leading with the first does not swallow the second.

    An EMPTY map is classified ``unverified``, not ``ok``. A run with no task
    instances at all — including a ``run_id`` that does not exist — has
    therefore had no layer checked, and saying so is the conservative reading.
    Verified live on CT107: a fabricated run_id returns an empty map and reports
    ``mart, staging UNVERIFIED``. That is deliberately not a distinct verdict:
    the useful property is that a bogus or vanished run can never be reported as
    healthy, and a fifth state would only give an operator another thing to
    interpret when the answer is the same — check the run_id.
    """
    gates = tuple(gates) if gates is not None else LAYER_GATES

    def layer_of(task_id: str) -> str:
        for tid, layer in gates:
            if tid == task_id:
                return layer
        return task_id

    # states=None is "we could not read them", which is not the same as an empty
    # map: an empty map means the run genuinely had no tasks.
    if states is None:
        return RunVerdict(verdict=VERDICT_UNKNOWN, dag_id=dag_id, run_id=run_id,
                          unknown=tuple(layer for _, layer in gates))

    states = {str(k): str(v) for k, v in states.items()}

    unverified = tuple(
        layer_of(task_id) for task_id, _ in gates
        if states.get(task_id) not in _RAN_LIKE
    )
    failed = tuple(
        layer_of(task_id) for task_id, _ in gates
        if states.get(task_id) == "failed"
    )

    if unverified:
        verdict = VERDICT_UNVERIFIED
    elif failed:
        verdict = VERDICT_TEST_FAILED
    else:
        verdict = VERDICT_OK

    return RunVerdict(verdict=verdict, dag_id=dag_id, run_id=run_id,
                      unverified=unverified, failed=failed, states=states)


# ---------------------------------------------------------------------------
# Reading the states (the only I/O in this module)
# ---------------------------------------------------------------------------

def fetch_states(dag_id: str, run_id: str,
                 session_factory: Callable[[], Any] | None = None,
                 model: Any = None) -> dict[str, str] | None:
    """``{task_id: state}`` for one run, or ``None`` if it cannot be read.

    ``None`` means "do not know", and every caller must handle it as
    ``VERDICT_UNKNOWN`` — see the module docstring. An exception is never
    allowed to escape: this runs inside Airflow's callback path, where raising
    replaces the alert with a traceback.

    Uses Airflow's own session when available (correct connection, no duplicated
    credential), and accepts injected ``session_factory`` / ``model`` so the
    query and its failure path can be exercised hermetically without an Airflow
    install or a database. Both default to the real thing; neither is a test
    hook that changes behaviour in production.
    """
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
            model: Any = None) -> RunVerdict:
    """The whole operation: a callback context in, a verdict out.

    Tolerates every degenerate context Airflow can send (a bare dict, a missing
    dag, an unknown dag_id) because a callback must not raise. When the context
    cannot even name a DAG or run, the result is ``unknown`` — never ``ok``.
    """
    context = context or {}
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or context.get("dag_id") or ""
    run_id = context.get("run_id") or ""

    if not dag_id or not run_id:
        return RunVerdict(
            verdict=VERDICT_UNKNOWN,
            dag_id=str(dag_id) or "(unknown)",
            run_id=str(run_id) or "(unknown)",
            unknown=tuple(layer for _, layer in (gates or LAYER_GATES)),
        )

    states = fetch_states(dag_id, run_id, session_factory=session_factory,
                          model=model)
    return classify(states, dag_id=str(dag_id), run_id=str(run_id), gates=gates)