"""
pipeline_dag.py — the one place a data-lab DAG is built
======================================================

Every DAG in this deployment is constructed here, so four things are true of
all of them by construction rather than by remembering:

1. **Failure alerting.** ``on_failure_callback`` is ``pipeline_alerts``'s
   ``alert_on_failure``, so a dead pipeline notifies a webhook instead of
   waiting to be noticed (t_e5a0c41f). Before this, ``grocery_freshness``
   asked for ``email_on_failure: True`` against a stack with no SMTP at all,
   and the other DAGs set it ``False`` — so nothing was reported anywhere.
2. **Retries are bounded and identical.** ``retries``/``retry_delay`` live
   here; a DAG that forgets them gets the house default rather than Airflow's.
3. **No catchup storms.** ``catchup`` defaults to ``False`` (this stack's DAGs
   are interval-triggered, not historical) but a DAG may still opt in.
4. **One writer per DAG run.** ``max_active_runs=1`` by default, because both
   raw-layer DAGs (``grocery_ingest_api``, ``grocery_dbt``) truncate or rebuild
   state that a second concurrent run would destroy (t_657cebc3).

Shape
-----
``build_dag`` returns the ``DAG`` object. Call sites keep the context-manager
form they already use::

    from pipeline_dag import build_dag

    with build_dag("grocery_freshness", description=...) as dag:
        ...

``DAG.__enter__`` returns ``self``, so ``with build_dag(...) as dag`` and
``dag = build_dag(...)`` are the same thing — the factory is a drop-in for the
``with DAG(...)`` it replaces, not a new idiom to learn.

What it deliberately does NOT do
--------------------------------
* It does not decide *whether* a DAG alerts. Alerting is not optional here;
  a host that wants silence unsets ``DATA_LAB_ALERT_WEBHOOK_URL`` and
  ``pipeline_alerts`` logs one ERROR explaining that the failure went
  unreported. A silent opt-out would restore the invisibility this exists to
  remove.
* It does not set ``email_on_*``. The stack has no SMTP, and a flag that reads
  like "someone was told" while telling nobody is worse than no flag. The
  email keys are left in each DAG's ``default_args`` untouched for the
  provisioning docs that reference them, but they are inert.

Import note: ``dags/`` is on ``sys.path`` for the DagBag, so DAG files import
this by bare module name (like ``grocery_complete_pipeline`` already imports
``verisim_readiness``). The tests load it by path instead.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Mapping

from airflow import DAG

import pipeline_alerts

# House defaults. Anything a DAG passes explicitly wins; anything it omits
# comes from here.
HOUSE_DEFAULTS: dict[str, Any] = {
    "owner": "airflow",
    "depends_on_past": False,
    # Inert: the stack configures no SMTP (t_e5a0c41f). Kept False so nobody
    # re-introduces the "email_on_failure: True against no SMTP" state, which
    # looked like alerting and was not.
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def build_dag(
    dag_id: str,
    *,
    description: str = "",
    default_args: Mapping[str, Any] | None = None,
    start_date: datetime | None = None,
    schedule: Any = None,
    catchup: bool = False,
    max_active_runs: int = 1,
    doc_md: str | None = None,
    **kwargs: Any,
) -> DAG:
    """Build a DAG with the house alerting/retry/serialisation rules applied.

    ``default_args`` is *merged* with the house defaults (caller wins), so a
    DAG that only wants ``retries=0`` says so and inherits the rest. A key the
    caller sets to ``None`` is kept as ``None`` rather than dropped — that is
    how a DAG asks for "no retries", and silently restoring the house value
    would be a surprise.
    """
    merged: dict[str, Any] = {**HOUSE_DEFAULTS, **(default_args or {})}

    # Alerting is wired to the DAG, not to every task. A task-level callback
    # would fire once per retry attempt, and a task that recovers on attempt 2
    # is not an incident — it would page on every flaky ingest. The DAG-level
    # callback fires once, after retries are exhausted, which is the thing an
    # operator has to act on.
    params: dict[str, Any] = {
        "dag_id": dag_id,
        "description": description,
        "default_args": merged,
        "start_date": start_date,
        "schedule": schedule,
        "catchup": catchup,
        "max_active_runs": max_active_runs,
        "on_failure_callback": pipeline_alerts.alert_on_failure,
        "doc_md": doc_md,
    }
    params.update(kwargs)

    return DAG(**params)
