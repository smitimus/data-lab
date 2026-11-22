"""
Grocery Semantic Serve DAG
==========================
Materialises the MetricFlow metrics this deployment serves into the `semantic`
Postgres schema (see `semantic_serve.py` for the spec list, the compile and the
atomic replace).

Schedule: None — the umbrella `grocery_complete_pipeline` triggers it as its
`serve` task, **after** `transform`. Both halves of that ordering are
load-bearing:

  * the specs read `mart.*`, so the marts must have been rebuilt this run;
  * MetricFlow resolves metrics from the dbt project's `target/manifest.json`,
    which is written by the dbt invocation itself. A serve that ran first would
    compile last run's semantics and report success — a stale manifest serves
    stale metrics with no error at all (t_8ce57e40's own trap list).

It is one task on purpose: `semantic_serve.py` already walks its specs
deterministically and replaces each table atomically, so splitting per table
would buy parallelism at the cost of N dbt-manifest reads and N psycopg2
connections for a job that takes seconds.

Failure here leaves the `semantic` tables as they were (each table's replace is
transactional) and fails the umbrella run, which is the correct signal: a stale
served metric is a wrong dashboard, and silence is the one outcome this must not
produce.

MUST BE ARMED — a paused DAG does not run its triggered DagRuns. Measured on
CT107 2026-11-22: with `is_paused=t`, a triggered run sat `queued` for 40 s and
would have held the parent's `serve` task in `wait_for_completion` until its
20-minute `execution_timeout`; `airflow dags unpause` then carried the same run to
`success` ("24 spec(s); 136 row(s)"). This is the same shape `airflow/README.md`
already records for a paused `grocery_ingest_api` ("pausing a child is the wrong
lever"). It is armed by infra `app-layer.sh` step 8 (card t_0a732573) and by
`e2e-testing/full-cycle.sh` after a reseed; nothing in this repo can arm it on a
slot.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from pipeline_dag import build_dag

# Absolute paths, not a `cd`: the worker mounts the dags dir at /opt/airflow/dags
# and the dbt project at /opt/airflow/dbt/grocery (the same paths every other
# DAG and tool here uses).
SERVE_METRICS = (
    "python /opt/airflow/dags/semantic_serve.py "
    "--project /opt/airflow/dbt/grocery "
    "--profiles-dir /opt/airflow/dbt"
)

with build_dag(
    dag_id="grocery_semantic_serve",
    description="Materialise the served MetricFlow metrics into the `semantic` schema",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["grocery", "semantics"],
) as dag:

    task = BashOperator(
        task_id="serve_metrics",
        bash_command=SERVE_METRICS,
        # 24 compiler invocations plus 24 CTAS on a warm slot is seconds; the
        # timeout is sized for a cold EDW and a first-time schema create.
        execution_timeout=timedelta(minutes=15),
        doc_md=(
            "Runs `semantic_serve.py` against the project dbt just built. Each "
            "spec is compiled with `mf query --explain` and installed as "
            "`semantic.<table>` by a transactional stage→rename, so a failure "
            "leaves the previous table intact. Referenced by "
            "`grocery_complete_pipeline`'s `serve` task, which waits for this "
            "run; the guard test `tests/test_semantic_serve_spec.py` checks the "
            "spec list against the semantic YAMLs without a warehouse."
        ),
    )
