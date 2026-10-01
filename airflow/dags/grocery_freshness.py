"""
Grocery Source Freshness DAG
============================
Runs `dbt source freshness` on all 32 grocery source tables and reports
the results. This is a monitoring DAG — it does not ingest or transform data.

Use it to alert when raw source data has gone stale (warn: 24h, error: 48h).

Schedule: every 6 hours (adjust as needed for your operational tempo).

Alerting: `build_dag` attaches the webhook `on_failure_callback` to every DAG
(this file previously set `email_on_failure: True` against a stack with no SMTP
at all, so the one DAG that asked to be told was the only one being told
nothing — t_e5a0c41f).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from pipeline_dag import build_dag

DBT_FRESHNESS = (
    "cd /opt/airflow/dbt/grocery && "
    "dbt source freshness --profiles-dir /opt/airflow/dbt --no-use-colors"
)

# `retries: 1` is the house default (pipeline_dag.HOUSE_DEFAULTS). Kept out of
# this file on purpose: a stale-source check that retries once five minutes
# later is a fresh check, and the failure that matters — the source is dead —
# is reported by the DAG-level callback after the retry is exhausted.
default_args = {}

with build_dag(
    dag_id="grocery_freshness",
    description="Monitor dbt source freshness for all 32 grocery raw tables",
    default_args=default_args,
    start_date=datetime(2026, 6, 29),
    schedule="0 */6 * * *",        # every 6 hours
    catchup=False,
    max_active_runs=1,
    tags=["grocery", "monitoring", "freshness"],
) as dag:

    check_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=DBT_FRESHNESS,
        execution_timeout=timedelta(minutes=5),
    )

    check_freshness
