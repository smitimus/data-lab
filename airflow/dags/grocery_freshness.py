"""
Grocery Source Freshness DAG
============================
Runs `dbt source freshness` on all 32 grocery source tables, reports
the results, and appends them to `ops.source_freshness_history` so the
checks are queryable history rather than rotated log text (t_c033bbf2).
This is a monitoring DAG — it does not ingest or transform data.

Use it to alert when raw source data has gone stale (warn: 24h, error: 48h).

Schedule: every 6 hours (adjust as needed for your operational tempo).

Answering "was this source stale, and for how long?" from the EDW:

    select source_schema, source_table, status, max_loaded_at, age_seconds
      from ops.source_freshness_history
     where source_table = 'products'
     order by snapshotted_at;

Alerting: `build_dag` attaches the webhook `on_failure_callback` to every DAG
(this file previously set `email_on_failure: True` against a stack with no SMTP
at all, so the one DAG that asked to be told was the only one being told
nothing — t_e5a0c41f).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

# Airflow 3.3 deprecates `airflow.utils.trigger_rule.TriggerRule` in favour of
# `airflow.task.trigger_rule.TriggerRule` (verified in the worker container,
# which emits a DeprecatedImportWarning on the old path). Importing the
# supported one keeps this DAG from depending on an alias that will go away.
from airflow.task.trigger_rule import TriggerRule

from pipeline_dag import build_dag

DBT_FRESHNESS = (
    "cd /opt/airflow/dbt/grocery && "
    "dbt source freshness --profiles-dir /opt/airflow/dbt --no-use-colors"
)

# Materialize the results into ops.source_freshness_history (t_c033bbf2).
#
# Run with `trigger_rule='all_done'`, and that is the load-bearing detail. When a
# source IS stale, `dbt source freshness` exits non-zero — the check task fails,
# which is the alerting path working. With the default `all_success` the
# recording task would then be SKIPPED, so the history would record only runs
# where everything was healthy: precisely the periods with no incident to
# investigate. A red DAG that leaves no row is a DAG that cannot answer "how long
# has this source been stale?". all_done records the check either way, and the
# DAG still reports failure through check_source_freshness itself.
RECORD_FRESHNESS = (
    "python /opt/airflow/dags/tools/record_source_freshness.py "
    "--project-dir /opt/airflow/dbt/grocery"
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

    # The history side of the check. `all_done` is the point — see RECORD_FRESHNESS.
    record_freshness = BashOperator(
        task_id="record_source_freshness",
        bash_command=RECORD_FRESHNESS,
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=5),
    )

    check_freshness >> record_freshness
