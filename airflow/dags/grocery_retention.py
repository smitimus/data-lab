"""
Grocery Retention DAG
=====================
Delete-by-date retention for the grocery EDW's raw layer, and (dry-run only) a
report of the same window on the verisim source DB.

Why a DAG and not `dbt --full-refresh` (t_bfeb43d3): full-refresh re-materialises
the *current* window of what raw already holds — it never removes a row. Nothing
on either slot deleted anything, so every day the generator ever produced was
kept in raw and again in the intermediates, forever: 15 GB of EDW on dev/106
against 8 GB free, 97 % of it raw + intermediate. This DAG is the thing that
actually deletes. The policy it implements — which layer keeps how long, and why
intermediate/mart need no task of their own — is `docs/RETENTION.md`.

    plan    --dry-run, always: what the window selects, per relation
    apply   deletes it, one transaction per relation, audit rows in
            ops.retention_runs
    verify  asserts nothing older than the cutoff survives, and fails the DAG
            if anything does

The window is an Airflow **Variable**, not a constant in this file, because it is
an operational decision that differs per slot:

    airflow variables set grocery_retention_raw_days 30

Answering "what did retention take, and when?" from the EDW:

    select recorded_at, run_id, relation, window_days, rows_planned, rows_deleted
      from ops.retention_runs
     order by recorded_at desc;

The verisim source DB is deliberately NOT part of this schedule. Its tables are
written by the generator's own backfill, which can re-create a window a delete
removed, so its retention has to be agreed with the generator first: the tool
supports `--target source` as a DRY RUN (report only), and `--apply --target
source` refuses without `--allow-source-delete`. docs/RETENTION.md records that
decision and what would have to change to enable it.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from pipeline_dag import build_dag

# `{{ var.value.get(...) }}` rather than a required Variable: an unset Variable on
# a freshly provisioned slot must fall back to the documented policy default, not
# fail the DAG on its first tick.
WINDOW_DAYS = "{{ var.value.get('grocery_retention_raw_days', 30) }}"

TOOL = "python /opt/airflow/dags/tools/apply_retention.py"
PROFILES = "--profiles-dir /opt/airflow/dbt"
REPORT_DIR = "/opt/airflow/data"

PLAN = (f"{TOOL} {PROFILES} --dry-run --json {REPORT_DIR}/retention-plan.json "
        f"--days {WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
APPLY = (f"{TOOL} {PROFILES} --apply --json {REPORT_DIR}/retention-apply.json "
         f"--days {WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
VERIFY = (f"{TOOL} {PROFILES} --verify --json {REPORT_DIR}/retention-verify.json "
          f"--days {WINDOW_DAYS}")

# The source-DB half, read-only by construction (no --apply), sharing the window so
# the two numbers are comparable when someone decides whether to enable it.
SOURCE_DRY = (f"{TOOL} {PROFILES} --target source --dry-run "
              f"--days {WINDOW_DAYS} || true")

default_args = {"execution_timeout": timedelta(minutes=30)}

with build_dag(
    dag_id="grocery_retention",
    description="Delete-by-date retention on the raw layer (docs/RETENTION.md)",
    default_args=default_args,
    start_date=datetime(2026, 11, 15),
    schedule="0 5 * * *",          # 05:00 UTC = 00:00 ET; after the 00:00 UTC
                                    # pipeline run and clear of the 06:00 one
                                    # (cron is UTC here — DEFAULT_TIMEZONE is unset)
    catchup=False,
    max_active_runs=1,
    tags=["grocery", "maintenance", "retention"],
) as dag:

    plan = BashOperator(task_id="plan", bash_command=PLAN,
                        execution_timeout=timedelta(minutes=15))

    apply_raw = BashOperator(task_id="apply_raw_retention", bash_command=APPLY,
                             execution_timeout=timedelta(minutes=60))

    verify = BashOperator(task_id="verify", bash_command=VERIFY,
                          execution_timeout=timedelta(minutes=30))

    # Report-only; `|| true` because a slot without VERISIM_SOURCE_DSN is a
    # documented gap, not a retention failure, and must not paint the DAG red for
    # a window nobody has agreed to enforce yet.
    source_report = BashOperator(task_id="report_source_window",
                                 bash_command=SOURCE_DRY,
                                 execution_timeout=timedelta(minutes=15))

    plan >> apply_raw >> verify
    plan >> source_report
