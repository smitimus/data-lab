"""
Grocery Retention DAG
=====================
Delete-by-date retention for the grocery EDW's raw layer, and for the verisim
source DB that feeds it.

Why a DAG and not `dbt --full-refresh` (t_bfeb43d3): full-refresh re-materialises
the *current* window of what raw already holds — it never removes a row. Nothing
on either slot deleted anything, so every day the generator ever produced was
kept in raw and again in the intermediates, forever: 15 GB of EDW on dev/106
against 8 GB free, 97 % of it raw + intermediate. This DAG is the thing that
actually deletes. The policy it implements — which layer keeps how long, and why
intermediate/mart need no task of their own — is `docs/RETENTION.md`.

Both halves run every night, EDW first:

    EDW      plan (dry run) → apply_raw → prune_orphans → verify
    SOURCE   report (dry run) → apply_source → verify_source

The window is an Airflow **Variable**, not a constant in this file, because it is
an operational decision that differs per slot:

    airflow variables set grocery_retention_raw_days 32        # EDW
    airflow variables set grocery_retention_source_days 31     # source DB

…and the EDW's must stay ABOVE the source's (32 vs 31 today, enforced by the tool:
`--apply`/`--verify` refuse a window below `min_source_retention_days + 1`). The
ingest can re-read anything the source still holds, so a tighter EDW window leaves
a permanent band in which a child the source can still serve is older than the EDW
cutoff while its parent is not — and the parent is never re-read (t_dcc91646).

Answering "what did retention take, and when?" — the two halves audit into two
databases, because a run writes to the DB it deleted from:

    -- EDW (postgres container): what the raw layer dropped
    select recorded_at, run_id, relation, window_days, rows_planned, rows_deleted
      from ops.retention_runs where target = 'edw'
     order by recorded_at desc;

    -- source (verisim-grocery container): what the origin dropped
    select recorded_at, run_id, relation, window_days, rows_planned, rows_deleted
      from ops.retention_runs where target = 'source'
     order by recorded_at desc;

Rows with `window_days = 0` are orphan prunes (see `prune_orphans` below), not
window deletes.

The source half is safe to schedule because the generator BOUNDS ITSELF (verisim
t_6bd8199e): it never backfills a day older than `today - backfill_window_days`,
and it publishes that bound — plus the ordering rule derived from it — in the
source DB's `control.generator_contract`. `apply_retention.py --target source`
reads `min_source_retention_days` (= window + 1) and REFUSES a smaller window
(fail-closed when the contract is unreadable), so this DAG cannot schedule a
delete the next backfill would undo. The two variables are deliberately separate —
they encode opposite orderings, and neither is derivable from the other: the EDW
must keep MORE than the source (t_dcc91646), and the source must not go below its
generator's published minimum (t_6bd8199e).

Why the EDW half goes FIRST: the EDW window (32) is the tighter one, so anything
the source half removes (older than 31 days) the EDW half has already dropped —
the origin is never the only copy of a row that something downstream might still
read. The two windows are also ORDERED the other way for a different reason: the
ingest can re-read what the source still holds, so the EDW must keep MORE than the
source does or the band between them re-creates children whose parents it deleted
(t_dcc91646).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from pipeline_dag import build_dag

# `{{ var.value.get(...) }}` rather than a required Variable: an unset Variable on
# a freshly provisioned slot must fall back to the documented policy default, not
# fail the DAG on its first tick.
WINDOW_DAYS = "{{ var.value.get('grocery_retention_raw_days', 32) }}"
# The generator's contract minimum today (`min_source_retention_days` = 30 + 1).
# A slot that widens `generator.backfill_window_days` must widen this too; if it
# does not, the tool refuses with both numbers instead of racing the backfill.
SOURCE_WINDOW_DAYS = "{{ var.value.get('grocery_retention_source_days', 31) }}"

TOOL = "python /opt/airflow/dags/tools/apply_retention.py"
PROFILES = "--profiles-dir /opt/airflow/dbt"
REPORT_DIR = "/opt/airflow/data"

PLAN = (f"{TOOL} {PROFILES} --dry-run --json {REPORT_DIR}/retention-plan.json "
        f"--days {WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
APPLY = (f"{TOOL} {PROFILES} --apply --json {REPORT_DIR}/retention-apply.json "
         f"--days {WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
VERIFY = (f"{TOOL} {PROFILES} --verify --json {REPORT_DIR}/retention-verify.json "
          f"--days {WINDOW_DAYS}")

# The repair for rows the pre-guard runs orphaned (10,561 measured on test/107,
# t_dcc91646). Deliberately unconditional and scheduled: after `apply_raw_graph` a
# parent is held while a child lives and the ingest floors its windows at this
# window's cutoff, so a NON-ZERO prune count from here on is a load defect — which
# is why the task says so on stderr rather than reporting a tidy number.
PRUNE = (f"{TOOL} {PROFILES} --prune-orphans --apply "
         f"--json {REPORT_DIR}/retention-orphans.json --run-id '{{{{ run_id }}}}'")

# The source half. `--allow-source-delete` is the tool's second switch on purpose
# (the first is the contract read): a scheduled delete of somebody else's database
# should not be enableable by a typo in a window variable, and this command line
# is the place a reader can see that it is.
SOURCE_REPORT = (f"{TOOL} {PROFILES} --target source --dry-run "
                 f"--json {REPORT_DIR}/retention-source-plan.json "
                 f"--days {SOURCE_WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
SOURCE_APPLY = (f"{TOOL} {PROFILES} --target source --apply --allow-source-delete "
                f"--json {REPORT_DIR}/retention-source-apply.json "
                f"--days {SOURCE_WINDOW_DAYS} --run-id '{{{{ run_id }}}}'")
SOURCE_VERIFY = (f"{TOOL} {PROFILES} --target source --verify "
                 f"--json {REPORT_DIR}/retention-source-verify.json "
                 f"--days {SOURCE_WINDOW_DAYS}")

default_args = {"execution_timeout": timedelta(minutes=30)}

with build_dag(
    dag_id="grocery_retention",
    description="Delete-by-date retention on the raw layer and the verisim source (docs/RETENTION.md)",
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

    # After the window delete, before the verify: what is left dangling cannot be
    # created by this policy any more (a parent with a living child is HELD, and
    # the ingest floors its reads at the same cutoff), so the only orphans here are
    # the ones the pre-guard runs left behind.
    prune = BashOperator(task_id="prune_orphans", bash_command=PRUNE,
                         execution_timeout=timedelta(minutes=30))

    verify = BashOperator(task_id="verify", bash_command=VERIFY,
                          execution_timeout=timedelta(minutes=30))

    # No failure-swallowing guard any more: the connection is built from the
    # `VERISIM_DB_*` variables the ingest already uses, so "cannot reach the
    # source" is a real failure here rather than a documented gap. Swallowing it
    # is exactly how this task reported nothing for as long as it existed
    # (t_6159aa95).
    source_report = BashOperator(task_id="report_source_window",
                                 bash_command=SOURCE_REPORT,
                                 execution_timeout=timedelta(minutes=15))

    source_apply = BashOperator(task_id="apply_source_retention",
                                bash_command=SOURCE_APPLY,
                                execution_timeout=timedelta(minutes=60))

    source_verify = BashOperator(task_id="verify_source",
                                 bash_command=SOURCE_VERIFY,
                                 execution_timeout=timedelta(minutes=30))

    # The EDW chain is a prerequisite of the source chain: once the EDW has
    # dropped a day, the origin holds the only copy of it, so the EDW must have
    # (a) deleted and (b) verified clean before the source loses anything.
    plan >> apply_raw >> prune >> verify >> source_report >> source_apply >> source_verify
