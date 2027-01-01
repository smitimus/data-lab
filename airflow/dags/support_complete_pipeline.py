"""
Support Complete Pipeline DAG
=============================
The support industry's umbrella: the thing that schedules the support chain.
Before this DAG, `support_ingest_api` and `support_dbt` were both `schedule=None`
and were armed by provisioning but triggered only by hand — so `raw_support.*`
and the `mart_support_*` relations existed only from a manual run and went
stale the moment the source kept writing (measured on prod/109, 2026-12-19,
t_f7698f0e: 0 support runs in six days of a live `verisim-support`, ~150
ticket_comments/min, marts stale from the first manual run onward).

Shape — the same contract `grocery_complete_pipeline` implements for grocery
--------------------------------------------------------------------------
  0. wait_for_verisim_support_readiness — gate on the source being ready
     (verisim_support_readiness.py: the support source must answer `/health`,
     report `mode: realtime` with its backfill complete, and serve every one of
     the 14 routes `support_ingest_api.TABLE_CONFIGS` loads)
  1. ingest    — trigger `support_ingest_api`, wait for completion
  2. transform — trigger `support_dbt`, wait for completion
  3. seed_support_dashboard — run `create_support_ops_dashboard.py` (from the
     read-only `${CONF}/superset` mount) AFTER the marts exist

Why the dashboard seed is the chain's last task (t_e6470d88)
-----------------------------------------------------------
`superset-setup` is a one-shot container that runs at stack start, BEFORE this
chain's first run. On a fresh slot the `mart_support_*` relations do not
exist yet, so `create_support_ops_dashboard.py` legitimately DEFERs there, and
nothing re-ran the seed once this umbrella materialised the marts — a freshly
provisioned slot had the support marts and no `Contact Center Operations`
dashboard (measured on prod/109, 2026-12-19). Rather than a one-shot restart
policy (`restart: "on-failure"` loops forever — t_f1012e61 — and `"no"` never
re-runs) or a second manual step, the chain seeds its own dashboard once its
transform has succeeded. It is idempotent (chart rows are repaired in place,
the dashboard PUT by slug), so every daily run also keeps the dashboard in
step with the seed code on the slot. `--require-dashboard` makes a DEFER or a
failed dashboard create FAIL this task: after `transform` both are defects, not
the honest no-op they are at stack start.

The seed runs from the airflow worker, which holds `SUPERSET_ADMIN_PASSWORD`
and reaches `http://superset:8088` the same way `exec_report_s3_export` does;
its script and helper modules are mounted read-only at
`/opt/airflow/superset` from `${CONF}/superset` (`airflow/compose.yaml`) — the
same bytes the `superset-setup` container executes.

Both children stay `schedule=None`: this DAG is their ONLY trigger path, so a
second schedule on either would double-run the same load. They must stay
UNPAUSED (`ARMED_DAGS`): a paused DAG does not execute a triggered DagRun, and
`wait_for_completion=True` would block until the task's `execution_timeout` and
then fail this run (the paused-child failure in airflow/README.md).

Schedule: daily at 04:00 UTC (`0 4 * * *`). In America/New_York that is 23:00 ET
in EST (UTC-5) and 00:00 ET the next day in EDT (UTC-4) — the EST-only
"23:00 America/New_York" parenthetical this line used to carry was wrong from
March to November (EDT, UTC-4) and right from November to March (EST, UTC-5)
(EST/EDT correction t_c5eac2a1). Measured on test/107 in EST,
2027-01-01: `next_dagrun_logical_date` `2027-01-02 04:00:00+00:00`, and
`scheduled__2027-01-01T04:00:00+00:00` has logical_date `2026-12-31 23:00:00-05`.
The cron is evaluated in UTC even though global.env sets TZ=America/New_York —
read `airflow/README.md` » "The 6-hourly cadence" before changing it.

Why DAILY and not the grocery chain's 6-hourly cadence (t_f0d87e47)
-------------------------------------------------------------------
* Eight of the 14 support tables are `full` reloads — including the two biggest,
  `support.ticket_comments` and `support.ticket_actions` (measured prod/109
  2026-12-19: 1,325,221 and 1,303,700 rows; the two relations are re-read whole
  every run because neither route projects an insert clock). Six-hourly would
  multiply that full-mirror read and the EDW table churn by four for no chart
  that could see it.
* Every DATED `mart_support_*` relation is daily-grained (ticket_date /
  offered_date / contact_date / interaction_date), and the two dateless
  snapshots (`mart_support_category_mix`, `mart_support_customer_value`, added
  by t_474c3b27) are whole-history aggregates, so an intraday refresh moves no
  number a dashboard plots.
* Measured cost of one whole chain on that population: `support_ingest_api` 7.0
  minutes, `support_dbt` 0.8 minutes (prod/109, manual runs `18:05:36Z` and
  `18:14:45Z`).

04:00 UTC sits clear of every other scheduled DAG: grocery's 6-hourly ticks
(00/06/12/18 UTC), `airflow_metadata_maintenance` (03:45), `grocery_retention`
(05:00), `grocery_freshness` (00:30/06:30/12:30/18:30 UTC — half an hour off the
pipeline tick since t_5cbddf8b) and `exec_report_s3_export` (06:00).

Backfill window (same contract as grocery's umbrella, see that DAG's comment)
-----------------------------------------------------------------------------
Triggering THIS DAG with both bounds reloads a date range through the chain:

    docker exec airflow-apiserver airflow dags trigger support_complete_pipeline \\
      --conf '{"start_dt": "2026-12-01T00:00:00-05:00", "end_dt": "2026-12-07T23:59:59-05:00"}'

`support_ingest_api` takes its window from `dag_run.conf`'s `start_dt`/`end_dt`
(params declared on that DAG; a full table reads a slice of business time, an
incremental table replaces its watermark window). The template below forwards
the pair and renders `{}` when no window was given — NOT a dict, and never
`{"start_dt": "None"}`; the reasoning, the measurements and the Airflow 3.3
`StrictUndefined` trap are documented once on
`grocery_complete_pipeline.BACKFILL_CONF_TEMPLATE` and apply here verbatim.
Both bounds or neither: a half-specified window is a visible no-op
(`{}`), never a silently half-applied one.

ARMED_DAGS — a cross-repo contract (t_f0d87e47)
-----------------------------------------------
This DAG is armed on EVERY provisioned slot, which makes its dag_id part of the
`ARMED_DAGS` list in three places that must move together:
  * `infra/scripts/app-layer.sh`  (step 8 arms it; step 9's `provisioned` claim
    reads it back — infra's list went 11 -> 12 for this DAG)
  * `e2e-testing/full-cycle.sh`   (`ARMED_DAGS` and phase 9's `ARM_ONLY_DAGS`;
    `ARM_NO_SCHEDULE_DAGS` stays the `schedule=None` pair, derived from the DAG
    sources both ways)
  * `e2e-testing/test-armed-dags.sh` (`EXPECTED_ARMED`, the recorded contract)
A rename here without those three edits leaves a provisioned slot with this DAG
paused — the support chain then runs only by hand again, which is the defect
this DAG exists to fix.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.python import PythonSensor

from pipeline_dag import build_dag
from verisim_support_readiness import (
    POKE_INTERVAL_S,
    READINESS_TIMEOUT_MIN,
    is_ready,
)

# The seed script the worker runs from its read-only `${CONF}/superset` mount
# (`airflow/compose.yaml`). `--require-dashboard` turns a DEFER or a failed
# dashboard create into a failed task — after `transform` both are defects.
SEED_SCRIPT = "/opt/airflow/superset/create_support_ops_dashboard.py"
SEED_SUPERSET_URL = "http://superset:8088"

# `retries: 0` stays: the umbrella's children are the DAGs that retry themselves
# (`support_ingest_api` has `retries: 1`), and a second attempt here would
# re-trigger a whole chain. Alerting comes from `build_dag`.
default_args = {"retries": 0}

# Same shape and same reasoning as grocery_complete_pipeline.BACKFILL_CONF_TEMPLATE
# (read that comment before editing this one):
#   * `conf` is a template field rendered per run and must render to `{}` — falsy
#     and JSON-parseable — when the parent was NOT given a window, because
#     TriggerDagRunOperator skips json.loads on a falsy value and raises on a
#     truthy unparseable one;
#   * `.get()` not attribute access: StrictUndefined raises on `dag_run.conf.x`
#     for a scheduled run, whose stored conf is `{}`;
#   * both bounds or neither, matching `ingest_table`'s
#     `if params_conf.get("start_dt") and params_conf.get("end_dt")`.
BACKFILL_CONF_TEMPLATE = (
    "{% if dag_run.conf and dag_run.conf.get('start_dt') and dag_run.conf.get('end_dt') %}"
    '{"start_dt": "{{ dag_run.conf.get("start_dt") }}", '
    '"end_dt": "{{ dag_run.conf.get("end_dt") }}"}'
    "{% else %}{}{% endif %}"
)

with build_dag(
    dag_id="support_complete_pipeline",
    description=(
        "Full support pipeline: source readiness → API ingest → dbt transform → "
        "Superset dashboard seed (daily 04:00 UTC; the only trigger path for "
        "the schedule=None support pair)"
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 4 * * *",
    catchup=False,
    # LOAD-BEARING (t_657cebc3): this DAG triggers the ingest, so two runs in
    # flight means two ingests in flight on one EDW — and `support_ingest_api`
    # truncates each `full` table before reloading it.
    max_active_runs=1,
    # Declared so the backfill window is a documented, validated trigger input
    # rather than an undocumented conf key (the UI renders these on the Trigger
    # form and `airflow dags trigger --conf` is validated against them). Both
    # default to None, so a scheduled run passes no window and the template
    # renders `{}`.
    params={"start_dt": None, "end_dt": None},
    tags=["support", "pipeline"],
) as dag:

    # --- Source readiness gate ------------------------------------------------
    # `mode="reschedule"` frees the worker slot between pokes. On a ready source
    # this costs one poke (~1 s: three state requests plus a `limit=1` probe per
    # ingested route). It is what makes a catch-up run minted at birth (unpause
    # starts the current interval) wait for verisim-support's bootstrap instead
    # of ingesting a source that is not serving yet.
    wait_for_verisim = PythonSensor(
        task_id="wait_for_verisim_support_readiness",
        python_callable=is_ready,
        mode="reschedule",
        poke_interval=POKE_INTERVAL_S,
        timeout=timedelta(minutes=READINESS_TIMEOUT_MIN),
        doc_md=(
            "Waits until verisim-support is serving data: API healthy, generator "
            "running in `realtime` mode (bootstrap + backfill finished), and every "
            "source relation this pipeline ingests (the 14 in "
            "`support_ingest_api.TABLE_CONFIGS`) served and non-empty. The probe "
            "list is derived from that registry, so the gate cannot pass while the "
            "ingest would fail — a source missing a route blocks HERE, named by "
            "relation. Prevents a birth run from racing verisim-support's "
            "bootstrap. Tuning: `VERISIM_SUPPORT_READINESS_TIMEOUT_MIN`, "
            "`VERISIM_SUPPORT_READINESS_POKE_S`."
        ),
    )

    ingest = TriggerDagRunOperator(
        task_id="ingest",
        trigger_dag_id="support_ingest_api",
        conf=BACKFILL_CONF_TEMPLATE,
        wait_for_completion=True,
        poke_interval=30,
        execution_timeout=timedelta(hours=2),
        doc_md=(
            "Loads the 14 support source tables into `raw_support` / `raw_hr` / "
            "`raw_voice` / `raw_chat` / `raw_survey` / `raw_training` "
            "(`support_ingest_api`), including its own `verify_raw_vs_source` "
            "reconciliation against the live source."
        ),
    )

    transform = TriggerDagRunOperator(
        task_id="transform",
        trigger_dag_id="support_dbt",
        wait_for_completion=True,
        poke_interval=30,
        execution_timeout=timedelta(hours=1),
        doc_md=(
            "Transforms the support raw schemas → staging → intermediate → the "
            "`mart_support_*` relations (`support_dbt`, a separate dbt "
            "project + profile)."
        ),
    )

    # The second seed (t_e6470d88). Runs only after `transform` has succeeded
    # (default all_success trigger rule), so the marts the dashboard binds to
    # exist. Two retries on this ONE task: the rest of the chain re-triggers
    # whole ingests (so `retries: 0` above), but a transient Superset/API blip
    # here would otherwise leave a fresh slot without its dashboard until the
    # next day's run — re-running the seed is idempotent.
    seed_dashboard = BashOperator(
        task_id="seed_support_dashboard",
        bash_command=(
            f"python3 {SEED_SCRIPT} --superset-url {SEED_SUPERSET_URL} "
            "--require-dashboard"
        ),
        retries=2,
        retry_delay=timedelta(minutes=1),
        doc_md=(
            "Ensures the Contact Center Operations dashboard exists over the "
            "`mart_support_*` marts (`create_support_ops_dashboard.py`, "
            "read-only mounted at `/opt/airflow/superset`). This is the seed "
            "that runs AFTER the support pipeline — `superset-setup` runs at "
            "stack start, before the first transform, and DEFERs here. "
            "`--require-dashboard` makes a DEFER or a failed dashboard create "
            "fail the task."
        ),
    )

    wait_for_verisim >> ingest >> transform >> seed_dashboard
