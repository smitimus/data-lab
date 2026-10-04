"""
Grocery Complete Pipeline DAG
==============================
Runs the full grocery pipeline end-to-end:
  0. wait_for_verisim_readiness — gate on the source being ready (see
     verisim_readiness.py: the source must serve every relation this pipeline
     ingests, so the gate cannot pass while the ingest would fail)
  1. grocery_ingest_api  — load all 32 source tables into raw_* schemas
  2. grocery_dbt         — transform raw → staging → marts
  3. grocery_freshness   — check source freshness (via grocery_dbt DAG)

Each child DAG runs to completion before the next starts.
Schedule: every 6 hours on the **UTC** clock (00:00, 06:00, 12:00, 18:00 UTC =
20:00, 02:00, 08:00, 14:00 America/New_York). The cron is evaluated in UTC even
though global.env sets TZ=America/New_York, which only moves the container clock —
this DAG is what arms the 6-hourly ingest, so read `airflow/README.md` » "The
6-hourly cadence" before changing the schedule or reserving a slot (t_da3a9c44).

The readiness gate exists because provisioning unpauses this DAG as soon as the
stack is up: with catchup=False the unpause immediately starts a run, which used to
race verisim's self-bootstrap and fail on stg_pos_loyalty_point_transactions. The
run now waits for its input instead of starting and failing once.

Backfill (t_0149de31)
---------------------
Trigger THIS DAG with both bounds to reload a date range through the whole
pipeline — readiness gate, ingest, dbt — instead of hand-triggering the child::

    docker exec airflow-apiserver airflow dags trigger grocery_complete_pipeline \\
      --conf '{"start_dt": "2026-09-01T00:00:00-04:00", "end_dt": "2026-09-07T23:59:59-04:00"}'

The window is forwarded to `grocery_ingest_api` by BACKFILL_CONF_TEMPLATE below.
Both bounds or neither: a half-specified window is a no-op reload (see the
comment on the constant). A run with no conf reloads normally off the watermarks —
that is the 6-hourly path, unchanged. The child applies the window to every
incremental table, so budget for it (airflow/README.md » "Incremental loads").
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.python import PythonSensor

from pipeline_dag import build_dag
from verisim_readiness import POKE_INTERVAL_S, READINESS_TIMEOUT_MIN, is_ready

# `retries: 0` stays: the umbrella DAG's children are the DAGs that retry
# themselves, and a second attempt here would re-trigger a whole 6-hourly
# pipeline cycle. Alerting comes from `build_dag` (t_e5a0c41f).
default_args = {"retries": 0}

# Backfill through the umbrella (t_0149de31).
# ---------------------------------------------------------------------------
# `grocery_ingest_api` takes its window from `dag_run.conf`'s `start_dt`/`end_dt`
# (see that DAG's params and `ingest_table`'s param-window branch), but this DAG
# triggered it with no conf at all — so the window could only be set by
# hand-triggering the CHILD. Triggering the umbrella with a conf backfilled the
# parent's readiness sensor and dbt run but silently dropped the window, which is
# the worst failure mode here: the run looks successful and backfills nothing.
#
# Shape, and why it is JSON text rather than a dict:
#   * `conf` is a template field, so it is rendered per run. It must render to
#     `{}` — not `None`, not `{"start_dt": "None"}` — when the parent was NOT
#     given a window, because `TriggerDagRunOperator.execute` only skips
#     `json.loads` on a FALSY value and anything truthy it cannot parse raises.
#   * The naive `{"start_dt": "{{ ... }}"}` is WRONG, and measurably so (Airflow
#     3.3.0, dev slot, 2026-10-04). It breaks the no-window case in BOTH shapes
#     a run can take, differently:
#       - conf={} — the shape real scheduled runs actually store (50 scheduled
#         runs on CT107, never NULL) — renders `start_dt="None"`, a TRUTHY
#         string. `ingest_table` reads `params_conf.get("start_dt")`, so the
#         child takes the param-window branch and dies in `_parse_window("None")`
#         on all 11 incremental tables. SILENT until it fails mid-run.
#       - conf=None — StrictUndefined raises on `None.get`, failing the run
#         before the child is even triggered.
#     Native rendering does not save the first case: `render_template_as_native_obj`
#     still produced `str 'None'` in the measurement.
#     Either way the 6-hourly cadence this DAG exists to run goes down, which is
#     why the shape below emits `{}` — falsy, and JSON-parseable — instead.
#   * Keys are read with `.get()` rather than attribute access: this DAG's Jinja
#     environment is StrictUndefined, so `dag_run.conf.start_dt` RAISES on a
#     scheduled run whose conf lacks the key. `.get()` is the safe read.
#
# Both bounds or neither: the child only acts on the pair
# (`if params_conf.get("start_dt") and params_conf.get("end_dt")`). This template
# applies the same rule, so a half-specified window is forwarded as `{}` and the
# run reloads off the watermarks — a visible no-op, not a silently-wrong window.
# It cannot be made loud here: a Jinja template has no way to raise a task-level
# error on purpose (measured — the operator's env exposes no `fail()`), and the
# alternative, forwarding the half window and letting the child ignore it, is the
# worse of the two because the backfill then reports success having backfilled
# nothing. The child's own log line (`param window: …` vs `watermark window: …`)
# is the discriminator, per `airflow/README.md`.
BACKFILL_CONF_TEMPLATE = (
    "{% if dag_run.conf and dag_run.conf.get('start_dt') and dag_run.conf.get('end_dt') %}"
    '{"start_dt": "{{ dag_run.conf.get("start_dt") }}", '
    '"end_dt": "{{ dag_run.conf.get("end_dt") }}"}'
    "{% else %}{}{% endif %}"
)

with build_dag(
    dag_id="grocery_complete_pipeline",
    description="Full grocery pipeline: API ingest → dbt transform",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 */6 * * *",
    catchup=False,
    # LOAD-BEARING — do not remove (t_657cebc3). This DAG triggers the ingest,
    # so two of its runs in flight means two ingests in flight on one EDW.
    max_active_runs=1,
    # Declared so the backfill window is a documented, validated trigger input
    # rather than an undocumented conf key: the UI renders these on the Trigger
    # form and `airflow dags trigger --conf` is validated against them. Both
    # default to None, so a scheduled run still passes no window and
    # BACKFILL_CONF_TEMPLATE renders `{}` (see its comment).
    params={"start_dt": None, "end_dt": None},
    tags=["grocery", "pipeline"],
) as dag:

    # --- Source readiness gate ------------------------------------------------
    # `mode="reschedule"` frees the worker slot between pokes, so waiting for a
    # fresh host's 30-day backfill costs nothing but a queued task. On a ready
    # source this costs exactly one poke (~1 s: three state requests plus a
    # `limit=1` probe per ingested relation).
    wait_for_verisim = PythonSensor(
        task_id="wait_for_verisim_readiness",
        python_callable=is_ready,
        mode="reschedule",
        poke_interval=POKE_INTERVAL_S,
        timeout=timedelta(minutes=READINESS_TIMEOUT_MIN),
        doc_md=(
            "Waits until verisim-grocery is serving data: API healthy, generator "
            "running in `realtime` mode (bootstrap + backfill finished), and every "
            "source relation this pipeline ingests (the 32 in "
            "`grocery_ingest_api.TABLE_CONFIGS`) served and non-empty. The probe list "
            "is derived from that registry, so the gate cannot pass while the ingest "
            "would fail — a source missing a table blocks HERE, named by relation, "
            "instead of failing five ingest tasks. Prevents the first run on a fresh "
            "install from racing verisim's self-bootstrap. Tuning: "
            "`VERISIM_READINESS_TIMEOUT_MIN`, `VERISIM_READINESS_POKE_S`."
        ),
    )

    ingest = TriggerDagRunOperator(
        task_id="ingest",
        trigger_dag_id="grocery_ingest_api",
        conf=BACKFILL_CONF_TEMPLATE,
        wait_for_completion=True,
        poke_interval=30,
        execution_timeout=timedelta(hours=2),
    )

    transform = TriggerDagRunOperator(
        task_id="transform",
        trigger_dag_id="grocery_dbt",
        wait_for_completion=True,
        poke_interval=30,
        execution_timeout=timedelta(hours=1),
    )

    wait_for_verisim >> ingest >> transform
