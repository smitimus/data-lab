"""
Grocery Source Freshness DAG
============================
Runs `dbt source freshness` on all 32 grocery source tables, reports
the results, and appends them to `ops.source_freshness_history` so the
checks are queryable history rather than rotated log text (t_c033bbf2).
This is a monitoring DAG — it does not ingest or transform data.

Use it to alert when raw source data has gone stale (warn: 24h, error: 48h).

Schedule: `30 */6 * * *` — every 6 hours, 30 minutes AFTER the
`grocery_complete_pipeline` tick (`0 */6 * * *`). It used to share the
pipeline's tick, and that raced the pipeline in two ways (t_5cbddf8b,
measured on test/107):

* `check_source_freshness` ran `dbt source freshness` in the same seconds the
  umbrella's ingest was reloading full routes (TRUNCATE then INSERT), so it
  read `raw_transport.load_items` inside the truncate window and reported
  `ERROR STALE` on a table that was being loaded at that instant (2027-01-01
  00:00Z run: attempt 1 red at 00:00:05–00:00:08Z, attempt 2 green at
  00:02:11Z; `ops.source_freshness_history` shows the row landed 19:00:06.996
  ET with age 128.6 s at 19:02:15.65).
* `record_source_freshness` read `target/sources.json` out of the project's
  shared `target/` while `grocery_dbt` was running dbt in the same project and
  got a torn file: both attempts two minutes apart failed with
  `JSONDecodeError: Expecting ',' delimiter: line 1 column 16416` at the same
  char offset (2026-12-31 00:00Z run, DAG RED).

Three things keep the monitoring DAG decoupled from the pipeline, and each is
pinned by `dags/tests/test_freshness_history.py`:

1. `SCHEDULE` sits 30 minutes out of the pipeline's tick. The umbrella measured
   ~9 min end to end on test/107 (19:00:00.82 → 19:08:54.87 ET, 2026-12-31).
2. `check_source_freshness` waits on `wait_for_loads_at_rest` — the same
   metadata-DB interlock the umbrella's own `prune_orphans` uses — so an ingest
   that overruns its tick (a stalled run, a queued retry, a manual run) holds
   the check instead of being read mid-reload.
3. The check and the recorder own `TARGET_PATH` (`target/freshness/` inside the
   gitignored `target/`), not the `target/` `grocery_dbt` writes during a
   transform. The recorder also re-reads an artifact that fails to parse before
   giving up (`record_source_freshness.load_json`).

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
from airflow.providers.standard.sensors.python import PythonSensor

# Airflow 3.3 deprecates `airflow.utils.trigger_rule.TriggerRule` in favour of
# `airflow.task.trigger_rule.TriggerRule` (verified in the worker container,
# which emits a DeprecatedImportWarning on the old path). Importing the
# supported one keeps this DAG from depending on an alias that will go away.
from airflow.task.trigger_rule import TriggerRule

from pipeline_dag import build_dag

# Every 6 hours, half an hour AFTER the pipeline tick (see the module docstring).
SCHEDULE = "30 */6 * * *"

# The check's OWN dbt target directory (t_5cbddf8b).
#
# `target/` belongs to the transform: `grocery_dbt`'s dbt invocations rewrite
# `target/manifest.json` and `target/sources.json` there, and dbt writes a JSON
# artifact by truncating and rewriting it — so a concurrent reader can parse
# half a file. Keeping the monitoring DAG's artifacts in `target/freshness/`
# gives the two writers disjoint files; it sits under `target/` so it is still
# covered by the `.gitignore` rule (`airflow/dbt/**/target/`) and never shows up
# as slot-tree dirt.
TARGET_PATH = "/opt/airflow/dbt/grocery/target/freshness"

DBT_FRESHNESS = (
    "cd /opt/airflow/dbt/grocery && "
    "dbt source freshness --profiles-dir /opt/airflow/dbt --no-use-colors "
    f"--target-path {TARGET_PATH}"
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
#
# `--target-path` is the same directory the check just wrote (TARGET_PATH), so
# the recorder reads THIS check's report and manifest and never the transform's
# `target/` (t_5cbddf8b).
RECORD_FRESHNESS = (
    "python /opt/airflow/dags/tools/record_source_freshness.py "
    f"--project-dir /opt/airflow/dbt/grocery --target-path {TARGET_PATH}"
)


def no_ingest_in_flight() -> bool:
    """True when no `grocery_ingest_api` run is running or queued (t_5cbddf8b).

    The same metadata-DB interlock the umbrella's `prune_orphans` gate uses
    (`apply_retention.loads_in_flight_now`, restricted to the one DAG that
    writes raw). A `full` route is TRUNCATE then INSERT in separate steps, so a
    check reading a raw table while an ingest is in flight sees it legitimately
    empty and reports `ERROR STALE` on data that is being loaded at that
    instant — measured on test/107, 2026-12-31 19:00 ET: `dbt source freshness`
    read `raw_transport.load_items` at 19:00:05 ET, between the ingest's
    truncate and its insert at 19:00:06.996 ET.

    The offset schedule (`SCHEDULE`) avoids the normal pipeline window; this
    sensor is what holds when a run overruns it.
    """
    import os
    import sys

    tools = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from apply_retention import loads_in_flight_now

    return not loads_in_flight_now(("grocery_ingest_api",))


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
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["grocery", "monitoring", "freshness"],
) as dag:

    # Hold the check while an ingest is in flight (t_5cbddf8b) — see
    # `no_ingest_in_flight`. `mode="reschedule"` frees the worker slot between
    # pokes, so waiting for a slow load costs nothing. On an at-rest slot this
    # pokes once (~1 s). A timeout fails the run loudly rather than reading raw
    # mid-reload.
    wait_for_loads_at_rest = PythonSensor(
        task_id="wait_for_loads_at_rest",
        python_callable=no_ingest_in_flight,
        mode="reschedule",
        poke_interval=30,
        timeout=timedelta(minutes=30),
        doc_md=(
            "Waits until no `grocery_ingest_api` run is running or queued — the "
            "same interlock the umbrella's `prune_orphans` applies before it "
            "deletes from raw. A `full` route is TRUNCATE then INSERT, so a "
            "freshness check that reads a raw table while the ingest is in "
            "flight reports STALE on data that is being loaded at that instant."
        ),
    )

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

    wait_for_loads_at_rest >> check_freshness >> record_freshness
