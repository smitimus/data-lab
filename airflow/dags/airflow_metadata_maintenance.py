"""
Airflow Metadata Maintenance — bounded retention for the version tables
=======================================================================
WHY THIS DAG EXISTS
-------------------
Airflow 3.3.0 versions `serialized_dag`: one row per `dag_version_id`, unique
only on that id, and `SerializedDagModel.write_dag` writes a new version every
time the serialized content changes. It de-duplicates correctly — a parse whose
`dag_hash` matches the stored one is a no-op — so a DAG with a stable definition
costs exactly one row. What the metadata DB does NOT have is any retention of its
own, and a DAG whose serialized content moves (a generated doc table carrying a
timestamp, a busy deploy week, a DAG rewritten from a build artifact) adds a row
per change forever.

Measured on dev/106 before either half of this fix (t_7d7292c1): 635
`serialized_dag` rows for `grocery_dbt` and 1,122 for `grocery_ingest_api`, all
pointing at one fileloc, 17 MB, and `airflow dags list` printing every one of
them — 410 KB of output for 9 DAG ids. That is also why an auditor reading that
list cannot tell a real duplicate DAG id (a shadow file, the
`check_dag_registry.py` failure mode) from this noise.

The two halves are separate on purpose:

* **Stop the churn** — `dbt_inventory.py` no longer publishes the dbt manifest's
  `metadata.generated_at` in the DAG description/doc table, so `grocery_dbt`
  serializes identically on every parse. `dags/tests/test_dbt_inventory.py`
  case 13 pins that: two manifests differing only in the timestamp must produce
  the same description.
* **Bound what is already there** — this DAG, which runs
  `dags/tools/prune_metadata_versions.py` for existing accumulation on a slot
  that has been running for weeks. Read that tool's docstring before changing
  this file: it delegates the delete to `airflow db clean -t dag_version` so the
  rules are Airflow's own (keep the newest version per dag_id, skip anything a
  task instance still references, keep everything inside the window), and it
  refuses to report success if its plan and Airflow's cleaner disagree.

WHY PRUNING VERSIONS IS SAFE — AND WHAT IT CANNOT REMOVE
--------------------------------------------------------
`serialized_dag` is a child of `dag_version` (`ON DELETE CASCADE`), so versions
are the unit of retention; nothing here deletes `serialized_dag` directly.
`task_instance.dag_version_id` is `ON DELETE RESTRICT`, so a version that a run
actually executed is run history and is never touched. That is deliberate: the
rows this job exists to remove are duplicate serializations of a definition that
never ran. A slot that keeps its task-instance history forever therefore keeps
the versions those runs used — the cleaner reports that rather than forcing a
delete that would take the run history with it.

WHY DAILY AT 03:45, AND WHY IT IS A SEPARATE DAG
------------------------------------------------
The ingest runs 6-hourly on the hour and `grocery_retention` at 05:00; 03:45 is
clear of both. It is decoupled from the pipeline for the same reason
`grocery_ops_volume` is: metadata-DB housekeeping must not be able to turn a
pipeline run red, and a red pipeline must not suppress housekeeping.

HOW THIS TASK REACHES THE METADATA DB AT ALL (t_77e29cbc)
--------------------------------------------------------
Airflow 3 blocks the metadata DB from DAG code on purpose: the task supervisor
rewrites the connection string in every task subprocess
(`airflow/sdk/execution_time/supervisor.py:block_orm_access`, docstring
"Database access is disabled from Dags and Triggers"):

    settings.SQL_ALCHEMY_CONN = "airflow-db-not-allowed:///"
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "airflow-db-not-allowed:///"

A `BashOperator` child inherits that, so the first version of this DAG failed
every scheduled run in ~1 s with `UNAVAILABLE: cannot reach the Airflow metadata
DB (Could not parse SQLAlchemy URL from given URL string)` — while `docker exec
airflow-worker python …/prune_metadata_versions.py` (not a task) worked, which is
why the failure looked like a tool problem. The scrub touches exactly two names;
the container also carries the same DSN as **`AIRFLOW_METADATA_DSN`**
(`airflow/compose.yaml`, one YAML anchor, value from `global.env`), and this
task's shell re-exports it as the name Airflow reads before starting the tool.

Two things that are deliberate, not incidental:

* the DSN is re-exported **inside `bash_command`**, never passed as
  `BashOperator(env={…})`. An operator field is part of the serialized DAG, so a
  literal DSN there would be written into `serialized_dag` — i.e. the secret of
  the table this job prunes would be stored in it, readable in the UI and in the
  DB. The command carries a variable *name*; the value comes from the container
  environment.
* the command refuses with a named message when `AIRFLOW_METADATA_DSN` is
  missing, instead of letting an empty value reach `airflow.settings` (an empty
  DSN fails with an unrelated "not enough values to unpack" and looks like a
  different bug).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from pipeline_dag import build_dag

# The supervisor's rewrite of AIRFLOW__DATABASE__SQL_ALCHEMY_CONN (see the
# module docstring) is undone here, in the task's own shell, from the
# differently-named copy in the container environment. Keeping the DSN out of
# this file keeps it out of `serialized_dag`; the `-z` guard turns a missing
# deployment half into one named line instead of a confusing SQLAlchemy parse
# error (and into a failed task, which is what should happen — a maintenance
# job that cannot reach the DB must not report success).
PRUNE = (
    'if [ -z "$AIRFLOW_METADATA_DSN" ]; then '
    'echo "REFUSING: AIRFLOW_METADATA_DSN is not set — Airflow 3 replaces '
    'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN with a blocked scheme in every task, so '
    'this task cannot reach the metadata DB without it (airflow/compose.yaml)." '
    '>&2; exit 2; fi; '
    'export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$AIRFLOW_METADATA_DSN"; '
    "python /opt/airflow/dags/tools/prune_metadata_versions.py --apply"
)

with build_dag(
    dag_id="airflow_metadata_maintenance",
    description="Daily bounded retention for Airflow's dag_version/serialized_dag tables",
    default_args={},
    start_date=datetime(2026, 11, 16),
    schedule="45 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ops", "airflow", "retention"],
    doc_md=(
        "Prunes `dag_version` rows (and the `serialized_dag` rows that cascade "
        "from them) older than the retention window, using Airflow's own "
        "`airflow db clean`. The newest version of every DAG is always kept, and "
        "any version still referenced by a `task_instance` is skipped — those are "
        "run history, not parse noise. Dry run by default; this task passes "
        "`--apply`.\n\n"
        "**Read the counts:** the prune logs a before/after table per `dag_id`. A "
        "row whose `eligible` column stays non-zero after `airflow db clean` "
        "succeeds fails the task — it means the plan and the cleaner disagree.\n\n"
        "**Diagnose churn (not retention):** if `serialized_dag` grows again, find "
        "the DAG whose definition moves per parse —\n"
        "`select dag_id, count(*), count(distinct dag_hash) from serialized_dag "
        "group by 1 order by 2 desc;` — and diff two of its rows' `data`. That is "
        "a DAG bug (typically a timestamp or a build artifact in `description`/"
        "`doc_md`), not something this job should paper over.\n\n"
        "**Verify:**\n"
        "`select dag_id, count(*) from dag_version group by 1 order by 2 desc;` · "
        "`select dag_id, count(*) from serialized_dag group by 1 order by 2 desc;` · "
        "`airflow dags list | wc -l` (one header + one line per dag_id)."
    ),
) as dag:

    prune_dag_versions = BashOperator(
        task_id="prune_dag_versions",
        bash_command=PRUNE,
        # Bounded: `airflow db clean` deletes in batches of 500, and a slot that
        # let this grow for weeks can have >10k rows. 30 minutes is generous for
        # that and still short enough that a wedged metadata DB surfaces today.
        execution_timeout=timedelta(minutes=30),
    )

    # A single task on purpose: retention has one order of operations
    # (dag_version cascades serialized_dag), and a second task here would be a
    # second opinion about what may be deleted.
