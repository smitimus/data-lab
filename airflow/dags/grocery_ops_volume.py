"""
Grocery Ops Volume — record the EDW's size and the generator's output, hourly
============================================================================

WHY THIS DAG EXISTS
-------------------
"How much data are we generating?" had no answer from inside the platform: producing
the numbers in `data-tests/AUDIT-2026-11-15.md` took a hand-written
`information_schema` sweep plus a manual read of the source's own
`control.generation_stats`. Nothing recorded either over time, so growth was invisible
until a disk filled — the audit found dev at 15 GB with 86 % of its filesystem in use
and could only *estimate* the growth rate from a window on a different slot.

This DAG is the standing answer: every hour it appends one row per relation
(`ops.edw_volume_history`), one row for the database (`ops.edw_database_size_history`),
and the source's tick ledger (`ops.generator_volume_history` +
`ops.generator_volume_daily`). The semantics, the exact-count argument, the retention
policy and the source-regeneration trap all live in
`dags/tools/record_volume_history.py`'s docstring — read that before changing this file.

WHY A SEPARATE DAG AND NOT A TASK ON `grocery_complete_pipeline`
---------------------------------------------------------------
Two reasons, both about the history being useful exactly when the platform is unwell:

* The pipeline's own cadence is 6-hourly, so a task at its end samples 4 times a day and
  stops sampling whenever the pipeline is red. This platform has runs of DAYS where
  every pipeline run failed (measured: 162 of 309 runs failed on dev, last success
  2026-11-13). A volume metric that goes quiet during an incident is a volume metric
  that cannot answer "what was happening when it broke".
* Making the recorder a leaf of the pipeline DAG would also put a monitoring append on
  the critical path of the run state: a broken recorder would turn the pipeline red, and
  a failed pipeline would leave the recorder `upstream_failed`. Decoupled, each failure
  says something about itself.

`schedule="35 * * * *"` — hourly, thirty-five minutes past, for two reasons:

* **The 6-hourly ingest starts ON the hour** (`grocery_complete_pipeline` at
  `0 */6 * * *`) and truncates/reloads whole raw tables inside one transaction, taking
  ACCESS EXCLUSIVE locks. At `:05` this sweep would land in the middle of that load, and
  every count for a table being reloaded would sit behind the lock, hit its 120 s bound and
  be recorded as `row_count IS NULL` + `count_error`. That is handled (and visible in
  `ops.edw_volume_daily.uncountable`), but a series with avoidable nulls in it is a worse
  measurement. At `:35` the load has normally committed (~15 min measured).
* It is still clear of `grocery_freshness` (`30 */6`, which no longer sits on the
  pipeline tick either — t_5cbddf8b) and of `grocery_retention` (`0 5 * * *`), so no
  two DAGs contend for the worker at the same minute.

A collision is not a correctness risk even when one happens: `count(*)` takes ACCESS SHARE,
so MVCC gives it the state before or after the load, never a half-loaded table. The sweep
runs on its own connection (autocommit) and its timeout is per statement, so the worst case
is one hour's row for one relation saying "could not count" — never a wrong number.

THE TWO TASKS ARE INDEPENDENT ON PURPOSE
----------------------------------------
`record_edw_volume` touches only this database; `record_generator_volume` touches only
the source (plus the two generator tables). Both write to the EDW, but neither reads the
other's tables, so there is no dependency edge between them and they run in parallel. A
source outage (verisim restarting, its DB not yet up) therefore must NOT cost the EDW
half its hourly sample, and a wedged relation sweep must not cost the ledger its pull.

Both run under `retries` from `pipeline_dag.HOUSE_DEFAULTS` (1 retry, 2 minutes): a
retry is safe by construction because both writers key on `run_id` and upsert — see the
"WHY `run_id` IS PART OF THE KEY" section of the tool's docstring.

ARMING IT ON A WIPE CYCLE
-------------------------
`e2e-testing/full-cycle.sh` unpauses the DAGs it needs after a reseed; this one is in
that list, because a cycle that leaves the recorder paused produces an EDW whose volume
history starts whenever somebody noticed. Provisioned slots are armed by
`infra/scripts/app-layer.sh`'s unpause step, which is infra-owned and carries this
dag_id as its own entry.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator

from pipeline_dag import build_dag

# One flag, read once: the target selects which half of the history this task writes.
# `{{ run_id }}` is deliberate rather than `ds` — the history key is the Airflow run id,
# so a retry of THIS run repairs its own snapshot instead of appending a second one.
RECORD = (
    "python /opt/airflow/dags/tools/record_volume_history.py "
    "--target {target} --run-id {{{{ run_id }}}}"
)

# The sweep counts every table exactly; on dev (95 relations / 40.4 M rows) that is
# 10.5 s, and the count statement itself is bounded at 120 s per relation by the tool.
# 20 minutes is far above that and still short enough that a wedged run is reported
# inside the hour rather than overlapping the next one.
TASK_TIMEOUT = timedelta(minutes=20)

# A retry of a snapshot task is cheap and idempotent, but there is nothing to gain from
# retrying a snapshot that failed because the EDW was unreachable: the next hour's run
# is the retry. House defaults (1 retry / 2 min) apply — kept explicit so the reasoning
# is not lost to a defaults change.
default_args = {"retries": 1, "retry_delay": timedelta(minutes=2)}

with build_dag(
    dag_id="grocery_ops_volume",
    description="Hourly EDW size/row-count snapshot + the source generator's tick ledger",
    default_args=default_args,
    start_date=datetime(2026, 11, 15),
    schedule="35 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["grocery", "monitoring", "volume"],
    doc_md=(
        "Appends the data platform's own volume to `ops.*` every hour so growth is a "
        "measurement instead of a hand-written sweep. Tables: `ops.edw_volume_history` "
        "(one row per relation per run: exact `count(*)` + `pg_total_relation_size`), "
        "`ops.edw_database_size_history` (`pg_database_size` + `pg_wal`), "
        "`ops.generator_volume_history` (the source's 30 s tick ledger, copied in) and "
        "`ops.generator_volume_daily` (the day-grain rollup the dashboard charts). "
        "All four are pruned on every run (90 d for detail, 400 d for the daily rollup). "
        "Read a DAY through `ops.edw_volume_daily` (the last snapshot of each day) — a "
        "`sum(total_bytes)` over `ops.edw_volume_history` multiplies by the number of "
        "runs in that day: `select captured_date, pg_size_pretty(total_bytes) from "
        "ops.edw_volume_daily order by 1 desc;`"
    ),
) as dag:

    record_edw_volume = BashOperator(
        task_id="record_edw_volume",
        bash_command=RECORD.format(target="edw"),
        execution_timeout=TASK_TIMEOUT,
    )

    record_generator_volume = BashOperator(
        task_id="record_generator_volume",
        bash_command=RECORD.format(target="generator"),
        execution_timeout=TASK_TIMEOUT,
    )

    # NO EDGE between them — see "THE TWO TASKS ARE INDEPENDENT ON PURPOSE" above. A
    # dependency here would let a source outage suppress the EDW sample, and vice versa.
    # `dags/tests/test_ops_volume.py` case 1c fails if one is ever added.
