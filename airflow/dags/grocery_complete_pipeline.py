"""
Grocery Complete Pipeline DAG
==============================
Runs the full grocery pipeline end-to-end:
  0. wait_for_verisim_readiness — gate on the source being ready (see
     verisim_readiness.py: the source must serve every relation this pipeline
     ingests, so the gate cannot pass while the ingest would fail)
  1. grocery_ingest_api  — load all 32 source tables into raw_* schemas
  1b. wait_for_loads_at_rest → prune_orphans — reconcile raw's referential edges
                           before anything reads it (see PRUNE_ORPHANS below;
                           t_60bb7df9)
  2. grocery_dbt         — transform raw → staging → marts
  2b. grocery_semantic_serve — materialise the served MetricFlow metrics into the
                          `semantic` schema (after the marts and the manifest the
                          transform just wrote — see the `serve` task)
  3. grocery_freshness   — check source freshness (via grocery_dbt DAG)

Each child DAG runs to completion before the next starts.
Schedule: every 6 hours on the **UTC** clock (00:00, 06:00, 12:00, 18:00 UTC). In
America/New_York that is 19:00, 01:00, 07:00, 13:00 ET in EST (UTC-5) and 20:00,
02:00, 08:00, 14:00 ET in EDT (UTC-4) — the 00:00 UTC run lands on the previous ET
evening, so a single fixed ET table is an hour off in winter. Measured on test/107
in EST, 2027-01-01: next-execution 2027-01-01T12:00:00+00:00 (= 07:00 EST), and
`scheduled__2027-01-01T06:00:00+00:00` has logical_date `2027-01-01 01:00:00-05`.
The cron is evaluated in UTC even though global.env sets TZ=America/New_York, which
only moves the container clock — this DAG is what arms the 6-hourly ingest, so read
`airflow/README.md` » "The 6-hourly cadence" before changing the schedule or
reserving a slot (t_da3a9c44; EST/EDT correction t_bfa87fa7).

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

from airflow.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.python import PythonSensor

from pipeline_dag import build_dag
from verisim_readiness import POKE_INTERVAL_S, READINESS_TIMEOUT_MIN, is_ready

# `retries: 0` stays: the umbrella DAG's children are the DAGs that retry
# themselves, and a second attempt here would re-trigger a whole 6-hourly
# pipeline cycle. Alerting comes from `build_dag` (t_e5a0c41f).
#
# Do not "fix" a transient execution-API timeout by adding retries here
# (t_4a327f5d). On airflow 3.3 a retried TriggerDagRunOperator is not
# idempotent: `execute()` builds a NEW child run id from utcnow() on every
# attempt (trigger_dagrun.py:264-272), so the retry starts a second
# `grocery_ingest_api` run that sits queued behind max_active_runs=1 and then
# reloads every raw table again; pinning `trigger_run_id` does not help either,
# because the supervisor surfaces the 409 as DAGRUN_ALREADY_EXISTS and the task
# fails (or goes SKIPPED with `skip_when_already_exists`, skipping its
# downstream), and `reset_dag_run` would CLEAR a child that is still in flight.
# A ReadTimeout in the blocking poll loop (2026-12-31 07:00: the shared postgres
# was in an 84.9 s fsync stall and one 30 s state poll timed out while the child
# ingest run succeeded) is answered by the client's timeout and retry budget
# instead: `AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT: "120"` on `airflow-worker`
# in airflow/compose.yaml (airflow/dags/tests/test_ingest_serialization.py 1d
# pins it).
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

# ---------------------------------------------------------------------------
# The raw layer's referential repair, run BETWEEN the load and the transform
# (t_60bb7df9). Same tool and same mode as `grocery_retention`'s nightly prune;
# this is the placement that makes the repair land before the only consumer that
# can see the defect.
#
# WHY A REPAIR IS NEEDED AT ALL. 21 of the 41 raw relations are `full` (truncate
# and reload from the API) and 20 are `incremental` (fetched forward, never
# truncated). The two modes disagree about rows that have left the ingest's
# window. Measured on test/107 2026-11-16: the 06:00Z ingest full-reloaded
# `raw_fulfillment.items` from a source whose own retention (window_days=31,
# cutoff 2026-10-16) had dropped the 2026-10-15 band an hour earlier, while
# `raw_inv.short_ship_events` — incremental — kept the copies it had landed the
# run before. Result: 82 short-ship rows naming an item that exists nowhere
# (0 of 82 ids present at the source, all 82 batch-stamped 2026-11-16T02:14:26Z)
# plus 3 `raw_inv.receipts` naming a dropped load. Every one of them is stale;
# the `relationships` test failing on them is correct.
#
# WHY NOT ALIGN THE TWO RETENTION WINDOWS INSTEAD. Because the +1 day is what
# keeps the EDW's cutoff strictly OLDER than the source's at every run. With
# equal windows the two cutoffs differ only by the seconds between the two
# halves, so the EDW half finishes having deleted rows the source is still
# serving until its own half completes; an ingest that lands in that gap re-reads
# a child the source still has while its parent is gone from raw and is not
# re-read — the t_dcc91646 defect, free to run every night. Alignment also would
# not fix this class: 4 of the 82 rows are dated 2026-10-12..14, older than every
# window, and are still in raw only because a credit memo holds them while the
# ingest's fetch floor can never return their parents again. The edge is real in
# the source schema and holds for every row the source still serves; the stale
# rows have to be removed, not the edge.
#
# WHY IT IS SAFE HERE. It runs only when the ingest DAG run SUCCEEDED: a route
# that failed or degraded fails that run (`verify_raw_vs_source`'s run-state
# channel), the `ingest` trigger task then fails, and this task is SKIPPED — so a
# short or partial load can never be mistaken for a parent that is gone. The
# tool's own `--max-rows` refusal stays the second backstop: over 5M orphans it
# REFUSES and this task fails, rather than deleting on top of a load defect.
PRUNE_ORPHANS = (
    "python /opt/airflow/dags/tools/apply_retention.py "
    "--profiles-dir /opt/airflow/dbt --prune-orphans --apply "
    "--json /opt/airflow/data/pipeline-orphans.json --run-id '{{ run_id }}'"
)


def no_ingest_in_flight() -> bool:
    """True when no `grocery_ingest_api` run is running or queued.

    The same interlock `grocery_retention` uses before it deletes anything
    (`loads_at_rest`), narrowed to the one DAG that writes the relations this
    repair deletes from. It is NOT paranoia: two ingest runs interleave exactly
    at the moment this task runs. Our own ingest finishes, and a run that was
    queued behind it (`max_active_runs=1`) starts within seconds — while this
    prune is deciding that a child's parent is "gone", the other run may be
    between its TRUNCATE and its INSERT. That window is the one state in which a
    full table is empty, so a prune over it would delete children whose parents
    are about to be re-inserted, and an incremental child deleted that way is
    never re-landed.

    The umbrella's own run is deliberately not in the list: it is running right
    now, and a gate on `grocery_complete_pipeline` would wait on itself until its
    timeout. `max_active_runs=1` already prevents a second umbrella run.
    """
    import os
    import sys

    tools = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from apply_retention import loads_in_flight_now

    return not loads_in_flight_now(("grocery_ingest_api",))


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

    # The repair between the two. `trigger_rule` is the default (`all_success`)
    # ON PURPOSE: if the ingest failed, its raw layer is partial, and a prune over
    # it would delete children whose parents simply were not loaded. A skipped
    # prune is the safe state; the nightly `grocery_retention` prune is the
    # backstop for a slot whose pipeline stays red.
    #
    # The sensor in front is the second half of that same safety argument: it
    # waits out any OTHER ingest run before a delete touches raw (see
    # `no_ingest_in_flight`). `mode="reschedule"` so waiting costs no worker slot.
    wait_for_loads_at_rest = PythonSensor(
        task_id="wait_for_loads_at_rest",
        python_callable=no_ingest_in_flight,
        mode="reschedule",
        poke_interval=30,
        timeout=timedelta(minutes=30),
        doc_md=(
            "Holds the repair until no `grocery_ingest_api` run is running or "
            "queued — the same interlock `grocery_retention` applies before it "
            "deletes. A queued ingest starts within seconds of the one this "
            "pipeline triggered, and a table between TRUNCATE and INSERT has no "
            "parents at all."
        ),
    )

    prune_orphans = BashOperator(
        task_id="prune_orphans",
        bash_command=PRUNE_ORPHANS,
        execution_timeout=timedelta(minutes=15),
        doc_md=(
            "Deletes raw child rows whose parent the just-finished load no longer "
            "holds — the one class the full/incremental mix in "
            "`grocery_ingest_api` creates on purpose (see `PRUNE_ORPHANS`). Runs "
            "the retention tool's own `--prune-orphans --apply`: one edge list "
            "(`apply_retention.RAW_FK_EDGES`, derived from the dbt staging "
            "`relationships` tests), one audit table (`ops.retention_runs`, "
            "`window_days = 0`). It sits before `transform` because staging is a "
            "view over raw: a `relationships` test can only be true on a raw layer "
            "whose parents are present. Non-zero deletes are normal here; the "
            "nightly prune's non-zero warning is what still means \"a parent "
            "vanished with no load to explain it\"."
        ),
    )

    transform = TriggerDagRunOperator(
        task_id="transform",
        trigger_dag_id="grocery_dbt",
        wait_for_completion=True,
        poke_interval=30,
        execution_timeout=timedelta(hours=1),
    )

    # The consumer step (t_8ce57e40). It runs AFTER transform because both of its
    # inputs are produced there: the marts the specs read, and the
    # `target/manifest.json` MetricFlow resolves metrics from (a dbt invocation
    # writes it). A `serve` placed earlier — or a manual run against a stale
    # manifest — compiles last run's semantics and reports success, which is the
    # one failure shape this step must not have.
    #
    # `wait_for_completion=True` like its siblings: the run is only real when the
    # tables are, and a failed serve must fail THIS run rather than leave a stale
    # `semantic` table feeding a dashboard silently.
    serve = TriggerDagRunOperator(
        task_id="serve",
        trigger_dag_id="grocery_semantic_serve",
        wait_for_completion=True,
        poke_interval=15,
        execution_timeout=timedelta(minutes=20),
        doc_md=(
            "Materialises the served MetricFlow metrics into `semantic.*` "
            "(`grocery_semantic_serve` → `semantic_serve.py`). Ordered after "
            "`transform` because it reads the rebuilt marts and the "
            "`manifest.json` that dbt writes; each table is replaced "
            "transactionally, so a failure leaves the previous table intact and "
            "fails this run rather than serving stale metrics quietly."
        ),
    )

    wait_for_verisim >> ingest >> wait_for_loads_at_rest >> prune_orphans >> transform >> serve
