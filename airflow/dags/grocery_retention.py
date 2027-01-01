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

    WAIT     wait_for_loads_at_rest (no ingest/pipeline/dbt run in flight)
    EDW      plan (dry run) → apply_raw → prune_orphans → verify
    SOURCE   report (dry run) → apply_source → verify_source

The WAIT is not politeness. The ingest lands a table's whole source history into
raw_* while this DAG deletes the part of it outside the window, and on a fresh
provision the two catch-up runs are created seconds apart — which is how every
fresh slot got one red `grocery_retention` run at birth (t_010b12d5), and, when the
load happened to win, a red `verify` after a delete the load had already undone.
`loads_at_rest` gates both halves on the metadata DB having no load run in flight.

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

`detail` (jsonb) is where a relation's own REPAIR is recorded: a ledger prune carries
the re-derive's counts, every member id it re-chained, the rows a clamp zeroed, the
rows the family rule held (`held` / `held_by`) and the before/after invariant counts
(t_65c17e10, docs/RETENTION.md §3f). Query it as
`detail -> 'members'` / `detail -> 'counts'` / `detail -> 'held_by'`.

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

import os
import sys
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor

from pipeline_dag import build_dag

# `apply_retention.py` lives in `tools/` next to the tools the other DAGs call by
# path. The gate imports ONE function from it (`loads_in_flight_now`) rather than
# carrying a second copy of the query, so the reason it reads the metadata db the
# way it does stays in one place with the code that runs it.
_TOOLS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

# DAGs that WRITE the layers this one deletes from: the ingest fills raw_* and
# reads the source, the umbrella pipeline owns both ends of that. `grocery_dbt` is
# in the list because of the mirror (t_228c84fa): `refresh_rederived` TRUNCATES the
# re-derived relation before re-reading it, and a dbt run holding that relation is
# the one reader a truncate must not overlap. The umbrella triggers grocery_dbt, so
# this normally costs nothing — it is the manual run it protects.
LOAD_DAGS = ("grocery_ingest_api", "grocery_complete_pipeline", "grocery_dbt")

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

# The mirror for the relations the source prune RE-DERIVES (t_228c84fa). The source half
# does not only delete: for a derived-state relation it also runs the source's repair in
# the same transaction (`SOURCE_REDERIVE` → `pos.rechain_loyalty_ledger(uuid[])`), which
# REWRITES `balance_after` / `points_redeemed` on rows that are already in the EDW. Those
# rows keep their `created_at`, so the route's watermark never re-reads them and the EDW
# copy becomes a mixture of generations — measured on dev/106 2026-12-09 as
# `assert_loyalty_points_balance` FAIL 29, every offender a member's newest row against a
# predecessor from an earlier generation. Reloading the relation restored 0. Only the
# source can compute the values its repair wrote, so the mirror is a `strategy='full'`
# reload — see `tools/refresh_rederived_relations.py`.
REFRESH = (f"python /opt/airflow/dags/tools/refresh_rederived_relations.py "
           f"--json {REPORT_DIR}/retention-refresh.json "
           f"--run-id '{{{{ run_id }}}}'")

default_args = {"execution_timeout": timedelta(minutes=30)}


def loads_at_rest() -> bool:
    """True when no load run is in flight — the retention interlock's callable.

    Retention and the ingest are the only two things that WRITE this slot, and
    they write the same relations in opposite directions: the ingest lands a
    table's whole source history into `raw_*` while retention deletes the part of
    it outside the window; on the source they are the reader and the deleter of
    the same rows. Overlapping them is not a slowdown, it is two statements
    disagreeing about what the layer holds. Measured on a fresh test/107
    (t_010b12d5):

      * unpausing this DAG runs it NOW, seconds after the umbrella's catch-up run
        started, so `plan` asked the catalog about a raw layer that was still
        being created — one red run per fresh provision. (The absent-relation rule
        in `apply_retention.py` is the defence in depth for that same window; it
        makes the run survive the overlap, not correct.)
      * and when the LOAD wins the race the delete is undone rather than skipped:
        19:29 ET, `apply_raw_retention` removed 1,301 rows from the five relations
        that already existed, and `verify` then found rows older than the cutoff in
        one of them because the ingest's COPY of that table landed afterwards. A
        green `plan` with a red `verify` is worse than a crash — it reads as "the
        policy ran".

    So the run waits for the loads to finish first, in `mode="reschedule"` so the
    wait costs no worker slot. Serialised, a fresh slot's catch-up run is what the
    policy is for: a real 32-day trim of a complete raw layer.

    The query lives in the tool (`apply_retention.loads_in_flight_now`), because
    reaching the metadata db from a task is the hard part and the reason is
    documented with it: the ORM is refused in Airflow 3 task code, the task
    environment carries `airflow-db-not-allowed:///` in place of the configured
    connection, and a task has no API token — so it reads `dag_run` as a sibling
    database of the EDW on the connection the dbt profile already carries.
    """
    from apply_retention import loads_in_flight_now

    inflight = loads_in_flight_now(LOAD_DAGS)
    if inflight:
        print(f"{len(inflight)} load run(s) in flight — retention deletes what "
              f"they write, so this waits: "
              f"{', '.join(f'{d}/{s}' for d, _, s in inflight)}")
    return not inflight


with build_dag(
    dag_id="grocery_retention",
    description="Delete-by-date retention on the raw layer and the verisim source (docs/RETENTION.md)",
    default_args=default_args,
    start_date=datetime(2026, 11, 15),
    schedule="0 5 * * *",          # 05:00 UTC = 00:00 ET in EST (UTC-5),
                                    # 01:00 ET in EDT (UTC-4); after the 00:00 UTC
                                    # pipeline run and clear of the 06:00 one
                                    # (cron is UTC here — DEFAULT_TIMEZONE is unset)
    catchup=False,
    max_active_runs=1,
    tags=["grocery", "maintenance", "retention"],
) as dag:

    # The interlock (see `loads_at_rest`): retention deletes what the ingest
    # writes, and on a fresh provision their catch-up runs are created seconds
    # apart. `timeout` is three hours because dev/106's ingest alone is 85 minutes;
    # a wait that long means something is wrong with the loads, which is a real
    # failure and not a busy slot. `execution_timeout` overrides the 30-minute
    # default, which a reschedule sensor would otherwise trip between pokes.
    wait_loads = PythonSensor(task_id="wait_for_loads_at_rest",
                              python_callable=loads_at_rest,
                              poke_interval=30,
                              timeout=3 * 60 * 60,
                              mode="reschedule",
                              execution_timeout=timedelta(hours=3))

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

    # Last, and only after the source has verified clean: the mirror is what the EDW's
    # copy of a re-derived relation would otherwise never see. It is a reload of the
    # relation's own ingest route (truncate + re-read, reconciled against the source's
    # advertised count), so it must not run against a source whose prune did not commit
    # its repair — `verify_source` is that gate.
    refresh = BashOperator(task_id="refresh_rederived", bash_command=REFRESH,
                           execution_timeout=timedelta(minutes=60))

    # The EDW chain is a prerequisite of the source chain: once the EDW has
    # dropped a day, the origin holds the only copy of it, so the EDW must have
    # (a) deleted and (b) verified clean before the source loses anything.
    # Nothing is deleted until the loads have stopped writing the same relations
    # (`wait_loads`), then the EDW chain, then the source chain, then the mirror of
    # what the source chain RE-DERIVED.
    wait_loads >> plan >> apply_raw >> prune >> verify \
        >> source_report >> source_apply >> source_verify >> refresh
