"""
Grocery dbt DAG
===============
Transforms raw_* schemas → staging → marts via dbt.

Task flow:
  check_source_freshness → dbt_test_sources            (raw-layer contract gate)
    → staging (ONE dbt invocation for the whole layer — see the comment at the
      task; dbt, not Airflow, orders the models)
    → dbt_test_staging (parallel with run_intermediate)
    → run_intermediate → run_snapshots → run_marts → dbt_test_marts
  check_source_freshness → record_source_freshness      (leaf; writes
    ops.source_freshness_history so freshness is queryable history, not log text)

Schedule: None — trigger manually or via grocery_complete_pipeline.

Layer sizes and the model inventory below are GENERATED from the dbt manifest
(`dbt_inventory.py`), not written by hand — see the "no hardcoded model list"
note below. That change (t_15daab4a) landed on main while this card was in
flight, so the hand-written layer-count line that the customer dimension would
otherwise have needed to bump is gone rather than corrected: the dimension's
staging model and intermediate model are counted from the manifest and need no
claim here. Quoting the old line is deliberately avoided — this file's structural
guard treats any hand-typed count appearing next to the generated one as the
defect it removed.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.task.trigger_rule import TriggerRule
from airflow.utils.task_group import TaskGroup

from pipeline_dag import build_dag

from dbt_inventory import InventoryError, load as load_inventory

DBT = (
    "cd /opt/airflow/dbt/grocery && dbt {cmd} --profiles-dir /opt/airflow/dbt --no-use-colors"
)

default_args = {}

STAGING_SELECT = "staging"   # the layer is built by ONE dbt invocation — see the
                             # comment at staging.run_staging before splitting it.

# There is deliberately no STAGING_MODELS / MART_MODELS list here, and there was
# never a reason to add one. Every layer is built by a path selector — one
# `dbt run --select staging`, one `--select marts` — so a per-model list was read
# by nothing: it drifted out of step with the project (t_5697f5b4) purely as
# maintenance debt, and every reader who trusted it — including this docstring
# and three AGENTS.md/READMEs — was reading a number that had stopped describing
# the project. A list that no code reads is a comment that lies. dbt's own node
# graph is the model list.
#
# What replaced it is a READ, not a better-maintained list:
# `dbt_inventory.py` derives both the totals and the per-layer inventory from
# the dbt manifest, so they cannot drift — a model added to the project appears
# in this DAG's documentation without anyone editing this file. Like
# `pipeline_dag`, it is imported by bare module name because Airflow's DagBag
# puts this directory on sys.path. `dags/tests/test_manifest_vs_docs.py`
# independently checks the hand-written docs (the ones no code can generate)
# against the same manifest.

# Read once at DAG-parse time and reuse for the description, the rendered
# inventory and the doc table. The manifest is a build artifact refreshed by the
# dbt commands this DAG already runs, so it is correct here without shelling out
# to `dbt parse` — a DAG must not depend on a subprocess to describe itself, and
# re-parsing on every scheduler pass would cost seconds for documentation.
#
# If it cannot be read at all, the DAG still LOADS — a cosmetic concern must not
# take the pipeline down — with the reason stated in the description, and with
# the model table omitted rather than filled from a source nobody vouched for.
try:
    INVENTORY = load_inventory()
    DESCRIPTION = INVENTORY.dag_description()
    DOC_MD = INVENTORY.markdown()
    INVENTORY_WARNINGS = INVENTORY.notes()
except InventoryError as exc:
    INVENTORY = None
    DESCRIPTION = (
        "dbt transform grocery raw → staging → snapshots → marts "
        f"(model inventory UNAVAILABLE: {exc})"
    )
    DOC_MD = None
    INVENTORY_WARNINGS = [str(exc)]

with build_dag(
    dag_id="grocery_dbt",
    description=DESCRIPTION,
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    tags=["grocery", "dbt"],
    doc_md=DOC_MD,
) as dag:

    t_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=DBT.format(cmd="source freshness"),
        execution_timeout=timedelta(minutes=5),
    )

    # Materialize the freshness results into ops.source_freshness_history
    # (t_c033bbf2) — same loader, same reason, as grocery_freshness. This DAG
    # runs the check before every transform, so it is the denser of the two
    # sources of history.
    #
    # `all_done` again, and the ordering below is what makes it safe: the DAG
    # continues to depend on t_freshness succeeding (`t_freshness >> t_test_sources`),
    # so a stale source still stops the pipeline exactly as before, while this
    # task still records what the check actually found. The alternative — letting
    # the recording task also gate the pipeline — would mean a stale source
    # produced no row, which is the failure mode this whole change exists to
    # remove.
    t_record_freshness = BashOperator(
        task_id="record_source_freshness",
        bash_command=(
            "python /opt/airflow/dags/tools/record_source_freshness.py "
            "--project-dir /opt/airflow/dbt/grocery"
        ),
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=5),
    )

    # ONE invocation for the whole layer (t_b48af51f), not one Airflow task per
    # model. dbt-postgres rebuilds a VIEW as
    #     alter view staging.x rename to x__dbt_backup;
    #     create view staging.x as ...;
    #     drop view staging.x__dbt_backup cascade;
    # and a view that depends on `x` FOLLOWS THE RENAME onto the backup, so that
    # trailing CASCADE deletes it. `staging.stg_pos_transaction_items` is a view
    # over `stg_pos_products` (`models/staging/stg_pos_transaction_items.sql`,
    # `{{ ref('stg_pos_products') }}`), so rebuilding `stg_pos_products` after it
    # silently drops it and nothing in the dag_run re-creates it: its 14 tests
    # and the two intermediate models reading it die on
    # `relation "staging.stg_pos_transaction_items" does not exist`, retries
    # included (CT107, 2026-09-21, ~50/50 per cycle — decided by which per-model
    # task finished second).
    #
    # One `dbt run --select staging` gives the ordering back to dbt, which builds
    # a model only after everything it refs: the swap for the dependency always
    # lands before its dependent is rebuilt, inside the same run. Per-model
    # Airflow visibility/retries in this layer are the price; in exchange a NEW
    # staging→staging `ref` cannot re-open the defect — any such pair is ordered
    # by construction. `dags/tests/test_dbt_staging_order.py` fails if this task
    # is split back into per-model tasks while a staging model refs another.
    with TaskGroup(group_id="staging") as staging_group:
        BashOperator(
            task_id="run_staging",
            bash_command=DBT.format(cmd=f"run --select {STAGING_SELECT}"),
            execution_timeout=timedelta(minutes=15),
        )

    # Raw-layer contract gate (t_77692c68). The source-level `not_null`/`unique`
    # tests declared under `sources:` in models/sources.yml hang off SOURCE nodes,
    # so no path selector (`staging`/`marts`) and no tag could ever reach them:
    # 98 of the project's 608 tests were in no DAG selection and had never run.
    # They read raw_* only, so this runs before any transform and cannot race the
    # layers it inspects — and a broken raw layer stops the run before it spends
    # 30 minutes building marts on it.
    # `source:*` also selects standalone tests whose SQL reads a source — the two
    # post_marts e2e asserts do — and those must wait for run_marts, hence the
    # exclude (same reason as dbt_test_staging's). `path:models/marts
    # path:models/intermediate` is the generic-test half of the same rule: dbt's
    # eager indirect selection drags a yml test in when ANY model it refs is
    # selected (a mart `relationships` test with `to: ref('stg_locations')` has
    # a staging parent), so the pre-mart steps exclude every test DECLARED in a
    # higher layer's yml as well. See test_dbt_grocery_test_order.py.
    t_test_sources = BashOperator(
        task_id="dbt_test_sources",
        bash_command=DBT.format(
            cmd="test --select source:* --exclude tag:post_marts"
                " path:models/marts path:models/intermediate"),
        execution_timeout=timedelta(minutes=10),
    )

    t_test_staging = BashOperator(
        task_id="dbt_test_staging",
        # post_marts tests reference mart tables (cross-layer e2e asserts) —
        # excluded here so they can't race run_marts; they ride dbt_test_marts.
        # The two path excludes are the generic (yml) test half, and they are
        # load-bearing on a fresh slot (t_3e6f304e): `relationships_mart_online_
        # channel_daily_location_id__...ref_stg_locations_` and its fulfillment
        # twin are declared in models/marts/marts.yml but ref stg_locations as
        # their `to:` parent, so `--select staging` dragged BOTH into this step
        # by eager indirect selection and they errored on
        # `relation "mart.mart_online_channel_daily" does not exist` 2 min
        # before run_marts built it (pr-2/141, 2026-12-15 — the retry masked it
        # green on attempt 2, the fresh-slot race the retry hid).
        bash_command=DBT.format(
            cmd="test --select staging --exclude tag:post_marts"
                " path:models/marts path:models/intermediate"),
        execution_timeout=timedelta(minutes=10),
    )

    t_run_intermediate = BashOperator(
        task_id="run_intermediate",
        bash_command=DBT.format(cmd="run --select intermediate"),
        execution_timeout=timedelta(minutes=15),
    )

    # The stale-manifest guard (t_d6becfa5), run INSIDE this task and chained
    # ahead of the dbt call with `&&`, so a tree/manifest disagreement stops the
    # run in seconds instead of after the 30 minutes this task is pinned at.
    #
    # Why a guard at all, and why here. On CT107 (2026-10-04) run_marts hung for
    # the full 30 minutes on `mart_product_price_elasticity` while executing a
    # correlated subquery reading `stg_pos_price_history` — SQL that exists in no
    # commit after c4125774, against a view with zero indexes. The shipped model
    # materialises in 38.7 ms against the 988.68 s dbt reported, so the node was
    # not slow: it was running code that is not in the checkout. Nothing named
    # that, so from the outside it read as "the mart layer got slower".
    #
    # What is NOT the cause, so it is not re-fixed here: the artifact was not
    # sitting in `target/run/`. dbt writes that directory and never reads it back;
    # `target/` is gitignored, so no checkout can leave anything in it; and the
    # model file on disk was already clean (HEAD was 41e72b6c, which contains
    # c4125774). dbt executes each node's `raw_code` as held in
    # `target/partial_parse.msgpack`, and both hangs ran with dbt logging
    # `0 files changed, skipping parsing`. So the guard asserts the thing that
    # was actually false — that the manifest still describes the files on disk.
    # Details and the full measurement: docs/stale-manifest-guard.md.
    #
    # It must run BEFORE `dbt run`, and that ordering is load-bearing rather than
    # cosmetic: `dbt run` parses first, which rewrites the manifest from the
    # files on disk, so a guard placed after it would compare the manifest against
    # itself, agree with itself, and pass. `&&` is what turns a non-zero exit
    # into a failed task.
    t_run_marts = BashOperator(
        task_id="run_marts",
        bash_command=(
            "python /opt/airflow/dags/tools/check_manifest_matches_files.py"
            f" --project /opt/airflow/dbt/grocery && {DBT.format(cmd='run --select marts')}"
        ),
        execution_timeout=timedelta(minutes=30),
    )

    # The SCD2 layer (t_0c0e5528). Snapshots are a distinct dbt command —
    # `dbt run` never builds them and `dbt snapshot` is the only invocation that
    # does — so without this task the three snapshots would be built once by hand
    # and then never again: history would freeze at whatever the first manual run
    # captured, and `mart_labor_cost_as_of` would sit permanently at
    # rate_source='current_only'. Placing it AFTER staging and BEFORE marts is the
    # ordering the graph actually needs: a snapshot's `select from ref(...)` must
    # see a live staging view, and the mart that reads a snapshot must be built
    # after the snapshot it reads.
    #
    # `path:snapshots`, NOT `--select snapshots` and NOT `--select snap_*` —
    # both of those match ZERO nodes (verified on the test slot against dbt
    # 1.11.12: "The selection criterion 'snapshots' does not match any enabled
    # nodes", and `snap_` likewise). Unlike `staging`/`marts`/`intermediate`,
    # `snapshots` is not a dbt path FQN: it appears in dbt_project.yml under a
    # `snapshots:` CONFIG key, which is a different thing entirely, so a bare
    # `snapshots` selector resolves to nothing. The two forms that do work are
    # `--resource-type snapshot` (nodes only) and `path:snapshots` (nodes AND
    # their tests). `path:` is the one used here for both tasks: it picks up the
    # snapshots themselves and, for the test task, their schema tests.
    #
    # It is deliberately NOT in the same task as run_marts: dbt orders models
    # within one invocation, but snapshots and models are different node types in
    # different commands, so ordering between them is Airflow's job.
    #
    # Consequence worth stating: a wrong selector here does NOT fail. `dbt
    # snapshot --select <nothing>` exits 0 having built nothing, so the DAG would
    # go green every run with a frozen history. `dbt_test_snapshots` is what turns
    # that from silent into visible.
    t_run_snapshots = BashOperator(
        task_id="run_snapshots",
        bash_command=DBT.format(cmd="snapshot --select path:snapshots"),
        execution_timeout=timedelta(minutes=15),
    )

    t_test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=DBT.format(cmd="test --select marts tag:post_marts"),
        execution_timeout=timedelta(minutes=10),
    )

    # The snapshot's OWN tests run here, not in dbt_test_staging: they read the
    # `snapshot` schema, which the `staging` path selector does not reach (the same
    # gap that left 98 source-level tests unreachable before t_77692c68 added the
    # raw gate). Left unrun, a snapshot could quietly accumulate two open versions
    # per key — which the mart would then fan out on, doubling labor cost.
    #
    # `path:snapshots` for the same reason as run_snapshots above, and it also
    # picks up the two singular structural tests, which `ref()` the snapshots and
    # so hang off them.
    #
    # `--exclude tag:post_marts` (t_3e6f304e). Eager indirect selection pulls in
    # EVERY singular test that refs a selected snapshot, not only the snapshot's
    # own tests: `assert_mart_labor_cost_as_of_no_fanout` refs `snap_employees`
    # AND the two marts, so without the exclude it ran HERE — in parallel with
    # run_marts, 23 s before run_marts built them — and the first pipeline run on
    # a fresh slot died with `relation "mart.mart_employee_cost" does not exist`.
    # A test that reads a mart is a `post_marts` test and rides dbt_test_marts
    # (which selects `tag:post_marts` after run_marts); the snapshot step must
    # exclude the tag exactly like dbt_test_sources and dbt_test_staging do.
    # The path excludes keep a generic (yml) test declared in the marts layer —
    # which would be dragged in if it also refs a snapshot — out of this step.
    t_test_snapshots = BashOperator(
        task_id="dbt_test_snapshots",
        bash_command=DBT.format(
            cmd="test --select path:snapshots --exclude tag:post_marts"
                " path:models/marts path:models/intermediate"),
        execution_timeout=timedelta(minutes=10),
    )

    # `t_freshness` still GATES the pipeline: a stale source stops the run below
    # exactly as it did before this card. The recording task is deliberately
    # NOT in that chain — it is a leaf, so a failure to write history can never
    # block transforms, and a stale source can never suppress its own record.
    t_freshness >> t_test_sources >> staging_group >> t_run_intermediate >> t_run_snapshots
    t_freshness >> t_record_freshness
    staging_group >> t_test_staging
    t_run_snapshots >> t_run_marts >> t_test_marts
    t_run_snapshots >> t_test_snapshots
