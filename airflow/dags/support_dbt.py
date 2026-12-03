"""
Support dbt DAG
===============
Transforms the support raw_* schemas → staging → intermediate → marts via dbt.

Task flow:
  check_source_freshness → dbt_test_sources      (raw-layer contract gate)
    → run_staging → dbt_test_staging
    → run_intermediate → run_marts → dbt_test_marts

Schedule: None — trigger manually, or via support_complete_pipeline once the
support source is deployed as a stack.

Project: airflow/dbt/support/ (a separate dbt project from grocery, with its own
profile — see airflow/dbt/profiles.yml → `support:`). It shares the `grocery` EDW
database; the isolation boundary is the raw SCHEMA.

Why this DAG exists separately from grocery_dbt rather than as a branch of it
----------------------------------------
grocery_dbt's stages are grocery's names, its project directory and its dbt
selectors (`staging` resolving inside airflow/dbt/grocery). Adding a second
industry to it would mean every task's command becomes a two-project branch, and
the one thing a DAG should make obvious — which project, which layer — becomes a
parameter. A second DAG keeps each industry's build legible on the Airflow page,
and the two cannot fail each other: grocery's `--select staging` cannot reach a
support model because support models live in a different dbt project entirely.

The raw-layer contract gate runs FIRST, before any transform
----------------------------------------
The source-level tests declared under `sources:` in models/sources.yml hang off
SOURCE nodes, so no path selector (`staging`, `marts`) can ever reach them —
grocery hit this as t_77692c68, where 98 of 608 tests sat in no DAG selection and
had never run. They read raw_* only, so they cannot race the layers they inspect,
and a broken raw layer should stop the run before it spends minutes building marts
on top of it.

Note this is the FIRST thing that can fail for the support project specifically:
support_ingest_api is a separate DAG, so a support run can start before its
ingest has ever run, and every raw schema is missing. `dbt_test_sources` fails
with the missing relation, which is the honest first signal.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

from pipeline_dag import build_dag

# The support project has its OWN profiles entry (`support:` in
# airflow/dbt/profiles.yml) but shares the same --profiles-dir, so only the project
# path differs from grocery_dbt's DBT constant.
DBT = (
    "cd /opt/airflow/dbt/support && dbt {cmd} --profiles-dir /opt/airflow/dbt --no-use-colors"
)

# ONE invocation per layer, for the same reason grocery_dbt gives
# (t_b48af51f): dbt-postgres rebuilds a VIEW as
#     alter view staging.x rename to x__dbt_backup; create view ...; drop ... cascade;
# and a dependent view FOLLOWS THE RENAME onto the backup, so the trailing CASCADE
# deletes it. `dags/tests/test_dbt_staging_order.py` enforces the same rule for
# grocery; support's staging layer has no staging→staging ref today (every staging
# model is 1:1 with a source table, which is the layer's contract), so this is
# prevention rather than a fix.
STAGING_SELECT = "staging"

default_args = {}

# No counts in the description, deliberately (t_3c8e36ba). It used to restate
# the layer sizes and how many singular tests there were, and claimed those
# numbers were "derived from the manifest" — while the manifest held nine and the
# description said eight: hand-typed, never re-derived, and the "derived" claim is
# what made it dangerous, because a reader trusts it. Deriving them at import is
# not the fix either: target/manifest.json is gitignored, so a DAG that reads it
# cannot import on a fresh deploy. The project's sizes live in exactly one place
# that IS checked against the manifest, airflow/dbt/support/README.md, and the
# checker is dags/tests/test_manifest_vs_docs.py (which also fails if this file
# restates a count, as a digit or as a word).
with build_dag(
    dag_id="support_dbt",
    description=(
        "dbt transform support raw → staging → intermediate → marts "
        "(dbt-resolved dependencies; layer and test sizes are not restated "
        "here — see airflow/dbt/support/README.md, which the manifest guard "
        "keeps honest)"
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    # LOAD-BEARING (t_657cebc3): the marts are rebuilt wholesale every run, so two
    # concurrent runs would destroy each other's output.
    max_active_runs=1,
    max_active_tasks=4,
    tags=["support", "dbt"],
) as dag:

    t_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=DBT.format(cmd="source freshness"),
        execution_timeout=timedelta(minutes=5),
    )

    # Raw-layer contract gate, before any transform. See the module docstring.
    t_test_sources = BashOperator(
        task_id="dbt_test_sources",
        bash_command=DBT.format(cmd="test --select source:*"),
        execution_timeout=timedelta(minutes=10),
    )

    with TaskGroup(group_id="staging") as staging_group:
        BashOperator(
            task_id="run_staging",
            bash_command=DBT.format(cmd=f"run --select {STAGING_SELECT}"),
            execution_timeout=timedelta(minutes=15),
        )

    t_test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=DBT.format(cmd="test --select staging"),
        execution_timeout=timedelta(minutes=10),
    )

    t_run_intermediate = BashOperator(
        task_id="run_intermediate",
        bash_command=DBT.format(cmd="run --select intermediate"),
        execution_timeout=timedelta(minutes=15),
    )

    t_run_marts = BashOperator(
        task_id="run_marts",
        bash_command=DBT.format(cmd="run --select marts"),
        execution_timeout=timedelta(minutes=20),
    )

    # Runs the mart tests AND every singular test under tests/ — that whole
    # directory, no count: the number moved from 8 to 9 when
    # assert_support_abandon_rate_definition landed and this comment went stale
    # (t_3c8e36ba). `dags/tests/test_manifest_vs_docs.py` now fails if a
    # singular test exists that is not named below, so a new test updates this
    # list instead of silently outgrowing it. They span layers by design, which
    # is why they cannot ride dbt_test_staging: the cross-layer ones would race
    # the marts they inspect.
    #   assert_support_abandon_rate_definition             reads 1 mart (the scorecard)
    #   assert_support_mart_percentages_within_bounds      reads 5 marts
    #   assert_support_resolution_rates_ordered            reads 1 mart (the rate pair)
    #   assert_support_voice_abandonment_has_no_agent      reads 1 intermediate model
    #   assert_support_survey_interaction_resolves         reads staging + intermediate
    #   assert_support_answer_times_match_answered         reads staging
    #   assert_support_survey_scores_in_band               reads staging
    #   assert_support_ticket_intervals_not_negative       reads staging
    #   assert_support_customer_comments_have_no_employee  reads staging
    t_test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=DBT.format(cmd="test --select marts+ path:tests"),
        execution_timeout=timedelta(minutes=15),
    )

    # The dependency chain, in the order the layer contract requires:
    #   freshness → sources tested → staging built → staging tested
    #             → intermediate → marts → marts tested
    t_freshness >> t_test_sources >> staging_group >> t_test_staging
    t_test_staging >> t_run_intermediate >> t_run_marts >> t_test_marts