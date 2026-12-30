"""
Support dbt DAG
===============
Transforms the support raw_* schemas → staging → intermediate → marts via dbt.

Task flow:
  check_source_freshness → dbt_test_sources      (raw-layer contract gate)
    → run_staging → dbt_test_staging
    → run_intermediate → dbt_test_intermediate
    → run_marts → dbt_test_marts

Schedule: None — its ONLY trigger is `support_complete_pipeline` (the support
umbrella, daily 04:00 UTC: source readiness → `support_ingest_api` → this DAG →
`seed_support_dashboard`),
which the provisioning path arms on every slot as part of `ARMED_DAGS`. A manual
trigger still works; the umbrella is what keeps `mart_support_*` fresh (t_f0d87e47).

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
#
# LAYER SELECTION IS BY PATH, AND THAT IS LOAD-BEARING (t_d6241414)
# -----------------------------------------
# dbt binds a generic (yaml) test to the FILE that declares it: the test node's
# fqn starts with that yml's directory. Every int and mart column test used to be
# declared in models/staging/staging.yml, so `dbt test --select staging` selected
# every test declared in that one file — measured on test/107 (2026-12-07,
# data-lab b40b334): the int and mart column tests included, and every one of them
# failed `Database Error: relation ... does not exist` on a slot whose marts were
# not built. Because this DAG gates run_intermediate and run_marts behind that
# step, such a slot could never finish a run. No count is typed here on purpose:
# the dated measurement lives in the completion record, and a number in this file
# would rot exactly the way the old `description=` did (t_3c8e36ba).
#
# Two changes together, because neither is sufficient alone:
#   1. the schema yml is split per layer (models/staging/staging.yml for stg_*,
#      models/intermediate/intermediate.yml, models/marts/marts.yml). Only the
#      split can stop a path selector matching another layer's tests:
#      `--select path:models/staging` against the old single-file layout still
#      selected every test in the project (measured, same run).
#   2. a singular test that reads a model ABOVE the staging layer carries a tag
#      naming that layer (`post_intermediate` / `post_marts`) and a test step
#      excludes every tag above its own layer. dbt's eager indirect selection
#      pulls a singular test in when ANY model it refs is selected, so the split
#      alone still let `assert_support_survey_interaction_resolves` (staging AND
#      intermediate) into the staging step. Grocery documents the same mechanism
#      for its mart-reading tests (airflow/dbt/grocery/AGENTS.md, "Cross-layer
#      tests carry tags=['post_marts']"); support needs one tag per layer because
#      it tests three layers in sequence.
# `dags/tests/test_dbt_layer_test_order.py` is the guard: it resolves each test
# step's selectors against the files on disk and the task graph, and fails if a
# step can reach a model it has not built yet, if a layer's yml is selected by no
# step at all, or if a step uses a selector shape it cannot resolve.
LAYER = "path:models/{}"
# Exclusions, one per pre-mart step: everything tagged with a layer the step has
# not built yet. Written out rather than derived, because a dbt tag expression is
# a string the guard has to be able to read back.
EXCLUDE_ABOVE_STAGING = "--exclude tag:post_intermediate tag:post_marts"
EXCLUDE_ABOVE_INTERMEDIATE = "--exclude tag:post_marts"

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
            bash_command=DBT.format(cmd="run --select " + LAYER.format("staging")),
            execution_timeout=timedelta(minutes=15),
        )

    t_test_staging = BashOperator(
        task_id="dbt_test_staging",
        # `path:models/staging` + the tag exclusions: only this layer's own tests,
        # and no singular test that reads a layer this step has not built. See
        # "LAYER SELECTION IS BY PATH" above (t_d6241414).
        bash_command=DBT.format(
            cmd="test --select " + LAYER.format("staging") + " "
                + EXCLUDE_ABOVE_STAGING),
        execution_timeout=timedelta(minutes=10),
    )

    t_run_intermediate = BashOperator(
        task_id="run_intermediate",
        bash_command=DBT.format(cmd="run --select " + LAYER.format("intermediate")),
        execution_timeout=timedelta(minutes=15),
    )

    # The intermediate layer gets its OWN test step now that its column tests no
    # longer live in staging.yml. Without this, splitting the yml would have
    # silently dropped them from every selection: `dbt_test_marts` selects the mart
    # path (and every singular test), and an int model is an ANCESTOR of the marts,
    # not a descendant, so `marts+` never reached it. Running here is also where
    # they belong — after run_intermediate, before anything reads the layer again.
    t_test_intermediate = BashOperator(
        task_id="dbt_test_intermediate",
        bash_command=DBT.format(
            cmd="test --select " + LAYER.format("intermediate") + " "
                + EXCLUDE_ABOVE_INTERMEDIATE),
        execution_timeout=timedelta(minutes=10),
    )

    t_run_marts = BashOperator(
        task_id="run_marts",
        bash_command=DBT.format(cmd="run --select " + LAYER.format("marts")),
        execution_timeout=timedelta(minutes=20),
    )

    # Runs the mart tests AND every singular test under tests/ — that whole
    # directory, no count: the number moved from 8 to 9 when
    # assert_support_abandon_rate_definition landed and this comment went stale
    # (t_3c8e36ba). `dags/tests/test_manifest_vs_docs.py` now fails if a
    # singular test exists that is not named below, so a new test updates this
    # list instead of silently outgrowing it. They span layers by design, so the
    # ones that read a non-staging model carry `tags=['post_marts']` and the two
    # pre-mart steps exclude that tag — which is what stops them being pulled
    # into a step whose layer is not built yet (t_d6241414).
    #   assert_support_abandon_rate_definition             reads 1 mart (the scorecard)
    #   assert_support_mart_percentages_within_bounds      reads every mart_support_* (7 marts)
    #   assert_support_resolution_rates_ordered            reads 1 mart (the rate pair)
    #   assert_support_voice_abandonment_has_no_agent      reads 1 intermediate model
    #   assert_support_survey_interaction_resolves         reads staging + intermediate
    #   assert_support_answer_times_match_answered         reads staging
    #   assert_support_survey_scores_in_band               reads staging
    #   assert_support_ticket_intervals_not_negative       reads staging
    #   assert_support_customer_comments_have_no_employee  reads staging
    #   assert_support_voice_inbound_sla_recomputes        reads staging + 1 mart (the inbound ACD SLA columns)
    #   assert_support_category_mix_reconciles             reads 1 mart (category mix) + staging
    #   assert_support_customer_value_reconciles           reads 1 mart (customer value) + staging
    t_test_marts = BashOperator(
        task_id="dbt_test_marts",
        # After run_marts, so this is the one step allowed to select everything:
        # the mart layer's own yml tests AND every singular test under tests/,
        # tagged or not — `path:tests` is that whole directory.
        bash_command=DBT.format(
            cmd="test --select " + LAYER.format("marts") + " path:tests"),
        execution_timeout=timedelta(minutes=15),
    )

    # The dependency chain, in the order the layer contract requires:
    #   freshness → sources tested → staging built → staging tested
    #             → intermediate built → intermediate tested
    #             → marts built → marts tested
    t_freshness >> t_test_sources >> staging_group >> t_test_staging
    t_test_staging >> t_run_intermediate >> t_test_intermediate
    t_test_intermediate >> t_run_marts >> t_test_marts