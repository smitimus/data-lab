"""
test_support_ingest_contract.py — the support ingest's registry, asserted
=======================================================================

The DAG's docstrings make three load-bearing claims about its own configuration:

  1. Exactly SIX tables load incrementally, on the clocks the source actually
     serves: an insert clock (`created_at`, filtered by created_after/before) on
     all six, plus a STATE clock (`updated_at`) on the three whose rows are
     mutated in place. Every other table is `full` and names NO watermark.
  2. No table is a declared subset. `survey_surveys` used to be the one, because
     /support/surveys hard-coded `is_complete = TRUE`; the route now takes the
     parameter and the loader reads BOTH halves, so raw mirrors the relation.
  3. HR goes to `raw_support.hr_*`, NOT a shared `raw_hr`.

Each claim was a measurement. A measurement recorded only in a comment is a
measurement that stops being true silently: if someone promotes a table whose
route serves no clock, the loader pools a watermark on a backdated business
column and starts stranding 47-100% of that table on the second run — the exact
defect the old "everything is full" rule existed to prevent, arriving from the
other direction. So the claims are checked here, against the module itself, and a
mismatch names the table. This test needs no database and no API: it imports
support_ingest_api with airflow stubbed, which is the same trick the DAG
parse-check uses.

RUNNABLE, like every suite in this directory (t_bddc7add)
----------------------------------------------------------
This file used to be pytest-style with no `__main__`, so `python <file>` executed
the module and asserted NOTHING — a green line that verified nothing, and the
stack has no pytest to run it the other way either (`airflow-worker` has none:
`docker exec airflow-worker python -m pip list | grep -i pytest` is empty,
measured CT106 2026-12-07). It is now a plain-asserts script like its sibling
`test_support_load_order.py` (and `test_support_ingest_transition.py`): `main()`
calls every `test_*` function, prints one line per check and a `N passed, M
failed` tally, and exits 1 on any failure. The functions stay plain `test_*`
callables, so pytest still collects them on a machine that has one.

    python3 airflow/dags/tests/test_support_ingest_contract.py
    docker exec airflow-worker python /opt/airflow/dags/tests/test_support_ingest_contract.py

`dags/tests/run_all.py` is the single entrypoint for this whole directory; this
suite is in its `static` tier (no airflow, no psycopg2, no database, no network):

    python3 airflow/dags/tests/run_all.py                # the tiers CI blocks on
    docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --all
"""
from __future__ import annotations

import pathlib
import sys
import types

DAGS = pathlib.Path(__file__).resolve().parent.parent


def _load_module():
    """Exec support_ingest_api with airflow/psycopg2/requests stubbed.

    Importing for real would need the airflow package; stubbing keeps this a pure
    static check of the module's own configuration, which is what is under test.
    """
    path = DAGS / "support_ingest_api.py"
    src = path.read_text()

    class _Op:
        """Stand-in for PythonOperator. `>>` is Airflow's dependency operator.

        The DAG body wires two shapes and both must work here, because this stub is
        the only reason the registry can be asserted without importing airflow:
            task >> task   the REFERENCING_ROUTES wiring
            list >> task   the final `ingest_tasks >> verify`

        The second needs the left operand to support `>>`, and it cannot be given
        that: `ingest_tasks` is a plain `list` built in the DAG body and the
        builtin cannot be monkey-patched from inside the module's own namespace.
        So `_load_module` rewrites that one initialiser to a `_OpList` before
        exec'ing — a single, named textual substitution, asserted below so the
        rewrite cannot silently stop matching (which would turn into the confusing
        `TypeError: unsupported operand type(s) for >>` rather than a clear
        failure).
        """

        def __init__(self, *a, **kw):
            self.task_id = kw.get("task_id")
            self.__dict__.update(kw)

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    class _TaskGroup:
        def __init__(self, **kw):
            self.group_id = kw.get("group_id")

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _OpList(list):
        """A list that supports Airflow's `>>` on its left-hand side."""

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    # The one rewrite this loader needs. `ingest_tasks = []` becomes an _OpList so
    # the DAG body's final `ingest_tasks >> verify` does not raise. Asserted here
    # rather than assumed: if the DAG ever renames that variable this must fail
    # loudly at import, not as an opaque TypeError three lines later.
    _TASKS_INIT = "    ingest_tasks = []"
    assert _TASKS_INIT in src, (
        "support_ingest_api.py no longer contains `ingest_tasks = []` — this "
        "loader stubs Airflow's `>>` by rewriting that initialiser, so a rename "
        "must be reflected here (or the stub replaced) rather than silently "
        "breaking the module load."
    )
    src = src.replace(_TASKS_INIT, "    ingest_tasks = _OpList()")
    mod_globals: dict = {"_OpList": _OpList}

    pkg = types.ModuleType("airflow")
    pkg.__path__ = []
    ops = types.ModuleType("airflow.operators")
    ops.__path__ = []
    py = types.ModuleType("airflow.operators.python")
    py.PythonOperator = _Op
    utils = types.ModuleType("airflow.utils")
    utils.__path__ = []
    tg = types.ModuleType("airflow.utils.task_group")

    tg.TaskGroup = _TaskGroup
    for name, mod in (("airflow", pkg), ("airflow.operators", ops),
                      ("airflow.operators.python", py), ("airflow.utils", utils),
                      ("airflow.utils.task_group", tg)):
        sys.modules[name] = mod

    pd = types.ModuleType("pipeline_dag")

    class _Dag:
        def __init__(self):
            self.tasks = _OpList()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    pd.build_dag = lambda *a, **kw: _Dag()
    sys.modules["pipeline_dag"] = pd

    pa = types.ModuleType("pipeline_alerts")
    pa.alert_on_failure = lambda *a, **kw: None
    sys.modules["pipeline_alerts"] = pa

    psy = types.ModuleType("psycopg2")

    class _Err(Exception):
        pass

    psy.Error = _Err
    psy.extras = types.SimpleNamespace(execute_batch=lambda *a, **kw: None)
    sys.modules["psycopg2"] = psy
    sys.modules["psycopg2.extras"] = psy.extras

    rq = types.ModuleType("requests")
    rq.get = lambda *a, **kw: None
    rq.RequestException = Exception
    sys.modules["requests"] = rq

    mod = types.ModuleType("support_ingest_api")
    mod.__file__ = str(path)
    # Exec INTO the module's own __dict__ so TABLE_CONFIGS and friends are
    # attributes of the returned module. Passing a merged copy of the dict instead
    # would populate a throwaway namespace and every later access would raise
    # `module 'support_ingest_api' has no attribute 'TABLE_CONFIGS'`.
    mod.__dict__.update(mod_globals)
    exec(compile(src, str(path), "exec"), mod.__dict__)
    return mod


si = _load_module()


# ── 1. Exactly six deltas, on the clocks the routes serve ────────────────────

INCREMENTAL = {
    "support_tickets",
    "voice_calls",
    "chat_sessions",
    "chat_messages",
    "survey_surveys",
    "training_assignments",
}

# The subset of those whose rows are mutated in place, so a delta needs the
# state clock as well as the insert clock. Named here so a table cannot be
# demoted to a single-clock delta by deleting one line from STATE_CLOCKS.
MUTATED_IN_PLACE = {"support_tickets", "survey_surveys", "training_assignments"}


def test_exactly_the_six_interaction_routes_are_incremental():
    """Claim 1, and the most important assertion in this file.

    The six routes carry an insert clock (`created_at`, DEFAULT NOW(), written by
    the same statement as the row) and `created_after`/`created_before` to filter
    it (verisim 2fe5b37, t_d2f7dae5). Promoting anything else is a silent
    data-loss regression: the remaining eight routes project no clock at all, so
    the only column a watermark could use is business time, which the generator
    BACKDATES — measured stranded-row shares 47.1% (voice.calls.offered_dt) to
    100% (chat.messages.sent_dt) on the second run.
    """
    incremental = {c[0] for c in si.TABLE_CONFIGS if c[5] != "full"}
    assert incremental == INCREMENTAL, (
        f"incremental tables are {sorted(incremental)}, expected "
        f"{sorted(INCREMENTAL)}. A new one needs the source-side route parameter "
        f"(a clock AND its two filters) before it is promotable — see "
        f"INCREMENTAL_CANDIDATES for what the remaining routes still lack."
    )


def test_every_incremental_table_names_the_insert_clock_its_route_serves():
    for cfg in si.TABLE_CONFIGS:
        if cfg[5] == "full":
            # A `full` entry naming a watermark would read as "windowed" to the
            # next person editing the registry; the module also refuses it at
            # import, and this states it in the suite's own words.
            assert not any(cfg[6:9]), (
                f"{cfg[0]} is `full` but names watermark/params {cfg[6:9]}")
            continue
        assert cfg[5] == "incremental", f"{cfg[0]} has an unknown strategy {cfg[5]!r}"
        assert (cfg[6], cfg[7], cfg[8]) == ("created_at", "created_after",
                                           "created_before"), (
            f"{cfg[0]} watermarks on {cfg[6]!r} via {cfg[7]!r}/{cfg[8]!r}. Every "
            f"incremental support route exposes `created_at` filtered by "
            f"created_after/created_before; a business clock would be backdated "
            f"and strand rows."
        )


def test_the_mutated_tables_also_delta_on_their_state_clock():
    """The half everyone forgets: an insert clock alone returns a row's CURRENT
    state, so a resolve/answer/assignment transition never reaches the EDW. The
    three tables whose rows are UPDATEd in place must carry a state clock too."""
    state = {t for t in si.STATE_CLOCKS}
    assert state == MUTATED_IN_PLACE, (
        f"STATE_CLOCKS covers {sorted(state)}, expected {sorted(MUTATED_IN_PLACE)}. "
        f"Dropping an entry silently reverts that table to an insert-clock-only "
        f"delta, which loads every row in its pre-transition state forever.")
    for task_id, (clock, start, end) in si.STATE_CLOCKS.items():
        assert (clock, start, end) == ("updated_at", "updated_after", "updated_before"), (
            f"STATE_CLOCKS[{task_id!r}] is {(clock, start, end)}; the source "
            f"filters `updated_at >=` on updated_after/updated_before")


def test_incremental_candidates_are_all_still_full():
    """INCREMENTAL_CANDIDATES documents what each remaining table would need to
    become incremental. It is only meaningful while those tables are still
    `full`, and it is the list a reviewer reads before changing one — so a table
    that has been promoted must have been REMOVED from it, not left behind as
    stale advice."""
    by_name = {c[0]: c for c in si.TABLE_CONFIGS}
    for task_id, (clock, needs) in si.INCREMENTAL_CANDIDATES.items():
        assert task_id in by_name, (
            f"INCREMENTAL_CANDIDATES names {task_id!r}, which is not in "
            f"TABLE_CONFIGS — remove it or add the table"
        )
        assert by_name[task_id][5] == "full", (
            f"INCREMENTAL_CANDIDATES still lists {task_id!r}, which is now "
            f"{by_name[task_id][5]!r} — remove the stale entry"
        )
        assert clock and needs, (
            f"INCREMENTAL_CANDIDATES[{task_id!r}] must name both the clock it "
            f"would watermark on and the source-side change it needs"
        )


# ── 2. No declared subset: the surveys relation is mirrored whole ────────────

def test_source_partial_is_empty_and_surveys_reads_both_halves():
    """Claim 2. /support/surveys hard-coded `is_complete = TRUE` until verisim
    t_d2f7dae5 (measured 2026-10-04: the parameter did not exist and the total
    stayed pinned at 27,161 against a relation holding 27,356 — the missing rows
    being exactly the unanswered surveys). The route now takes `is_complete`, so
    the loader must read BOTH values: reading only the default would keep the
    declared subset (and with it the response-rate bias) while looking fixed.
    """
    assert si.SOURCE_PARTIAL == set(), (
        f"SOURCE_PARTIAL is {sorted(si.SOURCE_PARTIAL)}; no route serves a "
        f"declared subset any more. A shortfall on any table is a real failure "
        f"(a full load lost a page, or a delta lost a row inside its window)."
    )
    selectors = si.SELECTOR_PASSES.get("survey_surveys")
    assert selectors, "survey_surveys must read both is_complete halves"
    values = sorted(p.get("is_complete") for _, p in selectors)
    assert values == ["false", "true"], (
        f"survey_surveys selectors use is_complete={values}; both halves are "
        f"required for raw_survey.surveys to mirror the relation")



# ── 3. HR does not share grocery's raw_hr ────────────────────────────────────

def test_support_hr_lands_in_raw_support_not_raw_hr():
    """Claim 3, and the one that protects grocery's data.

    The card asked for a "shared raw_hr". Measured, the two industries' HR
    relations are the same table names over disjoint entities:

        grocery  locations.location_type = store|warehouse,  + store_sqft
        support  locations.location_type = contact_center|satellite, + seat_capacity
        grocery  employees.department    = bakery, deli, meat, produce, ...
        support  employees.department    = agent, team_lead, qa, training, management

    Both load HR as `full`, so a shared table would mean alternating pipelines
    truncating each other's rows. Asserting the schema here means the decision
    cannot be quietly reverted by editing one tuple.
    """
    hr_tables = [c for c in si.TABLE_CONFIGS if c[0].startswith("hr_")]
    assert hr_tables, "expected the support HR tables to be registered"
    for cfg in hr_tables:
        assert cfg[2] == "raw_support", (
            f"{cfg[0]} loads into {cfg[2]!r}, not 'raw_support'. raw_hr is "
            f"GROCERY's HR schema with different value domains (store|warehouse, "
            f"bakery|deli|...); sharing it would have the two full loads truncate "
            f"each other's rows. See the module docstring."
        )

    # And nothing at all may be written to any grocery-owned raw schema.
    GROCERY_OWNED = {"raw_hr", "raw_pos", "raw_inv", "raw_pricing",
                     "raw_timeclock", "raw_ordering", "raw_fulfillment",
                     "raw_transport", "raw_online"}
    offending = sorted({c[2] for c in si.TABLE_CONFIGS} & GROCERY_OWNED)
    assert not offending, (
        f"the support loader writes into grocery-owned schema(s) {offending}. The "
        f"two industries share an EDW database but no raw schema."
    )


# ── Registry self-consistency (the module asserts most of this at import) ─────

def test_source_relations_cover_every_table():
    assert sorted(si.SOURCE_RELATIONS) == sorted(c[0] for c in si.TABLE_CONFIGS)


def test_referencing_routes_name_real_routes():
    names = {c[0] for c in si.TABLE_CONFIGS}
    for child, parent in si.REFERENCING_ROUTES:
        assert child in names, f"REFERENCING_ROUTES child {child!r} is not a route"
        assert parent in names, f"REFERENCING_ROUTES parent {parent!r} is not a route"


def test_source_identities_are_distinct():
    """The lock namespace must not collide with grocery's, or the two pipelines
    would serialise against each other over tables they do not share."""
    assert si.INGEST_LOCK_NAMESPACE != 0x646C6974, (
        "the support ingest shares grocery's advisory-lock namespace; the two "
        "pipelines would block each other over unrelated tables"
    )


def test_no_support_table_uses_a_shared_hr_route_shape():
    """There is no /support/hr/* route. HR is served by the industry-generic
    /support/hr/... paths (verisim t_b63e7b21 generalised grocery's HR routes).
    If a future edit points at `/support/hr/employees`, it will 404 against a live
    support API and the failure names a route, not a table."""
    for cfg in si.TABLE_CONFIGS:
        if cfg[0].startswith("hr_"):
            assert cfg[1].startswith("/support/hr/"), (
                f"{cfg[0]} uses {cfg[1]!r}; the support HR routes are the "
                f"industry-generic '/support/hr/*' forms"
            )


# ── runner ─────────────────────────────────────────────────────────────────
#
# Why a runner and not pytest (t_bddc7add): this stack has NO pytest — not in
# `airflow-worker`, not on the host checkout — so a module of `test_*` functions
# with no `__main__` is a file nothing executes. `python <file>` imports it,
# asserts nothing, and exits 0: green, silent, and worthless. This block is what
# makes the file's own claims RUN. It is the same shape as
# `test_support_ingest_transition.py`'s and `test_support_load_order.py`'s:
# plain asserts, a per-check line, a tally, exit 1 on any failure.
#
# The functions stay `test_*` callables on purpose — pytest collects them
# wherever it exists — but nothing here DEPENDS on pytest. `run_all.py` in this
# directory is the battery: it runs this file plus its 33 siblings and prints
# `N passed, M failed`.

def main() -> int:
    checks = sorted(
        (name, fn) for name, fn in globals().items()
        if name.startswith("test_") and callable(fn)
    )
    assert checks, (
        "no test_* functions found — this runner would report a green suite that "
        "asserted nothing, which is the exact defect t_bddc7add filed"
    )
    passed, failed = 0, []
    for name, fn in checks:
        try:
            fn()
        except AssertionError as exc:
            failed.append(name)
            print(f"FAIL {name}: {exc}")
        except Exception as exc:          # a raise IS a failure here
            failed.append(name)
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
        else:
            passed += 1
            print(f"ok   {name}")

    print(f"\n{passed} passed, {len(failed)} failed")
    if failed:
        print("failed:", failed)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())