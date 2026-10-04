"""
test_support_ingest_contract.py — the support ingest's registry, asserted
=======================================================================

The DAG's docstrings make three load-bearing claims about its own configuration:

  1. EVERY table is a `full` reload, because no /support route projects an insert
     clock and the generator backdates business time while mutating rows in place.
  2. `survey_surveys` is the ONLY declared subset, because /support/surveys
     hard-codes `is_complete = TRUE`.
  3. HR goes to `raw_support.hr_*`, NOT a shared `raw_hr`.

Each is a measurement taken on 2026-10-04 against a live support source. A
measurement recorded only in a comment is a measurement that stops being true
silently: if someone promotes a table to `incremental` because it "looks
append-only", or points the loader back at a shared raw_hr, nothing in the
pipeline would fail — it would just start stranding 47-100% of the interaction
tables on the second run, which is the exact defect the claim exists to prevent.

So the claims are checked here, against the module itself, and a mismatch names
the table. This test needs no database and no API: it imports support_ingest_api
with airflow stubbed, which is the same trick the DAG parse-check uses.
"""
from __future__ import annotations

import ast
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


# ── 1. Every table is a full reload ──────────────────────────────────────────

def test_every_table_is_a_full_reload():
    """Claim 1, and the most important assertion in this file.

    An incremental table here would watermark on a business-time column that the
    source both BACKDATES and then UPDATEs in place, with no insert clock exposed
    by any route. Measured stranded-row counts on dev 2026-10-04 (rows a
    [max(column), now] window can never reach again):

        chat.sessions.started_dt        100.0%
        chat.messages.sent_dt           100.0%
        survey.surveys.sent_dt          100.0%
        training.assignments.assigned_dt  97.4%
        voice.calls.offered_dt           47.1%
        support.ticket_actions.created_dt  0.07%
        support.tickets.created_dt         0.01%

    Promoting a table without first adding the source-side route parameter is a
    silent data-loss regression, so it fails here by name.
    """
    incremental = sorted(c[0] for c in si.TABLE_CONFIGS if c[5] != "full")
    assert not incremental, (
        f"{incremental} is/are configured as an incremental load. No /support route "
        f"projects an insert clock, so a watermark would be taken on a business-time "
        f"column the source backdates and mutates in place — measured to strand "
        f"47-100% of the interaction tables. Before promoting one, add the "
        f"source-side route parameter and a row to INCREMENTAL_CANDIDATES."
    )


def test_incremental_candidates_are_all_still_full():
    """INCREMENTAL_CANDIDATES documents what each table would need to become
    incremental. It is only meaningful while those tables are still `full`, and it
    is the list a reviewer reads before changing one — so a table that has been
    promoted must have been REMOVED from it, not left behind as stale advice."""
    names = {c[0] for c in si.TABLE_CONFIGS}
    for task_id, (clock, needs) in si.INCREMENTAL_CANDIDATES.items():
        assert task_id in names, (
            f"INCREMENTAL_CANDIDATES names {task_id!r}, which is not in "
            f"TABLE_CONFIGS — remove it or add the table"
        )
        assert clock and needs, (
            f"INCREMENTAL_CANDIDATES[{task_id!r}] must name both the clock it "
            f"would watermark on and the source-side change it needs"
        )


# ── 2. Exactly one declared subset ───────────────────────────────────────────

def test_source_partial_is_exactly_the_survey_table():
    """Claim 2. /support/surveys hard-codes `is_complete = TRUE` and exposes no
    parameter to lift it (measured 2026-10-04: `is_complete`, `complete`,
    `include_incomplete` each tried; the total stayed pinned at 27,161 against a
    source holding 27,356, and all 195 missing rows have nps_score IS NULL).

    A shortfall against this set is REPORTED, never failed. Any other entry would
    be an unreviewed claim that a shortfall is acceptable somewhere it may not be.
    """
    assert si.SOURCE_PARTIAL == {"survey_surveys"}, (
        f"SOURCE_PARTIAL is {sorted(si.SOURCE_PARTIAL)}; the only measured subset "
        f"is {{'survey_surveys'}}. Every other route mirrors its relation, so a "
        f"shortfall there is a real load failure and must fail the run."
    )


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