#!/usr/bin/env python3
"""Negative control for the customer tests (t_40202f8f's five plus the soft
SEMA-14 companion split out of them in t_7dfdbc73).

A guard that cannot be shown to fail is not a guard. This runs each
`assert_customer_*` against a purpose-built EDW state where the finding it
exists to catch is actually present, and requires it to return rows.

ONE FILE, SEVERAL ARMS. A singular test can carry several `union all` branches,
and a seed that fires one branch says nothing about the others — measured on
`assert_customer_households_resolve` before t_4e95e354, where the seed returned
exactly one row (HARD-29) while the card-with-no-household arm silently matched
nothing. That seed now returns one row per arm and the control prints the
`failure_kind` of each, so "this file is live" means every arm is.

THE STATE IT BUILDS. CT107 has no `pos.customers` (its source predates verisim
t_2ffb43a0), so on the real slot every one of these tests is vacuous — which is
correct behaviour but proves nothing about whether they can fail. To make them
fire without a data-dir re-bootstrap, the control points the tests at synthetic
relations in a scratch schema by swapping the `ref()` target: each test is
re-written in-memory so `stg_pos_customers` becomes `ctl_customers` and
`stg_pos_loyalty_members` becomes `ctl_members`, which the control populates
with the defect. Nothing in the repo is modified.

`{{ config(...) }}` IS STRIPPED. dbt renders the tier declaration itself and it
never reaches the warehouse, but this control sends the file text straight to
psycopg2 — `{{ config(severity='warn') }}` would be a syntax error there. The
first test in this set to carry a config block was the split-out soft arm
(t_7dfdbc73); `rewrite()` drops every config block before the ref substitution,
so the control keeps testing the SQL and not the file's metadata.

Run inside an airflow container that can reach the EDW (psycopg2 is already a
dependency of the ingest DAG):

    docker cp airflow/dbt/grocery/tools/check_customer_tests_are_live.py <slot>:/tmp/
    docker exec airflow-worker python3 /tmp/check_customer_tests_are_live.py

Exit 0 = every test returned rows for the defect it exists to catch. Exit 1 = at
least one returned nothing, which means that guard is decorative.

It creates and drops its own `ctl_customers` / `ctl_members` / `ctl_households`
relations and touches nothing else in the warehouse. The test sources are read
from `TESTS_DIR`, which defaults to the dbt `tests/` directory relative to
this file — so run it from the repo, or override `TESTS_DIR`.
"""
import importlib.util
import os
import pathlib
import re
import sys

# The test sources, found relative to this file rather than hard-coded to a
# scratch path, so the control runs from the repo as committed. Overridable
# because the container copy at /tmp/ has no repo around it.
TESTS_DIR = pathlib.Path(os.environ.get("TESTS_DIR", "")) if os.environ.get(
    "TESTS_DIR") else pathlib.Path(__file__).resolve().parents[1] / "tests"

# The EDW credential has ONE owner: `airflow/dags/tools/edw.py` (t_e80cce98). This
# control used to build a fourth connection dict of its own — host/port/user plus
# `os.environ.get("POSTGRES_PASSWORD", "")` — which is how t_521f96b2's rotation
# reached three consumers and missed this one. It is run as a COPY at /tmp/ inside
# airflow-worker (see the docstring), so the owner is found by layout first, then
# at the container's dags mount. Never by copying the credential here.
#
# The layout candidate is computed lazily: a copy at `/tmp/check_…py` (the
# documented invocation, see the docstring and README) has no repo above it, so
# `parents[3]` would raise IndexError at IMPORT time — before `load_edw()` could
# fall back to the dags mount. Measured on the dev slot: the documented
# `docker cp … /tmp/` + `docker exec … python3 /tmp/…` failed with
# `IndexError: 3`, so the control was not runnable standalone at all.
def _layout_tools():
    """`airflow/dags/tools` when this file sits at its in-repo depth, else None."""
    here = pathlib.Path(__file__).resolve()
    if len(here.parents) <= 3:          # /tmp/x.py and shallower: no repo above
        return None
    return here.parents[3] / "dags" / "tools"


EDW_TOOLS_CANDIDATES = tuple(
    candidate for candidate in (
        # repo layout: airflow/dbt/grocery/tools/this_file -> airflow/dags/tools
        _layout_tools(),
        pathlib.Path(os.environ.get("EDW_TOOLS_DIR") or "/opt/airflow/dags/tools"),
    ) if candidate is not None
)


def load_edw():
    """Import `tools/edw.py` from the first candidate that has it.

    Returns ``(module, reason)``: the module, or ``None`` and why it could not be
    found. A missing owner is a refusal, not a fallback to a local credential.
    """
    for tools_dir in EDW_TOOLS_CANDIDATES:
        path = tools_dir / "edw.py"
        if not path.is_file():
            continue
        spec = importlib.util.spec_from_file_location("edw", path)
        if spec is None or spec.loader is None:
            return None, f"{path} is not an importable python file"
        module = importlib.util.module_from_spec(spec)
        sys.modules.setdefault("edw", module)
        spec.loader.exec_module(module)
        return module, str(path)
    return None, "no edw.py under " + ", ".join(str(p) for p in EDW_TOOLS_CANDIDATES)

TESTS = {
    # test name -> (source staging columns it selects, seed rows for the defect)
    "assert_customer_households_resolve": "all three arms at once: a card naming "
                                          "a household not in the dimension "
                                          "(HARD-29), a card with no household "
                                          "while the dimension is populated, and a "
                                          "household with no card (SEMA-15)",
    "assert_customer_household_size_is_not_card_count": "household_size (2) "
                                                        "below its card count (5) (SEMA-14)",
    "assert_customer_card_count_is_not_far_above_household_size":
        "card count (9) more than 4x the household size (2) — the soft SEMA-14 "
        "arm, split out of the SEMA-14 test in t_7dfdbc73",
    "assert_customer_dimension_is_not_silently_empty": "dimension EMPTY while "
                                                       "cards carry households (failed load)",
    "assert_customer_rollup_reconciles": "the rollup disagrees with the cards",
    "assert_customer_household_grain_is_honest": "a household keyed on NULL "
                                                 "(the anonymous-shopper mega-household)",
}

# The two relations each test reads, rewritten to the control's scratch tables.
REFS = {
    "stg_pos_customers": "ctl_customers",
    "stg_pos_loyalty_members": "ctl_members",
    "int_customer_household": "ctl_households",
}


def rewrite(sql: str) -> str:
    """Point every `ref()` at the control's scratch relations."""
    # `config()` is dbt metadata and never reaches the warehouse, but this control
    # sends the file text to psycopg2 verbatim — so the block has to go, or a test
    # that declares its own severity is a syntax error here (t_7dfdbc73).
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    for real, ctl in REFS.items():
        sql = sql.replace("{{ ref('%s') }}" % real, "ctl_%s" % ctl[4:])
        sql = sql.replace('{{ ref("%s") }}' % real, "ctl_%s" % ctl[4:])
    # `int_customer_household` is referenced by name only in the grain test; the
    # control supplies its own relation for it.
    return sql


DDL_MEMBERS = """
drop table if exists ctl_members;
create table ctl_members (
    member_id text primary key,
    customer_id text,
    customer_id_available boolean,
    signup_date date,
    tier text,
    points_balance integer,
    first_name text,
    last_name text,
    email text,
    full_name text,
    _extracted_at text
);
"""

DDL_CUSTOMERS = """
drop table if exists ctl_customers;
create table ctl_customers (
    customer_id text primary key,
    age_band text,
    household_size integer,
    segment text,
    loyalty_member_count bigint,
    first_signup_date date,
    source_relation_available boolean,
    _extract_source text,
    _extracted_at text
);
"""

DDL_HOUSEHOLDS = """
drop table if exists ctl_households;
create table ctl_households (
    -- NOT a primary key, and that is deliberate: `customer_id` being NULL is
    -- the very defect assert_customer_household_grain_is_honest exists to
    -- catch (the anonymous-shopper mega-household), so a PK here would reject
    -- the defect before the test could see it. The first version of this
    -- control did exactly that and failed with
    -- `null value in column "customer_id" violates not-null constraint`.
    customer_id text,
    age_band text,
    household_size integer,
    segment text,
    loyalty_member_count bigint,
    first_signup_date date,
    first_purchase_date date,
    last_purchase_date date,
    transaction_count bigint,
    active_days bigint,
    lifetime_spend numeric,
    avg_transaction_value numeric,
    has_attributed_activity boolean,
    recency_days integer,
    dimension_present boolean
);
"""


def seed(conn, defect: str):
    """Populate the scratch relations with the state that must FAIL."""
    cur = conn.cursor()
    cur.execute(DDL_MEMBERS)
    cur.execute(DDL_CUSTOMERS)
    cur.execute(DDL_HOUSEHOLDS)

    if defect == "card without a household":
        # ALL THREE ARMS OF ONE FILE, so the control proves the file and not just
        # its first branch. Measured before t_4e95e354: this seed returned 1 row
        # (`customer_id_unresolvable`) because the comment here CLAIMED the
        # card-with-no-household arm "also fires" while no seeded card had a NULL
        # customer_id — an assertion nobody exercised. Each row below names one arm:
        #
        #   m2 -> hh-ghost  card names a household the dimension does not hold
        #   m3 -> NULL      card with no household, dimension populated (the arm
        #                   the file used to call "reported rather than failed")
        #   hh-orphan       household in the dimension with no card at all
        #
        # `hh-real` exists and holds `m1` so the "no household" arms are judged
        # against a POPULATED dimension: with an empty dimension the whole test is
        # vacuous by design, which is the FIRST version's mistake.
        cur.execute("""
            insert into ctl_customers values
              ('hh-real', '35_44', 4, 'family_stock_up', 1, date '2026-01-01',
               true, 'pos.customers', '2026-10-04'),
              ('hh-orphan', '25_34', 2, 'value_seeker', 0, date '2026-01-01',
               true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-real', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-ghost', true, date '2026-02-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04'),
              ('m3', null, true, date '2026-03-01', 'gold', 10, 'E', 'F',
               'e@f.g', 'E F', '2026-10-04')
        """)
    elif defect == "dimension empty":
        # The failed-load shape: cards attribute to households, the dimension
        # holds NONE of them. Branch 1 of
        # assert_customer_dimension_is_not_silently_empty fires on this.
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-real', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-ghost', true, date '2026-02-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "household_size_is_not_card_count":
        # SEMA-14: 2 people, 5 cards.
        cur.execute("""
            insert into ctl_customers values
              ('hh-big', '45_54', 2, 'value_seeker', 5, date '2026-01-01',
               true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-big', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-big', true, date '2026-01-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04'),
              ('m3', 'hh-big', true, date '2026-01-01', 'gold', 10, 'E', 'F',
               'e@f.g', 'E F', '2026-10-04'),
              ('m4', 'hh-big', true, date '2026-01-01', 'gold', 10, 'G', 'H',
               'g@h.i', 'G H', '2026-10-04'),
              ('m5', 'hh-big', true, date '2026-01-01', 'gold', 10, 'I', 'J',
               'i@j.k', 'I J', '2026-10-04')
        """)
    elif defect == "card count far above household size":
        # The soft arm: 2 people, 9 cards. Deliberately over the 4x bound and NOT
        # over the load-bearing one, so only this arm can fire. `staging` carries
        # the card count as a column of the customer row, so no member rows are
        # needed for this predicate.
        cur.execute("""
            insert into ctl_customers values
              ('hh-many', '25_34', 2, 'value_seeker', 9, date '2026-01-01',
               true, 'pos.customers', '2026-10-04')
        """)
    elif defect == "rollup disagrees":
        cur.execute("""
            insert into ctl_customers values
              ('hh-1', '25_34', 3, 'convenience', 7, date '2026-06-01',
               true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-1', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-1', true, date '2026-05-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "household keyed on NULL":
        cur.execute("""
            insert into ctl_households values
              (null, '25_34', 4, 'value_seeker', 3, date '2026-01-01',
               date '2026-02-01', date '2026-09-01', 40, 12, 1234.56, 30.86,
               true, 3, true),
              ('hh-ok', '45_54', 2, 'value_seeker', 1, date '2026-01-01',
               date '2026-02-01', date '2026-09-01', 3, 2, 90.00, 30.00,
               true, 3, true)
        """)
    conn.commit()


def main() -> int:
    failures = []
    if not TESTS_DIR.is_dir():
        print(f"FAIL TESTS_DIR does not exist: {TESTS_DIR} — set it to the dbt "
              f"tests/ directory")
        return 1
    edw, where = load_edw()
    if edw is None:
        print(f"FAIL the EDW credential owner is not reachable: {where}. Run this "
              f"inside airflow-worker (where dags/tools is mounted), or point "
              f"EDW_TOOLS_DIR at the tools/ directory — there is no local "
              f"credential fallback.")
        return 1
    try:
        conn = edw.connect()
    except edw.EdwCredentialError as exc:
        print(f"FAIL {exc}")
        return 1
    print(f"EDW connection resolved by {where}")
    try:
        for name, what in TESTS.items():
            defect = {
                "assert_customer_households_resolve": "card without a household",
                "assert_customer_household_size_is_not_card_count":
                    "household_size_is_not_card_count",
                "assert_customer_card_count_is_not_far_above_household_size":
                    "card count far above household size",
                "assert_customer_dimension_is_not_silently_empty": "dimension empty",
                "assert_customer_rollup_reconciles": "rollup disagrees",
                "assert_customer_household_grain_is_honest":
                    "household keyed on NULL",
            }[name]
            seed(conn, defect)
            sql = rewrite((TESTS_DIR / f"{name}.sql").read_text())
            try:
                cur = conn.cursor()
                cur.execute(sql)
                rows = cur.fetchall()
            except Exception as exc:                       # noqa: BLE001
                conn.rollback()
                failures.append(f"{name}: raised {exc}")
                print(f"FAIL {name}: raised {exc}")
                continue
            finally:
                # The seed's DDL + inserts are one transaction; keep the
                # connection usable after a failure so one bad case does not
                # abort the rest of the control.
                conn.rollback()
            if rows:
                print(f"OK   {name}: returned {len(rows)} row(s) for "
                      f"{what}")
                for r in rows[:3]:
                    print(f"       {r[0]}  {r[-1]}")
            else:
                failures.append(f"{name}: returned 0 rows for {what} — "
                                f"the guard is decorative")
                print(f"FAIL {name}: returned 0 rows for {what}")
    finally:
        cur = conn.cursor()
        for t in ("ctl_members", "ctl_customers", "ctl_households"):
            cur.execute(f"drop table if exists {t}")
        conn.commit()
        conn.close()

    print()
    if failures:
        for f in failures:
            print("FAIL " + f)
        return 1
    print(f"all {len(TESTS)} customer tests are live "
          f"(each returned rows for its defect)")
    return 0


if __name__ == "__main__":
    sys.exit(main())