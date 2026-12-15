#!/usr/bin/env python3
"""Negative control for the customer tests (t_40202f8f's five plus the soft
SEMA-14 companion split out of them in t_7dfdbc73).

A guard that cannot be shown to fail is not a guard. This runs each
`assert_customer_*` against a purpose-built EDW state where the finding it
exists to catch is actually present, and requires it to return the rows it
exists to catch — the exact `failure_kind` set, not just a non-empty result.

ONE FILE, SEVERAL ARMS — AND THE VERDICT IS PER ARM. A singular test can carry
several `union all` branches, and a seed that fires one branch says nothing about
the others. Measured on `assert_customer_households_resolve` before t_4e95e354:
the seed returned exactly one row (HARD-29) while the card-with-no-household arm
silently matched nothing, and the control still printed "OK". A non-empty result
is not a live test. So every case below declares the `failure_kind` SET it must
produce, and the control fails BOTH ways:

  * a missing kind — that arm went dead (the t_4e95e354 defect, measured again:
    with `and false` added to arm 3 the old check said "OK … returned 2 row(s)",
    this one names the arm and exits 1);
  * an unexpected kind — the seed drifted into an arm it was not written for, so
    the case no longer isolates what it claims to isolate.

It also counts the arms the file carries (`union all` + 1, comment lines
stripped) and refuses to pass when that count differs from the number of kinds
CASES expects for it — so ADDING an arm to a test cannot slip through
unasserted. Every arm of all six tests is exercised: 3 + 2 + 1 + 3 + 4 + 6 = 19.

THE READ-ORDER BOUND GETS CASES OF ITS OWN (t_8307c108). Two tests bound one arm
on `stg_pos_customers.created_at` against the cards route's `_extracted_at`, so a
seed that only exercises the FIRING side would not prove the bound exists. Each
test therefore gets TWO extra states besides the ordinary firing seeds:

  * a household created AT the cards route's read instant (`created_at` equal to
    the seeded `_extracted_at` of `ctl_members`), which the bounded arm must NOT
    report while a neighbouring arm still fires — drop the bound and the run goes
    red with an UNEXPECTED kind instead of passing;
  * a card-less household whose `created_at` is NULL, which the bounded arm MUST
    report — the fail-closed half. Drop the `created_at is null or` disjunct and
    this case reds with MISSING on both tests, so "an unreadable clock must not
    silence a gate" is pinned rather than merely stated in the headers.

THE STATE IT BUILDS. On a slot whose source predates verisim t_2ffb43a0 there
is no `pos.customers`, and `stg_pos_customers` degrades to an empty set, so
every one of these tests is vacuous there — correct behaviour, but it proves
nothing about whether they can fail. That is a property of the SOURCE, not a
fixed state of a slot: measured 2026-10-04 on test CT107, its source had no
`pos.customers` (68,576 cards, none attributed); measured 2026-12-14 on test
CT107, `pos.customers` holds 5,383 rows and `stg_pos_customers` /
`int_customer_household` hold 5,371 households, so the tests scan real rows
there. To make them fire without a data-dir re-bootstrap, the control points
the tests at synthetic relations in a scratch schema by swapping the `ref()`
target: each test is re-written in-memory so `stg_pos_customers` becomes
`ctl_customers` and `stg_pos_loyalty_members` becomes `ctl_members`, which the
control populates with the defect. Nothing in the repo is modified.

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

That copy has no repo above it, so the test sources are resolved from the
container mount instead (`/opt/airflow/dbt/grocery/tests`, overridable with
`DBT_PROJECT_DIR`) — see `TESTS_DIR` below. The first line of the run prints
which directory it read, so the source is never implicit.

Exit 0 = every case returned exactly its expected `failure_kind` set. Exit 1 =
an arm returned nothing, returned a kind it should not have, a file's arm count
no longer matches this control, or the test could not be run at all.

It creates and drops its own `ctl_customers` / `ctl_members` / `ctl_households`
relations and touches nothing else in the warehouse.
"""
import importlib.util
import os
import pathlib
import re
import sys

# The test sources, found relative to this file rather than hard-coded to a
# scratch path, so the control runs from the repo as committed. A copy at
# `/tmp/check_…py` (the documented invocation, see the docstring and README) has
# no repo above it: `parents[1]` is then `/`, so the repo-layout candidate is
# `/tests`, which does not exist. That used to be the ONLY candidate, so the
# documented invocation could not run at all (t_7e0a01f1). The second candidate
# is the project as the container mounts it, which is what makes the documented
# `/tmp` copy work. An explicit `TESTS_DIR` overrides both AND is honoured as
# given — a wrong override is a refusal, never a silent fallback to another
# tree. Mirrors `EDW_TOOLS_CANDIDATES` below.


def _layout_tests_dir():
    here = pathlib.Path(__file__).resolve()
    return here.parents[1] / "tests" if len(here.parents) > 1 else pathlib.Path("/tests")


TESTS_DIR_LAYOUT = _layout_tests_dir()
TESTS_DIR_MOUNT = pathlib.Path(
    os.environ.get("DBT_PROJECT_DIR") or "/opt/airflow/dbt/grocery"
) / "tests"


def tests_dir_candidates():
    """`(path, how it was found)` in precedence order: repo layout, then mount."""
    return (
        (TESTS_DIR_LAYOUT, "the repo layout above this file"),
        (TESTS_DIR_MOUNT, f"the container mount {TESTS_DIR_MOUNT.parent}"),
    )


def resolve_tests_dir():
    """The dbt `tests/` directory to read, and how it was found."""
    explicit = os.environ.get("TESTS_DIR")
    if explicit:
        return pathlib.Path(explicit), "TESTS_DIR"
    for path, how in tests_dir_candidates():
        if path.is_dir():
            return path, how
    return TESTS_DIR_LAYOUT, "no candidate exists"


TESTS_DIR, TESTS_DIR_SOURCE = resolve_tests_dir()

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


# (test, defect seed, what the seed builds, the failure_kind set it must return)
#
# A test with several arms appears once per state that fires a DIFFERENT arm:
# `dimension_is_not_silently_empty` and `rollup_reconciles` need two states each,
# and `household_grain_is_honest` needs one row per arm. The union of a test's
# expected sets is the file's arm count, and `main()` checks that against the
# file itself — so a new `union all` branch fails here until it is asserted.
CASES = [
    (
        "assert_customer_households_resolve",
        "card without a household",
        "all three arms at once: a card naming a household not in the dimension "
        "(HARD-29), a household with no card (SEMA-15), and a card with no "
        "household while the dimension is populated",
        {
            "customer_id_unresolvable",
            "household_without_any_card",
            "card_without_household_while_dimension_is_populated",
        },
    ),
    (
        "assert_customer_households_resolve",
        "household created at the cards route read",
        "a household created AT the cards route's read instant and not named by "
        "any card — the in-flight read-order window, which arm 2 must NOT report "
        "and the other two arms must still fire around",
        {"customer_id_unresolvable"},
    ),
    (
        "assert_customer_households_resolve",
        "household with a NULL created_at",
        "a card-less household whose `created_at` is NULL — the bound must keep "
        "it in scope (an unreadable clock must not silence the gate), so arm 2 "
        "still reports it",
        {"household_without_any_card"},
    ),
    (
        "assert_customer_household_size_is_not_card_count",
        "household_size_is_not_card_count",
        "household_size (2) below its card count (5) (SEMA-14), plus a household "
        "with no card at all",
        {"household_size_below_card_count", "household_without_cards"},
    ),
    (
        "assert_customer_card_count_is_not_far_above_household_size",
        "card count far above household size",
        "card count (9) more than 4x the household size (2) — the soft SEMA-14 "
        "arm, split out of the SEMA-14 test in t_7dfdbc73",
        {"card_count_far_above_household_size"},
    ),
    (
        "assert_customer_dimension_is_not_silently_empty",
        "dimension empty",
        "dimension EMPTY while cards carry households (failed load)",
        {
            "dimension_empty_but_cards_attributed",
            # With zero households, every attributed card is also unresolvable,
            # so that summary branch is true in this state too.
            "dimension_holds_fewer_households_than_cards_name",
        },
    ),
    (
        "assert_customer_dimension_is_not_silently_empty",
        "dimension populated, no attributed cards",
        "dimension POPULATED while the cards behind it are absent (partial load)",
        {"households_without_any_attributed_card"},
    ),
    (
        "assert_customer_rollup_reconciles",
        "rollup disagrees",
        "the rollup disagrees with the cards: a count and a first_signup_date",
        {"card_count_disagrees", "first_signup_date_is_not_the_earliest_card"},
    ),
    (
        "assert_customer_rollup_reconciles",
        "household sets disagree",
        "the household SET differs in both directions: a card naming a household "
        "the dimension does not hold, and a household no card names",
        {
            "households_on_cards_absent_from_dimension",
            "households_without_cards_in_dimension",
        },
    ),
    (
        "assert_customer_rollup_reconciles",
        "household created at the cards route read",
        "a household created AT the cards route's read instant and not named by "
        "any card — the in-flight read-order window, which the set-equality arm "
        "must NOT report and the card-side arm must still fire",
        {"households_on_cards_absent_from_dimension"},
    ),
    (
        "assert_customer_rollup_reconciles",
        "household with a NULL created_at",
        "a card-less household whose `created_at` is NULL — the bound must keep "
        "it in scope, so the household-side set-equality arm still reports it",
        {"households_without_cards_in_dimension"},
    ),
    (
        "assert_customer_household_grain_is_honest",
        "household keyed on NULL",
        "a household keyed on NULL (the anonymous-shopper mega-household)",
        {"household_keyed_on_null"},
    ),
    (
        "assert_customer_household_grain_is_honest",
        "one row per remaining grain arm",
        "one row per remaining arm: claimed activity with no transaction, spend "
        "with no activity, activity with no spend, a NULL dimension_present, and "
        "more cards than people",
        {
            "activity_claimed_without_transactions",
            "spend_claimed_without_activity",
            "activity_without_a_spend_figure",
            "dimension_present_is_not_a_boolean",
            "household_holds_more_cards_than_people",
        },
    ),
]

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


def arm_count(sql: str) -> int:
    """How many `union all` branches the test carries: one, plus the unions.

    Comment lines are stripped first: these headers argue over ten lines and one
    of them says "every arm of the union has" in prose, which a regex over the
    raw text would count as a branch.
    """
    code = "\n".join(
        line for line in sql.splitlines() if not line.lstrip().startswith("--")
    )
    return len(re.findall(r"\bunion\s+all\b", code, re.I)) + 1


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
    -- The INSERT clock, and the read-order bound's operand (t_8307c108): a
    -- household created at or after the cards route's extraction instant was
    -- invisible to that read. Text here so a seed can write '2026-10-04' and
    -- exercise the test's own cast.
    created_at text,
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
        # vacuous by design, which is the FIRST version's mistake. `hh-orphan` is
        # created BEFORE the cards route read ('2026-10-04' is the seeded
        # `_extracted_at`), so arm 2 reports it — the other side of that boundary
        # is the separate "household created at the cards route read" case.
        cur.execute("""
            insert into ctl_customers values
              ('hh-real', '35_44', 4, 'family_stock_up', '2026-01-01', 1,
               date '2026-01-01', true, 'pos.customers', '2026-10-04'),
              ('hh-orphan', '25_34', 2, 'value_seeker', '2026-01-01', 0,
               date '2026-01-01', true, 'pos.customers', '2026-10-04')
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
        # assert_customer_dimension_is_not_silently_empty fires on this, and
        # branch 3 (cards naming absent households) is true in the same state.
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-real', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-ghost', true, date '2026-02-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "dimension populated, no attributed cards":
        # The partial-load shape for the OTHER direction: the dimension committed,
        # the loyalty route did not. The one card is the documented pre-card
        # degradation (`customer_id_available = false`), so it is excluded from
        # `attributed_cards` and the branch 2 precondition holds exactly.
        cur.execute("""
            insert into ctl_customers values
              ('hh-1', '25_34', 3, 'convenience', '2026-01-01', 0,
               date '2026-01-01', true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', null, false, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04')
        """)
    elif defect == "household_size_is_not_card_count":
        # SEMA-14: 2 people, 5 cards... plus a second household with NO card, so
        # both arms of the file fire in one state. `hh-nocard` carries
        # loyalty_member_count = 0 and the member rows below make the arm's
        # "cards exist" guard true.
        cur.execute("""
            insert into ctl_customers values
              ('hh-big', '45_54', 2, 'value_seeker', '2026-01-01', 5,
               date '2026-01-01', true, 'pos.customers', '2026-10-04'),
              ('hh-nocard', '35_44', 3, 'family_stock_up', '2026-01-01', 0,
               date '2026-01-01', true, 'pos.customers', '2026-10-04')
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
              ('hh-many', '25_34', 2, 'value_seeker', '2026-01-01', 9,
               date '2026-01-01', true, 'pos.customers', '2026-10-04')
        """)
    elif defect == "rollup disagrees":
        cur.execute("""
            insert into ctl_customers values
              ('hh-1', '25_34', 3, 'convenience', '2026-01-01', 7,
               date '2026-06-01', true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-1', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-1', true, date '2026-05-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "household sets disagree":
        # The set-equality arms. `hh-1` is CONSISTENT (count 1, earliest signup
        # 2026-01-01) so the count and date arms stay silent; `hh-extra` is in the
        # dimension with no card, and `hh-ghost` is named by a card but absent from
        # the dimension — one row each, one arm each.
        cur.execute("""
            insert into ctl_customers values
              ('hh-1', '25_34', 3, 'convenience', '2026-01-01', 1,
               date '2026-01-01', true, 'pos.customers', '2026-10-04'),
              ('hh-extra', '35_44', 2, 'family_stock_up', '2026-01-01', 0, null,
               true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-1', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-ghost', true, date '2026-02-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "household created at the cards route read":
        # THE READ-ORDER BOUND (t_8307c108), exercised from BOTH sides in one
        # state. `hh-inflight` has no card and `created_at` EQUAL to the seeded
        # cards `_extracted_at` ('2026-10-04'), so the cards route could not have
        # seen it: arm 2 of assert_customer_households_resolve and the
        # `households_without_cards_in_dimension` arm of the rollup must NOT
        # report it. Every household that must fire is created BEFORE the read,
        # and the card naming `hh-ghost` keeps the card-side arms firing, so a
        # run whose bound has been dropped returns an UNEXPECTED
        # `household_without_any_card` (or `households_without_cards_in_dimension`)
        # instead of passing. `hh-inflight` is also consistent for the rollup:
        # count 0 and a NULL first_signup_date, joined to no cards, so the two
        # rollup arms stay silent on it for reasons other than the bound.
        cur.execute("""
            insert into ctl_customers values
              ('hh-real', '25_34', 3, 'convenience', '2026-01-01', 1,
               date '2026-01-01', true, 'pos.customers', '2026-10-04'),
              ('hh-inflight', '35_44', 2, 'family_stock_up', '2026-10-04', 0,
               null, true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-real', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04'),
              ('m2', 'hh-ghost', true, date '2026-02-01', 'gold', 10, 'C', 'D',
               'c@d.e', 'C D', '2026-10-04')
        """)
    elif defect == "household with a NULL created_at":
        # THE FAIL-CLOSED HALF OF THE BOUND (t_8307c108). A household whose
        # INSERT clock is unreadable must still be judged: silence from an
        # unknown clock would let a dropped card page hide behind a NULL. Both
        # bounded tests keep a NULL `created_at` in scope, and this state is the
        # only one that distinguishes that disjunct from the bound itself —
        # removing `created_at is null or` leaves the arm silent and both cases
        # red with MISSING. `hh-nullclock` has no card and no rollup figures, so
        # only the household-side set arm can see it; `hh-real` stays consistent
        # (count 1, earliest signup 2026-01-01) and its card keeps the dimension
        # populated and the card-side arms firing.
        cur.execute("""
            insert into ctl_customers values
              ('hh-real', '25_34', 3, 'convenience', '2026-01-01', 1,
               date '2026-01-01', true, 'pos.customers', '2026-10-04'),
              ('hh-nullclock', '35_44', 2, 'family_stock_up', null, 0,
               null, true, 'pos.customers', '2026-10-04')
        """)
        cur.execute("""
            insert into ctl_members values
              ('m1', 'hh-real', true, date '2026-01-01', 'gold', 10, 'A', 'B',
               'a@b.c', 'A B', '2026-10-04')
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
    elif defect == "one row per remaining grain arm":
        # One row per arm, each shaped so the OTHER arms stay silent:
        #   hh-a  activity true + transaction_count 0     -> claimed activity
        #   hh-b  activity true + lifetime_spend NULL     -> activity, no spend
        #   hh-c  activity false + spend set              -> spend, no activity
        #   hh-d  dimension_present NULL                  -> the flag itself
        #   hh-e  cards (5) > people (2)                  -> the inherited SEMA-14
        # Every row has a non-NULL customer_id, so the NULL-key arm stays silent.
        cur.execute("""
            insert into ctl_households
              (customer_id, age_band, household_size, segment,
               loyalty_member_count, first_signup_date, transaction_count,
               lifetime_spend, avg_transaction_value, has_attributed_activity,
               dimension_present)
            values
              ('hh-a', '25_34', 4, 'value_seeker', 1, date '2026-01-01', 0,
               10.00, 10.00, true, true),
              ('hh-b', '25_34', 4, 'value_seeker', 1, date '2026-01-01', 5,
               null, null, true, true),
              ('hh-c', '35_44', 4, 'family_stock_up', 1, date '2026-01-01', 0,
               10.00, 10.00, false, true),
              ('hh-d', '45_54', 4, 'convenience', 1, date '2026-01-01', 0,
               null, null, false, null),
              ('hh-e', '55_64', 2, 'premium', 5, date '2026-01-01', 0,
               null, null, false, true)
        """)
    else:                                                   # pragma: no cover
        raise SystemExit(f"unknown defect seed: {defect}")
    conn.commit()


def expected_arms():
    """test name -> every failure_kind CASES expects for it."""
    arms = {}
    for name, _defect, _what, expected in CASES:
        arms.setdefault(name, set()).update(expected)
    return arms


def main() -> int:
    failures = []
    print(f"TESTS_DIR {TESTS_DIR} (from {TESTS_DIR_SOURCE})")
    if not TESTS_DIR.is_dir():
        if TESTS_DIR_SOURCE == "TESTS_DIR":
            print(f"FAIL TESTS_DIR does not exist: {TESTS_DIR} — set it to the "
                  f"dbt tests/ directory")
        else:
            checked = "; ".join(
                f"{path} ({how})" for path, how in tests_dir_candidates())
            print(f"FAIL no dbt tests/ directory found — set TESTS_DIR to it. "
                  f"Checked: {checked}")
        return 1

    # Static first, so a structural drift is named even when the EDW is
    # unreachable: a file must carry exactly the arms CASES expects of it.
    arms = expected_arms()
    for name, expected in arms.items():
        path = TESTS_DIR / f"{name}.sql"
        if not path.is_file():
            failures.append(f"{name}: no such test file under {TESTS_DIR}")
            print(f"FAIL {name}: no such test file under {TESTS_DIR}")
            continue
        found = arm_count(path.read_text())
        if found != len(expected):
            failures.append(
                f"{name}: the file carries {found} arm(s) but CASES expects "
                f"{len(expected)} failure_kind(s) — assert the new arm")
            print(f"FAIL {name}: the file carries {found} arm(s) but CASES "
                  f"expects {len(expected)} failure_kind(s) — assert the new arm")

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
        for name, defect, what, expected in CASES:
            if not (TESTS_DIR / f"{name}.sql").is_file():
                continue                      # already failed the static check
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
            got = {row[0] for row in rows}
            missing = expected - got
            extra = got - expected
            if missing or extra:
                detail = []
                if missing:
                    detail.append("MISSING " + ", ".join(sorted(missing)))
                if extra:
                    detail.append("UNEXPECTED " + ", ".join(sorted(extra)))
                failures.append(f"{name} [{defect}]: " + "; ".join(detail))
                print(f"FAIL {name}: {len(rows)} row(s), {len(got)} "
                      f"failure_kind(s) returned where {len(expected)} were "
                      f"expected for {what}")
                print(f"       {'; '.join(detail)}")
            else:
                print(f"OK   {name}: {len(got)}/{len(expected)} expected "
                      f"failure_kind(s), {len(rows)} row(s) for {what}")
                for kind in sorted(got):
                    print(f"       {kind}")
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
    tests = len(arms)
    print(f"all {tests} customer tests are live: every one of the "
          f"{len(CASES)} case(s) returned exactly the failure_kind set it "
          f"expects ({sum(len(v) for v in arms.values())} arms)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
