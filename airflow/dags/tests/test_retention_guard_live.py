#!/usr/bin/env python3
"""
Retention guard, against a live EDW (t_dcc91646)
================================================
    docker exec airflow-worker python /opt/airflow/dags/tests/test_retention_guard_live.py
    python3 airflow/dags/tests/test_retention_guard_live.py     # host: skips, no driver

The offline suite (`test_retention_registry.py`) proves the guard is BUILT: the
edges are declared, the order is derived children-first, and `NOT EXISTS
(<surviving child>)` is in the SQL. This proves it FIRES, end to end, through the
same `apply()` the nightly DAG calls — because "the clause is in the string" and
"the parent survives the delete" are different claims, and only the second one is
the defect that put 10,561 orphans in the raw layer.

The scenario is the measured one, in a scratch schema so it touches no real data:

  1. a parent dated OUTSIDE the window whose child is dated INSIDE it
     (a return dated after the sale it refunds) — the child must survive, and the
     parent must be HELD and named in the report rather than deleted;
  2. the same pair once the child has aged out — both must go, in one run,
     children first;
  3. an orphan (a child whose parent is already gone) — `plan_orphans` must find
     it and `prune_orphans` must delete it, and only it;
  4. a family (t_713d0342) and a chain (t_8c0c6bbf), each with its CONTROL: the same
     statement with the guard removed must produce the defect, or a green run says
     nothing;
  5. a DAY that straddles the cutoff (t_b3ab4bc4), with the same control shape: the
     same fixture and the same statement with `grain="instant"` must SPLIT the day,
     and with `grain="day"` must take it whole — or leave it wholly alone;
  6. a derived-state prune (t_65c17e10): `apply()` on the real ledger entry must
     DELETE with `RETURNING member_id`, call the re-derive with exactly those members
     in the same transaction, keep the call's counts on the run's report, and REFUSE
     — before deleting — when the function is absent.

Why a scratch SCHEMA and not a scratch database: the tool's SQL is built from
`rel` strings that name a schema, so remapping the two registry entries onto
`retention_selftest` exercises the real `delete_sql`/`count_sql`/`apply` with no
`--dsn` gymnastics and no second database to clean up. The entries are copied, never
mutated — `resolve_registry` returns fresh dicts for exactly this reason.

Nothing here needs Airflow: it is a plain script with asserts, like the offline
suite, so it can be run from the worker (`python`) or a host shell.
"""
from __future__ import annotations

import importlib.util
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
TOOL_PATH = HERE.parent / "tools" / "apply_retention.py"
SCRATCH = "retention_selftest"
PARENT = f"{SCRATCH}.transactions"
CHILD = f"{SCRATCH}.return_items"
PARENT_SRC = "raw_pos.transactions"
CHILD_SRC = "raw_pos.return_items"


def stamp(days_ago: float) -> str:
    """A raw-layer date: TEXT, exactly like everything dlt lands."""
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat()


# `now()` drift: the cutoff this suite MEASURES and the one an operation RECORDS
# are two evaluations of the transaction clock, and the suite commits between
# measuring and exercising the operations, so they differ by however long the
# statements in between took — measured on dev/106 at a few hundred milliseconds.
# Two seconds of slack, no more: a tolerance is a statement about drift, not a
# licence to treat different cutoffs as equal.
CLOCK_DRIFT_SECONDS = 2.0

# A cutoff this far from the day one must be REJECTED by `same_instant`. The
# tolerance absorbs drift (seconds), so every sane value rejects ten minutes, and a
# tolerance widened to minutes or hours is red on it. A literal on purpose: were it
# derived from `CLOCK_DRIFT_SECONDS`, doctoring the tolerance would move the probe
# with it and the control would prove nothing (t_465c2d80).
TOLERANCE_PROBE_SECONDS = 600


def same_instant(cutoff_text: str, expected, seconds: float = CLOCK_DRIFT_SECONDS) -> bool:
    """Is `cutoff_text` the same instant as `expected`, to within `now()` drift?

    The cutoff a run RECORDS and the one this suite COMPUTED are two `now()`
    evaluations (the window is `now() - interval`, and the suite commits between
    measuring it and exercising the operations), so they are never equal — they
    are a few hundred ms apart. Comparing their second-truncated text made this
    assertion fail whenever the two calls straddled a second boundary: measured on
    dev/106, 2 of 5 consecutive runs red on the same code, and red for a reason that
    has nothing to do with the grain under test. Compare the arrows, not the text.

    This answers ONE question — "did the run use the cutoff we expected?" — and it
    must not be used for the other one, "did the two entries resolve DIFFERENT
    cutoffs?". The day cutoff is local midnight and the instant cutoff is midnight
    plus the time-of-day, so early in the local day they are legitimately inside
    this tolerance of each other: at 00:00:00.5 a 2 s tolerance cannot tell them
    apart, and asserting that it can made three checks red on correct code
    (t_465c2d80). Distinctness is exact — see `different_instants`.
    """
    try:
        got = datetime.fromisoformat(cutoff_text)
    except (TypeError, ValueError):
        return False
    return abs((got - expected).total_seconds()) <= seconds


def different_instants(one: str, other: str) -> bool:
    """Are these two cutoffs DIFFERENT instants — compared exactly, no tolerance?

    The pair this is used on (`plan()`'s two rows, `verify()`'s two rows) is
    resolved by ONE operation inside ONE transaction, and `now()` is the
    transaction clock, so the two evaluations share an instant to the microsecond:
    the day cutoff is local midnight, the instant cutoff is that plus the
    time-of-day, and they differ by exactly that time-of-day. Zero drift means the
    EXACT comparison is the honest one, and it is clock independent — which a
    tolerance is not.

    A run-wide cutoff (`cutoff_for(..., registry[0])`) hands both entries the SAME
    value from `cutoff_for`'s per-grain cache, so this is False and the caller is
    red at every wall clock, including the first second of the local day where no
    tolerance can help.
    """
    try:
        return datetime.fromisoformat(one) != datetime.fromisoformat(other)
    except (TypeError, ValueError):
        return False


def load_tool():
    spec = importlib.util.spec_from_file_location("apply_retention", TOOL_PATH)
    if spec is None or spec.loader is None:                # pragma: no cover
        raise SystemExit(f"cannot load {TOOL_PATH}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["apply_retention"] = mod
    tools_dir = str(TOOL_PATH.parent)
    if tools_dir not in sys.path:
        sys.path.insert(0, tools_dir)
    spec.loader.exec_module(mod)
    return mod


class Result:
    def __init__(self):
        self.failures: list[str] = []
        self.checks = 0

    def ok(self, name, detail=""):
        self.checks += 1
        print(f"  PASS  {name}" + (f"  ({detail})" if detail else ""))

    def fail(self, name, detail):
        self.checks += 1
        self.failures.append(f"{name}: {detail}")
        print(f"  FAIL  {name}\n          {detail}")


def scratch_registry(ar) -> tuple[list[dict], list[dict]]:
    """The two real registry entries, remapped onto the scratch schema.

    The guard comes from `RAW_FK_EDGES` — the edge is copied, not invented — and
    the order is child first, which is what `apply_raw_graph` derives for these two.
    The edge is remapped too (parent/child schema), because the orphan pass takes
    the same declared edge rather than re-deriving one from the relation names.
    """
    rels = {e["rel"]: e for e in ar.RELATION_REGISTRY}
    edge = next(e for e in ar.RAW_FK_EDGES
                if e["child"] == CHILD_SRC and e["parent"] == PARENT_SRC)
    child = dict(rels[CHILD_SRC])
    parent = dict(rels[PARENT_SRC])
    child["rel"] = CHILD
    parent["rel"] = PARENT
    parent["blocking_children"] = [
        {"rel": CHILD, "fk_col": edge["fk_col"], "pk_col": edge["parent_key"]}]
    child["blocking_children"] = []
    scratch_edge = {"child": CHILD, "fk_col": edge["fk_col"],
                    "parent": PARENT, "parent_key": edge["parent_key"]}
    return [child, parent], [scratch_edge]


SRC_SCRATCH = "retention_selftest_src"
SRC_PARENT = f"{SRC_SCRATCH}.transactions"
SRC_CHILD = f"{SRC_SCRATCH}.return_items"


def source_registry(ar) -> list[dict]:
    """Two real registry entries, mapped the way `--target source` maps them.

    Built from `RELATION_REGISTRY` + `SOURCE_OVERRIDES` rather than typed out, so
    this suite cannot drift from what the tool actually plans: `return_items` is
    parent-mode on the source (it has no business date of its own), and that is
    the shape whose guard the prune has to fix.
    """
    rels = {e["rel"]: e for e in ar.RELATION_REGISTRY}
    child = dict(rels[CHILD_SRC])
    child.update(ar.SOURCE_OVERRIDES[CHILD_SRC])
    child.pop("date_col", None)
    parent = dict(rels[PARENT_SRC])
    for entry, rel in ((child, SRC_CHILD), (parent, SRC_PARENT)):
        entry["rel"] = rel
        entry["typed_dates"] = True
    child["parent"] = SRC_PARENT
    return [child, parent]


def check_source_half(ar, r: Result) -> None:
    """The source half fails DIFFERENTLY, and the prune has to come first.

    The EDW's absent relation raises `UndefinedTable` from the count SQL; the
    source's does not raise at all. `preflight_source_columns` reads
    `information_schema`, which holds no columns for a relation that does not
    exist, so an absent relation answers "every column it names is missing" and
    the run refuses with a sentence about the EDW/source schema mismatch that is
    not the problem (t_010b12d5). Pruning by presence before the preflight is the
    whole fix, and the guard is derived from the pruned registry so an absent
    child stops holding its parent.

    Proven on the real source DB in a scratch schema (created and dropped here),
    with a real foreign key, because that is where `apply_source_graph` reads the
    edges from — the EDW half's edges are declared, so nothing above exercises
    this code path. Skipped, not failed, when the source is unreachable: this
    suite runs on a host shell too, where the source container is not resolvable.
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR,
                         dsn=ar.source_dsn(), profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  source half — no source DB connection here "
              f"({type(exc).__name__}); run this in the worker for it")
        return
    src.autocommit = False
    try:
        with src.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {SRC_SCRATCH} CASCADE")
            cur.execute(f"CREATE SCHEMA {SRC_SCRATCH}")
            cur.execute(f"CREATE TABLE {SRC_PARENT} ("
                        f"transaction_id text PRIMARY KEY, "
                        f"transaction_dt timestamptz)")
            cur.execute(f"CREATE TABLE {SRC_CHILD} ("
                        f"return_item_id text PRIMARY KEY, transaction_id text "
                        f"REFERENCES {SRC_PARENT}(transaction_id))")
        src.commit()

        # 5a. with both relations present the PRINTED edge is found and the
        #     parent is guarded on it — the baseline the absent case is judged by.
        graph = ar.apply_source_graph(src, source_registry(ar))
        parent = next(e for e in graph if e["rel"] == SRC_PARENT)
        guards = [c["rel"] for c in parent.get("blocking_children") or []]
        if guards != [SRC_CHILD]:
            r.fail("the source parent is guarded on its real FK",
                   f"{SRC_PARENT} guards on {guards}, expected [{SRC_CHILD}]")
        else:
            r.ok("the source parent is guarded on its real FK",
                 f"{SRC_PARENT} <- {SRC_CHILD}")

        with src.cursor() as cur:
            cur.execute(f"DROP TABLE {SRC_CHILD}")
        src.commit()

        # 5b. the defect, in one line: unpruned the preflight says "every column
        #     is missing" (which REFUSES the run); pruned it says nothing.
        registry = source_registry(ar)
        present = ar.relations_present(src, registry)
        kept, skipped = ar.without_absent(registry, present)
        before = ar.preflight_source_columns(src, registry)
        after = ar.preflight_source_columns(src, kept)
        if skipped != [SRC_CHILD]:
            r.fail("an absent source relation is skipped", f"skipped={skipped}")
        elif not before:
            r.fail("an absent source relation reads as missing columns",
                   "the preflight found nothing wrong — this check no longer "
                   "describes the refusal it exists for")
        elif after:
            r.fail("the pruned registry passes the preflight", f"still missing {after}")
        else:
            r.ok("an absent source relation is skipped before the preflight",
                 f"{SRC_CHILD} absent → {len(before)} column(s) before the prune, "
                 f"{len(after)} after it")

        # 5c. and the guard is rebuilt from the pruned registry, so the parent's
        #     statement never names the absent child.
        graph = ar.apply_source_graph(src, kept)
        parent = next(e for e in graph if e["rel"] == SRC_PARENT)
        guards = [c["rel"] for c in parent.get("blocking_children") or []]
        if guards:
            r.fail("an absent source child stops holding its parent",
                   f"{SRC_PARENT} still guards on {guards}")
        else:
            r.ok("an absent source child stops holding its parent",
                 f"{SRC_PARENT} keeps 0 guard clauses")
        gone = [e["rel"] for e in graph]
        r.ok("the absent relation is not in the delete order",
             f"order={gone}") if SRC_CHILD not in gone \
            else r.fail("the absent relation is not in the delete order",
                        f"{SRC_CHILD} survived in {gone}")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {SRC_SCRATCH} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {SRC_SCRATCH} ({exc})")
        src.close()

    check_metadata_gate(ar, r)


def check_metadata_gate(ar, r: Result) -> None:
    """Section 6: the interlock can actually read `dag_run` from a task.

    The gate is the one claim in this suite that no scratch schema can prove: it
    reaches Airflow's own metadata db from inside a worker, where the ORM is
    refused, the configured connection string is replaced by
    `airflow-db-not-allowed:///`, and there is no API token. It reads `dag_run` as
    a sibling database of the EDW, on the connection the dbt profile carries — so
    what is worth asserting here is that the connection and the query work from
    this process at all, and that an unknown dag_id is not mistaken for a load.
    """
    try:
        inflight = ar.loads_in_flight_now(("grocery_retention",))
        nothing = ar.loads_in_flight_now(("no_such_dag_t_010b12d5",))
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        r.fail("the interlock can read the Airflow metadata db",
               f"{type(exc).__name__}: {exc}")
        return
    if not isinstance(inflight, list):
        r.fail("the interlock can read the Airflow metadata db",
               f"expected a list, got {type(inflight).__name__}")
    elif nothing:
        r.fail("an unknown dag_id is not an in-flight load", f"{nothing}")
    else:
        r.ok("the interlock can read the Airflow metadata db",
             f"dag_run query ok ({len(inflight)} in-flight run(s) of "
             f"grocery_retention seen from this process)")


FAM = "retention_family"
FAM_SRC = "retention_family_src"
# The relations the family rule is about, by their EDW names: a sale and its
# lines, and a return that outlives the sale it refunds (up to 21 days later —
# which is exactly how a "held" line got separated from its siblings).
FAM_POS = ("raw_pos.transactions", "raw_pos.transaction_items",
           "raw_pos.returns", "raw_pos.return_items")
FAM_ONLINE = ("raw_online.orders", "raw_online.order_items",
              "raw_online.order_events")


def _rename(entries: list[dict], mapping: dict[str, str]) -> list[dict]:
    out = []
    for entry in entries:
        copy = dict(entry)
        copy["rel"] = mapping[entry["rel"]]
        copy.pop("blocking_children", None)
        # The SOURCE-side re-derive descriptor (`SOURCE_REDERIVE`, t_65c17e10) is a
        # property of the REAL source database — the function it names operates on
        # `pos.*`, and this suite's fixture rows carry made-up member ids. So it is
        # dropped on a scratch schema and the plumbing is pinned where it belongs:
        # `check_source_rederive` below (a scratch function, real `apply()`) and
        # `test_retention_registry.py`'s check 26 (the policy).
        copy.pop("rederive", None)
        copy.pop("source_hold", None)
        if copy.get("parent") in mapping:
            copy["parent"] = mapping[copy["parent"]]
        out.append(copy)
    return out


def _scratch_graph(ar, schema: str, sources: tuple[str, ...],
                   target: str) -> tuple[list[dict], dict[str, str]]:
    """Real registry entries renamed onto a scratch schema, edges declared.

    Used for the EDW half, whose edges come from `RAW_FK_EDGES` (the raw layer has
    no catalog). The SOURCE half asks the catalog instead — see
    `check_family_source`.
    """
    mapping = {r: f"{schema}.{r.split('.')[1]}" for r in sources}
    by_rel = {e["rel"]: e for e in ar.resolve_registry(target)}
    entries = _rename([by_rel[r] for r in sources], mapping)
    for entry in entries:
        source = next(r for r, s in mapping.items() if s == entry["rel"])
        entry["blocking_children"] = [
            {"rel": mapping[edge["child"]], "fk_col": edge["fk_col"],
             "pk_col": edge["parent_key"]}
            for edge in ar.RAW_FK_EDGES
            if edge["parent"] == source and edge["child"] in mapping]
    return ar._annotate_and_order(entries, "family test's"), mapping


def _count(conn, rel: str) -> int:
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {rel}")
        return cur.fetchone()[0]


def check_family_edw(ar, r: Result) -> None:
    """The measured shape, on the raw layer (t_713d0342).

    One transaction with TWO lines; a return dated five days ago names one of
    them. Before this fix the guard held the referenced line and deleted its
    sibling — a header whose `subtotal` no longer equals the sum of its lines
    (SEMA-33 on test/107, 2026-11-30: `a640fd4a` 14.74 against one line of 7.82).
    The family rule must hold BOTH lines, and take the second transaction — whose
    family is wholly old — in the same run.
    """
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR, profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  family (EDW) — no EDW connection here ({type(exc).__name__})")
        return
    conn.autocommit = False
    days = ar.DEFAULT_RAW_DAYS
    t_new, i_new = f"{FAM}.transactions", f"{FAM}.transaction_items"
    ret, ri = f"{FAM}.returns", f"{FAM}.return_items"
    registry, _ = _scratch_graph(ar, FAM, FAM_POS, "edw")
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {FAM} CASCADE")
            cur.execute(f"CREATE SCHEMA {FAM}")
            cur.execute(f"CREATE TABLE {t_new} (transaction_id text PRIMARY KEY, "
                        f"transaction_dt text, subtotal numeric)")
            cur.execute(f"CREATE TABLE {i_new} (item_id text PRIMARY KEY, "
                        f"transaction_id text, transaction_dt text, line_total numeric)")
            cur.execute(f"CREATE TABLE {ret} (return_id text PRIMARY KEY, "
                        f"transaction_id text, return_dt text)")
            cur.execute(f"CREATE TABLE {ri} (return_item_id text PRIMARY KEY, "
                        f"return_id text, transaction_item_id text, "
                        f"transaction_id text, return_dt text)")
            old, recent = stamp(days + 8), stamp(5)
            cur.execute(f"INSERT INTO {t_new} VALUES ('t-held', %s, 14.74), "
                        f"('t-gone', %s, 3.00)", [old, old])
            cur.execute(f"INSERT INTO {i_new} VALUES "
                        f"('i-held-1', 't-held', %s, 7.82), "
                        f"('i-held-2', 't-held', %s, 6.92), "
                        f"('i-gone', 't-gone', %s, 3.00)", [old, old, old])
            cur.execute(f"INSERT INTO {ret} VALUES ('r-live', 't-held', %s)", [recent])
            cur.execute(f"INSERT INTO {ri} VALUES ('ri-live', 'r-live', 'i-held-1', "
                        f"'t-held', %s)", [recent])
        conn.commit()
        print(f"  family (EDW) — scratch schema {FAM}, window {days}d")

        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS, family=registry,
                        log=lambda *_: None)
        left = {rel: _count(conn, rel) for rel in (t_new, i_new, ret, ri)}
        if left[t_new] != 1 or left[i_new] != 2 or left[ret] != 1 or left[ri] != 1:
            r.fail("a held parent keeps ALL of its children",
                   f"left={left} — expected t-held + BOTH of its lines + the return")
        else:
            r.ok("a held parent keeps ALL of its lines",
                 f"{t_new}=1, {i_new}=2 (7.82 + 6.92), return family intact")
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {i_new} WHERE item_id = 'i-gone'")
            i_gone = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {t_new} WHERE transaction_id = 't-gone'")
            t_gone = cur.fetchone()[0]
        if i_gone or t_gone:
            r.fail("a family with nothing inside the window goes in the same run",
                   f"i-gone={i_gone}, t-gone={t_gone}")
        else:
            r.ok("a wholly old family goes in the same run",
                 "t-gone and its line deleted while t-held stayed")
        child_row = next(x for x in rows if x["relation"] == i_new)
        # `held_by` names what the guard consulted: the family's root (and the
        # child relations, when the entry has any).
        if child_row.get("held") != 2 or not set(child_row.get("held_by") or []) & {
                t_new, ret, ri}:
            r.fail("the report says WHY a line was held",
                   f"held={child_row.get('held')!r} held_by={child_row.get('held_by')!r}")
        else:
            r.ok("the report says why a line was held",
                 f"held={child_row['held']} by {child_row['held_by']}")

        # ── and once the family ages out, planned == deleted for every relation ──
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {ret} SET return_dt = %s", [old])
            cur.execute(f"UPDATE {ri} SET return_dt = %s", [old])
        conn.commit()
        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS, family=registry,
                        log=lambda *_: None)
        short = {x["relation"]: (x["planned"], x["deleted"])
                 for x in rows if x["planned"] != x["deleted"]}
        left = {rel: _count(conn, rel) for rel in (t_new, i_new, ret, ri)}
        if short:
            r.fail("once the family ages out, planned == deleted", f"{short}")
        elif any(left.values()):
            r.fail("once the family ages out, planned == deleted", f"left={left}")
        else:
            r.ok("once the family ages out, planned == deleted everywhere",
                 f"{len(rows)} relation(s), all rows taken, nothing left")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {FAM} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {FAM} ({exc})")
        conn.close()


def check_family_source(ar, r: Result) -> None:
    """The incident itself, on the real source DB, with real foreign keys.

    `pos.transactions` / `pos.transaction_items` / `pos.returns` /
    `pos.return_items` (the four relations that carried the 2026-11-30 defect) plus
    the three online ones, in a scratch schema with the source's TYPES
    (timestamp with time zone) and the source's constraints — so
    `apply_source_graph` reads a real catalog and the delete order is the one the
    nightly run uses. Skipped, not failed, when the source is not reachable.
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR, dsn=ar.source_dsn(),
                         profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  family (source) — no source DB connection here "
              f"({type(exc).__name__})")
        return
    src.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS

    def rel(name: str) -> str:
        return f"{FAM_SRC}.{name}"

    try:
        with src.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {FAM_SRC} CASCADE")
            cur.execute(f"CREATE SCHEMA {FAM_SRC}")
            cur.execute(f"CREATE TABLE {rel('transactions')} ("
                        f"transaction_id text PRIMARY KEY, "
                        f"transaction_dt timestamptz NOT NULL, subtotal numeric)")
            cur.execute(f"CREATE TABLE {rel('transaction_items')} ("
                        f"item_id text PRIMARY KEY, transaction_id text NOT NULL "
                        f"REFERENCES {rel('transactions')}(transaction_id), "
                        f"line_total numeric)")
            cur.execute(f"CREATE TABLE {rel('returns')} ("
                        f"return_id text PRIMARY KEY, transaction_id text NOT NULL "
                        f"REFERENCES {rel('transactions')}(transaction_id), "
                        f"return_dt timestamptz NOT NULL)")
            cur.execute(f"CREATE TABLE {rel('return_items')} ("
                        f"return_item_id text PRIMARY KEY, return_id text NOT NULL "
                        f"REFERENCES {rel('returns')}(return_id), "
                        f"transaction_item_id text NOT NULL "
                        f"REFERENCES {rel('transaction_items')}(item_id))")
            cur.execute(f"CREATE TABLE {rel('orders')} ("
                        f"order_id text PRIMARY KEY, placed_dt timestamptz NOT NULL, "
                        f"subtotal numeric)")
            cur.execute(f"CREATE TABLE {rel('order_items')} ("
                        f"item_id text PRIMARY KEY, order_id text NOT NULL "
                        f"REFERENCES {rel('orders')}(order_id), line_total numeric)")
            cur.execute(f"CREATE TABLE {rel('order_events')} ("
                        f"event_id text PRIMARY KEY, order_id text NOT NULL "
                        f"REFERENCES {rel('orders')}(order_id), "
                        f"event_dt timestamptz NOT NULL)")
            old = stamp(days + 8)
            recent = stamp(5)
            cur.execute(f"INSERT INTO {rel('transactions')} VALUES "
                        f"('t-held', %s, 14.74), ('t-gone', %s, 3.00)",
                        [old, old])
            cur.execute(f"INSERT INTO {rel('transaction_items')} VALUES "
                        f"('i-held-1', 't-held', 7.82), ('i-held-2', 't-held', 6.92), "
                        f"('i-gone', 't-gone', 3.00)")
            cur.execute(f"INSERT INTO {rel('returns')} VALUES "
                        f"('r-live', 't-held', %s)", [recent])
            cur.execute(f"INSERT INTO {rel('return_items')} VALUES "
                        f"('ri-live', 'r-live', 'i-held-1')")
            cur.execute(f"INSERT INTO {rel('orders')} VALUES "
                        f"('o-held', %s, 134.65), ('o-gone', %s, 20.00)",
                        [old, old])
            cur.execute(f"INSERT INTO {rel('order_items')} VALUES "
                        f"('oi-1', 'o-held', 67.00), ('oi-2', 'o-held', 67.65), "
                        f"('oi-gone', 'o-gone', 20.00)")
            cur.execute(f"INSERT INTO {rel('order_events')} VALUES "
                        f"('ev-live', 'o-held', %s), ('ev-gone', 'o-gone', %s)",
                        [recent, old])
        src.commit()

        sources = FAM_POS + FAM_ONLINE
        # The source half's registry is in SOURCE names (`pos.transactions`), not
        # the EDW's (`raw_pos.transactions`) — the mapping is the tool's own.
        src_names = [ar.to_source_name(r) for r in sources]
        mapping = {s: rel(s.split(".")[1]) for s in src_names}
        entries = _rename([e for e in ar.resolve_registry("source")
                           if e["rel"] in src_names], mapping)
        graph = ar.apply_source_graph(src, entries)
        order = [e["rel"] for e in graph]
        print(f"  family (source) — scratch schema {FAM_SRC}, window {days}d, "
              f"delete order {[o.split('.')[1] for o in order]}")

        rows = ar.apply(src, graph, days, ar.DEFAULT_MAX_ROWS, family=graph,
                        log=lambda *_: None)
        held = {n: _count(src, rel(n))
                for n in ("transactions", "transaction_items", "returns",
                          "return_items")}
        online = {n: _count(src, rel(n))
                  for n in ("orders", "order_items", "order_events")}
        if held != {"transactions": 1, "transaction_items": 2, "returns": 1,
                    "return_items": 1}:
            r.fail("source: the transaction keeps its header AND both lines",
                   f"left={held} (the 2026-11-30 shape was 1 line of 2)")
        else:
            r.ok("source: the transaction keeps its header AND both lines",
                 f"t-held + i-held-1 + i-held-2, subtotal 14.74 = 7.82 + 6.92")
        if online != {"orders": 1, "order_items": 2, "order_events": 1}:
            r.fail("source: the held order keeps its items AND its event",
                   f"left={online} (the 2026-11-30 shape was 0 items of 10)")
        else:
            r.ok("source: the held order keeps its items",
                 "o-held + oi-1 + oi-2 + ev-live (the order was held by a live event)")
        with src.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {rel('orders')} WHERE order_id = 'o-gone'")
            o_gone = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {rel('transaction_items')} "
                        f"WHERE item_id = 'i-gone'")
            i_gone = cur.fetchone()[0]
        if o_gone or i_gone:
            r.fail("source: a wholly old family still goes in the same run",
                   f"o-gone={o_gone}, i-gone={i_gone}")
        else:
            r.ok("source: a wholly old family still goes in the same run",
                 "o-gone + its item + ev-gone, t-gone + its line")

        # ── age both blockers out: planned == deleted for every relation ──────
        with src.cursor() as cur:
            cur.execute(f"UPDATE {rel('returns')} SET return_dt = %s", [old])
            cur.execute(f"UPDATE {rel('order_events')} SET event_dt = %s", [old])
        src.commit()
        rows = ar.apply(src, graph, days, ar.DEFAULT_MAX_ROWS, family=graph,
                        log=lambda *_: None)
        short = {x["relation"]: (x["planned"], x["deleted"])
                 for x in rows if x["planned"] != x["deleted"]}
        left = sum(_count(src, rel(n)) for n in ("transactions", "transaction_items",
                                                 "returns", "return_items",
                                                 "orders", "order_items",
                                                 "order_events"))
        if short:
            r.fail("source: once the family ages out, planned == deleted", f"{short}")
        elif left:
            r.fail("source: once the family ages out, planned == deleted",
                   f"{left} row(s) left")
        else:
            r.ok("source: once the family ages out, planned == deleted everywhere",
                 f"{len(rows)} relation(s), every row taken")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {FAM_SRC} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {FAM_SRC} ({exc})")
        src.close()


CHAIN = "retention_chain"
CHAIN_SRC = "retention_chain_src"
# The relations the chain rule is about: a member's ledger and the transactions it
# hangs from, plus the return that can outlive a sale and therefore hold one link of
# the chain (which is how the hole got made in the first place).
CHAIN_POS = ("raw_pos.transactions", "raw_pos.loyalty_point_transactions",
             "raw_pos.returns")


def _chain_fixture(days: int) -> dict:
    """The measured shape: three consecutive ledger rows, the OLDEST held.

    `t1` is held by a return dated inside the window; `t2` and `t3` are in wholly old
    families and would be taken on their own — which is the interior hole. A second
    member (`u1`, `u2`) has nothing recent at all: its chain must go, untouched by
    the rule.
    """
    old, recent = stamp(days + 8), stamp(5)
    return {
        "transactions": [("t1", old), ("t2", old), ("t3", old),
                         ("u1", old), ("u2", old)],
        "returns": [("r1", "t1", recent)],
        "ledger": [("p1", "M1", "t1", 10), ("p2", "M1", "t2", 20),
                   ("p3", "M1", "t3", 30), ("q1", "M2", "u1", 5),
                   ("q2", "M2", "u2", 7)],
        "old": old,
    }


def check_chain_edw(ar, r: Result) -> None:
    """The interior-hole shape, on the raw layer (t_8c0c6bbf).

    Measured on dev/106, 2026-12-07 00:02:46: the source run deleted 495
    `pos.loyalty_point_transactions` rows whose OLDER sibling survived — a return
    dated inside the window had held that transaction, so its ledger row was held
    while the next one's was taken. `balance_after` is the member's running balance,
    so every surviving row after the hole then held points whose rows were gone:
    `assert_loyalty_points_balance` reported 188 rows, 92 of them holes.

    Before the chain rule the same statement takes `t2` and `t3` and leaves `t1` —
    asserted here as the control, so a green run cannot mean the guard was asleep.
    """
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR, profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  chain (EDW) — no EDW connection here ({type(exc).__name__})")
        return
    conn.autocommit = False
    days = ar.DEFAULT_RAW_DAYS
    tx, led, ret = (f"{CHAIN}.transactions", f"{CHAIN}.loyalty_point_transactions",
                    f"{CHAIN}.returns")
    registry, _ = _scratch_graph(ar, CHAIN, CHAIN_POS, "edw")
    fixture = _chain_fixture(days)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {CHAIN} CASCADE")
            cur.execute(f"CREATE SCHEMA {CHAIN}")
            cur.execute(f"CREATE TABLE {tx} (transaction_id text PRIMARY KEY, "
                        f"transaction_dt text, subtotal numeric)")
            cur.execute(f"CREATE TABLE {ret} (return_id text PRIMARY KEY, "
                        f"transaction_id text, return_dt text)")
            cur.execute(f"CREATE TABLE {led} (pt_id text PRIMARY KEY, "
                        f"member_id text, transaction_id text, "
                        f"points_earned int, points_redeemed int, "
                        f"balance_after int)")
            cur.executemany(f"INSERT INTO {tx} VALUES (%s, %s, 1.00)",
                            fixture["transactions"])
            cur.executemany(f"INSERT INTO {ret} VALUES (%s, %s, %s)",
                            fixture["returns"])
            cur.executemany(f"INSERT INTO {led} VALUES (%s, %s, %s, %s, 0, %s)",
                            [(p, m, t, e, e) for p, m, t, e in fixture["ledger"]])
            cur.execute(f"SELECT {ar.cutoff_sql(days)}")
            cutoff = cur.fetchone()[0]
        conn.commit()
        print(f"  chain (EDW) — scratch schema {CHAIN}, window {days}d")

        ledger = next(e for e in registry if e["rel"] == led)
        # The control: the SAME statement with the chain clause removed is what this
        # card is about. It takes `t2`/`t3` as well as M2's wholly-old pair, i.e. the
        # two rows behind the held one; with the clause, only M2's pair goes.
        unchained = dict(ledger)
        unchained.pop("chain")
        with conn.cursor() as cur:
            cur.execute(ar.count_sql(unchained, guard=True, registry=registry),
                        {"cutoff": cutoff})
            would_take = cur.fetchone()[0]
            cur.execute(ar.count_sql(ledger, guard=True, registry=registry),
                        {"cutoff": cutoff})
            will_take = cur.fetchone()[0]
        if would_take != 4 or will_take != 2:
            r.fail("the chain rule is what stops the hole",
                   f"without it {would_take} row(s) (expected 4 = p2,p3 + M2's pair), "
                   f"with it {will_take} (expected 2 = M2's pair only)")
        else:
            r.ok("the chain rule is what stops the hole",
                 f"same statement: {would_take} rows without the clause (p2/p3 + "
                 f"M2's pair), {will_take} with it (M2's pair) — the 2 rows behind "
                 f"the held link are the hole")

        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS, family=registry,
                        log=lambda *_: None)
        left = {rel: _count(conn, rel) for rel in (tx, led, ret)}
        ledger_row = next(x for x in rows if x["relation"] == led)
        if left[led] != 3:
            r.fail("a held link keeps the WHOLE older chain",
                   f"{led} left={left[led]}, expected 3 (M1's p1..p3; M2's two went)")
        elif left[tx] != 3 or left[ret] != 1:
            r.fail("a held link holds its parent too",
                   f"left={left} — a ledger row whose transaction was taken cannot "
                   f"be joined, so the parent is held with it")
        else:
            r.ok("a held link keeps the whole older chain",
                 f"{led}=3 (M1 held by the live return), {tx}=3, {ret}=1")
        if ledger_row["planned"] - ledger_row["deleted"] != 3:
            r.fail("the report says how many chain rows were held",
                   f"planned={ledger_row['planned']} deleted={ledger_row['deleted']}")
        else:
            r.ok("the report says how many chain rows were held",
                 f"{ledger_row['planned'] - ledger_row['deleted']} held of "
                 f"{ledger_row['planned']}")

        # ── age the blocker out: the chain goes as one block, plan == delete ──
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {ret} SET return_dt = %s", [fixture["old"]])
        conn.commit()
        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS, family=registry,
                        log=lambda *_: None)
        short = {x["relation"]: (x["planned"], x["deleted"])
                 for x in rows if x["planned"] != x["deleted"]}
        left = {rel: _count(conn, rel) for rel in (tx, led, ret)}
        if short:
            r.fail("once the blocker ages out, planned == deleted", f"{short}")
        elif any(left.values()):
            r.fail("once the blocker ages out, planned == deleted", f"left={left}")
        else:
            r.ok("once the blocker ages out, planned == deleted everywhere",
                 f"{len(rows)} relation(s), every row taken in one run")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {CHAIN} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {CHAIN} ({exc})")
        conn.close()


def check_chain_source(ar, r: Result) -> None:
    """The same rule on the source DB, where the dates are TYPED (t_8c0c6bbf).

    `date_expr` is a different SQL string on this half (no regex guard), so the clause
    that holds `t2`/`t3` here is a second statement, not the one the EDW case proved.
    Real foreign keys, so `apply_source_graph` derives the edges from the catalog.
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR, dsn=ar.source_dsn(),
                         profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  chain (source) — no source DB connection here "
              f"({type(exc).__name__})")
        return
    src.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS
    fixture = _chain_fixture(days)
    rel = {name: f"{CHAIN_SRC}.{name}" for name in
           ("transactions", "returns", "loyalty_point_transactions")}
    try:
        with src.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {CHAIN_SRC} CASCADE")
            cur.execute(f"CREATE SCHEMA {CHAIN_SRC}")
            cur.execute(f"CREATE TABLE {rel['transactions']} ("
                        f"transaction_id text PRIMARY KEY, "
                        f"transaction_dt timestamptz NOT NULL, subtotal numeric)")
            cur.execute(f"CREATE TABLE {rel['returns']} ("
                        f"return_id text PRIMARY KEY, transaction_id text NOT NULL "
                        f"REFERENCES {rel['transactions']}(transaction_id), "
                        f"return_dt timestamptz NOT NULL)")
            cur.execute(f"CREATE TABLE {rel['loyalty_point_transactions']} ("
                        f"pt_id text PRIMARY KEY, member_id text NOT NULL, "
                        f"transaction_id text "
                        f"REFERENCES {rel['transactions']}(transaction_id), "
                        f"points_earned int NOT NULL, points_redeemed int NOT NULL, "
                        f"balance_after int NOT NULL)")
            cur.executemany(f"INSERT INTO {rel['transactions']} VALUES (%s, %s, 1.00)",
                            fixture["transactions"])
            cur.executemany(f"INSERT INTO {rel['returns']} VALUES (%s, %s, %s)",
                            fixture["returns"])
            cur.executemany(
                f"INSERT INTO {rel['loyalty_point_transactions']} "
                f"VALUES (%s, %s, %s, %s, 0, %s)",
                [(p, m, t, e, e) for p, m, t, e in fixture["ledger"]])
        src.commit()

        src_names = [ar.to_source_name(r_) for r_ in CHAIN_POS]
        mapping = {s: f"{CHAIN_SRC}.{s.split('.')[1]}" for s in src_names}
        entries = _rename([e for e in ar.resolve_registry("source")
                           if e["rel"] in src_names], mapping)
        graph = ar.apply_source_graph(src, entries)
        print(f"  chain (source) — scratch schema {CHAIN_SRC}, window {days}d, "
              f"order {[e['rel'].split('.')[1] for e in graph]}")
        rows = ar.apply(src, graph, days, ar.DEFAULT_MAX_ROWS, family=graph,
                        log=lambda *_: None)
        left = {name: _count(src, target) for name, target in rel.items()}
        if left["loyalty_point_transactions"] != 3:
            r.fail("source: a held link keeps the whole older chain",
                   f"ledger left={left['loyalty_point_transactions']}, expected 3 "
                   f"(M2's wholly-old chain is the control: it must be gone)")
        elif left["transactions"] != 3:
            r.fail("source: a held link holds its parent too",
                   f"transactions left={left['transactions']}, expected 3")
        else:
            r.ok("source: a held link keeps the whole older chain",
                 "M1 p1..p3 held behind its live return; M2's two gone")
        ledger_row = next(x for x in rows
                          if x["relation"] == rel["loyalty_point_transactions"])
        if ledger_row["planned"] - ledger_row["deleted"] != 3:
            r.fail("source: the report says how many chain rows were held",
                   f"planned={ledger_row['planned']} "
                   f"deleted={ledger_row['deleted']}")
        else:
            r.ok("source: the report says how many chain rows were held",
                 f"{ledger_row['planned'] - ledger_row['deleted']} held of "
                 f"{ledger_row['planned']}")

        with src.cursor() as cur:
            cur.execute(f"UPDATE {rel['returns']} SET return_dt = %s",
                        [fixture["old"]])
        src.commit()
        rows = ar.apply(src, graph, days, ar.DEFAULT_MAX_ROWS, family=graph,
                        log=lambda *_: None)
        short = {x["relation"]: (x["planned"], x["deleted"])
                 for x in rows if x["planned"] != x["deleted"]}
        left = sum(_count(src, target) for target in rel.values())
        if short:
            r.fail("source: once the blocker ages out, planned == deleted", f"{short}")
        elif left:
            r.fail("source: once the blocker ages out, planned == deleted",
                   f"{left} row(s) left")
        else:
            r.ok("source: once the blocker ages out, planned == deleted everywhere",
                 f"{len(rows)} relation(s), every row taken")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {CHAIN_SRC} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {CHAIN_SRC} ({exc})")
        src.close()


REDERIVE_SRC = "retention_rederive_src"
# The member id the fixture's ledger rows carry. A REAL uuid, because the re-derive's
# signature is `uuid[]` and the tool casts the DELETE's `RETURNING member_id` per
# element — a made-up string would prove the call compiles, not that it runs.
REDERIVE_MEMBER = "11111111-1111-4111-8111-111111111111"
# A second member whose ONLY row is held by the family rule (§3c): its transaction is
# OLD, but the transaction's RETURN is inside the window. It is the behavioural half of
# the pin on `delete_sql(item, family)` — an unguarded DELETE takes this row too, so the
# difference shows up as a row count (and as a second id reaching the function).
REDERIVE_HELD_MEMBER = "22222222-2222-4222-8222-222222222222"


def _rederive_call(schema: str, function: str = "fake_rechain") -> str:
    """The `call` string a descriptor points at, spelled the way the shipped one is."""
    return (f"{schema}.{function}("
            "ARRAY(SELECT unnest(%(members)s::text[])::uuid))")


def check_source_rederive(ar, r: Result) -> None:
    """A derived-state prune calls the source's own re-derive (t_0e8e2bc7 → t_65c17e10).

    `pos.loyalty_point_transactions` was HELD because nothing could repair the
    HARD-42/43 drift a source delete strands. verisim now publishes
    `pos.rechain_loyalty_ledger(uuid[])`, so the hold is gone and the delete is back —
    and what this check pins is the WIRING, which nothing offline can: the real
    registry entry, the real `apply()`, a DELETE that RETURNs the member ids it took,
    a call made with exactly those ids, the call's counts landing in the run's report,
    a row the FAMILY rule holds (a sale whose return is inside the window, so an
    unguarded DELETE shows up as a row count), and a FAIL-CLOSED refusal when the
    function is absent.

    The function used here is a SCRATCH one. The shipped function operates on `pos.*`
    while this fixture lives in a scratch schema, so pointing the real function at it
    would error at best and rewrite real rows at worst. The fake records the ids it
    received — that is the half of the contract this tool owns; the function's own
    arithmetic is verisim's suite (and the card's real slot apply).

    Two controls, because either one alone can pass for the wrong reason: a SECOND run
    over the emptied fixture must be a no-op (no call at all), and the same entry with
    a function name that does not exist must refuse, naming the contract key, with the
    three rows still there.
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR, dsn=ar.source_dsn(),
                         profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  source re-derive — no source DB connection here "
              f"({type(exc).__name__})")
        return
    src.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS
    old = stamp(days + 5)
    rel = {name: f"{REDERIVE_SRC}.{name}" for name in
           ("transactions", "returns", "loyalty_point_transactions", "calls")}
    ledger_rel = rel["loyalty_point_transactions"]
    try:
        by_rel = {e["rel"]: e for e in ar.resolve_registry("source")}
        real = dict(by_rel["pos.loyalty_point_transactions"])
        descriptor = dict(real.get("rederive") or {})
        if real.get("source_hold") or not descriptor:
            r.fail("the source registry prunes the ledger WITH a re-derive",
                   f"source_hold={real.get('source_hold')!r} "
                   f"rederive={bool(descriptor)} — the prune either runs with no "
                   f"repair (the t_0e8e2bc7 defect) or does not run at all")
            return
        print(f"  source re-derive — scratch schema {REDERIVE_SRC}, window {days}d")

        # ── 1. the SHIPPED function is there, and a no-op on an empty list ────
        with src.cursor() as cur:
            present = ar.source_rederive_present(cur, descriptor)
            noop = None
            if present:
                cur.execute("SELECT rows_rechained, redemptions_reduced, "
                            "members_rebalanced FROM "
                            "pos.rechain_loyalty_ledger(ARRAY[]::uuid[])")
                noop = tuple(cur.fetchone())
        if not present:
            r.fail("the shipped re-derive is callable on this source",
                   f"{descriptor.get('function')!r} does not resolve — this source's "
                   f"image predates verisim 1ee373a, and the tool would refuse to "
                   f"prune (correctly). A slot asked to prove the wiring needs an "
                   f"image that carries it")
        elif noop != (0, 0, 0):
            r.fail("the shipped re-derive is callable on this source",
                   f"an empty call answered {noop!r}, expected (0, 0, 0) — it is not "
                   f"a no-op and this fixture must not run against it")
        else:
            r.ok("the shipped re-derive is callable on this source",
                 f"{descriptor.get('function')} present; empty call = 0/0/0")

        # ── 2. the source starts clean, so the in-run assertion means something ─
        with src.cursor() as cur:
            before = ar.source_invariant_offenders(cur, limit=0)
        dirty = {name: found["offenders"] for name, found in before.items()
                 if found["offenders"]}
        if dirty:
            r.fail("the source starts with HARD-40/42/43 at 0",
                   f"{dirty} — the prune asserts the same predicates and would "
                   f"REFUSE (correctly). That is a pre-existing source defect: "
                   f"`python -m generator.tests.cross_schema_integrity <source-dsn>`")
        else:
            r.ok("the source starts with HARD-40/42/43 at 0",
                 "the predicates the prune asserts read 0 before it runs")

        # ── 3. a scratch ledger and a scratch function that RECORDS its argument ─
        with src.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {REDERIVE_SRC} CASCADE")
            cur.execute(f"CREATE SCHEMA {REDERIVE_SRC}")
            cur.execute(f"CREATE TABLE {rel['transactions']} ("
                        f"transaction_id text PRIMARY KEY, "
                        f"transaction_dt timestamptz NOT NULL, subtotal numeric, "
                        # `pos.transactions` carries a `member_id` of its own and the
                        # chain relation's DELETE joins the parent, so the fixture
                        # keeps the column that turns an UNQUALIFIED `RETURNING
                        # member_id` into AmbiguousColumn (measured on dev/106).
                        f"member_id text)")
            cur.execute(f"CREATE TABLE {ledger_rel} ("
                        f"pt_id text PRIMARY KEY, member_id text NOT NULL, "
                        f"transaction_id text REFERENCES "
                        f"{rel['transactions']}(transaction_id), "
                        f"points_earned int NOT NULL, points_redeemed int NOT NULL, "
                        f"balance_after int NOT NULL)")
            # §3c reads recency from ANY date-carrying relation in the family, so the
            # held control needs the sibling with a clock: a RETURN dated inside the
            # window. That is the real shape (all 445 transactions older than the
            # 31-day cutoff on dev/106 carry an in-window return), not a recent
            # transaction — a recent parent is already excluded by the parent-mode
            # predicate and would make an unguarded DELETE look correct.
            cur.execute(f"CREATE TABLE {rel['returns']} ("
                        f"return_id text PRIMARY KEY, transaction_id text NOT NULL "
                        f"REFERENCES {rel['transactions']}(transaction_id), "
                        f"return_dt timestamptz NOT NULL)")
            cur.execute(f"CREATE TABLE {rel['calls']} (seen uuid[])")
            cur.execute(
                f"CREATE FUNCTION {REDERIVE_SRC}.fake_rechain(member_ids uuid[])"
                f" RETURNS TABLE(rows_rechained int, redemptions_reduced int,"
                f"               members_rebalanced int)"
                f" LANGUAGE plpgsql AS $fn$"
                f" BEGIN"
                f"   INSERT INTO {rel['calls']}(seen) VALUES (member_ids);"
                f"   rows_rechained := 7;"
                f"   redemptions_reduced := 3;"
                f"   members_rebalanced := 1;"
                f"   RETURN NEXT;"
                f"   RETURN;"
                f" END $fn$")
            cur.executemany(f"INSERT INTO {rel['transactions']} VALUES (%s, %s, 1.00)",
                            [(f"t{i}", old) for i in (1, 2, 3, 4)])
            # t4 is OLD like the rest; it is the RETURN that is inside the window, so
            # §3c holds p4 (the family-held control, REDERIVE_HELD_MEMBER) while the
            # parent-mode predicate still counts it — exactly the shape that made the
            # guarded take 0 on dev/106.
            cur.execute(f"INSERT INTO {rel['returns']} VALUES (%s, %s, %s)",
                        ("r4", "t4", stamp(1)))
            # The measured +42 prefix: p1 is the member's OLDEST, p2/p3 keep balances
            # that still count it. All four rows are older than the window.
            cur.executemany(
                f"INSERT INTO {ledger_rel} VALUES (%s, %s, %s, %s, 0, %s)",
                [("p1", REDERIVE_MEMBER, "t1", 42, 42),
                 ("p2", REDERIVE_MEMBER, "t2", 0, 42),
                 ("p3", REDERIVE_MEMBER, "t3", 0, 42),
                 ("p4", REDERIVE_HELD_MEMBER, "t4", 5, 5)])
        src.commit()

        entry = dict(real)
        entry["rel"] = ledger_rel
        entry["parent"] = rel["transactions"]
        entry.pop("blocking_children", None)
        # `chain` is KEPT: it is what makes the DELETE take `USING <parent>`, and the
        # parent carries a `member_id` — the shape that caught an unqualified
        # `RETURNING member_id` on the real database. The chain rule itself is
        # `check_chain_source`'s subject, not this one's.
        entry["rederive"] = dict(descriptor,
                                 function=f"{REDERIVE_SRC}.fake_rechain(uuid[])",
                                 call=_rederive_call(REDERIVE_SRC))
        # The PARENT and the date-carrying SIBLING are in the graph too, because §3c
        # needs them there: a family clause is built from the relations' own business
        # dates, so a graph without `pos.transactions`/`pos.returns` has nothing to
        # compare p4's family against (and an unguarded DELETE would look correct).
        txn_entry = dict(next(e for e in ar.resolve_registry("source")
                              if e["rel"] == "pos.transactions"))
        txn_entry["rel"] = rel["transactions"]
        txn_entry.pop("blocking_children", None)
        returns_entry = dict(next(e for e in ar.resolve_registry("source")
                                  if e["rel"] == "pos.returns"))
        returns_entry["rel"] = rel["returns"]
        returns_entry.pop("blocking_children", None)
        registry = ar.apply_source_graph(src, [txn_entry, returns_entry, entry])

        rows = ar.apply(src, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        row = next(x for x in rows if x["relation"] == ledger_rel)
        rd = row.get("rederive") or {}
        left = _count(src, ledger_rel)
        problems = []
        # 3 of 4: p4's sale has a RETURN inside the window, so §3c holds it. An
        # UNGUARDED DELETE (`delete_sql(item)` — the defect that took 155 held rows on
        # dev/106) deletes 4 and reports a second member, which is the row-count
        # difference this fixture exists to make visible.
        if row["deleted"] != 3 or left != 1:
            problems.append(f"deleted={row['deleted']} left={left} (expected 3/1: "
                            f"the family-held row must survive)")
        if rd.get("held") != 1:
            problems.append(f"held={rd.get('held')!r} — the audit detail must say the "
                            f"family rule kept one row (planned {row['planned']})")
        elif not any("transactions" in rel_ for rel_ in (rd.get("held_by") or [])):
            problems.append(f"held_by={rd.get('held_by')!r} — the parent relation "
                            f"is what held it")
        if rd.get("member_count") != 1:
            problems.append(f"member_count={rd.get('member_count')!r} — only the "
                            f"members whose rows were TAKEN may be re-chained")
        elif [str(v) for v in rd.get("members") or []] != [REDERIVE_MEMBER]:
            problems.append(f"members={rd.get('members')!r}")
        if (rd.get("counts") or {}) != {"rows_rechained": 7,
                                        "redemptions_reduced": 3,
                                        "members_rebalanced": 1}:
            problems.append(f"counts={rd.get('counts')!r} — the call's own answer is "
                            f"what the audit row has to carry")
        if problems:
            r.fail("the prune calls the re-derive with the members it deleted",
                   "; ".join(problems))
        else:
            r.ok("the prune calls the re-derive with the members it deleted",
                 "3 rows deleted, the deleted member's id passed, counts 7/3/1 "
                 "recorded on the run")
        # …and the ids really travelled: the scratch function recorded what it got.
        # `::text` because the driver's array adaptation is not the thing under test
        # (an unregistered uuid[] comes back as its literal), and a one-element
        # literal is exactly as readable in a failure message.
        with src.cursor() as cur:
            cur.execute(f"SELECT seen::text FROM {rel['calls']}")
            seen = [row[0] for row in cur.fetchall()]
        if seen != ["{%s}" % REDERIVE_MEMBER]:
            r.fail("the member ids reach the function",
                   f"the function recorded {seen!r}, expected "
                   f"'{{{REDERIVE_MEMBER}}}' — a count that arrived without its "
                   f"members cannot be re-run")
        else:
            r.ok("the member ids reach the function",
                 f"{REDERIVE_MEMBER} arrived in the call's argument")
        # …and the row §3c holds is still THERE, untouched — the behavioural proof
        # that the DELETE took `delete_sql(item, family)`. A count alone could be
        # right for the wrong reason; naming the survivor is not.
        with src.cursor() as cur:
            cur.execute(f"SELECT pt_id, member_id::text FROM {ledger_rel}")
            survivors = sorted(cur.fetchall())
        if survivors != [("p4", REDERIVE_HELD_MEMBER)]:
            r.fail("the family rule still holds a ledger row",
                   f"survivors={survivors!r}, expected [('p4', "
                   f"'{REDERIVE_HELD_MEMBER}')] — an unguarded DELETE takes it")
        else:
            r.ok("the family rule still holds a ledger row",
                 "p4 survives because its sale's RETURN is inside the window; only "
                 "the deleted member reached the function")

        # ── 4. control A: a second run deletes nothing and calls nothing ────────
        rows = ar.apply(src, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        row = next(x for x in rows if x["relation"] == ledger_rel)
        rd = row.get("rederive") or {}
        with src.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {rel['calls']}")
            call_count = cur.fetchone()[0]
        if row["deleted"] or rd.get("member_count") or call_count != 1:
            r.fail("a second run neither deletes nor re-derives",
                   f"deleted={row['deleted']} "
                   f"member_count={rd.get('member_count')!r} calls={call_count} "
                   f"(expected 0 / 0 / 1)")
        else:
            r.ok("a second run neither deletes nor re-derives",
                 "0 deleted, 0 members re-chained, no call — the repair is only "
                 "for what a run took")

        # ── 5. control B: a source WITHOUT the function refuses, before deleting ─
        with src.cursor() as cur:
            cur.executemany(f"INSERT INTO {rel['transactions']} VALUES (%s, %s, 1.00)",
                            [(f"t{i}", old) for i in (1, 2, 3)])
            cur.executemany(
                f"INSERT INTO {ledger_rel} VALUES (%s, %s, %s, %s, 0, %s)",
                [("p1", REDERIVE_MEMBER, "t1", 42, 42),
                 ("p2", REDERIVE_MEMBER, "t2", 0, 42),
                 ("p3", REDERIVE_MEMBER, "t3", 0, 42)])
        src.commit()
        broken = dict(entry, rederive=dict(descriptor,
                                          function=f"{REDERIVE_SRC}.no_such_rechain(uuid[])",
                                          call=_rederive_call(REDERIVE_SRC,
                                                              "no_such_rechain")))
        graph = ar.apply_source_graph(src, [broken])
        try:
            ar.apply(src, graph, days, ar.DEFAULT_MAX_ROWS, family=graph,
                     log=lambda *_: None)
        except SystemExit as exc:
            text = str(exc)
            src.rollback()
            still = _count(src, ledger_rel)
            # 4 rows: the three just re-inserted, plus p4 (family-held, never went).
            if ("REFUSED" in text
                    and "source_delete_requires_rederive" in text
                    and still == 4):
                r.ok("a source without the re-derive fails closed",
                     f"REFUSED naming source_delete_requires_rederive, 4 rows still "
                     f"there (3 re-inserted + the held row) — no silent fall-back "
                     f"to a hold")
            else:
                r.fail("a source without the re-derive fails closed",
                       f"still={still} text={text[:160]!r}")
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            src.rollback()
            r.fail("a source without the re-derive fails closed",
                   f"raised {type(exc).__name__}: {exc}")
        else:
            r.fail("a source without the re-derive fails closed",
                   "the prune ran anyway — deleting without the repair is the "
                   "t_0e8e2bc7 defect")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {REDERIVE_SRC} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {REDERIVE_SRC} ({exc})")
        src.close()


GRAIN = "retention_grain"
GRAIN_SRC = "retention_grain_src"
# The relation the day-split is about: the one whose per-day pairing test
# (`assert_timeclock_pairs`) went red on dev/106 when a run cut inside 2026-11-05.
GRAIN_REL = "raw_timeclock.events"


def _grain_rows(day_cutoff, instant_cutoff) -> list[tuple[str, str, str]]:
    """One day that STRADDLES the instant cutoff, plus a wholly old and new day.

    `day_cutoff` is local midnight `N` days ago; the instant cutoff is the same
    window to the microsecond, i.e. `day_cutoff + time-of-day(now)`, so it always
    falls INSIDE `day_cutoff`'s own date. That date is the straddle day: its rows
    are all >= `day_cutoff` (the day rule keeps them all) and the first two are
    < the instant cutoff (the instant rule takes them).

    Both straddle rows are anchored to a CUTOFF, never to a clock hour, because a
    fixed hour is on the surviving side of the cutoff for only part of the day:
    `late` at noon is younger than `day_cutoff + time-of-day(now)` only before
    local noon, so an afternoon run turned the split into a whole-day delete
    (3 of 4 deleted, measured dev/106 2026-12-07 12:08 EST, three checks red on
    correct code). `late` is therefore one hour YOUNGER than the instant cutoff —
    a margin that also absorbs the `now()` drift between the statement that
    measures the cutoffs and the one that applies them — and clamped to the last
    microsecond before `day_cutoff + 1 day` so it never leaves the day under test.

    The premise is asserted rather than assumed: within a microsecond of local
    midnight no row can be both >= `day_cutoff` and < the instant cutoff, so the
    fixture would otherwise report a confusing 3/1 split three checks later.
    """
    early = day_cutoff + timedelta(microseconds=1)
    day_end = day_cutoff + timedelta(days=1)
    late = min(instant_cutoff + timedelta(hours=1),
               day_end - timedelta(microseconds=1))
    older = day_cutoff - timedelta(days=2) + timedelta(hours=12)
    newer = day_cutoff + timedelta(days=3) + timedelta(hours=12)
    for row in (early, late, older, newer):
        assert row.tzinfo is not None, row
    assert day_cutoff < early < instant_cutoff < late < day_end, (
        f"the fixture cannot straddle the instant cutoff: day_cutoff="
        f"{day_cutoff.isoformat()} instant_cutoff={instant_cutoff.isoformat()} "
        f"early={early.isoformat()} late={late.isoformat()} — the transaction "
        f"clock is within a microsecond of local midnight")
    return [("straddle-early", "E1", early.isoformat()),
            ("straddle-late", "E1", late.isoformat()),
            ("older", "E2", older.isoformat()),
            ("newer", "E3", newer.isoformat())]


def _grain_entries(ar, schema: str, target: str) -> list[dict]:
    """The real `raw_timeclock.events` entry twice: once `day`, once `instant`.

    The entry is COPIED from the registry (never retyped), so the statement under
    test is the one the nightly run builds; only `rel` and `grain` differ, which is
    the whole point — same fixture, same SQL, one variable.
    """
    if target == "source":
        base = next(e for e in ar.resolve_registry("source")
                    if e["rel"] == ar.to_source_name(GRAIN_REL))
    else:
        base = next(e for e in ar.RELATION_REGISTRY if e["rel"] == GRAIN_REL)
    out = []
    for grain in (ar.GRAIN_DAY, ar.GRAIN_INSTANT):
        entry = dict(base)
        entry.pop("blocking_children", None)
        entry["rel"] = f"{schema}.events_{grain}"
        entry["grain"] = grain
        out.append(entry)
    return out


def check_grain_edw(ar, r: Result) -> None:
    """A whole day or none of it, on the raw layer (t_b3ab4bc4).

    THE DEFECT. dev/106, 2026-12-07 01:25:16: an off-schedule EDW apply cut
    `raw_timeclock.events` at `2026-11-05 01:25:16-05`, deleted the two `clock_in`
    rows of that day and left their `clock_out` siblings. The next pipeline run
    failed `dbt_test_staging`: `FAIL 2 assert_timeclock_pairs` (critical tier),
    because that test pairs punches per (employee, day).

    THE PROOF, as a mutation control. Two identical copies of the fixture and two
    copies of the SAME registry entry, differing only in `grain`. The instant copy
    must split the straddling day (its first row goes, the row an hour younger than
    the cutoff stays); the day copy must take the wholly old day and leave the
    straddling day whole. If both arms agreed, the day rule would be untested — the
    fixture would pass for the wrong reason.
    """
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR, profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  grain (EDW) — no EDW connection here ({type(exc).__name__})")
        return
    conn.autocommit = False
    days = ar.DEFAULT_RAW_DAYS
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW TimeZone")
            session_tz = cur.fetchone()[0]
        if session_tz != ar.BUSINESS_TIMEZONE:
            r.fail("the session's day is the business day",
                   f"EDW session TimeZone is {session_tz!r}, the cutoff truncates in "
                   f"{ar.BUSINESS_TIMEZONE!r}; the models group `event_dt::date` in "
                   f"the SESSION zone, so the two must agree or the cutoff's `day` "
                   f"is not the day the tests group by")
        else:
            r.ok("the session's day is the business day",
                 f"EDW TimeZone = {session_tz} = BUSINESS_TIMEZONE")

        with conn.cursor() as cur:
            # Both cutoffs from ONE statement: `now()` is the transaction clock, so
            # the two expressions are evaluated at the same instant and the fixture
            # below cannot drift between them.
            cur.execute(f"SELECT {ar.cutoff_sql(days, ar.GRAIN_INSTANT)}, "
                        f"{ar.cutoff_sql(days, ar.GRAIN_DAY)}")
            instant_cutoff, day_cutoff = cur.fetchone()
            rows_in = _grain_rows(day_cutoff, instant_cutoff)
            cur.execute(f"DROP SCHEMA IF EXISTS {GRAIN} CASCADE")
            cur.execute(f"CREATE SCHEMA {GRAIN}")
            for grain in (ar.GRAIN_DAY, ar.GRAIN_INSTANT):
                cur.execute(f"CREATE TABLE {GRAIN}.events_{grain} ("
                            f"event_id text PRIMARY KEY, employee_id text, "
                            f"event_dt text)")
                cur.executemany(f"INSERT INTO {GRAIN}.events_{grain} VALUES (%s,%s,%s)",
                                rows_in)
        conn.commit()
        print(f"  grain (EDW) — scratch schema {GRAIN}, window {days}d, "
              f"day cutoff {day_cutoff.isoformat()[:19]}, "
              f"instant {instant_cutoff.isoformat()[:19]}")
        if not (day_cutoff.strftime("%H:%M:%S.%f") == "00:00:00.000000"
                and instant_cutoff > day_cutoff):
            r.fail("the day cutoff is local midnight, the instant is inside the day",
                   f"day={day_cutoff.isoformat()} instant={instant_cutoff.isoformat()}")
            return
        r.ok("the day cutoff is local midnight, the instant is inside the day",
             f"day {day_cutoff.isoformat()[:19]} vs instant "
             f"{instant_cutoff.isoformat()[:19]} (+"
             f"{(instant_cutoff - day_cutoff).total_seconds() / 3600:.2f}h)")

        registry = _grain_entries(ar, GRAIN, "edw")

        # 0. the WIRING, on the intact fixture: `plan()` resolves the cutoff PER
        #    ENTRY. plan is read-only, so this runs before either apply. The day
        #    entry plans 1 row (the wholly old day); the instant entry plans 2 (that
        #    row plus the straddling day's first microsecond). A run-wide cutoff —
        #    `cutoff_for(..., registry[0])` — makes the two identical, which is the
        #    defect this file exists for, and it is what the registry suite cannot
        #    prove by reading the source.
        mixed = ar.plan(conn, registry, days, log=lambda *_: None)
        planned_by = {x["relation"]: x for x in mixed}
        plan_day = planned_by[f"{GRAIN}.events_{ar.GRAIN_DAY}"]
        plan_instant = planned_by[f"{GRAIN}.events_{ar.GRAIN_INSTANT}"]
        differed = (plan_day["planned"], plan_instant["planned"]) == (1, 2)
        own_cutoff = (same_instant(plan_day["cutoff"], day_cutoff)
                      and same_instant(plan_instant["cutoff"], instant_cutoff))
        # The two entries must resolve DIFFERENT cutoffs, and that is compared
        # EXACTLY: one `plan()` call, one transaction, one `now()`, so the pair
        # carries no drift. Half a second after local midnight the two cutoffs are
        # half a second apart — which `same_instant`'s drift tolerance calls "the
        # same instant", and asserting otherwise was three red checks on correct
        # code (t_465c2d80).
        separated = different_instants(plan_day["cutoff"], plan_instant["cutoff"])
        if not (differed and own_cutoff and separated):
            r.fail("plan() resolves the cutoff per entry",
                   f"planned day={plan_day['planned']} instant="
                   f"{plan_instant['planned']} (expected 1/2); cutoffs day="
                   f"{plan_day['cutoff']!r} instant={plan_instant['cutoff']!r}, "
                   f"different={separated} (expected day="
                   f"{day_cutoff.isoformat()!r} instant="
                   f"{instant_cutoff.isoformat()!r}) — a run-wide cutoff hands both "
                   f"entries the same cutoff and plans the same rows for both grains")
        else:
            r.ok("plan() resolves the cutoff per entry",
                 f"one registry, two grains: planned {plan_day['planned']} at "
                 f"{plan_day['cutoff'][:19]} and {plan_instant['planned']} at "
                 f"{plan_instant['cutoff'][:19]}")

        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        by_grain = {x["relation"]: x for x in rows}
        day_row = by_grain[f"{GRAIN}.events_{ar.GRAIN_DAY}"]
        instant_row = by_grain[f"{GRAIN}.events_{ar.GRAIN_INSTANT}"]

        left = {}
        with conn.cursor() as cur:
            for grain in (ar.GRAIN_DAY, ar.GRAIN_INSTANT):
                cur.execute(f"SELECT count(*), min(event_dt) FROM "
                            f"{GRAIN}.events_{grain}")
                left[grain] = cur.fetchone()

        # 1. the control: the SAME statement on an instant cutoff splits the day.
        if instant_row["deleted"] != 2 or left[ar.GRAIN_INSTANT][0] != 2:
            r.fail("an instant cutoff SPLITS the straddling day",
                   f"deleted={instant_row['deleted']} left={left[ar.GRAIN_INSTANT]} "
                   f"— expected 2 deleted (older + the 00:00:00.000001 row), 2 left")
        else:
            r.ok("an instant cutoff SPLITS the straddling day",
                 f"deleted 2 (older + the day's first microsecond), 2 left — the "
                 f"day is half gone")
        # 2. the rule: the day cutoff takes the wholly old day and nothing of the day
        #    that straddles the cutoff.
        if day_row["deleted"] != 1 or left[ar.GRAIN_DAY][0] != 3:
            r.fail("a day cutoff takes the day WHOLE or not at all",
                   f"deleted={day_row['deleted']} left={left[ar.GRAIN_DAY]} — "
                   f"expected 1 deleted (the wholly old day only), 3 left")
        elif left[ar.GRAIN_DAY][1] != rows_in[0][2]:
            r.fail("a day cutoff takes the day WHOLE or not at all",
                   f"the oldest surviving row is {left[ar.GRAIN_DAY][1]}, expected "
                   f"{rows_in[0][2]} — the day's prefix is missing")
        else:
            r.ok("a day cutoff takes the day WHOLE or not at all",
                 f"deleted 1 (the wholly old day), 3 left and the straddling day "
                 f"still starts at {left[ar.GRAIN_DAY][1][:19]}")
        # 3. …and the two arms really did differ, or the fixture proves nothing.
        if day_row["deleted"] == instant_row["deleted"]:
            r.fail("the two grains disagree on the same fixture",
                   f"both deleted {day_row['deleted']} rows — the control is asleep")
        else:
            r.ok("the two grains disagree on the same fixture",
                 f"instant {instant_row['deleted']} rows vs day "
                 f"{day_row['deleted']} — the grain is what changes the result")
        # 4. the audit shape: each relation records the cutoff it was cut at.
        #    Compared as INSTANTS — the suite's `now()` and the statement's are two
        #    evaluations, so second-truncated text equality is a flake (see
        #    `same_instant`).
        if (day_row.get("grain") != ar.GRAIN_DAY
                or instant_row.get("grain") != ar.GRAIN_INSTANT
                or not same_instant(day_row["cutoff"], day_cutoff)
                or not same_instant(instant_row["cutoff"], instant_cutoff)):
            r.fail("each relation reports the cutoff it was cut at",
                   f"day={day_row.get('grain')} {day_row['cutoff']!r}, "
                   f"instant={instant_row.get('grain')} {instant_row['cutoff']!r}")
        else:
            r.ok("each relation reports the cutoff it was cut at",
                 f"{ar.GRAIN_DAY} {day_row['cutoff'][:19]} / "
                 f"{ar.GRAIN_INSTANT} {instant_row['cutoff'][:19]}")
        # 5. …and the tolerance is not a rubber stamp. TWO probes, because the wall
        #    clock decides how much of this the cutoffs themselves can carry:
        #
        #    (a) a cutoff ten minutes off the day row's own one must never be
        #        accepted. The tolerance exists to absorb `now()` drift — seconds —
        #        so every sane value rejects it, and a tolerance widened to minutes
        #        or hours is RED here. This is the falsifier that works at any
        #        wall clock, which is why it is a fixed offset rather than one
        #        derived from the tolerance.
        #
        #    (b) and WHENEVER the day and instant cutoffs are further apart than the
        #        tolerance — every moment except the first couple of seconds after
        #        local midnight — the day row's cutoff must also be rejected as the
        #        INSTANT cutoff. That is the original assertion; inside that window
        #        the two genuinely ARE the same instant to a tolerance that covers
        #        drift, so no comparison can separate them and this half is not
        #        exercised. The precondition is measured and printed, not assumed
        #        (t_465c2d80: three checks were red there on correct code).
        probe = day_cutoff + timedelta(seconds=TOLERANCE_PROBE_SECONDS)
        misfires = []
        if same_instant(day_row["cutoff"], probe):
            misfires.append(f"accepted {probe.isoformat()!r} (ten minutes off) as the "
                            f"day row's cutoff {day_row['cutoff']!r}")
        try:
            gap_s = abs((instant_cutoff - datetime.fromisoformat(
                day_row["cutoff"])).total_seconds())
        except (TypeError, ValueError):
            # The check above already failed on this; measure nothing rather than
            # raising out of the section and losing the rest of the report.
            gap_s = None
        if gap_s is None:
            misfires.append(f"the day row's cutoff {day_row['cutoff']!r} is not an "
                            f"instant")
        separable = gap_s is not None and gap_s > CLOCK_DRIFT_SECONDS
        if separable and same_instant(day_row["cutoff"], instant_cutoff):
            misfires.append(f"accepted the instant cutoff "
                            f"{instant_cutoff.isoformat()!r} for the day row "
                            f"{day_row['cutoff']!r} ({gap_s:.3f}s apart)")
        if misfires:
            r.fail("the cutoff comparison can tell two instants apart",
                   "; ".join(misfires))
        else:
            r.ok("the cutoff comparison can tell two instants apart",
                 f"a cutoff {TOLERANCE_PROBE_SECONDS // 60} min off is rejected; the "
                 f"day row's cutoff is {gap_s:.3f}s from the instant one — "
                 + ("rejected" if separable else
                    f"inside the {CLOCK_DRIFT_SECONDS:g}s tolerance, so not "
                    f"separable (measured, not assumed)"))

        # 6. and `verify()` reads the same per-entry cutoff, after the deletes. Both
        #    tables must be clean AT THEIR OWN grain; the assertion that matters is
        #    that the two rows were judged at different instants, so a run-wide
        #    cutoff (the instant table verified at the day's midnight) is red here.
        #    The three operations are one code path for both targets, so proving the
        #    wiring on the EDW covers the source half too.
        ver = {x["relation"]: x
               for x in ar.verify(conn, registry, days, family=registry)}
        ver_day = ver[f"{GRAIN}.events_{ar.GRAIN_DAY}"]
        ver_instant = ver[f"{GRAIN}.events_{ar.GRAIN_INSTANT}"]
        ver_separated = different_instants(ver_day["cutoff"], ver_instant["cutoff"])
        if (ver_day.get("grain") != ar.GRAIN_DAY
                or ver_instant.get("grain") != ar.GRAIN_INSTANT
                or not same_instant(ver_day["cutoff"], day_cutoff)
                or not same_instant(ver_instant["cutoff"], instant_cutoff)
                or not ver_separated):
            r.fail("verify() resolves the cutoff per entry",
                   f"day={ver_day.get('grain')} {ver_day['cutoff']!r}, "
                   f"instant={ver_instant.get('grain')} {ver_instant['cutoff']!r}, "
                   f"different={ver_separated} — one `verify()` call, so the two "
                   f"cutoffs are exactly comparable")
        elif (ver_day["remaining_older_than_cutoff"] != 0
              or ver_instant["remaining_older_than_cutoff"] != 0):
            r.fail("verify() resolves the cutoff per entry",
                   f"not clean at its own cutoff: day="
                   f"{ver_day['remaining_older_than_cutoff']}, instant="
                   f"{ver_instant['remaining_older_than_cutoff']}")
        else:
            r.ok("verify() resolves the cutoff per entry",
                 f"clean at its own cutoff: day {ver_day['cutoff'][:19]} / "
                 f"instant {ver_instant['cutoff'][:19]}")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {GRAIN} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {GRAIN} ({exc})")
        conn.close()


def check_grain_source(ar, r: Result) -> None:
    """The same rule on the source DB, where the dates are TYPED (t_b3ab4bc4).

    `date_expr` is a different SQL string on that half (no regex guard), so the
    statement that takes the day is a second statement, not the one the EDW case
    proved. The cutoff SQL is shared, which is why this half only has to prove the
    typed predicate agrees. Skipped, not failed, when the source is unreachable.
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR, dsn=ar.source_dsn(),
                         profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  grain (source) — no source DB connection here "
              f"({type(exc).__name__})")
        return
    src.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS
    try:
        with src.cursor() as cur:
            cur.execute(f"SELECT {ar.cutoff_sql(days, ar.GRAIN_INSTANT)}, "
                        f"{ar.cutoff_sql(days, ar.GRAIN_DAY)}")
            instant_cutoff, day_cutoff = cur.fetchone()
            rows_in = _grain_rows(day_cutoff, instant_cutoff)
            cur.execute(f"DROP SCHEMA IF EXISTS {GRAIN_SRC} CASCADE")
            cur.execute(f"CREATE SCHEMA {GRAIN_SRC}")
            for grain in (ar.GRAIN_DAY, ar.GRAIN_INSTANT):
                cur.execute(f"CREATE TABLE {GRAIN_SRC}.events_{grain} ("
                            f"event_id text PRIMARY KEY, employee_id text, "
                            f"event_dt timestamptz NOT NULL)")
                cur.executemany(f"INSERT INTO {GRAIN_SRC}.events_{grain} "
                                f"VALUES (%s,%s,%s)", rows_in)
        src.commit()
        print(f"  grain (source) — scratch schema {GRAIN_SRC}, window {days}d, "
              f"day cutoff {day_cutoff.isoformat()[:19]}")

        registry = _grain_entries(ar, GRAIN_SRC, "source")
        rows = ar.apply(src, registry, days, ar.DEFAULT_MAX_ROWS, family=registry,
                        log=lambda *_: None)
        by_grain = {x["relation"]: x for x in rows}
        day_row = by_grain[f"{GRAIN_SRC}.events_{ar.GRAIN_DAY}"]
        instant_row = by_grain[f"{GRAIN_SRC}.events_{ar.GRAIN_INSTANT}"]
        with src.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {GRAIN_SRC}.events_{ar.GRAIN_DAY}")
            day_left = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {GRAIN_SRC}.events_{ar.GRAIN_INSTANT}")
            instant_left = cur.fetchone()[0]
        if day_row["deleted"] != 1 or day_left != 3:
            r.fail("source: a day cutoff takes the day WHOLE or not at all",
                   f"deleted={day_row['deleted']} left={day_left} — expected 1 / 3")
        elif instant_row["deleted"] != 2 or instant_left != 2:
            r.fail("source: an instant cutoff SPLITS the same day",
                   f"deleted={instant_row['deleted']} left={instant_left} — "
                   f"expected 2 / 2")
        else:
            r.ok("source: a day cutoff is whole, an instant splits it",
                 f"day 1 deleted / 3 left, instant 2 / 2 — same fixture, same "
                 f"statement, typed dates")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {GRAIN_SRC} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {GRAIN_SRC} ({exc})")
        src.close()


DAYHOLD = "retention_selftest_dayhold"
DAYHOLD_SRC = "retention_selftest_dayhold_src"
DAYHOLD_REL = "raw_timeclock.events"
DAYHOLD_PARTNER = "raw_pos.transactions"
DAYHOLD_RETURNS = "raw_pos.returns"


def _day_hold_entries(ar, schema: str, target: str):
    """The real timeclock + transactions + returns entries on a scratch schema.

    `day_hold_with` is remapped like `rel`, and the partner's blocker is a REAL
    registry child (`returns`) carrying a return inside the window, so the graph
    is closed and `_annotate_and_order` derives returns → transactions → events
    from a list that gives timeclock FIRST. The fixture's return is the only reason
    the old sale survives — a synthetic child outside the registry could not be
    ordered by the same graph.
    """
    if target == "source":
        by_rel = {e["rel"]: e for e in ar.resolve_registry("source")}
        tc = dict(by_rel[ar.to_source_name(DAYHOLD_REL)])
        tx = dict(by_rel[ar.to_source_name(DAYHOLD_PARTNER)])
        ret = dict(by_rel[ar.to_source_name(DAYHOLD_RETURNS)])
    else:
        by_rel = {e["rel"]: e for e in ar.RELATION_REGISTRY}
        tc = dict(by_rel[DAYHOLD_REL])
        tx = dict(by_rel[DAYHOLD_PARTNER])
        ret = dict(by_rel[DAYHOLD_RETURNS])
    tc["rel"] = f"{schema}.events"
    tx["rel"] = f"{schema}.transactions"
    ret["rel"] = f"{schema}.returns"
    tc["blocking_children"] = []
    ret["blocking_children"] = []
    tx["blocking_children"] = [
        {"rel": ret["rel"], "fk_col": "transaction_id", "pk_col": "transaction_id"}]
    tc["day_hold_with"] = tx["rel"]
    return tc, tx, ret


def check_day_hold(ar, r: Result, target: str) -> None:
    """A punch day is held while its sales survive, and follows them out (t_f87dd254).

    THE DEFECT. verisim `SEMA-35` on test/107, 2026-12-30: 13 trading days
    (2026-11-16…11-28) kept 1…2,257 `pos.transactions` rows each and 0 punches.
    The family (§3c) and chain (§3d) rules hold a slice of an OLD day back — a
    return inside the window on one sale, and the member's later ledger rows —
    while `timeclock.events` has no FK edge to `pos.transactions`, so those days
    lost their punches the day the cutoff passed them. The fix is the DAY-PEER
    guard: `raw_timeclock.events` declares `day_hold_with: raw_pos.transactions`,
    the partner is ordered first, and the punch DELETE refuses any row whose
    business day still has a partner row.

    THE FIXTURE, on one scratch schema (EDW = TEXT dates, source = timestamptz):
      * 5 days before the cutoff — a sale held by a `returns` row inside the
        window, plus TWO punches on that same business day (in and out);
      * 7 days before — a sale that goes, plus two punches that go WITH it;
      * 9 days before — punches on a day with no sale at all (they must go; the
        rule is not "keep every punch").
    `apply()` runs the entries listed timeclock-FIRST, so the derived order
    (returns → transactions → events) is the dependency doing the work, not the
    list order. The assertions: the partner is reported first; the held day's sale
    AND its two punches survive; the free day's sale and its punches go; the
    sale-less punch day goes; the report says `held=2` by the partner; `verify` is
    CLEAN (held punches are not "STILL THERE"); and the TEETH control — the same
    guarded count with `day_hold_with` stripped reports those 2 punches as
    deletable. Then the return is aged out and ONE more run takes the return, the
    sale AND both punches together, so the hold is a delay and not a leak.
    """
    label = f"{target} ({'typed' if target == 'source' else 'text'})"
    schema = DAYHOLD_SRC if target == "source" else DAYHOLD
    typed = target == "source"
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR,
                          dsn=ar.source_dsn() if typed else None,
                          profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  day-hold {label} — no connection here "
              f"({type(exc).__name__})")
        return
    conn.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS if typed else ar.DEFAULT_RAW_DAYS
    tc, tx, ret = _day_hold_entries(ar, schema, target)
    registry = ar._annotate_and_order([tc, tx, ret], f"day-hold {target} test")
    tcol = "timestamptz" if typed else "text"
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            cur.execute(f"CREATE SCHEMA {schema}")
            cur.execute(f"CREATE TABLE {tx['rel']} (transaction_id text PRIMARY KEY, "
                        f"transaction_dt {tcol})")
            cur.execute(f"CREATE TABLE {tc['rel']} (event_id text PRIMARY KEY, "
                        f"employee_id text, event_dt {tcol})")
            cur.execute(f"CREATE TABLE {ret['rel']} (return_id text PRIMARY KEY, "
                        f"transaction_id text, return_dt {tcol})")
            cur.execute(f"SELECT {ar.cutoff_sql(days, ar.GRAIN_DAY)}")
            day_cutoff = cur.fetchone()[0]

            def ts(days_before: float, hours: float = 12.0):
                value = (day_cutoff - timedelta(days=days_before)
                         + timedelta(hours=hours))
                return value if typed else value.isoformat()

            held_day, free_day, orphan_day = ts(5), ts(7), ts(9)
            cur.execute(f"INSERT INTO {tx['rel']} VALUES ('t-held', %s), ('t-free', %s)",
                        [held_day, free_day])
            cur.execute(f"INSERT INTO {ret['rel']} VALUES ('r-live', 't-held', %s)",
                        [ts(-1)])
            cur.execute(
                f"INSERT INTO {tc['rel']} VALUES "
                f"('e-held-in', 'E1', %s), ('e-held-out', 'E1', %s), "
                f"('e-free-in', 'E2', %s), ('e-free-out', 'E2', %s), "
                f"('e-orphan', 'E3', %s)",
                [ts(5, 10), ts(5, 14), ts(7, 10), ts(7, 14), ts(9)])
        conn.commit()
        print(f"  day-hold {label} — scratch schema {schema}, window {days}d, "
              f"day cutoff {str(day_cutoff)[:19]}, entries listed timeclock-first")

        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        order = [row["relation"] for row in rows]
        if order != [ret["rel"], tx["rel"], tc["rel"]]:
            r.fail(f"{label}: the partner is deleted before the held relation",
                   f"apply order {order} — the list gave timeclock FIRST and the "
                   f"derived dependency must put returns, then {tx['rel']}, ahead "
                   "of it")
        else:
            r.ok(f"{label}: the partner is deleted before the held relation",
                 f"{ret['rel']} -> {tx['rel']} -> {tc['rel']} from a "
                 "timeclock-first list")
        left_tx = _count(conn, tx["rel"])
        left_ev = _count(conn, tc["rel"])
        left_ret = _count(conn, ret["rel"])
        with conn.cursor() as cur:
            cur.execute(f"SELECT event_id FROM {tc['rel']} ORDER BY event_id")
            remaining_events = [x[0] for x in cur.fetchall()]
        if (remaining_events != ["e-held-in", "e-held-out"] or left_tx != 1
                or left_ret != 1):
            r.fail(f"{label}: a held sale keeps its day's punches",
                   f"events left {remaining_events}, transactions left {left_tx}, "
                   f"returns left {left_ret} — expected the two punches of the held "
                   "day, its one sale, and r-live still there (it is inside the "
                   "window, so it is not a candidate at all)")
        else:
            r.ok(f"{label}: a held sale keeps its day's punches",
                 "e-held-in + e-held-out survive with t-held; r-live stays (inside "
                 "the window); t-free with its 2 punches and the sale-less "
                 "e-orphan went")
        # the free day and the sale-less day really did leave (not a global hold)
        if any(e in remaining_events for e in ("e-free-in", "e-free-out", "e-orphan")):
            r.fail(f"{label}: punches leave when their day has no surviving sale",
                   f"still there: {remaining_events}")
        else:
            r.ok(f"{label}: punches leave when their day has no surviving sale",
                 "e-free-in/out (sale deleted) and e-orphan (no sale at all) gone")
        tc_row = next(row for row in rows if row["relation"] == tc["rel"])
        if (tc_row["planned"], tc_row["deleted"], tc_row.get("held")) != (5, 3, 2) \
                or tc_row.get("held_by") != [tx["rel"]]:
            r.fail(f"{label}: the report says why the punches were held",
                   f"planned={tc_row['planned']} deleted={tc_row['deleted']} "
                   f"held={tc_row.get('held')!r} held_by={tc_row.get('held_by')!r} "
                   f"— expected 5/3/2 held by {tx['rel']}")
        else:
            r.ok(f"{label}: the report says why the punches were held",
                 f"planned 5, deleted 3, held 2 by {tx['rel']}")
        # verify must be clean: a held punch is NOT a row 'still older than cutoff'
        checked = ar.verify(conn, [dict(tc, blocking_children=[])], days,
                            family=registry)
        remaining = checked[0]["remaining_older_than_cutoff"] if checked else None
        if remaining != 0:
            r.fail(f"{label}: verify treats a held punch as clean",
                   f"remaining_older_than_cutoff={remaining!r} — held punches read "
                   "as STILL THERE and red the night's run")
        else:
            r.ok(f"{label}: verify treats a held punch as clean",
                 "0 remaining with the day-hold in the guarded count")
        # TEETH: the same guarded count with the declaration stripped sees the 2
        stripped = {k: v for k, v in tc.items() if k != "day_hold_with"}
        blind = ar.count_sql(stripped, guard=True, registry=registry)
        with conn.cursor() as cur:
            cur.execute(blind, {"cutoff": day_cutoff})
            blind_n = cur.fetchone()[0]
        if blind_n != 2:
            r.fail(f"{label}: the day-hold guard has teeth",
                   f"the guarded count without day_hold_with reports {blind_n} "
                   "row(s), expected 2 (the held punches) — a guard that cannot "
                   "be shown to change the answer proves nothing")
        else:
            r.ok(f"{label}: the day-hold guard has teeth",
                 "without day_hold_with the same guarded count reports the 2 held "
                 "punches as deletable")
        # PHASE 2: the return ages out -> return, sale AND both punches go together
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {ret['rel']} SET return_dt = %s", [ts(days + 3)])
        conn.commit()
        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        left_tx = _count(conn, tx["rel"])
        left_ev = _count(conn, tc["rel"])
        left_ret = _count(conn, ret["rel"])
        tc_row = next(row for row in rows if row["relation"] == tc["rel"])
        if left_tx or left_ev or left_ret or tc_row["deleted"] != 2 \
                or tc_row.get("held"):
            r.fail(f"{label}: the held day follows its last sale out",
                   f"left transactions={left_tx} events={left_ev} returns="
                   f"{left_ret}, tc row planned={tc_row['planned']} "
                   f"deleted={tc_row['deleted']} held={tc_row.get('held')!r} — "
                   "expected all three gone in one run, nothing held")
        else:
            r.ok(f"{label}: the held day follows its last sale out",
                 "the return aged out, one run deletes r-live, t-held and its 2 "
                 "punches (nothing left in any table)")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {schema} ({exc})")
        conn.close()


FHR = "fullhold_selftest"


def check_full_reload_hold(ar, r: Result) -> None:
    """A full reload keeps a parent a surviving child still names (t_2fa53569).

    The measured shape (test/107, 2026-12-31): the EDW retention held
    `raw_fulfillment.orders` rows below its cutoff because 120 surviving
    `raw_inv.short_ship_events` rows named them; the source's narrower window
    (31 days against 32) had deleted those parents, and the next `full` reload
    TRUNCATEd the raw table and reloaded only what the source served. The 120
    children went dangling -> both `relationships_stg_inv_short_ship_events_*`
    tests (error severity) reported FAIL 120 and the pipeline's `prune_orphans`
    then deleted the children and 30 credit memos.

    This drives the same steps through the real helpers on a scratch parent/child
    pair, with the CONTROL the seam needs:

      1. the hold copies the row the child names BEFORE the TRUNCATE and the
         restore puts it back after a reload that does NOT serve it — with its own
         payload and `_sdc_extracted_at` clock;
      2. a parent NOTHING names is dropped by the same reload, so the mirror keeps
         its job;
      3. without the hold the same reload leaves the child naming a parent that
         exists nowhere, and the exact `NOT EXISTS` query the staging
         `relationships` test runs reports 1 — a live dangling FK still fires.
    """
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR, profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  full-reload hold — no EDW connection here ({type(exc).__name__})")
        return
    conn.autocommit = False
    parent, child = f"{FHR}.orders", f"{FHR}.short_ships"
    edge = {"child": child, "fk_col": "fulfillment_id",
            "parent": parent, "parent_key": "fulfillment_id"}
    orphan_sql = (
        f"SELECT count(*) FROM {child} c "
        f"WHERE c.fulfillment_id IS NOT NULL AND c.fulfillment_id <> '' "
        f"AND NOT EXISTS (SELECT 1 FROM {parent} p "
        f"WHERE p.fulfillment_id = c.fulfillment_id)")

    def reload(held_parents: bool) -> dict | None:
        """TRUNCATE + reload that serves NEITHER parent (the source pruned them)."""
        held = (ar.hold_referenced_parents(conn, parent, log=lambda *_: None,
                                           edges=[edge])
                if held_parents else None)
        with conn.cursor() as cur:
            cur.execute(f'TRUNCATE "{FHR}"."orders"')
            cur.execute(f"INSERT INTO {parent} VALUES ('p-served', %s, '1', %s)",
                        [stamp(1), "2026-12-31T12:00:00Z"])
        conn.commit()
        if held_parents:
            ar.restore_held_parents(conn, parent, held, "fulfillment_id",
                                    log=lambda *_: None)
        return held

    old = stamp(34)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {FHR} CASCADE")
            cur.execute(f"CREATE SCHEMA {FHR}")
            cur.execute(f"CREATE TABLE {parent} (fulfillment_id text PRIMARY KEY, "
                        f"created_at text, lines_picked text, "
                        f"_sdc_extracted_at text)")
            cur.execute(f"CREATE TABLE {child} (short_ship_id text PRIMARY KEY, "
                        f"fulfillment_id text, _sdc_extracted_at text)")
            cur.execute(f"INSERT INTO {parent} VALUES "
                        f"('p-held', %s, '0', '2026-12-13T23:06:20Z'), "
                        f"('p-unref', %s, '0', '2026-12-13T23:06:20Z')",
                        [old, old])
            cur.execute(f"INSERT INTO {child} VALUES "
                        f"('s-live', 'p-held', '2026-12-13T23:06:20Z')")
        conn.commit()
        print(f"  full-reload hold — scratch schema {FHR}")

        # 1. hold BEFORE the truncate: only the row a surviving child names.
        held = reload(held_parents=True)
        with conn.cursor() as cur:
            cur.execute(f"SELECT fulfillment_id, created_at, _sdc_extracted_at "
                        f"FROM {parent} ORDER BY 2, 1")
            rows = cur.fetchall()
        keys = [row[0] for row in rows]
        held_ok = (held is not None and held.get("rows") == 1
                   and held.get("children") == [child])
        if not held_ok:
            r.fail("the full reload holds the parent a surviving child names",
                   f"hold={held!r} — expected 1 row over {child}")
        elif keys != ["p-held", "p-served"]:
            r.fail("the restore puts back only what the source no longer serves",
                   f"keys={keys} — expected p-held (restored) and p-served "
                   "(this reload); p-unref names no child and must be gone")
        else:
            held_row = next(row for row in rows if row[0] == "p-held")
            if (held_row[1] != old
                    or held_row[2] != "2026-12-13T23:06:20Z"):
                r.fail("a held row keeps its own payload and extraction clock",
                       f"p-held came back as {held_row!r}")
            else:
                r.ok("the full reload holds the parent a surviving child names",
                     f"hold=1 (p-held, by {child}); p-unref dropped; p-served "
                     "from the reload; the held row kept its own payload and "
                     "_sdc_extracted_at clock")
        with conn.cursor() as cur:
            cur.execute(orphan_sql)
            orphans = cur.fetchone()[0]
        if orphans != 0:
            r.fail("with the hold the child's parent still resolves",
                   f"orphan query returned {orphans}")
        else:
            r.ok("with the hold the child's parent still resolves",
                 f"0 rows of {child} name a missing {parent}")

        # 2. the CONTROL: the same reload WITH the hold skipped leaves the child
        #    dangling. This is the relationships test's own NOT EXISTS query, so it
        #    proves the guard still fires on a live dangling FK (the seam fixed the
        #    mirror; it did NOT weaken the test).
        reload(held_parents=False)
        with conn.cursor() as cur:
            cur.execute(orphan_sql)
            control = cur.fetchone()[0]
        if control != 1:
            r.fail("the control: without the hold a live dangling FK is reported",
                   f"orphan query returned {control} — expected 1 "
                   "(p-held dropped by the reload, s-live names it)")
        else:
            r.ok("the control: without the hold a live dangling FK is reported",
                 f"hold skipped -> {child}.fulfillment_id='p-held' names no row "
                 f"in {parent}: orphan=1, the same predicate the error-severity "
                 "relationships test runs")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {FHR} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {FHR} ({exc})")
        conn.close()


def main() -> int:
    ar = load_tool()
    try:
        conn = ar.connect(profiles_dir=ar.PROFILES_DIR, profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"SKIPPED: no EDW connection here ({type(exc).__name__}: {exc}).")
        print("This suite mutates a scratch schema — run it in the worker:")
        print("  docker exec airflow-worker python "
              "/opt/airflow/dags/tests/test_retention_guard_live.py")
        return 0
    conn.autocommit = False
    r = Result()
    days = ar.DEFAULT_RAW_DAYS
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {SCRATCH} CASCADE")
            cur.execute(f"CREATE SCHEMA {SCRATCH}")
            cur.execute(f"CREATE TABLE {PARENT} (transaction_id text PRIMARY KEY, "
                        f"transaction_dt text)")
            cur.execute(f"CREATE TABLE {CHILD} (return_item_id text PRIMARY KEY, "
                        f"return_id text, transaction_id text, return_dt text)")
            # 1. the measured shape: parent outside the window, child inside it.
            cur.execute(f"INSERT INTO {PARENT} VALUES ('t-old', %s)", [stamp(days + 8)])
            cur.execute(f"INSERT INTO {CHILD} VALUES ('r-inside', 'ret-1', 't-old', %s)",
                        [stamp(5)])
            # 3. an orphan the policy cannot explain: its parent never existed here.
            cur.execute(f"INSERT INTO {CHILD} VALUES ('r-orphan', 'ret-2', 't-gone', %s)",
                        [stamp(5)])
        conn.commit()
        print(f"retention guard — scratch schema {SCRATCH}, window {days}d\n")

        registry, scratch_edge_list = scratch_registry(ar)

        # ── 1. the parent is HELD, and the report names the child that held it ──
        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS)
        parent_row = next(x for x in rows if x["relation"] == PARENT)
        child_row = next(x for x in rows if x["relation"] == CHILD)
        if parent_row["deleted"]:
            r.fail("a parent with a child inside the window is not deleted",
                   f"deleted {parent_row['deleted']} row(s) of {PARENT}")
        elif parent_row.get("held") != 1:
            r.fail("a parent with a child inside the window is held",
                   f"held={parent_row.get('held')!r} (planned "
                   f"{parent_row['planned']}, deleted {parent_row['deleted']})")
        elif parent_row.get("held_by") != [CHILD]:
            r.fail("the held parent names the child that held it",
                   f"held_by={parent_row.get('held_by')!r}")
        else:
            r.ok("a parent with a child inside the window is held",
                 f"{PARENT} held=1 by {CHILD}")
        if child_row["deleted"]:
            r.fail("a child inside the window is not deleted",
                   f"deleted {child_row['deleted']} row(s)")
        else:
            r.ok("a child inside the window is not deleted",
                 "return_dt is inside the cutoff")

        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {PARENT}")
            parent_left = cur.fetchone()[0]
        r.ok("the parent row is still there", f"{parent_left} row(s) in {PARENT}") \
            if parent_left == 1 else r.fail("the parent row is still there",
                                            f"{parent_left} row(s)")

        # ── 2. age the child out: the next run takes the child AND the parent ──
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {CHILD} SET return_dt = %s WHERE return_item_id = %s",
                        [stamp(days + 6), "r-inside"])
        conn.commit()
        rows = ar.apply(conn, registry, days, ar.DEFAULT_MAX_ROWS)
        parent_row = next(x for x in rows if x["relation"] == PARENT)
        taken = {x["relation"]: x["deleted"] for x in rows}
        if taken.get(CHILD) != 1 or parent_row["deleted"] != 1:
            r.fail("once the child ages out the run takes both",
                   f"deleted={taken}")
        elif parent_row.get("held"):
            r.fail("once the child ages out nothing is held",
                   f"held={parent_row.get('held')}")
        else:
            r.ok("once the child ages out the run takes both",
                 f"{CHILD} 1 deleted, then {PARENT} 1 deleted (children first)")
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {PARENT}")
            gone = cur.fetchone()[0]
        r.ok("both rows are gone", f"{gone} row(s) left in {PARENT}") if gone == 0 \
            else r.fail("both rows are gone", f"{gone} row(s) left")

        # ── 3. the orphan repair finds exactly the orphan ──────────────────────
        found = ar.plan_orphans(conn, registry, edges=scratch_edge_list)
        child_found = next(x for x in found if x["child"] == CHILD)
        if child_found["orphans"] != 1:
            r.fail("plan_orphans finds the orphan", f"found {child_found['orphans']}")
        else:
            r.ok("plan_orphans finds the orphan",
                 f"{CHILD}.transaction_id not in {PARENT}: 1")
        pruned = ar.prune_orphans(conn, registry, ar.DEFAULT_MAX_ROWS,
                                  edges=scratch_edge_list)
        child_pruned = next(x for x in pruned if x["child"] == CHILD)
        if child_pruned["deleted"] != 1:
            r.fail("prune_orphans deletes the orphan",
                   f"deleted {child_pruned['deleted']}")
        else:
            r.ok("prune_orphans deletes the orphan", "1 row, one pass")
        found_after = ar.plan_orphans(conn, registry, edges=scratch_edge_list)
        left = sum(x["orphans"] for x in found_after)
        r.ok("nothing dangling is left", f"{left} orphan(s)") if left == 0 \
            else r.fail("nothing dangling is left", f"{left} orphan(s)")

        # ── 4. an absent relation is skipped, not a crash ─────────────────────
        # The measured failure was `UndefinedTable: relation "raw_pos.transactions"
        # does not exist` on test/107's first scheduled run after a reseed. Real SQL,
        # real catalog: drop the child and prove the parent's guard loses the clause
        # instead of raising.
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE {CHILD}")
        conn.commit()
        present = ar.relations_present(conn, registry)
        kept, skipped = ar.without_absent(registry, present)
        parent_kept = next((e for e in kept if e["rel"] == PARENT), None)
        if skipped != [CHILD]:
            r.fail("an absent relation is skipped", f"skipped={skipped}")
        elif parent_kept is None:
            r.fail("an absent relation is skipped", f"{PARENT} was dropped too")
        elif parent_kept.get("blocking_children"):
            r.fail("the absent child's guard clause is dropped",
                   f"{PARENT} still guards on {parent_kept['blocking_children']}")
        else:
            r.ok("an absent relation is skipped, and so is its guard clause",
                 f"{CHILD} dropped -> {PARENT} keeps 0 blocking children")

        # ── 4b. the STATEMENT is the last word, not the snapshot ──────────────
        # Presence is a snapshot of a layer the ingest is BUILDING in the same
        # minutes: on test/107 2026-11-15 the catch-up run asked the catalog at
        # 00:17:45.97, was told "21 absent, 7 present", and then died on a table
        # its own snapshot had just called present — the ingest had created
        # `raw_pos.loyalty_point_transactions` and not yet `raw_pos.transactions`,
        # and the child's SQL names its parent. So an `UndefinedTable` raised by a
        # real statement has to skip that relation, not the run.
        ghost = dict(registry[0])
        ghost["rel"] = f"{SCRATCH}.nothing_here"
        ghost.pop("blocking_children", None)
        planned = ar.plan(conn, [ghost], days, log=lambda *_: None)
        if planned and planned[0].get("skipped") and planned[0]["planned"] == 0:
            r.ok("a statement on an absent relation skips it",
                 f"{ghost['rel']} -> planned 0, skipped")
        else:
            r.fail("a statement on an absent relation skips it", f"{planned}")
        # …and the same one level down: a parent whose guard clause names a child
        # that is gone is the shape that crashed `verify` (a NOT EXISTS against an
        # absent table); it must report the relation as skipped instead.
        guarded = dict(next(e for e in registry if e["rel"] == PARENT))
        guarded["blocking_children"] = [{"rel": CHILD, "fk_col": "transaction_id",
                                        "pk_col": "transaction_id"}]
        checked = ar.verify(conn, [guarded], days)
        if checked and checked[0].get("skipped"):
            r.ok("a guard clause on an absent table skips the parent",
                 f"{PARENT} -> skipped, no UndefinedTable")
        else:
            r.fail("a guard clause on an absent table skips the parent", f"{checked}")
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {SCRATCH} CASCADE")
            conn.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {SCRATCH} ({exc})")
        conn.close()

    # ── 5. the SOURCE half's absent-relation rule, on the real source DB ──────
    check_source_half(ar, r)
    # ── 6. the family rule: a surviving parent keeps ALL of its children ──────
    check_family_edw(ar, r)
    check_family_source(ar, r)
    # ── 7. the chain rule: a sequence may only be pruned as a SUFFIX ──────────
    check_chain_edw(ar, r)
    check_chain_source(ar, r)
    # ── 7b. a derived-state prune carries its re-derive (t_65c17e10) ──────────
    check_source_rederive(ar, r)
    # ── 8. a DAY is deleted whole, or not at all (an instant cutoff splits it) ─
    check_grain_edw(ar, r)
    check_grain_source(ar, r)
    # ── 9. a punch day is HELD WITH its trading day (t_f87dd254; SEMA-35) ─────
    check_day_hold(ar, r, "edw")
    check_day_hold(ar, r, "source")

    # ── 10. a full reload holds a parent a surviving child names (t_2fa53569) ────
    check_full_reload_hold(ar, r)

    print()
    if r.failures:
        print(f"FAILED ({len(r.failures)} of {r.checks} checks):")
        for f in r.failures:
            print(f"  - {f}")
        return 1
    print(f"All {r.checks} retention-guard checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
