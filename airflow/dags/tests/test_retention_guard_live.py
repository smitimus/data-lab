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
     and with `grain="day"` must take it whole — or leave it wholly alone.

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


def same_instant(cutoff_text: str, expected, seconds: float = 2.0) -> bool:
    """Is `cutoff_text` the same instant as `expected`, to within a second or two?

    The cutoff a run RECORDS and the one this suite COMPUTED are two `now()`
    evaluations (the window is `now() - interval`), so they are never equal — they
    are a few hundred ms apart. Comparing their second-truncated text made this
    assertion fail whenever the two calls straddled a second boundary: measured on
    dev/106, 2 of 5 consecutive runs red on the same code, and red for a reason that
    has nothing to do with the grain under test. Compare the arrows, not the text.
    """
    try:
        got = datetime.fromisoformat(cutoff_text)
    except (TypeError, ValueError):
        return False
    return abs((got - expected).total_seconds()) <= seconds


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
        # A SOURCE_HOLD entry is a POLICY flag about the real source database, not
        # a property of the chain SQL. This suite pins the chain rule on a scratch
        # schema, so the flag is dropped here and the policy itself is pinned by
        # `test_retention_registry.py` (checks 26) plus the slot measurement in
        # t_0e8e2bc7. Leaving it on would delete nothing and assert the rule is
        # vacuous — which is the opposite of what this suite exists to prove.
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


HOLD_SRC = "retention_hold_src"


def check_source_hold(ar, r: Result) -> None:
    """A relation whose state is DERIVED elsewhere is HELD at the source (t_0e8e2bc7).

    The hold is a property of `--target source`, not of the chain SQL, so it is
    proven the way the other rules are: the REAL registry entry, the source's own
    typed columns, a real `plan` and `apply`, and the CONTROL — the same entry with
    the hold removed must take the rows. Without the control a green run cannot
    distinguish "held" from "there was nothing to take", and this is the one rule
    whose whole point is that nothing is taken.

    Measured shape: three consecutive ledger rows of one member, all older than the
    window, so the unheld delete is a plain row delete with no family and no chain
    in the way. The chain rule is deliberately not exercised here — it is
    `check_chain_source`'s job, and it CANNOT see this defect anyway: it keeps the
    identity between neighbours and is blind to the constant shift per member that a
    deleted prefix leaves behind (HARD-42 = 76 offenders, HARD-43 = 1 member, from
    ONE 42-point row on dev/106).
    """
    try:
        src = ar.connect(profiles_dir=ar.PROFILES_DIR, dsn=ar.source_dsn(),
                         profile_name=ar.PROFILE_NAME)
    except Exception as exc:                              # noqa: BLE001 - diagnostic
        print(f"  SKIP  source hold — no source DB connection here "
              f"({type(exc).__name__})")
        return
    src.autocommit = False
    days = ar.DEFAULT_SOURCE_DAYS
    old = stamp(days + 5)
    rel = {name: f"{HOLD_SRC}.{name}" for name in
           ("transactions", "loyalty_point_transactions")}
    try:
        with src.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {HOLD_SRC} CASCADE")
            cur.execute(f"CREATE SCHEMA {HOLD_SRC}")
            cur.execute(f"CREATE TABLE {rel['transactions']} ("
                        f"transaction_id text PRIMARY KEY, "
                        f"transaction_dt timestamptz NOT NULL, subtotal numeric)")
            cur.execute(f"CREATE TABLE {rel['loyalty_point_transactions']} ("
                        f"pt_id text PRIMARY KEY, member_id text NOT NULL, "
                        f"transaction_id text REFERENCES "
                        f"{rel['transactions']}(transaction_id), "
                        f"points_earned int NOT NULL, points_redeemed int NOT NULL, "
                        f"balance_after int NOT NULL)")
            cur.executemany(f"INSERT INTO {rel['transactions']} VALUES (%s, %s, 1.00)",
                            [(f"t{i}", old) for i in (1, 2, 3)])
            # A +42 prefix: row 1 is the member's OLDEST, rows 2-3 keep balances that
            # still count it. That is the measured defect verbatim.
            cur.executemany(
                f"INSERT INTO {rel['loyalty_point_transactions']} "
                f"VALUES (%s, 'M1', %s, %s, 0, %s)",
                [("p1", "t1", 42, 42), ("p2", "t2", 0, 42), ("p3", "t3", 0, 42)])
        src.commit()

        by_rel = {e["rel"]: e for e in ar.resolve_registry("source")}
        entry = dict(by_rel["pos.loyalty_point_transactions"])
        if not entry.get("source_hold"):
            r.fail("the source registry holds the derived-state ledger",
                   "resolve_registry('source') produced an entry with no "
                   "source_hold — the delete this check exists to stop is "
                   "enableable again")
            return
        entry["rel"] = rel["loyalty_point_transactions"]
        entry["parent"] = rel["transactions"]
        entry.pop("blocking_children", None)
        entry.pop("chain", None)      # not under test here; see the docstring
        registry = ar.apply_source_graph(src, [entry])
        print(f"  source hold — scratch schema {HOLD_SRC}, window {days}d")

        # ── the held entry plans nothing and takes nothing ──────────────────
        # `planned` keeps its meaning everywhere else in this tool: the rows the
        # DATE predicate selects. What a held entry changes is `deleted` (0) and
        # the `held`/`reason` pair that says why — the same shape a family-held
        # parent has, so the audit row is comparable across runs.
        planned = next(x for x in ar.plan(src, registry, days, log=lambda *_: None)
                       if x["relation"] == rel["loyalty_point_transactions"])
        if planned["planned"] != 3 or planned.get("held") != 3:
            r.fail("a held entry counts what it keeps",
                   f"planned={planned['planned']} held={planned.get('held')!r} "
                   f"(both must be 3: the predicate selects all three)")
        elif "HARD-42" not in (planned.get("reason") or ""):
            r.fail("a held entry carries its reason", f"{planned.get('reason')!r}")
        else:
            r.ok("a held entry counts what it keeps and carries its reason",
                 f"planned=held=3, reason names HARD-42")
        rows = ar.apply(src, registry, days, ar.DEFAULT_MAX_ROWS,
                        family=registry, log=lambda *_: None)
        deleted = sum(x["deleted"] for x in rows)
        left = _count(src, rel["loyalty_point_transactions"])
        if deleted or left != 3:
            r.fail("apply() takes nothing from a held relation",
                   f"deleted={deleted}, left={left}")
        else:
            r.ok("apply() takes nothing from a held relation",
                 "0 deleted, all 3 ledger rows still there")

        # ── the CONTROL: the same entry without the hold takes them ─────────
        unheld = dict(entry)
        unheld.pop("source_hold", None)
        control = ar.apply_source_graph(src, [unheld])
        rows = ar.apply(src, control, days, ar.DEFAULT_MAX_ROWS,
                        family=control, log=lambda *_: None)
        deleted = sum(x["deleted"] for x in rows)
        left = _count(src, rel["loyalty_point_transactions"])
        if deleted != 3 or left != 0:
            r.fail("without the hold the same delete takes all three", 
                   f"deleted={deleted}, left={left} — the fixture cannot prove "
                   f"the hold, or the hold is being applied to the wrong thing")
        else:
            r.ok("without the hold the same delete takes all three",
                 "deleted=3, left=0 — the +42 prefix delete the hold prevents")
    finally:
        try:
            with src.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {HOLD_SRC} CASCADE")
            src.commit()
        except Exception as exc:                          # noqa: BLE001 - diagnostic
            print(f"cleanup: could not drop {HOLD_SRC} ({exc})")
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
                      and same_instant(plan_instant["cutoff"], instant_cutoff)
                      and not same_instant(plan_day["cutoff"], instant_cutoff))
        if not (differed and own_cutoff):
            r.fail("plan() resolves the cutoff per entry",
                   f"planned day={plan_day['planned']} instant="
                   f"{plan_instant['planned']} (expected 1/2); cutoffs day="
                   f"{plan_day['cutoff']!r} instant={plan_instant['cutoff']!r} — "
                   f"a run-wide cutoff plans the same rows for both grains")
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
        # …and the tolerance is not a rubber stamp: the day row's cutoff sits the
        # time-of-day(now) away from the instant one, and must NOT be accepted as
        # it. The gap is measured, not quoted: a hardcoded "~7 h" was only right
        # for a run in the mid-afternoon.
        if same_instant(day_row["cutoff"], instant_cutoff):
            r.fail("the cutoff comparison can tell two instants apart",
                   f"day cutoff {day_row['cutoff']!r} accepted as "
                   f"{instant_cutoff.isoformat()!r}")
        else:
            gap_h = (instant_cutoff - datetime.fromisoformat(
                day_row["cutoff"])).total_seconds() / 3600
            r.ok("the cutoff comparison can tell two instants apart",
                 f"the day row's cutoff is {gap_h:.1f} h from the instant one and "
                 f"is rejected")

        # 5. and `verify()` reads the same per-entry cutoff, after the deletes. Both
        #    tables must be clean AT THEIR OWN grain; the assertion that matters is
        #    that the two rows were judged at different instants, so a run-wide
        #    cutoff (the instant table verified at the day's midnight) is red here.
        #    The three operations are one code path for both targets, so proving the
        #    wiring on the EDW covers the source half too.
        ver = {x["relation"]: x
               for x in ar.verify(conn, registry, days, family=registry)}
        ver_day = ver[f"{GRAIN}.events_{ar.GRAIN_DAY}"]
        ver_instant = ver[f"{GRAIN}.events_{ar.GRAIN_INSTANT}"]
        if (ver_day.get("grain") != ar.GRAIN_DAY
                or ver_instant.get("grain") != ar.GRAIN_INSTANT
                or not same_instant(ver_day["cutoff"], day_cutoff)
                or not same_instant(ver_instant["cutoff"], instant_cutoff)
                or same_instant(ver_day["cutoff"], instant_cutoff)):
            r.fail("verify() resolves the cutoff per entry",
                   f"day={ver_day.get('grain')} {ver_day['cutoff']!r}, "
                   f"instant={ver_instant.get('grain')} {ver_instant['cutoff']!r}")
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
    check_source_hold(ar, r)
    # ── 8. a DAY is deleted whole, or not at all (an instant cutoff splits it) ─
    check_grain_edw(ar, r)
    check_grain_source(ar, r)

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
