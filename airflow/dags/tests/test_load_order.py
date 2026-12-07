#!/usr/bin/env python3
"""
Load-order tests (t_7e427ee6)
=============================
Run INSIDE the airflow-worker container (needs airflow, dbt's yaml, and reach to
the DAG directory):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_load_order.py

No pytest required — plain asserts, exit code 0 = pass.

What it proves, and why each part is load-bearing:

  1. Coverage. Every cross-route FK edge the dbt staging suite asserts has a
     matching entry in `REFERENCING_ROUTES` (child route first), and
     `REFERENCING_ROUTES` declares nothing the dbt suite does not assert. That
     suite is the source of truth here: adding an FK test without declaring its
     read order fails this test, which is the point — the FK is only assertable
     because the read order makes it true. An edge asserted by a singular test
     rather than a `relationships` test is credited through SINGULAR_TEST_EDGES;
     1g holds that credit to the file that earns it.
     ONE edge is credited from the RETENTION registry instead (1h): the raw layer
     has no constraints, so `apply_retention.RAW_FK_EDGES` is the only statement
     that `inv.receipts.load_id → transport.loads` exists, and `stg_inv_receipts`
     drops `load_id` on purpose — nothing in staging.yml can assert it (t_98eca7f2).
     The credit comes from that registry's own `EDGES_WITHOUT_DBT_TEST` reason and
     is refused if dbt ever gains the test, so it cannot become a standing
     exemption.
  2. Structure. Every declared pair is actually wired in the DAG: a path exists
     from the child route to the parent route, and none from the parent to the
     child, so the referenced route can never read first. Checked transitively,
     which is what a chain such as
     `pos_return_items → pos_transaction_items → pos_transactions` relies on.
     2e/2f hold the same property for EVERY edge the retention registry prunes on,
     declared pair or not: a registry edge with no path (or with a path the wrong
     way round) is a source-valid child the prune would delete.
  3. The incident. `online_order_events` and `online_order_items` are read
     before `online_orders`. That pair is the reason this test exists: reading
     the events route after the orders route left 10 events at 20:04:13.717 with
     no parent order on the test slot's fresh seed (t_7e427ee6), 8 on the dev
     slot. `online_order_events` is incremental since t_5a16129f (it used to be a
     FULL reload with no window), which is what makes its read cut an instant
     both windows can end at rather than its own last read — see 5d/5e.
  4. The read cut. Every referenced route takes the read end of its referencing
     routes as the end of its own window (`cut_from`), and every provider it
     names is upstream of it. This is the other half of the ordering: reading the
     child first fixes the missing parent, but a window that then runs to the
     parent's own task start would load a completed order whose final event the
     child had not read yet — the same defect mirrored, against
     `assert_online_orders_reconcile`. Both sides are judged at one instant now.
  5. The as-of pair (t_5a16129f). `online_orders`' rows MUTATE after insert, so an
     insert clock cannot bound the state it loads: it is declared in
     `AS_OF_ROUTES` with the clock that moves with the mutation (`updated_at`) and
     is bounded by the read instant of the route that shares that clock
     (`online_order_events`), not by its own task start and not by the latest of
     its children's cuts. The declaration, the `TABLE_CONFIGS` entry, the read
     order and the DAG wiring have to agree — that is what 5a–5f assert.
  6. The cluster's single instant (t_5a16129f). An as-of pair is one cluster, and
     every route in it ends its window at the same instant: `online_order_items`
     is `SNAPSHOT_BOUND_ROUTES`-bound to `online_order_events` too, because the
     order it references is inserted by the same transaction as the item. Left at
     its own task start it would load a row the state-bounded orders window does
     not carry — the orphan class t_7e427ee6 closed, on the insert-clock side.
     6a–6d assert the declaration, the cut, the provider being windowed and the
     one instant being shared with the as-of route.
  7. Run state (t_17137bf4). `verify_raw_vs_source` is the only leaf and carries
     `trigger_rule="all_done"`, and Airflow 3.3.0 derives a run's state from its
     leaf task instances only — so that leaf's state IS the run's state. 7a–7d
     hold that structure: one leaf, the rule still `all_done` (never
     `all_success`, which would skip the invariant exactly when a partial load
     needs measuring), every route feeding it, and the guarded callable on it.
"""
from __future__ import annotations

import importlib.util
import os
import sys
import re
from collections import deque

import yaml

# `ref('stg_pos_customers')` in a singular test's SQL. The same shape
# test_dbt_staging_order.py scans the staging models with.
REF_RE = re.compile(r"ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
STAGING_YML = os.environ.get(
    "STAGING_YML",
    "/opt/airflow/dbt/grocery/models/staging/staging.yml",
)

# The DAG module imports its siblings by bare name (`from pipeline_dag import
# build_dag`), and `python /opt/airflow/dags/tests/…` puts the TESTS directory on
# sys.path, not the dags root. Airflow's own processes get the dags folder from
# the bundle; this script has to add it, or the documented invocation dies with
# `ModuleNotFoundError: No module named 'pipeline_dag'` before asserting anything
# (measured on CT106, 2026-12-07 — the README's command had been broken since the
# suite landed).
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)
SINGULAR_TESTS_DIR = os.environ.get(
    "SINGULAR_TESTS_DIR",
    # .../dbt/<project>/models/staging/staging.yml -> .../dbt/<project>/tests
    os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(STAGING_YML))), "tests"
    ),
)
# The retention tool is pure at module level (psycopg2 is imported inside
# connect()), so its registry can be read here without a database.
RETENTION_TOOL_PATH = os.path.join(DAGS_DIR, "tools", "apply_retention.py")

# Staging models whose name is not `stg_<route>`: the two HR masters predate the
# `hr_` route prefix. `stg_hr_schedules` does shorten to its route.
MODEL_ROUTE_ALIASES = {
    "stg_employees": "hr_employees",
    "stg_locations": "hr_locations",
}

# An FK edge the dbt suite asserts through a SINGULAR test rather than a
# `relationships` test, as (singular test name, (child route, parent route)).
#
# Two edges today. `stg_pos_loyalty_members.customer_id` really is an FK to
# `stg_pos_customers.customer_id` (verisim schema.sql, asserted at the source as
# HARD-29 / SEMA-15), but a `relationships` test on it is VACUOUS AND MISLEADING
# on a pre-card slot: measured on CT107, stg_pos_customers is EMPTY while
# stg_pos_loyalty_members holds 68,576 rows whose customer_id is a typed NULL
# from the compile-time probe, so the test would pass without checking anything.
# It is asserted instead by tests/assert_customer_households_resolve.sql, which
# states its own precondition (`customer_id_available`) and is vacuous for the
# right reason.
#
# WHY THIS TABLE EXISTS RATHER THAN A LOOSER 1c. 1c is what makes adding an FK
# test without declaring its read order fail, so it must keep meaning "the dbt
# suite asserts this and nothing else" — an exemption list that silently accepts
# any edge someone forgot to justify would take that away. A singular test is
# SQL, so its edge is not machine-readable the way a `relationships` test's is;
# this names the test instead, and check 1g holds the credit to that file: it
# must exist, it must ref BOTH routes of the edge, and it must not have become
# redundant. So the credit cannot decay into a standing exemption for an
# assertion that was renamed, deleted, or superseded (t_86f02ee8).
SINGULAR_TEST_EDGES = [
    ("assert_customer_households_resolve", ("pos_loyalty_members", "pos_customers")),
    # The products → vendors FK (t_21e1d7c0). `stg_inv_products.supplier_id` has no
    # `relationships` test in staging.yml, deliberately: on a slot whose source
    # predates verisim t_57b1a1ab, stg_inv_suppliers is EMPTY while the products'
    # supplier_id is a typed NULL from the compile-time probe, so that test would
    # pass without checking anything. The FK is asserted instead by the
    # `supplier_id_unresolvable` branch of this singular test, which states its own
    # precondition (`supplier_id_available`). Declaring the read-order edge is what
    # makes that branch able to fire for the right reason: child first, so a product
    # can never cite a vendor the same run's suppliers window missed. The other two
    # branches of the same file carry the name-agreement half of SEMA-27.
    ("assert_inv_product_supplier_name_matches", ("inv_products", "inv_suppliers")),
]

PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def ref_name(to):
    """`ref('stg_locations')` → `stg_locations`; anything else returned as-is."""
    if not isinstance(to, str):
        return to
    if "'" in to:
        return to.split("'")[1]
    return to.strip()


def route_of(model_name):
    """staging model name → ingest route (task_id).

    Usually 1:1 (`stg_online_orders` → `online_orders`), with two exceptions where
    the staging model kept a shorter name than the route that serves it.
    """
    if model_name in MODEL_ROUTE_ALIASES:
        return MODEL_ROUTE_ALIASES[model_name]
    return model_name[4:] if model_name.startswith("stg_") else None


def fk_edges_from_suite():
    """Cross-route FK edges the dbt staging suite asserts, as (child, parent) models."""
    doc = yaml.safe_load(open(STAGING_YML))
    edges, unmapped = set(), set()
    for model in doc.get("models") or []:
        child = model.get("name")
        for col in model.get("columns") or []:
            tests = col.get("tests") or col.get("data_tests") or []
            for test in tests:
                if not isinstance(test, dict) or "relationships" not in test:
                    continue
                parent = ref_name(test["relationships"].get("to"))
                if route_of(child) is None or route_of(parent) is None:
                    unmapped.add(f"{child}.{col.get('name')} -> {parent}")
                    continue
                edges.add((route_of(child), route_of(parent)))
    return edges, unmapped


def singular_test_refs(test_name):
    """The staging models a named singular test refs, or None if it is not on disk.

    Read off the test's own SQL rather than off SINGULAR_TEST_EDGES, so the two
    can only agree by being right about each other: a test that stops ref'ing one
    end of its edge is caught by 1g instead of quietly crediting it.
    """
    path = os.path.join(SINGULAR_TESTS_DIR, f"{test_name}.sql")
    if not os.path.exists(path):
        return None
    with open(path) as fh:
        return {m for m in REF_RE.findall(fh.read()) if m.startswith("stg_")}


def singular_credit():
    """(creditable edges, reasons an entry does not earn its credit).

    An entry earns credit only if its test is on disk AND that test refs both
    routes of the edge, as staging models. An entry that fails either test is
    reported rather than skipped, so it shows up as its own failed check rather
    than as a silent return to 1c.
    """
    credit, reasons = set(), []
    for test_name, edge in SINGULAR_TEST_EDGES:
        child, parent = edge
        refs = singular_test_refs(test_name)
        if refs is None:
            reasons.append(f"{test_name}: no tests/{test_name}.sql")
            continue
        missing = [r for r in (child, parent) if f"stg_{r}" not in refs]
        if missing:
            reasons.append(f"{test_name}: does not ref {['stg_' + m for m in missing]}")
            continue
        credit.add(edge)
    return credit, reasons


def raw_route(relation):
    """`raw_inv.receipts` -> `inv_receipts`; the raw relation's name IS the route's.

    `RAW_FK_EDGES` names raw RELATIONS while this file and the DAG name ROUTES, and
    the registry is the only place the receipts→loads edge is written down.
    """
    schema, _, table = relation.partition(".")
    return f"{schema[4:]}_{table}" if schema.startswith("raw_") else relation


def retention_edges(route_ids):
    """The retention registry as (cross-route edges, no-dbt-test credit, skipped).

    `apply_retention.RAW_FK_EDGES` is the raw layer's statement of which
    child/parent pairs the nightly prune must respect — the raw layer has no
    constraints, so that tuple IS the contract. It is a different list from the dbt
    suite's: it can hold an edge staging cannot assert (`EDGES_WITHOUT_DBT_TEST`),
    and it omits edges dbt asserts on columns the registry never deletes by. Both
    facts are used below: 1c's allowance comes from the second, 2e/2f's coverage
    from the first.

    `skipped` names the edges this test cannot speak for — one route loading both
    ends (no read order exists), or an end that is not an ingest route at all — so
    a registry that grows such an edge shows up as a printed count rather than as a
    silent hole in the coverage.
    """
    tool = load(RETENTION_TOOL_PATH, "apply_retention_load_order")
    edges, skipped = set(), []
    for edge in tool.RAW_FK_EDGES:
        child, parent = raw_route(edge["child"]), raw_route(edge["parent"])
        tag = f'{edge["child"]}.{edge["fk_col"]} -> {edge["parent"]}'
        if child == parent:
            skipped.append(f"{tag} (both ends on route {child})")
        elif child not in route_ids or parent not in route_ids:
            skipped.append(f"{tag} (no ingest route for one end)")
        else:
            edges.add((child, parent))
    credit = {}
    for child_rel, parent_rel in tool.EDGES_WITHOUT_DBT_TEST:
        child, parent = raw_route(child_rel), raw_route(parent_rel)
        credit[(child, parent)] = tool.EDGES_WITHOUT_DBT_TEST[(child_rel, parent_rel)]
    return edges, credit, skipped


def reachable(downstream, start, goal=None, seen=None, path=None):
    """BFS over task ids. Returns the path to `goal`, or all reachable ids."""
    seen = set() if seen is None else seen
    queue = deque([(start, [start])])
    found = []
    while queue:
        node, walk = queue.popleft()
        if node in seen:
            continue
        seen.add(node)
        if goal is not None and node == goal:
            return walk
        if goal is None:
            found.append(node)
        for nxt in sorted(downstream.get(node, ())):
            if nxt not in seen:
                queue.append((nxt, walk + [nxt]))
    return found if goal is None else None


def main():
    gia = load(f"{DAGS_DIR}/grocery_ingest_api.py", "gia_load_order")

    declared = list(gia.REFERENCING_ROUTES)
    declared_set = set(declared)
    suite_edges, unmapped = fk_edges_from_suite()
    route_ids = {c[0] for c in gia.TABLE_CONFIGS}

    # ------------------------------------------------------------------
    # 1. coverage — the dbt suite and the declaration agree, both ways
    # ------------------------------------------------------------------
    check("1a every dbt FK edge is mapped onto two ingest routes",
          not unmapped, str(sorted(unmapped))[:300])

    # A singular test asserts an FK the `relationships` tests cannot (see
    # SINGULAR_TEST_EDGES), so it counts as suite coverage for 1b/1c. 1g is what
    # keeps that credit honest, and is asserted here so a broken entry is visible
    # whether or not it happened to move an edge.
    credit, credit_reasons = singular_credit()
    check("1g every declared singular-test edge is credited by that test",
          not credit_reasons, str(credit_reasons)[:400])
    suite_edges = suite_edges | credit

    # The credit that is NOT a dbt edge at all (t_98eca7f2). The raw layer has no
    # constraints, so `apply_retention.RAW_FK_EDGES` is the only statement that
    # `inv.receipts.load_id → transport.loads` exists; `stg_inv_receipts` drops
    # `load_id` on purpose, so no test in staging.yml can assert it. 1c would
    # otherwise refuse a load-bearing read-order edge the PRUNE depends on — and
    # that refusal is how this edge stayed undeclared while the registry already
    # listed it. The allowance is derived from the registry's own
    # `EDGES_WITHOUT_DBT_TEST`, so an edge can only be credited here by stating, in
    # the file that owns the delete policy, why dbt cannot see it.
    reg_edges, reg_credit, reg_skipped = retention_edges(route_ids)
    empty_reasons = sorted(f"{c} -> {p}" for (c, p), reason in reg_credit.items()
                           if not (reason or "").strip())
    not_in_registry = sorted(set(reg_credit) - reg_edges)
    stale_credit = sorted(set(reg_credit) & suite_edges)
    check("1h every registry-only credit states why dbt cannot assert it, and none "
          "has since gained a dbt test",
          not empty_reasons and not not_in_registry and not stale_credit,
          f"empty reasons={empty_reasons}; not a registry edge={not_in_registry}; "
          f"dbt asserts it now={stale_credit}")
    if reg_credit:
        print("note: read order credited from the retention registry (dbt cannot "
              f"assert it): {sorted(reg_credit)}")

    missing = sorted(suite_edges - declared_set)
    check("1b every dbt FK edge has a declared read order",
          not missing, str(missing)[:400])
    extra = sorted(declared_set - suite_edges - set(reg_credit))
    excepted = sorted(set(reg_credit) & declared_set)
    check("1c REFERENCING_ROUTES declares no edge the dbt suite does not assert "
          "(registry-justified edges excepted, see 1h)",
          not extra,
          f"{extra}"[:400] + (f"; excepted by the registry: {excepted}" if excepted else ""))
    check("1d no duplicate pairs declared", len(declared) == len(declared_set),
          f"{len(declared)} declared, {len(declared_set)} distinct")
    check("1e every declared route is a configured ingest route",
          all(r in route_ids for pair in declared for r in pair),
          str(sorted({r for pair in declared for r in pair} - route_ids)))
    check("1f no route references itself",
          all(child != parent for child, parent in declared))

    # ------------------------------------------------------------------
    # 2. structure — the DAG wires each pair child → parent, and only that way
    # ------------------------------------------------------------------
    # TaskGroup namespacing prefixes task ids (`ingest_pos.pos_transactions`), so
    # normalise to the route name — the same key REFERENCING_ROUTES uses.
    downstream = {}
    for task in gia.dag.tasks:
        key = task.task_id.rsplit(".", 1)[-1]
        downstream[key] = {t.rsplit(".", 1)[-1] for t in task.downstream_task_ids}
    route_tasks = sorted(t for t in downstream if t in route_ids)
    check("2a every configured route is a DAG task",
          len(route_tasks) == len(route_ids),
          f"{len(route_tasks)}/{len(route_ids)}")

    unwired, backwards = [], []
    for child, parent in declared:
        if reachable(downstream, child, goal=parent) is None:
            unwired.append(f"{child} -/-> {parent}")
        if reachable(downstream, parent, goal=child) is not None:
            backwards.append(f"{parent} -> {child}")
    check("2b every declared pair is wired child-before-parent",
          not unwired, str(unwired)[:400])
    check("2c no declared pair is wired parent-before-child",
          not backwards, str(backwards)[:400])

    # A cycle anywhere in the FK graph would make 2b unsatisfiable for some edge;
    # assert it directly so the failure names the node rather than a missing path.
    # (A node is on a cycle when one of its own successors can reach it back.)
    cyclic = sorted(
        t for t in route_tasks
        if any(reachable(downstream, nxt, goal=t) is not None
               for nxt in downstream.get(t, ()))
    )
    check("2d the read-order graph is acyclic", not cyclic, str(cyclic)[:300])

    # ... and the same property for EVERY edge the retention registry prunes on,
    # declared pair or not (t_98eca7f2). 2b/2c ask it of the declared pairs, which
    # is why an undeclared edge could sit in the registry with the load order
    # decided by task creation: `raw_inv.receipts → raw_transport.loads` was in
    # `RAW_FK_EDGES` and in no pair here, and 9 of 9 runs on test/107 read the loads
    # first. Transitively ordered counts — `pos_return_items` reaches
    # `pos_transactions` through `pos_returns`, and that IS the read order.
    unordered_edges, backwards_edges = [], []
    for child, parent in sorted(reg_edges):
        if reachable(downstream, child, goal=parent) is None:
            unordered_edges.append(f"{child} -/-> {parent}")
        if reachable(downstream, parent, goal=child) is not None:
            backwards_edges.append(f"{parent} -> {child}")
    check("2e every retention-registry edge is ordered child-before-parent",
          not unordered_edges,
          f"{len(reg_edges)} cross-route edge(s), {len(reg_skipped)} not this DAG's; "
          f"unordered={unordered_edges}"[:500])
    check("2f no retention-registry edge is ordered parent-before-child",
          not backwards_edges, str(backwards_edges)[:400])
    if reg_skipped:
        print(f"note: registry edges with no read order to assert ({len(reg_skipped)}): "
              f"{reg_skipped}")

    # ------------------------------------------------------------------
    # 3. the incident this card is about (t_7e427ee6)
    # ------------------------------------------------------------------
    for child in ("online_order_events", "online_order_items"):
        path = reachable(downstream, child, goal="online_orders")
        check(f"3 {child} is read before online_orders",
              path is not None, str(path) if path else "no path")

    # ------------------------------------------------------------------
    # 4. the read cut — a referenced route takes its children's read end as the
    #    end of its window, so both sides of a foreign key are judged at one
    #    instant instead of across the scheduler's gap between the two tasks
    # ------------------------------------------------------------------
    op_by_route = {}
    for task in gia.dag.tasks:
        key = task.task_id.rsplit(".", 1)[-1]
        if key in route_ids:
            op_by_route[key] = task
    cut_from = {}
    for child, parent in declared:
        cut_from.setdefault(parent, set()).add(child)
    cut_wiring, cut_orphans = [], []
    for parent, children in sorted(cut_from.items()):
        op = op_by_route.get(parent)
        if op is None:
            continue
        got = list((op.op_kwargs or {}).get("cut_from") or [])
        if got != sorted(children):
            cut_wiring.append(f"{parent}: {got} != {sorted(children)}")
        # The cut is only there to be used if the providers have already run —
        # which is the same edge the read order asserts, so re-assert it here:
        # a plumbing that names a task that is not upstream would silently fall
        # back to the parent's own task start.
        for child in got:
            if reachable(downstream, child, goal=parent) is None:
                cut_orphans.append(f"{parent} <- {child}")
    check("4a every referenced route takes exactly its children's read cut",
          not cut_wiring, str(cut_wiring)[:400])
    check("4b every cut provider is upstream of the route that uses it",
          not cut_orphans, str(cut_orphans)[:400])
    check("4c a route nothing references and that is not snapshot-bound carries no cut "
          "(own task start, as before)",
          all(not (op.op_kwargs or {}).get("cut_from")
              for r, op in op_by_route.items()
              if r not in cut_from
              and r not in (getattr(gia, "SNAPSHOT_BOUND_ROUTES", {}) or {})),
          str(sorted(r for r, op in op_by_route.items()
                     if r not in cut_from
                     and r not in (getattr(gia, "SNAPSHOT_BOUND_ROUTES", {}) or {})
                     and (op.op_kwargs or {}).get("cut_from")))[:300])

    # ------------------------------------------------------------------
    # 5. the as-of pair (t_5a16129f) — a referenced route whose rows MUTATE
    #    after insert is bounded by the read instant of the route that shares
    #    its clock, not by its own task start
    # ------------------------------------------------------------------
    cfg = {c[0]: c for c in gia.TABLE_CONFIGS}
    as_of = dict(getattr(gia, "AS_OF_ROUTES", {}) or {})

    well_formed = all(
        c.get("state_clock") and c.get("bounds") and c.get("bounded_by")
        for c in as_of.values()
    )
    check("5a every as-of route declares a clock, its bounds and its bounder",
          bool(as_of) and well_formed, str(as_of))

    for route, decl in sorted(as_of.items()):
        c = cfg.get(route)
        clock = decl.get("state_clock")
        bounds = tuple(decl.get("bounds") or ())
        provider = decl.get("bounded_by")

        # The route is anchored on the clock that MOVES with the mutation, and
        # windowed by it — an insert clock here would either miss the state change
        # or (bounded by the child's instant) lose the row instead of delaying it.
        c_shape = (c[5], c[6], c[7], c[8]) if c else None
        check(f"5b {route} is configured on its declared state clock and bounds",
              c_shape == ("incremental", clock, *bounds),
              f"config={c_shape} declared={('incremental', clock, *bounds)}")

        # ... and the instant it is bounded by comes from a route it already
        # declares as a child, read first (REFERENCING_ROUTES × the DAG edges).
        check(f"5c {route}'s bound comes from {provider}, declared as its child",
              (provider, route) in declared_set,
              f"declared pairs including {route}: "
              f"{sorted(p for p in declared if route in p)}")

        # The provider must be WINDOWED. An incremental route's cut is its window
        # end — one instant both windows can end at. A `full` provider returns its
        # last read instead (and ignores the cut itself), so the pair would end at
        # two different instants: the half-wired state t_5a16129f closed.
        p_shape = (cfg[provider][5], cfg[provider][6], cfg[provider][7],
                   cfg[provider][8]) if provider in cfg else None
        check(f"5d {provider} is windowed, so its cut is an instant and not a read",
              p_shape is not None and p_shape[0] == "incremental"
              and p_shape[2] and p_shape[3] and p_shape[3].endswith("_before"),
              f"{provider} config={p_shape}")

        # The cut is taken from that provider *specifically*: a plain cut_from
        # route uses the latest of its children's cuts, which here would let a
        # sibling child that started a second later push the bound past the window
        # the events were read in.
        op = op_by_route.get(route)
        got_cut_from = list((op.op_kwargs or {}).get("cut_from") or []) if op else []
        check(f"5e {route} takes its cut from {provider} specifically",
              provider in got_cut_from,
              f"cut_from={got_cut_from}")

        # The bound is the state clock's own `*_before` bound — the shape the
        # provider's window ends on too — and NOT the insert clock's, so both
        # sides of the pair end on the same kind of instant. Named, not compared:
        # the value is runtime (test_incremental_watermarks 5b drives it).
        p_end = cfg[provider][8] if provider in cfg else None
        check(f"5f {route}'s end bound is its state clock's own end bound, "
              f"not an insert-clock one",
              c is not None and p_end is not None
              and c[8] == f"{clock.rsplit('_', 1)[0]}_before" and c[8] != p_end,
              f"{route}.end={c[8] if c else None} {provider}.end={p_end}")

    # ------------------------------------------------------------------
    # 6. the cluster's single instant (t_5a16129f) — a route that must end its
    #    window at another route's read instant without referencing it, so the
    #    whole cluster is judged at one point in time (state AND foreign key)
    # ------------------------------------------------------------------
    snapshot = dict(getattr(gia, "SNAPSHOT_BOUND_ROUTES", {}) or {})

    check("6a every snapshot-bound route names a declared instant route",
          bool(snapshot) and all(k in cfg and v in cfg and k != v
                                 for k, v in snapshot.items()),
          str(snapshot))

    as_of_providers = {d.get("bounded_by") for d in as_of.values()}
    for route, instant_route in sorted(snapshot.items()):
        # The bound has to reach the task as a cut provider AND the provider has
        # to be read first — a name without the edge would fall back to the
        # route's own task start, which is the instant this declaration exists to
        # stop using.
        op = op_by_route.get(route)
        got = list((op.op_kwargs or {}).get("cut_from") or []) if op else []
        check(f"6b {route} takes the cut of {instant_route} it is bound to",
              instant_route in got, f"cut_from={got}")

        # The provider must be WINDOWED: an incremental route's cut is its window
        # end, one instant another route's window can end at. A `full` route
        # returns its last read instead, which is a different instant every run.
        i_shape = (cfg[instant_route][5], cfg[instant_route][6],
                   cfg[instant_route][7], cfg[instant_route][8])
        check(f"6c {instant_route} is windowed, so {route} ends at an instant",
              i_shape[0] == "incremental" and i_shape[2] and i_shape[3]
              and i_shape[3].endswith("_before"),
              f"{instant_route} config={i_shape}")

        # ... and it is the SAME instant the state route of the cluster is
        # bounded by, which is what makes this one cluster rather than two: the
        # state read and the foreign key are then judged at one point in time.
        check(f"6d {instant_route} is the instant the as-of route is bounded by "
              f"(one instant for the cluster)",
              instant_route in as_of_providers,
              f"as-of providers={sorted(p for p in as_of_providers if p)}")

    # ------------------------------------------------------------------
    # 7. run state (t_17137bf4) — a failed load must not leave the run green
    #
    # Airflow 3.3.0 derives a DAG run's terminal state from its LEAF task
    # instances only (airflow/models/dagrun.py -> `_tis_for_dagrun_state` ->
    # `is_effective_leaf` -> `leaf_tis`). This DAG has exactly one leaf, so that
    # leaf's state IS the run's state — which is why `all_done` on it once let a
    # failed ingest task report `success` (measured on CT107 2026-10-25: 1 failed
    # + 6 upstream_failed, dag_run.state = success, raw_inv.dsd_deliveries 46/52).
    # 7a-7d hold the structure the fix relies on: if a later change adds a second
    # leaf or flips the rule to all_success, run state stops being decided by a
    # task that knows about the loads. The guard's behaviour is proved in
    # test_verify_raw_vs_source.py section 9.
    # ------------------------------------------------------------------
    leaves = sorted(t.task_id for t in gia.dag.tasks if not t.downstream_task_ids)
    check("7a verify_raw_vs_source is the DAG's only leaf, so its state IS the run state",
          leaves == [gia._VERIFY_TASK_ID], str(leaves))

    verify_task = gia.dag.get_task(gia._VERIFY_TASK_ID)
    # Compared on the enum's VALUE, not str(): Airflow 3.3 keeps trigger_rule as a
    # TriggerRule enum whose str() is `<TriggerRule.ALL_DONE: 'all_done'>`.
    rule = getattr(verify_task, "trigger_rule", None)
    check("7b verify keeps trigger_rule=all_done — it must RUN when a sibling fails "
          "(all_success would skip the invariant exactly when a partial load needs it)",
          getattr(rule, "value", rule) == "all_done", f"trigger_rule={rule!r}")

    # The guard can only see, and only speaks for, tasks that feed this leaf. A route
    # wired anywhere else would fail without touching the run state.
    stray = [t for t in route_tasks
             if reachable(downstream, t, goal=gia._VERIFY_TASK_ID) is None]
    check("7c every ingest route task feeds the verify leaf", not stray, str(stray)[:300])

    # ... and the leaf must run the GUARDED callable: swapping in another callable
    # keeps 7a/7b true while the run-state channel disappears.
    check("7d the leaf runs the guarded callable",
          verify_task.python_callable is gia.verify_raw_vs_source,
          str(getattr(verify_task, "python_callable", None)))

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
