#!/usr/bin/env python3
"""
Support load-order tests (t_e2095aa8)
=====================================
Run INSIDE the airflow-worker container (needs airflow and dbt's yaml):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_support_load_order.py

No pytest required — plain asserts, exit code 0 = pass.

`support_ingest_api.py`'s `REFERENCING_ROUTES` comment promises this file: it
says the list is the cross-table FK edges `dbt/support/models/staging/staging.yml`
asserts and that this suite fails when the two drift apart. Until this file
existed that promise was the whole guard — a comment naming a test in no commit —
and the list had already drifted: FIVE yml `relationships` edges had no declaring
entry (a comment, a ticket action, a chat message and a chat session could each
be read after the employee they cite, and an employee after its location), so
their order was decided by task-creation luck and the orphan would have surfaced
later as a `relationships_*` staging error that reads like bad source data.

What it proves, mirroring `dags/tests/test_load_order.py` (the grocery suite):

  1. Coverage, in BOTH directions. Every cross-route FK edge the support staging
     suite asserts has a matching entry in `REFERENCING_ROUTES` (child route
     first), and `REFERENCING_ROUTES` declares nothing the suite does not assert.
     Two edges are credited from the SOURCE schema instead of from a
     `relationships` test (1g): `stg_support_surveys` exposes `customer_id` and
     `agent_id`, both real FKs at verisim support/generator/schema.sql:234-235,
     but staging.yml documents neither column and so tests neither. The credit is
     held to the column's presence in the model's own SQL and is refused the
     moment dbt gains the test, so it cannot become a standing exemption.
  2. Structure. Every declared pair is wired in the DAG: a path exists from the
     child route to the parent route, and none from the parent to the child, so
     the referenced route can never read first. Checked transitively (Airflow
     dependencies are), and the graph must be acyclic.
  3. The read cut. Every referenced route takes the read end of its referencing
     routes as the end of its own window (`cut_from`) — the other half of the
     ordering, and the half support shares with grocery. A child-first read fixes
     the missing parent; a parent window that then ran to its own task start would
     load a parent whose child had already been read, which is the same defect
     mirrored. Support has no as-of pair and no snapshot-bound route (unlike
     grocery's t_5a16129f cluster), so 3c holds unconditionally: a route nothing
     references carries no cut at all.
  4. The promise. The DAG comment names this suite, and the file it names is this
     one — the claim and the guard checked as one object, because a comment naming
     a test is exactly the defect this card was filed for.
  5. Run state (the grocery suite's 7a–7d, adapted). `verify_raw_vs_source` is the
     DAG's only leaf and carries `trigger_rule="all_done"`; Airflow 3 derives a
     run's terminal state from its leaf task instances only, so that leaf's state
     IS the run's state. 5a–5d hold the structure: one leaf, the rule still
     `all_done` (never `all_success`, which would skip the invariant exactly when
     a partial load needs measuring), every route feeding it, and the guarded
     callable on it.

Not asserted here, because support has no equivalent: the retention-registry
coverage of the grocery suite (1h/2e/2f) — support's loads are not pruned by
`apply_retention`, whose registry is grocery-only.

`dags/tests/test_support_ingest_contract.py` does NOT assert the run-state shape:
it holds registry claims only (no test there touches the verify task). It is also
pytest-style with no `__main__` and no pytest inside `airflow-worker`, so it
cannot run in this stack at all (t_bddc7add). 5a–5d are what pin that shape for
support — do not point a reader at the contract suite for it.
"""
from __future__ import annotations

import importlib.util
import os
import re
import sys
from collections import deque

import yaml

# `ref('stg_support_tickets')` in a relationships test or a model.
REF_RE = re.compile(r"ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
STAGING_YML = os.environ.get(
    "STAGING_YML",
    "/opt/airflow/dbt/support/models/staging/staging.yml",
)
MODELS_DIR = os.path.dirname(STAGING_YML)
DAG_FILE = os.path.join(DAGS_DIR, "support_ingest_api.py")

# The DAG module imports its siblings by bare name (`from pipeline_dag import
# build_dag`), and `python /opt/airflow/dags/tests/…` puts the TESTS directory on
# sys.path, not the dags root. Airflow's own processes get the dags folder from
# the bundle; this script has to add it, or the documented invocation dies with
# `ModuleNotFoundError: No module named 'pipeline_dag'` before asserting anything.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

# Staging model name → ingest route (task_id). The support models all carry a
# `stg_support_` prefix and most routes strip it (`stg_support_chat_messages` →
# `chat_messages`), but the ticketing routes KEEP it (`stg_support_tickets` →
# `support_tickets`) because they predate the `stg_support_` model prefix. So the
# mapping is derived (strip `stg_`, then `support_`) and only the exception is
# named here: the surveys route is `survey_surveys` after its raw schema while the
# model is `stg_support_surveys`.
MODEL_ROUTE_ALIASES = {
    "stg_support_surveys": "survey_surveys",
}

# The DAG's verify task. Unlike grocery's module this one exports no constant for
# it (`support_ingest_api.py` builds the operator inline), so the id is pinned
# HERE; 5a fails if the DAG renames it rather than the check silently passing.
VERIFY_TASK_ID = "verify_raw_vs_source"

# An FK edge the support staging suite does NOT assert, credited from the source
# schema instead: (child route, parent route, child column in the model, why).
#
# These are `survey.surveys`' two foreign keys. verisim's schema declares them
# (`customer_id UUID REFERENCES support.customers(customer_id)` at
# support/generator/schema.sql:234, `agent_id UUID REFERENCES
# hr.employees(employee_id)` at :235) and `stg_support_surveys.sql` projects both
# columns, but the model's yml documents neither, so no `relationships` test
# exists and the edge cannot be derived from the suite. The read order still
# matters for the same reason it matters everywhere: a survey read after its
# employee route can cite an employee that route's read had already closed over.
#
# WHY A LIST INSTEAD OF A LOOSER 1c. 1c is what makes adding an FK test without
# declaring its read order fail, so it must keep meaning "the dbt suite asserts
# this and nothing else". An entry here is refused by 1g as soon as the yml gains
# the test (the credit would then be a stale copy of the suite) and as soon as
# the model stops exposing the column. Grocery's SINGULAR_TEST_EDGES is the same
# shape for the same reason.
SOURCE_FK_EDGES = [
    ("survey_surveys", "support_customers", "customer_id",
     "verisim support/generator/schema.sql:234 — customer_id REFERENCES support.customers"),
    ("survey_surveys", "hr_employees", "agent_id",
     "verisim support/generator/schema.sql:235 — agent_id REFERENCES hr.employees"),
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
    """`ref('stg_support_queues')` → `stg_support_queues`; anything else as-is."""
    if not isinstance(to, str):
        return to
    if "'" in to:
        return to.split("'")[1]
    return to.strip()


def route_of(model_name, route_ids):
    """staging model name → ingest route, or None if it maps onto no route.

    Derived, not tabulated: `stg_support_chat_messages` loses the whole
    `stg_support_` prefix, `stg_support_tickets` only the `stg_` (the route keeps
    the industry word), and each candidate is accepted only if TABLE_CONFIGS
    actually declares it — an unmapped edge is then REPORTED by 1a rather than
    silently dropped from coverage.
    """
    if model_name in MODEL_ROUTE_ALIASES:
        route = MODEL_ROUTE_ALIASES[model_name]
        return route if route in route_ids else None
    if not model_name.startswith("stg_"):
        return None
    base = model_name[4:]
    candidates = [base]
    if base.startswith("support_"):
        candidates.append(base[len("support_"):])
    for candidate in candidates:
        if candidate in route_ids:
            return candidate
    return None


def fk_edges_from_suite(route_ids):
    """Cross-route FK edges the dbt staging suite asserts, as (child, parent) routes.

    `unmapped` names the pairs that are cross-MODEL but not cross-ROUTE (or whose
    model maps onto no route) — the case 1a exists for, because such an edge has
    no read order to declare and would otherwise vanish from the coverage check.
    """
    doc = yaml.safe_load(open(STAGING_YML))
    edges, unmapped = set(), set()
    for model in doc.get("models") or []:
        child_model = model.get("name")
        for col in model.get("columns") or []:
            tests = col.get("tests") or col.get("data_tests") or []
            for test in tests:
                if not isinstance(test, dict) or "relationships" not in test:
                    continue
                parent_model = ref_name(test["relationships"].get("to"))
                if parent_model == child_model:
                    continue  # self-reference: no read order exists to declare
                child = route_of(child_model, route_ids)
                parent = route_of(parent_model, route_ids)
                if child is None or parent is None:
                    unmapped.add(f"{child_model}.{col.get('name')} -> {parent_model}")
                    continue
                edges.add((child, parent))
    return edges, unmapped


def model_of(route):
    """ingest route → staging model file stem (the inverse of route_of)."""
    for model, aliased in MODEL_ROUTE_ALIASES.items():
        if aliased == route:
            return model
    for candidate in (f"stg_{route}", f"stg_support_{route}"):
        if os.path.exists(os.path.join(MODELS_DIR, f"{candidate}.sql")):
            return candidate
    return f"stg_{route}"


def source_fk_credit(suite_edges):
    """(creditable edges, reasons an entry does not earn its credit).

    An entry earns credit only if its child's staging SQL exposes the named
    column AND the suite does not assert the edge. Both failures are reported, so
    a stale credit shows up as its own failed check instead of silently widening
    1c — this is the "no standing exemptions" rule.
    """
    credit, reasons = set(), []
    for child, parent, column, why in SOURCE_FK_EDGES:
        edge = (child, parent)
        if edge in suite_edges:
            reasons.append(f"{child} -> {parent}: staging.yml asserts it now — "
                           f"drop the credit, 1b covers it")
            continue
        if not (why or "").strip():
            reasons.append(f"{child} -> {parent}: no reason cites the source FK")
            continue
        path = os.path.join(MODELS_DIR, f"{model_of(child)}.sql")
        if not os.path.exists(path):
            reasons.append(f"{child} -> {parent}: no {os.path.basename(path)}")
            continue
        with open(path) as fh:
            body = fh.read()
        if not re.search(rf"\b{re.escape(column)}\b", body):
            reasons.append(f"{child} -> {parent}: {model_of(child)} does not "
                           f"expose {column}")
            continue
        # The column must be projected as a COLUMN, not merely mentioned in the
        # model's commentary: `agent_id::uuid as agent_id` and friends.
        if not re.search(rf"\b{re.escape(column)}\b\s*(::[a-z ]+)?\bas\s+{re.escape(column)}\b",
                         body):
            reasons.append(f"{child} -> {parent}: {model_of(child)} does not "
                           f"ALIAS {column} (a mention in prose is not a column)")
            continue
        credit.add(edge)
    return credit, reasons


def reachable(downstream, start, goal=None, seen=None):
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
    si = load(DAG_FILE, "si_load_order")

    declared = list(si.REFERENCING_ROUTES)
    declared_set = set(declared)
    route_ids = {c[0] for c in si.TABLE_CONFIGS}
    suite_edges, unmapped = fk_edges_from_suite(route_ids)

    # ------------------------------------------------------------------
    # 1. coverage — the dbt suite and the declaration agree, both ways
    # ------------------------------------------------------------------
    check("1a every dbt FK edge is mapped onto two ingest routes",
          not unmapped, str(sorted(unmapped))[:300])

    # The credit that is not a dbt edge (see SOURCE_FK_EDGES). Asserted first so a
    # broken entry is visible whether or not it happened to move an edge.
    credit, credit_reasons = source_fk_credit(suite_edges)
    check("1g every source-FK credit is earned: the suite does not assert it, the "
          "reason cites the source FK, and the child model exposes the column",
          not credit_reasons, str(credit_reasons)[:400])
    suite_edges = suite_edges | credit

    missing = sorted(suite_edges - declared_set)
    check("1b every dbt FK edge has a declared read order",
          not missing, str(missing)[:400])
    extra = sorted(declared_set - suite_edges)
    check("1c REFERENCING_ROUTES declares no edge the dbt suite does not assert "
          "(source-FK credits excepted, see 1g)",
          not extra, f"{extra}"[:400])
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
    # TaskGroup namespacing prefixes task ids (`ingest_raw_support.support_tickets`),
    # so normalise to the route name — the same key REFERENCING_ROUTES uses.
    downstream = {}
    for task in si.dag.tasks:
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

    # A cycle would make 2b unsatisfiable for some edge; assert it directly so the
    # failure names the node rather than a missing path.
    cyclic = sorted(
        t for t in route_tasks
        if any(reachable(downstream, nxt, goal=t) is not None
               for nxt in downstream.get(t, ()))
    )
    check("2d the read-order graph is acyclic", not cyclic, str(cyclic)[:300])

    # ------------------------------------------------------------------
    # 3. the read cut — a referenced route ends its window where its children's
    #    reads ended, so both sides of a foreign key are judged at one instant
    # ------------------------------------------------------------------
    op_by_route = {}
    for task in si.dag.tasks:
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
        for child in got:
            if reachable(downstream, child, goal=parent) is None:
                cut_orphans.append(f"{parent} <- {child}")
    check("3a every referenced route takes exactly its children's read cut",
          not cut_wiring, str(cut_wiring)[:400])
    check("3b every cut provider is upstream of the route that uses it",
          not cut_orphans, str(cut_orphans)[:400])
    # Support has no as-of pair and no SNAPSHOT_BOUND_ROUTES, so this holds with
    # no exemption: a route nothing references starts its window at its own task.
    unreferenced_with_cut = sorted(
        r for r, op in op_by_route.items()
        if r not in cut_from and (op.op_kwargs or {}).get("cut_from")
    )
    check("3c a route nothing references carries no read cut",
          not unreferenced_with_cut, str(unreferenced_with_cut)[:300])

    # ------------------------------------------------------------------
    # 4. the promise itself — the DAG comment names a file that exists
    #
    # This suite exists because that comment named a file in no commit: the list
    # was documented as guarded by a test that had never been written. The claim
    # and the guard are checked as one thing, so a later edit that renames this
    # file (or drops the sentence) fails here instead of leaving a reader to
    # believe whatever the comment last said.
    # ------------------------------------------------------------------
    with open(DAG_FILE) as fh:
        dag_src = fh.read()
    check("4a support_ingest_api.py names this suite as the guard of "
          "REFERENCING_ROUTES",
          "test_support_load_order.py" in dag_src,
          "the DAG comment no longer names a guard — say what replaced it")
    check("4b the file the comment names is this one, and it is on disk",
          os.path.basename(__file__) == "test_support_load_order.py"
          and os.path.exists(os.path.join(DAGS_DIR, "tests",
                                          "test_support_load_order.py")),
          os.path.basename(__file__))

    # ------------------------------------------------------------------
    # 5. run state (the grocery suite's 7a-7d) — a failed load must not leave
    #    the run green
    #
    # Airflow 3 derives a DAG run's terminal state from its LEAF task instances
    # only (airflow/models/dagrun.py -> `_tis_for_dagrun_state` ->
    # `is_effective_leaf` -> `leaf_tis`). This DAG has exactly one leaf, so that
    # leaf's state IS the run's state, which is why `all_done` on it is
    # load-bearing: it has to RUN when a sibling fails, and `all_success` would
    # skip the invariant exactly when a partial load needs measuring (grocery
    # measured that on CT107 2026-10-25: 1 failed + 6 upstream_failed,
    # dag_run.state = success). 5a-5d hold the structure; the guard's behaviour
    # is proved in grocery's test_verify_raw_vs_source.py section 9, and support's
    # first ingest run on dev reddened through this leaf (t_3c8e4bdd).
    # ------------------------------------------------------------------
    leaves = sorted(t.task_id for t in si.dag.tasks if not t.downstream_task_ids)
    check("5a verify_raw_vs_source is the DAG's only leaf, so its state IS the run state",
          leaves == [VERIFY_TASK_ID], str(leaves))

    verify_task = si.dag.get_task(VERIFY_TASK_ID)
    # Compared on the enum's VALUE, not str(): Airflow 3 keeps trigger_rule as a
    # TriggerRule enum whose str() is `<TriggerRule.ALL_DONE: 'all_done'>`.
    rule = getattr(verify_task, "trigger_rule", None)
    check("5b verify keeps trigger_rule=all_done — it must RUN when a sibling fails "
          "(all_success would skip the invariant exactly when a partial load needs it)",
          getattr(rule, "value", rule) == "all_done", f"trigger_rule={rule!r}")

    # The guard can only see, and only speaks for, tasks that feed this leaf. A
    # route wired anywhere else would fail without touching the run state.
    stray = [t for t in route_tasks
             if reachable(downstream, t, goal=VERIFY_TASK_ID) is None]
    check("5c every ingest route task feeds the verify leaf", not stray, str(stray)[:300])

    # ... and the leaf must run the GUARDED callable: swapping in another callable
    # keeps 5a/5b true while the run-state channel disappears.
    check("5d the leaf runs the guarded callable",
          verify_task.python_callable is si.verify_raw_vs_source,
          str(getattr(verify_task, "python_callable", None)))

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
