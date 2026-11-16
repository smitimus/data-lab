#!/usr/bin/env python3
"""
Source-window contract guard tests (t_6bd8199e)
===============================================
    python3 airflow/dags/tests/test_source_window_contract.py
    docker exec airflow-worker python /opt/airflow/dags/tests/test_source_window_contract.py

No pytest required — plain asserts, exit code 0 = pass. Needs no database.

WHY THIS EXISTS
---------------
`apply_retention.py --target source --apply --allow-source-delete` deletes rows
from the verisim source DB, and the only thing that makes such a delete permanent
is the generator's own bound. The generator publishes it:

    control.generator_contract
      backfill_window_days       30   (oldest day a backfill will create)
      min_source_retention_days  31   (= window + 1)

`--days` below `min_source_retention_days` must be a REFUSAL, and an unreadable
contract must also be a refusal (fail closed) — because the failure mode is not
an error message, it is a delete that the next backfill re-creates, or one that
races a backfill and leaves the source and the EDW describing different versions
of the same day. This file pins that logic without needing either database.

Everything runs from `main()` under an `if __name__ == "__main__"` guard: the
DagBag imports every .py under the dags folder, so module-level test code would
execute on every parse.
"""
from __future__ import annotations

import ast
import importlib.util
import os
import re
import sys
from contextlib import contextmanager
from pathlib import Path

DAGS_DIR = Path(__file__).resolve().parents[1]
TOOL_PATH = DAGS_DIR / "tools" / "apply_retention.py"
DAG_PATH = DAGS_DIR / "grocery_retention.py"


def load_tool():
    spec = importlib.util.spec_from_file_location("apply_retention_t", TOOL_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Results:
    def __init__(self):
        self.checks = 0
        self.failures = []

    def ok(self, name, detail=""):
        self.checks += 1
        print(f"  ok   {name}" + (f" — {detail}" if detail else ""))

    def fail(self, name, detail=""):
        self.checks += 1
        self.failures.append(f"{name}: {detail}")
        print(f"  FAIL {name}" + (f" — {detail}" if detail else ""))

    def expect(self, cond, name, detail=""):
        (self.ok if cond else self.fail)(name, detail)


CONTRACT = {
    "contract_version": "1",
    "backfill_window_days": "30",
    "backfill_floor_date": "2026-10-16",
    "min_source_retention_days": "31",
}

# The env the tool reads for the source connection, so a test can prove the
# derivation without a database and without leaking a value between checks.
SOURCE_ENV_VARS = ("VERISIM_SOURCE_DSN", "VERISIM_DB_HOST", "VERISIM_DB_PORT",
                   "VERISIM_DB_NAME", "VERISIM_DB_USER", "VERISIM_DB_PASSWORD")


@contextmanager
def env_cleared():
    """Run a check with every source variable unset, then restore the environment."""
    saved = {k: os.environ.pop(k) for k in SOURCE_ENV_VARS if k in os.environ}
    try:
        yield
    finally:
        for k in SOURCE_ENV_VARS:
            os.environ.pop(k, None)
        os.environ.update(saved)


class FakeCursor:
    """Just enough of psycopg2's cursor for `apply_source_graph`.

    The FK catalog is the only thing that function reads, so a canned result set
    is a real test of the graph logic — the ordering, the per-column guard and
    the two refusals — on a host with no database and no driver.
    """

    def __init__(self, fk_rows):
        self.fk_rows = fk_rows
        self.sql = ""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.sql = sql

    def fetchall(self):
        return list(self.fk_rows)


class FakeConn:
    def __init__(self, fk_rows):
        self.fk_rows = fk_rows

    def cursor(self):
        return FakeCursor(self.fk_rows)


def rshift_chain(path: Path, needle: str) -> list[str] | None:
    """The operands of the `>>` chain in `path` that contains `needle`, in order.

    Read from the AST rather than from one source line: `a >> b >> c` parses as
    `(a >> b) >> c`, so the chain survives a re-wrap (a backslash continuation,
    or a chain split across parentheses) that a text match on a single line does
    not. The claim this guards — every EDW task finishes before the source is
    touched — is a property of the wiring, so the wiring is what is read
    (t_b65ab61c).
    """

    def flatten(node):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
            left, right = flatten(node.left), flatten(node.right)
            return None if left is None or right is None else left + right
        return [node.id] if isinstance(node, ast.Name) else None

    # `ast.walk` yields the outermost BinOp first, i.e. the whole chain. Only a
    # BinOp is a chain: a bare task *name* (the assignment target above it) also
    # matches `needle in operands`, and it is not the wiring.
    for node in ast.walk(ast.parse(path.read_text())):
        if not (isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift)):
            continue
        operands = flatten(node)
        if operands and len(operands) > 1 and needle in operands:
            return operands
    return None


def assigned_values(fn: ast.FunctionDef) -> dict[str, list[tuple[int, ast.expr]]]:
    """name -> [(lineno, value)] for every assignment in `fn`.

    Tuple targets are recorded as well: `full, absent = without_absent(full, …)`
    binds `full`, and pretending it does not is how a resolver loses the thread.
    """
    found: dict[str, list[tuple[int, ast.expr]]] = {}

    def record(target, value, lineno):
        if isinstance(target, ast.Name):
            found.setdefault(target.id, []).append((lineno, value))
        elif isinstance(target, (ast.Tuple, ast.List)):
            for elt in target.elts:
                if isinstance(elt, ast.Name):
                    found.setdefault(elt.id, []).append((lineno, value))

    for node in ast.walk(fn):
        if isinstance(node, ast.Assign):
            for t in node.targets:
                record(t, node.value, node.lineno)
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            record(node.target, node.value, node.lineno)
    return found


def registry_origin(node: ast.expr, before: int,
                    assigned: dict[str, list[tuple[int, ast.expr]]]
                    ) -> tuple[str, str]:
    """Where the value at `node` came from, as (kind, trail).

    `kind` is `"full"` when the value traces back to `resolve_registry("source")`
    through nothing but the presence prune (`without_absent` — a relation the
    generator has not created yet cannot be guarded against), and `"subset"`
    when the `--table` filter (or the per-table registry it produces) is anywhere
    on the path. The guard is `NOT EXISTS (<child>)`, so a subset graph cannot
    see the children outside it and would delete a parent they still reference.
    """
    if isinstance(node, ast.Name):
        binds = [b for b in assigned.get(node.id, []) if b[0] < before]
        if not binds:
            return "unresolved", f"{node.id} is never assigned before line {before}"
        lineno, value = max(binds, key=lambda b: b[0])
        return registry_origin(value, lineno, assigned)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        if node.func.id == "resolve_registry":
            arg = node.args[0] if node.args else None
            if isinstance(arg, ast.Constant) and arg.value == "source":
                return "full", 'resolve_registry("source")'
            return "subset", "registry resolved with a --table filter"
        if node.func.id == "without_absent":
            return registry_origin(node.args[0], before, assigned)
    if isinstance(node, (ast.ListComp, ast.GeneratorExp)):
        return "subset", "a filtered list"
    return "unresolved", type(node).__name__


def main() -> int:
    r = Results()
    tool = load_tool()
    refusal = tool.source_window_refusal

    print("source-window ordering")

    r.expect(refusal(CONTRACT, 31) is None,
             "window == min_source_retention_days is allowed",
             "--days 31 on a 30-day generator window")
    r.expect(refusal(CONTRACT, 45) is None,
             "a wider window is allowed", "--days 45")

    msg = refusal(CONTRACT, 30)
    r.expect(msg is not None,
             "window == the generator's backfill window is REFUSED",
             "the cutoff instant lands inside the floor day")
    r.expect(msg is not None and "30" in msg and "31" in msg,
             "the refusal names both numbers",
             (msg or "")[:120])

    msg = refusal(CONTRACT, 7)
    r.expect(msg is not None and "--days 7" in msg,
             "a much smaller window is refused and quoted back")

    print("fail-closed")
    r.expect(refusal({}, 365) is not None,
             "an unreadable/absent contract is a refusal",
             "no contract => no delete")
    r.expect(refusal({"backfill_window_days": "30"}, 365) is not None,
             "a contract without min_source_retention_days is a refusal")
    r.expect(refusal({"min_source_retention_days": "thirty"}, 365) is not None,
             "a non-numeric minimum is a refusal")

    print("wiring")
    src = TOOL_PATH.read_text()

    r.expect("CONTRACT_MIN_RETENTION = \"min_source_retention_days\"" in src,
             "the tool reads the generator's published key by name")
    r.expect("def read_source_contract(" in src,
             "the tool reads control.generator_contract from the source DB")
    r.expect("source_window_refusal(contract, days)" in src,
             "main() consults the contract")

    # The refusal must be inside the `--apply` branch, and it must come BEFORE any
    # delete: a check that runs after `apply()` has already deleted everything it
    # was supposed to prevent.
    apply_branch = src.split("if args.apply:", 1)
    r.expect(len(apply_branch) == 2,
             "there is an --apply branch that owns the source check")
    if len(apply_branch) == 2:
        after = apply_branch[1]
        r.expect("source_window_refusal(contract, days)" in after,
                 "the refusal is inside the --apply branch")
        r.expect(after.index("source_window_refusal(contract, days)")
                 < after.index("SystemExit"),
                 "the refusal exits the run rather than warning")

    delete_calls = src.index("done = apply(conn, registry, days, args.max_rows)")
    check_calls = src.index("refusal = source_window_refusal(contract, days)")
    r.expect(check_calls < delete_calls,
             "the contract check precedes the delete",
             "checked before apply(), not after")

    r.expect("--allow-source-delete" in src and "allow_source_delete" in src,
             "--allow-source-delete is still required for a source delete")


    print("the DAG schedules a GUARDED source delete (t_6159aa95)")
    if DAG_PATH.exists():
        dag_src = DAG_PATH.read_text()
        r.expect("--target source --apply" in dag_src
                 and "--allow-source-delete" in dag_src,
                 "the source delete is scheduled behind --allow-source-delete",
                 "the tool's second switch, visible on the command line")
        r.expect(dag_src.count("{{ var.value.get('grocery_retention_source_days'") == 1,
                 "the source window is its OWN Airflow Variable",
                 "grocery_retention_source_days, not the EDW's 30")
        r.expect("grocery_retention_source_days', 31" in dag_src,
                 "…defaulting to the contract minimum (31)",
                 "window + 1; the tool refuses below it")
        r.expect(all(flag in dag_src for flag in (
                     "--target source --dry-run",
                     "--target source --apply --allow-source-delete",
                     "--target source --verify")),
                 "report / apply / verify all run against the source",
                 "3 source commands, one per mode")
        r.expect("|| true" not in dag_src,
                 "no source task swallows its failure",
                 "a silent no-op is what this card fixed")
        # The wiring, not a source line: the chain is wrapped at a backslash, so
        # the two halves live on separate lines. What must hold is the ORDER —
        # every EDW task (loads interlock included) ahead of the source chain,
        # each half internally in its own order (t_b65ab61c).
        edw_chain = ["wait_loads", "plan", "apply_raw", "prune", "verify"]
        source_chain = ["source_report", "source_apply", "source_verify"]
        operands = rshift_chain(DAG_PATH, "source_verify")
        ok, detail = False, "no >> chain mentioning source_verify"
        if operands is not None:
            edw_seen = [t for t in operands if t in edw_chain]
            src_seen = [t for t in operands if t in source_chain]
            ok = edw_seen == edw_chain and src_seen == source_chain
            if ok:
                ok = max(operands.index(t) for t in edw_chain) < min(
                    operands.index(t) for t in source_chain)
            detail = " >> ".join(operands)
            if not ok:
                detail += f" (EDW={edw_seen} source={src_seen})"
        r.expect(ok, "the EDW chain completes before the source is touched", detail)
    else:
        r.fail("the DAG exists", f"{DAG_PATH} not found")

    print("the source connection needs no new configuration (t_6159aa95)")
    with env_cleared():
        r.expect(tool.source_dsn() == "postgresql://verisim:verisim@verisim-grocery:5432/grocery",
                 "with nothing set, the DSN is the ingest's own defaults",
                 tool.source_dsn())
    with env_cleared():
        os.environ["VERISIM_DB_HOST"] = "src.example"
        r.expect("src.example" in tool.source_dsn(),
                 "VERISIM_DB_HOST is honoured",
                 "the same variable the ingest reads")
    with env_cleared():
        os.environ["VERISIM_SOURCE_DSN"] = "postgresql://u:p@elsewhere:5555/other"
        r.expect(tool.source_dsn() == "postgresql://u:p@elsewhere:5555/other",
                 "VERISIM_SOURCE_DSN wins when a slot actually sets it")
    with env_cleared():
        os.environ["VERISIM_DB_PASSWORD"] = "p@ss/word"
        r.expect("p%40ss%2Fword" in tool.source_dsn(),
                 "a password is URL-quoted",
                 "an unquoted @ would silently change the host")
    with env_cleared():
        r.expect(tool.source_dsn("postgresql://x:y@z:1/d") == "postgresql://x:y@z:1/d",
                 "--dsn wins over everything")

    # Cross-file pin: the tool must read the SAME variables with the SAME defaults
    # the ingest uses, or the two connections drift apart silently.
    ingest_src = (DAGS_DIR / "grocery_ingest_api.py").read_text()
    for key, (var, default) in tool.SOURCE_DB_ENV.items():
        m = re.search(rf'"{var}",\s*"([^"]*)"', ingest_src)
        r.expect(m is not None and m.group(1) == default,
                 f"{key}: {var} default matches grocery_ingest_api",
                 f"ingest={m.group(1) if m else 'ABSENT'} tool={default}")

    print("the FK graph is built from the catalog, not from a PK guess (t_6159aa95)")
    composite_registry = [
        {"rel": "online.order_items"},
        {"rel": "online.order_events"},
        {"rel": "online.orders", "date_col": "placed_dt"},   # composite PK:
                                                             # (fulfillment_id, order_id)
    ]
    composite_fks = [
        ("online.order_items", "order_id", "online.orders", "order_id", 1),
        ("online.order_events", "order_id", "online.orders", "order_id", 1),
    ]
    graph = tool.apply_source_graph(FakeConn(composite_fks),
                                    [dict(e) for e in composite_registry])
    by = {e["rel"]: e for e in graph}
    guarded = {c["rel"] for c in by["online.orders"].get("blocking_children") or []}
    r.expect(guarded == {"online.order_items", "online.order_events"},
             "a COMPOSITE-PK parent still carries every FK child",
             f"guard={sorted(guarded)}")
    r.expect("NOT EXISTS" in tool.delete_sql(by["online.orders"]),
             "…and its delete is guarded",
             "the old key was whichever PK column the catalog returned first — "
             "order-dependent, and it gave this parent no guard on a different order")
    order = [e["rel"] for e in graph]
    r.expect(order.index("online.order_items") < order.index("online.orders")
             and order.index("online.order_events") < order.index("online.orders"),
             "children are emitted before the parent", str(order))

    # A `--table` run must not compute the graph over the requested subset: the guard
    # is `NOT EXISTS (<child>)`, so a subset graph would not see the children it left
    # out and would delete a parent they still reference.
    subset = [e for e in graph if e["rel"] in ("online.orders", "online.order_items")]
    kept = next(e for e in subset if e["rel"] == "online.orders")
    r.expect({c["rel"] for c in kept["blocking_children"]} == {"online.order_items",
                                                               "online.order_events"},
             "a filtered entry keeps EVERY child guard, including the filtered-out ones",
             str(sorted(c["rel"] for c in kept["blocking_children"])))

    # The call site, resolved through the AST: what the argument *traces back to*
    # is the property (`resolve_registry("source")`, plus at most the presence
    # prune), not the literal expression — the absent-relation skip rewrote that
    # expression and a text match called the rewrite a regression (t_b65ab61c).
    tool_src = TOOL_PATH.read_text()
    tool_main = next((n for n in ast.parse(tool_src).body
                      if isinstance(n, ast.FunctionDef) and n.name == "main"), None)
    origin, trail, expr = "unresolved", "main() not found in apply_retention.py", "?"
    if tool_main is not None:
        graph_calls = [n for n in ast.walk(tool_main) if isinstance(n, ast.Call)
                       and isinstance(n.func, ast.Name)
                       and n.func.id == "apply_source_graph"]
        if len(graph_calls) == 1:
            call = graph_calls[0]
            arg = call.args[1] if len(call.args) > 1 else next(
                (k.value for k in call.keywords if k.arg == "registry"), None)
            if arg is None:
                trail = "no registry argument"
            else:
                expr = ast.unparse(arg)
                origin, trail = registry_origin(arg, call.lineno,
                                                assigned_values(tool_main))
        elif graph_calls:
            trail = f"{len(graph_calls)} apply_source_graph() calls in main()"
        else:
            trail = "main() never calls apply_source_graph()"
    r.expect(origin == "full",
             "main() builds the graph from the FULL source registry, then filters",
             f"apply_source_graph(_, {expr}) traces to {trail} — "
             "a subset graph is how a targeted run would re-open the FK hole")

    print("refusals that must happen BEFORE any delete")
    try:
        tool.apply_source_graph(
            FakeConn([("a.child", "id", "b.parent", "id", 2)]),
            [{"rel": "a.child"}, {"rel": "b.parent"}])
        r.fail("a composite FK into a registry relation is refused",
               "no SystemExit")
    except SystemExit as exc:
        r.expect("composite foreign key" in str(exc),
                 "a composite FK into a registry relation is refused",
                 str(exc)[:100])
    try:
        tool.apply_source_graph(
            FakeConn([("a.child", "id", "b.parent", "id", 1),
                      ("b.parent", "id", "a.child", "id", 1)]),
            [{"rel": "a.child"}, {"rel": "b.parent"}])
        r.fail("a cycle is refused", "no SystemExit")
    except SystemExit as exc:
        r.expect("cycle" in str(exc), "a cycle is refused", str(exc)[:100])

    print("the source registry matches the source's SHAPE, not the EDW's")
    source_registry = tool.resolve_registry("source")
    edw_registry = tool.resolve_registry("edw")

    r.expect(len(source_registry) == len(edw_registry) == 28,
             "the source half covers every EDW relation",
             f"{len(source_registry)} source / {len(edw_registry)} EDW")

    r.expect(all(e.get("typed_dates") for e in source_registry),
             "every source entry compares typed columns directly",
             "no regex guard on a timestamptz")

    guarded = [e["rel"] for e in source_registry
               if "~" in tool.count_sql(e) or "~" in tool.delete_sql(e)]
    r.expect(not guarded,
             "no source statement carries the text guard",
             ", ".join(guarded) if guarded else "measured: it errors on timestamptz")

    # The five relations whose child table has no business date of its own on the
    # source side (the EDW's flattened payload gives them one).
    expected_children = {
        "pos.transaction_items": "pos.transactions",
        "pos.return_items": "pos.returns",
        "online.order_items": "online.orders",
        "inv.receipt_items": "inv.receipts",
        "inv.dsd_delivery_items": "inv.dsd_deliveries",
    }
    by_rel = {e["rel"]: e for e in source_registry}
    for child, parent in expected_children.items():
        entry = by_rel.get(child)
        r.expect(entry is not None and tool.is_parent_mode(entry),
                 f"{child} ages with its parent",
                 f"parent={entry.get('parent') if entry else 'MISSING'}")
        r.expect(entry is not None and entry.get("parent") == parent,
                 f"{child}'s parent is {parent}",
                 str(entry.get("parent") if entry else None))

    order = [e["rel"] for e in source_registry]
    for child, parent in expected_children.items():
        r.expect(order.index(child) < order.index(parent),
                 f"{child} is deleted before {parent}",
                 "children first, so a partial run cannot orphan a parent")

    created_at = [e["rel"] for e in source_registry
                  if (e.get("date_col") or e.get("parent_date_col")) == "created_at"]
    r.expect(not created_at,
             "no source entry ages on created_at",
             ", ".join(created_at) if created_at else "load time, not event time")

    print("the parent guard (FK-safe ageing)")
    synthetic = {"rel": "pos.transactions", "date_col": "transaction_dt",
                 "typed_dates": True, "parent": None,
                 "blocking_children": [{"rel": "pos.returns", "fk_col": "transaction_id",
                                        "pk_col": "transaction_id"}]}
    r.expect("NOT EXISTS" in tool.count_sql(synthetic),
             "a guarded parent's count excludes rows with a surviving child")
    r.expect("NOT EXISTS" in tool.delete_sql(synthetic),
             "…and so does its delete")
    r.expect("pos.returns bc" in tool.delete_sql(synthetic),
             "the guard names the child relation")

    edw_entry = next(e for e in edw_registry if e["rel"] == "raw_pos.transactions")
    # NOT because the EDW has no edges — it has 23 declared ones (t_dcc91646) — but
    # because the guard is attached by `apply_raw_graph`, which the EDW path calls.
    # An entry that came straight out of `resolve_registry` carries none, and this
    # asserts the shape `delete_sql` sees when the graph has not been applied yet.
    r.expect("NOT EXISTS" not in tool.delete_sql(edw_entry),
             "an un-annotated EDW entry carries no parent guard",
             "the guard comes from apply_raw_graph (RAW_FK_EDGES), not from the registry")
    annotated = next(e for e in tool.apply_raw_graph(tool.resolve_registry("edw"))
                     if e["rel"] == "raw_pos.transactions")
    r.expect("NOT EXISTS" in tool.delete_sql(annotated)
             and "raw_pos.transaction_items bc" in tool.delete_sql(annotated),
             "…and the annotated EDW entry does",
             "a raw parent is held while a child still names it (t_dcc91646)")
    r.expect("~" in tool.delete_sql(edw_entry),
             "…and keeps the text guard",
             "the EDW's columns are text")

    print()
    if r.failures:
        print(f"FAILED ({len(r.failures)} of {r.checks} checks):")
        for f in r.failures:
            print(f"  - {f}")
        return 1
    print(f"All {r.checks} source-window contract checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
