#!/usr/bin/env python3
"""
Retention-registry guard tests (t_bfeb43d3)
===========================================
    python3 airflow/dags/tests/test_retention_registry.py
    docker exec airflow-worker python /opt/airflow/dags/tests/test_retention_registry.py

No pytest required — plain asserts, exit code 0 = pass. Needs no database: the
registry and the SQL it builds are pure, so every invariant below is checked
against the files themselves.

WHY THIS EXISTS
---------------
`apply_retention.py` deletes rows from the EDW. The registry is the policy — a
table is deletable because it is listed there *with a business date*, or it is
not deletable at all — so the failure that matters is a registry edit that looks
harmless and is not:

  * a DIMENSION table added (products, customers, stock_levels…). Aging out a
    dimension deletes the entity, and every fact loses its dimension. Their
    `created_at` is when the entity was created, not when anything happened.
  * a table added whose "date" is a load timestamp rather than an event time, or
    a column that does not exist at all (the delete then fails at 03:30 and tries
    again tomorrow).
  * a parent-mode child listed AFTER its parent (children must go first, so a
    partially-failed run cannot orphan an already-deleted parent).
  * a window of 0, or a `--days` value that reaches SQL as text rather than as a
    bound parameter.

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
from pathlib import Path

HERE = Path(__file__).resolve().parent
TOOL_PATH = HERE.parent / "tools" / "apply_retention.py"
DAG_PATH = HERE.parent / "grocery_retention.py"
INGEST_PATH = HERE.parent / "grocery_ingest_api.py"
SOURCES_YML = HERE.parents[1] / "dbt" / "grocery" / "models" / "sources.yml"
STAGING_DIR = HERE.parents[1] / "dbt" / "grocery" / "models" / "staging"

# Dimension / current-state relations that must never be deletable.
NEVER_DELETE = {
    "raw_pos.products", "raw_pos.departments", "raw_pos.coupons",
    "raw_pos.combo_deals", "raw_pos.customers", "raw_pos.loyalty_members",
    "raw_inv.products", "raw_inv.suppliers", "raw_inv.stock_levels",
    "raw_inv.supplier_delivery_schedules",
    "raw_hr.employees", "raw_hr.locations",
    "raw_transport.trucks",
}


def load_tool():
    spec = importlib.util.spec_from_file_location("apply_retention", TOOL_PATH)
    if spec is None or spec.loader is None:      # pragma: no cover
        raise SystemExit(f"cannot load {TOOL_PATH}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["apply_retention"] = mod
    # record_source_freshness (imported by the tool) lives beside it.
    tools_dir = str(TOOL_PATH.parent)
    if tools_dir not in sys.path:
        sys.path.insert(0, tools_dir)
    spec.loader.exec_module(mod)
    return mod


def _call_name(node) -> str:
    """The bare name of a call target: `cur.execute` -> "execute", `f` -> "f"."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ""


def _arg_name(node) -> str:
    return node.id if isinstance(node, ast.Name) else ""


def _calls(node, name: str) -> list:
    """Every `<name>(...)` call under `node`, in source order."""
    return sorted((n for n in ast.walk(node)
                   if isinstance(n, ast.Call) and _call_name(n.func) == name),
                  key=lambda n: (n.lineno, n.col_offset))


def _passes_graph(call) -> bool:
    """`delete_sql(item, family)` — the registry graph, positional or by keyword."""
    if len(call.args) >= 2 and _arg_name(call.args[1]) == "family":
        return True
    return any(k.arg == "registry" and _arg_name(k.value) == "family"
               for k in call.keywords)


def _mentions_source_hold(fn) -> bool:
    """Does this function's CODE still mention `source_hold` (docstring excluded)?

    The old pin grepped `inspect.getsource`, so a docstring explaining the hold
    would have failed it. Prose should not be able to red a pin any more than it
    should be able to satisfy one.
    """
    import inspect
    import textwrap

    tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
    top = tree.body[0] if tree.body else None
    body = top.body if isinstance(top, ast.FunctionDef) else []
    for node in body:
        if (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)):
            continue                      # the docstring is not code
        for sub in ast.walk(node):
            if isinstance(sub, ast.Attribute) and sub.attr == "source_hold":
                return True
            if isinstance(sub, ast.Name) and sub.id == "source_hold":
                return True
            if (isinstance(sub, ast.Constant) and isinstance(sub.value, str)
                    and "source_hold" in sub.value):
                return True
    return False


def prune_wiring_problems(source: str) -> list[str]:
    """Every way the ledger's delete and its re-derive can come apart, from the AST.

    WHY THE AST. The first version of check 26 matched substrings on
    `inspect.getsource(...)`, and `apply_ledger_prune`'s DOCSTRING names
    `delete_sql(item, family)` and `RETURNING`. Measured in review (round 1 of
    t_65c17e10): mutating the code back to the unguarded `delete_sql(item)` — the
    defect that took 155 family-held rows on dev/106 — still printed
    "All 62 … passed", and moving the invariant read above the DELETE passed too.
    Prose is not code: this parses the module and matches nodes, so a docstring can
    neither satisfy a pin nor hide a mutation. `prune_wiring_controls()` feeds it the
    mutations and requires each to be reported.

    The contract in one sentence: the DELETE is the guarded one, it RETURNs the
    member column it took, the re-derive runs after it on the same cursor, and the
    invariants are READ AFTER the repair and RAISED on, all before `apply` commits.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:                        # pragma: no cover - diagnostic
        return [f"apply_retention.py does not parse: {exc}"]

    funcs = {n.name: n for n in ast.walk(tree)
             if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    prune, apply_fn = funcs.get("apply_ledger_prune"), funcs.get("apply")
    problems: list[str] = []
    if prune is None:
        problems.append("apply_retention has no apply_ledger_prune()")
    if apply_fn is None:
        problems.append("apply_retention has no apply()")
    if problems:
        return problems
    assert prune is not None and apply_fn is not None      # narrowed above

    def sql_of(call) -> str:
        return ast.unparse(call.args[0]) if call.args else ""

    def cursor_of(call):
        target = call.func.value if isinstance(call.func, ast.Attribute) else None
        return target.id if isinstance(target, ast.Name) else None

    # 1. the DELETE is built WITH the registry graph (its FK/family/chain clauses).
    dels = _calls(prune, "delete_sql")
    if not dels:
        problems.append("apply_ledger_prune: never builds a DELETE (no delete_sql call)")
    elif not all(_passes_graph(c) for c in dels):
        problems.append(
            "apply_ledger_prune: the DELETE is built without the registry graph — "
            "delete_sql's second argument is not `family`, so the FK (§3b), family "
            "(§3c) and chain (§3d) clauses are empty (the defect that took 155 rows "
            "the family rule holds)")

    # 2. it RETURNs a QUALIFIED member id (the chain DELETE joins the parent, and
    #    `pos.transactions` has a `member_id` of its own).
    executes = _calls(prune, "execute")
    prune_exec = [c for c in executes if "WITH del AS" in sql_of(c)]
    if len(prune_exec) != 1:
        problems.append(
            f"apply_ledger_prune: expected one `WITH del AS (...) RETURNING` DELETE, "
            f"found {len(prune_exec)}")
    elif "RETURNING t." not in sql_of(prune_exec[0]):
        problems.append(
            "apply_ledger_prune: the DELETE's RETURNING is unqualified — the chain "
            "relation's DELETE takes `USING pos.transactions`, which has a "
            "`member_id` of its own, so `RETURNING member_id` is AmbiguousColumn")

    # 3. the call runs AFTER the delete, on the SAME cursor (one transaction).
    rechain = [c for c in executes if "descriptor['call']" in sql_of(c)]
    if len(rechain) != 1:
        problems.append(
            "apply_ledger_prune: expected exactly one execute of the descriptor's "
            f"`call`, found {len(rechain)} — the re-derive is not on the delete path")
    elif prune_exec and rechain[0].lineno <= prune_exec[0].lineno:
        problems.append(
            "apply_ledger_prune: the re-derive runs BEFORE the delete — it would "
            "re-chain rows the delete then removes, and commit the drift")
    elif prune_exec and cursor_of(rechain[0]) != cursor_of(prune_exec[0]):
        problems.append(
            "apply_ledger_prune: the delete and the re-derive do not share a cursor "
            "— they are not provably one transaction")

    # 4. invariants read BEFORE (so a refusal can name a pre-existing defect) and
    #    AFTER the repair, with a raise on the after-read.
    reads = _calls(prune, "source_invariant_offenders")
    if prune_exec:
        delete_line = prune_exec[0].lineno
        if not any(c.lineno < delete_line for c in reads):
            problems.append(
                "apply_ledger_prune: no invariant read before the DELETE — a "
                "pre-existing defect could not be told apart from this run's")
        repair_line = rechain[0].lineno if rechain else delete_line
        after = [c for c in reads if c.lineno > repair_line]
        if not after:
            problems.append(
                "apply_ledger_prune: the invariants are not read AFTER the "
                "re-derive — the transaction would commit the drift")
        else:
            raises = [n for n in ast.walk(prune) if isinstance(n, ast.Raise)]
            if not any(n.lineno > max(c.lineno for c in after) for n in raises):
                problems.append(
                    "apply_ledger_prune: the after-read is not acted on — no raise "
                    "follows it, so a non-zero answer would commit")

    # 5. apply(): the branch calls apply_ledger_prune WITH the run's family graph,
    #    and commits after it.
    branch = next((n for n in ast.walk(apply_fn)
                   if isinstance(n, ast.If) and "rederive" in ast.unparse(n.test)), None)
    if branch is None:
        problems.append("apply: no branch on the entry's `rederive` descriptor")
    else:
        pcalls = _calls(branch, "apply_ledger_prune")
        if not pcalls:
            problems.append(
                "apply: the re-derive branch does not call apply_ledger_prune()")
        else:
            if not any(k.arg == "family" and _arg_name(k.value) == "family"
                       for c in pcalls for k in c.keywords):
                problems.append(
                    "apply: apply_ledger_prune() is called without family=<the run's "
                    "graph> — the DELETE's guard clauses would be empty")
            commits = _calls(branch, "commit")
            if not any(c.lineno > pcalls[0].lineno for c in commits):
                problems.append(
                    "apply: the re-derive branch does not commit after the repair")
    return problems


def prune_wiring_controls(source: str) -> list[str]:
    """Feed `prune_wiring_problems` the mutations this pin exists for.

    Each control is a one-token edit of the SHIPPED source, and the edit is applied
    to a copy — the file on disk is never touched. The return value is empty only if
    EVERY edit made the validator report the defect it names, so a pin that cannot
    fire fails this check instead of passing quietly. The first two are the exact
    mutations review measured against the old substring version.
    """
    def mutate(old: str, new: str) -> str:
        if source.count(old) != 1:
            raise LookupError(f"the control's anchor appears {source.count(old)}× "
                              f"in apply_retention.py: {old!r}")
        return source.replace(old, new)

    controls = [
        ("the unguarded DELETE", "registry graph",
         mutate("statement = delete_sql(item, family)", "statement = delete_sql(item)")),
        ("the call without the family graph", "without family=",
         mutate("family=family, log=log", "family=None, log=log")),
        ("the unqualified RETURNING", "RETURNING is unqualified",
         mutate("RETURNING t.{member}", "RETURNING {member}")),
        ("the invariants read before the repair", "not read AFTER",
         mutate("    after = source_invariant_offenders(cur, limit=20)\n",
                "    after = before\n")),
    ]
    missed = []
    for name, needle, mutated in controls:
        found = prune_wiring_problems(mutated)
        if not any(needle in problem for problem in found):
            missed.append(f"{name} → {found or 'nothing reported'}")
    return missed


def full_reload_hold_problems(source: str) -> list[str]:
    """The full-reload hold and its restore sit EITHER SIDE of the TRUNCATE, from the AST.

    `ingest_table`'s `strategy == "full"` branch TRUNCATEs the raw relation and
    reloads what the source serves. A source-absent parent a surviving raw child
    still names must be copied BEFORE the truncate (`hold_referenced_parents`) and
    put back AFTER the pages (`restore_held_parents`) — or the reload drops it and
    the children go dangling (t_2fa53569: 120 `raw_inv.short_ship_events` rows on
    test/107). Three properties, all structural:

      1. the full branch assigns the hold call's result to `hold`, BEFORE the
         branch's own TRUNCATE execute;
      2. `restore_held_parents` is called after the `for page in page_iter` loop;
      3. the restore is guarded by `if hold:` and its count is added to `written`.

    Prose cannot satisfy it: the module docstring names both helpers.
    `full_reload_hold_controls()` feeds it the mutations.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:                         # pragma: no cover - diagnostic
        return [f"grocery_ingest_api.py does not parse: {exc}"]
    fn = next((n for n in ast.walk(tree)
               if isinstance(n, ast.FunctionDef) and n.name == "ingest_table"), None)
    if fn is None:
        return ["grocery_ingest_api has no ingest_table()"]

    def test_is_full(test) -> bool:
        if not isinstance(test, ast.Compare) or "strategy" not in ast.unparse(test):
            return False
        return any(isinstance(c, ast.Constant) and c.value == "full"
                   for c in [test.left, *test.comparators])

    branches = [n for n in ast.walk(fn)
                if isinstance(n, ast.If) and test_is_full(n.test)]
    problems: list[str] = []
    if not branches:
        return ['ingest_table: no `if strategy == "full"` branch']

    hold_lines: list[int] = []
    trunc_lines: list[int] = []
    for branch in branches:
        for n in ast.walk(branch):
            if (isinstance(n, ast.Assign) and isinstance(n.value, ast.Call)
                    and _call_name(n.value.func) == "hold_referenced_parents"
                    and any(isinstance(t, ast.Name) and t.id == "hold"
                            for t in n.targets)):
                hold_lines.append(n.lineno)
            if (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                    and n.func.attr == "execute" and n.args
                    and "TRUNCATE" in ast.unparse(n.args[0]).upper()):
                trunc_lines.append(n.lineno)
    if not hold_lines:
        problems.append("the full branch never assigns hold_referenced_parents() "
                        "to `hold`")
    if not trunc_lines:
        problems.append("the full branch has no TRUNCATE execute")
    if hold_lines and trunc_lines and not any(h < t for h in hold_lines
                                              for t in trunc_lines):
        problems.append("hold_referenced_parents() runs AFTER the TRUNCATE — the "
                        "rows it holds would already be gone")

    restores = _calls(fn, "restore_held_parents")
    if not restores:
        problems.append("ingest_table never calls restore_held_parents()")
    else:
        r_line = restores[0].lineno
        loops = [n for n in ast.walk(fn) if isinstance(n, ast.For)
                 and isinstance(n.iter, ast.Name) and n.iter.id == "page_iter"]
        loop_end = max((getattr(n, "end_lineno", n.lineno) or n.lineno)
                       for n in loops) if loops else None
        if loop_end is None:
            problems.append("ingest_table has no `for page in page_iter` loop to "
                            "bound the restore")
        elif r_line <= loop_end:
            problems.append("restore_held_parents() is called inside/before the page "
                            "loop finishes — the held rows would be overwritten by "
                            "the pages that follow")
        guards = [n for n in ast.walk(fn) if isinstance(n, ast.If)
                  and isinstance(n.test, ast.Name) and n.test.id == "hold"]
        guarded = any(
            any(isinstance(x, ast.Call)
                and _call_name(x.func) == "restore_held_parents"
                and g.lineno <= x.lineno <= (getattr(g, "end_lineno", g.lineno)
                                             or g.lineno)
                for x in ast.walk(g))
            for g in guards)
        if not guarded:
            problems.append("restore_held_parents() is not guarded by `if hold:` — "
                            "every route would call it")
        counted = any(
            isinstance(n, ast.AugAssign) and isinstance(n.target, ast.Name)
            and n.target.id == "written"
            and any(isinstance(x, ast.Call)
                    and _call_name(x.func) == "restore_held_parents"
                    for x in ast.walk(n))
            for n in ast.walk(fn))
        if not counted:
            problems.append("the restored rows are not added to `written`")
    return problems


def full_reload_hold_controls(source: str) -> list[str]:
    """Mutations of a COPY of grocery_ingest_api.py the pin must report.

    Never touches the file on disk. Each case is one of the ways the seam returns:
    hold after the truncate, no restore at all, an unguarded restore, an uncounted
    restore.
    """
    def mutate(old: str, new: str) -> str:
        if source.count(old) != 1:
            raise LookupError(f"the control's anchor appears {source.count(old)}× "
                              f"in grocery_ingest_api.py: {old!r}")
        return source.replace(old, new)

    hold_block = ("                hold = apply_retention.hold_referenced_parents(\n"
                  "                    conn, f\"{raw_schema}.{raw_table}\", log=log.info)\n")
    trunc_block = ("                with conn.cursor() as cur:\n"
                   "                    cur.execute(f'TRUNCATE \"{raw_schema}\".\"{raw_table}\"')\n")
    try:
        controls = [
            ("the hold copied after the TRUNCATE", "AFTER the TRUNCATE",
             mutate(hold_block + trunc_block, trunc_block + hold_block)),
            ("no restore call", "never calls restore_held_parents",
             mutate("apply_retention.restore_held_parents(",
                    "apply_retention.restore_missing(")),
            ("the restore without the `if hold:` guard", "not guarded by `if hold:`",
             mutate("        if hold:\n            # AFTER the pages",
                    "        if True:\n            # AFTER the pages")),
            ("the restored rows not counted in `written`", "not added to `written`",
             mutate("            written += apply_retention.restore_held_parents(",
                    "            apply_retention.restore_held_parents(")),
        ]
    except LookupError as exc:
        return [f"the control's anchor is gone: {exc}"]
    missed = []
    for name, needle, mutated in controls:
        found = full_reload_hold_problems(mutated)
        if not any(needle in problem for problem in found):
            missed.append(f"{name} → {found or 'nothing reported'}")
    return missed


def dbt_fk_edges() -> tuple[set, dict]:
    """The dbt `relationships` tests, mapped onto raw relations.

    Returns `(edges, model_of)` where `edges` is a set of
    `(child_raw_relation, child_col, parent_raw_relation, parent_col)` and
    `model_of` maps a raw relation to the staging model that reads it.

    The mapping is exact rather than guessed: a staging model names its relation
    in a `source('<schema>', '<table>')` call, and staging keeps raw's column names
    (it renames ids like `item_id` only where the payload's name is already the
    grain, which is why the parent column comes from the test's own `field:`).
    A model that reads more than one source is skipped — those are the dimension
    joins (`stg_inv_products`), and neither side of their edges is deletable.
    """
    import yaml

    src_re = re.compile(r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")
    rel_of, ambiguous = {}, set()
    for path in sorted(STAGING_DIR.glob("stg_*.sql")):
        model = path.stem
        found = set(src_re.findall(path.read_text()))
        if len(found) == 1:
            schema, table = next(iter(found))
            rel_of[model] = f"{schema}.{table}"
        else:
            ambiguous.add(model)

    edges = set()
    for path in sorted(STAGING_DIR.glob("*.yml")):
        doc = yaml.safe_load(path.read_text()) or {}
        for model in doc.get("models") or []:
            child = rel_of.get(model.get("name"))
            if not child:
                continue
            for col in model.get("columns") or []:
                # `tests:` and `data_tests:` are the same key at different dbt
                # versions; both are in this project, so both are read.
                specs = list(col.get("tests") or []) + list(col.get("data_tests") or [])
                for spec in specs:
                    if not (isinstance(spec, dict) and "relationships" in spec):
                        continue
                    arg = spec["relationships"]
                    m = re.search(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)", str(arg.get("to")))
                    parent = rel_of.get(m.group(1)) if m else None
                    if parent:
                        edges.add((child, col["name"], parent, arg.get("field")))
    return edges, rel_of


def ingest_routes() -> dict:
    """`raw relation -> strategy` from the ingest's TABLE_CONFIGS (parsed, not run).

    The DAG module imports psycopg2 and airflow, so it cannot be imported here.
    The tuple layout is fixed and asserted by the tool's own registry, and a parse
    failure shows up as an empty dict — which the caller treats as a failure rather
    than a pass.
    """
    text = INGEST_PATH.read_text()
    start = text.index("TABLE_CONFIGS = [")
    block = text[start:text.index("\n]", start)]
    rows = {}
    for m in re.finditer(
            r"\(\s*\"([a-z0-9_]+)\"\s*,\s*\"([^\"]+)\"\s*,\s*\"([^\"]+)\"\s*,\s*\"([^\"]+)\"\s*,"
            r"\s*[^,]+?\s*,\s*\"(full|incremental)\"", block):
        rows[f"{m.group(3)}.{m.group(4)}"] = m.group(5)
    return rows


def registry_edges() -> list[tuple[str, str]]:
    """`REFERENCING_ROUTES` from the ingest DAG, parsed (the module cannot be imported).

    Same reason as `ingest_routes()`: the DAG module imports psycopg2 and airflow. The
    list is a literal list of 2-tuples, so the AST reads it without executing anything —
    and the comments interleaved through it cannot confuse the parse the way a line
    regex would.
    """
    tree = ast.parse(INGEST_PATH.read_text())
    for node in tree.body:
        if (isinstance(node, ast.Assign)
                and any(getattr(t, "id", None) == "REFERENCING_ROUTES"
                        for t in node.targets)):
            return [tuple(pair) for pair in ast.literal_eval(node.value)]
    return []


def edge_order_problems(order, edges) -> list[str]:
    """Every (child, parent) edge the order does not read child-first.

    The read order exists to keep a parent's coverage end AFTER its child's read
    instant, so the property is `idx[child] < idx[parent]` for every declared edge —
    not "the routes are present", and not the sequence itself.
    """
    idx = {name: i for i, name in enumerate(order)}
    return [f"{child} (read at {idx[child]}) is not before its parent {parent} "
            f"(read at {idx[parent]})"
            for child, parent in edges
            if child in idx and parent in idx and idx[child] >= idx[parent]]


def mirror_strategy_problems(source: str) -> list[str]:
    """Why the mirror may not actually ask for `strategy='full'` — from the AST.

    The first version of this check matched the literal `strategy="full"` anywhere in
    the file. The module docstring contains that literal (it explains why the reload
    has to be full), so deleting the kwarg from the call site still passed (review
    round 1, t_7182a9d9). Prose is not code: this requires the CALL to `load_route` to
    ask for it, and `load_route` to forward its strategy into `ingest_table`.
    """
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:                    # pragma: no cover - defensive
        return [f"the mirror tool does not parse: {exc}"]

    def keyword(call, name):
        return next((k for k in call.keywords if k.arg == name), None)

    problems = []
    asked = False
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and _call_name(node.func) == "load_route"):
            continue
        if not node.args or _arg_name(node.args[0]) != "route":
            continue
        kw = keyword(node, "strategy")
        if kw is not None and isinstance(kw.value, ast.Constant) and kw.value.value == "full":
            asked = True
    if not asked:
        problems.append('no load_route(route, strategy="full") call site — the '
                        "re-derived relation is not asked for a full read (a docstring "
                        "mention of it does not count)")

    tool_fn = next((n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "load_route"), None)
    if tool_fn is None:
        problems.append("the mirror tool has no load_route() to pass a strategy through")
        return problems
    forwarded = False
    for node in ast.walk(tool_fn):
        if not (isinstance(node, ast.Call) and _call_name(node.func) == "ingest_table"):
            continue
        kw = keyword(node, "strategy")
        if kw is not None and any(isinstance(s, ast.Name) and s.id == "strategy"
                                  for s in ast.walk(kw.value)):
            forwarded = True
    if not forwarded:
        problems.append("load_route does not forward its strategy into ingest_table, so "
                        "the full read is not what the route actually runs")
    return problems


def mirror_strategy_controls(source: str) -> list[str]:
    """Feed `mirror_strategy_problems` the mutations this pin exists for.

    Each edit is made to a COPY of the shipped source; the file on disk is never
    touched. The first is the exact defect: the kwarg dropped from the call site while
    the docstring keeps saying `strategy="full"` — the substring version stayed green
    through it.
    """
    def mutate(old: str, new: str) -> str:
        if source.count(old) != 1:
            raise LookupError(f"the control's anchor appears {source.count(old)}× in "
                              f"refresh_rederived_relations.py: {old!r}")
        return source.replace(old, new)

    try:
        call_site = mutate('load_route(route, strategy="full")', "load_route(route)")
        mutations = [
            ("the call site loses strategy='full'", call_site),
            ("the strategy is not forwarded to ingest_table",
             mutate("strategy=strategy or registered_strategy,",
                    "strategy=registered_strategy,")),
        ]
    except LookupError as exc:
        # A doctored tool (or a refactor of these two lines) leaves the control with
        # nothing to mutate: report it rather than dying with a traceback mid-suite.
        return [f"the control's anchor is gone: {exc}"]
    missed = []
    if 'strategy="full"' not in call_site:
        missed.append("the first control also removed the docstring's mention of "
                      'strategy="full", so it does not prove the old check was blind')
    for name, mutated in mutations:
        found = mirror_strategy_problems(mutated)
        if not found:
            missed.append(f"{name} → nothing reported")
    return missed


def dag_variable_default(source: str, name: str) -> int | None:
    m = re.search(rf"var\.value\.get\('{re.escape(name)}',\s*(\d+)\)", source)
    return int(m.group(1)) if m else None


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


def main() -> int:
    r = Result()
    ar = load_tool()
    reg = list(ar.RELATION_REGISTRY)
    print(f"retention registry — {len(reg)} relation(s)\n")

    # 1. every entry names a relation, and nothing is listed twice ---------------
    names = [e["rel"] for e in reg]
    if len(names) != len(set(names)):
        dupes = sorted({n for n in names if names.count(n) > 1})
        r.fail("no duplicate relations", f"listed twice: {dupes}")
    else:
        r.ok("no duplicate relations", f"{len(names)} unique")

    # 2. a relation is either date-mode with a date column, or parent-mode with
    #    parent + key + parent date. Nothing half-specified.
    bad = []
    for e in reg:
        if e.get("mode", "date") == "parent":
            need = ("parent", "parent_key", "parent_date_col")
            missing = [k for k in need if not e.get(k)]
            if missing:
                bad.append(f"{e['rel']} (parent mode, missing {missing})")
            if "date_col" in e:
                bad.append(f"{e['rel']} (parent mode but also declares date_col)")
        elif not e.get("date_col"):
            bad.append(f"{e['rel']} (date mode, no date_col)")
    if bad:
        r.fail("every entry is fully specified", "; ".join(bad))
    else:
        r.ok("every entry is fully specified",
             f"{sum(1 for e in reg if e.get('mode') == 'parent')} parent-mode, "
             f"{sum(1 for e in reg if e.get('mode') != 'parent')} date-mode")

    # 3. no dimension table is deletable ----------------------------------------
    leaked = sorted(set(names) & NEVER_DELETE)
    if leaked:
        r.fail("no dimension/current-state table is deletable",
               f"registry contains {leaked} — a date cutoff on a dimension deletes "
               f"the entity, not an observation")
    else:
        r.ok("no dimension/current-state table is deletable",
             f"{len(NEVER_DELETE)} protected relations absent from the registry")

    # 4. every parent-mode child precedes its parent in the list ----------------
    pos = {n: i for i, n in enumerate(names)}
    out_of_order = [f"{e['rel']} after {e['parent']}" for e in reg
                    if e.get("mode") == "parent" and pos[e["rel"]] > pos.get(e["parent"], -1)]
    if out_of_order:
        r.fail("children are deleted before their parent", "; ".join(out_of_order))
    else:
        r.ok("children are deleted before their parent")

    # 4b. no entry dates a raw table on `created_at` ---------------------------
    # On the raw layer `created_at` is the LOAD time, not an event time: dlt lands
    # the API rows and a full-refresh rewrites the table, so created_at is the
    # moment the row was written (measured on test 2026-11-15: min(created_at) was
    # 2026-10-25 on every table while its business dates reached back to
    # 2026-09-25). A rule on it is a silent no-op forever — it deletes nothing and
    # reports success, which is the worst shape a retention rule can take.
    created_at = [e["rel"] for e in reg
                  if e.get("date_col") == "created_at"
                  or e.get("parent_date_col") == "created_at"]
    if created_at:
        r.fail("nothing ages on a load timestamp",
               f"{created_at} use created_at — on a raw table that is the load "
               f"time, so the rule would never delete anything")
    else:
        r.ok("nothing ages on a load timestamp",
             "no entry dates on created_at (load time), only business dates")

    # 5. every relation and every date column exists in the dbt source contract --
    #    sources.yml is the committed definition of what the ingest loads, so a
    #    registry row that is not in it is a typo or a table nothing loads.
    if SOURCES_YML.exists():
        text = SOURCES_YML.read_text()
        relations = set(re.findall(r"name:\s*(raw_[a-z_]+)\.([a-z_]+)", text)) \
            or set()
        # sources.yml declares schema then tables; rebuild the relation keys.
        rels = set()
        schema = None
        for line in text.splitlines():
            m = re.match(r"\s*-?\s*name:\s*(\S+)", line)
            if not m:
                continue
            indent = len(line) - len(line.lstrip())
            name = m.group(1).strip("'\"")
            if name.startswith("raw_"):
                schema = name
            elif schema and indent > 4:
                rels.add(f"{schema}.{name}")
        missing = sorted(n for n in names if n not in rels and " " not in n)
        if not rels:
            r.fail("source contract is readable", "could not parse sources.yml")
        elif missing:
            r.fail("every registry relation is a declared source relation",
                   f"not in sources.yml: {missing}")
        else:
            r.ok("every registry relation is a declared source relation",
                 f"{len(rels)} declared")
    else:
        r.fail("source contract is readable", f"{SOURCES_YML} not found")

    # 6. the cutoff is a bound value, never an interpolated number --------------
    for item in reg[:3]:
        sql = ar.count_sql(item)
        if re.search(r"\b\d{4,}\b", sql):
            r.fail("count SQL carries no literal window", sql)
            break
    else:
        r.ok("count SQL carries no literal window",
             "the cutoff is a parameter (make_interval(days => %(cutoff)s))")

    # 7. the date cast is regex-guarded — every raw column is TEXT -------------
    expr = ar.date_expr("t.x")
    if "::timestamptz" not in expr or "~" not in expr:
        r.fail("date cast is guarded", f"unguarded cast: {expr}")
    else:
        r.ok("date cast is guarded", "a non-date value casts to NULL and is kept")

    # 8. a zero window is refused, and the tool refuses before connecting ------
    try:
        ar.main(["--dry-run", "--days", "0"])
    except SystemExit as exc:
        if "REFUSED" in str(exc):
            r.ok("--days 0 is refused", str(exc).split(":")[0])
        else:
            r.fail("--days 0 is refused", f"exited with {exc!r}")
    else:
        r.fail("--days 0 is refused", "the tool accepted a zero-day window")

    # 9. an unregistered table cannot be targeted from the command line --------
    try:
        ar.resolve_registry("edw", only=["raw_pos.products"])
    except SystemExit as exc:
        if "not in the retention registry" in str(exc):
            r.ok("--table cannot escape the registry",
                 "a dimension table is not a valid --table target")
        else:
            r.fail("--table cannot escape the registry", str(exc))
    else:
        r.fail("--table cannot escape the registry",
               "resolve_registry accepted raw_pos.products")

    # 10. source-mode apply refuses without the explicit flag -------------------
    try:
        ar.main(["--target", "source", "--apply", "--days", "30"])
    except SystemExit as exc:
        if "REFUSED" in str(exc):
            r.ok("source-DB delete is gated", "--allow-source-delete required")
        else:
            r.fail("source-DB delete is gated", str(exc))
    else:
        r.fail("source-DB delete is gated", "the tool ran a source delete")

    # 11. the source mapping is a name transform, and it is complete -----------
    try:
        bad_map = [e["rel"] for e in reg if not ar.to_source_name(e["rel"])]
    except KeyError as exc:
        bad_map = [str(exc)]
    if bad_map:
        r.fail("every registry schema maps to a source schema", str(bad_map))
    else:
        r.ok("every registry schema maps to a source schema",
             ", ".join(sorted(ar.SOURCE_SCHEMA_MAP.values())))

    # 12. the DAG reads BOTH windows from Variables and hard-codes neither ------
    if DAG_PATH.exists():
        dag_src = DAG_PATH.read_text()
        templated = dag_src.count("--days {WINDOW_DAYS}")
        source_templated = dag_src.count("--days {SOURCE_WINDOW_DAYS}")
        hard_coded = re.findall(r"--days\s+\d+", dag_src)
        if ("grocery_retention_raw_days" in dag_src and templated >= 2
                and not hard_coded):
            r.ok("DAG window comes from an Airflow Variable",
                 f"grocery_retention_raw_days, templated into {templated} commands")
        else:
            r.fail("DAG window comes from an Airflow Variable",
                   f"templated={templated} hard-coded={hard_coded}")
        # The source half is scheduled (t_6159aa95) and MUST NOT reuse the EDW's
        # window: 30 is refused by the generator's contract, so a shared variable
        # would make every source run a refusal.
        if ("grocery_retention_source_days" in dag_src and source_templated == 3
                and "--target source --apply --allow-source-delete" in dag_src):
            r.ok("DAG schedules the source delete on its OWN, wider Variable",
                 f"grocery_retention_source_days, templated into {source_templated} "
                 "commands, gated by --allow-source-delete")
        else:
            r.fail("DAG schedules the source delete on its OWN, wider Variable",
                   f"source window templated={source_templated}; a source apply "
                   "must exist and carry --allow-source-delete")
    else:
        r.fail("the DAG exists", f"{DAG_PATH} not found")

    # ── 13. the raw layer's FK guard and order (t_dcc91646) ─────────────────
    # The EDW has no foreign keys, so `RAW_FK_EDGES` is the only statement of what
    # references what, and the delete order is derived from it. These checks are the
    # ones whose absence left 10,561 orphans in a green run.
    declared = [(e["child"], e["fk_col"], e["parent"], e["parent_key"])
                for e in ar.RAW_FK_EDGES]
    off_registry = sorted({r for edge in declared for r in (edge[0], edge[2])
                           if r not in names})
    if off_registry:
        r.fail("the raw FK edges are edges between deletable relations",
               f"outside the registry: {off_registry}")
    elif not declared:
        r.fail("the raw FK edges are declared", "RAW_FK_EDGES is empty")
    else:
        r.ok("the raw FK edges are edges between deletable relations",
             f"{len(declared)} edge(s)")

    # 13b. the derived order really is children-first for EVERY declared edge.
    graph = ar.apply_raw_graph(ar.resolve_registry("edw"))
    pos = {e["rel"]: i for i, e in enumerate(graph)}
    wrong = [f"{c} -> {p}" for c, _, p, _ in declared if pos[c] > pos[p]]
    if wrong:
        r.fail("the derived order deletes every child before its parent",
               f"parent first: {wrong}")
    else:
        r.ok("the derived order deletes every child before its parent",
             f"{len(graph)} relations, {len(declared)} edge(s)")
    # …and it must NOT be the registry's own order (which is what the source half
    # got wrong): a derived order identical to the hand order proves nothing.
    by_rel = {e["rel"]: e for e in graph}
    missing_guard = [f"{p} <- {c}.{fk}" for c, fk, p, pk in declared
                     if {"rel": c, "fk_col": fk, "pk_col": pk}
                     not in by_rel[p].get("blocking_children", [])]
    if missing_guard:
        r.fail("every declared edge becomes a NOT EXISTS guard",
               f"unguarded: {missing_guard}")
    elif "NOT EXISTS" not in ar.count_sql(by_rel[declared[0][2]]):
        r.fail("every declared edge becomes a NOT EXISTS guard",
               "count_sql does not carry the guard")
    else:
        r.ok("every declared edge becomes a NOT EXISTS guard",
             f"{len(by_rel[declared[0][2]]['blocking_children'])} on "
             f"{declared[0][2]}, and in count_sql")

    # 13d. the FAMILY rule (t_713d0342): a parent that survives keeps ALL of its
    #      children, so every non-root entry carries a guard on its family.
    #      The measured defect: `raw_pos.transaction_items` deleted the lines the
    #      guard did not name, leaving a header whose subtotal no longer matched
    #      its lines (test/107 2026-11-30). The guard must be per ROOT PATH and
    #      must name the row's immediate parent's key, which is what it joins on.
    roots = {e["rel"] for e in graph
             if not ar.parents_of(graph).get(e["rel"])}
    no_family = [e["rel"] for e in graph
                 if e["rel"] not in roots and "NOT EXISTS (SELECT 1 FROM ("
                 not in ar.delete_sql(e, graph)]
    if no_family:
        r.fail("every non-root relation carries a family guard",
               f"no family clause: {no_family}")
    else:
        r.ok("every non-root relation carries a family guard",
             f"{len(graph) - len(roots)} non-root, {len(roots)} root(s) "
             f"(a root is already held by its children)")
    # A root needs no family clause of its own — and must not grow one by accident:
    # it has no parent to join to, so a clause there would be a mistake, not a guard.
    roots_with_family = [e["rel"] for e in graph if e["rel"] in roots
                         and "NOT EXISTS (SELECT 1 FROM ("
                         in ar.delete_sql(e, graph)]
    if roots_with_family:
        r.fail("a root relation carries no family clause",
               f"{roots_with_family} — a root has nothing to join up to")
    else:
        r.ok("a root relation carries no family clause", ", ".join(sorted(roots)))

    # …and the multi-parent relation is reachable through EVERY parent: the row
    # goes only if all of its families are old. `return_items` hangs off
    # `returns`, `transaction_items` and `transactions`.
    ret_roots = ar.family_roots("raw_pos.return_items", graph)
    ret_paths = ar.upward_paths("raw_pos.return_items", ar.parents_of(graph))
    if ret_roots != ["raw_pos.transactions"] or len(ret_paths) < 3:
        r.fail("a multi-parent relation is guarded through every parent",
               f"roots={ret_roots} paths={len(ret_paths)}")
    elif ar.delete_sql(next(e for e in graph if e["rel"] == "raw_pos.return_items"),
                       graph).count("NOT EXISTS (SELECT 1 FROM (") != len(ret_paths):
        r.fail("a multi-parent relation is guarded through every parent",
               "clause count does not match the path count")
    else:
        r.ok("a multi-parent relation is guarded through every parent",
             f"raw_pos.return_items: {len(ret_paths)} path(s) to {ret_roots[0]}")

    # The clause must stay a BOUND parameter and stay bounded in size: an
    # f-string date would make the predicate unplannable, and a path explosion is
    # how a guard quietly becomes a nightly timeout.
    literal = [e["rel"] for e in graph
               if re.search(r"\b(19|20)\d\d-", ar.family_guard_sql(e, "t", graph))]
    sizes = {e["rel"]: len(ar.delete_sql(e, graph)) for e in graph}
    worst = max(sizes, key=lambda rel: sizes[rel])
    if literal:
        r.fail("the family guard keeps the cutoff a bound parameter", str(literal[:3]))
    elif sizes[worst] > 20000:
        r.fail("the family guard stays a bounded statement",
               f"{worst} is {sizes[worst]} chars")
    else:
        r.ok("the family guard is a bound, bounded statement",
             f"largest {worst} {sizes[worst]} chars, "
             f"every cutoff a %(cutoff)s parameter")

    # 13e. the CHAIN rule (t_8c0c6bbf): a relation whose rows are a SEQUENCE (not a
    #      set) may only be pruned as a suffix. `raw_pos.loyalty_point_transactions`
    #      carries `balance_after`, the member's running balance in
    #      `(transaction_dt, pt_id)` order: an INTERIOR delete leaves every later row
    #      holding points whose rows are gone, and nothing can re-derive them. The
    #      guard must be declared, must be on the ledger only, and must be in the
    #      statement that deletes — a chain rule in the comment is not a chain rule.
    chained = [e for e in graph if e.get("chain")]
    chain_rel = "raw_pos.loyalty_point_transactions"
    if not chained:
        r.fail("a chain relation is declared", "no entry carries a `chain` descriptor")
    elif [e["rel"] for e in chained] != [chain_rel]:
        r.fail("a chain relation is declared",
               f"only {chain_rel} is a sequence; found {[e['rel'] for e in chained]}")
    elif set(chained[0]["chain"]) != {"partition", "tiebreak"}:
        r.fail("a chain relation is declared",
               f"descriptor keys {sorted(chained[0]['chain'])} — expected partition "
               f"+ tiebreak")
    else:
        r.ok("a chain relation is declared",
             f"{chain_rel}: {chained[0]['chain']}")
    ledger_sql = ar.delete_sql(by_rel[chain_rel], graph)
    ledger_guard = ar.chain_guard_sql(by_rel[chain_rel], "t", graph)
    strangers = [e["rel"] for e in graph
                 if e["rel"] != chain_rel and ar.chain_guard_sql(e, "t", graph)]
    if "ROW(" not in ledger_guard or "NOT EXISTS" not in ledger_guard:
        r.fail("the chain guard is in the delete statement",
               f"chain_guard_sql={ledger_guard[:80]!r}")
    elif ledger_guard not in ledger_sql:
        r.fail("the chain guard is in the delete statement",
               "chain_guard_sql is built but delete_sql does not carry it")
    elif strangers:
        r.fail("only the chain relation carries a chain guard", str(strangers))
    else:
        r.ok("the chain guard is in the delete statement",
             f"{len(ledger_guard)} chars of {len(ledger_sql)}, and nowhere else")
    # The guard compares the row's OWN position with an older sibling's, so both
    # sides must be in the canonical order — parent instant, then tiebreak. A clause
    # that ordered on `pt_id` alone (or on the stored balance, which the pre-t_063a3625
    # header did) would sort by something the writer did not use.
    if (ar.date_expr("sp.transaction_dt") not in ledger_guard
            or "s.pt_id" not in ledger_guard
            or "s.member_id = t.member_id" not in ledger_guard):
        r.fail("the chain guard orders by the ledger's canonical (instant, pt_id)",
               f"clause: {ledger_guard[:200]!r}")
    else:
        r.ok("the chain guard orders by the ledger's canonical (instant, pt_id)",
             "member_id partition, parent instant, then pt_id")
    # …and the plan's count must judge the same rows the delete takes, which for a
    # chain means the same parent join — `DELETE … USING` vs the count's `JOIN`.
    count_sql = ar.count_sql(by_rel[chain_rel], guard=True, registry=graph)
    if ("JOIN raw_pos.transactions" not in count_sql
            or "USING raw_pos.transactions" not in ledger_sql
            or ledger_guard not in count_sql):
        r.fail("the chain count and its delete judge the same rows",
               "the guarded count and the delete disagree on the parent join")
    else:
        r.ok("the chain count and its delete judge the same rows",
             f"count {len(count_sql)} chars / delete {len(ledger_sql)} chars, "
             f"same guard")

    # 13c. a cycle and an off-registry edge are REFUSALS, not surprises.
    try:
        ar._annotate_and_order(
            [{"rel": "a", "blocking_children": [{"rel": "b", "fk_col": "x", "pk_col": "x"}]},
             {"rel": "b", "blocking_children": [{"rel": "a", "fk_col": "x", "pk_col": "x"}]}],
            "test")
    except SystemExit as exc:
        r.ok("a cycle in the raw edges is refused", str(exc)[:60] + "…")
    else:
        r.fail("a cycle in the raw edges is refused", "the order was returned")
    try:
        ar.apply_raw_graph([e for e in ar.resolve_registry("edw")
                            if e["rel"] != "raw_pos.returns"])
    except SystemExit as exc:
        ok = "raw_pos.returns" in str(exc)
        (r.ok("an edge to a relation the policy does not delete is refused", "")
         if ok else r.fail("an edge to a relation the policy does not delete is refused",
                           str(exc)[:80]))
    else:
        r.fail("an edge to a relation the policy does not delete is refused",
               "apply_raw_graph accepted a filtered registry")

    # 14. the declared edges ARE the dbt relationships tests (+ the exemptions) ──
    dbt_edges, model_of = dbt_fk_edges()
    dbt_retention = {(c, fk, p, pk) for c, fk, p, pk in dbt_edges
                     if c in names and p in names}
    exempt = {(c, p) for c, p in ar.EDGES_WITHOUT_DBT_TEST}
    declared_pairs = {(c, p) for c, _, p, _ in declared}
    tested_pairs = {(c, p) for c, _, p, _ in dbt_retention}
    if not dbt_retention:
        r.fail("the dbt relationships tests are readable",
               f"no edge resolved through {STAGING_DIR}")
    elif exempt - declared_pairs:
        r.fail("every exemption is a declared edge",
               f"exempt but not declared: {sorted(exempt - declared_pairs)}")
    elif exempt & tested_pairs:
        # A stale exemption hides a hole in one direction and lies in the other:
        # the edge IS tested, so the "no test exists" reason is no longer true.
        r.fail("no stale 'not in dbt' exemption",
               f"dbt tests these now: {sorted(exempt & tested_pairs)} — drop the "
               f"exemption (the drift check then covers them)")
    elif declared_pairs != tested_pairs | exempt:
        r.fail("the declared raw edges match the dbt relationships tests",
               f"declared-only: {sorted(declared_pairs - tested_pairs - exempt)}; "
               f"dbt-only: {sorted(tested_pairs - declared_pairs)}")
    else:
        r.ok("the declared raw edges match the dbt relationships tests",
             f"{len(tested_pairs)} tested + {len(exempt)} with no dbt test "
             f"= {len(declared_pairs)} declared")
    # …and every deletable relation must be reachable as ONE staging model, or the
    # derivation above is blind to its edges.
    unmodelled = sorted(n for n in names if n not in set(model_of.values()))
    if unmodelled:
        r.fail("every registry relation has a staging model",
               f"no single-source model reads: {unmodelled}")
    else:
        r.ok("every registry relation has a staging model",
             f"{len(names)} relations mapped")

    # 15. the window ordering: EDW >= source + 1 (t_dcc91646) ────────────────
    floor, origin = ar.edw_window_floor(None)
    if floor != ar.DEFAULT_SOURCE_DAYS + ar.MIN_EDW_OVER_SOURCE_DAYS:
        r.fail("the EDW window floor is source + 1",
               f"floor {floor} from {origin}")
    elif ar.DEFAULT_RAW_DAYS < floor:
        r.fail("the EDW window floor is source + 1",
               f"DEFAULT_RAW_DAYS={ar.DEFAULT_RAW_DAYS} is below its own floor {floor}")
    else:
        r.ok("the EDW window floor is source + 1",
             f"{floor} = {ar.DEFAULT_SOURCE_DAYS}+{ar.MIN_EDW_OVER_SOURCE_DAYS}, "
             f"default {ar.DEFAULT_RAW_DAYS}")
    try:
        ar.main(["--target", "edw", "--apply", "--days", "30"])
    except SystemExit as exc:
        if "REFUSED" in str(exc) and "floor of 32" in str(exc):
            r.ok("an EDW apply below the floor is refused", str(exc)[:58] + "…")
        else:
            r.fail("an EDW apply below the floor is refused", str(exc)[:120])
    else:
        r.fail("an EDW apply below the floor is refused", "the run proceeded")
    # …and the contract can only TIGHTEN it (a generator that widens its window).
    refusal = ar.edw_window_refusal({"min_source_retention_days": 35}, 32)
    if not refusal or "floor of 36" not in refusal:
        r.fail("the contract tightens the floor", f"{refusal}")
    else:
        r.ok("the contract tightens the floor",
             "min_source_retention_days=35 refuses --days 32")
    # …and the boundary is exact: 31 refuses, 32 passes. Asserted on the pure
    # function, because in the worker a legal window legitimately PROCEEDS (it
    # connects to the real EDW) — the claim under test is the gate, not the run.
    if ar.edw_window_refusal(None, ar.DEFAULT_RAW_DAYS - 1) is None:
        r.fail("the floor is exact (one day below is refused)",
               f"--days {ar.DEFAULT_RAW_DAYS - 1} was allowed")
    elif ar.edw_window_refusal(None, ar.DEFAULT_RAW_DAYS) is not None:
        r.fail("a window at the floor is not refused",
               str(ar.edw_window_refusal(None, ar.DEFAULT_RAW_DAYS)))
    else:
        r.ok("the floor is exact", f"--days {ar.DEFAULT_RAW_DAYS - 1} refused, "
                                   f"--days {ar.DEFAULT_RAW_DAYS} allowed")

    # 16. the loader's floor is the SAME number, from the SAME knob ──────────
    if INGEST_PATH.exists():
        ingest_src = INGEST_PATH.read_text()
        m = re.search(r"^RETENTION_FLOOR_DAYS\s*=\s*(\d+)", ingest_src, re.M)
        ingest_floor = int(m.group(1)) if m else None
        uses_variable = ('RETENTION_DAYS_VARIABLE = "grocery_retention_raw_days"'
                         in ingest_src)
        if ingest_floor != ar.DEFAULT_RAW_DAYS or not uses_variable:
            r.fail("the ingest floors its reads at the retention window",
                   f"ingest RETENTION_FLOOR_DAYS={ingest_floor} vs tool "
                   f"DEFAULT_RAW_DAYS={ar.DEFAULT_RAW_DAYS}; variable wired="
                   f"{uses_variable}")
        else:
            r.ok("the ingest floors its reads at the retention window",
                 f"{ingest_floor} days, one knob (grocery_retention_raw_days)")
    else:
        r.fail("the ingest exists", f"{INGEST_PATH} not found")

    # 17. the DAG's two defaults keep that ordering too ───────────────────────
    if DAG_PATH.exists():
        dag_src = DAG_PATH.read_text()
        edw_days = dag_variable_default(dag_src, "grocery_retention_raw_days")
        src_days = dag_variable_default(dag_src, "grocery_retention_source_days")
        if edw_days is None or src_days is None:
            r.fail("the DAG defaults keep EDW > source",
                   f"edw={edw_days} source={src_days}")
        elif edw_days < src_days + ar.MIN_EDW_OVER_SOURCE_DAYS:
            r.fail("the DAG defaults keep EDW > source",
                   f"EDW {edw_days} is not at least source {src_days} + "
                   f"{ar.MIN_EDW_OVER_SOURCE_DAYS}")
        else:
            r.ok("the DAG defaults keep EDW > source",
                 f"EDW {edw_days} vs source {src_days}")

    # 18. the fetch floor is SUFFICIENT: a full route is never a child of a bounded
    #     one. A `full` load truncates and reloads whatever the source holds — the
    #     floor cannot apply at a fetch that declares no window — so it is only safe
    #     because both ends of every full edge are full (an incremental parent is
    #     pruned to the window while its full child reloads deeper).
    routes = ingest_routes()
    if not routes:
        r.fail("the ingest's routes are readable", "TABLE_CONFIGS did not parse")
    else:
        unsafe = sorted(f"{c} ({routes.get(c)}) -> {p} ({routes.get(p)})"
                        for c, _, p, _ in declared
                        if routes.get(c) == "full" and routes.get(p) != "full")
        if unsafe:
            r.fail("no full route is a child of a window-bounded route",
                   f"the fetch floor cannot cover these: {unsafe}. Floor the full "
                   f"route's post-load depth, or make its parent full")
        else:
            r.ok("no full route is a child of a window-bounded route",
                 f"{sum(1 for e in declared if routes.get(e[0]) == 'full')} full "
                 f"edge(s), all with a full parent")

    # 19. the prune mode is a raw-layer repair, and its predicate is safe ────
    edge = ar.RAW_FK_EDGES[0]
    pred = ar._orphan_predicate(edge)
    if "NOT EXISTS" not in pred or "''" not in pred or "IS NOT NULL" not in pred:
        r.fail("the orphan predicate is null-safe and FK-aware", pred)
    else:
        r.ok("the orphan predicate is null-safe and FK-aware",
             "excludes NULL and '' (the raw layer's NULL), then NOT EXISTS")
    for argv in (["--prune-orphans", "--target", "source"],
                 ["--prune-orphans", "--verify"]):
        try:
            ar.main(argv)
        except SystemExit as exc:
            if "REFUSED" in str(exc):
                r.ok(f"{' '.join(argv)} is refused", str(exc)[:52] + "…")
            else:
                r.fail(f"{' '.join(argv)} is refused", str(exc)[:100])
        else:
            r.fail(f"{' '.join(argv)} is refused", "the run proceeded")

    # 20. a relation the ingest has not created yet is SKIPPED, not a crash ──
    # A slot being reseeded has an incomplete raw layer for minutes, and the first
    # scheduled run after a `drop schema raw_* cascade` died on UndefinedTable
    # (test/107 2026-11-15 18:17). The absent relation must leave the plan AND the
    # guard clauses that name it — a NOT EXISTS on an absent table is the same crash.
    graph = ar.apply_raw_graph(ar.resolve_registry("edw"))
    gone = "raw_inv.stockout_events"
    present = {e["rel"] for e in graph} - {gone}
    kept, skipped = ar.without_absent(graph, present)
    orders_kept = {e["rel"]: e for e in kept}.get("raw_online.orders", {})
    orders_children = [c["rel"] for c in orders_kept.get("blocking_children") or []]
    if skipped != [gone]:
        r.fail("an absent relation is skipped, not a crash", f"skipped={skipped}")
    elif gone in {e["rel"] for e in kept}:
        r.fail("an absent relation is skipped, not a crash",
               f"{gone} survived the filter")
    elif gone in orders_children:
        r.fail("an absent relation is dropped from the guard clauses",
               f"raw_online.orders still guards on {gone}")
    elif len(orders_children) != 2:
        r.fail("an absent relation is dropped from the guard clauses",
               f"raw_online.orders kept {orders_children}")
    else:
        r.ok("an absent relation is skipped, not a crash",
             f"{gone} skipped and dropped from raw_online.orders' guard "
             f"({len(orders_children)} clauses left)")

    # 21. …and on the SOURCE half the presence question is asked in SOURCE names ──
    # The source half's registry is name-MAPPED (`raw_pos.transactions` →
    # `pos.transactions`), and `relations_present` asks `to_regclass(<rel>)`. Ask
    # it with the EDW names — the shape of a copy/paste from the EDW block — and
    # every source relation reads as absent, so the run reports "nothing to do
    # yet" forever and the source half silently stops deleting anything. The
    # failure is silent in the direction that matters, so the mapping is pinned
    # here rather than left to the reader of `main()`.
    src_registry = ar.resolve_registry("source")
    mapped_schemas = set(ar.SOURCE_SCHEMA_MAP.values())
    unmapped = [e["rel"] for e in src_registry
                if e["rel"].partition(".")[0] in ar.SOURCE_SCHEMA_MAP]
    wrong = [e["rel"] for e in src_registry
             if e["rel"].partition(".")[0] not in mapped_schemas]
    if unmapped:
        r.fail("the source registry's presence check uses source names",
               f"{len(unmapped)} entr(ies) still carry an EDW schema: {unmapped[:3]}")
    elif wrong:
        r.fail("the source registry's presence check uses source names",
               f"unmapped source schema(s): {wrong[:3]}")
    else:
        r.ok("the source registry's presence check uses source names",
             f"all {len(src_registry)} entries are `schema.table` on the source")

    # 22. a parent-mode child whose PARENT is absent is skipped with it ────────
    # Its statement is `parent_key IN (SELECT … FROM <parent>)`, so the parent's
    # absence crashes the child exactly as its own would. Measured on test/107 the
    # same night: the ingest had created `raw_pos.loyalty_point_transactions` but
    # not `raw_pos.transactions`, so the child passed the presence check and
    # `plan` died on the parent — one relation past the original fix.
    graph = ar.apply_raw_graph(ar.resolve_registry("edw"))
    child = "raw_pos.loyalty_point_transactions"
    parent = "raw_pos.transactions"
    child_entry = next(e for e in graph if e["rel"] == child)
    present = {e["rel"] for e in graph} - {parent}
    kept, skipped = ar.without_absent(graph, present)
    kept_rels = {e["rel"] for e in kept}
    if child_entry.get("parent") != parent:
        r.fail("a parent-mode child needs its parent to plan", 
               f"{child}.parent = {child_entry.get('parent')!r}")
    elif child in kept_rels:
        r.fail("a parent-mode child whose parent is absent is skipped",
               f"{child} survived while {parent} is absent")
    elif skipped != [parent]:
        r.fail("the absent parent is named once", f"skipped={skipped}")
    else:
        r.ok("a parent-mode child whose parent is absent is skipped",
             f"{child} dropped with {parent} (named once)")

    # 23. retention waits for the loads — the interlock that makes a fresh slot's
    #     catch-up run a real trim instead of a race (t_010b12d5). Static on the
    #     DAG source: the wiring is the claim ("nothing deletes before the loads
    #     have stopped"), and it is invisible in any run that happens to be serial.
    if DAG_PATH.exists():
        dag_src = DAG_PATH.read_text()
        tool_src = TOOL_PATH.read_text() if TOOL_PATH.exists() else ""
        gated = ("wait_loads >> plan" in dag_src
                 and "loads_at_rest" in dag_src
                 and "loads_in_flight_now" in dag_src
                 and 'mode="reschedule"' in dag_src
                 and "from dag_run" in tool_src)
        if not gated:
            r.fail("retention waits for the loads before deleting",
                   "the DAG has no gate before `plan` (see loads_at_rest)")
        else:
            r.ok("retention waits for the loads before deleting",
                 "wait_for_loads_at_rest gates plan (metadata db dag_run, reschedule)")

    # ── 24. the cutoff's GRAIN, declared per entry (t_b3ab4bc4) ──────────────
    # The fourth instance of one class in this tool: a row-scoped predicate over a
    # grain that is not row-sized. The cutoff used to be an INSTANT applied to
    # relations whose integrity invariant is per DAY, so an off-schedule run cut
    # inside 2026-11-05 on dev/106 and left two `clock_out` rows without their
    # `clock_in` (`FAIL 2 assert_timeclock_pairs`). The registry now carries the
    # grain, so every entry states which cutoff it cuts on.
    undeclared = [e["rel"] for e in reg if "grain" not in e]
    # …built from the entries that HAVE one: an entry with no `grain` is named by the
    # branch below, and reading `e['grain']` here would raise KeyError on exactly the
    # input this check exists for (review round 1 on t_b3ab4bc4).
    unknown = [f"{e['rel']}={e['grain']!r}" for e in reg
               if "grain" in e and e["grain"] not in ar.CUTOFF_GRAINS]
    if undeclared:
        r.fail("every entry declares its cutoff grain",
               f"no `grain`: {undeclared} — a new relation must say whether it "
               f"ages by the day or by the instant")
    elif unknown:
        r.fail("every entry declares its cutoff grain",
               f"not one of {list(ar.CUTOFF_GRAINS)}: {unknown}")
    else:
        counts = {g: sum(1 for e in reg if e["grain"] == g) for g in ar.CUTOFF_GRAINS}
        r.ok("every entry declares its cutoff grain",
             f"{len(reg)} entries, " +
             ", ".join(f"{n} {g}" for g, n in counts.items()))
    # …and an `instant` entry must say WHY: the tighter rule is only correct for a
    # relation whose invariant is row-sized, and the note is what makes a reader
    # check that rather than copying the entry.
    unexplained = [e["rel"] for e in reg
                   if e.get("grain") == ar.GRAIN_INSTANT and not e.get("note")]
    if unexplained:
        r.fail("an instant-grained entry says why",
               f"{unexplained} cut on an instant with no note — a per-day "
               f"invariant that is cut mid-day is the t_b3ab4bc4 defect")
    else:
        r.ok("an instant-grained entry says why",
             "no `instant` entry without a note (the mutation control in the live "
             "suite is a scratch copy, not a registry entry)")

    # 24b. the relations whose dbt tests group by a DAY must be day-grained. Pinned
    #      by name, because the derivation from SQL is not reliable (a test can reach
    #      a day grain through a model). Each entry carries the test that makes it
    #      per-day, so the next reader can check the claim rather than trust it.
    per_day = {
        "raw_timeclock.events":
            "assert_timeclock_pairs groups by (employee_id, event_date)",
        "raw_inv.stockout_events":
            "assert_lost_sales_ledger_matches_event_feed compares the event feed to "
            "the ledger per (location, product, demand_date)",
        "raw_inv.sku_demand_daily":
            "the ledger side of that same per-day comparison",
        "raw_hr.schedules":
            "one row per (employee, scheduled_date) — the roster IS the day",
    }
    by_rel = {e["rel"]: e for e in reg}
    missing = sorted(rel for rel in per_day if rel not in by_rel)
    wrong_grain = sorted(rel for rel, why in per_day.items()
                         if by_rel.get(rel, {}).get("grain") != ar.GRAIN_DAY)
    if missing:
        r.fail("the per-day relations are day-grained",
               f"not in the registry: {missing}")
    elif wrong_grain:
        r.fail("the per-day relations are day-grained",
               f"{[(rel, by_rel[rel].get('grain')) for rel in wrong_grain]} — "
               f"a mid-day cutoff splits the day these tests group by")
    else:
        r.ok("the per-day relations are day-grained",
             f"{len(per_day)} pinned: " + ", ".join(sorted(per_day)))
    # 24c. …and the SOURCE half carries the same grain. Its entries are built from
    #      the EDW's by `resolve_registry`, and a source-half cutoff that silently
    #      fell back to a default would be the same defect, on the other database.
    src_grain = {e["rel"]: e.get("grain") for e in ar.resolve_registry("source")}
    drift = [f"{rel} edw={grain} src={src_grain.get(ar.to_source_name(rel))}"
             for rel, grain in ((e["rel"], e.get("grain")) for e in reg)
             if src_grain.get(ar.to_source_name(rel)) != grain]
    if drift:
        r.fail("the source half carries the same grain", f"{drift}")
    else:
        r.ok("the source half carries the same grain",
             f"{len(src_grain)} source entries, every one the EDW entry's grain")

    # ── 25. the cutoff's SHAPE: a truncated DAY, and the window still bound ───
    day_sql = ar.cutoff_sql(ar.DEFAULT_RAW_DAYS, ar.GRAIN_DAY)
    instant_sql = ar.cutoff_sql(ar.DEFAULT_RAW_DAYS, ar.GRAIN_INSTANT)
    interval = f"make_interval(days => {ar.DEFAULT_RAW_DAYS})"
    if "date_trunc('day'" not in day_sql:
        r.fail("the day cutoff truncates to a day", day_sql)
    elif ar.BUSINESS_TIMEZONE not in day_sql:
        r.fail("the day cutoff truncates in the business timezone",
               f"{day_sql} — the models group `event_dt::date` in the session "
               f"timezone, so an untruncated/unzoned cutoff can put the boundary "
               f"19:00 local and split the business day")
    elif interval not in day_sql or interval not in instant_sql:
        r.fail("the window is still a bound interval",
               f"day={day_sql!r} instant={instant_sql!r}")
    elif "date_trunc" in instant_sql or ar.BUSINESS_TIMEZONE in instant_sql:
        r.fail("the instant grain is still an instant", instant_sql)
    else:
        r.ok("the day cutoff truncates to a day in the business timezone",
             f"{ar.BUSINESS_TIMEZONE}, {interval}, no number interpolated by f-string")
        r.ok("the instant grain is still an instant",
             "the mutation control in the live suite is the same statement without "
             "the truncation")
    # An unknown grain is a REFUSAL, not a fallback to whichever branch is nearest.
    for fn, args in ((ar.cutoff_sql, (10, "week")), (ar.grain_of, ({"grain": "week"},))):
        try:
            fn(*args)
        except SystemExit as exc:
            ok = "REFUSED" in str(exc)
            (r.ok(f"{fn.__name__} refuses an unknown grain", str(exc)[:58] + "…")
             if ok else r.fail(f"{fn.__name__} refuses an unknown grain", str(exc)))
        else:
            r.fail(f"{fn.__name__} refuses an unknown grain",
                   f"accepted {args[-1]!r}")

    # 25b. the three operations take the cutoff PER ENTRY. A run-wide cutoff is
    #      exactly the defect: one instant decided for 28 relations with different
    #      day boundaries. Checked on the CALL, parsed rather than grepped — a
    #      substring test stays green for `cutoff_for(cur, cutoffs, days,
    #      registry[0])`, which is the defect with an entry's name in the file
    #      (review round 1 on t_b3ab4bc4). The fourth argument must be the loop's
    #      `item`; the behaviour of `plan()`/`verify()` per grain is covered by the
    #      live suite's grain control (two entries, two grains, one fixture).
    import ast
    import inspect
    import textwrap
    single = []
    for fn in (ar.plan, ar.apply, ar.verify):
        src = inspect.getsource(fn)
        per_entry = False
        for node in ast.walk(ast.parse(textwrap.dedent(src))):
            if not (isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "cutoff_for"):
                continue
            args = node.args
            if (len(args) == 4 and isinstance(args[3], ast.Name)
                    and args[3].id == "item"):
                per_entry = True
        if not per_entry or "cutoff_sql(" in src:
            single.append(f"{fn.__name__}: cutoff_for(..., item)={per_entry}, "
                          f"cutoff_sql={'cutoff_sql(' in src}")
    if single:
        r.fail("each operation resolves the cutoff per entry", "; ".join(single))
    else:
        r.ok("each operation resolves the cutoff per entry",
             "plan/apply/verify all call cutoff_for(..., item) with the loop's own "
             "entry; none builds a run-wide cutoff")
    if '"grain": grain_of(item)' not in inspect.getsource(ar.apply):
        r.fail("the report says which grain each relation used",
               "apply() rows carry no `grain`")
    else:
        r.ok("the report says which grain each relation used",
             "every plan/apply/verify row carries `grain` and its own `cutoff`")

    # 25c. a CONSUMER of `cutoff_sql` names its grain, because the default moved.
    #      `verify_raw_vs_source` asks a different question than the delete does (the
    #      span BOTH layers must keep, not the span this policy keeps), and it wants
    #      the instant form: the EDW is one day wider than the source by design, so a
    #      day-truncated window pulls the boundary day in and fails on rows the
    #      source's own retention legitimately took. Measured on dev/106 2026-12-07 —
    #      a day-truncated window failed the ingest on exactly the rows the source's
    #      instant-grained run had removed 4 s into 11-06 (including the whole
    #      1,485-row 11-06 day of `inv.sku_demand_daily`). A call site that leans on
    #      the default is how that reaches a pipeline run.
    consumers = [p for p in HERE.parents[1].glob("dags/**/*.py")
                 if p.name != "apply_retention.py" and "tests" not in p.parts]
    blind = []
    for path in consumers:
        text = path.read_text(errors="ignore")
        for m in re.finditer(r"cutoff_sql\(\s*(?!\))([^)]*)\)", text):
            if "GRAIN_" not in m.group(1):
                blind.append(f"{path.name}: cutoff_sql({m.group(1).strip()})")
    if blind:
        r.fail("every cutoff_sql consumer names its grain",
               f"{blind} — the default is the DELETE's grain, not this caller's")
    else:
        r.ok("every cutoff_sql consumer names its grain",
             "no consumer leans on the cutoff default")

    # ── 26. a relation with DERIVED state is pruned WITH its re-derive ────────
    #      (t_0e8e2bc7 → t_65c17e10). verisim derives `balance_after` (HARD-42) and
    #      `pos.loyalty_members.points_balance` (HARD-43) from the whole ledger, so a
    #      source delete strands an absolute drift no later row records: measured on
    #      dev/106 2026-12-07, ONE deleted 42-point row left HARD-42 = 76 offenders
    #      and HARD-43 = 1 member, with every dbt test green. It was HELD until
    #      verisim 1ee373a published `pos.rechain_loyalty_ledger(uuid[])` and the
    #      contract key that requires it. The hold is gone and the delete is back:
    #      what this check pins is that it cannot come back ALONE — the prune carries
    #      the re-derive, and a source without the function is a refusal.
    legacy = [name for name in ("SOURCE_HELD", "held_count") if hasattr(ar, name)]
    lingering = sorted(e["rel"] for target in ("source", "edw")
                       for e in ar.resolve_registry(target) if e.get("source_hold"))
    if legacy or lingering:
        r.fail("the derived-state hold is gone",
               f"still present: {legacy + lingering} — the hold was lifted by "
               f"t_65c17e10 and its repair is the re-derive, not a hold")
    else:
        r.ok("the derived-state hold is gone",
             "no SOURCE_HELD, no held_count, no entry carrying source_hold")
    # …and the source registry marks exactly that relation with the descriptor that
    # names the contract key, the function, and the invariants the run asserts.
    src_reg = {e["rel"]: e for e in ar.resolve_registry("source")}
    marked = sorted(rel for rel, e in src_reg.items() if e.get("rederive"))
    want = [ar.to_source_name(k) for k in getattr(ar, "SOURCE_REDERIVE", {})]
    ledger = src_reg.get(ar.to_source_name("raw_pos.loyalty_point_transactions"), {})
    desc = ledger.get("rederive") or {}
    problems = []
    if marked != sorted(want):
        problems.append(f"marked={marked} expected={sorted(want)}")
    if not desc:
        problems.append("the ledger entry carries no rederive descriptor")
    else:
        if desc.get("contract_key") != "source_delete_requires_rederive":
            problems.append(f"contract_key={desc.get('contract_key')!r}")
        if desc.get("function") != "pos.rechain_loyalty_ledger(uuid[])":
            problems.append(f"function={desc.get('function')!r}")
        if "rechain_loyalty_ledger" not in (desc.get("call") or ""):
            problems.append(f"call={desc.get('call')!r} does not call the function")
        if desc.get("member_col") != "member_id":
            problems.append(f"member_col={desc.get('member_col')!r} — the DELETE's "
                            f"RETURNING must name a real column")
        if tuple(desc.get("invariants") or ()) != ("HARD-40", "HARD-42", "HARD-43"):
            problems.append(f"invariants={desc.get('invariants')!r}")
    if problems:
        r.fail("the source registry marks the ledger with its re-derive",
               "; ".join(problems))
    else:
        r.ok("the source registry marks the ledger with its re-derive",
             f"marked={marked}; contract_key=source_delete_requires_rederive; "
             f"function=pos.rechain_loyalty_ledger(uuid[]); "
             f"invariants=HARD-40/42/43")
    # The invariants are verisim's own predicates, and they have to be the REAL ones:
    # a body that names the wrong relation would pass here and prove nothing.
    bodies = dict(getattr(ar, "SOURCE_INVARIANTS", {}) or {})
    missing = [name for name in ("HARD-40", "HARD-42", "HARD-43") if name not in bodies]
    thin = [name for name, sql in bodies.items()
            if "pos.loyalty_" not in sql or "SELECT" not in sql.upper()]
    if missing or thin:
        r.fail("the asserted invariants are the source's own predicates",
               f"missing={missing} thin={thin}")
    else:
        r.ok("the asserted invariants are the source's own predicates",
             f"{sorted(bodies)} over pos.loyalty_point_transactions / "
             f"pos.loyalty_members")
    # The EDW half is deliberately UNCHANGED: it prunes a mirror, and the chain
    # descriptor is still what keeps its neighbourhood atomic.
    edw_reg = ar.resolve_registry("edw")
    edw_rederive = [e["rel"] for e in edw_reg if e.get("rederive")]
    edw_ledger = next((e for e in edw_reg
                       if e["rel"] == "raw_pos.loyalty_point_transactions"), {})
    if edw_rederive:
        r.fail("the EDW still prunes the ledger", f"marked on the EDW too: {edw_rederive}")
    elif not edw_ledger.get("chain"):
        r.fail("the EDW still prunes the ledger",
               "raw_pos.loyalty_point_transactions lost its chain descriptor")
    else:
        r.ok("the EDW still prunes the ledger",
             "no re-derive on the EDW; chain descriptor intact")
    # The re-derive has to sit on the DELETE path, in the same transaction: a branch
    # after the commit repairs nothing, and one that runs before the delete re-chains
    # the rows the delete is about to remove. Read from the AST — the first version
    # matched `inspect.getsource` strings, and `apply_ledger_prune`'s DOCSTRING names
    # `delete_sql(item, family)` and `RETURNING`, so mutating the code back to the
    # unguarded DELETE still passed (review round 1, t_65c17e10).
    tool_src = TOOL_PATH.read_text()
    blind = prune_wiring_problems(tool_src)
    for fn in (ar.plan, ar.verify):
        if _mentions_source_hold(fn):
            blind.append(f"{fn.__name__}: still branches on a hold")
    if blind:
        r.fail("the prune and its re-derive are one transaction", "; ".join(blind))
    else:
        r.ok("the prune and its re-derive are one transaction",
             "apply() branches to apply_ledger_prune(family=family) before commit; "
             "the DELETE is delete_sql(item, family) with `RETURNING t.<member>`; "
             "the call runs after it on the same cursor; the invariants are read "
             "after the repair and raised on")
    # …and the pin can FAIL. Every mutation review measured against the old version
    # is fed to the same validator and must be reported: a pin that cannot fire is
    # not a pin.
    missed = prune_wiring_controls(tool_src)
    if missed:
        r.fail("the one-transaction pin has teeth", "; ".join(missed))
    else:
        r.ok("the one-transaction pin has teeth",
             "4 code mutations reported: the unguarded DELETE, family=None, an "
             "unqualified RETURNING, and the invariants read before the repair")
    # …and a source that does not publish the function FAILS CLOSED, naming the
    # contract key. Pure function, so this needs no database: the live suite proves
    # the same refusal on the real delete path (check_source_rederive).
    refusal = getattr(ar, "source_rederive_refusal", None)
    if refusal is None:
        r.fail("a source without the re-derive is refused",
               "apply_retention has no source_rederive_refusal()")
    else:
        allowed = refusal(desc or {"contract_key": "?",
                                   "function": "pos.rechain_loyalty_ledger(uuid[])"},
                          True)
        text = refusal(desc or {"contract_key": "source_delete_requires_rederive",
                                "function": "pos.rechain_loyalty_ledger(uuid[])"},
                       False) or ""
        if allowed is not None:
            r.fail("a source without the re-derive is refused",
                   f"a present function was refused too: {allowed!r}")
        elif ("REFUSED" not in text
              or "source_delete_requires_rederive" not in text
              or "HARD-42" not in text):
            r.fail("a source without the re-derive is refused",
                   f"the refusal does not name the contract key and the invariant: "
                   f"{text[:160]!r}")
        else:
            r.ok("a source without the re-derive is refused",
                 "names control.generator_contract.source_delete_requires_rederive "
                 "and HARD-42; a present function is allowed")
    # …and `--table` narrowing does NOT drop the repair: a run narrowed to the ledger
    # is exactly the run that most needs it.
    narrowed = ar.resolve_registry("source", ["raw_pos.loyalty_point_transactions"])
    if len(narrowed) != 1 or not narrowed[0].get("rederive"):
        r.fail("--table narrowing keeps the re-derive",
               f"narrowed={[e['rel'] for e in narrowed]} "
               f"rederive={[bool(e.get('rederive')) for e in narrowed]}")
    else:
        r.ok("--table narrowing keeps the re-derive",
             f"{narrowed[0]['rel']} still carries "
             f"{narrowed[0]['rederive']['function']}")
    # …and the CONTROL: a relation that derives nothing carries no descriptor, so a
    # green above cannot be "every entry marks one".
    other = ar.resolve_registry("source", ["raw_pos.transactions"])
    if len(other) != 1 or other[0].get("rederive"):
        r.fail("the re-derive is specific to the derived-state relation",
               f"raw_pos.transactions came back with {other[0].get('rederive')!r}")
    else:
        r.ok("the re-derive is specific to the derived-state relation",
             "raw_pos.transactions carries no rederive descriptor")

    # ── 27. the re-derive has a MIRROR on the EDW side (t_228c84fa) ───────────
    #      §26 holds the source half together; a re-derive that only half of the
    #      system sees is worse than none — the EDW copy keeps `created_at`, so the
    #      ingest's watermark never re-reads a rewritten row and raw drifts into a
    #      mixture of generations. Measured on dev/106 2026-12-09: source
    #      pairwise-consistent, raw holding 1,939 of 1,969 shared rows with a
    #      different `balance_after`, `assert_loyalty_points_balance` FAIL 29, and 0
    #      after ONE `strategy='full'` reload. So the mirror must be: the retention
    #      DAG's last task (after the source verified clean), derived from the SAME
    #      registry, and a FULL reload — an incremental pass cannot see an in-place
    #      rewrite by construction.
    MIRROR_PATH = HERE.parent / "tools" / "refresh_rederived_relations.py"
    mirror_src = MIRROR_PATH.read_text() if MIRROR_PATH.exists() else ""
    dag_src = DAG_PATH.read_text() if DAG_PATH.exists() else ""
    problems = []
    if not mirror_src:
        problems.append(f"{MIRROR_PATH} does not exist")
    else:
        if "from apply_retention import SOURCE_REDERIVE" not in mirror_src:
            problems.append("the tool does not import apply_retention.SOURCE_REDERIVE, so "
                            "its scope can drift from the repair's")
        # The full read has to be asked for at the CALL SITE: the literal appears in
        # the module docstring too, so a substring match cannot see the kwarg leave.
        problems.extend(mirror_strategy_problems(mirror_src))
    if "refresh_rederived_relations.py" not in dag_src:
        problems.append("grocery_retention does not run the mirror tool")
    if "source_verify >> refresh" not in dag_src:
        problems.append("the mirror is not gated behind verify_source")
    if problems:
        r.fail("the re-derive is mirrored into the EDW", "; ".join(problems))
    else:
        r.ok("the re-derive is mirrored into the EDW",
             "grocery_retention: verify_source >> refresh_rederived, which runs "
             "tools/refresh_rederived_relations.py (SOURCE_REDERIVE, "
             "load_route(route, strategy='full') → ingest_table(strategy=…))")
    # …and that pin can FAIL. The mutation is the defect itself: the kwarg dropped from
    # the call site while the docstring keeps saying `strategy="full"` — the substring
    # version this replaced stayed green through it.
    if not mirror_src:
        r.fail("the strategy='full' pin has teeth", "no tool source to mutate")
    else:
        missed = mirror_strategy_controls(mirror_src)
        if missed:
            r.fail("the strategy='full' pin has teeth", "; ".join(missed))
        else:
            r.ok("the strategy='full' pin has teeth",
                 "2 AST mutations reported: load_route(route) with no strategy (its "
                 "docstring still says strategy=\"full\"), and load_route not forwarding "
                 "its strategy into ingest_table")
    # …and the tool REFUSES a relation the source prune does not re-derive, so it can
    # never be pointed at an unrelated table and truncate it. Behavioural, and it
    # touches no database: the refusal happens before any connection is opened.
    importlib_util_ok = True
    mirror_mod = None
    try:
        spec = importlib.util.spec_from_file_location("refresh_rederived_probe", MIRROR_PATH)
        if spec is None or spec.loader is None:
            importlib_util_ok = False
        else:
            mod = importlib.util.module_from_spec(spec)
            sys.modules["refresh_rederived_probe"] = mod
            spec.loader.exec_module(mod)
            mirror_mod = mod
            rc = mod.main(["--table", "raw_pos.transactions", "--dry-run"])
            if rc != 2:
                r.fail("the mirror refuses a relation nobody re-derived",
                       f"rc={rc} for raw_pos.transactions (expected 2)")
            else:
                r.ok("the mirror refuses a relation nobody re-derived",
                     "rc=2 for raw_pos.transactions before any connection; only "
                     "SOURCE_REDERIVE relations can be truncated by this tool")
    except SystemExit as exc:                      # pragma: no cover - defensive
        r.fail("the mirror refuses a relation nobody re-derived", f"exited {exc}")
    except Exception as exc:                       # pragma: no cover - defensive
        if importlib_util_ok:
            r.fail("the mirror refuses a relation nobody re-derived",
                   f"{type(exc).__name__}: {exc}")

    # ── 28. the mirror survives Airflow 3's blocked-DSN sentinel ────────────────
    #      Airflow 3 rewrites AIRFLOW__DATABASE__SQL_ALCHEMY_CONN to
    #      `airflow-db-not-allowed:///` in every task subprocess, and the SQLAlchemy in
    #      this image refuses that scheme — so importing `airflow` (which the tool does
    #      through grocery_ingest_api) raised ArgumentError before any work.
    #      Measured on dev/106 2026-12-13: refresh_rederived failed 2/2 at
    #      grocery_ingest_api.py:104 with every other task green.
    #      The pin is on the MECHANISM (the env rewrite), so it runs anywhere without
    #      airflow or a database; the import-level consequence is proven on the slot.
    saved = {k: os.environ.get(k) for k in
             ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW__CORE__SQL_ALCHEMY_CONN")}
    if not mirror_src:
        r.fail("the mirror survives the blocked metadata DSN", "no tool source")
    else:
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "airflow-db-not-allowed:///"
        os.environ.pop("AIRFLOW__CORE__SQL_ALCHEMY_CONN", None)
        try:
            spec2 = importlib.util.spec_from_file_location("refresh_rederived_sentinel", MIRROR_PATH)
            mod2 = importlib.util.module_from_spec(spec2)
            sys.modules["refresh_rederived_sentinel"] = mod2
            spec2.loader.exec_module(mod2)
            got = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "")
            if got.startswith("airflow-db-not-allowed:"):
                r.fail("the mirror survives the blocked metadata DSN",
                       f"import left {got!r} in place — importing airflow would raise "
                       "ArgumentError before the tool does any work")
            elif "127.0.0.1:1" not in got:
                r.fail("the mirror survives the blocked metadata DSN",
                       f"import rewrote the DSN to {got!r}, which is not a reachable "
                       "by-design-dead target")
            else:
                r.ok("the mirror survives the blocked metadata DSN",
                     "import rewrites the supervisor's sentinel to a parseable, "
                     "never-connecting DSN and leaves the metastore blocked")
        except Exception as exc:                   # noqa: BLE001
            r.fail("the mirror survives the blocked metadata DSN",
                   f"{type(exc).__name__}: {exc}")
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    # ── 29. the read order is TOPOLOGICAL, not a DFS pre-order (t_7182a9d9) ──────
    #      The mirror reads the re-derived relation and then the routes it references,
    #      parents LAST, so a parent's coverage end covers the child's read instant. The
    #      first version emitted on VISIT (a pre-order), and a pre-order is a topological
    #      order only where it happens to emit every child before the parent it
    #      references: with two paths into one route it read the parent BEFORE its child,
    #      re-opening the orphan class measured on dev/106 2026-12-09 08:11Z (one ledger
    #      row whose parent transaction had not been read since 06:01Z). Latent today,
    #      but not by shape — the subgraph reachable from pos_loyalty_point_transactions
    #      is 6 routes and 6 edges (a tree of six would have five) and already contains a
    #      diamond, pos_transactions -> hr_locations and pos_transactions -> hr_employees
    #      -> hr_locations, so pos_transactions has two parents. The two orders agree
    #      today only because the pre-order walks parents in sorted order and so emits
    #      hr_employees before hr_locations; the same walk in reverse-sorted order emits
    #      hr_locations first and violates that edge. The teeth check below reports the
    #      old pre-order's diamond (D before C) for the same reason.
    diamond = [("A", "B"), ("A", "C"), ("B", "D"), ("C", "D")]
    edges = registry_edges()
    real: list[str] = []
    if mirror_mod is None:
        r.fail("the read order is topological on a diamond",
               f"cannot import {MIRROR_PATH.name} to exercise read_order()")
        r.fail("the deployed graph reads parents last", "no read_order() to exercise")
        r.fail("the read-order pin has teeth", "no read_order() to exercise")
        r.fail("a cyclic registry is refused", "no read_order() to exercise")
    else:
        try:
            order = mirror_mod.read_order("A", diamond)
        except Exception as exc:                  # pragma: no cover - defensive
            order = []
            r.fail("the read order is topological on a diamond",
                   f"read_order('A') raised {type(exc).__name__}: {exc}")
        if order:
            problems = edge_order_problems(order, diamond)
            if sorted(order) != ["A", "B", "C", "D"]:
                problems.append(f"the fixture's four routes came back as {order}")
            elif order.index("C") > order.index("D"):
                problems.append(f"the parent D is read at {order.index('D')} and the "
                                f"child C at {order.index('C')} ({order})")
            if problems:
                r.fail("the read order is topological on a diamond", "; ".join(problems))
            else:
                r.ok("the read order is topological on a diamond",
                     "A -> B -> C -> D: C before the D it references (the old pre-order "
                     "emitted A -> B -> D -> C), every edge child-first")
        # …and the CURRENT graph: the six-route order the mirror actually runs is
        # unchanged, and not one of the 73 registry edges is violated.
        wanted = ["pos_loyalty_point_transactions", "pos_loyalty_members",
                  "pos_customers", "pos_transactions", "hr_employees", "hr_locations"]
        if len(edges) < 50:
            r.fail("the deployed graph reads parents last",
                   f"parsed only {len(edges)} edge(s) from REFERENCING_ROUTES, so this "
                   f"check would be vacuous — the registry could not be read")
        else:
            real = mirror_mod.read_order("pos_loyalty_point_transactions", edges)
            problems = edge_order_problems(real, edges)
            missing = [name for name in wanted if name not in real]
            if missing:
                problems.append(f"the order dropped {missing}")
            elif [real.index(name) for name in wanted] != sorted(
                    real.index(name) for name in wanted):
                problems.append(f"the six-route order changed: {real}")
            if problems:
                r.fail("the deployed graph reads parents last", "; ".join(problems))
            else:
                r.ok("the deployed graph reads parents last",
                     f"{' -> '.join(real)}: {len(edges)} registry edges, 0 violated, "
                     f"order unchanged")
        # …and the pin has TEETH: a checker that cannot fail is not a checker. The
        # pre-order the old walk emitted must be reported, and so must a deliberately
        # reversed copy of the order the tool just produced.
        teeth = []
        if not edge_order_problems(["A", "B", "D", "C"], diamond):
            teeth.append("the old pre-order on the diamond (A, B, D, C — D before C) is "
                         "not reported")
        if real and not edge_order_problems(list(reversed(real)), edges):
            teeth.append("a deliberately reversed copy of the current order is not "
                         "reported")
        if teeth:
            r.fail("the read-order pin has teeth", "; ".join(teeth))
        else:
            r.ok("the read-order pin has teeth",
                 "reported: the old pre-order's diamond (D before C) and a reversed copy "
                 "of the current order")
        # …and a CYCLE is refused rather than silently read as a subset: `remaining`
        # would never empty, and dropping routes quietly is the defect this tool exists
        # to avoid. REFERENCING_ROUTES wires DAG dependencies, so Airflow refuses a
        # cycle too — but the refusal has to be the tool's, not a shorter order.
        try:
            mirror_mod.read_order("A", [("A", "B"), ("B", "A")])
            r.fail("a cyclic registry is refused",
                   "read_order() returned an order for A -> B -> A")
        except RuntimeError as exc:
            r.ok("a cyclic registry is refused", f"RuntimeError: {exc}")
        except Exception as exc:                  # pragma: no cover - defensive
            r.fail("a cyclic registry is refused", f"{type(exc).__name__}: {exc}")

    # ── 30. the punch stream is HELD WITH its trading day (t_f87dd254) ───────
    #      verisim SEMA-35 ("a completed day with sales has a punch stream at
    #      all") went red above SEMA35_FLOOR on test/107: 13 punch-less trading
    #      days 2026-11-16…11-28 (1…2,257 surviving POS rows each) because the
    #      family (§3c) and chain (§3d) rules hold a slice of an OLD day while
    #      `timeclock.events` has no FK edge to `pos.transactions` and its days
    #      were cut as soon as the cutoff passed. The fix is a DAY-PEER guard
    #      declared on the held relation (`day_hold_with`). It has to be (a)
    #      declared on the punch relation only, (b) a same-business-day predicate
    #      in the DELETE and the guarded count, (c) ordered AFTER its partner,
    #      and (d) skipped with the partner when the partner is absent — a guard
    #      that names an absent table is the UndefinedTable class the absent rule
    #      exists for.
    held_day = {e["rel"]: e["day_hold_with"] for e in reg if e.get("day_hold_with")}
    want_hold = {"raw_timeclock.events": "raw_pos.transactions"}
    if held_day != want_hold:
        r.fail("the punch stream is held with its trading day",
               f"day_hold_with={held_day} — expected exactly {want_hold} (the "
               "punch-less band is the one relation the family rule cannot hold)")
    else:
        r.ok("the punch stream is held with its trading day",
             f"{list(want_hold)} day_hold_with={list(want_hold.values())}")
    # …the partner is a deletable date-mode registry relation, and the held
    # relation keeps its day grain (the coupling is per DAY, not per instant).
    hold_problems = []
    for held_rel, partner in held_day.items():
        if partner not in names:
            hold_problems.append(f"{held_rel}: partner {partner} is not a registry entry")
        elif by_rel[partner].get("mode") == "parent" or not by_rel[partner].get("date_col"):
            hold_problems.append(f"{held_rel}: partner {partner} carries no business date "
                                 f"(mode={by_rel[partner].get('mode')!r}, "
                                 f"date_col={by_rel[partner].get('date_col')!r})")
        if by_rel[held_rel].get("grain") != ar.GRAIN_DAY:
            hold_problems.append(f"{held_rel}: grain={by_rel[held_rel].get('grain')!r} "
                                 "— a day-peered relation must cut by the day")
    if hold_problems:
        r.fail("the day-hold partner is a dated registry relation", "; ".join(hold_problems))
    else:
        r.ok("the day-hold partner is a dated registry relation",
             "raw_pos.transactions: date mode, transaction_dt, day grain")
    # …the SQL: a same-day NOT EXISTS on the partner in the DELETE and in the
    # GUARDED count, and NOT in the unguarded plan count (the plan is "what is
    # older than the window"; the report carries the held remainder).
    tc_entry = by_rel["raw_timeclock.events"]
    guard = ar.day_hold_guard_sql(tc_entry, "t", graph)
    delete = ar.delete_sql(tc_entry, graph)
    guarded = ar.count_sql(tc_entry, guard=True, registry=graph)
    planned_sql = ar.count_sql(tc_entry, guard=False, registry=graph)
    sql_problems = []
    if "NOT EXISTS (SELECT 1 FROM raw_pos.transactions hp" not in guard:
        sql_problems.append(f"guard does not name the partner: {guard[:120]!r}")
    if f"AT TIME ZONE '{ar.BUSINESS_TIMEZONE}'" not in guard:
        sql_problems.append("guard does not compare the business day in the business zone")
    if "AT TIME ZONE" in guard and "::date" not in guard:
        sql_problems.append("guard does not compare a DATE")
    if guard not in delete:
        sql_problems.append("delete_sql does not carry the day-hold guard")
    if guard not in guarded:
        sql_problems.append("the guarded count (verify) does not carry the guard — "
                            "held punches would read as STILL THERE")
    if "NOT EXISTS" in planned_sql:
        sql_problems.append("the unguarded plan count carries the guard, so plan and "
                            "delete disagree about what is a candidate")
    if sql_problems:
        r.fail("the day-hold guard compares partner rows of the same business day",
               "; ".join(sql_problems))
    else:
        r.ok("the day-hold guard compares partner rows of the same business day",
             f"guard {len(guard)} chars on raw_timeclock.events, in delete_sql and the "
             f"guarded count, absent from the unguarded plan SQL")
    # …the SOURCE entry is name-mapped (`pos.transactions`, `timeclock.events`),
    # not left with the EDW schema.
    src_entry = src_reg.get(ar.to_source_name("raw_timeclock.events")) or {}
    src_guard = ar.day_hold_guard_sql(src_entry, "t", ar.resolve_registry("source"))
    src_problems = []
    if src_entry.get("day_hold_with") != ar.to_source_name("raw_pos.transactions"):
        src_problems.append(f"source timeclock.events day_hold_with="
                            f"{src_entry.get('day_hold_with')!r}, expected "
                            f"{ar.to_source_name('raw_pos.transactions')!r}")
    if "NOT EXISTS (SELECT 1 FROM pos.transactions hp" not in src_guard:
        src_problems.append(f"source guard: {src_guard[:120]!r}")
    if src_problems:
        r.fail("the source half carries the day-hold in source names",
               "; ".join(src_problems))
    else:
        r.ok("the source half carries the day-hold in source names",
             f"timeclock.events day_hold_with=pos.transactions, typed "
             f"(AT TIME ZONE '{ar.BUSINESS_TIMEZONE}', no text regex cast)")
    # …ORDER: the partner is deleted BEFORE the held relation, derived (not hand-
    # listed). Proven on the real raw graph, and on the SOURCE entries annotated
    # from the mapped edges, and with a control: the held entry FIRST in the input
    # list must STILL come out after the partner (a hand order would emit it first).
    src_annotated = []
    for e in ar.resolve_registry("source"):
        copy = dict(e)
        copy["blocking_children"] = []
        src_annotated.append(copy)
    src_by_rel = {e["rel"]: e for e in src_annotated}
    for child, fk, parent, pk in declared:
        src_parent = ar.to_source_name(parent)
        src_child = ar.to_source_name(child)
        if src_parent in src_by_rel and src_child in src_by_rel:
            src_by_rel[src_parent]["blocking_children"].append(
                {"rel": src_child, "fk_col": fk, "pk_col": pk})
    src_order = [e["rel"] for e in ar._annotate_and_order(src_annotated, "day-hold test")]
    raw_order = [e["rel"] for e in graph]
    tc_raw, tx_raw = "raw_timeclock.events", "raw_pos.transactions"
    tc_src, tx_src = ar.to_source_name(tc_raw), ar.to_source_name(tx_raw)
    order_problems = []
    if raw_order.index(tc_raw) < raw_order.index(tx_raw):
        order_problems.append(f"raw: {tc_raw} at {raw_order.index(tc_raw)} before "
                              f"{tx_raw} at {raw_order.index(tx_raw)}")
    if src_order.index(tc_src) < src_order.index(tx_src):
        order_problems.append(f"source: {tc_src} at {src_order.index(tc_src)} before "
                              f"{tx_src} at {src_order.index(tx_src)}")
    # the control: held entry FIRST in the input, and WITHOUT day_hold_with, the
    # order is the input order — so the assertion above is the dependency doing
    # the work, not luck in registry order.
    fake_tx = {"rel": "z_partner", "date_col": "d", "grain": "day",
               "blocking_children": []}
    fake_tc = {"rel": "a_held", "date_col": "d", "grain": "day",
               "day_hold_with": "z_partner", "blocking_children": []}
    with_key = [e["rel"] for e in ar._annotate_and_order(
        [dict(fake_tc), dict(fake_tx)], "control")]
    no_key_tc = dict(fake_tc)
    no_key_tc.pop("day_hold_with")
    without_key = [e["rel"] for e in ar._annotate_and_order(
        [no_key_tc, dict(fake_tx)], "control")]
    if with_key != ["z_partner", "a_held"]:
        order_problems.append(f"control with day_hold_with: {with_key} "
                              "(expected the partner to be emitted first)")
    if without_key != ["a_held", "z_partner"]:
        order_problems.append(f"control without the key: {without_key} (the input "
                              "order — the key is what moved it)")
    if order_problems:
        r.fail("the day-hold partner is deleted before the held relation",
               "; ".join(order_problems))
    else:
        r.ok("the day-hold partner is deleted before the held relation",
             f"raw {tx_raw}@{raw_order.index(tx_raw)} < {tc_raw}@"
             f"{raw_order.index(tc_raw)}; source {tx_src}@"
             f"{src_order.index(tx_src)} < {tc_src}@{src_order.index(tc_src)}; "
             "control emits the partner first only with the key")
    # …ABSENT: when the partner is not on the slot, the held relation is skipped
    # WITH it (its guard names the partner table) — skipping is the safe direction
    # and it is the same "every relation its SQL names is there" rule check 20 and
    # 22 pin for a child's own table and its parent-mode parent.
    present_no_tx = {e["rel"] for e in graph} - {"raw_pos.transactions"}
    kept_no_tx, skipped_no_tx = ar.without_absent(graph, present_no_tx)
    kept_names = {e["rel"] for e in kept_no_tx}
    if "raw_timeclock.events" in kept_names:
        r.fail("an absent day-hold partner skips the held relation",
               "raw_timeclock.events survived without raw_pos.transactions — its "
               "DELETE would name an absent table")
    elif "raw_pos.transactions" not in skipped_no_tx:
        r.fail("an absent day-hold partner skips the held relation",
               f"skipped={skipped_no_tx} does not name the partner")
    else:
        r.ok("an absent day-hold partner skips the held relation",
             f"raw_timeclock.events dropped with raw_pos.transactions (skipped="
             f"{skipped_no_tx})")
    # …and the guard itself is EMPTY when the graph cannot place the partner, the
    # same fail-open shape family_guard_sql uses (a scratch-suite entry, a
    # `--table` fixture without the partner in its list): a green check on a
    # guard that cannot see its partner would prove nothing.
    no_partner_graph = [e for e in graph if e["rel"] != "raw_pos.transactions"]
    if ar.day_hold_guard_sql(tc_entry, "t", no_partner_graph):
        r.fail("the day-hold guard is empty without its partner in the graph",
               "it still emitted SQL naming the absent partner")
    elif ar.day_hold_guard_sql({k: v for k, v in tc_entry.items()
                                if k != "day_hold_with"}, "t", graph):
        r.fail("the day-hold guard is empty without its partner in the graph",
               "an entry without day_hold_with still produced a guard")
    else:
        r.ok("the day-hold guard is empty without its partner in the graph",
             "both controls fall open (no partner in graph / no declaration)")

    # ── 30. the full reload holds a parent a surviving child names (t_2fa53569) ──
    #      The other writer that deletes from the raw layer is the ingest's `full`
    #      strategy (TRUNCATE + reload). On test/107 2026-12-31 the EDW retention
    #      held 3 fulfillment.orders parents its 120 short-ship children named, the
    #      source's narrower window had deleted them, and the 00:24 reload dropped
    #      them: both relationships tests (error) FAIL 120 and the pipeline prune
    #      then deleted the children and 30 credit memos. The seam is the reload.
    ingest_src = INGEST_PATH.read_text() if INGEST_PATH.exists() else ""
    problems = full_reload_hold_problems(ingest_src)
    if problems:
        r.fail("the full reload holds parents across its TRUNCATE",
               "; ".join(problems))
    else:
        r.ok("the full reload holds parents across its TRUNCATE",
             "hold_referenced_parents assigned to `hold` before the TRUNCATE; "
             "restore_held_parents after the page loop, guarded by `if hold:` and "
             "counted in `written`")
    missed = full_reload_hold_controls(ingest_src) if ingest_src else ["no ingest source"]
    if missed:
        r.fail("the full-reload hold wiring pin has teeth", "; ".join(missed))
    else:
        r.ok("the full-reload hold wiring pin has teeth",
             "hold-after-truncate, no-restore, unguarded-restore and uncounted-"
             "restore each reported")

    orders_edges = ar.full_reload_hold_edges("raw_fulfillment.orders")
    orders_children = sorted({e["child"] for e in orders_edges})
    expected_children = ["raw_fulfillment.items", "raw_inv.short_ship_events",
                         "raw_transport.load_items"]
    routes_for_hold = ingest_routes()
    full_parents = sorted({e["parent"] for e in ar.RAW_FK_EDGES
                           if routes_for_hold.get(e["parent"]) == "full"})
    expected_full_parents = ["raw_fulfillment.items", "raw_fulfillment.orders",
                             "raw_ordering.store_orders", "raw_pricing.weekly_ads",
                             "raw_transport.loads"]
    deriv = []
    if orders_children != expected_children:
        deriv.append(f"raw_fulfillment.orders holds children {orders_children}, "
                     f"expected {expected_children}")
    if full_parents != expected_full_parents:
        deriv.append(f"full-strategy parents changed: {full_parents} "
                     f"(expected {expected_full_parents}) — review the exposure")
    dupes = len(orders_edges) - len({(e["child"], e["fk_col"], e["parent_key"])
                                     for e in orders_edges})
    if dupes:
        deriv.append(f"{dupes} duplicate edge(s) in the hold list")
    if any(e["parent"] != "raw_fulfillment.orders" or e["child"] == e["parent"]
           for e in orders_edges):
        deriv.append("an edge for raw_fulfillment.orders names the wrong parent or "
                     "a self-edge")
    if ar.full_reload_hold_edges("raw_hr.locations"):
        deriv.append("a relation no RAW_FK_EDGES entry makes a parent returned edges")
    uncovered = [p for p in full_parents if not ar.full_reload_hold_edges(p)]
    if uncovered:
        deriv.append(f"full parents with an incoming edge but no hold: {uncovered}")
    if deriv:
        r.fail("the full-mirror hold derives its edges from RAW_FK_EDGES",
               "; ".join(deriv))
    else:
        r.ok("the full-mirror hold derives its edges from RAW_FK_EDGES",
             f"{len(full_parents)} full parents ({', '.join(full_parents)}); "
             f"raw_fulfillment.orders holds {', '.join(orders_children)}; a "
             f"non-parent relation holds nothing")

    # the two relationships tests this seam protects stay at ERROR severity — the
    # fix is the reload, not a test demotion. No `severity`/`config` override on the
    # relationship, and the project default is `error`.
    sev_problems = []
    try:
        import yaml
        project = yaml.safe_load((STAGING_DIR.parents[1] / "dbt_project.yml").read_text())
        staging = yaml.safe_load((STAGING_DIR / "staging.yml").read_text())
    except Exception as exc:                           # noqa: BLE001 - diagnostic
        project, staging = None, None
        sev_problems.append(f"could not read the dbt YAML: {type(exc).__name__}: {exc}")
    if project is not None and staging is not None:
        default_sev = (project.get("tests") or {}).get("+severity")
        if default_sev != "error":
            sev_problems.append(f"dbt_project tests +severity is {default_sev!r}, "
                                f"not 'error'")
        model = next((m for m in staging.get("models") or []
                      if m.get("name") == "stg_inv_short_ship_events"), None)
        if model is None:
            sev_problems.append("staging.yml has no stg_inv_short_ship_events model")
        else:
            cols = {c.get("name"): c for c in model.get("columns") or []}
            found = []
            for col in ("fulfillment_id", "fulfillment_item_id"):
                specs = ((cols.get(col) or {}).get("data_tests")
                         or (cols.get(col) or {}).get("tests") or [])
                for spec in specs:
                    if isinstance(spec, dict) and "relationships" in spec:
                        found.append(col)
                        sev = spec.get("severity")
                        cfg = spec.get("config") if isinstance(spec.get("config"), dict) else {}
                        if sev is not None and sev != "error":
                            sev_problems.append(f"{col} relationships severity={sev!r}")
                        if cfg.get("severity") is not None and cfg["severity"] != "error":
                            sev_problems.append(f"{col} relationships config "
                                                f"severity={cfg['severity']!r}")
            if found != ["fulfillment_id", "fulfillment_item_id"]:
                sev_problems.append("expected a relationships test on both "
                                    f"short-ship parents, found {found}")
    if sev_problems:
        r.fail("the short-ship relationships tests stay at error severity",
               "; ".join(sev_problems))
    else:
        r.ok("the short-ship relationships tests stay at error severity",
             "project default +severity: error; both relationship tests carry no "
             "override")

    print()
    if r.failures:
        print(f"FAILED ({len(r.failures)} of {r.checks} checks):")
        for f in r.failures:
            print(f"  - {f}")
        return 1
    print(f"All {r.checks} retention-registry checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
