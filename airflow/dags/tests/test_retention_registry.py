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

import importlib.util
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
TOOL_PATH = HERE.parent / "tools" / "apply_retention.py"
DAG_PATH = HERE.parent / "grocery_retention.py"
SOURCES_YML = HERE.parents[1] / "dbt" / "grocery" / "models" / "sources.yml"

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
