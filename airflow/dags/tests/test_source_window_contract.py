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

import importlib.util
import sys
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

    print("the DAG stays read-only on the source")
    if DAG_PATH.exists():
        dag_src = DAG_PATH.read_text()
        r.expect("--target source --dry-run" in dag_src,
                 "report_source_window runs the source half dry")
        r.expect("--target source --apply" not in dag_src,
                 "no scheduled source delete",
                 "enabling the schedule is an operational decision, not a default")
    else:
        r.fail("the DAG exists", f"{DAG_PATH} not found")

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
    r.expect("NOT EXISTS" not in tool.delete_sql(edw_entry),
             "an EDW entry carries no parent guard",
             "raw tables have no foreign keys")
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
