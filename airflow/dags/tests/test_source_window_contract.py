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
