#!/usr/bin/env python3
"""
The raw reconciliation between the load and the transform (t_60bb7df9)
=======================================================================
    docker exec airflow-worker python /opt/airflow/dags/tests/test_pipeline_prune_before_dbt.py

No pytest required — plain asserts, exit code 0 = pass, no database needed.

WHY THIS EXISTS
---------------
`grocery_complete_pipeline` is the only scheduled path from the source to the
marts. It loads raw, and then transforms it — and the load is what CREATES a
class of stale child row, because half of the raw layer is `full` (truncate and
reload) and half is `incremental` (never truncated): when the source drops a
business day, a full parent table loses it on the next reload while the
incremental children keep their copies. Measured on test/107 2026-11-16:

  * `raw_fulfillment.items` was reloaded from a source whose retention had
    already deleted 2026-10-15, while `raw_inv.short_ship_events` kept its
    copies: 82 rows naming an item that existed nowhere (0 of 82 at source),
  * plus 3 `raw_inv.receipts` naming a dropped `raw_transport.loads` row,
  * and the staging `relationships` test failed on all 82 — correctly.

The repair is `apply_retention.py --prune-orphans --apply`, the same code path
and the same edge list the nightly `grocery_retention` DAG uses. It must sit
BETWEEN the two child DAGs: the nightly prune runs at 05:00Z, *before* the
06:00Z ingest that creates these rows, so it can never see them, and staging is
a view over raw, so a dbt `relationships` test can only be true on a raw layer
whose parents are present.

The properties pinned here, and what each one prevents:

  1. There IS a reconcile task, and it runs the retention tool in *apply* mode
     with `--prune-orphans` — not a dry run, not a second hand-written delete.
  2. It runs AFTER the ingest and BEFORE the transform. Removing it, or wiring
     `transform` straight off `ingest` again, is the regression this file exists
     for: the pipeline would go back to transforming a raw layer it knows is
     inconsistent, and the only detector would be a red dbt test on rows nobody
     can fix from the test side.
  3. Its trigger rule stays `all_success`. A failed or degraded load leaves a
     PARTIAL raw layer; pruning over that would delete children whose parents
     were simply not loaded, and an incremental child deleted that way is never
     re-landed. A skipped repair is the safe state. A sensor in front
     (`wait_for_loads_at_rest`) holds it while any OTHER ingest run is running or
     queued, because a run queued behind this pipeline's own ingest starts within
     seconds and a table between TRUNCATE and INSERT has no parents at all.
  4. The tool path, the mode and the audit run-id match the retention DAG's own
     prune — one code path, one edge list, one audit table.
  5. The edge this card is about is the one the tool declares (`RAW_FK_EDGES`)
     AND the one dbt asserts (`staging.yml` `relationships`), and it is not in
     `EDGES_WITHOUT_DBT_TEST`. If either side loses the edge, the repair stops
     repairing what the transform checks, silently.

Everything runs from `main()` under an `if __name__ == "__main__"` guard: the
DagBag imports every .py under the dags folder, so module-level test code would
run on every parse (and would register this file as a DAG).
"""
from __future__ import annotations

import ast
import importlib.util
import inspect
import os
import re
import sys
from pathlib import Path

DAGS_DIR = Path(os.environ.get("DAGS_DIR", "/opt/airflow/dags"))
PIPELINE_PATH = DAGS_DIR / "grocery_complete_pipeline.py"
RETENTION_PATH = DAGS_DIR / "grocery_retention.py"
TOOL_PATH = DAGS_DIR / "tools" / "apply_retention.py"
STAGING_YML = DAGS_DIR.parent / "dbt" / "grocery" / "models" / "staging" / "staging.yml"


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


def load(path: Path, module_name: str):
    """Import a module by path, Airflow included (this runs in the worker)."""
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:      # pragma: no cover
        raise SystemExit(f"cannot load {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    r = Result()
    pipeline = load(PIPELINE_PATH, "gcp_prune_guard")
    retention = load(RETENTION_PATH, "grocery_retention_prune_guard")
    dag = pipeline.dag
    tasks = {t.task_id: t for t in dag.tasks}

    # ------------------------------------------------------------------ 1 ──
    task = tasks.get("prune_orphans")
    if task is None:
        r.fail("the pipeline has a raw reconcile step",
               f"no `prune_orphans` task in {sorted(tasks)}")
        print()
        print(f"FAILED ({len(r.failures)} of {r.checks} checks)")
        return 1
    cmd = getattr(task, "bash_command", "") or ""
    r.ok("the pipeline has a raw reconcile step", type(task).__name__)
    runs_tool = "apply_retention.py" in cmd
    applies = "--prune-orphans" in cmd and "--apply" in cmd
    dry_only = "--dry-run" in cmd
    if not runs_tool:
        r.fail("it runs the retention tool", f"bash_command={cmd!r}")
    elif not applies or dry_only:
        r.fail("it runs the retention tool in prune-apply mode",
               f"bash_command={cmd!r}")
    else:
        r.ok("it runs the retention tool in prune-apply mode",
             "apply_retention.py --prune-orphans --apply")
    if "--max-rows" in cmd:
        r.fail("the tool's --max-rows refusal is left at its default",
               f"bash_command={cmd!r} overrides it")
    else:
        r.ok("the tool's --max-rows refusal is left at its default",
             "a load defect over the cap still REFUSES instead of deleting")

    # ------------------------------------------------------------------ 2 ──
    up = set(task.upstream_task_ids)
    down = set(task.downstream_task_ids)
    gate = tasks.get("wait_for_loads_at_rest")
    if up != {"wait_for_loads_at_rest"}:
        r.fail("the reconcile runs AFTER the load", f"upstream={sorted(up)}")
    else:
        r.ok("the reconcile runs AFTER the load", "upstream={wait_for_loads_at_rest}")
    if down != {"transform"}:
        r.fail("the transform runs AFTER the reconcile", f"downstream={sorted(down)}")
    else:
        r.ok("the transform runs AFTER the reconcile", "downstream={transform}")
    transform_up = set(tasks["transform"].upstream_task_ids)
    if transform_up != {"prune_orphans"}:
        r.fail("nothing reaches dbt without passing the reconcile",
               f"transform upstream={sorted(transform_up)}")
    else:
        r.ok("nothing reaches dbt without passing the reconcile",
             "transform upstream={prune_orphans}")

    # ...and the repair waits for any OTHER ingest run to stop writing raw.
    if gate is None:
        r.fail("a concurrent ingest run holds the repair back",
               f"no `wait_for_loads_at_rest` task in {sorted(tasks)}")
    else:
        if set(gate.upstream_task_ids) != {"ingest"}:
            r.fail("the load gate sits between load and repair",
                   f"gate upstream={sorted(gate.upstream_task_ids)}")
        else:
            r.ok("the load gate sits between load and repair", "upstream={ingest}")
        src = inspect.getsource(pipeline.no_ingest_in_flight)
        gated = ("grocery_ingest_api" in src and "loads_in_flight_now" in src)
        if not gated:
            r.fail("the gate asks the metadata db about the INGEST dag",
                   "no_ingest_in_flight does not name grocery_ingest_api / "
                   "loads_in_flight_now")
        else:
            r.ok("the gate asks the metadata db about the INGEST dag",
                 "loads_in_flight_now(('grocery_ingest_api',))")
        # Read the CALL's argument, not the source text: the docstring explains
        # why this DAG is excluded, so a substring test would fail on the prose.
        try:
            tree = ast.parse(src)
            call = next(n for n in ast.walk(tree) if isinstance(n, ast.Call)
                        and isinstance(n.func, ast.Name)
                        and n.func.id == "loads_in_flight_now")
            dag_ids = [e.value for e in getattr(call.args[0], "elts", [])]
        except (StopIteration, IndexError, AttributeError, SyntaxError):
            dag_ids = None
        if dag_ids != ["grocery_ingest_api"]:
            r.fail("the gate does not wait on its own run",
                   f"loads_in_flight_now({dag_ids!r}) — naming "
                   "grocery_complete_pipeline makes it wait for itself until the "
                   "timeout")
        else:
            r.ok("the gate does not wait on its own run",
                 "this DAG's own run is excluded by construction")
        mode = str(getattr(gate, "mode", "")).lower()
        if "reschedule" not in mode:
            r.fail("the gate frees the worker slot while it waits",
                   f"mode={mode!r}")
        else:
            r.ok("the gate frees the worker slot while it waits",
                 f"mode={mode!r}")

    # ------------------------------------------------------------------ 3 ──
    rule = str(getattr(task, "trigger_rule", "")).lower()
    if "all_success" not in rule:
        r.fail("a failed load SKIPS the reconcile", f"trigger_rule={rule!r}")
    else:
        r.ok("a failed load SKIPS the reconcile", f"trigger_rule={rule!r}")

    # ------------------------------------------------------------------ 4 ──
    # One code path: the nightly prune and the pipeline prune must be the SAME
    # tool in the SAME mode, or the edge list can drift between two schedules.
    nightly = retention.PRUNE
    for label, text in (("nightly", nightly), ("pipeline", cmd)):
        missing = [token for token in ("apply_retention.py", "--prune-orphans",
                                       "--apply", "--run-id")
                   if token not in text]
        if missing:
            r.fail(f"the {label} prune passes the same tokens as the other",
                   f"missing {missing}: {text!r}")
        else:
            r.ok(f"the {label} prune passes the audit + mode tokens",
                 "--prune-orphans --apply --run-id")
    r.ok("both prunes write the same audit table",
         "window_days = 0" if "window_days = 0" in TOOL_PATH.read_text() else "")
    if "window_days = 0" not in TOOL_PATH.read_text():
        r.fail("both prunes write the same audit table",
               "apply_retention.py no longer marks prunes with window_days = 0")

    # ------------------------------------------------------------------ 5 ──
    ar = load(TOOL_PATH, "apply_retention_prune_guard")
    edge = next((e for e in ar.RAW_FK_EDGES
                 if e["child"] == "raw_inv.short_ship_events"
                 and e["fk_col"] == "fulfillment_item_id"), None)
    if edge is None:
        r.fail("the repaired edge is the one this card measured",
               "raw_inv.short_ship_events.fulfillment_item_id is not declared")
    elif (edge["parent"], edge["parent_key"]) != ("raw_fulfillment.items", "item_id"):
        r.fail("the repaired edge is the one this card measured",
               f"declared as {edge['parent']}.{edge['parent_key']}")
    elif ("raw_inv.short_ship_events", "raw_fulfillment.items") in ar.EDGES_WITHOUT_DBT_TEST:
        r.fail("the repaired edge is one dbt asserts",
               "the edge is exempted in EDGES_WITHOUT_DBT_TEST")
    else:
        r.ok("the repaired edge is the one this card measured",
             "short_ship_events.fulfillment_item_id -> items.item_id, dbt-tested")

    # ...and dbt really asserts it, in the block for that column.
    yml = STAGING_YML.read_text() if STAGING_YML.exists() else ""
    block = ""
    if "name: fulfillment_item_id" in yml:
        block = yml.split("name: fulfillment_item_id", 1)[1]
        block = re.split(r"\n\s*- name: ", block, maxsplit=1)[0]
    dbt_edge = bool(re.search(r"relationships:\s*to:\s*ref\('stg_fulfillment_items'\)"
                              r"\s*field:\s*item_id", block))
    if not dbt_edge:
        r.fail("dbt asserts the same edge the prune repairs",
               f"no relationships test to stg_fulfillment_items in {STAGING_YML}")
    else:
        r.ok("dbt asserts the same edge the prune repairs",
             "staging.yml: fulfillment_item_id -> stg_fulfillment_items.item_id")

    print()
    if r.failures:
        print(f"FAILED ({len(r.failures)} of {r.checks} checks):")
        for f in r.failures:
            print(f"  - {f}")
        return 1
    print(f"All {r.checks} pipeline-prune checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
