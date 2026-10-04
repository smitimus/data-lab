#!/usr/bin/env python3
"""
Backfill-through-the-umbrella tests (t_0149de31)
=================================================
Run INSIDE an airflow container that has the dags dir (airflow-dag-processor —
that is the container that renders a DAG's templated fields):

    docker exec airflow-dag-processor python /opt/airflow/dags/tests/test_backfill_conf.py

No pytest required — plain asserts, exit code 0 = pass, matching the other
suites in this directory.

What the bug was, and why each case below is load-bearing
---------------------------------------------------------
`grocery_complete_pipeline` triggers `grocery_ingest_api` with
`TriggerDagRunOperator` and passed NO conf, so the child's documented
`{start_dt, end_dt}` window could only be set by hand-triggering the child DAG.
Triggering the umbrella with a conf ran the whole pipeline and silently dropped
the window.

The fix forwards it. A forwarded `conf` is a TEMPLATE FIELD, and that is where
this could have gone badly wrong in a way that only shows up on the 6-hourly
cadence:

  1. The scheduled path must be unchanged. `TriggerDagRunOperator.execute` does
     `if self.conf and isinstance(self.conf, str): self.conf = json.loads(...)`,
     so the no-window case must render to something FALSY (`{}`). Any truthy
     unparseable value raises ValueError and every scheduled run fails; a
     `None` value would also silently change what the child receives.

  2. The naive dict-of-templates is the trap, and it is measured, not assumed.
     Jinja `none` inside a dict-valued template field stringifies to the
     LITERAL `'None'`. A scheduled run's conf has no `start_dt`, so
     `{"start_dt": "{{ dag_run.conf.get('start_dt') }}"}` yields
     `start_dt="None"` — truthy — and `ingest_table` would take the param-window
     branch and fail `_parse_window("None")` on all 11 incremental tables,
     breaking the cadence this DAG exists to run. Native rendering
     (`render_template_as_native_obj`) does NOT save it; it also produced
     `str 'None'`. Case 4 pins this so the shape cannot be "simplified" back.

  3. StrictUndefined. This DAG's Jinja env is StrictUndefined, so attribute
     access (`dag_run.conf.start_dt`) RAISES on a run whose conf lacks the key,
     i.e. on every scheduled run. The keys must be read with `.get()`.

  4. Real scheduled runs store `conf = {}` (measured on test CT107: 50 scheduled
     runs, `{}`; never NULL), and the umbrella's own `max_active_runs=1` means a
     run cannot be silently dropped for contention — the backfill waits.

  5. End to end through `execute()`'s own json.loads path, not just the
     renderer: the value the CHILD would receive is asserted, so a change in
     how the operator normalises conf is caught here.

Cases
-----
  1. The umbrella's ingest task carries a conf template at all.
  2. A scheduled run (conf absent / empty / unrelated keys) renders `{}` — a
     no-op that leaves the 6-hourly path byte-identical to before the fix.
  3. A full two-bound window renders exactly those bounds (what the child reads
     via `params_conf.get("start_dt"/"end_dt")`).
  4. The naive dict-template shape really does produce `'None'`, and the shipped
     template produces no `'None'` anywhere — the regression guard for 2.
  5. Both bounds or neither: a half-specified window is a visible no-op, not a
     silently-wrong window, because the child only acts on the pair.
  6. The DAG declares `start_dt`/`end_dt` as params, so the trigger input is
     documented and validated rather than an undocumented conf key.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path: str, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


class _StubDagRun:
    """The one attribute the template reads. `run_id`/`logical_date` are here
    only so a real TriggerDagRunOperator could be driven in principle."""

    def __init__(self, conf):
        self.conf = conf
        self.run_id = "stub_run"
        self.logical_date = None


def _render(template: str, conf):
    """Render `template` as the ingest task's `conf` field would be, through
    the real operator, and return what `execute()` would hand the child."""
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

    op = TriggerDagRunOperator(
        task_id="ingest",
        trigger_dag_id="grocery_ingest_api",
        conf=template,
    )
    op.render_template_fields({"dag_run": _StubDagRun(conf), "dag": None, "task": None})
    rendered = op.conf
    # Mirrors TriggerDagRunOperator.execute exactly.
    if rendered and isinstance(rendered, str):
        rendered = json.loads(rendered)
    return rendered


# ---------------------------------------------------------------------------
# Load the DAG under test
# ---------------------------------------------------------------------------
# Inside main(), never at import time. A DAG defined at module scope is
# REGISTERED in the DagBag the moment this file is imported, and Airflow's DagBag
# walks `dags/` recursively — so a module-level DAG here makes
# `grocery_ingest_api`'s own fileloc point at a TEST file instead of the DAG
# (observed live on CT107: `grocery_ingest_api` filed under
# `dags/tests/test_verify_raw_vs_source.py`). test_pipeline_alerts.py keeps its
# loads inside its test functions for the same reason; this file follows it.
FULL = {"start_dt": "2026-09-01T00:00:00-04:00",
        "end_dt": "2026-09-07T23:59:59-04:00"}


def run_cases() -> None:
    mod = load(f"{DAGS_DIR}/grocery_complete_pipeline.py", "grocery_complete_pipeline")
    dag = mod.dag
    TEMPLATE = getattr(mod, "BACKFILL_CONF_TEMPLATE", None)
    INGEST = dag.get_task("ingest")

    # --- 1. the umbrella's ingest task forwards SOMETHING --------------------
    check("1 ingest task has a conf template",
          isinstance(INGEST.conf, str) and "start_dt" in (INGEST.conf or ""),
          f"conf={INGEST.conf!r}")
    check("1 BACKFILL_CONF_TEMPLATE is defined",
          isinstance(TEMPLATE, str) and TEMPLATE != "")

    # --- 2. the scheduled path is a no-op ------------------------------------
    # conf=None and conf={} are the two shapes a run without a window can have;
    # both were observed in the metadata db (scheduled runs store `{}`).
    for label, run_conf in (("None", None), ("{}", {}),
                            ("unrelated keys", {"foo": 1, "note": "x"})):
        try:
            got = _render(TEMPLATE, run_conf)
            ok = got == {} and not got  # falsy: execute() skips json.loads
            check(f"2 scheduled run (conf={label}) -> {{}}", ok, f"got {got!r}")
        except Exception as exc:  # noqa: BLE001
            check(f"2 scheduled run (conf={label}) -> {{}}", False,
                  f"RAISED {type(exc).__name__}: {exc}")

    # --- 3. a full window reaches the child verbatim -------------------------
    try:
        got = _render(TEMPLATE, FULL)
        check("3 full window forwarded verbatim", got == FULL, f"got {got!r}")
        check("3 child would take its param-window branch",
              bool(got and got.get("start_dt") and got.get("end_dt")),
              "mirrors ingest_table's `if params_conf.get(start_dt) and ...get(end_dt)`")
    except Exception as exc:  # noqa: BLE001
        check("3 full window forwarded verbatim", False,
              f"RAISED {type(exc).__name__}: {exc}")

    # --- 4. regression: the naive dict-template really is broken -------------
    # Two shapes of "no window", and the naive one breaks on BOTH — differently,
    # which is why the fix is not a matter of picking the right guard:
    #   conf={}  (the real scheduled shape, measured on CT107) -> the literal
    #            string 'None', which is TRUTHY. Silent: the child takes its
    #            param-window branch and dies in _parse_window("None").
    #   conf=None -> StrictUndefined raises on `None.get`. Loud, but it takes
    #                the 6-hourly cadence down with it.
    NAIVE = ('{"start_dt": "{{ dag_run.conf.get(\'start_dt\') }}", '
             '"end_dt": "{{ dag_run.conf.get(\'end_dt\') }}"}')
    try:
        naive = _render(NAIVE, {})
        check("4 naive dict-template yields truthy 'None' (the trap)", True,
              f"measured {naive!r}")
        check("4 naive dict-template would break the cadence on a scheduled run",
              bool(naive), f"child receives {naive!r} instead of no window")
    except Exception as exc:  # noqa: BLE001
        check("4 naive dict-template yields truthy 'None' (the trap)", False,
              f"RAISED {type(exc).__name__}: {exc}")

    try:
        _render(NAIVE, None)
        check("4 naive dict-template also breaks on conf=None", False,
              "expected StrictUndefined to raise")
    except Exception as exc:  # noqa: BLE001
        check("4 naive dict-template also breaks on conf=None", True,
              f"RAISED {type(exc).__name__} (loud, still fatal to the cadence)")

    for label, run_conf in (("None", None), ("{}", {})):
        try:
            got = _render(TEMPLATE, run_conf)
            check(f"4 shipped template emits no 'None' string (conf={label})",
                  "None" not in json.dumps(got), f"got {got!r}")
        except Exception as exc:  # noqa: BLE001
            check(f"4 shipped template emits no 'None' string (conf={label})",
                  False, f"RAISED {type(exc).__name__}: {exc}")

    # --- 5. both bounds or neither -------------------------------------------
    for label, run_conf in (("start only", {"start_dt": FULL["start_dt"]}),
                            ("end only", {"end_dt": FULL["end_dt"]}),
                            ("empty strings", {"start_dt": "", "end_dt": ""}),
                            ("explicit nulls", {"start_dt": None, "end_dt": None})):
        try:
            got = _render(TEMPLATE, run_conf)
            check(f"5 half-specified window ({label}) -> no-op {{}}", got == {},
                  f"got {got!r}")
        except Exception as exc:  # noqa: BLE001
            check(f"5 half-specified window ({label}) -> no-op {{}}", False,
                  f"RAISED {type(exc).__name__}: {exc}")

    # --- 6. the trigger input is declared on the DAG -------------------------
    dag_params = dict(getattr(dag, "params", {}) or {})
    check("6 umbrella declares start_dt/end_dt params",
          "start_dt" in dag_params and "end_dt" in dag_params,
          f"params={sorted(dag_params)}")
    check("6 params default to None (scheduled path unaffected)",
          dag_params.get("start_dt") is None and dag_params.get("end_dt") is None,
          f"{dag_params}")

    # --- 7. the dbt child is untouched --------------------------------------
    # The window belongs to the ingest only. grocery_dbt takes no conf, and
    # forwarding one would be a silent behaviour change to a DAG that is also
    # triggered on its own by hand.
    check("7 transform (grocery_dbt) still receives no conf",
          dag.get_task("transform").conf is None,
          f"conf={dag.get_task('transform').conf!r}")


def main() -> int:
    run_cases()
    print()
    print(f"{len(PASS)} passed, {len(FAIL)} failed")
    for name in FAIL:
        print("  FAILED:", name)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())