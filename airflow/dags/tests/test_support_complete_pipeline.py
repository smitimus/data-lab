#!/usr/bin/env python3
"""
test_support_complete_pipeline.py — the support umbrella's shape (t_f0d87e47)
============================================================================

`support_complete_pipeline` is the only trigger path for the `schedule=None`
support pair and the DAG that makes `mart_support_*` refresh on a schedule. Its
contract is four facts that no green run states on its own:

  1. **Schedule.** `0 4 * * *` (daily 04:00 UTC) — not the grocery chain's
     six-hourly tick, and not `None` (a `schedule=None` umbrella would be the
     missing half again). `e2e-testing/test-armed-dags.sh` derives
     `ARM_NO_SCHEDULE_DAGS` from the DAG sources in both directions, so a flip
     on this DAG OR on either child turns that guard red.
  2. **One writer.** `max_active_runs=1` and `catchup=False`: the ingest truncates
     every `full` table before reloading it (t_657cebc3).
  3. **The chain.** readiness sensor → `ingest` (`support_ingest_api`,
     wait_for_completion) → `transform` (`support_dbt`, wait_for_completion) →
     `seed_support_dashboard` (BashOperator running
     `create_support_ops_dashboard.py --superset-url http://superset:8088
     --require-dashboard`), with the readiness sensor calling
     `verisim_support_readiness.is_ready` itself.
  4. **The children stay unscheduled.** Both children are `schedule=None` in
     their own sources — if either gains a schedule they double-run.
  5. **The second seed runs after the transform (t_e6470d88).** `superset-setup`
     is a one-shot that runs at stack start, before this chain's first run, so a
     fresh slot's support dashboard DEFERred and nothing re-seeded it. The seed
     task is the chain's last task and passes `--require-dashboard`, so a DEFER
     there fails the task instead of exiting 0.

It also re-cases the forwarded backfill window (`BACKFILL_CONF_TEMPLATE`): the
same template shape as `grocery_complete_pipeline`'s, with the same trap
(rendering `{"start_dt": "None"}` on a scheduled run). The reasoning and
measurements live in `test_backfill_conf.py`; cases 5-7 here check THIS DAG's
copy of it.

Worker tier (run_all.py): imports the DAG under real Airflow.

    docker exec airflow-worker python /opt/airflow/dags/tests/test_support_complete_pipeline.py
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import sys

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []

FULL = {"start_dt": "2026-12-01T00:00:00-05:00",
        "end_dt": "2026-12-07T23:59:59-05:00"}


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
    def __init__(self, conf):
        self.conf = conf
        self.run_id = "stub_run"
        self.logical_date = None


def _render(template: str, conf):
    """Render the conf template the way the ingest task does (see test_backfill_conf)."""
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

    op = TriggerDagRunOperator(
        task_id="ingest",
        trigger_dag_id="support_ingest_api",
        conf=template,
    )
    op.render_template_fields({"dag_run": _StubDagRun(conf), "dag": None, "task": None})
    rendered = op.conf
    if rendered and isinstance(rendered, str):
        rendered = json.loads(rendered)
    return rendered


def run_cases() -> None:
    mod = load(f"{DAGS_DIR}/support_complete_pipeline.py", "support_complete_pipeline")
    dag = mod.dag

    # --- 1. schedule and single-writer --------------------------------------
    check("1a dag_id is support_complete_pipeline",
          dag.dag_id == "support_complete_pipeline", dag.dag_id)
    check("1b schedule is the daily 04:00 UTC cron",
          str(getattr(dag, "schedule", None)) == "0 4 * * *",
          repr(getattr(dag, "schedule", None)))
    check("1c catchup=False and max_active_runs=1",
          dag.catchup is False and dag.max_active_runs == 1,
          f"catchup={dag.catchup} max_active_runs={dag.max_active_runs}")
    check("1d default retries=0 (children own their retries)",
          (dag.default_args or {}).get("retries") == 0,
          str((dag.default_args or {}).get("retries")))
    try:
        import pipeline_alerts
        cbs = dag.on_failure_callback
        cbs = cbs if isinstance(cbs, list) else [cbs]
        check("1e alerts on failure through build_dag",
              any(c is pipeline_alerts.alert_on_failure for c in cbs), "")
    except Exception as exc:  # noqa: BLE001
        check("1e alerts on failure through build_dag", False,
              f"RAISED {type(exc).__name__}: {exc}")

    # --- 2. the chain --------------------------------------------------------
    ids = sorted(dag.task_ids)
    check("2a exactly four tasks: readiness sensor, ingest, transform, seed",
          ids == ["ingest", "seed_support_dashboard", "transform",
                  "wait_for_verisim_support_readiness"], str(ids))

    sensor = dag.get_task("wait_for_verisim_support_readiness")
    import verisim_support_readiness as vsr
    check("2b the sensor's callable IS verisim_support_readiness.is_ready",
          getattr(sensor, "python_callable", None) is vsr.is_ready,
          repr(getattr(sensor, "python_callable", None)))
    check("2c the sensor reschedules (no worker slot held while waiting)",
          getattr(sensor, "mode", None) == "reschedule", repr(getattr(sensor, "mode", None)))
    # `timeout` is a `timedelta` on the operator object but the serialized form
    # (and some Airflow versions) hands back plain seconds — accept both.
    _timeout = sensor.timeout
    _timeout_s = (_timeout.total_seconds() if hasattr(_timeout, "total_seconds")
                  else float(_timeout))
    check("2d the sensor's poke interval and timeout come from the gate module",
          sensor.poke_interval == vsr.POKE_INTERVAL_S
          and int(_timeout_s) == vsr.READINESS_TIMEOUT_MIN * 60,
          f"poke={sensor.poke_interval} timeout={_timeout!r}")

    ingest = dag.get_task("ingest")
    check("2e ingest triggers support_ingest_api with wait_for_completion",
          ingest.trigger_dag_id == "support_ingest_api"
          and ingest.wait_for_completion is True,
          f"{getattr(ingest, 'trigger_dag_id', None)} wfc={getattr(ingest, 'wait_for_completion', None)}")

    transform = dag.get_task("transform")
    check("2f transform triggers support_dbt with wait_for_completion",
          transform.trigger_dag_id == "support_dbt"
          and transform.wait_for_completion is True,
          f"{getattr(transform, 'trigger_dag_id', None)} wfc={getattr(transform, 'wait_for_completion', None)}")
    check("2g transform receives no conf (the window belongs to the ingest)",
          getattr(transform, "conf", None) is None,
          repr(getattr(transform, "conf", None)))

    check("2h arrows: readiness >> ingest >> transform >> seed",
          sensor.downstream_task_ids == {"ingest"}
          and ingest.downstream_task_ids == {"transform"}
          and transform.downstream_task_ids == {"seed_support_dashboard"}
          and dag.get_task("seed_support_dashboard").downstream_task_ids == set(),
          f"{sensor.downstream_task_ids} / {ingest.downstream_task_ids} / "
          f"{transform.downstream_task_ids}")

    # --- 2i/2j: the second seed (t_e6470d88) --------------------------------
    from airflow.operators.bash import BashOperator
    seed = dag.get_task("seed_support_dashboard")
    check("2i seed is a BashOperator over the mounted support seed script",
          isinstance(seed, BashOperator)
          and "python3 /opt/airflow/superset/create_support_ops_dashboard.py"
          in seed.bash_command
          and "--superset-url http://superset:8088" in seed.bash_command,
          getattr(seed, "bash_command", None))
    check("2j seed requires a provisioned dashboard (a DEFER there fails the task)",
          "--require-dashboard" in seed.bash_command
          and seed.retries >= 1,
          f"retries={seed.retries}")
    check("2k seed only runs after a successful transform (all_success default)",
          "all_success" in str(seed.trigger_rule).lower(),
          str(seed.trigger_rule))

    # --- 3. children stay schedule=None (one trigger path only) --------------
    for child in ("support_ingest_api", "support_dbt"):
        src = open(f"{DAGS_DIR}/{child}.py", encoding="utf-8").read()
        hit = re.search(r"^[ \t]*schedule[ \t]*=[ \t]*None[ \t]*,?[ \t]*(#.*)?$",
                        src, re.M)
        check(f"3 {child} is schedule=None (the umbrella is its only schedule)",
              hit is not None,
              "no top-level `schedule=None` line found")
        # and the dag it builds really carries it
        child_dag = load(f"{DAGS_DIR}/{child}.py", f"{child}_probe").dag
        check(f"3 {child} DAG schedule is None",
              getattr(child_dag, "schedule", "missing") is None,
              repr(getattr(child_dag, "schedule", "missing")))

    # --- 4. the backfill window template -------------------------------------
    TEMPLATE = getattr(mod, "BACKFILL_CONF_TEMPLATE", None)
    check("4a BACKFILL_CONF_TEMPLATE is defined and carried on ingest",
          isinstance(TEMPLATE, str) and TEMPLATE != ""
          and isinstance(ingest.conf, str) and "start_dt" in ingest.conf,
          f"conf={getattr(ingest, 'conf', None)!r}")

    for label, run_conf in (("None", None), ("{}", {}),
                            ("unrelated keys", {"foo": 1})):
        try:
            got = _render(TEMPLATE, run_conf)
            check(f"4b scheduled run (conf={label}) renders a falsy {{}}",
                  got == {} and not got, f"got {got!r}")
        except Exception as exc:  # noqa: BLE001
            check(f"4b scheduled run (conf={label}) renders a falsy {{}}", False,
                  f"RAISED {type(exc).__name__}: {exc}")

    try:
        got = _render(TEMPLATE, FULL)
        check("4c a full window reaches the child verbatim", got == FULL, f"got {got!r}")
    except Exception as exc:  # noqa: BLE001
        check("4c a full window reaches the child verbatim", False,
              f"RAISED {type(exc).__name__}: {exc}")

    for label, run_conf in (("start only", {"start_dt": FULL["start_dt"]}),
                            ("end only", {"end_dt": FULL["end_dt"]}),
                            ("explicit nulls", {"start_dt": None, "end_dt": None})):
        try:
            got = _render(TEMPLATE, run_conf)
            check(f"4d half-specified window ({label}) is a no-op {{}}", got == {},
                  f"got {got!r}")
        except Exception as exc:  # noqa: BLE001
            check(f"4d half-specified window ({label}) is a no-op {{}}", False,
                  f"RAISED {type(exc).__name__}: {exc}")

    # --- 5. the trigger input is declared on the DAG -------------------------
    dag_params = dict(getattr(dag, "params", {}) or {})
    check("5 umbrella declares start_dt/end_dt params defaulting to None",
          "start_dt" in dag_params and "end_dt" in dag_params
          and dag_params.get("start_dt") is None and dag_params.get("end_dt") is None,
          f"params={dag_params}")


def main() -> int:
    run_cases()
    print()
    print(f"{len(PASS)} passed, {len(FAIL)} failed")
    for name in FAIL:
        print("  FAILED:", name)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
