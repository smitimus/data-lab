#!/usr/bin/env python3
"""Offline tests for the support dashboard seed's SECOND caller (t_e6470d88).

`superset/create_support_ops_dashboard.py` has two callers and they must stay
different:

  * `superset-setup` (compose, stack start) runs it WITHOUT `--require-dashboard`:
    on a fresh slot the five `mart_support_*` relations do not exist yet, so the
    script DEFERs, creates nothing, and exits 0 — the honest end state;
  * `support_complete_pipeline`'s last task `seed_support_dashboard` runs it AFTER
    `support_dbt` WITH `--require-dashboard`: there a DEFER (or a failed dashboard
    create/update) must exit 1, or the task would be green while the fresh slot
    has no Contact Center Operations dashboard — the defect this flag exists for.

What this asserts, with no Superset, no database and no network:

  1. DEFER without the flag exits 0 and creates no dashboard;
  2. DEFER WITH the flag exits 1 and says so;
  3. a failed dashboard create WITH the flag exits 1;
  4. the control: a created dashboard WITH the flag exits 0;
  5. the wiring: the superset-setup chain does NOT pass the flag, the umbrella's
     task DOES, and the airflow compose mounts `${CONF}/superset` read-only at
     the path the task runs.

Run:
  python e2e-testing/test_support_ops_seed.py
"""
import ast
import contextlib
import importlib.util
import io
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SEED = os.path.join(ROOT, "superset", "create_support_ops_dashboard.py")
SUPERSET_DIR = os.path.join(ROOT, "superset")
SUPERSET_COMPOSE = os.path.join(SUPERSET_DIR, "compose.yaml")
AIRFLOW_COMPOSE = os.path.join(ROOT, "airflow", "compose.yaml")
UMBRELLA = os.path.join(ROOT, "airflow", "dags", "support_complete_pipeline.py")

PASS = 0
FAIL = 0


def ok(msg):
    global PASS
    PASS += 1
    print("  PASS  " + msg)


def bad(msg):
    global FAIL
    FAIL += 1
    print("  FAIL  " + msg)


def load_seed():
    """Load the seed module fresh; never touches the network at import time."""
    if SUPERSET_DIR not in sys.path:
        sys.path.insert(0, SUPERSET_DIR)
    os.environ.setdefault("SUPERSET_ADMIN_PASSWORD", "offline-test-only")
    spec = importlib.util.spec_from_file_location("support_seed_probe", SEED)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def drive(mod, argv, ds_ids, dashboard_result):
    """Run main() with the HTTP-touching helpers stubbed. Returns (rc, out)."""
    # `_superset_dataset_metadata` is imported inside main(); stand a stub in.
    fake_meta = types.ModuleType("_superset_dataset_metadata")
    fake_meta.refresh_datasets = lambda *a, **k: None
    sys.modules["_superset_dataset_metadata"] = fake_meta

    mod.get_token = lambda *a, **k: "offline-token"
    mod.find_grocery_db_id = lambda *a, **k: 1
    mod.find_dataset_ids = lambda *a, **k: dict(ds_ids)
    mod.set_main_dttm = lambda *a, **k: None
    mod.create_chart = lambda token, url, ch, ids: (
        {"id": 100 + list(mod.CHARTS).index(ch),
         "slice_name": ch["slice_name"]}
        if ids.get(ch["ds_key"]) else None
    )
    mod.create_dashboard = lambda *a, **k: dashboard_result

    old_argv = sys.argv
    sys.argv = ["create_support_ops_dashboard.py", "--superset-url",
                "http://superset.invalid:8088"] + argv
    buf = io.StringIO()
    rc = 0
    try:
        with contextlib.redirect_stdout(buf):
            mod.main()
    except SystemExit as exc:
        rc = exc.code if isinstance(exc.code, int) else 1
    finally:
        sys.argv = old_argv
    return rc, buf.getvalue()


ALL_DS = {ch["ds_key"]: 1 for ch in load_seed().CHARTS}


def _umbrella_seed_command():
    """Return the `seed_support_dashboard` task's bash_command, statically.

    AST-extracts the BashOperator call's `bash_command` expression from the DAG
    file and evaluates it over module-level string constants. A whole-file
    substring scan is NOT this assertion: `doc_md` and the module docstring
    carry `--require-dashboard` in prose, so dropping the flag from the actual
    command would still match. Returns None when the task is absent/ambiguous
    or its command is not a statically resolvable string.
    """
    tree = ast.parse(open(UMBRELLA, encoding="utf-8").read(), filename=UMBRELLA)
    consts = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 \
                and isinstance(node.targets[0], ast.Name) \
                and isinstance(node.value, ast.Constant) \
                and isinstance(node.value.value, str):
            consts[node.targets[0].id] = node.value.value

    def _str(expr):
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            return expr.value
        if isinstance(expr, ast.Name) and expr.id in consts:
            return consts[expr.id]
        if isinstance(expr, ast.JoinedStr):
            out = []
            for part in expr.values:
                if isinstance(part, ast.Constant) and isinstance(part.value, str):
                    out.append(part.value)
                elif isinstance(part, ast.FormattedValue) \
                        and part.format_spec is None and part.conversion == -1:
                    val = _str(part.value)
                    if val is None:
                        return None
                    out.append(val)
                else:
                    return None
            return "".join(out)
        if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
            left, right = _str(expr.left), _str(expr.right)
            return None if left is None or right is None else left + right
        return None

    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        kw = {k.arg: k.value for k in node.keywords if k.arg}
        tid = kw.get("task_id")
        if not (isinstance(tid, ast.Constant) and tid.value == "seed_support_dashboard"):
            continue
        cmd = kw.get("bash_command")
        found.append(_str(cmd) if cmd is not None else None)
    if len(found) != 1:
        return None
    return found[0]


def main():
    for p in (SEED, SUPERSET_COMPOSE, AIRFLOW_COMPOSE, UMBRELLA):
        if not os.path.exists(p):
            print(f"missing {p}")
            return 1

    # --- 1. DEFER without the flag: exit 0, no dashboard ---------------------
    mod = load_seed()
    rc, out = drive(mod, [], {}, {"id": 9})
    if rc == 0 and "DEFERRED: no support dataset resolves" in out \
            and "Dashboard ready" not in out:
        ok("1 DEFER without --require-dashboard exits 0 and creates nothing")
    else:
        bad(f"1 DEFER without the flag must exit 0 (rc={rc}, out={out[-200:]!r})")

    # --- 2. DEFER WITH the flag: exit 1 -------------------------------------
    mod = load_seed()
    rc, out = drive(mod, ["--require-dashboard"], {}, {"id": 9})
    if rc == 1 and "DEFERRED" in out and "Dashboard ready" not in out:
        ok("2 DEFER with --require-dashboard exits 1")
    else:
        bad(f"2 DEFER with --require-dashboard must exit 1 (rc={rc}, out={out[-200:]!r})")

    # --- 3. failed dashboard create WITH the flag: exit 1 -------------------
    mod = load_seed()
    rc, out = drive(mod, ["--require-dashboard"], ALL_DS, None)
    if rc == 1 and "Dashboard creation failed" in out:
        ok("3 a failed dashboard create with --require-dashboard exits 1")
    else:
        bad(f"3 failed dashboard create with the flag must exit 1 (rc={rc}, out={out[-200:]!r})")

    # --- 4. control: a created dashboard WITH the flag exits 0 --------------
    mod = load_seed()
    rc, out = drive(mod, ["--require-dashboard"], ALL_DS, {"id": 9})
    if rc == 0 and "Dashboard ready" in out:
        ok("4 control: a created dashboard with --require-dashboard exits 0")
    else:
        bad(f"4 control: created dashboard with the flag must exit 0 (rc={rc}, out={out[-200:]!r})")

    # --- 5. wiring -----------------------------------------------------------
    sup_compose = open(SUPERSET_COMPOSE, encoding="utf-8").read()
    chain_lines = [ln for ln in sup_compose.splitlines()
                   if "create_support_ops_dashboard.py" in ln
                   and "command:" in ln]
    if chain_lines and not any("--require-dashboard" in ln for ln in chain_lines):
        ok("5a superset-setup runs the support seed WITHOUT --require-dashboard")
    else:
        bad("5a superset-setup must not pass --require-dashboard (stack start defers honestly)")

    seed_cmd = _umbrella_seed_command()
    seed_tokens = (seed_cmd or "").split()
    if seed_cmd is not None \
            and "/opt/airflow/superset/create_support_ops_dashboard.py" in seed_tokens \
            and "--require-dashboard" in seed_tokens:
        ok("5b the umbrella's seed task runs the mounted script WITH --require-dashboard")
    else:
        bad("5b the umbrella's seed task bash_command must run "
            f"/opt/airflow/superset/create_support_ops_dashboard.py with "
            f"--require-dashboard (got {seed_cmd!r})")

    airflow_compose = open(AIRFLOW_COMPOSE, encoding="utf-8").read()
    if "${CONF}/superset:/opt/airflow/superset:ro" in airflow_compose:
        ok("5c airflow compose mounts ${CONF}/superset read-only at /opt/airflow/superset")
    else:
        bad("5c airflow compose does not mount ${CONF}/superset at /opt/airflow/superset")

    print(f"test_support_ops_seed.py: {PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
