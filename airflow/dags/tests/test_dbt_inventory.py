#!/usr/bin/env python3
"""
Model-inventory tests for grocery_dbt.py + dbt_inventory.py (t_15daab4a)
=======================================================================
Run INSIDE the airflow-worker container (needs airflow + the dags dir and the
dbt project on disk):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_inventory.py

No pytest required — plain asserts, exit code 0 = pass. Paths are overridable so
the suite can be pointed at a candidate tree (DAGS_DIR, DBT_PROJECT) or at a
synthetic project with no warehouse.

THE DEFECT THIS EXISTS FOR
--------------------------
`grocery_dbt.py` carried a `MART_MODELS` list that NOTHING read (run_marts
selects the whole `marts` path) and that listed 28 of 42 marts, so the 13 models
below were all real, all built every cycle, and all absent from the DAG's own
documentation. `STAGING_MODELS` was the same shape before t_b48af51f. The counts
in the docstring and the DAG description drifted independently of both. The fix
derives the numbers from the dbt manifest instead; this suite is what proves
that derivation cannot silently rot.

Cases:
  1  the DAG loads and builds its tasks under real Airflow
  2  no hardcoded model inventory survives in the DAG — no STAGING_MODELS /
     MART_MODELS attribute, no literal model name anywhere in the file
  3  run_marts still selects the `marts` PATH (whole layer, one invocation),
     and no per-model Airflow task ids are back
  4  the documentation is manifest-backed: it names EVERY model in every layer,
     including all 13 the deleted list omitted
  5  a model added to the project appears in the documentation with no Python
     edit (the point of deriving rather than maintaining)
  6  a missing manifest degrades to file-derived counts, LABELLED as such, in
     both the description and the doc table
  7  a STALE manifest is not published: counts fall back to the files and the
     reason is visible to a reader
  8  editing a file that is not a dbt input does NOT degrade the inventory
     (the project's own tools/ directory is the regression this catches)
  9  an INVALID manifest (truncated / not a manifest / wrong top-level type)
     raises rather than being masked by a file fallback
 10  a manifest whose nodes are all disabled, or that is missing its `nodes`
     map, does not produce a confident zero
 11  the real project's counts agree between the manifest and the model files
     (the two truth paths must not diverge for this project)
 12  the CLI reports the same numbers the DAG publishes
 13  a manifest that was merely REWRITTEN (new metadata.generated_at, same
     models) publishes the same description and doc table — the published
     documentation is a function of the project, not of the clock (t_7d7292c1)
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
DBT_PROJECT = os.environ.get("DBT_PROJECT", "/opt/airflow/dbt/grocery")
MODULE_PATH = os.path.join(DAGS_DIR, "dbt_inventory.py")
DAG_PATH = os.path.join(DAGS_DIR, "grocery_dbt.py")

# The project's model-name prefixes. A string that is EXACTLY one of these
# shapes is a model reference, which is what 2b forbids in executable code and
# what 2c forbids as a dbt selector.
MODEL_NAME_RE = re.compile(r"(?:stg|mart|int|snap)_[A-Za-z0-9_]+")

# The DAG imports `pipeline_dag`, `dbt_inventory` and `pipeline_alerts` by bare
# module name. Airflow's DagBag puts the DAG file's own directory on sys.path
# before loading it, so this suite does the same — otherwise the load fails with
# ModuleNotFoundError even though the deployed DAGs parse fine. Prepended, so a
# candidate tree's copy of a module wins over anything sitting alongside.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

# The 13 marts t_5697f5b4's card named as omitted from MART_MODELS. Pinned HERE,
# deliberately, and only here: a test that re-derives its own expectation from
# the same source it is checking proves nothing. This list is the one place a
# name may be written down — it is the assertion, not the inventory.
OMITTED_MARTS = (
    "mart_attendance_compliance", "mart_category_sales_performance",
    "mart_fleet_cost", "mart_inventory_valuation",
    "mart_labor_cost_by_department", "mart_loyalty_engagement",
    "mart_loyalty_rfm", "mart_order_cycle_time",
    "mart_product_price_elasticity", "mart_promotion_redemption",
    "mart_route_efficiency", "mart_shrinkage_analysis",
    "mart_supply_chain_kpis",
)

PASS: list[str] = []
FAIL: list[str] = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader, f"cannot load {path}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def load_inventory_module():
    return load(MODULE_PATH, "t_15daab4a_inventory")


# --------------------------------------------------------------- fixtures ----

def make_manifest(models_by_layer, snapshots=(), project_name="grocery",
                  generated_at="2026-01-01T00:00:00.000000Z"):
    """A minimal but structurally real dbt manifest (v12-shaped)."""
    nodes = {}
    for layer, names in models_by_layer.items():
        for name in names:
            uid = f"model.grocery.{name}"
            nodes[uid] = {
                "unique_id": uid, "resource_type": "model", "name": name,
                "package_name": project_name, "path": f"{layer}/{name}.sql",
                "original_file_path": f"models/{layer}/{name}.sql",
                "config": {"materialized": "table"},
            }
    for name in snapshots:
        uid = f"snapshot.grocery.{name}"
        nodes[uid] = {
            "unique_id": uid, "resource_type": "snapshot", "name": name,
            "package_name": project_name, "path": name,
            "original_file_path": f"snapshots/{name}.sql", "config": {},
        }
    return {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/"
                                          "v12.json",
                     "dbt_version": "1.11.12", "generated_at": generated_at,
                     "project_name": project_name},
        "nodes": nodes, "sources": {}, "macros": {},
    }


PROJECT_YML = """\
name: grocery
version: '1.0.0'
config-version: 2
profile: grocery
model-paths: ["models"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]
target-path: "target"
models:
  grocery:
    staging:
      +materialized: view
    marts:
      +materialized: table
    intermediate:
      +materialized: table
"""


def make_project(root, models_by_layer, snapshots=(), manifest=None,
                 write_manifest=True, extra_files=None):
    """A synthetic dbt project on disk, with mtimes controlled by the caller.

    Everything is stamped OLD (t=1000000) and the manifest at t=2000000, so a
    project built this way is never accidentally "stale" — tests that want
    staleness touch specific files afterwards and say so.
    """
    old = (1000000, 1000000)
    for layer, names in models_by_layer.items():
        d = os.path.join(root, "models", layer)
        os.makedirs(d, exist_ok=True)
        for name in names:
            p = os.path.join(d, f"{name}.sql")
            with open(p, "w") as fh:
                fh.write("select 1 as id\n")
            os.utime(p, old)
    if snapshots:
        d = os.path.join(root, "snapshots")
        os.makedirs(d, exist_ok=True)
        for name in snapshots:
            p = os.path.join(d, f"{name}.sql")
            with open(p, "w") as fh:
                fh.write("select 1 as id\n")
            os.utime(p, old)
    for d in ("tests", "macros", "seeds"):
        os.makedirs(os.path.join(root, d), exist_ok=True)
    p = os.path.join(root, "dbt_project.yml")
    with open(p, "w") as fh:
        fh.write(PROJECT_YML)
    os.utime(p, old)
    for rel, body in (extra_files or {}).items():
        p = os.path.join(root, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as fh:
            fh.write(body)
        os.utime(p, old)
    if write_manifest:
        target = os.path.join(root, "target")
        os.makedirs(target, exist_ok=True)
        mp = os.path.join(target, "manifest.json")
        with open(mp, "w") as fh:
            json.dump(manifest if manifest is not None
                      else make_manifest(models_by_layer, snapshots), fh)
        os.utime(mp, (2000000, 2000000))
    return root


def touch_newer(path, t=3000000):
    os.utime(path, (t, t))


# ------------------------------------------------------------------- main ----

def main():
    inv_mod = load_inventory_module()
    layers = {"staging": ["stg_a", "stg_b"],
              "intermediate": ["int_a"],
              "marts": ["mart_a", "mart_b"]}

    # ---------------------------------------------------------------- 1 ----
    # The DAG must load under real Airflow and build its tasks. The whole point
    # of the try/except around load_inventory() in the DAG is that a cosmetic
    # concern cannot stop the pipeline — but only if it is actually exercised,
    # so case 1 loads the real thing and case 12 loads a broken project.
    try:
        dag_mod = load(DAG_PATH, "t_15daab4a_dag")
        dag = dag_mod.dag
    except Exception as exc:  # noqa: BLE001 - report, do not explode
        check("1 grocery_dbt.py loads under real Airflow", False, repr(exc))
        print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
        sys.exit(1)

    task_ids = {t.task_id for t in dag.tasks}
    src = open(DAG_PATH).read()
    check("1a the DAG builds its tasks", len(dag.tasks) >= 7,
          f"{len(dag.tasks)} tasks: {sorted(task_ids)}")
    for required in ("check_source_freshness", "run_marts",
                     "dbt_test_marts", "run_intermediate", "run_snapshots"):
        check(f"1b {required} exists", required in task_ids)
    # run_staging lives inside the `staging` TaskGroup, so its real task_id is
    # "staging.run_staging" — assert on the suffix, not the bare id.
    check("1b run_staging exists (inside the staging TaskGroup)",
          any(t.endswith("run_staging") for t in task_ids),
          f"task ids: {sorted(task_ids)}")

    # ---------------------------------------------------------------- 2 ----
    for attr in ("STAGING_MODELS", "MART_MODELS"):
        check(f"2a no {attr} attribute on the DAG module",
              not hasattr(dag_mod, attr))

    # Walk the AST rather than grepping the text. The file legitimately NAMES
    # models in prose — the staging comment explains the dbt view-swap hazard
    # with `stg_pos_transaction_items` reading `stg_pos_products` (t_b48af51f),
    # and that explanation must survive. What must not exist is a model name in
    # EXECUTABLE code, which is what an inventory is. Comments never reach the
    # AST, and docstrings are skipped explicitly, so this separates the two
    # without either being allowed to hide the other.
    tree = ast.parse(src)
    docstrings = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)):
            body = getattr(node, "body", None)
            if body and isinstance(body[0], ast.Expr) and \
                    isinstance(body[0].value, ast.Constant) and \
                    isinstance(body[0].value.value, str):
                docstrings.add(id(body[0].value))
    code_literals = [
        node.value for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        and id(node) not in docstrings
        and MODEL_NAME_RE.fullmatch(node.value)
    ]
    check("2b no dbt model name in EXECUTABLE code (prose is allowed)",
          not code_literals, f"found {code_literals}")

    # The selector shape is the real assertion: a layer must be selected by PATH,
    # so that adding a model needs no edit here at all.
    selectors = re.findall(r"--select\s+(\S+)", src)
    check("2c every --select is a path/tag/source selector, not a model name",
          selectors and not any(MODEL_NAME_RE.match(s) for s in selectors),
          f"selectors: {selectors}")

    # ---------------------------------------------------------------- 3 ----
    # run_marts behaviour must be preserved EXACTLY: the marts PATH selector,
    # one invocation for the whole layer.
    mm = dag.task_dict.get("run_marts")
    check("3a run_marts exists", mm is not None)
    if mm is not None:
        cmd = mm.bash_command or ""
        check("3b run_marts selects the marts path", "--select marts" in cmd,
              cmd.strip())
        check("3c run_marts does not select an individual model",
              "--select mart_" not in cmd, cmd.strip())
    per_model = sorted(t for t in task_ids
                       if t.startswith(("stg_", "mart_", "int_", "snap_")))
    check("3d no per-model Airflow tasks", not per_model, str(per_model))

    # ---------------------------------------------------------------- 4 ----
    # The documentation must be manifest-backed and COMPLETE. This is the
    # assertion the deleted MART_MODELS list could never have passed.
    description = dag.description or ""
    doc_md = dag.doc_md or ""
    check("4a the DAG exposes a rendered inventory", bool(doc_md),
          f"doc_md is {len(doc_md)} bytes")
    check("4b the description reports layer sizes",
          all(word in description for word in ("staging", "marts")),
          description[:120])

    inv_obj = getattr(dag_mod, "INVENTORY", None)
    if inv_obj is None:
        check("4c an inventory was derived", False,
              "; ".join(getattr(dag_mod, "INVENTORY_WARNINGS", ["none"]))[:200])
    else:
        check(f"4c inventory source is {inv_obj.source!r}", True,
              inv_obj.provenance())
        for layer in inv_mod.LAYERS:
            names = inv_obj.layers.get(layer, [])
            absent = [n for n in names if f"`{n}`" not in doc_md]
            check(f"4d every {layer} model is named in the doc table "
                  f"({len(names)})", not absent, f"missing {absent[:6]}")
        check("4e the doc table names every snapshot",
              all(f"`{n}`" in doc_md for n in inv_obj.snapshots),
              str(inv_obj.snapshots))
        absent = [m for m in OMITTED_MARTS if f"`{m}`" not in doc_md]
        check(f"4f all {len(OMITTED_MARTS)} previously-omitted marts are "
              "documented", not absent, f"missing {absent}")

    # ---------------------------------------------------------------- 5 ----
    # The reason to DERIVE: add a model to a project and the documentation
    # follows, with nobody editing Python. Case 5 is the anti-regression for
    # the original defect — a new mart must be visible immediately.
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            snapshots=("snap_a",))
        inv5 = inv_mod.load(proj)
        check("5a a manifest-backed project needs no fallback", inv5.fresh,
              inv5.provenance())
        check("5b all layers counted", inv5.counts ==
              {"staging": 2, "intermediate": 1, "marts": 2, "snapshots": 1},
              str(inv5.counts))
        # add a mart to BOTH the project and the manifest, as a real dbt run would
        new = os.path.join(proj, "models", "marts", "mart_added.sql")
        with open(new, "w") as fh:
            fh.write("select 1 as id\n")
        os.utime(new, (1500000, 1500000))   # older than the manifest
        mp = os.path.join(proj, "target", "manifest.json")
        with open(mp) as fh:
            data = json.load(fh)
        data["nodes"]["model.grocery.mart_added"] = {
            "unique_id": "model.grocery.mart_added", "resource_type": "model",
            "name": "mart_added", "package_name": "grocery",
            "path": "marts/mart_added.sql",
            "original_file_path": "models/marts/mart_added.sql",
            "config": {},
        }
        with open(mp, "w") as fh:
            json.dump(data, fh)
        os.utime(mp, (2000000, 2000000))
        inv5b = inv_mod.load(proj)
        check("5c a newly added mart appears in the inventory",
              "mart_added" in inv5b.layers["marts"], str(inv5b.counts))
        check("5d a newly added mart appears in the documentation",
              "`mart_added`" in inv5b.markdown())
        check("5e the count followed it too", inv5b.counts["marts"] == 3,
              str(inv5b.counts))

    # ---------------------------------------------------------------- 6 ----
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            snapshots=("snap_a",), write_manifest=False)
        inv6 = inv_mod.load(proj)
        check("6a a missing manifest falls back to the model files",
              inv6.source == "files", inv6.provenance())
        check("6b the fallback still counts correctly",
              inv6.counts == {"staging": 2, "intermediate": 1, "marts": 2,
                              "snapshots": 1}, str(inv6.counts))
        check("6c the fallback is LABELLED, not silent",
              inv6.warnings and "No dbt manifest" in inv6.warnings[0],
              str(inv6.warnings[:1]))
        check("6d the label reaches the doc table",
              "No dbt manifest" in inv6.markdown())
        check("6e the degradation is flagged in the DAG description",
              "[!]" in inv6.dag_description(), inv6.dag_description()[-90:])

    # ---------------------------------------------------------------- 7 ----
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers)
        touch_newer(os.path.join(proj, "models", "staging", "stg_a.sql"))
        inv7 = inv_mod.load(proj)
        check("7a a STALE manifest is not published", inv7.source == "files",
              inv7.provenance())
        check("7b staleness names the file and the count",
              inv7.warnings and "STALE" in inv7.warnings[0]
              and "1 project file(s)" in inv7.warnings[0]
              and "stg_a.sql" in inv7.warnings[0], str(inv7.warnings[:1]))
        check("7c staleness reaches the doc table", "STALE" in inv7.markdown())
        check("7d staleness is flagged in the DAG description",
              "STALE" in inv7.dag_description())

    # ---------------------------------------------------------------- 8 ----
    # The regression: this project's own tools/ dir is NOT a dbt path. Walking
    # the whole tree would report the manifest stale on every unrelated edit.
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            extra_files={"tools/helper.py": "# not a dbt input\n"})
        touch_newer(os.path.join(proj, "tools", "helper.py"), t=5000000)
        inv8 = inv_mod.load(proj)
        check("8a a non-dbt file does NOT make the manifest stale",
              inv8.source == "manifest", inv8.provenance())
        check("8b no warnings when only a non-dbt file changed",
              not inv8.warnings, str(inv8.warnings))
        # ...but a dbt input in the SAME directory listing does.
        touch_newer(os.path.join(proj, "models", "marts", "mart_a.sql"),
                    t=5000000)
        inv8b = inv_mod.load(proj)
        check("8c a dbt input DOES make the manifest stale",
              inv8b.source == "files", inv8b.provenance())

    # ---------------------------------------------------------------- 9 ----
    # Invalid is NOT masked by the file fallback: a corrupt artifact and an
    # absent one are different failures, and silently counting the files would
    # publish numbers as though the pipeline's own view were known good.
    for label, payload in (
        ("truncated JSON", '{"metadata": {"project_name": "grocery"}, "nodes": {'),
        ("valid JSON, not a manifest", '{"hello": "world"}'),
        ("top level is a list", "[1, 2, 3]"),
        ("top level is a string", '"manifest"'),
    ):
        with tempfile.TemporaryDirectory() as tmp:
            proj = make_project(os.path.join(tmp, "proj"), layers,
                                write_manifest=False)
            os.makedirs(os.path.join(proj, "target"), exist_ok=True)
            mp = os.path.join(proj, "target", "manifest.json")
            with open(mp, "w") as fh:
                fh.write(payload)
            os.utime(mp, (2000000, 2000000))
            try:
                inv_mod.load(proj)
            except inv_mod.InventoryError as exc:
                check(f"9 {label} raises InventoryError", True, str(exc)[:70])
            else:
                check(f"9 {label} raises InventoryError", False,
                      "a corrupt manifest was masked by a file fallback")

    # --------------------------------------------------------------- 10 ----
    # A manifest that parses but describes nothing must not read as "0 models,
    # all good" — that is the confident-zero failure.
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            manifest=make_manifest({"staging": [], "marts": []}))
        inv10 = inv_mod.load(proj)
        check("10a an empty manifest still yields an inventory",
              inv10.source == "manifest", inv10.provenance())
        check("10b an empty layer raises a warning rather than reading clean",
              inv10.warnings and "empty layer" in inv10.warnings[0],
              str(inv10.warnings[:1]))
        check("10c the warning reaches the documentation",
              "empty layer" in inv10.markdown())

    # a node with enabled: false is in the manifest but is NOT built, so it
    # must not be counted
    with tempfile.TemporaryDirectory() as tmp:
        data = make_manifest(layers, snapshots=("snap_a",))
        data["nodes"]["model.grocery.mart_disabled"] = {
            "unique_id": "model.grocery.mart_disabled", "resource_type": "model",
            "name": "mart_disabled", "package_name": "grocery",
            "path": "marts/mart_disabled.sql",
            "original_file_path": "models/marts/mart_disabled.sql",
            "config": {"enabled": False},
        }
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            snapshots=("snap_a",), manifest=data)
        inv10b = inv_mod.load(proj)
        check("10d a disabled model is not counted",
              "mart_disabled" not in inv10b.layers["marts"],
              f"marts={inv10b.layers['marts']}")

    # --------------------------------------------------------------- 11 ----
    # The real project: the manifest and the model files must agree. If they
    # ever diverge, one of the two truth paths in this deployment is lying and
    # every count derived from it is suspect.
    if os.path.isdir(DBT_PROJECT):
        real_mp = inv_mod.manifest_path(DBT_PROJECT)
        if os.path.exists(real_mp):
            try:
                from_manifest = inv_mod.inventory_from_manifest(
                    DBT_PROJECT, real_mp, [])
                from_files = inv_mod.inventory_from_files(DBT_PROJECT, [])
                check("11a manifest and files agree on layer sizes (live project)",
                      from_manifest.counts == from_files.counts,
                      f"manifest={from_manifest.counts} files={from_files.counts}")
                check("11b every mart the project has is in the inventory",
                      len(from_manifest.layers["marts"])
                      == len(from_files.layers["marts"]) > 0,
                      f"{len(from_manifest.layers['marts'])} marts")
                absent = [m for m in OMITTED_MARTS
                          if m not in from_manifest.layers["marts"]]
                check(f"11c all {len(OMITTED_MARTS)} omitted marts are in the "
                      "live project inventory", not absent, f"absent {absent}")
            except inv_mod.InventoryError as exc:
                check("11 live manifest is readable", False, str(exc)[:120])
        else:
            print(f"SKIP 11 no manifest at {real_mp} (run `dbt parse` first)")
    else:
        print(f"SKIP 11 no dbt project at {DBT_PROJECT}")

    # --------------------------------------------------------------- 12 ----
    # The CLI is what a human runs when the docs look wrong, so it must report
    # the same numbers the DAG publishes — not a second, independent answer.
    with tempfile.TemporaryDirectory() as tmp:
        proj = make_project(os.path.join(tmp, "proj"), layers,
                            snapshots=("snap_a",))
        r = subprocess.run(
            [sys.executable, MODULE_PATH, "--project", proj, "--json"],
            capture_output=True, text=True)
        check("12a the CLI exits 0 on a healthy project", r.returncode == 0,
              (r.stderr or "")[-200:])
        if r.returncode == 0:
            payload = json.loads(r.stdout)
            direct = inv_mod.load(proj)
            check("12b the CLI reports the same counts as the library",
                  payload["counts"] == direct.counts,
                  f"cli={payload['counts']} lib={direct.counts}")
            check("12c the CLI carries the DAG's description verbatim",
                  payload["dag_description"] == direct.dag_description())
        r = subprocess.run(
            [sys.executable, MODULE_PATH, "--project", os.path.join(tmp, "nope")],
            capture_output=True, text=True)
        check("12d the CLI exits 1 when there is no inventory", r.returncode == 1,
              f"rc={r.returncode}")
        check("12e the CLI says WHY rather than printing nothing",
              "INVENTORY UNAVAILABLE" in r.stdout, r.stdout.strip()[:120])

    # --------------------------------------------------------------- 13 ----
    # t_7d7292c1. The defect this case pins: `metadata.generated_at` was in the
    # DAG description, so every dbt command (each one rewrites manifest.json)
    # changed the serialized DAG. Airflow 3.3.0 only skips a write when
    # `dag_hash` is unchanged, so a 30-second parse cadence turned one identical
    # DAG into 19 `serialized_dag` rows / 19 hashes in 12 hours on dev/106, and
    # `airflow dags list` printed all of them. The published text must depend on
    # the PROJECT — the two inventories below come from the same project, with
    # only the manifest's timestamp moved.
    with tempfile.TemporaryDirectory() as tmp:
        # The REAL shape of the defect: the same slot, one dbt command later.
        # The manifest file is rewritten with a new generated_at; no model file
        # changes. (Two separate project directories would also differ by PATH,
        # which is not the variable under test.)
        proj = make_project(
            os.path.join(tmp, "proj"), layers, snapshots=("snap_a",),
            manifest=make_manifest(layers, snapshots=("snap_a",),
                                   generated_at="2026-11-15T19:39:56.000000Z"))
        inv_a = inv_mod.load(proj)
        mp = os.path.join(proj, "target", "manifest.json")
        with open(mp, "w") as fh:
            json.dump(make_manifest(layers, snapshots=("snap_a",),
                                    generated_at="2026-11-16T08:33:50.000000Z"), fh)
        os.utime(mp, (2000000, 2000000))
        inv_b = inv_mod.load(proj)
        check("13a both inventories are manifest-backed",
              inv_a.fresh and inv_b.fresh,
              f"{inv_a.source}/{inv_b.source}")
        check("13b a rewritten manifest publishes the SAME description",
              inv_a.dag_description() == inv_b.dag_description(),
              inv_a.dag_description()[-90:])
        check("13c ... and the same doc table",
              inv_a.markdown() == inv_b.markdown())
        check("13d the provenance names the inventory, not the clock",
              "generated" not in inv_a.provenance()
              and inv_a.inventory_digest in inv_a.provenance(),
              inv_a.provenance())
        check("13e the timestamp is still reported to a human",
              inv_a.generated_at == "2026-11-15T19:39:56.000000Z"
              and inv_b.generated_at == "2026-11-16T08:33:50.000000Z",
              f"{inv_a.generated_at} / {inv_b.generated_at}")
        # ...and the digest is not a constant: a changed model set must change
        # the published text, or 13b would pass for the wrong reason.
        more = dict(layers, marts=layers["marts"] + ["mart_added"])
        c = make_project(os.path.join(tmp, "c"), more, snapshots=("snap_a",),
                         manifest=make_manifest(more, snapshots=("snap_a",)))
        inv_c = inv_mod.load(c)
        check("13f a new model DOES change the digit and the description",
              inv_c.inventory_digest != inv_a.inventory_digest
              and inv_c.dag_description() != inv_a.dag_description(),
              f"{inv_a.inventory_digest} -> {inv_c.inventory_digest}")
        inv_ordered = inv_mod.Inventory(
            layers={"staging": ["stg_a", "stg_b"], "intermediate": ["int_a"],
                    "marts": ["mart_a", "mart_b"]},
            snapshots=["snap_a"], project=proj, source="manifest",
            materialization={"staging": "view", "intermediate": "table",
                             "marts": "table"})
        inv_reordered = inv_mod.Inventory(
            layers={"marts": ["mart_b", "mart_a"],
                    "staging": ["stg_b", "stg_a"],
                    "intermediate": ["int_a"]},
            snapshots=["snap_a"], project=proj, source="manifest",
            materialization={"marts": "table", "intermediate": "table",
                             "staging": "view"})
        check("13g the digest is order-independent (sorted membership)",
              inv_ordered.inventory_digest == inv_reordered.inventory_digest,
              f"{inv_ordered.inventory_digest} / {inv_reordered.inventory_digest}")
        r = subprocess.run(
            [sys.executable, MODULE_PATH, "--project", proj, "--json"],
            capture_output=True, text=True)
        payload = json.loads(r.stdout) if r.returncode == 0 else {}
        check("13h the CLI exposes the digest and the timestamp side by side",
              payload.get("inventory_digest") == inv_a.inventory_digest
              and payload.get("generated_at") == inv_b.generated_at,
              f"{payload.get('inventory_digest')} / {payload.get('generated_at')}")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
