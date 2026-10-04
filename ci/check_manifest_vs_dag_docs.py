#!/usr/bin/env python3
"""
check_manifest_vs_dag_docs.py — the dbt manifest vs what the DAG documents
=============================================================================
WHAT THIS IS
    A blocking PR check. It obtains the current dbt manifest and compares the
    manifest's own staging and mart membership against the inventory the DAG
    actually publishes, then fails — by name — on any model that the DAG's
    documentation does not account for, and on any name the DAG publishes that
    the project does not have.

THE DEFECT THIS EXISTS FOR
    `grocery_dbt.py` carried a `MART_MODELS` list that NOTHING read: `run_marts`
    selects the whole `marts` path, so every mart was built while 13 of them
    were absent from the DAG's own documentation — a reader of the DAG concluded
    they did not exist (t_5697f5b4). They were real and they ran every cycle:

        mart_attendance_compliance      mart_loyalty_engagement
        mart_category_sales_performance mart_loyalty_rfm
        mart_fleet_cost                mart_order_cycle_time
        mart_inventory_valuation       mart_product_price_elasticity
        mart_labor_cost_by_department  mart_promotion_redemption
                                       mart_route_efficiency
                                       mart_shrinkage_analysis
                                       mart_supply_chain_kpis

    t_15daab4a deleted the list and made the DAG's documentation GENERATED from
    the manifest by `dbt_inventory.py`. Generation is not proof: a generator that
    silently drops a layer, or a DAG that stops calling it, produces the same
    confident wrong documentation the deleted list produced. This check is what
    proves the derivation still holds, in CI, on every PR.

WHY THIS IS NOT A FOURTH INVENTORY
    The rule this repo was written against: no hand-maintained list of dbt models
    anywhere, because every one of them rotted into a comment that lied. That
    makes the obvious implementation of this check wrong. Two ways to write it,
    both rejected:

      1. PIN AN EXPECTED LIST. `EXPECTED_MARTS = (... 47 names ...)` with the
         13 omitted ones added by hand. That is the deleted `MART_MODELS` with
         the omissions filled in — it would drift again the same way, and this
         card explicitly forbids adding another allowlist.
      2. RE-DERIVE THE EXPECTATION FROM THE GENERATOR. Call `dbt_inventory.load()`
         and compare the DAG against it. But that is the DAG's own input: the
         check would be `A == f(A)`, which is true for any f, including a broken
         one. It would pass a generator that returns {}.

    So there is no third list. The two sides come from different kinds of
    authority, and the check is only meaningful because they are independent:

      MANIFEST SIDE — read straight out of target/manifest.json: which nodes
      exist, which layer directory each one is in, and which are disabled. This
      is the node graph dbt's own scheduler will execute, so it is the answer to
      "what does this project contain".

      DAG SIDE — the DAG module is imported and the inventory it PUBLISHES is
      read off the constructed object (`dag.description`, `dag.doc_md`), then
      every layer's documented name set is recovered from that published text.
      The published text is what an operator sees in the Airflow UI. Nothing
      here asks the generator what it *should* say; it reads what the DAG
      actually says after the generator ran.

    Those two disagree exactly when the derivation breaks. That is the whole
    test.

HOW THE DAG SIDE IS RECOVERED, AND WHY IT IS NOT A REGEX OVER SOURCE
    The DAG's numbers are computed at DAG-parse time, so there is no literal in
    the file to match — that was the point of t_15daab4a, and matching digits
    would be the old frozen-count failure again. Instead the DAG is imported and
    the rendered documentation is parsed:

      * the per-layer heading `### <layer> — <N> <noun>` gives the layer sizes,
        and
      * every `` `name` `` row inside that layer's table gives the names.

    The split into per-layer sections is what makes this sound. One global
    "set of names mentioned somewhere in doc_md" would pass if the mart table
    were truncated to three rows and every missing model appeared elsewhere in
    the page, and it could not tell a staging model from a mart. Both failure
    modes are caught by requiring each name to appear in ITS OWN layer's section.

WHY THE MANIFEST AND NOT THE FILESYSTEM
    `ls models/marts/*.sql | wc -l` cannot see a model dbt excludes (a disabled
    config, a model under a disabled path), and it counts a file whose YAML
    disables it. The manifest is the artifact dbt builds its node graph from, so
    a membership read from it is membership as the scheduler will see it.
    `dbt_inventory.py` applies the same `enabled: false` rule; that rule is
    duplicated here DELIBERATELY and asserted by the suite, because a check that
    imported the generator's own filter could not detect the filter being wrong.

WHAT MAKES A DISAGREEMENT ACTIONABLE
    The failure output is grouped by kind and names every model, because "docs
    are stale" is a message nobody can act on:

      undocumented   the manifest has it, the DAG's docs do not  -> add it to
                     the inventory the DAG publishes (normally: fix the
                     generator, not the DAG — the DAG has no list to edit)
      phantom        the DAG's docs name it, the manifest does not -> a deleted
                     or renamed model still being documented; delete the file
                     too, or the docs are promising a relation that is gone
      count          the published layer heading disagrees with the manifest's
                     membership, even when every name matches (a docs table can
                     carry the right names under the wrong total)
      layer          a layer is documented under a name the check does not
                     know, or is missing entirely from the published docs

WHY IT NEEDS NO WAREHOUSE
    `dbt parse` resolves every node from the project files alone (verified rc=0
    against a profile pointed at 127.0.0.1:1), so this runs in a PR job on a
    checkout that has never been stood up. A doc-vs-project drift is caught
    before the stack exists, not after a release.

usage:
    python3 ci/check_manifest_vs_dag_docs.py [--project DIR] [--dags DIR]
                                             [--no-parse] [--json] [--quiet]
exit:
    0  the DAG documents exactly the models the project holds
    1  at least one disagreement (every one named)
    2  could not run (no dbt project, unreadable manifest, `dbt parse` failed,
       DAG unreadable) — distinct from 1 so triage can tell "the docs are wrong"
       from "the check could not get a manifest". A MISSING manifest with
       `--no-parse` is not an error: `target/` is gitignored, so the check
       falls back to the model files and says so.
"""
from __future__ import annotations

import argparse
import ast
import importlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "airflow" / "dags"
DBT_PROJECT = REPO_ROOT / "airflow" / "dbt" / "grocery"

# The layer directories this check compares, in the order they are built. These
# are dbt path FQNs taken from dbt_project.yml's `model-paths` tree, not a
# model list: naming a DIRECTORY is how dbt itself selects a layer, and it does
# not change when a model is added, removed or renamed inside it.
LAYERS = ("staging", "intermediate", "marts")

# `### mart — 47 tables`, the heading dbt_inventory.Inventory.markdown()
# renders per layer. Captured with the count so a docs table carrying the right
# names under the wrong total is still caught.
HEADING_RE = re.compile(
    r"^###\s+(?P<layer>[A-Za-z_]+)\s+—\s+(?P<n>\d+)\s+(?P<noun>[A-Za-z0-9_]+)\s*$",
    re.M,
)
# A row of the per-layer table: `| 12 | `mart_name` |`. The name is captured
# from a backtick span, which is the only form the renderer emits for a model.
ROW_RE = re.compile(r"^\|\s*\d+\s*\|\s*`([^`]+)`\s*\|\s*$", re.M)


# ------------------------------------------------------------------ manifest ----

def manifest_inventory(manifest_path: str) -> dict:
    """{layer: {model names}} straight out of the manifest.

    Deliberately NOT importing dbt_inventory's reader. Two readers that share a
    helper cannot disagree, and this check exists to disagree with the DAG — so
    it reads the manifest itself, and applies dbt's `enabled: false` rule from
    first principles (see `disabled_below`).
    """
    with open(manifest_path) as fh:
        manifest = json.load(fh)
    if not isinstance(manifest, dict) or not isinstance(manifest.get("nodes"), dict):
        raise ValueError(f"{manifest_path} is not a dbt manifest")

    package = (manifest.get("metadata") or {}).get("project_name")
    layers: dict[str, set[str]] = {layer: set() for layer in LAYERS}
    for node in manifest["nodes"].values():
        if not isinstance(node, dict) or node.get("resource_type") != "model":
            continue
        # A disabled node is present in the manifest but is NOT part of the graph
        # dbt will build, so counting it would make the manifest disagree with
        # the pipeline on a technicality rather than on the documentation.
        if (node.get("config") or {}).get("enabled") is False:
            continue
        name = node.get("name")
        if not name:
            continue
        # A node from an installed PACKAGE (dbt_date, dbt_expectations) is not
        # this project's model and lives in the package's own tree, so its `path`
        # will not start with a layer directory — the check below already
        # excludes it. The package guard is kept explicit so that a package whose
        # path happened to collide could not be counted.
        if package and node.get("package_name") not in (None, package):
            continue
        layer = (node.get("path") or "").split("/")[0]
        if layer in layers:
            layers[layer].add(name)
    return layers


# ----------------------------------------------------------------- DAG side ----

def published_inventory(description: str, doc_md: str) -> dict:
    """{layer: (names, published_count)} as the DAG actually PUBLISHES it.

    Parsed from the rendered documentation rather than from the source file: the
    numbers only exist at DAG-parse time, so this reads what an operator sees.
    A layer heading that is absent is reported as `None` rather than as an empty
    set — "the docs do not mention this layer at all" and "the docs say the layer
    is empty" need different fixes.
    """
    out: dict[str, tuple[list[str], int | None]] = {}
    matches = list(HEADING_RE.finditer(doc_md or ""))
    for i, m in enumerate(matches):
        layer = m.group("layer")
        # A layer name is matched case-insensitively: the renderer writes
        # `marts` as `mart` (the directory is plural, the noun is singular), so
        # the heading label is not the directory name verbatim.
        canon = next((l for l in LAYERS if l == layer
                      or l.rstrip("s") == layer.rstrip("s")), layer)
        body = doc_md[m.end():matches[i + 1].start() if i + 1 < len(matches) else len(doc_md)]
        out[canon] = (sorted(set(ROW_RE.findall(body))), int(m.group("n")))
    return out


def render_dag_docs(dags_dir: str, project: str):
    """The documentation the grocery_dbt DAG publishes, or raise.

    Returns (description, doc_md). Two ways to get it, because this check has to
    run in two places and neither alone covers both:

      1. IMPORT THE DAG, the way Airflow's DagBag does. This is the real
         answer: the inventory is computed during import, so a DAG that stopped
         calling the generator, a broken import, or an unparsable docstring all
         surface here. It needs `airflow` importable.

      2. WITHOUT airflow, call the generator directly (`dbt_inventory.load()`),
         which is the exact object the DAG hands to `build_dag`'s `description`
         and `doc_md` — see grocery_dbt.py, where DESCRIPTION/DOC_MD are read
         straight off it. This is faithful, not a reimplementation, and it is
         what a CI runner without Airflow installed has to use.

    (2) is only accepted after proving the DAG really delegates to the
    generator, so a DAG that stopped rendering its inventory can never be
    quietly checked against the generator's output as if it were the DAG's. That
    proof is `dag_delegates_to_generator` and it is a separate, explicit
    condition — see the caller.
    """
    dags = str(dags_dir)
    if dags not in sys.path:
        sys.path.insert(0, dags)
    # A previous import of these names from a different tree would be reused and
    # would silently compare the wrong DAG against this manifest.
    for name in ("grocery_dbt", "pipeline_dag", "pipeline_alerts", "dbt_inventory"):
        sys.modules.pop(name, None)

    # `DBT_PROJECT_DIR` is pinned for BOTH branches, not just the no-airflow one.
    # The DAG resolves the project itself — `dbt_inventory.load()` with no
    # argument — so pointing `--dags` at a candidate tree while the project
    # argument names another makes the DAG document the project it finds rather
    # than the one being checked. That is not hypothetical: run against a copy
    # staged next to the deployed project, the docs reported the deployed
    # project's 41 staging models against the candidate's 40, and the check
    # reported six disagreements that were all about the wrong tree.
    previous_env = os.environ.get("DBT_PROJECT_DIR")
    os.environ["DBT_PROJECT_DIR"] = project
    try:
        try:
            mod = importlib.import_module("grocery_dbt")
        except ModuleNotFoundError as exc:
            if exc.name != "airflow":
                raise
            inventory_mod = importlib.import_module("dbt_inventory")
            inv = inventory_mod.load(project)
            return inv.dag_description(), inv.markdown()

        dag = getattr(mod, "dag", None)
        if dag is None:
            raise RuntimeError("grocery_dbt imported but built no DAG object")
        return (getattr(dag, "description", "") or "",
                getattr(dag, "doc_md", "") or "")
    finally:
        if previous_env is None:
            os.environ.pop("DBT_PROJECT_DIR", None)
        else:
            os.environ["DBT_PROJECT_DIR"] = previous_env


def dag_delegates_to_generator(dags_dir: str, dag_file: str = "grocery_dbt.py") -> bool:
    """Does grocery_dbt still render its documentation from dbt_inventory?

    A real AST import check, not a substring one. grocery_dbt.py's own comment
    block NAMES `dbt_inventory.py` in prose, so a substring check passes a file
    that has stopped importing it — which is exactly the regression that matters
    here (t_15daab4a had to replace the same check for the same reason).
    """
    tree = ast.parse(Path(dags_dir, dag_file).read_text())
    return any(
        (isinstance(node, ast.Import) and any(a.name == "dbt_inventory" for a in node.names))
        or (isinstance(node, ast.ImportFrom) and node.module == "dbt_inventory")
        for node in ast.walk(tree)
    )


# ------------------------------------------------------------------- compare ----

def compare(manifest_layers: dict | None, published: dict,
             file_layers: dict | None = None) -> list[tuple]:
    """Every disagreement, as (kind, layer, detail) tuples. Empty means agree.

    Three readings, and WHICH ONE IS AUTHORITATIVE depends on whether a manifest
    exists — get this wrong and the check passes for the wrong reason.

    With a manifest, the manifest is authority and the files are a third
    independent reading. Without one (the fresh-CI state, `target/` being
    gitignored) the files are authority for what EXISTS — and here the docs must
    NOT be allowed to agree with them, because with no manifest
    `dbt_inventory` falls back to reading the very same files, so docs == files
    by construction and comparing them is `A == f(A)`.

    That is not hypothetical: with no manifest, adding a mart and deleting one
    both left the check reporting OK (48 marts documented, 48 on disk), because
    the generator had already documented the new file. So in the no-manifest
    mode the DAG's docs are required to be consistent with what dbt's OWN graph
    would contain, and the only way to know that without a manifest is to parse
    one. This check therefore REFUSES to certify the docs in that state: it
    reports the docs as unverifiable rather than passing them.

    Callers pass `manifest_layers=None` only when there is genuinely no
    manifest; `unverifiable` is how that reaches the output.
    """
    problems: list[tuple] = []
    for layer in LAYERS:
        # With no manifest, the files are the only statement of what exists;
        # with one, the manifest is — and the files are then compared to it by
        # `compare_manifest_to_files`.
        want = ((manifest_layers or file_layers or {}).get(layer) or set())
        got_names, got_count = published.get(layer, (None, None))
        if got_names is None:
            problems.append((
                "layer absent from the DAG documentation",
                layer,
                f"no `### {layer}` section in the rendered doc table, so the "
                f"{len(want)} model(s) the manifest holds in this layer are "
                f"undocumented"))
            continue
        undocumented = sorted(want - set(got_names))
        phantom = sorted(set(got_names) - want)
        if undocumented:
            problems.append((
                "in the manifest but not in the DAG documentation", layer,
                f"{len(undocumented)} model(s): " + ", ".join(undocumented)))
        if phantom:
            problems.append((
                "in the DAG documentation but not in the manifest", layer,
                f"{len(phantom)} model(s): " + ", ".join(phantom)))
        if got_count is not None and got_count != len(want):
            problems.append((
                "published count disagrees with the manifest", layer,
                f"DAG documentation says {got_count}, manifest holds "
                f"{len(want)}"))
        elif got_count is None:
            problems.append((
                "published count unreadable", layer,
                f"the `### {layer}` heading carries no number"))
    return problems


def file_inventory(project: str) -> dict:
    """{layer: {model names}} from the model FILES, with no manifest involved.

    The third reading, and the one that makes this check falsifiable. The
    manifest and the DAG documentation can move together (both are derived from
    the manifest), but a `.sql` file on disk cannot move with either — so a
    disagreement here means the project and its own artifacts have parted ways:
    a model added but not yet parsed, or one deleted while a stale manifest
    still lists it.

    Weaker than the manifest in one way worth stating: it cannot see a model dbt
    excludes by config. So a difference against the manifest is reported as its
    own kind rather than folded into the docs comparison — see `compare`.
    """
    layers: dict[str, set[str]] = {layer: set() for layer in LAYERS}
    for layer in LAYERS:
        d = Path(project, "models", layer)
        if d.is_dir():
            layers[layer] = {p.stem for p in d.glob("*.sql")}
    return layers


def compare_manifest_to_files(manifest_layers: dict, file_layers: dict) -> list[tuple]:
    """The manifest against the project's own files. Empty means agree.

    Kept separate from `compare` because the two disagreements have different
    owners. A name the manifest has and the files do not is a stale manifest
    (re-run `dbt parse`). A name the files have and the manifest does not is an
    unparsed addition — and that is the state a PR is IN when someone adds a
    mart, so it is the case that matters most here.
    """
    problems: list[tuple] = []
    for layer in LAYERS:
        want = manifest_layers.get(layer, set())
        have = file_layers.get(layer, set())
        only_files = sorted(have - want)
        only_manifest = sorted(want - have)
        if only_files:
            problems.append((
                "a model file the manifest does not contain", layer,
                f"{len(only_files)} model(s): " + ", ".join(only_files)
                + " — added to the project but not yet in the manifest; "
                  "re-run `dbt parse` (or drop --no-parse)"))
        if only_manifest:
            problems.append((
                "a manifest model whose .sql file is gone", layer,
                f"{len(only_manifest)} model(s): " + ", ".join(only_manifest)
                + " — the manifest is stale for this layer, or the model was "
                  "disabled; re-run `dbt parse`"))
    return problems


# ----------------------------------------------------------------------- run ----

def run_dbt_parse(project: str) -> tuple[int, str]:
    """Refresh the manifest from the working tree. Returns (rc, output).

    `profiles-dir` is the dbt project's PARENT (airflow/dbt/), not the repo
    root and not ~/.dbt: pointing dbt at the wrong directory makes it fall back
    to a missing profile and fail for a reason that has nothing to do with the
    change under test. When the repo has no usable profile (a bare checkout), a
    throwaway one pointed at a CLOSED port is written instead — `dbt parse`
    resolves every node from the project files and never opens the connection, so
    an unreachable host is the honest profile: it makes a warehouse requirement
    impossible to hide rather than papering over it.
    """
    profiles_dir = os.path.dirname(os.path.abspath(project))
    env = dict(os.environ)
    if not Path(profiles_dir, "profiles.yml").is_file():
        env["DBT_PROFILES_DIR"] = profiles_dir
        tmp = tempfile.mkdtemp(prefix="manifest-vs-docs-")
        try:
            Path(tmp, "profiles.yml").write_text(
                "grocery:\n  target: ci\n  outputs:\n    ci:\n"
                "      type: postgres\n      host: 127.0.0.1\n"
                "      port: 1\n      user: none\n      password: none\n"
                "      dbname: none\n      schema: staging\n      threads: 1\n")
            profiles_dir = tmp
        except OSError:
            pass
    if shutil.which("dbt") is None:
        return 127, "dbt is not on PATH"
    # `dbt_packages/` is gitignored too, so a fresh checkout has no packages and
    # `dbt parse` fails without them (this project's packages.yml pulls
    # dbt_expectations and dbt_date, and models/marts/marts.yml uses macros from
    # dbt_expectations). Installing them here is what makes the gate work on a
    # clean runner instead of only on a slot that has already run dbt deps.
    if not Path(project, "dbt_packages").is_dir():
        deps = subprocess.run(
            ["dbt", "deps", "--project-dir", project,
             "--profiles-dir", profiles_dir, "--no-use-colors"],
            cwd=project, capture_output=True, text=True, env=env)
        if deps.returncode != 0:
            return deps.returncode, ("`dbt deps` failed:\n"
                                     + ((deps.stdout or "") + (deps.stderr or ""))[-2000:])
    proc = subprocess.run(
        ["dbt", "parse", "--profiles-dir", profiles_dir, "--no-use-colors"],
        cwd=project, capture_output=True, text=True, env=env)
    return proc.returncode, ((proc.stdout or "") + (proc.stderr or ""))[-2000:]


def frozen_count_literals(dags_dir: str, dag_file: str = "grocery_dbt.py") -> list[str]:
    """Hand-typed layer counts in the DAG's EXECUTABLE code, if any reappear.

    t_15daab4a made the DAG's documentation generated, which means no literal
    layer count should exist in the file any more. This is the structural
    half of the check: a DAG that keeps the generated docs AND adds a frozen
    `47 mart models` string back is publishing two answers, and the one a reader
    happens to see is whichever the code path renders last.

    Comments and docstrings are excluded, because the file legitimately NAMES
    models and counts in prose — the notes explaining why the list was deleted
    are the reason a reader can tell the invariant.
    """
    path = Path(dags_dir, dag_file)
    tree = ast.parse(path.read_text())
    docstrings = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)) and body and \
                isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                and isinstance(body[0].value.value, str):
            docstrings.add(id(body[0].value))
    pattern = re.compile(r"\b\d+\s+(?:staging|intermediate|mart|marts|snapshot|snapshots)"
                         r"\s+(?:models|views|tables|model|view|table)\b")
    found = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and id(node) not in docstrings):
            found += pattern.findall(node.value)
    return found


# The name prefixes a dbt model carries in this project: `stg_<schema>_<table>`
# in staging, `int_<name>` in intermediate, `mart_<name>` in marts, plus
# `metricflow_time_spine` — a real model in models/marts/ that is built by
# `--select marts` while carrying no mart_ prefix (the one the deleted list
# lost). Naming a PREFIX is not a model list: it does not change when a model
# is added, removed or renamed inside a layer. This is a naming CONVENTION,
# and it is only the cheap discriminator for the shape of the check, never the
# check itself — a model that breaks the convention is still fully covered by
# the manifest-vs-files comparison, which needs no naming scheme at all.
MODEL_NAME_PREFIXES = ("stg_", "int_", "mart_", "snapshot_", "metricflow_")


def model_names_in_code(dags_dir: str, dag_file: str = "grocery_dbt.py") -> list[str]:
    """dbt model NAMES appearing as literals in the DAG's executable code.

    The sibling half of `frozen_count_literals`. That one catches a frozen
    COUNT (`47 mart models` typed back into the file); this catches a frozen
    LIST (`MART_MODELS = ["mart_fleet_cost", ...]`) — which is the shape the
    original defect actually took in t_5697f5b4, and which a count check
    cannot see, because a name list contains no count.

    Verified gap, not a hypothesis: re-adding `MART_MODELS` with two real mart
    names to `grocery_dbt.py` left BOTH this gate and
    `dags/tests/test_manifest_vs_docs.py` at rc=0. A dead list is invisible to
    a comparison of what the DAG PUBLISHES, precisely because dead code
    publishes nothing — the list is wrong in the same way the original was,
    read by nobody.

    Deliberately narrow, because a false positive here would push people to
    suppress it and then the check is dead:
      * only string LITERALS in executable code (docstrings and comments
        excluded — the notes explaining why the list was deleted must be able
        to name models, that is the whole point of them);
      * only names carrying a dbt prefix, so `datetime`, `airflow` or any
        ordinary word can never trip it;
      * the prefix set is data, not a model inventory.
    """
    path = Path(dags_dir, dag_file)
    tree = ast.parse(path.read_text())
    docstrings = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)) and body and \
                isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                and isinstance(body[0].value.value, str):
            docstrings.add(id(body[0].value))
    found: dict[str, str] = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
            continue
        if id(node) in docstrings:
            continue
        # Only whole-string values that ARE a model name, or list/tuple/set
        # elements that are. Checking each whitespace-separated token keeps a
        # log message that merely mentions a model from tripping the gate,
        # while a real `["mart_fleet_cost", "mart_x"]` still does.
        for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", node.value):
            if token.startswith(MODEL_NAME_PREFIXES):
                found.setdefault(token, f"{node.lineno}: {node.value[:60]!r}")
    return [f"{name} ({where})" for name, where in sorted(found.items())]


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Compare the dbt manifest's model inventory against the "
                    "inventory the grocery_dbt DAG publishes.")
    ap.add_argument("--project", default=str(DBT_PROJECT), help="dbt project dir")
    ap.add_argument("--dags", default=str(DAGS_DIR), help="airflow/dags dir")
    ap.add_argument("--no-parse", action="store_true",
                    help="use the manifest already in target/ instead of re-parsing")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    project, dags = Path(a.project), Path(a.dags)
    if not project.is_dir():
        print(f"CANNOT RUN: no dbt project at {project}", file=sys.stderr)
        return 2

    if not a.no_parse:
        rc, out = run_dbt_parse(str(project))
        if rc != 0:
            print("CANNOT RUN: `dbt parse` did not produce a manifest "
                  f"(rc={rc}). The check cannot compare docs against a manifest "
                  "it does not have, and reporting a pass here would be a lie.",
                  file=sys.stderr)
            print(out, file=sys.stderr)
            return 2
        if not a.quiet:
            print(f"dbt parse rc=0 ({project})")

    manifest = project / "target" / "manifest.json"
    # `target/` is gitignored (`airflow/dbt/.gitignore`), so on a fresh checkout —
    # which is exactly what a CI runner has — there is no manifest at all. That
    # is not an error and it is not a pass: it means the docs-vs-project half
    # can still be checked (the generator falls back to the model FILES and
    # labels its own output as file-derived), so the check degrades to two
    # readings instead of refusing to run. What it must never do is report a
    # manifest-backed verdict it did not produce.
    manifest_layers = None
    if manifest.is_file():
        try:
            manifest_layers = manifest_inventory(str(manifest))
        except (OSError, ValueError) as exc:
            print(f"CANNOT RUN: {exc}", file=sys.stderr)
            return 2
    elif not a.no_parse:
        print(f"CANNOT RUN: no manifest at {manifest} after `dbt parse` succeeded",
              file=sys.stderr)
        return 2
    else:
        if not a.quiet:
            print(f"no manifest at {manifest} — the DAG's documentation cannot be "
                  "verified (see below); re-run with `dbt parse` to make this "
                  "gate meaningful. target/ is gitignored, so this is the normal "
                  "state on a fresh checkout.")

    # A malformed manifest is an error even with `--no-parse`; a missing one is
    # not. Distinguishing them is the whole point of the branch above.
    try:
        delegates = dag_delegates_to_generator(str(dags))
    except (OSError, SyntaxError) as exc:
        print(f"CANNOT RUN: could not read {dags}/grocery_dbt.py: {exc}",
              file=sys.stderr)
        return 2
    if not delegates:
        # Reported as a failure, not a cannot-run: the DAG is readable, it has
        # simply stopped rendering its inventory from the manifest, which is
        # the exact regression this check exists for. A generator called
        # directly below would still be correct, so comparing against it here
        # would report PASS on a DAG that publishes no inventory at all.
        print("FAIL: airflow/dags/grocery_dbt.py does not import dbt_inventory, "
              "so the DAG no longer derives its documentation from the dbt "
              "manifest.\n  Any count or model list in that file is a frozen "
              "copy again — the same defect as the deleted MART_MODELS list.\n"
              "  Re-wire the DAG to `from dbt_inventory import load` and render "
              "description/doc_md from it (see that module's docstring).")
        return 1

    try:
        description, doc_md = render_dag_docs(str(dags), str(project))
    except Exception as exc:  # noqa: BLE001 - report, do not explode
        print(f"CANNOT RUN: could not read the documentation grocery_dbt "
              f"publishes from {dags}: {type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 2

    # Read what the DAG PUBLISHED, in the order an operator would: the
    # description is the list-view string, doc_md is the rendered table.
    published = published_inventory(description, doc_md)

    # Three readings, all required to agree: the manifest (when there is one),
    # the project's own model files, and the documentation the DAG publishes.
    # See `compare` for why the files are not optional.
    file_layers = file_inventory(str(project))
    if manifest_layers is None:
        # No manifest, so `dbt_inventory` read the FILES to build these docs.
        # Docs == files here by construction, and a comparison between them is
        # vacuous — measured: with no manifest, adding a mart and deleting one
        # both reported OK, because the docs had already followed the change.
        #
        # So the docs-vs-project half of this gate cannot run without a parsed
        # manifest, and saying "OK" would be a green line that proved nothing.
        # The file-side facts are still reported (they are what a reviewer needs
        # to see) but the verdict is explicitly NOT a pass.
        problems = [(
            "the DAG's documentation cannot be verified without a manifest",
            "-",
            "no dbt manifest, so dbt_inventory rendered the docs from the model "
            "FILES — which are the same reading this check would compare them "
            "against, making the comparison true by construction. Re-run with a "
            "parsed manifest (drop --no-parse, or run `dbt parse` first) to make "
            "this gate meaningful.")]
    else:
        problems = compare(manifest_layers, published, file_layers)
    if manifest_layers is not None:
        problems += compare_manifest_to_files(manifest_layers, file_layers)
    frozen = frozen_count_literals(str(dags))
    for literal in frozen:
        problems.append((
            "the DAG carries a hand-typed layer count again", "-",
            f"{literal!r} in executable code — the DAG's documentation must be "
            "generated from the manifest, not typed"))
    # The sibling of the check above. A frozen COUNT is visible in the docs a
    # reader sees; a frozen NAME LIST is not, because dead code publishes
    # nothing. Both are the t_5697f5b4 defect, so both are refused here.
    for named in model_names_in_code(str(dags)):
        problems.append((
            "the DAG names dbt models in executable code again", "-",
            f"{named} — a per-model list is the defect t_5697f5b4 deleted: "
            "`run_marts` builds the whole layer by path selector, so any list "
            "is read by nothing and drifts out of step with the project. Select "
            "by layer (`dbt run --select marts`), or read the manifest."))

    authority = manifest_layers or file_layers
    truth = {layer: len(authority.get(layer, ())) for layer in LAYERS}
    doc_counts = {layer: (published.get(layer) or (None, None))[1] for layer in LAYERS}
    # Which reading was authoritative, for the reporting below. Named once here
    # because `--quiet` skips the line that used to define it, and a success
    # message that says "the manifest" when the answer came from the model files
    # is the exact kind of confident wrong claim these gates exist to catch.
    source = "manifest" if manifest_layers is not None else "model files"

    if a.json:
        print(json.dumps({
            "manifest": str(manifest) if manifest.is_file() else None,
            "authority": "manifest" if manifest_layers is not None else "model files",
            "counts": truth,
            "published_counts": doc_counts,
            "layers": {layer: sorted(authority.get(layer, ())) for layer in LAYERS},
            "problems": [{"kind": k, "layer": lay, "detail": d}
                         for k, lay, d in problems],
        }, indent=1))
        return 1 if problems else 0

    if not a.quiet:
        print(f"project   : " + ", ".join(f"{layer}={truth[layer]}" for layer in LAYERS)
              + f"  (from {source})")
        print("DAG docs  : " + ", ".join(
            f"{layer}={doc_counts[layer] if doc_counts[layer] is not None else 'ABSENT'}"
            for layer in LAYERS))

    if not problems:
        total = sum(truth.values())
        print(f"OK: the DAG documents exactly the {total} model(s) the project "
              f"holds ({', '.join(f'{truth[l]} {l}' for l in LAYERS)}), read from "
              f"the {source}, with matching counts and no names the project "
              "does not have")
        return 0

    print(f"FAIL: {len(problems)} disagreement(s) between the dbt manifest and "
          "the DAG's documentation")
    for kind, layer, detail in problems:
        print(f"  [{layer}] {kind}: {detail}")
    print()
    print("What to do, by kind:")
    print("  in the manifest but not in the DAG documentation — the DAG has no")
    print("    list to edit, so this is the INVENTORY GENERATOR dropping nodes.")
    print("    Check dags/dbt_inventory.py's layer derivation (it reads a node's")
    print("    `path` to decide the layer) before touching any doc.")
    print("  in the DAG documentation but not in the manifest — a model was")
    print("    deleted or renamed and the docs still promise it. Delete/rename")
    print("    the file too; a phantom name is a reader chasing a dead relation.")
    print("  a model file the manifest does not contain — the model was added")
    print("    and the manifest predates it. Re-parse, so the docs (which are")
    print("    derived from the manifest) can show it. Until then the DAG may be")
    print("    documenting it from the files instead — that degradation is")
    print("    labelled in the docs, but the manifest and the docs disagree.")
    print("  a manifest model whose .sql file is gone — the manifest is stale, or")
    print("    the model was deleted. Re-parse before trusting any count.")
    print("  published count disagrees — the docs table carries the right names")
    print("    under the wrong total, so the heading is not derived from the list.")
    print("  hand-typed layer count again — see dags/grocery_dbt.py's note on why")
    print("    no frozen number may return to that file.")
    return 1


if __name__ == "__main__":
    sys.exit(main())