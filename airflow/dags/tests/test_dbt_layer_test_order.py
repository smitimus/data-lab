#!/usr/bin/env python3
"""
Layer test-order tests for support_dbt.py (t_d6241414)
======================================================
Run INSIDE the airflow-worker container (needs airflow + the dags dir and the
dbt project on disk):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_layer_test_order.py

No pytest required — plain asserts, exit code 0 = pass. Paths are overridable so
the suite can be pointed at a candidate tree (DAGS_DIR, DBT_PROJECT).

THE DEFECT THIS EXISTS FOR
--------------------------
dbt binds a generic (yaml) test to the FILE that declares it: the test node's fqn
is built from that yml's path, so `dbt test --select staging` matches every test
declared under `models/staging/` — whatever model the test actually targets. In
this project every intermediate and mart column test used to be declared in
`models/staging/staging.yml`, so the staging test step selected the WHOLE suite,
and each test whose target the layer had not built yet failed with `relation …
does not exist`. `support_dbt` gates `run_intermediate`/`run_marts` behind that
step, so a slot holding only `raw_*` could never finish a run (test/107,
2026-12-07, data-lab b40b334).

There is a second, quieter half: dbt's EAGER INDIRECT SELECTION pulls a singular
test in when ANY model it refs is selected. A directory split alone therefore
still lets a singular test that reads staging AND intermediate into the staging
step. The shipped fix also tags each singular test by the deepest layer it reads
(`post_intermediate` / `post_marts`) and has every pre-mart step exclude the tags
above its own layer.

This suite asserts the PROPERTY, not the mechanism: for every test step, nothing
it can select may reference a model that is not built by the time it runs. It
reads the yml files, the singular tests and the DAG — no database, no manifest —
so it runs on a fresh checkout and cannot be vacuously green against an empty
manifest. Case 2b models BOTH ways dbt selects a test (the declaring file's path,
and the target model via eager indirect selection), because the incident was the
first one and the tag mechanism exists for the second.

Cases:
  1a every model a layer's yml documents is a .sql in that same layer directory
  1b every model .sql on disk is documented (in its own layer's yml, per 1a)
  1c no model is documented twice (a second entry is how a test escapes its layer)
  2a every test step's selectors are shapes this suite can resolve (fail closed:
     a selector shape it cannot read would otherwise pass silently)
  2b no test step can select a test whose target model is not built yet — the
     property the incident violated
  2c every layer's yml is selected by exactly one test step (no orphan yml, and
     no layer tested at two steps)
  2d no test step is vacuous (it selects at least one test)
  3  every singular test under tests/ is selected by some test step (an assertion
     no step runs is dead — the t_77692c68 class, where grocery tests sat in no
     DAG selection at all)
"""
from __future__ import annotations

import importlib.util
import os
import re
import sys
from collections import deque

import yaml

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
DBT_PROJECT = os.environ.get("DBT_PROJECT", "/opt/airflow/dbt/support")
MODELS_DIR = os.path.join(DBT_PROJECT, "models")
TESTS_DIR = os.path.join(DBT_PROJECT, "tests")
DAG_FILE = os.path.join(DAGS_DIR, "support_dbt.py")

# Airflow's DagBag puts the DAG file's own directory on sys.path before loading it
# (the DAG imports `pipeline_dag` by bare module name); a candidate tree's copy
# must win over anything sitting alongside, so prepend.
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

REF_RE = re.compile(r"ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
CONFIG_RE = re.compile(r"config\s*\(([^)]*)\)", re.S)
TAGS_RE = re.compile(r"tags\s*=\s*\[([^\]]*)\]")
TAG_TOKEN_RE = re.compile(r"['\"]([A-Za-z0-9_]+)['\"]")
DBT_RUN_RE = re.compile(r"\bdbt\s+run\b")
DBT_TEST_RE = re.compile(r"\bdbt\s+test\b")

PASS: list[str] = []
FAIL: list[str] = []


class Unresolvable(Exception):
    """A selector shape this suite cannot resolve — reported, never ignored."""


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def rel(path):
    return os.path.relpath(path, DBT_PROJECT)


def load(path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec and spec.loader, f"cannot load {path}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------- the tree ----

def layers_on_disk():
    """Layer name → directory, from the project's own model directories."""
    return {name: os.path.join(MODELS_DIR, name)
            for name in sorted(os.listdir(MODELS_DIR))
            if os.path.isdir(os.path.join(MODELS_DIR, name))}


def models_on_disk(layers):
    """Model name → layer, for every `.sql` under models/<layer>/."""
    return {fn[:-4]: layer
            for layer, path in layers.items()
            for fn in sorted(os.listdir(path)) if fn.endswith(".sql")}


def yml_entries(layers):
    """[(layer, yml_path, entry)] — every `models:` entry in every layer yml.

    Parsed, not scraped: a column named `name` would fool a regex, and dbt binds
    the `models:` block, so this reads the same block dbt does.
    """
    out = []
    for layer, path in layers.items():
        for fn in sorted(os.listdir(path)):
            if not fn.endswith((".yml", ".yaml")):
                continue
            full = os.path.join(path, fn)
            with open(full) as fh:
                for doc in yaml.safe_load_all(fh):
                    if not isinstance(doc, dict):
                        continue
                    for entry in doc.get("models") or []:
                        if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                            out.append((layer, full, entry))
    return out


def count_tests(entry):
    """How many test entries a model declaration carries (model + columns)."""
    n = len(entry.get("tests") or []) + len(entry.get("data_tests") or [])
    for col in entry.get("columns") or []:
        if isinstance(col, dict):
            n += len(col.get("tests") or []) + len(col.get("data_tests") or [])
    return n


def entry_tags(entry):
    """Tags on a model declaration's own `config: tags:` block (none today)."""
    return set((entry.get("config") or {}).get("tags") or [])


def singular_tests():
    """Singular test name → {'refs': {model…}, 'tags': {tag…}}."""
    out = {}
    if not os.path.isdir(TESTS_DIR):
        return out
    for fn in sorted(os.listdir(TESTS_DIR)):
        if not fn.endswith(".sql"):
            continue
        with open(os.path.join(TESTS_DIR, fn)) as fh:
            sql = fh.read()
        tags = set()
        for call in CONFIG_RE.findall(sql):
            for group in TAGS_RE.findall(call):
                tags |= set(TAG_TOKEN_RE.findall(group))
        out[fn[:-4]] = {"refs": set(REF_RE.findall(sql)), "tags": tags}
    return out


# --------------------------------------------------------- dbt selectors ------

def command_parts(bash_command):
    """(select tokens, exclude tokens) of a dbt command, in order."""
    toks = bash_command.split()
    select, exclude = [], []
    for want, bucket in (("--select", select), ("--exclude", exclude)):
        for i, tok in enumerate(toks):
            if tok != want:
                continue
            for nxt in toks[i + 1:]:
                if nxt.startswith("--"):
                    break
                bucket.append(nxt)
    return select, exclude


def model_selected(selector, model, layer):
    """Does this selector reach `model`, which lives in `layer`?

    Only the shapes this DAG is allowed to use are resolvable. Anything with a
    graph operator, a wildcard, or a method whose universe is not the model set
    raises: a selector this suite cannot read must not pass by default.
    """
    if selector != selector.strip("+"):
        raise Unresolvable(f"graph operator in {selector!r}")
    if selector == "path:tests":
        return False            # a TEST selector; see test_named_by
    if selector.startswith("path:"):
        want = selector[len("path:"):].strip("/")
        if want.startswith("models/"):
            return want == f"models/{layer}"
        raise Unresolvable(f"path outside models/: {selector!r}")
    if selector.startswith("source:"):
        return False            # source tests hang off source nodes, not models
    if selector.startswith("fqn:"):
        parts = selector[len("fqn:"):].strip("/").split("/")
        return bool(parts) and parts[-1] == layer
    if selector.startswith(("tag:", "config.", "test_name:", "test_type:",
                            "exposure:", "metric:", "semantic_model:",
                            "saved_query:", "result:")):
        raise Unresolvable(f"selector method this suite cannot resolve: {selector!r}")
    if "*" in selector:
        raise Unresolvable(f"wildcard selector: {selector!r}")
    # dbt's default method for a bare token: an fqn or path match.
    return selector in (model, layer)


def test_named_by(selector):
    """Selectors that can name a TEST node directly."""
    if selector != selector.strip("+"):
        raise Unresolvable(f"graph operator in {selector!r}")
    if selector == "path:tests":
        return "all"
    if selector.startswith("tag:"):
        return selector[len("tag:"):]
    if selector.startswith(("path:", "source:")):
        return None
    if selector.startswith(("config.", "test_name:", "test_type:")):
        raise Unresolvable(f"selector method this suite cannot resolve: {selector!r}")
    return None


def selected(select, exclude, models, singular, yaml_tests):
    """Resolve one dbt test command to (models, [test node…]).

    A test node here is (kind, name, refs, n_tests): semantically "these relations
    must exist when this node runs".
    """
    excluded_tags = set()
    for sel in exclude:
        if not sel.startswith("tag:"):
            raise Unresolvable(f"exclude shape this suite cannot resolve: {sel!r}")
        excluded_tags.add(sel[len("tag:"):])

    wanted_tags = set()
    take_all_singular = False
    for sel in select:
        named = test_named_by(sel)
        if named == "all":
            take_all_singular = True
        elif named is not None:
            wanted_tags.add(named)

    picked = set()
    for model, layer in models.items():
        if any(model_selected(sel, model, layer) for sel in select):
            picked.add(model)
    # Fail closed on anything that names nothing this suite knows about: a typo,
    # or a selector aimed at test nodes by name.
    for sel in select:
        if sel == "path:tests" or sel.startswith(("path:", "source:", "tag:", "fqn:")):
            continue
        if not any(model_selected(sel, model, layer) for model, layer in models.items()):
            raise Unresolvable(f"selector {sel!r} matches no model and no layer")

    nodes = []
    for layer, _yml, entry in yaml_tests:
        # A yaml test is selected TWO ways, and both must be modelled here:
        #   * by the FILE that declares it — dbt's fqn for a test node starts with
        #     the declaring yml's directory, which is the whole incident: a mart
        #     test written in models/staging/staging.yml was selected by
        #     `--select path:models/staging` whatever model it targeted;
        #   * by its TARGET MODEL — eager indirect selection, which is how a
        #     correctly-placed test follows its model.
        declared_here = any(model_selected(sel, entry["name"], layer) for sel in select)
        if not (declared_here or entry["name"] in picked):
            continue
        if entry_tags(entry) & excluded_tags:
            continue
        nodes.append(("yaml", entry["name"], {entry["name"]}, count_tests(entry)))
    for name, spec in sorted(singular.items()):
        # eager indirect selection: in when ANY model it refs was selected, OR it
        # was named directly (path:tests / tag:…)
        if not (spec["refs"] & picked or take_all_singular or spec["tags"] & wanted_tags):
            continue
        if spec["tags"] & excluded_tags:
            continue
        nodes.append(("singular", name, spec["refs"], 1))
    return picked, nodes


# ------------------------------------------------------------- the DAG --------

def task_graph(dag):
    return {t.task_id: set(t.downstream_task_ids) for t in dag.tasks}


def reachable(downstream, start, goal):
    seen, queue = set(), deque([start])
    while queue:
        node = queue.popleft()
        if node in seen:
            continue
        seen.add(node)
        if node == goal:
            return True
        for nxt in downstream.get(node, ()):
            if nxt not in seen:
                queue.append(nxt)
    return False


def main():
    layers = layers_on_disk()
    models = models_on_disk(layers)
    entries = yml_entries(layers)
    singular = singular_tests()

    dag = load(DAG_FILE, "support_dbt_layer_order").dag
    downstream = task_graph(dag)

    # ------------------------------------------------------------------
    # 1. one layer per directory — the boundary the selection depends on
    # ------------------------------------------------------------------
    mislaid = []
    for layer, yml, entry in entries:
        actual = models.get(entry["name"])
        if actual != layer:
            mislaid.append(
                f"{entry['name']} documented in {rel(yml)} but its .sql is "
                + (f"in models/{actual}/" if actual else "on no layer"))
    check("1a every documented model is a .sql in the same layer directory",
          not mislaid,
          f"{mislaid} — move the entry into its own layer's yml; a test is"
          f" selected by the file it is declared in")

    declared = {}
    for layer, yml, entry in entries:
        declared.setdefault(entry["name"], []).append(rel(yml))
    undocumented = sorted(m for m in models if m not in declared)
    check("1b every model .sql is documented", not undocumented,
          f"no yml entry: {undocumented}")

    twice = sorted((name, files) for name, files in declared.items() if len(files) > 1)
    check("1c no model is documented twice", not twice,
          f"{twice} — a second entry is how a test escapes its layer")

    # The layer a relation lives in, whether documented or not.
    model_layer = dict(models)

    # ------------------------------------------------------------------
    # 2. selection: a step may only select tests of relations it has built
    # ------------------------------------------------------------------
    run_tasks, test_tasks = {}, {}
    for task in dag.tasks:
        cmd = getattr(task, "bash_command", "") or ""
        if DBT_RUN_RE.search(cmd):
            run_tasks[task.task_id] = command_parts(cmd)
        elif DBT_TEST_RE.search(cmd):
            test_tasks[task.task_id] = command_parts(cmd)

    unresolvable, layer_run_task = [], {}
    for task_id, (select, _exclude) in sorted(run_tasks.items()):
        for layer in layers:
            try:
                hit = any(model_selected(sel, model, layer)
                          for sel in select for model in models)
            except Unresolvable as exc:
                unresolvable.append(f"{task_id}: {exc}")
                hit = False
            if hit:
                layer_run_task[layer] = task_id

    built_before = {}
    for task_id, (select, exclude) in sorted(test_tasks.items()):
        if select and all(sel.startswith("source:") for sel in select):
            # The raw-layer contract gate: source nodes only, no model tests. It
            # has no layer to be ordered against, so 2c/2d do not apply to it.
            continue
        try:
            _picked, nodes = selected(select, exclude, models, singular, entries)
        except Unresolvable as exc:
            unresolvable.append(f"{task_id}: {exc}")
            continue
        built = {layer for layer, runner in layer_run_task.items()
                 if reachable(downstream, runner, task_id)}
        built_before[task_id] = (built, nodes)

    check("2a every test step's selectors are resolvable by this suite",
          not unresolvable, str(sorted(set(unresolvable))) +
          " — teach this suite the shape, or select by `path:models/<layer>`")

    unbuilt = []
    for task_id, (built, nodes) in sorted(built_before.items()):
        for kind, name, refs, _n in nodes:
            late = sorted(f"{r} [{model_layer.get(r, 'unknown')}]" for r in refs
                          if model_layer.get(r) not in built)
            if late:
                unbuilt.append(f"{task_id} → {kind} {name} reads {late}")
    check("2b no test step can select a test for a model it has not built yet",
          not unbuilt,
          f"{unbuilt} — tag such a test by the deepest layer it reads"
          f" (`post_<layer>`) and exclude that tag from the earlier step")

    selected_ymls = {}
    for task_id, (select, _exclude) in sorted(test_tasks.items()):
        for layer, yml, entry in entries:
            try:
                hit = any(model_selected(sel, entry["name"], layer) for sel in select)
            except Unresolvable:
                continue
            if hit:
                selected_ymls.setdefault(yml, set()).add(task_id)
    all_ymls = {yml for _l, yml, _e in entries}
    orphan_yml = sorted(rel(y) for y in all_ymls if y not in selected_ymls)
    double_yml = sorted(rel(y) for y, t in selected_ymls.items() if len(t) > 1)
    check("2c every layer yml is selected by exactly one test step",
          not orphan_yml and not double_yml,
          f"orphan={orphan_yml} double={double_yml}")

    empty_steps = sorted(t for t, (_b, nodes) in built_before.items() if not nodes)
    check("2d no test step is vacuous (it selects at least one test)",
          not empty_steps, str(empty_steps))

    # ------------------------------------------------------------------
    # 3. no singular test is dead: some step has to run it
    # ------------------------------------------------------------------
    seen_singular = {name for _t, (_b, nodes) in built_before.items()
                     for kind, name, _r, _n in nodes if kind == "singular"}
    dead = sorted(set(singular) - seen_singular)
    check("3 every singular test under tests/ is selected by some test step",
          not dead, f"never selected: {dead}")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
