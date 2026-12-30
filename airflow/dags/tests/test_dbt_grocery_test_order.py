#!/usr/bin/env python3
"""
Test-selection order for grocery_dbt.py — the grocery half of
test_dbt_layer_test_order.py (t_3e6f304e)
=============================================================

Run INSIDE the airflow-worker container (needs airflow + the dags dir and the
dbt project on disk):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_grocery_test_order.py

No pytest required — plain asserts, exit code 0 = pass. Paths are overridable so
the suite can be pointed at a candidate tree (DAGS_DIR, DBT_PROJECT).

THE DEFECT THIS EXISTS FOR
--------------------------
On a fresh pr sandbox (pr-2/141, 2026-12-14) the first grocery pipeline run
failed in `dbt_test_snapshots` with

    Database Error in test assert_mart_labor_cost_as_of_no_fanout:
    relation "mart.mart_employee_cost" does not exist

because dbt's EAGER INDIRECT SELECTION pulls a singular test in when ANY model
it refs is selected — not only when its own target is. The task ran
`dbt test --select path:snapshots`; `assert_mart_labor_cost_as_of_no_fanout`
refs `snap_employees` (a snapshot) AND `mart_employee_cost` /
`mart_labor_cost_as_of` (marts), so it was selected by the snapshot step, which
is a sibling of `run_marts`, not downstream of it. `run_marts` built the marts
23 s later. The test already carried `tags=['post_marts']`; the step simply did
not exclude the tag the way `dbt_test_sources` and `dbt_test_staging` do.

The contract (airflow/dbt/grocery/AGENTS.md, Testing): a singular test that
refs a mart carries `tags=['post_marts']`; every pre-mart step excludes that
tag; `dbt_test_marts` selects `marts tag:post_marts` after run_marts. This
suite asserts the PROPERTY — for every dbt test step, nothing it can select
may reference a model (or snapshot) that is not built by the time that step
runs — across ALL grocery test steps, not just the one that broke. It reads
the yml files, the singular tests and the DAG; no database, no manifest.

Cases:
  1a every run/snapshot/test step's selectors are shapes this suite can resolve
     (fail closed: an unreadable selector would otherwise pass silently)
  1b every model/snapshot a selected test refs exists in the layer map
  2a every layer is built by exactly one dbt run/snapshot task
  2b no test step can select a test whose ref's layer is not built before it
     — the property the incident violated (both dbt selection ways modelled:
     the declaring yml's path, and eager indirect selection by ANY ref'd model,
     including a generic test's `to: ref(...)` parent)
  2c the incident is pinned: assert_mart_labor_cost_as_of_no_fanout is selected
     by dbt_test_marts and NOT by dbt_test_snapshots
  2d the snapshot step is not vacuous: it still selects the two singular
     snapshot structural tests (the exclude removed the post_marts test, not
     the snapshots' own assertions)
  2e dbt_test_staging selects no test DECLARED outside models/staging — the
     generic-test half (path excludes), pinned because a relationship test
     declared in marts.yml but pointing `to: ref('stg_locations')` is dragged
     into the staging step by eager indirect selection (pr-2/141, 2026-12-15)
  3a every singular test that refs a mart carries tag post_marts
  3b every singular test tagged post_marts is selected by some test step
  3c every singular test under tests/ is selected by some test step (the support
     twin's case 3): a singular test whose only refs are models no step's
     selector reaches — e.g. an intermediate model, which is neither `staging`
     nor a `marts` model — is dead unless it carries a tag, and 3b cannot see it
     (t_4f09260b: assert_customer_household_grain_is_honest refs only
     int_customer_household and carried no tag, so no dbt test step ever ran it)
  3d every source-only singular test (no model refs, reads `source()`) is
     selected by dbt_test_sources. dbt's eager indirect selection pulls a test
     in off its SOURCE parents too, so `--select source:*` runs it before any
     layer is built; the suite models that edge rather than skipping the
     source step (t_c44e95bd, assert_raw_trading_day_has_a_punch_stream).
"""
from __future__ import annotations

import importlib.util
import os
import re
import sys
from collections import deque

import yaml

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
DBT_PROJECT = os.environ.get("DBT_PROJECT", "/opt/airflow/dbt/grocery")
MODELS_DIR = os.path.join(DBT_PROJECT, "models")
SNAPSHOTS_DIR = os.path.join(DBT_PROJECT, "snapshots")
TESTS_DIR = os.path.join(DBT_PROJECT, "tests")
DAG_FILE = os.path.join(DAGS_DIR, "grocery_dbt.py")

if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

REF_RE = re.compile(r"ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
# `source('raw_pos', 'transactions')` → 'raw_pos.transactions'. A singular test
# whose only parents are source nodes is selected by `source:*` through dbt's
# eager indirect selection (its parent_map lists the source), the same way a
# yml source test is; the model-ref path below cannot see that edge.
SOURCE_RE = re.compile(
    r"source\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*,\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
CONFIG_RE = re.compile(r"config\s*\(([^)]*)\)", re.S)
TAGS_RE = re.compile(r"tags\s*=\s*\[([^\]]*)\]")
TAG_TOKEN_RE = re.compile(r"['\"]([A-Za-z0-9_]+)['\"]")
DBT_RUN_RE = re.compile(r"\bdbt\s+run\b")
DBT_SNAPSHOT_RE = re.compile(r"\bdbt\s+snapshot\b")
DBT_TEST_RE = re.compile(r"\bdbt\s+test\b")

INCIDENT_TEST = "assert_mart_labor_cost_as_of_no_fanout"
SNAPSHOT_STRUCTURAL_TESTS = {
    "assert_snapshots_one_current_row_per_key",
    "assert_snapshot_windows_do_not_overlap",
}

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
    """Layer name → directory. Model layers from models/, plus snapshots/."""
    layers = {name: os.path.join(MODELS_DIR, name)
              for name in sorted(os.listdir(MODELS_DIR))
              if os.path.isdir(os.path.join(MODELS_DIR, name))
              and any(f.endswith(".sql") for f in os.listdir(os.path.join(MODELS_DIR, name)))}
    if os.path.isdir(SNAPSHOTS_DIR) and any(
            f.endswith(".sql") for f in os.listdir(SNAPSHOTS_DIR)):
        layers["snapshots"] = SNAPSHOTS_DIR
    return layers


def models_on_disk(layers):
    """Model name → layer, for every `.sql` under the layer directories."""
    return {fn[:-4]: layer
            for layer, path in layers.items()
            for fn in sorted(os.listdir(path)) if fn.endswith(".sql")}


def yml_entries(layers):
    """[(layer, yml_path, entry)] — every `models:` entry in a MODEL layer yml.

    snapshots.yml declares `snapshots:` entries, a different block, and its
    schema tests hang off snapshot nodes, so they are read by the singular-test
    path (snapshot files) plus the model entries below.
    """
    out = []
    for layer, path in layers.items():
        if layer == "snapshots":
            continue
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


def entry_tags(entry):
    return set((entry.get("config") or {}).get("tags") or [])


def entry_refs(entry):
    """Every relation a generic (yml) test entry depends on: the model under
    test AND any `to: ref(...)` / ref() inside its test config. dbt's eager
    indirect selection pulls a test in when ANY of those parents is selected."""
    refs = {entry["name"]}
    refs |= set(REF_RE.findall(yaml.safe_dump(entry)))
    return refs


def singular_tests():
    """Singular test name → {'refs': {model…}, 'source_refs': {'schema.table'…},
    'tags': {tag…}}."""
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
        out[fn[:-4]] = {
            "refs": set(REF_RE.findall(sql)),
            "source_refs": {f"{s}.{t}" for s, t in SOURCE_RE.findall(sql)},
            "tags": tags,
        }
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
    """Does this selector reach model `model` living in `layer`?"""
    if selector != selector.strip("+"):
        raise Unresolvable(f"graph operator in {selector!r}")
    if selector.startswith("source:"):
        return False                      # source nodes, not models
    if selector == "path:snapshots":
        return layer == "snapshots"
    if selector.startswith("path:"):
        want = selector[len("path:"):].strip("/")
        if want.startswith("models/"):
            return want == f"models/{layer}"
        raise Unresolvable(f"path outside models/ or snapshots: {selector!r}")
    if selector.startswith(("tag:", "config.", "test_name:", "test_type:",
                            "exposure:", "metric:", "semantic_model:",
                            "saved_query:", "result:")):
        raise Unresolvable(f"selector method this suite cannot resolve here: {selector!r}")
    if " " in selector or "*" in selector:
        raise Unresolvable(f"wildcard or compound selector: {selector!r}")
    # bare token: dbt default method — an fqn or path match; the DAG uses the
    # layer name (staging / intermediate / marts)
    return selector in (model, layer)


def test_named_by(selector):
    """Selectors that can name a TEST node directly."""
    if selector != selector.strip("+"):
        raise Unresolvable(f"graph operator in {selector!r}")
    if selector == "path:tests":
        return "all"
    if selector.startswith("tag:"):
        return selector[len("tag:"):]
    if selector.startswith(( "path:", "source:")):
        return None
    if selector.startswith(("config.", "test_name:", "test_type:")):
        raise Unresolvable(f"selector method this suite cannot resolve: {selector!r}")
    return None


def selected(select, exclude, models, singular, yaml_tests):
    """Resolve one dbt test command to (picked models, [test node…]).

    A test node is (kind, name, refs, declared_layer); `refs` are the relations
    that must exist when the node runs, and `declared_layer` is the model layer
    whose yml declares a generic test (None for a singular test under tests/).
    """
    excluded_tags = set()
    excluded_layers = set()
    for sel in exclude:
        if sel.startswith("tag:"):
            excluded_tags.add(sel[len("tag:"):])
        elif sel.startswith("path:"):
            want = sel[len("path:"):].strip("/")
            if not want.startswith("models/") or "/" in want[len("models/"):] \
                    or "*" in want or sel != sel.strip("+"):
                raise Unresolvable(f"exclude path shape this suite cannot resolve: {sel!r}")
            excluded_layers.add(want[len("models/"):])
        else:
            raise Unresolvable(f"exclude shape this suite cannot resolve: {sel!r}")

    wanted_tags = set()
    take_all_singular = False
    for sel in select:
        named = test_named_by(sel)
        if named == "all":
            take_all_singular = True
        elif named is not None:
            wanted_tags.add(named)

    # `source:*` / `source:<schema>` / `source:<schema>.<table>` select the tests
    # whose parent_map names that source (dbt eager indirect selection), exactly
    # as they select the `not_null`/`unique` tests declared under a source. A
    # singular test with a `source()` call and no `ref()` is the same node shape
    # and is modelled here; the shapes this suite cannot resolve fail closed.
    source_sels = []
    for sel in select:
        if not sel.startswith("source:"):
            continue
        pat = sel[len("source:"):]
        if not pat or "+" in pat or "*" in pat.strip("*"):
            raise Unresolvable(f"source selector shape this suite cannot resolve: {sel!r}")
        source_sels.append(pat)

    def source_selected(source_refs):
        for pat in source_sels:
            if pat == "*":
                return True
            if "." in pat:
                if pat in source_refs:
                    return True
            elif any(ref.startswith(pat + ".") for ref in source_refs):
                return True
        return False

    model_sels = [sel for sel in select
                  if test_named_by(sel) is None and not sel.startswith("source:")]
    picked = set()
    for sel in model_sels:
        for model, layer in models.items():
            if model_selected(sel, model, layer):
                picked.add(model)
    for sel in model_sels:
        if not any(model_selected(sel, model, layer) for model, layer in models.items()):
            raise Unresolvable(f"selector {sel!r} matches no model and no layer")

    nodes = []
    for layer, _yml, entry in yaml_tests:
        refs = entry_refs(entry)
        declared_here = any(model_selected(sel, entry["name"], layer) for sel in model_sels)
        if not (declared_here or refs & picked):
            continue
        if entry_tags(entry) & excluded_tags or layer in excluded_layers:
            continue
        nodes.append(("yaml", entry["name"], refs, layer))
    for name, spec in sorted(singular.items()):
        if not (spec["refs"] & picked
                or (spec["source_refs"] and source_selected(spec["source_refs"]))
                or take_all_singular
                or spec["tags"] & wanted_tags):
            continue
        if spec["tags"] & excluded_tags:
            continue
        nodes.append(("singular", name, spec["refs"], None))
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

    dag = load(DAG_FILE, "grocery_dbt_test_order").dag
    downstream = task_graph(dag)

    run_tasks, test_tasks = {}, {}
    for task in dag.tasks:
        cmd = getattr(task, "bash_command", "") or ""
        if DBT_RUN_RE.search(cmd) or DBT_SNAPSHOT_RE.search(cmd):
            run_tasks[task.task_id] = command_parts(cmd)
        elif DBT_TEST_RE.search(cmd):
            test_tasks[task.task_id] = command_parts(cmd)

    unresolvable = []
    layer_run_tasks = {}
    for task_id, (select, _exclude) in sorted(run_tasks.items()):
        for layer in layers:
            try:
                hit = any(model_selected(sel, model, layer)
                          for sel in select for model in models)
            except Unresolvable as exc:
                unresolvable.append(f"{task_id}: {exc}")
                continue
            if hit:
                layer_run_tasks.setdefault(layer, []).append(task_id)

    built_before = {}
    selected_names = {}
    for task_id, (select, exclude) in sorted(test_tasks.items()):
        try:
            _picked, nodes = selected(select, exclude, models, singular, entries)
        except Unresolvable as exc:
            unresolvable.append(f"{task_id}: {exc}")
            continue
        built = {layer for layer, runners in layer_run_tasks.items()
                 if any(reachable(downstream, runner, task_id) for runner in runners)}
        built_before[task_id] = (built, nodes)
        selected_names[task_id] = {name for _kind, name, _refs, _decl in nodes}

    check("1a every test step's selectors are resolvable by this suite",
          not unresolvable, str(sorted(set(unresolvable))) +
          " — teach this suite the shape, or select by `path:models/<layer>`")

    unknown = []
    for task_id, (_built, nodes) in sorted(built_before.items()):
        for kind, name, refs, _decl in nodes:
            for r in sorted(refs):
                if r not in models:
                    unknown.append(f"{task_id} → {kind} {name} refs {r} (not a model/snapshot on disk)")
    check("1b every model/snapshot a selected test refs exists in the layer map",
          not unknown, str(sorted(set(unknown))))

    doubles = sorted((layer, t) for layer, t in layer_run_tasks.items() if len(t) > 1)
    unbuilt_layers = sorted(set(layers) - set(layer_run_tasks))
    check("2a every layer is built by exactly one dbt run/snapshot task",
          not doubles and not unbuilt_layers,
          f"missing={unbuilt_layers} doubled={doubles}")

    unbuilt = []
    for task_id, (built, nodes) in sorted(built_before.items()):
        for kind, name, refs, _decl in nodes:
            late = sorted(f"{r} [{models.get(r, 'unknown')}]" for r in refs
                          if models.get(r) not in built)
            if late:
                unbuilt.append(f"{task_id} → {kind} {name} reads {late}")
    check("2b no test step can select a test for a model it has not built yet",
          not unbuilt,
          f"{unbuilt} — tag such a test by the deepest layer it reads "
          f"(`post_marts`) and exclude that tag from the earlier step")

    check(f"2c {INCIDENT_TEST} is selected by dbt_test_marts, not dbt_test_snapshots",
          INCIDENT_TEST in selected_names.get("dbt_test_marts", set())
          and INCIDENT_TEST not in selected_names.get("dbt_test_snapshots", set())
          and INCIDENT_TEST not in selected_names.get("dbt_test_staging", set()),
          "snapshots=" + str(sorted(selected_names.get("dbt_test_snapshots", set())))
          + " marts=" + str(sorted(selected_names.get("dbt_test_marts", set()))))

    snap_selected = selected_names.get("dbt_test_snapshots", set())
    missing_structural = sorted(SNAPSHOT_STRUCTURAL_TESTS - snap_selected)
    check("2d dbt_test_snapshots still selects the snapshot structural tests",
          not missing_structural,
          f"missing {missing_structural} — the exclude must not empty the step")

    staging_nodes = built_before.get("dbt_test_staging", (set(), []))[1]
    foreign = sorted(f"{name} [declared in models/{decl}]"
                     for kind, name, _refs, decl in staging_nodes
                     if kind == "yaml" and decl != "staging")
    check("2e dbt_test_staging selects no test declared outside models/staging",
          not foreign,
          f"{foreign} — exclude path:models/marts path:models/intermediate; a yml "
          f"test declared in marts.yml but pointing to: ref('stg_...') is "
          f"dragged into the staging step by eager indirect selection")

    untagged = sorted(name for name, spec in singular.items()
                      if any(models.get(r) == "marts" for r in spec["refs"])
                      and "post_marts" not in spec["tags"])
    check("3a every singular test that refs a mart carries tag post_marts",
          not untagged, f"untagged: {untagged}")

    selected_singular = {name for names in selected_names.values() for name in names}
    dead = sorted(name for name, spec in singular.items()
                  if "post_marts" in spec["tags"] and name not in selected_singular)
    check("3b every singular test tagged post_marts is selected by some test step",
          not dead, f"never selected: {dead}")

    # 3c is the SUPPORT TWIN's case 3 (test_dbt_layer_test_order.py): 3b only
    # catches a tagged test no step runs. A singular test with NO tag whose only
    # refs are models outside every selector's reach (e.g. an intermediate model,
    # which is neither `staging` nor a `marts` model) is dead too — and 3b cannot
    # see it. This is the t_4f09260b class, where
    # assert_customer_household_grain_is_honest sat in no step at all because its
    # only ref is int_customer_household and it carried no tag. Assert the
    # property, not the tag: every singular test on disk is selected by some step.
    seen_singular = {name for _task, (_built, nodes) in built_before.items()
                     for kind, name, _refs, _decl in nodes if kind == "singular"}
    dead_untagged = sorted(set(singular) - seen_singular)
    check("3c every singular test under tests/ is selected by some test step",
          not dead_untagged,
          f"never selected: {dead_untagged} — give it the tag of the deepest "
          f"layer it reads (`post_marts`) so dbt_test_marts selects it")

    source_only = {name for name, spec in singular.items()
                   if spec["source_refs"] and not spec["refs"]}
    missing_source = sorted(source_only - selected_names.get("dbt_test_sources", set()))
    check("3d every source-only singular test is selected by dbt_test_sources",
          not missing_source,
          f"not selected by source:*: {missing_source} — `source()` parents are "
          f"modelled here because dbt's eager indirect selection runs them there")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
