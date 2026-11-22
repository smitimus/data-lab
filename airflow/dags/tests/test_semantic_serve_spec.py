#!/usr/bin/env python3
"""
semantic-serve spec guard — the specs in `semantic_serve.py` vs the semantics
=============================================================================

`semantic_serve.py` materialises MetricFlow metrics into `semantic.<table>` by
running `mf query … --explain` per spec. The failure mode that matters is not a
crash — it is a spec that *looks* fine and compiles to the wrong thing, or a spec
list that drifts away from the semantic YAMLs it addresses. Nothing in the DAG
can see either: `mf` resolves at run time, against a manifest built from files
this guard reads directly.

WHAT THIS ASSERTS (no warehouse, no Airflow, no `mf` binary)

  [A] SPEC SHAPE. The schema is the module's single constant and is neither
      `mart` nor `staging` (dbt rebuilds those — a table written there is
      dropped by a `dbt run`), every table is `metric_<metric>_<grain>` and
      matches Postgres' 63-byte identifier rule, no two specs collide on a table.

  [B] EVERY METRIC EXISTS. Each spec's `metric` is declared in
      `models/semantics/metrics_*.yml`; when the project has a built
      `target/manifest.json` the name is ALSO required to be a key of its
      `metrics` map — the same manifest MetricFlow reads. Two independent
      sources, so a YAML that failed to parse into the manifest cannot pass.

  [C] EVERY `group_by` RESOLVES FOR THAT METRIC. This is the assertion that
      earns the guard its keep. MetricFlow addresses a dimension as
      `<entity>__<dimension>`, where the entity is the model's own primary name
      or a JOINED grain it declares as foreign. Resolving that offline means
      following metric → measure(s) → semantic model(s) → address space, which
      is exactly the reasoning a spec author gets wrong: `fill_rate`'s
      `warehouse_name` lives on `daily_fulfillment_summary`, so it is
      `daily_fulfillment_summary__warehouse_name`, and a spec that writes
      `warehouse_name` compiles to nothing (measured on CT107, t_8ce57e40).
      A group-by on a grain the model only declares as foreign is legal; a
      group-by on a column that model does not have is not.

  [D] CUMULATIVE METRICS CARRY `metric_time`, AT DAY GRAIN. MetricFlow rejects
      `ytd_revenue --group-by location__city` alone and accepts it with
      `metric_time__<grain>` added — its own rule, not this project's. Encoding
      it here turns a run-time rejection into a PR-time failure.

      The GRAIN is asserted too, and that is the point of card t_629a4c7a: a
      cumulative is evaluated at each bucket's FIRST available date, so a
      month/week grain serves "as of the bucket start" values dressed as a
      period series. Measured on CT107 2026-11-22, `ytd_revenue` at
      `metric_time__month` reads 212.86 / 4,391,255.72 / 40,718,237.23 for the
      Oct/Nov/Dec buckets while the true running totals through those dates are
      4,138,280.37 / 40,718,237.23 / 40,718,237.23; at `metric_time__day` it is
      a correct non-decreasing running total. The old [D] passed happily with
      month grain — which is why the assertion is here now.

  [E] THE SUPERSET REGISTRY MATCHES. `superset/setup.py` carries the tables the
      seed registers (`SEMANTIC_TABLES`). If a spec is added and the seed not
      updated, the dataset silently never exists and the tile is missing with no
      error; if the seed names a table no spec serves, it 422s on every reseed.
      Both directions are checked, plus each entry's schema and dttm column.

  [H] EVERY CHART'S DATASET IS REGISTERED. The chart specs on the Grocery
      Overview reach their table with `datasets.get("<table>")`, which returns
      None for an unregistered name and makes the seed print one "Skipping chart"
      line — the tile then simply is not there, with no error anywhere. That is
      how a re-spec can leave a dashboard silently short a tile (t_629a4c7a), so
      every literal `datasets.get("…")` must name a `SEMANTIC_TABLES` /
      `GROCERY_MART_TABLES` entry.

  [F] THE DAG IS WIRED AFTER `transform`. `grocery_complete_pipeline` must
      declare a `TriggerDagRunOperator` for `grocery_semantic_serve` and order
      `transform >> serve` — serving before the marts are rebuilt compiles
      against a stale manifest and reports success.

  [I] THE SERVE DAG PRUNES, AND ONLY THE SAFE CLASS. `grocery_semantic_serve`
      must pass `--prune` (a re-spec that renames a grain must not leave its
      predecessor in `semantic` for ever) and must NEVER pass `--force` (a table
      whose metric no spec serves is the shape a spec from a NEWER commit takes;
      a checkout that is behind must not delete it).

  [J] THE PRUNE'S SAFETY RULES, exercised with a fake catalogue cursor. This is
      the assertion that keeps a delete path honest, and it needs no warehouse:
      a served table is never a candidate; an unstamped `metric_*` table is never
      touched; `mart`/`staging` are refused outright; a `__build` leftover and a
      superseded grain are dropped; a retired table is kept without `--force`;
      and a table any chart still reads is KEPT and its COMMENT marked
      SUPERSEDED instead of dropped.

  [K] THE SEED'S DATASET HALF. `superset/setup.py` must carry
      `prune_stale_semantic_datasets` and CALL it — a dataset whose table no
      spec registers is stale, and the seed is the only code that knows both the
      registry and the charts. Both READMEs must document the prune.

  [L] THE SEED RE-ASSERTS A CHART'S SHAPE, AND RETIRES WHAT IT RENAMED. A chart
      used to be identified by its NAME alone, so `viz_type`/`params`/
      `datasource_id` froze at the first seed and a shape change required a
      RENAME — which left the old chart as an orphan that kept its dataset (and
      table) un-prunable (t_fec9c741). The seed must carry the shape comparison
      and the retirement list, PUT the three shape fields WITH the rebuilt
      `query_context` in one call, and retire BEFORE it prunes.

USAGE

    python airflow/dags/tests/test_semantic_serve_spec.py
    python ... --module /tmp/bad_semantic_serve.py     # prove it fails
    python ... --project /opt/airflow/dbt/grocery      # deployed project

Exit 0 = pass, 1 = a violation (each named with the spec and the reason).
"""
from __future__ import annotations

import argparse
import ast
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAGS_DIR = os.path.dirname(HERE)

# Postgres truncates identifiers at 63 bytes; a spec must fit, or two long names
# silently become the same table.
IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TIME_GRAINS = ("day", "week", "month", "quarter", "year")

PASS: list[str] = []
FAIL: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    (PASS if ok else FAIL).append(label)
    print(f"  {'PASS' if ok else 'FAIL'}  {label}"
          + (f"\n          {detail}" if detail and not ok else ""))
    return ok


def find_repo_root(start: str) -> str:
    d = start
    for _ in range(6):
        if os.path.isfile(os.path.join(d, "AGENTS.md")) and \
                os.path.isdir(os.path.join(d, "airflow", "dbt", "grocery")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return ""


REPO = find_repo_root(HERE)
DEFAULT_PROJECT = os.path.join(REPO, "airflow", "dbt", "grocery") if REPO \
    else "/opt/airflow/dbt/grocery"
DEFAULT_MODULE = os.path.join(DAGS_DIR, "semantic_serve.py")
DEFAULT_SUPERSET = os.path.join(REPO, "superset", "setup.py") if REPO \
    else "/opt/data-lab/superset/setup.py"
DEFAULT_PIPELINE = os.path.join(DAGS_DIR, "grocery_complete_pipeline.py")
DEFAULT_SERVE_DAG = os.path.join(DAGS_DIR, "grocery_semantic_serve.py")


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------

def load_servings(module_path: str):
    """Import the spec module by path and return (module, SERVINGS)."""
    import importlib.util

    if not os.path.isfile(module_path):
        raise SystemExit(f"no spec module at {module_path}")
    spec = importlib.util.spec_from_file_location("_semantic_serve_under_test",
                                                  module_path)
    module = importlib.util.module_from_spec(spec)
    # Register before executing: `@dataclass` resolves the defining module through
    # sys.modules, and a module that is not there fails at class-creation time.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)                       # type: ignore[union-attr]
    return module, list(getattr(module, "SERVINGS", ()))


def parse_semantic_models(sem_dir: str) -> dict:
    """-> {model: {"table", "primary", "entities": {name: type},
                  "dimensions": {name: type}, "measures": {name: time_dim}}}

    Parsed with PyYAML (the same reason `test_semantic_grain.py` gives: a regex
    over this shape silently mis-reads a `#` comment placed between entries).
    """
    import yaml

    models: dict = {}
    for path in sorted(glob.glob(os.path.join(sem_dir, "sm_*.yml"))):
        with open(path) as handle:
            doc = yaml.safe_load(handle) or {}
        for sm in doc.get("semantic_models") or []:
            name = sm.get("name")
            if not name:
                continue
            ref = re.search(r"ref\('(\w+)'\)", str(sm.get("model", "")))
            entities, primary = {}, None
            for ent in sm.get("entities") or []:
                ename = ent.get("name")
                if not ename:
                    continue
                entities[ename] = ent.get("type")
                if ent.get("type") == "primary":
                    primary = ename
            models[name] = {
                "table": ref.group(1) if ref else "?",
                "primary": primary,
                "entities": entities,
                "dimensions": {(d or {}).get("name"): (d or {}).get("type")
                               for d in sm.get("dimensions") or []
                               if (d or {}).get("name")},
                "measures": {(m or {}).get("name"): (m or {}).get("agg_time_dimension")
                             for m in sm.get("measures") or []
                             if (m or {}).get("name")},
                "file": path,
            }
    return models


def parse_metrics(sem_dir: str) -> dict:
    """-> {metric_name: {"type", "type_params", "file"}}"""
    import yaml

    metrics: dict = {}
    for path in sorted(glob.glob(os.path.join(sem_dir, "*.yml"))):
        with open(path) as handle:
            doc = yaml.safe_load(handle) or {}
        for metric in doc.get("metrics") or []:
            name = (metric or {}).get("name")
            if not name:
                continue
            metrics[name] = {
                "type": metric.get("type"),
                "type_params": metric.get("type_params") or {},
                "file": path,
            }
    return metrics


# ---------------------------------------------------------------------------
# Resolution: metric -> leaf measures -> semantic models -> address space
# ---------------------------------------------------------------------------

def metric_models(metric: str, metrics: dict, models: dict, trail=()) -> set:
    """The semantic models whose measures/columns a metric is computed from.

    `ratio` references METRICS in this project's YAMLs (not measures), and
    `derived` references metrics with offset windows — both are followed
    recursively so a spec's address space is the union of its leaves' models,
    which is also the set of models MetricFlow has to join.
    """
    if metric in trail:
        raise ValueError(f"metric {metric!r} references itself: {trail}")
    if metric not in metrics:
        raise KeyError(metric)
    spec = metrics[metric]
    kind = spec["type"]
    params = spec["type_params"]
    leaves: set = set()

    def owners_of(measure: str) -> set:
        found = {m for m, info in models.items() if measure in info["measures"]}
        if not found:
            raise KeyError(f"measure {measure!r} of metric {metric!r} is declared "
                           f"by no semantic model")
        return found

    if kind in ("simple", "cumulative"):
        leaves |= owners_of(params.get("measure"))
    elif kind == "ratio":
        for key in ("numerator", "denominator"):
            ref = params.get(key)
            if not ref:
                raise KeyError(f"ratio metric {metric!r} has no {key}")
            leaves |= metric_models(ref, metrics, models, trail + (metric,)) \
                if ref in metrics else owners_of(ref)
    elif kind == "derived":
        refs = params.get("metrics") or []
        if not refs:
            raise KeyError(f"derived metric {metric!r} references no metrics")
        for ref in refs:
            name = (ref or {}).get("name")
            leaves |= metric_models(name, metrics, models, trail + (metric,))
    else:
        raise KeyError(f"metric {metric!r} has unknown type {kind!r}")
    return leaves


def grains(models: dict) -> dict:
    """{entity name: owning model} — the primary side of every join edge."""
    out: dict = {}
    for name, info in models.items():
        primary = info["primary"]
        if primary:
            out.setdefault(primary, name)
    return out


def address_space(model_names: set, models: dict, grain_owner: dict) -> set:
    """Every legal group-by item for a metric computed over `model_names`.

    * the metric's own time axis, `metric_time` and its grains;
    * each model's OWN dimensions, addressed through its primary entity name;
    * dimensions of a JOINED grain — a foreign entity the model declares, whose
      owner is another model — addressed `<grain>__<dimension>`.

    The bare dimension name is also accepted (MetricFlow's legacy spelling), so
    this cannot fail a spec that works; the assertions that matter are the
    missing-model and missing-column ones.
    """
    space = {"metric_time"} | {f"metric_time__{g}" for g in TIME_GRAINS}
    for name in model_names:
        info = models[name]
        primary = info["primary"]
        for dim in info["dimensions"]:
            space.add(dim)
            if primary:
                space.add(f"{primary}__{dim}")
        for entity in info["entities"]:
            space.add(entity)
            owner = grain_owner.get(entity)
            if owner and owner != name:
                for dim in models[owner]["dimensions"]:
                    space.add(f"{entity}__{dim}")
    return space


# ---------------------------------------------------------------------------
# Superset registry + DAG wiring (read, not imported)
# ---------------------------------------------------------------------------

def module_list_literal(path: str, name: str) -> list:
    """A module-level list constant from a seed script, read as a literal.

    Importing the seed script would drag in `requests` and, worse, look like
    running it; `ast.literal_eval` reads the one constant this guard needs.
    """
    with open(path) as handle:
        tree = ast.parse(handle.read(), filename=path)
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == name:
                    return ast.literal_eval(node.value)
    raise SystemExit(f"{path} has no module-level {name}")


def superset_registry(path: str) -> list:
    """`SEMANTIC_TABLES` from setup.py, read as a literal via `ast`."""
    return module_list_literal(path, "SEMANTIC_TABLES")


def chart_dataset_refs(path: str) -> list:
    """Every literal `datasets.get("<table>")` in the seed's chart specs.

    `datasets.get(table_name)` — a variable — is the registration loop itself and
    is skipped; only the hardcoded lookups the chart specs make are returned.
    """
    with open(path) as handle:
        tree = ast.parse(handle.read(), filename=path)
    refs = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "get"
                and isinstance(func.value, ast.Name) and func.value.id == "datasets"):
            continue
        if node.args and isinstance(node.args[0], ast.Constant) \
                and isinstance(node.args[0].value, str):
            refs.append(node.args[0].value)
    return refs


def registered_tables(path: str) -> set:
    """The names the seed can produce a dataset for: marts + semantic tables."""
    names = set()
    for constant in ("GROCERY_MART_TABLES", "SEMANTIC_TABLES"):
        for entry in module_list_literal(path, constant):
            names.add(entry[0] if isinstance(entry, (list, tuple)) else entry)
    return names


def chain_edges(source: str) -> set:
    """`a >> b >> c` dependency edges from a DAG file, comments removed."""
    without_comments = re.sub(r"#[^\n]*", "", source)
    edges = set()
    for match in re.finditer(r"(\w+(?:\.\w+)?)((?:\s*>>\s*\w+(?:\.\w+)?)+)",
                             without_comments):
        names = [match.group(1)] + re.findall(r">>\s*(\w+(?:\.\w+)?)",
                                              match.group(2))
        for left, right in zip(names, names[1:]):
            edges.add((left, right))
    return edges


def declared_dag_id(source: str) -> str | None:
    for match in re.finditer(r"dag_id\s*=\s*[\"']([\w.-]+)[\"']", source):
        return match.group(1)
    return None


# ---------------------------------------------------------------------------
# The checks
# ---------------------------------------------------------------------------

def check_specs(module, servings, project: str) -> None:
    print("\n[A] spec shape — schema, table naming, uniqueness")
    schema = getattr(module, "SCHEMA", None)
    check("the module owns a schema constant", isinstance(schema, str) and schema,
          "semantic_serve.SCHEMA must be a string")
    check("the schema is 'semantic'", schema == "semantic",
          f"SCHEMA={schema!r}; the card fixes it to 'semantic' (singular)")
    check("the schema is not one dbt owns", schema not in ("mart", "staging"),
          "mart/staging are rebuilt by `dbt run`; a table written there is dropped")
    check(f"there is at least one spec ({len(servings)})", bool(servings),
          "SERVINGS is empty — the DAG would materialise nothing")

    seen: dict = {}
    for serving in servings:
        label = getattr(serving, "table", repr(serving))
        check(f"{label}: table name is a legal identifier",
              bool(IDENT_RE.match(label)), f"{label!r} must match {IDENT_RE.pattern}")
        check(f"{label}: table carries no schema prefix",
              "." not in label,
              "the schema is SEMANTIC_SCHEMA's job; a dotted name would be "
              "interpolated into `semantic.<table>`")
        expected = f"metric_{serving.metric}_{serving.grain}"
        check(f"{label}: named metric_<metric>_<grain>", label == expected,
              f"expected {expected!r} for metric={serving.metric!r} "
              f"grain={serving.grain!r}")
        check(f"{label}: has group_by columns", bool(serving.group_by),
              "a spec with no group_by serves one unlabelled row")
        check(f"{label}: group_by has no duplicates",
              len(set(serving.group_by)) == len(serving.group_by),
              f"{serving.group_by}")
        qualified = f"{schema}.{label}"
        if qualified in seen:
            check(f"{label}: table name is unique", False,
                  f"also used by {seen[qualified]}")
        else:
            seen[qualified] = label
            check(f"{label}: table name is unique", True)
        seen.setdefault(qualified, label)

    print("\n[B] every spec's metric exists in models/semantics")
    sem_dir = os.path.join(project, "models", "semantics")
    models = parse_semantic_models(sem_dir)
    metrics = parse_metrics(sem_dir)
    check(f"semantic models parsed ({len(models)})", bool(models),
          f"no sm_*.yml under {sem_dir}")
    check(f"metrics parsed ({len(metrics)})", bool(metrics),
          f"no metrics in {sem_dir}")

    manifest_metrics = None
    manifest_path = os.path.join(project, "target", "manifest.json")
    if os.path.isfile(manifest_path):
        try:
            with open(manifest_path) as handle:
                nodes = json.load(handle).get("metrics") or {}
            # Manifest metrics are keyed by UNIQUE ID (`metric.grocery.fill_rate`),
            # not by the bare metric name the YAMLs and `mf --metrics` use, so read
            # both the id's last segment and the node's own `name`.
            manifest_metrics = {key.split(".")[-1] for key in nodes} | \
                {(node or {}).get("name") for node in nodes.values()} - {None}
        except (OSError, ValueError):
            manifest_metrics = None
    if manifest_metrics is not None:
        print(f"        cross-checking against {manifest_path} "
              f"({len(manifest_metrics)} metrics)")

    grain_owner = grains(models)
    for serving in servings:
        label = serving.table
        exists = serving.metric in metrics
        check(f"{label}: metric '{serving.metric}' is declared", exists,
              f"{serving.metric!r} is not in any metrics_*.yml under {sem_dir}. "
              f"Known metrics: {len(metrics)}")
        if exists and manifest_metrics is not None:
            check(f"{label}: metric '{serving.metric}' is in the built manifest",
                  serving.metric in manifest_metrics,
                  f"{manifest_path} has no {serving.metric!r} — the manifest is "
                  f"stale or the YAML does not parse into it; run `dbt parse` "
                  f"(visible output) and re-check")

    print("\n[C] every group_by item resolves for that metric")
    for serving in servings:
        if serving.metric not in metrics:
            continue                    # already failed in [B]
        try:
            leaves = metric_models(serving.metric, metrics, models)
        except (KeyError, ValueError) as exc:
            check(f"{serving.table}: metric resolves to models", False, str(exc))
            continue
        space = address_space(leaves, models, grain_owner)
        other = sorted(i for i in space if not i.startswith("metric_time"))
        for item in serving.group_by:
            check(f"{serving.table}: group_by '{item}' resolves",
                  item in space,
                  f"not in {serving.metric!r}'s address space over "
                  f"{sorted(leaves)} (metric_time, metric_time__<grain>, "
                  f"{other})")

    print("\n[D] cumulative metrics carry metric_time, and at DAY grain")
    for serving in servings:
        spec = metrics.get(serving.metric)
        if not spec or spec["type"] != "cumulative":
            continue
        time_items = [item for item in serving.group_by
                      if item == "metric_time" or item.startswith("metric_time__")]
        check(f"{serving.table}: cumulative metric groups by metric_time",
              bool(time_items),
              "MetricFlow rejects a cumulative metric grouped only by a joined "
              "grain (e.g. `ytd_revenue --group-by location__city`); add "
              "metric_time__<grain>")
        check(f"{serving.table}: cumulative metric exposes a date column",
              serving.main_dttm_col is not None,
              "a cumulative table without a time column cannot be time-filtered")
        check(f"{serving.table}: cumulative metric is served at day grain",
              bool(time_items) and time_items[0] == "metric_time__day",
              "a cumulative is evaluated at each bucket's FIRST available date, "
              "so a coarser grain serves 'as of the bucket start' values as if "
              "they were period totals (measured: ytd_revenue at month grain = "
              "212.86 / 4,391,255.72 / 40,718,237.23 against true running totals "
              "4,138,280.37 / 40,718,237.23 / 40,718,237.23). Serve "
              "metric_time__day — see card t_629a4c7a")

    print("\n[E] every spec exposes its time axis to Superset")
    for serving in servings:
        if serving.main_dttm_col is None:
            continue
        check(f"{serving.table}: main_dttm_col is a group_by member",
              serving.main_dttm_col in serving.group_by,
              f"{serving.main_dttm_col!r} not in {serving.group_by}")


def check_superset_registry(servings, path: str) -> None:
    print(f"\n[F] the Superset seed registers exactly these tables ({path})")
    if not os.path.isfile(path):
        check("the Superset seed exists", False, f"no file at {path}")
        return
    try:
        entries = superset_registry(path)
    except (OSError, SyntaxError, SystemExit) as exc:
        check("SEMANTIC_TABLES parses", False, str(exc))
        return
    check(f"SEMANTIC_TABLES parsed ({len(entries)} entries)", bool(entries),
          "the seed carries no semantic tables, so no dataset/chart can be built")

    def split(entry):
        if isinstance(entry, (list, tuple)) and len(entry) >= 2:
            return entry[0], entry[1]
        if isinstance(entry, str):
            return entry, "semantic"
        raise SystemExit(f"unreadable SEMANTIC_TABLES entry {entry!r}")

    registered = set()
    for entry in entries:
        table, schema = split(entry)
        registered.add(table)
        check(f"seed {schema}.{table}: schema is 'semantic'", schema == "semantic",
              f"{entry!r} registers into {schema!r}")
        check(f"seed {schema}.{table}: is a served table",
              any(s.table == table for s in servings),
              f"the seed registers {table!r} but SERVINGS serves "
              f"{sorted(s.table for s in servings)}")

    served = {s.table for s in servings}
    for table in sorted(served - registered):
        check(f"served {table}: registered by the seed", False,
              f"{table!r} is served but not in SEMANTIC_TABLES — its dataset "
              f"would never be created and its tile would be missing with no "
              f"error raised")
    for table in sorted(registered - served):
        check(f"registered {table}: served by a spec", False,
              f"{table!r} is in SEMANTIC_TABLES but no spec materialises it, so "
              f"registration 422s on every reseed")
    if not (served - registered) and not (registered - served):
        check(f"served and registered sets agree ({len(served)} tables)", True)

    print("\n[F2] the seed's date columns are the specs' time axes")
    dttm = {}
    for entry in entries:
        if isinstance(entry, (list, tuple)) and len(entry) >= 3:
            dttm[entry[0]] = entry[2]
    for serving in servings:
        if serving.table in dttm:
            check(f"seed {serving.table}: main_dttm_col matches the spec",
                  dttm[serving.table] == serving.main_dttm_col,
                  f"seed says {dttm[serving.table]!r}, the spec's time axis is "
                  f"{serving.main_dttm_col!r}")


def check_chart_references(path: str) -> None:
    print(f"\n[H] every chart's dataset is a registered table ({path})")
    if not os.path.isfile(path):
        check("the Superset seed exists", False, f"no file at {path}")
        return
    try:
        registered = registered_tables(path)
        refs = chart_dataset_refs(path)
    except (OSError, SyntaxError, SystemExit) as exc:
        check("setup.py's chart specs parse", False, str(exc))
        return
    check(f"chart dataset references found ({len(refs)})", bool(refs),
          "no literal `datasets.get(\"…\")` in setup.py — the check would be vacuous")
    for ref in sorted(set(refs)):
        check(f"chart dataset '{ref}' is registered", ref in registered,
              f"no GROCERY_MART_TABLES/SEMANTIC_TABLES entry for {ref!r}: "
              f"`datasets.get({ref!r})` returns None and the seed prints one "
              f"\"Skipping chart\" line, so the tile is simply absent with no "
              f"error raised (t_629a4c7a)")


class FakeCursor:
    """Just enough of a psycopg2 cursor to exercise `prune_orphans` with no DB.

    Serves the catalogue query from `relations`, the row-count queries from
    `counts`, and records every statement so the assertions can say exactly what
    the prune did — and, more importantly, what it did NOT do.
    """

    def __init__(self, relations, counts=None):
        self.relations = list(relations)
        self.counts = dict(counts or {})
        self.statements = []
        self._rows: list = []

    def execute(self, sql, params=None):
        self.statements.append((" ".join(sql.split()), params))
        text = " ".join(sql.split())
        if text.startswith("select c.relname"):
            self._rows = list(self.relations)
        elif text.upper().startswith("SELECT COUNT(*)"):
            name = text.split()[-1].split(".")[-1]
            self._rows = [(self.counts.get(name, 3),)]
        else:
            self._rows = []

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def dropped(self) -> set:
        out = set()
        for sql, _params in self.statements:
            if sql.startswith("DROP TABLE "):
                out.add(sql.split()[-1].split(".")[-1])
        return out

    def written(self) -> set:
        """Bare names of every table a DROP or COMMENT statement targets."""
        out = set()
        for sql, _params in self.statements:
            if sql.startswith("DROP TABLE "):
                out.add(sql.split()[-1].split(".")[-1])
            elif sql.startswith("COMMENT ON TABLE "):
                out.add(sql.split()[3].split(".")[-1])
        return out

    def mentioned(self, name: str) -> bool:
        """Did any statement write to (DROP/COMMENT) exactly `name`?"""
        return name in self.written()


def check_prune_dag(serve_dag_path: str) -> None:
    print("\n[I] the serve DAG prunes, and never force-prunes")
    if not os.path.isfile(serve_dag_path):
        check("the serve DAG exists", False, f"no file at {serve_dag_path}")
        return
    with open(serve_dag_path) as handle:
        source = handle.read()
    check("the serve task passes --prune", '"--prune"' in source,
          "a re-spec that renames a grain leaves its predecessor frozen in "
          "`semantic` for ever unless the child prunes (t_bf9db359)")
    check("the serve task never passes --force", '"--force"' not in source,
          "--force drops a table whose metric NO spec serves — the shape a spec "
          "from a NEWER commit takes. A checkout behind must not delete it, so "
          "the DAG must never pass the flag")


def check_prune_safety(module) -> None:
    print("\n[J] the prune's safety rules (fake catalogue cursor, no warehouse)")
    prune_orphans = getattr(module, "prune_orphans", None)
    check("the module exposes prune_orphans", callable(prune_orphans),
          "semantic_serve.prune_orphans must exist — it is the only DELETE path")
    if not callable(prune_orphans):
        return
    check("the module stamps its tables", isinstance(getattr(module, "STAMP", None), str),
          "serve_one's COMMENT must carry a STAMP the prune can require")
    check("the module documents the prune contract", "PRUNE" in (module.__doc__ or ""),
          "the module docstring promised 'writes only what its specs name'; the "
          "delete path must be restated there deliberately, not implied")
    regex = getattr(module, "_PRUNE_RE", None)
    check("the module owns a prune-name pattern", regex is not None,
          "a name pattern is what keeps mart/staging out of reach")
    if regex is not None:
        for good in ("metric_fill_rate_month", "metric_ytd_revenue_day",
                     "metric_fill_rate_month__build"):
            check(f"prune pattern accepts {good}", bool(regex.match(good)))
        for bad in ("mart_daily_revenue", "staging_stg_orders", "dashboards",
                    "metric_", "metric_X", "semantic.metric_fill_rate_month"):
            check(f"prune pattern refuses {bad!r}", not regex.match(bad),
                  "the pattern must refuse everything that is not a bare "
                  "metric_<name> identifier")

    Serving = getattr(module, "Serving")
    STAMP = getattr(module, "STAMP")
    servings = [
        Serving("metric_ytd_revenue_day", "ytd_revenue",
                ("metric_time__day",), "day"),
        Serving("metric_fill_rate_month", "fill_rate",
                ("metric_time__month",), "month"),
    ]

    def stamp(metric, groups):
        return (f"MetricFlow: {metric} by {','.join(groups)} "
                f"({STAMP}; do not edit by hand)")

    served_stamp = stamp("fill_rate", ["metric_time__month"])
    relations = [
        # a spec's own table: MUST NOT be touched
        ("metric_ytd_revenue_day", stamp("ytd_revenue", ["metric_time__day"])),
        ("metric_fill_rate_month", served_stamp),
        # superseded: the same metric is still served, at another grain -> dropped
        ("metric_ytd_revenue_month", stamp("ytd_revenue", ["metric_time__month"])),
        # superseded AND charted -> kept and marked, never dropped
        ("metric_ytd_revenue_location_month",
         stamp("ytd_revenue", ["metric_time__month", "location__city"])),
        # retired: no spec serves this metric -> kept without --force
        ("metric_legacy_thing_day", stamp("legacy_thing", ["metric_time__day"])),
        # not this module's: a hand-made table, a mart-style name, a build leftover
        ("metric_handmade_day", "hand written, no stamp"),
        ("mart_daily_revenue", stamp("x", ["metric_time__day"])),
        ("metric_fill_rate_month__build", ""),
    ]
    charted = {"metric_ytd_revenue_location_month":
               ["chart 132 'Semantic YTD Revenue by Location'"]}

    cursor = FakeCursor(relations)
    dropped, kept = prune_orphans(cursor, servings, charted=charted, log=lambda *_: None)
    names = {d["table"].split(".")[-1] for d in dropped}
    check("a superseded grain is dropped",
          "metric_ytd_revenue_month" in names, f"dropped={sorted(names)}")
    check("a charted superseded table is NOT dropped",
          "metric_ytd_revenue_location_month" not in names,
          "a chart still reads it; dropping the table breaks that chart, and a "
          "dashboard may show it (t_bf9db359)")
    check("a charted superseded table is marked instead",
          any(k["table"].endswith("metric_ytd_revenue_location_month")
              and "chart 132" in k["reason"] for k in kept),
          f"kept={kept}")
    check("a __build leftover is dropped",
          "metric_fill_rate_month__build" in names, f"dropped={sorted(names)}")
    check("a served table is never a candidate",
          not cursor.mentioned("metric_ytd_revenue_day")
          and not cursor.mentioned("metric_fill_rate_month"),
          "the prune must not even COMMENT a table a spec just materialised")
    check("an unstamped metric_* table is never touched",
          not cursor.mentioned("metric_handmade_day") and "metric_handmade_day" not in names,
          "no STAMP means this module did not write it")
    check("a mart-style name is never touched",
          not cursor.mentioned("mart_daily_revenue") and "mart_daily_revenue" not in names,
          "the prune owns semantic.metric_* only")
    check("a retired table is kept without --force",
          "metric_legacy_thing_day" not in names
          and any(k["table"].endswith("metric_legacy_thing_day") for k in kept),
          "no surviving spec for that metric is what a NEWER commit's spec looks "
          "like from here; a checkout that is behind must not delete it")

    forced = FakeCursor(relations)
    forced_names = {d["table"].split(".")[-1] for d in
                    prune_orphans(forced, servings, charted=charted, force=True,
                                  log=lambda *_: None)[0]}
    check("--force drops the retired table too",
          "metric_legacy_thing_day" in forced_names, f"dropped={sorted(forced_names)}")
    check("--force still does not drop a charted table",
          "metric_ytd_revenue_location_month" not in forced_names,
          "the chart rule is not a policy choice — it is what keeps a live tile up")
    check("--force still does not touch an unstamped or mart-style table",
          "metric_handmade_day" not in forced_names
          and "mart_daily_revenue" not in forced_names,
          "--force widens the RETIRED class only: provenance (the STAMP) and the "
          "metric_* name pattern are not negotiable")

    marked_cursor = FakeCursor(relations)
    prune_orphans(marked_cursor, servings, charted=charted, log=lambda *_: None)
    comment_sql = [sql for sql, _p in marked_cursor.statements
                   if sql.startswith("COMMENT ON TABLE")]
    check("the mark keeps the stamp so the table stays prunable later",
          bool(comment_sql) and any("metric_ytd_revenue_location_month" in sql
                                    for sql in comment_sql),
          f"comment statements: {comment_sql}")
    check("the mark names the chart that blocks the drop",
          bool(comment_sql) and "chart 132" in str(marked_cursor.statements),
          "the operator has to be told WHICH chart to retire")

    for foreign_schema in ("mart", "staging"):
        try:
            prune_orphans(FakeCursor([]), servings, schema=foreign_schema,
                          log=lambda *_: None)
        except Exception as exc:                       # noqa: BLE001 - asserted
            check(f"the prune refuses schema {foreign_schema!r}", True)
            check(f"the {foreign_schema!r} refusal names the schema",
                  foreign_schema in str(exc), str(exc))
        else:
            check(f"the prune refuses schema {foreign_schema!r}", False,
                  "prune_orphans accepted a dbt schema — it must raise")


def check_seed_prune(path: str) -> None:
    print(f"\n[K] the seed prunes stale semantic datasets ({path})")
    if not os.path.isfile(path):
        check("the Superset seed exists", False, f"no file at {path}")
        return
    with open(path) as handle:
        tree = ast.parse(handle.read(), filename=path)
    defined = {node.name for node in ast.walk(tree)
               if isinstance(node, ast.FunctionDef)}
    check("setup.py defines prune_stale_semantic_datasets",
          "prune_stale_semantic_datasets" in defined,
          "the dataset half of the prune lives in the seed: it is the only code "
          "that knows both SEMANTIC_TABLES and the charts (t_bf9db359)")
    called = any(isinstance(node, ast.Call)
                 and isinstance(node.func, ast.Name)
                 and node.func.id == "prune_stale_semantic_datasets"
                 for node in ast.walk(tree))
    check("setup.py CALLS prune_stale_semantic_datasets", called,
          "a defined-but-uncalled prune is the bug it was written to fix")
    check("setup.py carries the SUPERSEDED dataset note",
          "SUPERSEDED_DATASET_NOTE" in {node.id for node in ast.walk(tree)
                                        if isinstance(node, ast.Name)},
          "a stale dataset a chart still reads is marked, not deleted")

    for label, rel, needle in (
        ("airflow/README.md", os.path.join("airflow", "README.md"), "--prune"),
        ("superset/README.md", os.path.join("superset", "README.md"), "prune"),
    ):
        if not REPO:
            # Inside the worker the dags dir is mounted WITHOUT the repository, so
            # the READMEs are not there to read. CI always runs from a checkout,
            # where this is a hard check; say so rather than report a false pass.
            print(f"  SKIP  {label}: no repository root above {DAGS_DIR} "
                  f"(deployed mount) — CI runs this from the checkout")
            continue
        readme = os.path.join(REPO, rel)
        if not os.path.isfile(readme):
            check(f"{label} exists", False, f"no file at {readme}")
            continue
        with open(readme) as handle:
            text = handle.read()
        check(f"{label} documents the prune", needle in text,
              f"{rel} must say what the prune does — a delete path nobody "
              f"documented is how the next operator deletes the wrong table")


def check_dag_wiring(servings, pipeline_path: str, serve_dag_path: str) -> None:
    print(f"\n[G] grocery_complete_pipeline triggers the serve DAG after transform")
    for label, path in (("pipeline", pipeline_path), ("serve DAG", serve_dag_path)):
        if not os.path.isfile(path):
            check(f"the {label} file exists", False, f"no file at {path}")
            return

    with open(serve_dag_path) as handle:
        serve_source = handle.read()
    dag_id = declared_dag_id(serve_source)
    check("grocery_semantic_serve.py declares a dag_id", bool(dag_id),
          "no `dag_id=\"…\"` literal found")
    check("the serve DAG is not scheduled", "schedule=None" in serve_source,
          "it must be trigger-only; the umbrella owns the ordering")

    with open(pipeline_path) as handle:
        source = handle.read()
    wired = re.search(r"trigger_dag_id\s*=\s*[\"']" +
                      re.escape(dag_id or "\0") + r"[\"']", source) is not None
    check(f"the pipeline triggers '{dag_id}'", wired,
          f"no TriggerDagRunOperator with trigger_dag_id={dag_id!r} in "
          f"{pipeline_path}")

    edges = chain_edges(source)
    check("the serve task runs after `transform`", ("transform", "serve") in edges,
          "expected a `… >> transform >> serve` chain; serving before the marts "
          f"are rebuilt compiles against a stale manifest. Edges found: "
          f"{sorted(edges)}")


def check_seed_chart_update(path: str) -> None:
    print(f"\n[L] the seed re-asserts a chart's shape and retires what it renamed ({path})")
    if not os.path.isfile(path):
        check("the Superset seed exists", False, f"no file at {path}")
        return
    with open(path) as handle:
        source = handle.read()
    try:
        tree = ast.parse(source, filename=path)
    except SyntaxError as exc:
        check("setup.py parses", False, str(exc))
        return
    functions = {node.name for node in ast.walk(tree)
                 if isinstance(node, ast.FunctionDef)}
    for name, why in (
        ("chart_shape_changes",
         "the comparison that decides a chart already matches its spec"),
        ("chart_has_query_context",
         "the zombie check (a chart with no query_context must still be healed)"),
        ("retire_stale_charts",
         "renaming a tile must not leave an orphan row that blocks both prunes"),
        ("_position_without_chart",
         "a retired chart must leave no CHART node behind in a layout"),
        ("build_chart_specs",
         "main() has to know which names are still live before retiring any"),
    ):
        check(f"setup.py defines {name}", name in functions, why)

    # The shape PUT must carry EVERY field the shape lives in, plus the rebuilt
    # query_context, in ONE request. A PUT that moves `params` and leaves
    # `datasource_id` behind is the divergence the old path would have produced:
    # a chart whose params and query_context answer different questions.
    want = {"viz_type", "datasource_id", "datasource_type", "params", "query_context"}
    payloads = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "put"):
            continue
        for keyword in node.keywords:
            if keyword.arg == "json" and isinstance(keyword.value, ast.Dict):
                payloads.append({key.value for key in keyword.value.keys
                                 if isinstance(key, ast.Constant)})
    check("a chart PUT carries the whole shape at once",
          any(want <= payload for payload in payloads),
          "no requests.put(..., json={viz_type, datasource_id, datasource_type, "
          "params, query_context}) — splitting the shape across requests is what "
          "lets params and query_context disagree (t_fec9c741)")

    # RETIRED_CHARTS must name only charts the specs no longer create.
    retired, specs = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == "RETIRED_CHARTS"
                for t in node.targets) and isinstance(node.value, ast.Dict):
            retired = {key.value for key in node.value.keys
                       if isinstance(key, ast.Constant)}
        if isinstance(node, ast.FunctionDef) and node.name == "build_chart_specs":
            for inner in ast.walk(node):
                if not isinstance(inner, ast.Return) or inner.value is None:
                    continue
                for entry in getattr(inner.value, "elts", []):
                    if (isinstance(entry, ast.Tuple) and entry.elts
                            and isinstance(entry.elts[0], ast.Constant)
                            and isinstance(entry.elts[0].value, str)):
                        specs.add(entry.elts[0].value)
    check("RETIRED_CHARTS is found", bool(retired),
          "no `RETIRED_CHARTS = {...}` dict — the check would be vacuous")
    check("the chart specs are found", bool(specs),
          "no string-labelled tuples in build_chart_specs()")
    both = sorted(retired & specs)
    check("no retired chart is still in the chart specs", not both,
          f"{both} is in RETIRED_CHARTS and in build_chart_specs(): the same seed "
          f"would delete a tile it just re-asserted")

    # `create_app()` is NOT re-entrant in this image: the second call in a process
    # dies in flask_limiter's view registration, which turns the dashboard LINK
    # step (the second caller) into a WARNING while the seed still exits 0.
    # Measured on test/107, Superset 4.1.2 (t_fec9c741) — so it is called from
    # exactly one place, the cached `_superset_app()`.
    callers = [node for node in ast.walk(tree)
               if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == "_create_app"]
    check("create_app() is called from exactly one place", len(callers) == 1,
          f"{len(callers)} calls — a second create_app() in one process makes the "
          f"dashboard link step fail silently (t_fec9c741)")
    cached = any(isinstance(node, ast.FunctionDef) and node.name == "_superset_app"
                 for node in ast.walk(tree))
    check("setup.py shares ONE cached Superset app", cached,
          "no `_superset_app()` — the retirement and the link step must share it")

    # Retire BEFORE prune: the retired chart is the last reader of its dataset, so
    # the dataset prune can only delete that dataset in this same run.
    def first_line(name: str):
        lines = [node.lineno for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                 and node.func.id == name]
        return min(lines) if lines else None

    retire_at = first_line("retire_stale_charts")
    prune_at = first_line("prune_stale_semantic_datasets")
    check("setup.py CALLS retire_stale_charts", retire_at is not None,
          "a defined-but-uncalled retirement deletes nothing")
    check("setup.py CALLS prune_stale_semantic_datasets", prune_at is not None,
          "the dataset half of the prune is not wired")
    check("the seed retires before it prunes",
          retire_at is not None and prune_at is not None and retire_at < prune_at,
          f"retire at line {retire_at}, prune at line {prune_at} — pruning first "
          f"leaves the retired chart's dataset for the NEXT seed run")

    if REPO:
        with open(os.path.join(REPO, "superset", "README.md")) as handle:
            readme = handle.read()
        for needle, why in (
            ("RETIRED_CHARTS", "the retirement path has to be documented"),
            ("updates the\nexisting chart in place",
             "a re-spec's update path must be documented, not the rename workaround"),
        ):
            check(f"superset/README.md documents {needle!r}", needle in readme, why)
        check("superset/README.md no longer documents the rename workaround",
              "give the chart a NEW name" not in readme
              and "its dataset and tile are created under a new name" not in readme,
              "the README still tells the reader to rename a tile to change its "
              "shape — that is the workaround t_fec9c741 removed")
    else:
        print(f"  SKIP  superset/README.md: no repository root above {DAGS_DIR} "
              f"(deployed mount) — CI runs this from the checkout")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--module", default=DEFAULT_MODULE,
                        help="semantic_serve.py to check")
    parser.add_argument("--project", default=DEFAULT_PROJECT,
                        help="dbt project dir (default: the checkout)")
    parser.add_argument("--superset", default=DEFAULT_SUPERSET,
                        help="superset/setup.py carrying SEMANTIC_TABLES")
    parser.add_argument("--pipeline", default=DEFAULT_PIPELINE,
                        help="grocery_complete_pipeline.py")
    parser.add_argument("--serve-dag", default=DEFAULT_SERVE_DAG,
                        help="grocery_semantic_serve.py")
    args = parser.parse_args(argv)

    module, servings = load_servings(args.module)
    print(f"specs from {args.module} ({len(servings)})")
    print(f"semantics from {os.path.join(args.project, 'models', 'semantics')}")

    check_specs(module, servings, args.project)
    check_superset_registry(servings, args.superset)
    check_chart_references(args.superset)
    check_prune_safety(module)
    check_prune_dag(args.serve_dag)
    check_seed_prune(args.superset)
    check_seed_chart_update(args.superset)
    check_dag_wiring(servings, args.pipeline, args.serve_dag)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
