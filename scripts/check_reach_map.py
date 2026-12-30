#!/usr/bin/env python3
"""
check_reach_map.py — validate the D2 end-to-end reach map (t_c92cbb06).

THE CONTRACT
------------
`docs/pdd/reach-map.yml` is the canonical D2 reach map: every ingested dbt source
(and every dbt mart / served semantic table) traced to its Superset dataset and
chart. `docs/pdd/reach.md` is the human-readable rendering of that file. This
check keeps both honest against two upstream systems, offline:

  * the dbt project tree — `models/sources.yml` in both projects, the `ref()` /
    `source()` graph of the model SQL, the MetricFlow semantic-model and metric
    YAML, and `airflow/dags/semantic_serve.py`'s SERVINGS (what a served
    `semantic.metric_*` table is built from). This is the same input the dbt
    manifest is built from; `--manifest FILE` additionally validates every
    model/source name against a real dbt `manifest.json` when one is available.
  * the Superset seed definitions under `superset/*.py` — the datasets the seeds
    register and the charts they build (by dataset + slice name + dashboard),
    extracted by importing/AST-parsing the seed modules without a live Superset
    (the seed functions used are pure definition builders; `requests` is stubbed
    so no call can leave the process).

WHAT FAILS
----------
  1. a map row missing for a dbt source/mart/served semantic table, or a map row
     for something no longer in the tree;
  2. a staging/mart/semantic-model/dataset/chart name that is stale — not in the
     tree or not in the seed inventory;
  3. a chart name present in the map but no longer defined by the seeds (or a
     seed chart the map has dropped), and any dataset/chart binding that differs;
  4. a status that disagrees with the computed graph (a "reaches visual" row
     with no chart, or a "gap" row that does reach one);
  5. a gap row with no gap card id, or a gap card id not present in `gap_cards`
     / not used by exactly the rows that name it;
  6. a `docs/pdd/reach.md` that is stale against `docs/pdd/reach-map.yml`.

Exit: 0 = every check passed; 1 = any problem; 2 = bad invocation / missing
prerequisite (PyYAML, missing map file).

Usage:
    python3 scripts/check_reach_map.py
    python3 scripts/check_reach_map.py --root <checkout>
    python3 scripts/check_reach_map.py --manifest <manifest.json>
    python3 scripts/check_reach_map.py --suggest     # emit a candidate map
    python3 scripts/check_reach_map.py --render      # write docs/pdd/reach.md
"""
import argparse
import ast
import importlib.util
import json
import os
import re
import sys
import types

try:
    import yaml
except ImportError:  # pragma: no cover - verify-all checks the prerequisite
    yaml = None


# ── generic helpers ──────────────────────────────────────────────────────────

def _load_module(path, name):
    """Load one of the Superset seed modules without enabling network calls."""
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _stub_requests():
    """Seed modules `import requests` at module scope; give them a harmless stub.

    None of the definition builders this check calls touch requests — the stub
    is what makes that a property of the process (no socket can be opened)
    rather than a promise about seed code paths. It works through a module-level
    `__getattr__` (PEP 562): any attribute access on the stub raises loudly.
    """
    stub = types.ModuleType("requests")

    def _missing(name):
        raise RuntimeError(
            f"Superset seed module touched requests.{name} while rendering the reach map")

    stub.__getattr__ = _missing
    return stub


# ── dbt tree (the manifest inputs) ──────────────────────────────────────────

def dbt_graph(root):
    """Parse the dbt tree into sources, staging→source, ref graph, marts, semantics.

    Returns a dict:
      sources            {display 'schema.table': {'source','file'}}
      staging_sources    {stg_model: {display, ...}}
      refs               {node: [refs]}
      dependents         {node: [dependents]}
      marts              [names]
      semantic_models    {name: {'mart': mart}}
      semantic_marts     {served_table: {marts}}
      served_metrics     {served_table: metric_name}
    """
    sources = {}
    source_by_key = {}
    for proj in ("airflow/dbt/grocery", "airflow/dbt/support"):
        sf = os.path.join(root, proj, "models", "sources.yml")
        doc = yaml.safe_load(open(sf))
        for src in doc.get("sources") or []:
            schema = src.get("schema") or src["name"]
            for tab in src.get("tables") or []:
                display = f"{schema}.{tab['name']}"
                sources[display] = {"source": src["name"], "file": os.path.relpath(sf, root)}
                source_by_key[(src["name"], tab["name"])] = display

    refs, proj_of, staging_sources = {}, {}, {}
    sql_files = []
    for proj in ("airflow/dbt/grocery", "airflow/dbt/support"):
        sql_files += sorted(_glob_sql(os.path.join(root, proj, "models")))
        sql_files += sorted(_glob_sql(os.path.join(root, proj, "snapshots")))
    for p in sql_files:
        name = os.path.basename(p)[:-4]
        src = open(p).read()
        refs[name] = sorted(set(re.findall(r"ref\(\s*['\"]([^'\"]+)['\"]", src)))
        proj_of[name] = p
        if os.sep + "models" + os.sep + "staging" + os.sep in p:
            calls = re.findall(
                r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)", src)
            staging_sources[name] = sorted({
                source_by_key.get((s, t), f"{s}.{t}") for s, t in calls
            })
    dependents = {}
    for n, rs in refs.items():
        for r in rs:
            dependents.setdefault(r, set()).add(n)

    marts = sorted(n for n in refs if n.startswith("mart_"))

    semantic_models, measures_mart, metrics_doc = {}, {}, {}
    ndir = os.path.join(root, "airflow/dbt/grocery/models/semantics")
    for f in sorted(_glob_files(ndir, "*.yml")):
        doc = yaml.safe_load(open(f)) or {}
        for sm in doc.get("semantic_models") or []:
            m = re.search(r"ref\(\s*['\"]([^'\"]+)['\"]", sm.get("model", ""))
            mart = m.group(1) if m else None
            semantic_models[sm["name"]] = {"mart": mart, "file": os.path.relpath(f, root)}
            for meas in sm.get("measures") or []:
                measures_mart.setdefault(meas["name"], set()).add(mart)
        for met in doc.get("metrics") or []:
            metrics_doc[met["name"]] = met.get("type_params") or {}

    memo = {}

    def metric_marts(name, seen=None):
        if name in memo:
            return memo[name]
        if seen is None:
            seen = frozenset()
        if name in seen:
            return set()
        seen = seen | {name}
        tp = metrics_doc.get(name, {})
        out = set()
        if isinstance(tp.get("measure"), str) and tp["measure"] in measures_mart:
            out |= measures_mart[tp["measure"]]
        for key in ("numerator", "denominator", "input_metric", "metrics"):
            v = tp.get(key)
            vals = v if isinstance(v, list) else [v]
            for x in vals:
                if isinstance(x, str):
                    out |= metric_marts(x, seen)
                elif isinstance(x, dict):
                    for kk, vv in x.items():
                        if isinstance(vv, str):
                            if kk == "measure" and vv in measures_mart:
                                out |= measures_mart[vv]
                            elif kk in ("name", "metric"):
                                out |= metric_marts(vv, seen)
        if not seen - {name}:
            memo[name] = out
        return out

    served_metrics = {}
    sserve = os.path.join(root, "airflow/dags/semantic_serve.py")
    if os.path.exists(sserve):
        tree = ast.parse(open(sserve).read())
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Serving":
                if len(node.args) >= 2 and all(isinstance(a, ast.Constant) for a in node.args[:2]):
                    served_metrics[node.args[0].value] = node.args[1].value
    semantic_marts = {t: metric_marts(m) for t, m in served_metrics.items()}

    return {
        "sources": sources,
        "staging_sources": staging_sources,
        "refs": refs,
        "dependents": dependents,
        "marts": marts,
        "semantic_models": semantic_models,
        "metrics_doc": metrics_doc,
        "served_metrics": served_metrics,
        "semantic_marts": semantic_marts,
    }


def _glob_sql(base):
    out = []
    for dp, _dn, fn in os.walk(base):
        for f in fn:
            if f.endswith(".sql"):
                out.append(os.path.join(dp, f))
    return out


def _glob_files(base, pattern):
    import fnmatch
    for dp, _dn, fn in os.walk(base):
        for f in fn:
            if fnmatch.fnmatch(f, pattern):
                yield os.path.join(dp, f)


# ── Superset seed inventory (datasets + charts, offline) ────────────────────

def _missing_dashboard_charts(root):
    """Extract charts from `create_missing_dashboards.py`.

    Most of this seed's sections are local to `_main()`, so they cannot be read
    by importing the module. The AST below recovers the same definition graph
    without executing network code: every `<name>_sections = [...]` list (dicts
    with key/name/viz), every `_bind(<sections>, <bucket>)` call, and every
    `create_dashboard(..., <bucket>, title, slug)` call that names the bucket's
    dashboard. `exec_kpis` is a list of tuples built in the same function and
    is read the same way.
    """
    path = os.path.join(root, "superset", "create_missing_dashboards.py")
    tree = ast.parse(open(path).read())
    section_lists, bind_map, bucket_title = {}, {}, {}
    new_tables, date_map_keys, exec_tables, exec_kpis = set(), set(), set(), []

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            tgts = [t.id for t in node.targets if isinstance(t, ast.Name)]
            for t in tgts:
                if t == "new_tables" and isinstance(node.value, ast.List):
                    new_tables |= {e.value for e in node.value.elts if isinstance(e, ast.Constant)}
                if t == "exec_tables" and isinstance(node.value, ast.List):
                    exec_tables |= {e.value for e in node.value.elts if isinstance(e, ast.Constant)}
                if t == "date_map" and isinstance(node.value, ast.Dict):
                    date_map_keys |= {k.value for k in node.value.keys if isinstance(k, ast.Constant)}
                if t == "exec_kpis" and isinstance(node.value, ast.List):
                    for e in node.value.elts:
                        if isinstance(e, ast.Tuple) and len(e.elts) >= 2 and all(
                                isinstance(x, ast.Constant) for x in e.elts[:2]):
                            exec_kpis.append((e.elts[0].value, e.elts[1].value))
                if t.endswith("_sections") and isinstance(node.value, ast.List):
                    secs = []
                    for e in node.value.elts:
                        if isinstance(e, ast.Dict):
                            d = {}
                            for k, v in zip(e.keys, e.values):
                                if (isinstance(k, ast.Constant)
                                        and k.value in ("key", "name", "viz", "schema")
                                        and isinstance(v, ast.Constant)):
                                    d[k.value] = v.value
                            if {"key", "name", "viz"} <= set(d):
                                secs.append(d)
                    section_lists[t] = secs
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "_bind" and len(node.args) >= 2:
                a0, a1 = node.args[0], node.args[1]
                if isinstance(a0, ast.Name) and isinstance(a1, ast.Name):
                    bind_map[a0.id] = a1.id
            if node.func.id == "create_dashboard" and len(node.args) >= 5:
                a2, a3 = node.args[2], node.args[3]
                if isinstance(a3, ast.Constant) and isinstance(a3.value, str):
                    buckets = []
                    if isinstance(a2, ast.Name):
                        buckets = [a2.id]
                    elif isinstance(a2, ast.BinOp) and isinstance(a2.op, ast.Add):
                        for x in (a2.left, a2.right):
                            if isinstance(x, ast.Name):
                                buckets.append(x.id)
                    for b in buckets:
                        bucket_title[b] = a3.value

    charts = []
    for svar, secs in section_lists.items():
        bucket = bind_map.get(svar)
        if not bucket or bucket not in bucket_title:
            raise RuntimeError(
                f"create_missing_dashboards.py: could not resolve a dashboard for {svar}")
        for sec in secs:
            charts.append({
                "schema": sec.get("schema", "mart"),
                "table": sec["key"],
                "name": sec["name"],
                "dashboard": bucket_title[bucket],
            })
    for name, table in exec_kpis:
        charts.append({
            "schema": "mart", "table": table, "name": name,
            "dashboard": "Store — Executive Performance Overview",
        })
    datasets = {("mart", t) for t in new_tables | date_map_keys | exec_tables}
    return charts, datasets


def seed_inventory(root):
    """Datasets + chart definitions from the Superset seeds, with no live Superset.

    Returns (datasets, chart_rows):
      datasets     {'schema.table': { 'charts': {(name, (dashboards...))} }}
    Chart identity is (dataset, slice_name) — the name is instance-local in
    Superset, but on one dataset one name is one row; a chart another seed also
    declares just gains a second dashboard.
    """
    sup = os.path.join(root, "superset")
    sys.path.insert(0, sup)
    sys.modules["requests"] = _stub_requests()

    charts = []   # dicts schema/table/name/dashboard
    datasets = set()

    # 1. setup.py — Grocery Overview + the mart/semantic dataset registry.
    setup = _load_module(os.path.join(sup, "setup.py"), "reach_setup")
    for table, schema, _dttm in setup.GROCERY_TABLES:
        datasets.add((schema, table))
    table_schema = {t: s for t, s, _ in setup.GROCERY_TABLES}
    sentinel = {t: i + 1000 for i, (t, _s, _d) in enumerate(setup.GROCERY_TABLES)}
    rev = {v: k for k, v in sentinel.items()}
    for name, _viz, dsid, _params in setup.build_chart_specs(sentinel):
        table = rev.get(dsid)
        if table is None:
            raise RuntimeError(f"setup.build_chart_specs: chart {name!r} has no dataset")
        charts.append({"schema": table_schema[table], "table": table, "name": name,
                       "dashboard": setup.GROCERY_OVERVIEW_TITLE})

    # 2. create_missing_dashboards.py — AST extraction of the seed's definitions.
    ms_charts, ms_datasets = _missing_dashboard_charts(root)
    charts += ms_charts
    datasets |= ms_datasets

    # 3. create_grocery_ops_dashboard.py — module-level CHARTS + needed_tables.
    ops = _load_module(os.path.join(sup, "create_grocery_ops_dashboard.py"), "reach_ops")
    needed = set()
    ops_tree = ast.parse(open(os.path.join(sup, "create_grocery_ops_dashboard.py")).read())
    for node in ast.walk(ops_tree):
        if isinstance(node, ast.Assign) and any(
                getattr(t, "id", None) == "needed_tables" for t in node.targets):
            if isinstance(node.value, ast.List):
                needed |= {e.value for e in node.value.elts if isinstance(e, ast.Constant)}
    for t in needed | {c["ds_key"] for c in ops.CHARTS}:
        datasets.add(("mart", t))
    for c in ops.CHARTS:
        charts.append({"schema": "mart", "table": c["ds_key"], "name": c["slice_name"],
                       "dashboard": "Grocery Operations"})

    # 4. create_data_quality_dashboard.py — SECTIONS + NEW_MARTS.
    dq = _load_module(os.path.join(sup, "create_data_quality_dashboard.py"), "reach_dq")
    for t, sc in dq.NEW_MARTS:
        datasets.add((sc, t))
    for s in dq.SECTIONS:
        sc = s.get("schema", "mart")
        datasets.add((sc, s["key"]))
        charts.append({"schema": sc, "table": s["key"], "name": s["name"],
                       "dashboard": dq.DASH_TITLE})

    # 5. create_pipeline_health_dashboard.py — MART + build_charts().
    ph = _load_module(os.path.join(sup, "create_pipeline_health_dashboard.py"), "reach_ph")
    datasets.add(("mart", ph.MART))
    for c in ph.build_charts("2026-01-01 00:00:00"):
        charts.append({"schema": "mart", "table": ph.MART, "name": c["slice_name"],
                       "dashboard": ph.DASHBOARD_TITLE})

    # 6. create_support_ops_dashboard.py — module-level CHARTS.
    supd = _load_module(os.path.join(sup, "create_support_ops_dashboard.py"), "reach_support")
    for c in supd.CHARTS:
        datasets.add(("mart", c["ds_key"]))
    for c in supd.CHARTS:
        charts.append({"schema": "mart", "table": c["ds_key"], "name": c["slice_name"],
                       "dashboard": supd.DASHBOARD_TITLE})

    out = {}
    for sc, t in sorted(datasets):
        out[f"{sc}.{t}"] = {"charts": {}}
    for c in charts:
        key = f"{c['schema']}.{c['table']}"
        entry = out.setdefault(key, {"charts": {}})
        slot = entry["charts"].setdefault(c["name"], set())
        slot.add(c["dashboard"])
    for key, entry in out.items():
        entry["charts"] = sorted(
            (name, tuple(sorted(dashes))) for name, dashes in entry["charts"].items()
        )
    return out, charts


# ── reach computation ───────────────────────────────────────────────────────

def _closure(start, dependents, pred):
    seen, stack = set(), list(dependents.get(start, ()))
    while stack:
        n = stack.pop()
        if n in seen:
            continue
        seen.add(n)
        if pred(n):
            pass
        stack.extend(dependents.get(n, ()))
    return seen


def compute_reach(graph, inv):
    """Derive the expected map from the dbt graph + Superset seed inventory.

    Returns (sources, models) in the shape of the YAML rows (without gap cards).
    """
    dependents = graph["dependents"]
    marts = set(graph["marts"])
    sm_by_mart = {}
    for sm_name, info in graph["semantic_models"].items():
        if info["mart"]:
            sm_by_mart.setdefault(info["mart"], []).append(sm_name)

    inv_keys = set(inv)

    def chart_names_for(ds_keys):
        names = []
        for k in ds_keys:
            for name, _dashes in inv.get(k, {}).get("charts", []):
                names.append(name)
        return sorted(set(names))

    sources = {}
    for display in sorted(graph["sources"]):
        stgs = sorted(st for st, ss in graph["staging_sources"].items() if display in ss)
        mset = set()
        for st in stgs:
            mset |= {n for n in _closure(st, dependents, lambda x: x.startswith("mart_"))
                     if n in marts}
        ds = set()
        for m in sorted(mset):
            key = f"mart.{m}"
            if key in inv_keys:
                ds.add(key)
        for table, sm_marts in graph["semantic_marts"].items():
            if sm_marts & mset:
                key = f"semantic.{table}"
                if key in inv_keys:
                    ds.add(key)
        sems = sorted(sm for m in mset for sm in sm_by_mart.get(m, []))
        charts = chart_names_for(ds)
        sources[display] = {
            "staging": stgs,
            "marts": sorted(mset),
            "semantic_models": sems,
            "datasets": sorted(ds),
            "status": "reaches" if charts else "gap",
            "charts": charts,
        }

    models = {}
    for m in sorted(marts):
        ds = set()
        if f"mart.{m}" in inv_keys:
            ds.add(f"mart.{m}")
        for table, sm_marts in graph["semantic_marts"].items():
            if m in sm_marts and f"semantic.{table}" in inv_keys:
                ds.add(f"semantic.{table}")
        charts = chart_names_for(ds)
        models[f"mart.{m}"] = {
            "kind": "mart",
            "semantic_models": sorted(sm_by_mart.get(m, [])),
            "datasets": sorted(ds),
            "status": "reaches" if charts else "gap",
            "charts": charts,
        }
    for table, metric in sorted(graph["served_metrics"].items()):
        key = f"semantic.{table}"
        ds = {key} if key in inv_keys else set()
        charts = chart_names_for(ds)
        models[key] = {
            "kind": "semantic",
            "metric": metric,
            "marts": sorted(graph["semantic_marts"].get(table, set())),
            "datasets": sorted(ds),
            "status": "reaches" if charts else "gap",
            "charts": charts,
        }
    return sources, models


# ── YAML rendering / loading ────────────────────────────────────────────────

SAFE = re.compile(r"^[A-Za-z0-9_./\-]+$")


def _ys(s):
    if s is None:
        return "null"
    if isinstance(s, bool):
        return "true" if s else "false"
    if isinstance(s, (int, float)):
        return str(s)
    s = str(s)
    return s if SAFE.match(s) else json.dumps(s, ensure_ascii=False)


def _flow(xs):
    return "[" + ", ".join(_ys(x) for x in xs) + "]"


MAP_HEADER = """\
# docs/pdd/reach-map.yml — canonical D2 end-to-end reach map (register §3b).
# Checked by scripts/check_reach_map.py (scripts/verify-all.sh "reach-map").
# Generated by  python3 scripts/check_reach_map.py --suggest  from the dbt tree
# and the Superset seed definitions; gap_card ids are authored (see gap_cards).
# Edit gap_card / gap_cards here, then run  --render  to refresh reach.md.
"""


def emit_map(sources, models, datasets, gap_cards):
    lines = [MAP_HEADER.rstrip("\n"), "version: 1", "", "sources:"]
    for key in sorted(sources):
        r = sources[key]
        lines.append(f"  {key}:")
        lines.append(f"    staging: {_flow(r['staging'])}")
        lines.append(f"    marts: {_flow(r['marts'])}")
        lines.append(f"    semantic_models: {_flow(r['semantic_models'])}")
        lines.append(f"    datasets: {_flow(r['datasets'])}")
        lines.append(f"    status: {r['status']}")
        lines.append(f"    gap_card: {_ys(r.get('gap_card'))}")
    lines.append("")
    lines.append("models:")
    for key in sorted(models):
        r = models[key]
        lines.append(f"  {key}:")
        lines.append(f"    kind: {r['kind']}")
        if r["kind"] == "mart":
            lines.append(f"    semantic_models: {_flow(r['semantic_models'])}")
        else:
            lines.append(f"    metric: {_ys(r['metric'])}")
            lines.append(f"    marts: {_flow(r['marts'])}")
        lines.append(f"    datasets: {_flow(r['datasets'])}")
        lines.append(f"    status: {r['status']}")
        lines.append(f"    gap_card: {_ys(r.get('gap_card'))}")
    lines.append("")
    lines.append("datasets:")
    for key in sorted(datasets):
        entry = datasets[key]
        charts = entry.get("charts", [])
        if not charts:
            lines.append(f"  {key}:")
            lines.append("    charts: []")
            continue
        lines.append(f"  {key}:")
        lines.append("    charts:")
        for c in charts:
            if isinstance(c, dict):
                name, dashes = c.get("name"), c.get("dashboards") or []
            else:
                name, dashes = c
            lines.append(f"      - name: {_ys(name)}")
            lines.append(f"        dashboards: {_flow(dashes)}")
    lines.append("")
    if gap_cards:
        lines.append("gap_cards:")
        for cid in sorted(gap_cards):
            g = gap_cards[cid]
            lines.append(f"  {cid}:")
            lines.append(f"    title: {_ys(g.get('title', ''))}")
            lines.append(f"    rows: {_flow(sorted(g.get('rows', [])))}")
    else:
        lines.append("gap_cards: {}")
    return "\n".join(lines) + "\n"


def load_map(path):
    if yaml is None:
        raise SystemExit("PyYAML is required (pip install pyyaml)")
    if not os.path.exists(path):
        raise SystemExit(f"missing reach map: {path}")
    doc = yaml.safe_load(open(path))
    if not isinstance(doc, dict):
        raise SystemExit(f"{path}: top level is not a mapping")
    return doc


# ── reach.md rendering ──────────────────────────────────────────────────────

def _cell(x):
    return str(x).replace("|", "\\|")


def render_md(doc):
    """Deterministic human rendering of docs/pdd/reach-map.yml."""
    sources = doc.get("sources") or {}
    models = doc.get("models") or {}
    datasets = doc.get("datasets") or {}
    gap_cards = doc.get("gap_cards") or {}

    inv_charts = {}
    for ds, entry in datasets.items():
        for c in entry.get("charts") or []:
            inv_charts[(ds, c["name"])] = tuple(c.get("dashboards") or [])

    def charts_for(datasets_list):
        out = []
        for ds in datasets_list:
            for c in (datasets.get(ds) or {}).get("charts") or []:
                out.append((ds, c["name"], tuple(c.get("dashboards") or [])))
        return out

    n_src = len(sources)
    n_reach = sum(1 for r in sources.values() if r.get("status") == "reaches")
    n_gap = n_src - n_reach
    n_mart = sum(1 for r in models.values() if r.get("kind") == "mart")
    n_sem = sum(1 for r in models.values() if r.get("kind") == "semantic")
    n_gap_models = sum(1 for r in models.values() if r.get("status") == "gap")
    n_datasets = len(datasets)
    n_charts = sum(len(v.get("charts") or []) for v in datasets.values())

    L = []
    L.append("# data-lab reach map (PDD D2, register §3b)")
    L.append("")
    L.append("> **Generated** from `docs/pdd/reach-map.yml` by "
             "`python3 scripts/check_reach_map.py --render`. Do not hand-edit this file: "
             "edit the YAML (structural fields come from `--suggest`; gap cards are "
             "authored) and re-render. Checked by `reach-map` in `scripts/verify-all.sh` "
             "against the dbt tree and the Superset seed definitions.")
    L.append("")
    L.append(f"Counts: **{n_src} ingested dbt sources** — {n_reach} reach a visual, "
             f"{n_gap} gaps; **{n_mart} marts + {n_sem} served semantic tables** "
             f"({n_gap_models} with no visual); **{n_datasets} Superset datasets**, "
             f"**{n_charts} chart definitions**; **{len(gap_cards)} gap cards**.")
    L.append("")
    L.append("Path read left to right: ingested source table → staging model(s) → "
             "mart / MetricFlow semantic model → Superset dataset → chart (dashboard tile). "
             "A `gap` row has no chart yet and names the card that owns it.")
    L.append("")
    L.append("## 1. Ingested data points — source → staging → model → dataset → chart")
    L.append("")
    L.append("| Source | Staging | Marts (semantic models) | Superset datasets | Charts / dashboard tiles | Status | Gap card |")
    L.append("|---|---|---|---|---|---|---|")
    for src in sorted(sources):
        r = sources[src]
        stg = ", ".join(r.get("staging") or []) or "—"
        marts = r.get("marts") or []
        sems = r.get("semantic_models") or []
        mcell = ", ".join(marts) if marts else "—"
        if sems:
            mcell += "; semantic: " + ", ".join(sems)
        dss = r.get("datasets") or []
        dcell = ", ".join(dss) if dss else "—"
        groups = []
        for ds in dss:
            names = [c["name"] for c in (datasets.get(ds) or {}).get("charts") or []]
            if names:
                groups.append(f"{_cell(ds)}: {_cell(', '.join(names))}")
        ccell = "<br>".join(groups) or "—"
        L.append(f"| `{_cell(src)}` | {_cell(stg)} | {_cell(mcell)} | {_cell(dcell)} | "
                 f"{ccell} | **{r.get('status')}** | {r.get('gap_card') or '—'} |")
    L.append("")
    L.append("## 2. Model reach — marts and served MetricFlow tables")
    L.append("")
    L.append("| Model | From | Semantic models | Datasets | Charts | Status | Gap card |")
    L.append("|---|---|---|---|---|---|---|")
    for key in sorted(models):
        r = models[key]
        if r.get("kind") == "mart":
            src_model = "mart"
            sems = ", ".join(r.get("semantic_models") or []) or "—"
        else:
            src_model = f"metric `{r.get('metric')}` from " + ", ".join(r.get("marts") or [])
            sems = "—"
        ch = charts_for(r.get("datasets") or [])
        ccell = ", ".join(sorted({n for _ds, n, _d in ch})) or "—"
        L.append(f"| `{_cell(key)}` | {_cell(src_model)} | {_cell(sems)} | "
                 f"{_cell(', '.join(r.get('datasets') or []) or '—')} | {_cell(ccell)} | "
                 f"**{r.get('status')}** | {r.get('gap_card') or '—'} |")
    L.append("")
    L.append("## 3. Dataset → chart index (every Superset dataset the seeds define)")
    L.append("")
    L.append("| Dataset | Chart (dashboard tile) | Dashboard |")
    L.append("|---|---|---|")
    for ds in sorted(datasets):
        entry = datasets[ds]
        charts = entry.get("charts") or []
        if not charts:
            L.append(f"| `{_cell(ds)}` | — | (no chart) |")
            continue
        for c in charts:
            L.append(f"| `{_cell(ds)}` | {_cell(c['name'])} | "
                     f"{_cell(', '.join(c.get('dashboards') or []))} |")
    L.append("")
    L.append("## 4. Gap cards")
    L.append("")
    if not gap_cards:
        L.append("None.")
    else:
        L.append("| Card | Title | Rows |")
        L.append("|---|---|---|")
        for cid in sorted(gap_cards):
            g = gap_cards[cid]
            rows = ", ".join(f"`{_cell(x)}`" for x in g.get("rows") or [])
            L.append(f"| {cid} | {_cell(g.get('title', ''))} | {rows} |")
    L.append("")
    return "\n".join(L)


# ── validation ──────────────────────────────────────────────────────────────

CARD_RE = re.compile(r"^t_[0-9a-f]{8}$")


def validate(root, manifest_paths=None):
    problems = []
    inv, raw_charts = seed_inventory(root)
    graph = dbt_graph(root)
    exp_sources, exp_models = compute_reach(graph, inv)

    map_path = os.path.join(root, "docs", "pdd", "reach-map.yml")
    doc = load_map(map_path)
    for key in ("version", "sources", "models", "datasets"):
        if key not in doc:
            problems.append(f"map missing top-level key {key!r}")

    # structural invariants independent of the map
    for st, srcs in graph["staging_sources"].items():
        if not srcs:
            problems.append(f"dbt tree: staging model {st} declares no source() relation")
        for src in srcs:
            if src not in graph["sources"]:
                problems.append(f"dbt tree: staging model {st} reads undeclared source {src}")
    missing_metric = sorted(t for t, marts in graph["semantic_marts"].items() if not marts)
    for t in missing_metric:
        problems.append(f"dbt tree: served table {t} resolves to no mart (metric "
                        f"{graph['served_metrics'].get(t)!r})")
    sem_service = {f"semantic.{t}" for t in graph["served_metrics"]}
    sem_inv = {k for k in inv if k.startswith("semantic.")}
    for k in sorted(sem_service - sem_inv):
        problems.append(f"semantic serve/inventory drift: {k} served but registered by no seed")
    for k in sorted(sem_inv - sem_service):
        problems.append(f"semantic serve/inventory drift: {k} registered by a seed but not served")
    for key in sorted(inv):
        sc = key.split(".", 1)[0]
        table = key.split(".", 1)[1]
        if sc == "mart" and table not in graph["marts"]:
            problems.append(f"Superset seed registers mart dataset {key} but no dbt model {table}")
        if sc not in ("mart", "semantic", "ops"):
            problems.append(f"Superset seed registers dataset {key} in unexpected schema {sc}")
    dashboard_titles = set()
    for entry in inv.values():
        for _n, dashes in entry["charts"]:
            dashboard_titles |= set(dashes)

    # datasets section — exact equality against the seed definitions
    got_ds = doc.get("datasets") or {}
    for k in sorted(set(got_ds) - set(inv)):
        problems.append(f"datasets: map names {k}, which no Superset seed defines")
    for k in sorted(set(inv) - set(got_ds)):
        problems.append(f"datasets: seed dataset {k} is missing from the map")
    for k in sorted(set(inv) & set(got_ds)):
        got = got_ds[k] or {}
        if not isinstance(got, dict) or "charts" not in got:
            problems.append(f"datasets[{k}]: missing charts list")
            continue
        gm = {}
        for c in got.get("charts") or []:
            if not isinstance(c, dict) or "name" not in c:
                problems.append(f"datasets[{k}]: chart entry without a name")
                continue
            gm[c["name"]] = tuple(sorted(c.get("dashboards") or []))
        em = {name: dashes for name, dashes in inv[k]["charts"]}
        for name in sorted(set(gm) - set(em)):
            problems.append(f"datasets[{k}]: map names chart {name!r} the Superset seeds do not define")
        for name in sorted(set(em) - set(gm)):
            problems.append(f"datasets[{k}]: seed chart {name!r} is missing from the map")
        for name in sorted(set(em) & set(gm)):
            if gm[name] != em[name]:
                problems.append(
                    f"datasets[{k}]: chart {name!r} dashboards {list(gm[name])} != seeds {list(em[name])}")
            for d in gm[name]:
                if d not in dashboard_titles:
                    problems.append(f"datasets[{k}]: chart {name!r} names unknown dashboard {d!r}")

    # gap card bookkeeping
    gap_cards = doc.get("gap_cards") or {}
    if not isinstance(gap_cards, dict):
        problems.append("gap_cards is not a mapping")
        gap_cards = {}
    used_rows = {}
    for cid, g in gap_cards.items():
        if not CARD_RE.match(str(cid)):
            problems.append(f"gap_cards: id {cid!r} is not a kanban card id (t_ + 8 hex)")
        if not isinstance(g, dict) or not str(g.get("title", "")).strip():
            problems.append(f"gap_cards[{cid}]: missing title")
        elif not g.get("rows"):
            problems.append(f"gap_cards[{cid}]: names no rows")
        used_rows[cid] = set(g.get("rows") or [])

    def check_rows(section, exp):
        got = doc.get(section) or {}
        for key in sorted(set(exp) - set(got)):
            problems.append(f"{section}: missing row {key}")
        for key in sorted(set(got) - set(exp)):
            problems.append(f"{section}: stale row {key} (not in dbt tree / inventory)")
        for key, r in (doc.get(section) or {}).items():
            if key not in exp:
                continue
            if not isinstance(r, dict):
                problems.append(f"{section}[{key}]: row is not a mapping")
                continue
            g, e = r, exp[key]
            kind = g.get("kind")
            if "kind" in e and kind != e["kind"]:
                problems.append(f"{section}[{key}].kind: {kind!r} != {e['kind']!r}")
            if "metric" in e and g.get("metric") != e["metric"]:
                problems.append(f"{section}[{key}].metric: {g.get('metric')!r} != {e['metric']!r}")
            for field in ("staging", "marts", "semantic_models", "datasets"):
                if field not in e:
                    continue
                gv = sorted(g.get(field) or [])
                if gv != sorted(e[field]):
                    problems.append(
                        f"{section}[{key}].{field}: map {gv[:8]}... ({len(gv)}) != computed "
                        f"{sorted(e[field])[:8]}... ({len(e[field])})")
            status = g.get("status")
            if status not in ("reaches", "gap"):
                problems.append(f"{section}[{key}]: status {status!r} is not reaches|gap")
                continue
            if status != e["status"]:
                problems.append(
                    f"{section}[{key}]: status {status} but computed {e['status']} "
                    f"({len(e['charts'])} chart(s) reachable)")
            card = g.get("gap_card")
            if status == "gap":
                if not card:
                    problems.append(f"{section}[{key}]: gap row has no gap_card")
                elif not CARD_RE.match(str(card)):
                    problems.append(f"{section}[{key}]: gap_card {card!r} is not a kanban card id")
                elif card not in gap_cards:
                    problems.append(f"{section}[{key}]: gap_card {card} not listed in gap_cards")
                else:
                    used_rows.setdefault(card, set())
                    if key not in used_rows[card]:
                        problems.append(
                            f"{section}[{key}]: names gap_card {card} but gap_cards[{card}].rows "
                            f"does not include {key}")
            else:
                if card:
                    problems.append(f"{section}[{key}]: reaches row carries gap_card {card}")

    check_rows("sources", exp_sources)
    check_rows("models", exp_models)

    for cid, rows in sorted(used_rows.items()):
        referenced = set()
        for section in ("sources", "models"):
            for key, r in (doc.get(section) or {}).items():
                if (r or {}).get("status") == "gap" and (r or {}).get("gap_card") == cid:
                    referenced.add(key)
        extra = rows - referenced
        if extra:
            problems.append(f"gap_cards[{cid}].rows names rows that do not carry it: "
                            f"{sorted(extra)[:5]}")
        if not referenced:
            problems.append(f"gap_cards[{cid}] is referenced by no gap row")

    # optional: dbt manifest cross-check (one manifest per dbt project)
    if manifest_paths:
        model_names, sem_names, man_sources = set(), set(), set()
        for mp in manifest_paths:
            man = json.load(open(mp))
            for n in (man.get("nodes") or {}).values():
                if n.get("resource_type") == "model":
                    model_names.add(n.get("name"))
                elif n.get("resource_type") == "semantic_model":
                    sem_names.add(n.get("name"))
            for s in (man.get("semantic_models") or {}).values():
                if s.get("name"):
                    sem_names.add(s["name"])
            for s in (man.get("sources") or {}).values():
                man_sources.add((s.get("schema"), s.get("name")))
        missing_models = set()
        for key, r in exp_sources.items():
            for st in r["staging"]:
                if st not in model_names and st not in missing_models:
                    missing_models.add(st)
                    problems.append(f"manifest: staging model {st} absent")
            for m in r["marts"]:
                if m not in model_names and m not in missing_models:
                    missing_models.add(m)
                    problems.append(f"manifest: mart model {m} absent")
        for sm in sorted(graph["semantic_models"]):
            if sm not in sem_names:
                problems.append(f"manifest: semantic model {sm} absent")
        for src in exp_sources:
            sc, table = src.split(".", 1)
            if (sc, table) not in man_sources:
                problems.append(f"manifest: source {src} absent")

    # reach.md must be the current rendering of reach-map.yml
    md_path = os.path.join(root, "docs", "pdd", "reach.md")
    if not os.path.exists(md_path):
        problems.append("missing docs/pdd/reach.md (run --render)")
    elif open(md_path).read() != render_md(doc):
        problems.append("docs/pdd/reach.md is stale against docs/pdd/reach-map.yml "
                        "(run python3 scripts/check_reach_map.py --render)")

    stats = {
        "sources": len(exp_sources),
        "sources_reach": sum(1 for r in exp_sources.values() if r["status"] == "reaches"),
        "sources_gap": sum(1 for r in exp_sources.values() if r["status"] == "gap"),
        "models": len(exp_models),
        "models_gap": sum(1 for r in exp_models.values() if r["status"] == "gap"),
        "datasets": len(inv),
        "charts": sum(len(v["charts"]) for v in inv.values()),
        "gap_cards": len(gap_cards),
    }
    return problems, stats


# ── CLI ─────────────────────────────────────────────────────────────────────

def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                    help="repository checkout to check (default: this script's repo)")
    ap.add_argument("--manifest", action="append",
                    help="optional dbt manifest.json to cross-check names (repeat per dbt "
                         "project: grocery + support)")
    ap.add_argument("--suggest", action="store_true",
                    help="print a candidate reach-map.yml (preserving existing gap_cards)")
    ap.add_argument("--render", action="store_true",
                    help="write docs/pdd/reach.md from docs/pdd/reach-map.yml")
    args = ap.parse_args(argv)
    root = os.path.abspath(args.root)

    if args.render:
        md = os.path.join(root, "docs", "pdd", "reach.md")
        doc = load_map(os.path.join(root, "docs", "pdd", "reach-map.yml"))
        open(md, "w").write(render_md(doc))
        print(f"wrote {md}")
        return 0
    if args.suggest:
        inv, _charts = seed_inventory(root)
        graph = dbt_graph(root)
        src, mod = compute_reach(graph, inv)
        existing = {}
        p = os.path.join(root, "docs", "pdd", "reach-map.yml")
        if os.path.exists(p):
            existing = load_map(p)
        old_cards = existing.get("gap_cards") or {}
        for section, rows in (("sources", src), ("models", mod)):
            old = existing.get(section) or {}
            for key, row in rows.items():
                row["gap_card"] = (old.get(key) or {}).get("gap_card")
        for section_rows in (src, mod):
            for row in section_rows.values():
                row.pop("charts", None)
        sys.stdout.write(emit_map(src, mod, inv, old_cards))
        return 0

    if yaml is None:
        print("check_reach_map: PyYAML is required (pip install pyyaml)", file=sys.stderr)
        return 2
    problems, stats = validate(root, args.manifest)
    if problems:
        print(f"FAIL  reach-map: {len(problems)} problem(s)")
        for p in problems[:80]:
            print(f"  - {p}")
        if len(problems) > 80:
            print(f"  ... {len(problems) - 80} more")
        return 1
    print(f"PASS  reach-map: {stats['sources']} sources "
          f"({stats['sources_reach']} reach visual, {stats['sources_gap']} gap); "
          f"{stats['models']} models ({stats['models_gap']} gap); "
          f"{stats['datasets']} datasets, {stats['charts']} charts; "
          f"{stats['gap_cards']} gap cards")
    return 0


if __name__ == "__main__":
    sys.exit(main())
