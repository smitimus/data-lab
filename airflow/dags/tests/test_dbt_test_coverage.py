#!/usr/bin/env python3
"""
dbt test-coverage meta-check for the grocery and support projects (t_e4e8d1ef,
support added by t_43ea9c1b)
================================================================================

PDD v0.2: every table and every column that can be tested carries a dbt
test, and any untested column carries a written reason. The project had 56+
custom asserts and hundreds of YAML tests, but nothing measured coverage:
a column added to a model with no test was invisible, and so was a test
deleted from a model.

This suite IS that measurement and gate for BOTH dbt projects in
`airflow/dbt/` — `grocery` was the first scope (t_e4e8d1ef) and `support` is
the second (t_43ea9c1b), sharing one policy and one suite registered in
`run_all.py`'s static tier. It reads three things from each dbt project only —
no dbt, no database, no network:

  * `coverage/column_inventory.json` — the committed relation -> column ->
    type inventory, measured from the EDW (`test/107`) and the dbt manifest
    (model -> column -> type, plus measured null/distinct/min/max used as the
    basis for exemption reasons);
  * the project's own YAML (`models/**/*.yml`, `snapshots/*.yml`) and
    singular tests (`tests/assert_*.sql`) — the tests that exist;
  * `coverage/exemptions.json` — the recorded reason for every column left
    untested, with a class whose measured basis this gate validates.

A column is COVERED when at least one test targets it directly:
  - a generic test declared on the column in YAML (`tests:`/`data_tests:`),
  - a model-level generic test carrying `column_name` (flat or `arguments:`),
  - a singular test that `ref()`s the model and names the column as an
    identifier in its SQL body (outside comments).
A compound uniqueness test (`expect_compound_columns_to_be_unique` /
`unique_combination_of_columns`) covers the table grain, not a single column.

A column is NOT covered when none of the above applies. It then requires an
entry in `coverage/exemptions.json` whose class is one of the documented
classes and whose measured basis still holds against the inventory:
  nullable_by_design    -> measured NULL rows > 0
  free_text_dimension  -> text-typed column
  derived_no_invariant  -> numeric / date / boolean column
  provenance_audit      -> a known loader-provenance column name

The gate FAILS when:
  * a relation on disk has no inventory entry, or an inventory relation has no
    .sql file (inventory drift — regenerate with --refresh);
  * an untested column has no exemption entry;
  * an exemption has an unknown class, a missing/short reason, or a basis the
    inventory contradicts;
  * an exemption is stale (its column is tested now, or no longer exists);
  * a YAML generic test or declared column names a column absent from the
    inventory (a typo or a model change the inventory did not see);
  * a relation has no test at all (no column test, model-level test or
    singular test).

Run:
    python3 airflow/dags/tests/test_dbt_test_coverage.py                 # gate, both projects
    python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/support
    python3 airflow/dags/tests/test_dbt_test_coverage.py \
        --project airflow/dbt/grocery --write-report docs/dbt-test-coverage.md
    python3 airflow/dags/tests/test_dbt_test_coverage.py \
        --project airflow/dbt/support --write-report docs/dbt-test-coverage-support.md
    python3 airflow/dags/tests/test_dbt_test_coverage.py \
        --project airflow/dbt/support --refresh --host 192.168.3.7
    python3 airflow/dags/tests/test_dbt_test_coverage.py \
        --project airflow/dbt/grocery --refresh \
        --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery'

`--project` takes a path or a bare project name (`grocery`, `support`). With
neither `--project` nor `DBT_PROJECT` set, the suite checks every project
listed in `PROJECT_NAMES` that exists under `airflow/dbt/` (or `/dbt/` in the
worker layout), and sums their checks into one trailing tally for `run_all.py`.
`DBT_ROOT` (exported by `run_all.py --dbt-root`) aims the project lookup at a
candidate tree; `DBT_PROJECT` pins a single project (a probe copy, for example).

`--refresh` re-measures `coverage/column_inventory.json` from the project tree
+ a live EDW (information_schema for types + one profile pass for nulls,
distinct, min/max; read-only). It never edits `exemptions.json`: after a model
gains a column the gate will name it until it gets a test or a recorded reason.

Exit: 0 clean | 1 failed checks | 2 bad invocation / refresh failure.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import shlex
import subprocess
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
DAGS_DIR = os.path.dirname(HERE)
DEFAULT_PROJECT = os.path.join(os.path.dirname(DAGS_DIR), "dbt", "grocery")
PROJECT = os.environ.get("DBT_PROJECT", DEFAULT_PROJECT)
# The two dbt projects this gate covers, in the order they are reported. A bare
# `--project` name resolves against the same dbt root discovery uses.
PROJECT_NAMES = ("grocery", "support")

NUMERIC = {"integer", "bigint", "smallint", "numeric", "double precision", "real", "decimal"}
DATEISH = {"date", "timestamp without time zone", "timestamp with time zone"}
TEXTISH = {"text", "character varying", "character"}
PROVENANCE = {"_extracted_at", "_extract_source", "source_relation_available"}
CLASSES = ("nullable_by_design", "free_text_dimension", "derived_no_invariant", "provenance_audit")

SCHEMA_BY_DIR = {
    os.path.join("models", "staging"): "staging",
    os.path.join("models", "marts"): "mart",
    os.path.join("models", "intermediate"): "intermediate",
    "snapshots": "snapshot",
}


def dbt_root(start=HERE):
    """The `dbt/` directory holding the dbt projects: DBT_ROOT if exported,
    then the worker layout (`/opt/airflow/dags` sibling `/opt/airflow/dbt`),
    then this file's repo (`<repo>/airflow/dbt`)."""
    env_root = os.environ.get("DBT_ROOT")
    if env_root and os.path.isdir(env_root):
        return env_root
    d = start
    for _ in range(8):
        for cand in (os.path.join(d, "airflow", "dbt"), os.path.join(d, "dbt")):
            if os.path.isdir(cand):
                return cand
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return os.path.dirname(DEFAULT_PROJECT)


def find_project(start, name="grocery"):
    """Locate one dbt project by bare name or path under the discovered dbt
    root. `DBT_PROJECT` is handled by resolve_projects(), before this."""
    if os.path.isfile(os.path.join(name, "dbt_project.yml")):
        return name  # a path was passed
    cand = os.path.join(dbt_root(start), name)
    if os.path.isfile(os.path.join(cand, "dbt_project.yml")):
        return cand
    return cand


def project_label(project):
    """The dbt project's own `name:` (grocery, support), else its dir name."""
    path = os.path.join(project, "dbt_project.yml")
    if os.path.isfile(path):
        try:
            name = load_yaml(path).get("name")
            if isinstance(name, str) and name.strip():
                return name.strip()
        except Exception:
            pass
    return os.path.basename(os.path.abspath(project))


def display_project_path(project):
    """`airflow/dbt/<name>` for report prose, from either the repo checkout or
    the worker's `/opt/airflow` layout."""
    parts = os.path.abspath(project).replace("\\", "/").split("/")
    for i in range(len(parts) - 1):
        if parts[i] == "airflow" and parts[i + 1] == "dbt":
            return "/".join(parts[i:])
    return os.path.basename(os.path.abspath(project))


def load_yaml(path):
    import yaml  # PyYAML is the static tier's only dependency
    with open(path) as fh:
        return yaml.safe_load(fh) or {}


def yaml_entries(project):
    """name -> (file, entry) for every models:/snapshots: entry in the project."""
    out = {}
    files = glob.glob(os.path.join(project, "models", "**", "*.yml"), recursive=True)
    files += glob.glob(os.path.join(project, "snapshots", "*.yml"))
    for fn in sorted(files):
        d = load_yaml(fn)
        for key in ("models", "snapshots"):
            for m in d.get(key) or []:
                if isinstance(m, dict) and m.get("name"):
                    out[m["name"]] = (fn, m)
    return out


def unwrap_args(test):
    """The argument dict of one generic-test entry, flat or `arguments:` nested."""
    if not isinstance(test, dict):
        return {}
    for k, v in test.items():
        if isinstance(v, dict):
            inner = v.get("arguments")
            if isinstance(inner, dict):
                merged = {kk: vv for kk, vv in v.items() if kk not in ("arguments", "config")}
                merged.update(inner)
                return merged
            return v
    return {}


def col_name_of(test):
    if isinstance(test, str):
        return None
    c = unwrap_args(test).get("column_name")
    return c if isinstance(c, str) else None


def compound_of(test):
    if isinstance(test, dict):
        for k, v in test.items():
            if isinstance(v, dict) and ("compound_columns_to_be_unique" in k or "unique_combination_of_columns" in k):
                a = unwrap_args(test)
                cols = a.get("column_list") or a.get("combination_of_columns")
                if cols:
                    return tuple(sorted(str(c) for c in cols))
    return None


def model_tests(entry):
    return list(entry.get("data_tests") or []) + list(entry.get("tests") or [])


def column_tests(entry):
    ct = {}
    for c in entry.get("columns") or []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        t = list(c.get("tests") or []) + list(c.get("data_tests") or [])
        if t:
            ct[c["name"]] = t
    return ct


def singular_tests(project):
    """name -> (set of ref()'d models, comment-stripped SQL body)."""
    ref_re = re.compile(r"ref\(([^)]*)\)")
    out = {}
    for fn in sorted(glob.glob(os.path.join(project, "tests", "*.sql"))):
        txt = open(fn).read()
        body = re.sub(r"--[^\n]*", " ", txt)
        body = re.sub(r"/\*.*?\*/", " ", body, flags=re.S)
        refs = set()
        for m in ref_re.finditer(txt):
            args = re.findall(r"['\"]([^'\"]+)['\"]", m.group(1))
            if args:
                refs.add(args[-1])
        out[os.path.basename(fn)] = (refs, body)
    return out


def covered_columns(relation, entry, sing):
    """col -> how it is covered. `entry` may be None (no YAML)."""
    ct = column_tests(entry) if entry else {}
    mt = model_tests(entry) if entry else []
    ml_cols = {col_name_of(t) for t in mt if col_name_of(t)}
    bodies = [b for (refs, b) in sing.values() if relation["model"] in refs]
    covered = {}
    for c in relation["columns"]:
        col = c["name"]
        if col in ct:
            covered[col] = "yaml-column"
            continue
        if col in ml_cols:
            covered[col] = "yaml-model-column_name"
            continue
        pat = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(col) + r"(?![A-Za-z0-9_])")
        if any(pat.search(b) for b in bodies):
            covered[col] = "singular"
    return covered, ct, mt


def disk_relations(project):
    """{(schema, name): relpath} from .sql files on disk."""
    out = {}
    for dirpath, schema in SCHEMA_BY_DIR.items():
        base = os.path.join(project, dirpath)
        for fn in glob.glob(os.path.join(base, "*.sql")):
            name = os.path.basename(fn)[:-4]
            out[(schema, name)] = os.path.relpath(fn, project)
    return out


def check(project, inv, exc, label=None, quiet=False):
    label = label or project_label(project)
    fails = []
    passes = 0
    relations = inv.get("relations") or {}
    disk = disk_relations(project)
    inv_keys = {}
    for rel, r in relations.items():
        inv_keys[(r["schema"], r["model"])] = rel

    # 1. tree <-> inventory
    for key in sorted(set(disk) - set(inv_keys)):
        fails.append(f"relation on disk has no inventory entry: {key[0]}.{key[1]} ({disk[key]}) — regenerate with --refresh")
    for key in sorted(set(inv_keys) - set(disk)):
        fails.append(f"inventory relation has no .sql file: {key[0]}.{key[1]}")
    for key in set(disk) & set(inv_keys):
        rel = inv_keys[key]
        if not os.path.isfile(os.path.join(project, disk[key])):
            fails.append(f"inventory relation path missing: {rel} -> {disk[key]}")

    yentry = yaml_entries(project)
    sing = singular_tests(project)
    exempt = exc.get("exempt") or {}
    classes = exc.get("classes") or {}
    for c in CLASSES:
        if c not in classes:
            fails.append(f"exemptions.json has no class definition for {c}")

    used_exempt = set()
    tested_total = 0
    untested_total = 0
    class_counts = Counter()
    per_relation = {}
    for rel, r in sorted(relations.items()):
        entry_pair = yentry.get(r["model"])
        entry = entry_pair[1] if entry_pair else None
        covered, ct, mt = covered_columns(r, entry, sing)
        if entry is None:
            fails.append(f"relation has no YAML entry: {rel} (model documentation contract)")
        # YAML generic tests / declared columns must name real columns
        colnames = {c["name"] for c in r["columns"]}
        if entry:
            for c in entry.get("columns") or []:
                if isinstance(c, dict) and c.get("name") and c["name"] not in colnames:
                    fails.append(f"YAML declares column absent from inventory: {rel}.{c['name']}")
            for t in mt:
                cn = col_name_of(t)
                if cn and cn not in colnames:
                    fails.append(f"YAML generic test names column absent from inventory: {rel}.{cn}")
        has_any_test = bool(covered) or bool(mt) or any(r["model"] in refs for (refs, _b) in sing.values())
        if not has_any_test:
            fails.append(f"relation has no test at all: {rel}")
        else:
            passes += 1
        n_tested = 0
        for c in r["columns"]:
            col = c["name"]
            if col in covered:
                n_tested += 1
                tested_total += 1
                passes += 1
                continue
            untested_total += 1
            key = f"{r['schema']}.{r['model']}.{col}"
            used_exempt.add(key)
            e = exempt.get(key)
            if not e:
                fails.append(f"testable column has no test and no recorded reason: {key} ({c['type']})")
                continue
            cls = e.get("class")
            reason = (e.get("reason") or "").strip()
            if cls not in CLASSES or cls not in classes:
                fails.append(f"exemption has unknown class: {key} -> {cls!r}")
                continue
            if len(reason) < 20:
                fails.append(f"exemption reason missing/too short: {key}")
                continue
            nulls = c.get("nulls")
            typ = c["type"]
            if cls == "nullable_by_design":
                if not (isinstance(nulls, int) and nulls > 0):
                    fails.append(f"nullable_by_design exemption has no measured NULL basis: {key} (inventory nulls={nulls})")
                    continue
            elif cls == "free_text_dimension":
                if typ not in TEXTISH:
                    fails.append(f"free_text_dimension exemption on non-text column: {key} ({typ})")
                    continue
            elif cls == "derived_no_invariant":
                if typ in TEXTISH:
                    fails.append(f"derived_no_invariant exemption on text column: {key} ({typ})")
                    continue
            elif cls == "provenance_audit":
                if col not in PROVENANCE:
                    fails.append(f"provenance_audit exemption on non-provenance column: {key}")
                    continue
            class_counts[cls] += 1
            passes += 1
        per_relation[rel] = (len(r["columns"]), n_tested, len(covered))

    # stale / unknown exemptions
    for key in sorted(set(exempt) - used_exempt):
        fails.append(f"stale exemption (column is tested or does not exist): {key}")

    totals = inv.get("totals") or {}
    summary = {
        "relations": len(relations),
        "columns": sum(len(r["columns"]) for r in relations.values()),
        "tested": tested_total,
        "untested": untested_total,
        "class_counts": dict(class_counts),
    }
    if not quiet:
        print(f"dbt test coverage ({label})")
        print(f"  relations:  {summary['relations']} (models + snapshots)")
        print(f"  columns:    {summary['columns']}")
        n = max(summary["columns"], 1)
        print(f"  tested:     {summary['tested']} ({100.0*summary['tested']/n:.1f}%) — schema test or custom assert covers the column")
        print(f"  untested:   {summary['untested']} ({100.0*summary['untested']/n:.1f}%) — each carries a recorded reason")
        for cls, cnt in sorted(class_counts.items(), key=lambda kv: -kv[1]):
            print(f"    {cls:22s} {cnt}")
        if totals and (totals.get("relations") != summary["relations"] or totals.get("columns") != summary["columns"]):
            fails.append(f"inventory totals drift: header says {totals}, measured {summary['relations']}/{summary['columns']} — regenerate with --refresh")
        shown = 0
        for f in fails:
            print(f"  FAIL  {f}")
            shown += 1
            if shown >= 200:
                print(f"  … {len(fails)-shown} more failures suppressed")
                break
        print(f"{passes} passed, {len(fails)} failed")
    return passes, fails, summary, per_relation


def write_report(project, inv, exc, summary, per_relation, path, label=None):
    label = label or project_label(project)
    relproj = display_project_path(project)
    rels = inv["relations"]
    exc_map = exc.get("exempt") or {}
    yentry = yaml_entries(project)
    sing = singular_tests(project)
    lines = []
    lines.append(f"# dbt test coverage — {label} project\n")
    lines.append(f"Generated from `{relproj}/coverage/column_inventory.json` + "
                 f"`{relproj}/coverage/exemptions.json` and the project's YAML/singular tests by "
                 f"`airflow/dags/tests/test_dbt_test_coverage.py --write-report`.\n")
    lines.append(f"Measured: {inv.get('generated_at')} against {inv['source'].get('slot')} EDW "
                 f"(slot tree `{inv['source'].get('slot_tree')}`; {inv['source'].get('dbt_tree_vs_repo_main')}).\n")
    lines.append("## Totals\n")
    lines.append("| metric | value |")
    lines.append("|---|---|")
    n = max(summary["columns"], 1)
    lines.append(f"| relations (models + snapshots) | {summary['relations']} |")
    lines.append(f"| columns | {summary['columns']} |")
    lines.append(f"| tested | {summary['tested']} ({100.0*summary['tested']/n:.1f}%) |")
    lines.append(f"| untested, with recorded reason | {summary['untested']} ({100.0*summary['untested']/n:.1f}%) |")
    for cls, cnt in sorted(summary["class_counts"].items(), key=lambda kv: -kv[1]):
        lines.append(f"| &nbsp;&nbsp;reason `{cls}` | {cnt} |")
    lines.append("")
    lines.append("Policy: a column is tested when a generic test targets it (column-level, or "
                 "model-level with `column_name`), or a singular test refs its model and names the "
                 "column. A compound uniqueness test covers the relation grain. Every untested column "
                 "has an entry in `coverage/exemptions.json`; `test_dbt_test_coverage.py` fails when "
                 "one is missing, has an unknown class, lacks its measured basis, or is stale.\n")
    lines.append("## Reason classes\n")
    for cls, desc in (exc.get("classes") or {}).items():
        lines.append(f"- `{cls}` — {desc}")
    lines.append("")
    lines.append("## Coverage per relation\n")
    lines.append("| relation | columns | tested | covered by tests |")
    lines.append("|---|---|---|---|")
    for rel in sorted(rels):
        total, tested, _ = per_relation.get(rel, (len(rels[rel]["columns"]), 0, 0))
        lines.append(f"| `{rel}` | {total} | {tested} | {100.0*tested/max(total,1):.0f}% |")
    lines.append("")
    lines.append("## Untested columns and their reasons\n")
    lines.append("| relation | column | type | class | reason |")
    lines.append("|---|---|---|---|---|")
    for rel in sorted(rels):
        r = rels[rel]
        entry = (yentry.get(r["model"]) or (None, None))[1]
        covered, _ct, _mt = covered_columns(r, entry, sing)
        for c in r["columns"]:
            if c["name"] in covered:
                continue
            key = f"{r['schema']}.{r['model']}.{c['name']}"
            e = exc_map.get(key, {})
            reason = (e.get("reason") or "").replace("|", "\\|")
            lines.append(f"| `{rel}` | `{c['name']}` | {c['type']} | {e.get('class','?')} | {reason} |")
    lines.append("")
    lines.append("## Reproduce / refresh\n")
    lines.append("```")
    lines.append("python3 airflow/dags/tests/test_dbt_test_coverage.py            # the gate (every project)")
    lines.append(f"python3 airflow/dags/tests/test_dbt_test_coverage.py --project {relproj}")
    lines.append(f"python3 airflow/dags/tests/test_dbt_test_coverage.py --project {relproj} --write-report {path}")
    lines.append(f"python3 airflow/dags/tests/test_dbt_test_coverage.py --project {relproj} --refresh --host 192.168.3.7   # re-measure the inventory (needs the EDW)")
    lines.append("```")
    lines.append("")
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    return path


# ----------------------------------------------------------------- refresh ----

def psql(psql_argv, sql, timeout=900):
    tail = ["-At", "-F|", "-v", "ON_ERROR_STOP=0"]
    if os.path.basename(psql_argv[0]) == "ssh":
        # ssh joins its argv with spaces and the remote shell re-parses them, so
        # an unquoted `-F|` becomes a shell pipe (`-v: command not found`).
        # Quote the whole remote command as one argument instead.
        cmd = list(psql_argv[:-1]) + [psql_argv[-1] + " " + " ".join(shlex.quote(a) for a in tail)]
    else:
        cmd = list(psql_argv) + tail
    p = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError(f"psql transport failed rc={p.returncode}: {p.stderr.strip()[:400]}")
    if "ERROR:" in p.stderr:
        first = [l for l in p.stderr.splitlines() if l.startswith("ERROR:")]
        raise RuntimeError(f"SQL error: {first[:3]}")
    return p.stdout


def refresh_inventory(project, psql_argv):
    disk = disk_relations(project)
    schemas = sorted({s for (s, _n) in disk})
    in_list = ", ".join("'" + s + "'" for s in schemas)
    sql = ("select table_schema||'.'||table_name, column_name, data_type, is_nullable, ordinal_position "
           f"from information_schema.columns where table_schema in ({in_list}) "
           "order by table_schema, table_name, ordinal_position;\n")
    raw = psql(psql_argv, sql)
    cols = {}
    for line in raw.splitlines():
        p = line.split("|")
        if len(p) != 5:
            continue
        rel, col, typ, nullable, pos = p
        sch, tbl = rel.split(".", 1)
        if (sch, tbl) not in disk:
            continue
        try:
            pos = int(pos)
        except ValueError:
            continue
        cols.setdefault(rel, []).append({"name": col, "type": typ, "nullable": nullable == "YES", "position": pos})
    # one profile pass per relation: nulls, distinct, min/max for numeric/date
    stmts = []
    for rel in sorted(cols):
        sch, tbl = rel.split(".", 1)
        parts = []
        for c in cols[rel]:
            q = '"' + c["name"].replace('"', '""') + '"'
            aggs = [f"count(*) filter (where {q} is null)", f"count(distinct {q})"]
            if c["type"] in NUMERIC or c["type"] in DATEISH:
                aggs += [f"min({q})::text", f"max({q})::text"]
            elif c["type"] in TEXTISH:
                aggs += [f"min({q}::text)", f"max({q}::text)"]
            parts.append("'" + c["name"] + "', jsonb_build_array(" + ", ".join(aggs) + ")")
        chunks = ["jsonb_build_object(\n  " + ",\n  ".join(parts[i:i + 40]) + "\n)" for i in range(0, len(parts), 40)]
        body = " || ".join(chunks)
        stmts.append(f'select \'{rel}\' as rel, count(*) as n, ({body}) as prof from "{sch}"."{tbl}";')
    prof_raw = psql(psql_argv, "set statement_timeout='300s';\n" + "\n".join(stmts) + "\n")
    stats = {}
    for line in prof_raw.splitlines():
        if line.count("|") < 2:
            continue
        rel, n, blob = line.split("|", 2)
        try:
            stats[rel] = (int(n), json.loads(blob))
        except Exception:
            continue
    relations = {}
    for (sch, name), relpath in sorted(disk.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        rel = sch + "." + name
        r = {"model": name, "schema": sch, "resource": "snapshot" if sch == "snapshot" else "model",
             "path": relpath}
        n, prof = stats.get(rel, (None, {}))
        r["rows"] = n
        cl = []
        for c in cols.get(rel, []):
            ps = prof.get(c["name"])
            cc = dict(c)
            if ps is not None:
                cc["nulls"] = ps[0]
                cc["distinct"] = ps[1]
                if len(ps) > 3:
                    cc["min"] = ps[2]
                    cc["max"] = ps[3]
            cl.append(cc)
        r["columns"] = cl
        relations[rel] = r
    inv = {"version": 1, "generated_at": "refreshed 2026-12-29 (or later)",
           "source": {"slot": "refreshed from live EDW via --refresh",
                      "what_it_is": "model -> column -> type + measured nullfraction/distinct/min/max; the policy gate compares this against every dbt test"},
           "relations": relations,
           "totals": {"relations": len(relations), "columns": sum(len(r["columns"]) for r in relations.values())}}
    return inv


def resolve_projects(args):
    """The project list this run checks: --project (a path or a bare name),
    then DBT_PROJECT (a single pinned project, e.g. a probe copy), then every
    project in PROJECT_NAMES present under the discovered dbt root."""
    if args.project:
        if os.path.isfile(os.path.join(args.project, "dbt_project.yml")):
            return [args.project]
        return [find_project(HERE, args.project)]
    env = os.environ.get("DBT_PROJECT")
    if env and os.path.isfile(os.path.join(env, "dbt_project.yml")):
        return [env]
    root = dbt_root(HERE)
    out = [os.path.join(root, name) for name in PROJECT_NAMES
           if os.path.isfile(os.path.join(root, name, "dbt_project.yml"))]
    return out or [DEFAULT_PROJECT]


def main(argv=None):
    ap = argparse.ArgumentParser(description="dbt test coverage meta-check")
    ap.add_argument("--project", default=None,
                    help="dbt project path or name (grocery, support); default: both")
    ap.add_argument("--write-report", help="write the markdown coverage report here")
    ap.add_argument("--refresh", action="store_true", help="re-measure coverage/column_inventory.json from the EDW")
    ap.add_argument("--host", help="slot IP for --refresh")
    ap.add_argument("--ssh-key", default=os.path.expanduser("~/.ssh/hermes_migration"))
    ap.add_argument("--psql-cmd", help="run psql on this host for --refresh")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args(argv)

    projects = resolve_projects(args)
    if args.write_report and len(projects) > 1:
        print("--write-report needs one project: pass --project <name|path>", file=sys.stderr)
        return 2

    argv_psql = None
    if args.refresh:
        if args.psql_cmd:
            argv_psql = shlex.split(args.psql_cmd)
        elif args.host:
            argv_psql = ["ssh", "-i", args.ssh_key, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
                         "-o", "ConnectTimeout=10", f"root@{args.host}",
                         "docker exec -i postgres psql -U postgres -d grocery"]
        else:
            print("--refresh needs --host or --psql-cmd", file=sys.stderr)
            return 2

    total_passed = 0
    total_failed = 0
    for project in projects:
        label = project_label(project)
        covdir = os.path.join(project, "coverage")

        if args.refresh:
            try:
                inv = refresh_inventory(project, argv_psql)
            except Exception as e:
                print(f"refresh failed ({label}): {e}", file=sys.stderr)
                return 2
            os.makedirs(covdir, exist_ok=True)
            with open(os.path.join(covdir, "column_inventory.json"), "w") as fh:
                json.dump(inv, fh, indent=1)
                fh.write("\n")
            print(f"refreshed inventory ({label}): {inv['totals']}")

        inv_path = os.path.join(covdir, "column_inventory.json")
        exc_path = os.path.join(covdir, "exemptions.json")
        if not os.path.isfile(inv_path) or not os.path.isfile(exc_path):
            print(f"missing coverage artifacts under {covdir}", file=sys.stderr)
            return 2
        inv = json.load(open(inv_path))
        exc = json.load(open(exc_path))
        passes, fails, summary, per_relation = check(project, inv, exc, label=label, quiet=args.quiet)
        total_passed += passes
        total_failed += len(fails)
        if args.write_report:
            write_report(project, inv, exc, summary, per_relation, args.write_report, label=label)
            print(f"wrote coverage report: {args.write_report}")

    if len(projects) > 1 and not args.quiet:
        print(f"{total_passed} passed, {total_failed} failed")
    return 0 if total_failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
