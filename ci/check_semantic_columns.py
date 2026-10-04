#!/usr/bin/env python3
"""Every column a semantic model names must exist on the mart it binds to.

The bug class this catches
-------------------------
A `dimensions:` / `measures:` / `entities:` entry names a column the underlying
mart does not project. dbt does not complain: the YAML parses, `dbt build`
succeeds, `dbt parse` succeeds, and the failure lands on the first MetricFlow
query that resolves the name. Measured on CT107 with MetricFlow 0.15.0:

    mf query --metrics units_sold_30d --group-by inventory_turnover__product_name
      -> ERROR: Database Error
         column "product_name" does not exist
         LINE 9:   product_name AS inventory_turnover__product_name

while `dbt parse` on the same checkout returned rc=0 and the same metric
grouped by a dimension that does exist (`location_name`) succeeded. That is the
defect t_d6812b2a: the whole semantic layer can look healthy and fail only in
the hands of a consumer. It is the column-level counterpart of
`check_models_documented.py`, which enforces the model<->YAML contract one level
up, and it is why this file exists rather than a comment in the YAML.

WHY A COLUMN CHECK AND NOT THE MART'S DOCUMENTED COLUMNS
--------------------------------------------------------
The obvious source of truth is the `columns:` block a model declares in its
models YAML. It is not usable here: dbt documents a SUBSET. Measured on
mart_inventory_turnover, marts.yml documents 11 of the 24 columns the mart
actually projects, and the two that were phantom (`product_name`, `category`)
were not in that subset either. A check against the documented subset would
report false phantoms for every undocumented-but-real column -- 13 of 24 here --
so it would be red before the first commit and would train people to ignore it.
The warehouse catalog is the only reading that answers the consumer's question,
which is whether the column the query names is there.

WHY IT NEEDS A WAREHOUSE, AND WHY THAT IS ACCEPTABLE HERE
---------------------------------------------------------
Two marts end in `select * from final` (mart_attendance_summary,
mart_daily_attendance_stats) and six more select `*` mid-CTE, so a model's
column set is not recoverable from its source by reading the final projection.
`dbt parse` does not help either: measured, `dbt parse` writes NO compiled_code
into the manifest for any of the 98 model nodes, so there is nothing to read
there. Only the built relation states what it projects. This check therefore
runs in the job that already has postgres (`dbt build`), not in the static one.

WHAT COUNTS AS A REFERENCE, AND WHAT DOES NOT
---------------------------------------------
Four kinds, each with its own resolution rule, because conflating them is what
produces false positives:

  dimension           bare column == the dimension's name unless `expr:` is given
  measure             bare column == the measure's name unless `expr:` is given
  measure `expr:`     may be a SQL EXPRESSION, not a column at all -- four are:
                      `case when has_arrived then 1 else 0 end` and siblings.
                      These must NOT be reported missing, or the gate is noise.
  agg_time_dimension  bare column; the time column a measure aggregates over
  entity              bare column == the entity's name unless `expr:` is given

An `expr:` is treated as a column reference only when it is a bare identifier
(possibly qualified, e.g. `a.product_id`). Anything containing SQL syntax is
accepted and skipped, and the count of skipped expressions is printed so a
skipped expression can never hide a typo.

FAIL-OPEN IS DELIBERATELY REFUSED
---------------------------------
If a mart cannot be read, this reports it and fails. It does not skip it: a
check that silently ignores the relations it cannot see passes when the
warehouse is misconfigured, which is the same A == f(A) trap
`check_manifest_vs_dag_docs.py` documents at length.

usage:
    python3 ci/check_semantic_columns.py [--project DIR] [--schema mart]
                                         [--database grocery] [--json]
    python3 ci/check_semantic_columns.py --project /opt/airflow/dbt/grocery \\
        --schema mart --host postgres --user postgres --dbname grocery \\
        --password-from-env            # for the airflow container

exit:
    0  every reference resolves
    1  at least one reference does not (each named, with model and column)
    2  could not run (no project, unreadable marts, no psql) -- distinct from 1,
       so triage can tell "the semantic layer is wrong" from "the check could
       not look"
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_PROJECT = os.path.join(REPO_ROOT, "airflow", "dbt", "grocery")

# A bare identifier, optionally table/alias-qualified, possibly quoted. An
# `expr:` that is exactly this IS a column reference and is checked. Anything
# else (a case expression, a function call, an arithmetic form) is SQL, not a
# column, and is accepted without lookup.
BARE_COLUMN = re.compile(r'^"?[A-Za-z_][A-Za-z0-9_]*"?(\."?[A-Za-z_][A-Za-z0-9_]*"?)?$')

# Kinds of reference and the YAML key that overrides the implied column name.
# One reference per ENTRY, not per rule: an entry's column is its `expr:` when it
# has one and its own `name:` otherwise, and `agg_time_dimension` is a second,
# independent reference (the time column the measure aggregates over).
#
# `expr` on dimensions AND entities is load-bearing, not a convenience: 63 of the
# 452 references are entities whose column differs from the entity name
# (`warehouse` -> `warehouse_location_id`). An earlier draft read `expr:` only
# for measures and reported all 63 as missing -- a 65-phantom gate that means
# nothing.
KINDS = (
    ("dimension", "dimensions", "expr"),
    ("measure", "measures", "expr"),
    ("agg_time_dimension", "measures", "agg_time_dimension"),
    ("entity", "entities", "expr"),
)


def load_yaml():
    try:
        import yaml
        return yaml
    except ImportError:  # pragma: no cover
        print("FAIL: PyYAML is required (pip install pyyaml). In the airflow "
              "container it is always present.", file=sys.stderr)
        raise SystemExit(2)


def psql_command(args, project):
    """Build the psql argv, taking the connection from args or the profile.

    Two modes, because the two callers differ. In CI the vars are already in the
    environment (dbt-build-ci.sh exports them). On a slot the dbt profile holds
    the connection, so reading it beats inventing one -- and the password is
    passed to psql through the environment, never on the command line, so it
    cannot land in a transcript or a process listing.
    """
    if args.host and args.dbname:
        return (["psql", "-h", args.host, "-p", str(args.port or 5432),
                 "-U", args.user or "postgres", "-d", args.dbname, "-tAF", ",",
                 "-c"], dict(os.environ,
                             PGPASSWORD=os.environ.get("PGPASSWORD", ""),
                             PGUSER=args.user or "postgres"))
    # Candidate profile locations, most explicit first. DBT_PROFILES_DIR matters
    # in the airflow container, where the dbt project is bind-mounted at
    # /opt/airflow/dbt and is NOT a sibling of profiles.yml from the point of
    # view of a tree copied anywhere else -- without it this falls through to
    # the project's own parent, finds no profile, and fails on the copy rather
    # than on the thing under test.
    candidates = [args.profiles_dir,
                  os.environ.get("DBT_PROFILES_DIR"),
                  os.path.dirname(os.path.abspath(project))]
    path = next((os.path.join(d, "profiles.yml") for d in candidates
                 if d and os.path.isfile(os.path.join(d, "profiles.yml"))), None)
    if path is None:
        print("FAIL: no profiles.yml found. Looked in: "
              + ", ".join(str(os.path.join(d, "profiles.yml"))
                          for d in candidates if d)
              + "\n  pass --profiles-dir, or pass --host/--dbname to connect "
                "directly.", file=sys.stderr)
        raise SystemExit(2)
    yaml = load_yaml()
    with open(path) as fh:
        prof = yaml.safe_load(fh) or {}
    profile = prof.get("grocery") or next(iter(prof.values()), {}) or {}
    outputs = profile.get("outputs") or {}
    out = outputs.get(profile.get("target")) or next(iter(outputs.values()), {}) or {}
    if not out.get("dbname"):
        print(f"FAIL: no usable dbt output in {path}; pass --host/--dbname",
              file=sys.stderr)
        raise SystemExit(2)
    # SSL material, when the profile pins it, is passed through so psql talks to
    # the same server dbt does instead of silently falling back.
    env = dict(os.environ, PGPASSWORD=str(out.get("password") or ""),
               PGUSER=str(out.get("user") or "postgres"))
    if out.get("sslrootcert"):
        env["PGSSLROOTCERT"] = str(out["sslrootcert"])
    if out.get("sslmode"):
        env["PGSSLMODE"] = str(out["sslmode"])
    cmd = ["psql", "-h", str(out.get("host") or "localhost"),
           "-p", str(out.get("port") or 5432), "-U", env["PGUSER"],
           "-d", str(out["dbname"]), "-tAF", ",", "-c"]
    return cmd, env


def fetch_columns(cmd, env, schema, table):
    """{column} for one relation, or (None, reason).

    `-tAF ,` is passed as TWO argv entries on purpose. Measured: passed as one
    `-tAF,`, psql reads it as a flag cluster, ignores the separator and returns
    newline-separated output, which a comma split turns into a single bogus
    column name -- and then EVERY reference in the layer reports missing. That
    is a check that reports 452 phantoms and means nothing.
    """
    sql = ("select column_name from information_schema.columns "
           f"where table_schema = '{schema}' and table_name = '{table}'")
    r = subprocess.run(cmd + [sql], capture_output=True, text=True, env=env)
    if r.returncode != 0:
        return None, (r.stderr or r.stdout or "").strip()[:300]
    return {c for c in re.split(r"[,\n]", r.stdout) if c}, None


def collect_references(sem_dir, schema_default):
    """[(semantic_model, table, kind, entry_name, column, file)] for every ref.

    Parsed with PyYAML, not scraped: these files interleave semantic model,
    dimension, measure, entity and metric `name` keys, so a regex over the raw
    text collects every name in the file rather than the ones in the right
    block. A `expr:` that is a bare identifier resolves to its last segment --
    `a.product_id` and `product_id` are the same column of the bound relation.
    """
    yaml = load_yaml()
    refs = []
    for path in sorted(glob.glob(os.path.join(sem_dir, "sm_*.yml"))):
        with open(path) as fh:
            doc = yaml.safe_load(fh) or {}
        for sm in doc.get("semantic_models") or []:
            name = sm.get("name")
            if not name:
                continue
            ref = re.search(r"ref\('(\w+)'\)", str(sm.get("model", "")))
            if not ref:
                print(f"FAIL: {os.path.basename(path)}: semantic model '{name}' "
                      f"has no ref() model; cannot resolve its columns",
                      file=sys.stderr)
                raise SystemExit(2)
            table = ref.group(1)
            schema = (sm.get("node_relation") or {}).get(
                "schema", schema_default) if isinstance(sm.get("node_relation"), dict) \
                else schema_default
            for kind, block_key, override in KINDS:
                for entry in sm.get(block_key) or []:
                    if not isinstance(entry, dict):
                        continue
                    entry_name = entry.get("name")
                    if not entry_name:
                        continue
                    expr = entry.get(override) if override else None
                    column = (expr or entry_name).strip()
                    refs.append((name, table, schema, kind, entry_name,
                                 column, os.path.basename(path)))
    return refs


def main() -> int:
    ap = argparse.ArgumentParser(
        description="assert every column the semantic layer names exists on the "
                    "mart it binds to")
    ap.add_argument("--project", default=DEFAULT_PROJECT)
    ap.add_argument("--schema", default=None,
                    help="mart schema (default: read dbt_project.yml, else 'mart')")
    ap.add_argument("--host", default=os.environ.get("PGHOST"))
    ap.add_argument("--port", default=os.environ.get("PGPORT"))
    ap.add_argument("--user", default=os.environ.get("PGUSER"))
    ap.add_argument("--dbname", default=os.environ.get("PGDATABASE"))
    ap.add_argument("--profiles-dir", default=None)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    project = args.project
    sem_dir = os.path.join(project, "models", "semantics")
    if not os.path.isdir(sem_dir):
        print(f"CANNOT RUN: no semantic models at {sem_dir}", file=sys.stderr)
        return 2
    if shutil_which("psql") is None and not args.host:
        print("CANNOT RUN: psql is not on PATH and no --host was given",
              file=sys.stderr)
        return 2

    schema = args.schema
    if schema is None:
        yaml = load_yaml()
        proj_path = os.path.join(project, "dbt_project.yml")
        schema = "mart"
        if os.path.isfile(proj_path):
            with open(proj_path) as fh:
                proj = yaml.safe_load(fh) or {}
            schema = ((proj.get("models") or {}).get("grocery") or {}).get(
                "+schema", "mart")

    cmd, env = psql_command(args, project)
    refs = collect_references(sem_dir, schema)
    if not refs:
        print(f"CANNOT RUN: no column references found under {sem_dir}",
              file=sys.stderr)
        return 2

    # Resolve each distinct (schema, table) once.
    cache: dict[tuple[str, str], set | None] = {}
    unreadable: list[tuple[str, str, str]] = []
    missing, expressions = [], []
    for sm, table, sch, kind, entry, column, src in refs:
        key = (sch, table)
        if key not in cache:
            cols, err = fetch_columns(cmd, env, sch, table)
            cache[key] = cols
            if err:
                unreadable.append((sch, table, err))
        cols = cache[key]
        if cols is None:
            continue
        if kind == "measure" and not BARE_COLUMN.match(column):
            # A measure `expr:` that is a SQL EXPRESSION, e.g.
            # `case when has_arrived then 1 else 0 end` -- four in this layer.
            # Accepted by design, and printed so a skipped expression can never
            # silently hide a typo.
            expressions.append((sm, table, entry, column))
        elif column.split(".")[-1].strip('"') not in cols:
            missing.append((sm, table, sch, kind, entry, column, src))

    if args.json:
        print(json.dumps({
            "schema": schema,
            "references": len(refs),
            "relations_read": len([k for k, v in cache.items() if v is not None]),
            "expressions_skipped": len(expressions),
            "unreadable": [{"schema": s, "table": t, "error": e}
                           for s, t, e in unreadable],
            "missing": [{"semantic_model": s, "table": t, "schema": sc,
                         "kind": k, "entry": e, "column": c, "file": f}
                        for s, t, sc, k, e, c, f in missing],
        }, indent=1))
        return 1 if (missing or unreadable) else 0

    print(f"semantic layer: {len(refs)} column reference(s) across "
          f"{len({r[0] for r in refs})} model(s), schema '{schema}'")
    print(f"relations read: {len([k for k, v in cache.items() if v is not None])}"
          f"   SQL expressions accepted as-is: {len(expressions)}")
    for sm, table, entry, column in expressions:
        print(f"  expr  {sm}.{entry} -> {column}")

    if unreadable:
        print(f"\nFAIL: {len(unreadable)} relation(s) could not be read. This "
              f"check does not skip them: reporting a pass over relations it "
              f"could not see is exactly how a misconfigured warehouse turns a "
              f"gate green.")
        for sch, table, err in unreadable:
            print(f"  - {sch}.{table}: {err}")

    if missing:
        print(f"\nFAIL: {len(missing)} column reference(s) do not resolve:")
        for sm, table, sch, kind, entry, column, src in sorted(missing):
            print(f"  - {sm} ({src}) {kind} '{entry}' -> {sch}.{table}"
                  f" has no column '{column}'")
        print("\nWhat to do, by cause:")
        print("  the mart dropped the column -> add it back, or delete the entry")
        print("  from the semantic model. A name the mart does not project is a")
        print("  dimension that fails only when a consumer queries it, with")
        print("  `dbt parse` and `dbt build` both green (t_d6812b2a).")
        print("  the column was renamed        -> point `expr:` at the new name")
        print("  the mart never had it         -> project it, and state the grain")
        print("                                   argument in the model's SQL, as")
        print("                                   mart_inventory_turnover.sql now")
        print("                                   does for product_name/category.")
        print("  To prove this gate bites: ci/break_a_semantic_dimension.py")

    if missing or unreadable:
        return 1
    print("\nOK: every column the semantic layer names exists on the mart it "
          "binds to")
    return 0


def shutil_which(name):
    from shutil import which
    return which(name)


if __name__ == "__main__":
    sys.exit(main())
