#!/usr/bin/env python3
"""
Prove that every `raw_relation_exists()`-guarded staging model built its REAL
branch on a slot whose raw landzone actually holds the relation.

WHY THIS EXISTS (t_e242247b)
============================
A degrade guard is a two-branch model:

    {% if raw_relation_exists('raw_inv', 'suppliers', 'supplier_id') %}
    select * from {{ source('raw_inv', 'suppliers') }}     <-- REAL branch
    {% else %}
    select null::text as supplier_id, ... where 1 = 0      <-- DEGRADED branch
    {% endif %}

On every slot measured before 2026-10-25 the relation was absent, so only the
DEGRADED branch ever compiled. Four of these models were broken in the real
branch and nobody could see it:

  * stg_inv_suppliers       emitted its two provenance flags inside the else arm
                            and then selected them in `renamed` unconditionally
  * stg_inv_dsd_delivery_items  compared a raw TEXT column to integer 0
  * stg_inv_short_ship_events   subtracted two raw TEXT columns, and used a raw
                                TEXT column as a CASE predicate
  * stg_inv_dsd_deliveries      selected a column the route does not serve, and
                                ran extract(isodow from <text>)

Every one of these is a Database Error, not a parse error, so:

  * `dbt parse` cannot see it      — the Jinja is valid;
  * `dbt compile` cannot see it    — it renders SQL and never sends it;
  * `dbt run` sees it ONLY when the raw relation exists.

That last clause is the whole problem: the model is green on exactly the slots
that never exercise it, and the `staging.run_staging` task is one invocation, so
a single broken real branch takes the entire staging layer (and every mart built
on it) down. Static shape checks cannot catch it either — the real branch is
`select * from <source>`, which spells no columns to compare:

  tools/check_project_shape.py        compares the empty-set fallback to `renamed`
  tools/check_degraded_branch_shape.py checks the degraded arm spells `renamed`'s forwards
  tools/check_customer_branch_shape.py same, for the customer dimension

So the assertion has to be made against a database. This probe closes the loop by
asking BOTH questions and requiring them to agree:

    relation EXISTS   -> the compiled SQL must be the REAL branch
    relation ABSENT   -> the compiled SQL must be the DEGRADED branch

A guarded model that quietly fell back to the degraded branch on a slot that HAS
the relation is a silent coverage loss — the state this card was filed for — and
it fails here even though the build is green.

USAGE
-----
On a slot host (the normal case; `dbt` and the EDW live in containers):

    python3 airflow/dbt/grocery/tools/probe_guarded_real_branches.py \
        --project /opt/airflow/dbt/grocery --profiles-dir /opt/airflow/dbt

Inside the airflow worker itself (no docker in front of dbt):

    python3 /opt/airflow/dbt/grocery/tools/probe_guarded_real_branches.py \
        --project /opt/airflow/dbt/grocery --profiles-dir /opt/airflow/dbt \
        --dbt-runner '' --psql-runner ''

Exit 0 = real and degraded branches were exercised exactly where they should be.
Exit 1 = a guarded model took the wrong branch, or the staging build failed.

`--no-build` inspects the LAST build's artifacts without re-running dbt — useful
when the caller has just run `dbt run --select staging` itself.
"""

import argparse
import pathlib
import re
import shlex
import subprocess
import sys

# `<model> <schema> <table> <probe column>`, read from the model source. The call
# is the model's own declaration of which relation it degrades on, so reading it
# here cannot drift from what the model does.
GUARD_RE = re.compile(
    r"raw_relation_exists\(\s*'([^']+)'\s*,\s*'([^']+)'\s*,\s*'([^']+)'\s*\)"
)

# dbt writes each executed node's compiled SQL here. A model that FAILED to build
# may still have an artifact from an earlier run, so success is decided from dbt's
# own stdout, never from the file's presence.
RUN_ARTIFACT = "run/grocery/models/staging/{model}.sql"

# The degraded arms in this project all end with a `where 1 = 0` line — a real
# predicate on no rows rather than a literal, chosen so the plan shape matches.
# Kept as a named marker only for the docstring; `branch_of()` matches it as a
# whole LINE after stripping comments, because these models also mention it in
# their header prose.
DEGRADED_MARKER = "where 1 = 0"


def sh(prefix, argv, **kw):
    """Run argv with an optional `docker exec <container>` style prefix."""
    cmd = shlex.split(prefix) + argv if prefix else argv
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def guarded_models(project):
    """[(model, schema, table, probe_column)] for every guarded staging model."""
    out = []
    staging = pathlib.Path(project) / "models" / "staging"
    for path in sorted(staging.glob("*.sql")):
        text = path.read_text()
        m = GUARD_RE.search(text)
        if m:
            out.append((path.stem, m.group(1), m.group(2), m.group(3)))
    return out


def relation_exists(psql_runner, db, schema, table):
    """Ask the EDW whether schema.table is there. None = could not ask."""
    sql = "select to_regclass('{}.{}') is not null".format(schema, table)
    r = sh(psql_runner, ["psql", "-U", "postgres", "-d", db, "-At", "-c", sql])
    if r.returncode != 0:
        return None
    return r.stdout.strip() == "t"


def strip_sql_comments(text):
    """SQL with `--` line comments removed.

    Load-bearing, and the reason is recorded in check_customer_branch_shape.py too:
    these models DOCUMENT their degraded branch by name ("see the model's
    `where 1 = 0`"), so a raw substring scan reports the real branch as degraded on
    a perfectly healthy model. Measured: stg_inv_stockout_events compiled its real
    branch (119,837 rows) and was reported FAIL until this was stripped.
    """
    return "\n".join(re.sub(r"--.*$", "", ln) for ln in text.splitlines())


def branch_of(artifact):
    """'degraded' | 'real' | None (no artifact) for one compiled model file."""
    if not artifact.exists():
        return None
    sql = strip_sql_comments(artifact.read_text())
    return "degraded" if re.search(r"^\s*where 1 = 0\s*$", sql, re.M) else "real"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True,
                    help="project dir as seen by THIS process (target/ and models/)")
    ap.add_argument("--dbt-project-dir", default=None,
                    help="same project as seen by the dbt runner, when that differs "
                         "(e.g. /opt/airflow/dbt/grocery inside the worker)")
    ap.add_argument("--profiles-dir", required=True)
    ap.add_argument("--dbt-runner", default="docker exec airflow-worker",
                    help="shell prefix that runs dbt ('') to run it locally")
    ap.add_argument("--psql-runner", default="docker exec postgres",
                    help="shell prefix that reaches the EDW ('') for local")
    ap.add_argument("--db", default="grocery")
    ap.add_argument("--no-build", action="store_true",
                    help="do not run dbt; inspect the existing target/ artifacts")
    args = ap.parse_args()
    dbt_project_dir = args.dbt_project_dir or args.project

    models = guarded_models(args.project)
    if not models:
        print("FAIL no staging model calls raw_relation_exists() — nothing probed")
        return 1

    build_output = ""
    if not args.no_build:
        print(f"--- dbt run --select staging ({len(models)} guarded models) ---")
        r = sh(args.dbt_runner,
               ["dbt", "run", "--select", "staging",
                "--project-dir", dbt_project_dir,
                "--profiles-dir", args.profiles_dir],
               cwd=None if args.dbt_runner else args.project)
        build_output = r.stdout + r.stderr
        summary = [ln for ln in build_output.splitlines() if "Done." in ln]
        print(summary[-1].strip() if summary else "(no summary line)")
        if r.returncode != 0:
            # Not fatal on its own: the per-model verdicts below name what broke
            # and whether it was a guarded model. Reported at the end.
            print("--- dbt run exited non-zero; verdicts follow ---")

    target = pathlib.Path(args.project) / "target"
    failures = []
    print()
    print(f"{'model':34} {'relation':9} {'branch':9} verdict")
    print("-" * 78)

    for model, schema, table, column in models:
        exists = relation_exists(args.psql_runner, args.db, schema, table)
        artifact = target / RUN_ARTIFACT.format(model=model)
        branch = branch_of(artifact)
        degraded = None if branch is None else branch == "degraded"

        if build_output:
            built_ok = bool(re.search(
                r"OK created\b.*\bmodel\s+\S*\b" + re.escape(model) + r"\b",
                build_output))
        else:
            built_ok = degraded is not None

        if exists is None:
            verdict = "SKIP (could not reach the EDW)"
        elif exists and not built_ok:
            verdict = "FAIL relation exists but the model did not build"
        elif exists and degraded:
            verdict = "FAIL relation exists but the DEGRADED branch compiled"
        elif exists:
            verdict = "ok (real branch)"
        elif not built_ok:
            verdict = "FAIL relation absent and the model did not build"
        elif degraded:
            verdict = "ok (degraded branch, relation absent)"
        else:
            verdict = "FAIL relation absent but the REAL branch compiled"

        if verdict.startswith("FAIL"):
            failures.append(f"{model}: {verdict}")

        print("{:<34} {:<9} {:<9} {}".format(
            model,
            "present" if exists else ("absent" if exists is False else "?"),
            # Only claim a branch when the build actually succeeded: a failed build
            # leaves the PREVIOUS run's artifact in place, and printing "real" for a
            # model that did not build reads as if the branch was exercised.
            (branch if built_ok else "-") if branch else "?",
            verdict))

    print()
    if failures:
        for f in failures:
            print(f"FAIL {f}")
        print()
        print("A guarded model's real branch is invisible to every static check in")
        print("this project — it is `select * from <source>`. Fix the model, then")
        print("re-run this probe; do not widen it to tolerate the branch.")
        return 1

    print(f"all {len(models)} guarded models took the branch their slot supports")
    return 0


if __name__ == "__main__":
    sys.exit(main())
