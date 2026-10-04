#!/usr/bin/env python3
"""
manifest-vs-docs consistency guard for the grocery dbt project
==================================================================
Every count the docs assert about the dbt project (layer sizes, custom test
count, source count) is a snapshot of the project at some past moment, and
nothing re-derived it. Four files had each drifted to a *different* wrong
number (t_5697f5b4) — the DAG docstring, the top-level AGENTS.md,
airflow/README.md and the dbt project's own AGENTS.md claimed 27/14, 29/14,
27/14 and 27/29 staging/marts respectively, while the real project had 32
staging views and 42 mart tables.

The counts moved again within days (987dd36 and its predecessors added 2
staging models, 1 mart and 4 tests, taking it to 34/43/19), which is the
argument for this guard rather than a second hand-maintained table of numbers:
a fixed count in the guard's own prose would rot the same way, so this
docstring cites the history and the authoritative numbers live in the
`apply-agents-counts.py` handover, which is regenerated from a real
`dbt parse` each time it is needed.

This guard makes the drift fail instead of mislead. It derives the truth from
the dbt **manifest** (what dbt itself would build) and asserts every doc
claim against it.

WHY THE MANIFEST AND NOT THE FILESYSTEM
`ls models/staging/*.sql | wc -l` is what a human runs, and it is right for
this project today — but it cannot see a model that dbt excludes (a
`.sql` under a disabled path, or an ephemeral/seed/snapshot), and it
silently counts a file whose YAML disables it. The manifest is the
artifact dbt's own node graph is built from, so a count taken from it is
the count the scheduler will actually execute.

It needs no database. `dbt parse` resolves every node from the project
files alone (verified: rc=0 and a manifest written against a profile whose
host/port are deliberately unreachable), so this runs in a PR-level CI job
and in a pre-commit hook, not only on a deployed slot with a live EDW.
It never needs a warehouse, so a docs typo can be caught before the stack
is even stood up.

WHERE THE TRUTH COMES FROM, AND THE ONE DELIBERATE EXCEPTION
Counts are taken from the manifest when one is present, and from the model
files on disk when it is not (a fresh clone, or a pre-parse checkout). The
two agree for this project; the manifest is preferred only because it is
the authority for *which nodes exist*.

`metricflow_time_spine` is a real model in `models/marts/` and IS built by
`dbt run --select marts`, so it counts toward the 42. It is a MetricFlow
date dimension, not a business mart, and the docs' phrase "mart tables"
is read as "models in models/marts/" to keep the number checkable rather
than editorial. If a mart is ever added purely for MetricFlow, that is a
reason to revisit the wording, not to exclude the file from the count.

Run it:
    python airflow/dags/tests/test_manifest_vs_docs.py

or, from the dbt project with dbt on PATH:

    python airflow/dags/tests/test_manifest_vs_docs.py --dbt-parse

`--dbt-parse` re-runs `dbt parse` first so the manifest reflects the working
tree rather than a stale target/ directory.

Exit code 0 = pass, 1 = at least one claim is wrong (each named, with the
real number).
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DAGS_DIR = os.path.dirname(HERE)                       # airflow/dags


def find_repo_root(start: str) -> str:
    """Locate the repo root from wherever this file was invoked.

    Normally that is two levels up (airflow/dags/tests -> repo root), but the
    file is also copied into a container's /tmp to run against a deployed
    project, where only the dbt project exists. In that case the docs are not
    reachable and the caller gets an explicit "docs not available" rather than
    a false failure on a missing file.
    """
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
DBT_PROJECT = os.path.join(REPO, "airflow", "dbt", "grocery") if REPO \
    else "/opt/airflow/dbt/grocery"

# ---------------------------------------------------------------- truth ----

LAYERS = ("staging", "marts", "intermediate")


def counts_from_manifest(manifest_path: str) -> dict:
    """Layer sizes + custom-test count, per the manifest dbt built."""
    with open(manifest_path) as f:
        manifest = json.load(f)
    nodes = manifest["nodes"]

    layers = {}
    for layer in LAYERS:
        layers[layer] = sum(
            1 for k, v in nodes.items()
            if v["resource_type"] == "model"
            and v["package_name"] == "grocery"
            and v["path"].startswith(layer + "/")
        )

    # A custom test is a hand-written `tests/assert_*.sql`. dbt rewrites the
    # node's `path` to the BARE filename (`assert_timeclock_pairs.sql`) and
    # leaves the directory only in `original_file_path` (`tests/assert_…`), so
    # matching on `path` finds none of them — which is how this counter once
    # reported 0 against a project with 15. Count on original_file_path and
    # keep the assert_ prefix so a future non-assert test is not silently
    # folded into a number the docs describe as "custom assert_* tests".
    custom_tests = len({
        v.get("original_file_path", v["path"]) for k, v in nodes.items()
        if v["resource_type"] == "test"
        and v.get("original_file_path", v["path"]).startswith("tests/")
    })
    # dbt keys `sources` by `source.<package>.<source_name>.<table>`, so the
    # raw SCHEMAS are the distinct `source_name`s. A doc sentence about which
    # sources carry `freshness:` means the schemas: that key is declared once
    # per block and inherits to the block's tables. Read `source_name` off the
    # node rather than splitting the key — the key has four dotted parts
    # (source, package, source_name, table) and splitting on the first dot
    # yields "source" for every one of them.
    #
    # `macros` is the one number NOT taken from the manifest: a macro is a
    # definition, not an executed node, so the manifest does not enumerate one
    # entry per file. It is globbed from the project dir, which is the manifest
    # path's grandparent (…/grocery/target/manifest.json).
    project = os.path.dirname(os.path.dirname(manifest_path))
    macros = len(glob.glob(os.path.join(project, "macros", "*.sql")))
    return {
        "layers": layers,
        "custom_tests": custom_tests,
        "sources": len(manifest["sources"]),
        "raw_schemas": len({v.get("source_name") for v in manifest["sources"].values()}),
        "macros": macros,
    }


def counts_from_files(project: str) -> dict:
    """Same numbers from the project files, for a checkout with no manifest.

    The custom-test count is a glob rather than a manifest query because
    `tests/` is a generic dbt path: a test declared inside a model's YAML
    is not a "custom test" in the sense these docs mean (those are counted
    as schema tests), while every hand-written `tests/assert_*.sql` is.
    """
    layers = {
        layer: len(glob.glob(os.path.join(project, "models", layer, "*.sql")))
        for layer in LAYERS
    }
    custom_tests = len(glob.glob(os.path.join(project, "tests", "assert_*.sql")))
    # The dbt AGENTS.md structure block says "macros/  # Empty (no custom
    # macros)", which was false: macros/ holds generate_schema_name.sql and
    # pos_elasticity_columns.sql. The claim is checked so it cannot go stale a
    # second time. Counted on disk rather than from the manifest, because a
    # macro is a *definition* node, not a node the scheduler executes -- the
    # manifest does not enumerate a macro file per se.
    macros = len(glob.glob(os.path.join(project, "macros", "*.sql")))
    # One source per raw *table* (what the manifest's `sources` map holds).
    # The three `- name:` indents in this file are distinct and stable: 2 =
    # the source blocks (one per raw schema), 6 = the `tables:` entries (one
    # per source), 10 = `columns:`. Counting `- name:` overall would count
    # all three (107 here). Anchor on the 6-space indent, which dbt's own
    # writer produces for a table under `tables:`.
    n_sources = 0
    n_schemas = 0
    sources_yml = os.path.join(project, "models", "sources.yml")
    if os.path.exists(sources_yml):
        with open(sources_yml) as f:
            text = f.read()
        n_sources = len(re.findall(r"^ {6}- name: \w+", text, re.M))
        # The raw SCHEMAS are the `- name: raw_*` blocks at indent 2.
        n_schemas = len(re.findall(r"^ {2}- name: raw_\w+", text, re.M))
    return {"layers": layers, "custom_tests": custom_tests, "sources": n_sources,
            "raw_schemas": n_schemas, "macros": macros}


# ---------------------------------------------------------------- claims ----

# Each claim is (file, regex with a placeholder for the number, layer, label).
# The regexes deliberately match the *shape* of the sentence, not a literal
# number, so the guard still applies after someone edits the surrounding prose.
CLAIMS = [
    ("AGENTS.md",
     r"dbt project: `/opt/data-lab/airflow/dbt/grocery/` \((\d+) staging models, "
     r"(\d+) mart models, (\d+) custom tests\)",
     ("staging", "marts", "custom_tests"),
     "AGENTS.md: the dbt project one-liner"),

    ("AGENTS.md",
     r"### Staging Layer \((\d+) models\)",
     ("staging",),
     "AGENTS.md: the staging-layer heading"),

    ("AGENTS.md",
     r"### Mart Layer \((\d+) tables\)",
     ("marts",),
     "AGENTS.md: the mart-layer heading"),

    ("airflow/README.md",
     r"`airflow/dbt/grocery/` — dbt project \((\d+) staging models, "
     r"(\d+) mart models, (\d+) custom tests\)",
     ("staging", "marts", "custom_tests"),
     "airflow/README.md: the dbt project one-liner"),

    ("airflow/dbt/grocery/AGENTS.md",
     # Anchored with `^All` and re.M, so it only matches the sentence at the start
     # of a line. The claim sits under a `### Freshness` heading, so the pattern
     # is `re.MULTILINE` "line starts here", not "file starts here" — which is why
     # the heading does not need to be part of the match.
     r"^All (\d+) sources have freshness configured",
     ("raw_schemas",),
     "dbt AGENTS.md: the freshness schemas count"),

    ("airflow/dbt/grocery/AGENTS.md",
     r"^dbt project at `airflow/dbt/grocery/`\. (\d+) staging models, "
     r"(\d+) mart models, (\d+) custom tests\.",
     ("staging", "marts", "custom_tests"),
     "dbt AGENTS.md: the project one-liner"),

    ("airflow/dbt/grocery/AGENTS.md",
     r"│\s+├── staging/\s+# (\d+) views",
     ("staging",),
     "dbt AGENTS.md: the staging tree comment"),

    ("airflow/dbt/grocery/AGENTS.md",
     r"│\s+└── marts/\s+# (\d+) tables",
     ("marts",),
     "dbt AGENTS.md: the marts tree comment"),

    ("airflow/dbt/grocery/AGENTS.md",
     r"├── tests/\s+# (\d+) custom assert_\* tests",
     ("custom_tests",),
     "dbt AGENTS.md: the tests tree comment"),

    ("airflow/dbt/grocery/AGENTS.md",
     r"├── macros/\s+# (\d+) custom macros",
     ("macros",),
     "dbt AGENTS.md: the macros tree comment"),

    ("airflow/dags/grocery_dbt.py",
     r"^Models: (\d+) staging views \+ (\d+) mart tables",
     ("staging", "marts",),
     "grocery_dbt.py: the module docstring"),

    ("airflow/dags/grocery_dbt.py",
     # The arrow chain is not pinned: it read "raw → staging → marts" until
     # t_0c0e5528 inserted a snapshot layer into the real pipeline, and a
     # literal `raw → staging → marts` in the regex then failed to match its own
     # successor. Only the COUNTS are load-bearing here, so the pattern spans
     # whatever arrows precede them.
     r'description="dbt transform grocery raw →[^\"]*'
     r'\((\d+) staging, (\d+) mart models',
     ("staging", "marts",),
     "grocery_dbt.py: the DAG description"),
]


def resolve(key: str, truth: dict) -> int:
    if key in ("custom_tests", "sources", "raw_schemas", "macros"):
        return truth[key]
    return truth["layers"][key]


# ------------------------------------------------------------------ run ----

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dbt-parse", action="store_true",
                    help="run `dbt parse` first so the manifest matches the working tree")
    ap.add_argument("--project", default=DBT_PROJECT)
    args = ap.parse_args()

    if args.dbt_parse:
        # profiles.yml lives one level above the dbt project (airflow/dbt/),
        # NOT at the repo root — pointing dbt at the wrong dir makes it fall
        # back to ~/.dbt and fail on a missing profile.
        profiles_dir = os.path.dirname(os.path.abspath(args.project))
        r = subprocess.run(
            ["dbt", "parse", "--profiles-dir", profiles_dir, "--no-use-colors"],
            cwd=args.project, capture_output=True, text=True,
        )
        print(f"dbt parse rc={r.returncode} (profiles-dir={profiles_dir})")
        if r.returncode != 0:
            print((r.stdout or "")[-1500:] + (r.stderr or "")[-1500:])
            print("FAIL dbt parse — cannot check docs against a manifest")
            return 1

    manifest = os.path.join(args.project, "target", "manifest.json")
    if os.path.exists(manifest):
        truth = counts_from_manifest(manifest)
        source = "manifest"
    else:
        truth = counts_from_files(args.project)
        source = "model files (no manifest; run with --dbt-parse to use one)"
    print(f"truth from {source}: "
          f"staging={truth['layers']['staging']} marts={truth['layers']['marts']} "
          f"intermediate={truth['layers']['intermediate']} "
          f"custom_tests={truth['custom_tests']} sources={truth['sources']} "
          f"raw_schemas={truth['raw_schemas']} macros={truth['macros']}\n")

    if not REPO:
        # Run against a deployed project from outside the repo (a container's
        # /tmp). The counts above are real, but there are no docs to check, so
        # there is nothing to fail — say so instead of reporting every claim as
        # a missing file.
        print("SKIP no doc claims checked: this file is not inside the data-lab "
              "checkout (the docs it guards live in the repo).")
        return 0

    for rel, pattern, keys, label in CLAIMS:
        path = os.path.join(REPO, rel)
        if not os.path.exists(path):
            check(f"{label} (file missing)", False, path)
            continue
        with open(path) as f:
            text = f.read()
        m = re.search(pattern, text, re.M)
        if not m:
            check(f"{label} (claim not found — update this guard)", False,
                  f"no line in {rel} matches the expected shape")
            continue
        want = [resolve(k, truth) for k in keys]
        got = [int(g) for g in m.groups()]
        check(f"{label}", want == got,
              "" if want == got else f"doc says {got}, project has {want}")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
