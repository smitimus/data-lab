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

WHAT IS GUARDED, AND WHERE THE LINE IS NOW
------------------------------------------
The repo has two kinds of number and they are guarded differently:

* **Hand-written docs** — `AGENTS.md`, `airflow/README.md`, the dbt project's
  `AGENTS.md`. Nothing generates these, so each count in them is a frozen regex
  claim checked against the manifest (CLAIMS, below).
* **The DAG's own documentation** — `grocery_dbt.py`'s docstring and DAG
  description. These are GENERATED at DAG-parse time from the manifest by
  `airflow/dags/dbt_inventory.py` (t_15daab4a), so they contain no literal to
  match. They are guarded STRUCTURALLY instead: the file must import the
  generator and must not also carry a hand-typed count
  (check_generated_claim / GENERATED_CLAIMS). The generator's own correctness —
  that it emits the manifest's numbers — is proved by
  `tests/test_dbt_inventory.py`.

The distinction matters: before t_15daab4a both kinds were checked the same
way, by matching digits in the file. That worked only while the numbers were
typed, and it is what let the DAG's own two claims drift independently of the
docs next to them.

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

TWO PROJECTS, TWO SETS OF CLAIMS (t_3c8e36ba)
The support pipeline is a separate dbt project (`airflow/dbt/support/`) with
its own DAG, and it drifted in exactly the class this file exists to stop: the
DAG description claimed "8 singular tests … counts derived from the manifest"
while `tests/` held 9, and the comment enumerating those tests still listed the
eight. So the guard covers both projects now, and for support it additionally
refuses the *shape* of the defect rather than just the number:

  * every live count claim in `airflow/dbt/support/README.md` is checked
    against the support manifest;
  * `support_dbt.py`'s `description=` must contain NO hand-typed count (the
    count-free form is the only one that cannot rot, because the manifest is
    gitignored and a DAG cannot derive it at import time);
  * no "<n> singular tests" phrasing anywhere in that file — words rot too;
  * every `tests/*.sql` in the project must be NAMED in the comment above
    `dbt_test_marts`, so adding the tenth test fails the guard until the layer
    documentation is updated with it.

The support project is found as the sibling of `--project` (pass
`--support-project` to point elsewhere); with no support project present the
guard prints a SKIP naming the path it looked in, rather than passing silently.

THE PROFILE'S PROSE (t_983b1608)
`airflow/dbt/profiles.yml` is shared by both projects, so it sits outside
either project's docs and outside this guard's original scope. Its support
block nonetheless described the project as "17 models" while the tree held 20
— wrong on the day it was written (bba24bf), not drift. The count was
incidental to the sentence, which argues `threads: 2` against grocery's 4, so
it is gone. `check_profile_prose()` refuses the shape rather than the number:
no hand-typed dbt count may reappear in that file, because nothing derives it
there and it would rot exactly as this one did.

THE CUSTOM-TEST SPLIT (t_59c7a132)
The custom-test sentence in `AGENTS.md` carries three numbers: the total and a
split — how many of those tests read a mart or intermediate model, and how many
do not. None of the three was guarded: the four other `custom_tests` claims —
three one-liners and the tree comment — sit on other lines, so this sentence
could be edited end to end with every claim still green (measured on
54f491a: "the other
33" → 32 stayed at 20 passed / 0 failed; on b63ce3d, before this extension,
"55 custom" → 54 or 56 stayed at 22 / 0). One claim now reads all three numbers
out of that single line. Both arms are derived, never differenced: each
`tests/assert_*.sql` is a READER when a `ref()` in it resolves to a
`models/marts/` or `models/intermediate/` model, and otherwise belongs to the
remainder. The same glob (or the same manifest test nodes) that produce the
total produce the arms, and any test that refs no model — a snapshot (`snap_*`)
or a source-only test — lands in the remainder by construction. The doc's tail
is matched too, because two tests in the remainder read snapshots and the
sentence used to call the whole remainder "staging-level or cross-source".

THE dbt PACKAGE CONTRACT (t_b4420e33)
Dependencies are only reproducible if the resolved set is committed: a tracked
`package-lock.yml` pins what a fresh clone and CI install, and `dbt_packages/`
must be ignored so `dbt deps` leaves `git status` clean. support shipped with
NEITHER half while grocery had both (t_60c236cc) and no check looked. This
guard walks EVERY directory under `airflow/dbt/` that holds a `dbt_project.yml`
— not the two projects it knows by name — and fails on an absent lock, an
untracked lock, or a `dbt_packages/` no tracked `.gitignore` rule covers. A
`check-ignore` hit is not enough on its own: the file holding the rule must be
tracked in THIS repository, the rule itself must be in its HEAD blob, and the
rule must still resolve for the probe with the machine's `core.excludesFile`
disabled — a clone's view. So an untracked `.gitignore`, an uncommitted edit to
a tracked one, or a machine-local `.git/info/exclude` / `core.excludesFile`
(even one naming a tracked, committed `.gitignore`) fails rather than passes,
because each protects one working copy and no clone. It reads the git index
and `.gitignore` only: no `dbt deps`, no manifest, no network.
`--packages-only` runs just this part, which is what CI's static job calls.

Run it:
    python airflow/dags/tests/test_manifest_vs_docs.py

or, from the dbt project with dbt on PATH:

    python airflow/dags/tests/test_manifest_vs_docs.py --dbt-parse

`--dbt-parse` re-runs `dbt parse` first so the manifest reflects the working
tree rather than a stale target/ directory.

Exit code 0 = pass, 1 = at least one claim is wrong (each named, with the
real number), 2 = the check could not run at all (no `git` binary on PATH),
deliberately distinct from 0 and 1 so an uncheckable git contract never reads
as a pass.
"""
from __future__ import annotations

import argparse
import ast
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

# The custom-test SPLIT (t_59c7a132). AGENTS.md states, next to the custom-test
# total, how many of those tests read a mart or intermediate model and how many
# do not. Until this claim existed neither arm was checked: mutating
# "the other 33" to "the other 32" on 54f491a still printed 20 passed / 0
# failed. Both arms are DERIVED from the tree — a test's `ref()` resolved to the
# layer of the model it names — and never differenced from the total, because a
# total-minus-readers arm stays right whenever two errors cancel.
MART_LAYERS = ("marts", "intermediate")

# `ref('model')` is the form used here; the two-argument
# `ref('package', 'model')` is accepted too and the LAST quoted argument is the
# model name in both. Matching the call rather than a bare `ref(` substring
# keeps a prose mention ("by substituting only the ref()") out of the count.
_REF_CALL = re.compile(r"ref\(\s*([^)]*)\)")
_REF_ARG = re.compile(r"['\"]([^'\"]+)['\"]")


def refs_in_sql(text: str) -> list[str]:
    """The model names a SQL file ref()s, newest-arg form included."""
    names = []
    for call in _REF_CALL.findall(text):
        args = _REF_ARG.findall(call)
        if args:
            names.append(args[-1])
    return names


def _split_from_manifest(nodes: dict, package: str) -> dict:
    """The two arms, from the manifest: a test is a READER when the layer of a
    model in its `depends_on` is marts/ or intermediate/.

    dbt records dependencies as unique ids (`model.grocery.mart_x`), so the
    node's own `path` is the layer source. A snapshot ref
    (`snapshot.grocery.snap_x`) or a source is not a model node and cannot make
    a test a reader — which is exactly the pair of `assert_snapshot_*` tests
    the doc sentence used to misdescribe.
    """
    model_layer = {
        k: v["path"].split("/", 1)[0]
        for k, v in nodes.items()
        if v["resource_type"] == "model" and v["package_name"] == package
    }
    mart = other = 0
    for v in nodes.values():
        if v["resource_type"] != "test":
            continue
        original = v.get("original_file_path", v["path"])
        if not (original.startswith("tests/")
                and os.path.basename(original).startswith("assert_")):
            continue
        layers = {model_layer.get(dep)
                  for dep in v.get("depends_on", {}).get("nodes", [])}
        if layers & set(MART_LAYERS):
            mart += 1
        else:
            other += 1
    return {"mart_or_intermediate": mart, "other": other}


def _split_from_files(project: str) -> dict:
    """The same two arms with no manifest: resolve each `ref()` name to the
    `models/<layer>/<name>.sql` that defines it.

    A ref that resolves to nothing (a snapshot's `snap_*`, which lives in
    `snapshots/`, not `models/`) or to a staging model puts the test in the
    second arm. The globs are the same ones `counts_from_files()` counts, so
    the two arms cover exactly the custom tests that function counts.
    """
    model_layers: dict[str, set[str]] = {}
    for layer in LAYERS:
        for path in glob.glob(os.path.join(project, "models", layer, "*.sql")):
            name = os.path.splitext(os.path.basename(path))[0]
            model_layers.setdefault(name, set()).add(layer)
    mart = other = 0
    for path in glob.glob(os.path.join(project, "tests", "assert_*.sql")):
        with open(path) as f:
            names = refs_in_sql(f.read())
        readable: set[str] = set()
        for name in names:
            readable |= model_layers.get(name, set())
        if readable & set(MART_LAYERS):
            mart += 1
        else:
            other += 1
    return {"mart_or_intermediate": mart, "other": other}


def package_of(project: str) -> str:
    """The dbt package name is the project directory's basename.

    `grocery` and `support` are separate dbt projects, so a hardcoded
    package name silently counts 0 models in the other one — a guard that is
    green on nothing. This file has already shipped one of those: the
    custom-test counter matched on `path`, which dbt rewrites to the bare
    filename, and reported 0 against a project with 15.
    """
    return os.path.basename(os.path.normpath(project))


def counts_from_manifest(manifest_path: str, package: str = "grocery") -> dict:
    """Layer sizes + custom-test count, per the manifest dbt built."""
    with open(manifest_path) as f:
        manifest = json.load(f)
    nodes = manifest["nodes"]

    layers = {}
    for layer in LAYERS:
        layers[layer] = sum(
            1 for k, v in nodes.items()
            if v["resource_type"] == "model"
            and v["package_name"] == package
            and v["path"].startswith(layer + "/")
        )

    # A custom test is a hand-written `tests/assert_*.sql`. dbt rewrites the
    # node's `path` to the BARE filename (`assert_timeclock_pairs.sql`) and
    # leaves the directory only in `original_file_path` (`tests/assert_…`), so
    # matching on `path` finds none of them — which is how this counter once
    # reported 0 against a project with 15. Count on original_file_path and
    # keep the assert_ prefix so a future non-assert test is not silently
    # folded into a number the docs describe as "custom assert_* tests".
    # The prefix filter is on the BASENAME, not the whole path: `path` is the
    # bare filename and `original_file_path` is `tests/<filename>`, so a
    # startswith on the full path would answer a different question. It has to
    # match counts_from_files()' `tests/assert_*.sql` glob exactly — the two
    # branches must return the same number for the same tree, or the same
    # commit demands N+1 docs numbers on a slot that has a manifest and N on a
    # fresh checkout that does not.
    #
    # The `assert_` filter applies to the COUNT only. The BASENAMES travel with
    # it unfiltered: the support DAG's comment above dbt_test_marts names every
    # singular test it selects, and the only way to keep that list from going
    # stale is to check it against this set (t_3c8e36ba — the list said "eight"
    # when the directory held nine). A non-assert test is still a test the
    # comment has to name; it just is not part of the "custom assert_*" number.
    custom_test_paths = {
        v.get("original_file_path", v["path"]) for k, v in nodes.items()
        if v["resource_type"] == "test"
        and v.get("original_file_path", v["path"]).startswith("tests/")
    }
    custom_tests = len({
        p for p in custom_test_paths
        if os.path.basename(p).startswith("assert_")
    })
    custom_test_names = sorted(os.path.basename(p) for p in custom_test_paths)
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
        "custom_test_names": custom_test_names,
        "test_split": _split_from_manifest(nodes, package),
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
    custom_test_names = sorted(
        os.path.basename(p) for p in glob.glob(os.path.join(project, "tests", "*.sql"))
    )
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
    return {"layers": layers, "custom_tests": custom_tests,
            "custom_test_names": custom_test_names,
            "test_split": _split_from_files(project),
            "sources": n_sources, "raw_schemas": n_schemas, "macros": macros}


# ---------------------------------------------------------------- claims ----

# Each claim is (file, regex with a placeholder for the number, layer, label).
# The regexes deliberately match the *shape* of the sentence, not a literal
# number, so the guard still applies after someone edits the surrounding prose.
CLAIMS = [
    ("AGENTS.md",
     # The PATH is deliberately not pinned: an absolute slot path in this file is
     # what the public-mirror scan refuses (t_713d8946), so the row must be free
     # to carry a repo-relative one. Any run of non-backtick characters before
     # the project name matches; the three COUNTS are the claim.
     r"dbt project: `[^`]*airflow/dbt/grocery/` \((\d+) staging models, "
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

    # The whole custom-test sentence (t_59c7a132): total and both split arms.
    # The total could be edited with every gate green before this claim — the
    # four other `custom_tests` claims are the three one-liners and the dbt tree
    # comment, none of which sits on this line. The tail after the numbers is
    # part of the match on purpose: two of the second arm's tests read
    # snapshots, so "staging-level or cross-source" described them wrongly, and
    # a revert to that wording must fail here rather than pass as a claim that
    # happens to sit next to the right digits.
    ("AGENTS.md",
     r"^- (\d+) custom `assert_\*` tests across the whole project .*?; "
     r"(\d+) of them read a mart or intermediate model, the other (\d+) assert "
     r"staging-level, snapshot or cross-source invariants",
     ("custom_tests", "test_split_mart", "test_split_other"),
     "AGENTS.md: the custom-test totals and split (mart readers vs the rest)"),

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
]

# ------------------------------------------------- support project claims ----
# support (t_3c8e36ba) is a SECOND dbt project with its own docs, and it had
# already drifted the same way grocery did: support_dbt.py's description claimed
# "8 singular tests … counts derived from the manifest" while tests/ held 9.
# Only LIVE claims are listed. airflow/dbt/support/README.md's "Round 1/2"
# sections are dated measurements — 194 and 196 data tests at the time they were
# written — and are deliberately left as history, not asserted.
SUPPORT_CLAIMS = [
    ("airflow/dbt/support/README.md",
     r"dbt project: `airflow/dbt/support/` \((\d+) staging views → "
     r"(\d+) intermediate → (\d+) marts\)",
     ("staging", "intermediate", "marts"),
     "support README: the dbt project layout line"),
]

# The support DAG's description is count-FREE by design: it is not derivable at
# DAG-import time (target/manifest.json is gitignored, so a DAG that read it
# would fail to import on a fresh deploy), so the only stable form is prose with
# no number in it, and the numbers live in the README above. These two patterns
# enforce that — a count written as a word rots exactly like a digit, which is
# how "the eight singular tests" survived in a comment.
_NUM = r"(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)"
LAYER_COUNT_CLAIM = re.compile(
    _NUM + r"\s+(?:staging|intermediate|mart|singular|data|dbt)?\s*"
    r"(?:models?|views?|tables?|tests?)\b", re.I)
SINGULAR_COUNT_CLAIM = re.compile(_NUM + r"\s+singular\s+tests?\b", re.I)


def resolve(key: str, truth: dict) -> int:
    if key in ("custom_tests", "sources", "raw_schemas", "macros"):
        return truth[key]
    if key == "test_split_mart":
        return truth["test_split"]["mart_or_intermediate"]
    if key == "test_split_other":
        return truth["test_split"]["other"]
    return truth["layers"][key]


def check_generated_claim(rel: str, label: str) -> bool:
    """Is this file's documentation number GENERATED rather than typed?

    Some counts cannot be checked by reading a file: they are computed from the
    manifest at DAG-parse time and never appear in source at all. For those the
    claim that matters is structural — the file must REFERENCE the generated
    value instead of carrying a literal — so that the number cannot become a
    frozen copy again.

    Checked two ways, because either alone is weak:
      * the file imports the generator and binds the description to it, and
      * a literal layer count of the shape `N <layer> models|views|tables` does
        NOT appear in the file. The second is what would catch someone
        reintroducing a hand-written count as a string literal while leaving the
        generated one in place.
    """
    path = os.path.join(REPO, rel)
    if not os.path.exists(path):
        print(f"  reason: {path} does not exist")
        return False
    with open(path) as f:
        text = f.read()

    # The import must be a real AST import statement, NOT merely the string
    # "dbt_inventory" appearing somewhere in the file. The DAG's docstring
    # names the module in prose, so a substring check passes a file that has
    # stopped importing it entirely — which is exactly the regression this
    # claim has to catch (verified: a substring check was fooled by it).
    try:
        tree = ast.parse(text)
    except SyntaxError as exc:
        print(f"  reason: {rel} does not parse: {exc}")
        return False
    imports_generator = any(
        (isinstance(node, ast.Import) and
         any(a.name == "dbt_inventory" for a in node.names)) or
        (isinstance(node, ast.ImportFrom) and node.module == "dbt_inventory")
        for node in ast.walk(tree)
    )
    if not imports_generator:
        print(f"  reason: {rel} does not import dbt_inventory, so its "
              "documentation numbers cannot be generated")
        return False

    frozen = re.findall(
        r"\b(\d+)\s+(?:staging|intermediate|mart|marts|snapshot|snapshots)\s+"
        r"(?:models|views|tables|model|view|table)\b", text)
    if frozen:
        print(f"  reason: {rel} still hardcodes a layer count {frozen}; "
              "the number must come from the manifest")
        return False

    return True


# ------------------------------------------------------------------ run ----

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def check_claims(truth: dict, claims) -> None:
    """Assert every (file, pattern, keys) doc claim against one project's truth."""
    for rel, pattern, keys, label in claims:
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


def check_support_dag_prose(truth: dict) -> None:
    """support_dbt.py's own prose: no hand-typed count, and every test named.

    Two independent failures, both measured on the support branch before this
    guard existed (t_3c8e36ba):

      * the DAG `description=` carried "8 singular tests" while the project had
        9 — and said the numbers were manifest-derived, which is what made it
        worse than an ordinary stale comment;
      * the comment above `dbt_test_marts` enumerated the singular tests, so
        adding the ninth left the list one short and nothing noticed.

    The test-name check is deliberately strict: a new singular test must be
    named in that comment (one line, saying which layer it reads) or this fails.
    That is the point — the list is the only place the layer spans are written
    down, so silence is the failure mode.
    """
    rel = "airflow/dags/support_dbt.py"
    path = os.path.join(REPO, rel)
    if not os.path.exists(path):
        check(f"{rel} (file missing)", False, path)
        return
    with open(path) as f:
        text = f.read()

    m = re.search(r"description=\((.*?)\),\n", text, re.S)
    if not m:
        check(f"{rel}: the DAG description (claim not found — update this guard)",
              False, "no description=( … ), block matches the expected shape")
    else:
        body = m.group(1)
        hit = LAYER_COUNT_CLAIM.search(body)
        check(f"{rel}: the DAG description states no hand-typed counts",
              hit is None,
              "" if hit is None else
              f"description says {hit.group(0)!r}; describe the layer, not its"
              f" size (the size is checked in the README)")

    hit = SINGULAR_COUNT_CLAIM.search(text)
    check(f"{rel}: no '<n> singular tests' anywhere in the file", hit is None,
          "" if hit is None else
          f"says {hit.group(0)!r}; say 'every singular test under tests/'"
          f" instead of a number")

    names = [os.path.splitext(n)[0] for n in truth["custom_test_names"]]
    missing = [n for n in names if n not in text]
    check(f"{rel}: names every singular test in tests/", not missing,
          "" if not missing else
          f"not named in {rel}: {missing} — add them to the dbt_test_marts "
          f"comment (a test that is not named there is undocumented)")


def check_profile_prose() -> None:
    """profiles.yml's comments: no hand-typed dbt count (t_983b1608).

    The file is shared by both projects and was outside every check here, so
    its support block could say "this project is 17 models" against a tree
    that held 20 — wrong when written, not drift. The number was incidental
    to the threads argument, so it is gone; this refuses the shape so the
    next one fails the gate instead of shipping. `LAYER_COUNT_CLAIM` is the same
    pattern `check_support_dag_prose()` applies to the support DAG's
    description — it catches digits and the spelled-out counts through twelve
    alike.
    """
    rel = "airflow/dbt/profiles.yml"
    path = os.path.join(REPO, rel)
    if not os.path.exists(path):
        check(f"{rel} (file missing)", False,
              "profiles.yml is part of the tree this guard checks")
        return
    with open(path) as f:
        text = f.read()
    hit = LAYER_COUNT_CLAIM.search(text)
    check(f"{rel}: comments state no hand-typed dbt counts", hit is None,
          "" if hit is None else
          f"says {hit.group(0)!r}; describe the project, not its size — a"
          f" count here is not derivable from anything and rots (t_983b1608)")


# ------------------------------------------------- dbt package contract ----
#
# t_b4420e33. dbt dependencies are only reproducible if the resolved set is
# committed: `packages.yml` states the constraints, `package-lock.yml` pins the
# versions a fresh clone and CI will install, and `dbt_packages/` is the
# installed tree that must stay invisible to git. Two dbt projects live under
# airflow/dbt/; support shipped with NEITHER half while grocery had both
# (t_60c236cc) and nothing noticed, because no check looked. This walks every
# dbt project under airflow/dbt/ rather than naming the two it knows, so the
# third project cannot repeat it silently.
#
# No `dbt deps`, no manifest, no network: both questions are about the REPO,
# not about resolution. "Is the lock tracked?" is the git index. "Is the
# installed tree ignored?" is the tracked .gitignore, resolved by git itself.
#
# A tree with no git work tree (an exported tarball, or a `git archive` before
# it is re-initialised) cannot answer either question. That is a FAILURE, not a
# skip: an unverifiable contract is how the defect shipped in the first place.

PACKAGE_LOCK = "package-lock.yml"
DBT_PACKAGES = "dbt_packages"
# git check-ignore must be given a path it can classify. A `dbt_packages/`
# IGNORE PATTERN matches the directory, but the bare path without a trailing
# slash does not match a directory that does not exist yet (measured:
# `git check-ignore airflow/dbt/support/dbt_packages` exits 1 on a fresh
# checkout, while `.../dbt_packages/dbt_utils/dbt_project.yml` exits 0 with the
# rule). Probe the file a resolved dbt_utils writes, which exists after any
# `dbt deps` and must never show up in `git status`.
IGNORE_PROBE = os.path.join(DBT_PACKAGES, "dbt_utils", "dbt_project.yml")
# `git check-ignore -v` prints `<source>:<line>:<pattern>\t<pathname>`. The
# source is the exclude file the rule came from; a pattern can contain colons,
# so take the LAST numeric field as the line number.
IGNORE_RULE = re.compile(r"^(.*):(\d+):(.*)$")


def _ignore_rule_source(repo_root: str, stdout: str,
                        probe_rel: str) -> tuple[str, str]:
    """Split a `git check-ignore -v` hit into (rule, problem).

    A hit is only EVIDENCE if the file holding the rule is a tracked,
    committed `.gitignore` of THIS repository AND a clone would read that rule
    for `probe_rel`. `git check-ignore` is happy to answer from an untracked
    `.gitignore` (one a human added locally and forgot to commit), from
    `.git/info/exclude`, or from `core.excludesFile` — which exist on one
    machine and on no clone. `core.excludesFile` is the sharp edge: it can
    name a file that IS tracked and committed (a decoy such as
    `ci/excludes.txt`, or even a `ci/.gitignore` that governs a different
    directory), so tracked-ness, the `.gitignore` basename and the HEAD-blob
    check all pass while no clone ever reads that rule for this path.
    Re-resolving with the machine's `core.excludesFile` disabled is the view a
    clone has, and it must report the same source and pattern. That is the
    t_60c236cc failure one level over: the ignore line was "only invisible
    because a human remembered to add the line", and a rule that is not
    committed to a clone-effective `.gitignore` leaves a fresh clone exactly
    as dirty while this gate reports PASS.

    Returns ("<source>:<line>:<pattern>", "") when the rule is owned by a
    tracked, committed `.gitignore` that a clone honours, else ("<rule>",
    "<why it is not evidence>").
    """
    rule = stdout.split("\t", 1)[0].strip()
    m = IGNORE_RULE.match(rule)
    if not m:
        return rule, f"cannot parse an ignore-rule source out of {rule!r}"
    source, pattern = m.group(1), m.group(3)
    root = os.path.realpath(repo_root)
    src = os.path.realpath(source if os.path.isabs(source)
                           else os.path.join(repo_root, source))
    if src != root and not src.startswith(root + os.sep):
        return rule, (f"the matching rule lives in {source}, outside this "
                      "repository — a local excludes file is absent from "
                      "every clone, so it protects nothing CI can see")
    rel = os.path.relpath(src, root).replace(os.sep, "/")
    r = _git(repo_root, "ls-files", "--error-unmatch", "--", rel)
    if r.returncode != 0:
        return rule, (f"the matching rule ({rel}:{m.group(2)}:{pattern}) "
                      f"lives in {rel}, which is not a tracked file in this "
                      "repository — commit it, or a fresh clone stays "
                      "unprotected")
    # Tracked and committed is still not enough for a non-.gitignore file:
    # `core.excludesFile` accepts any path, so a decoy can be a tracked,
    # committed blob that no clone treats as an exclude source (t_03040086).
    # `.gitignore` is the only exclude file git reads from a checkout.
    if os.path.basename(src) != ".gitignore":
        return rule, (f"the matching rule ({rel}:{m.group(2)}:{pattern}) "
                      f"lives in {rel}, which is not a .gitignore — git "
                      "reads committed exclude rules only from .gitignore "
                      "files, so this rule (a machine-local core.excludesFile "
                      "source, most likely) protects this checkout and no "
                      "clone")
    # Tracked is not enough: a tracked .gitignore edited locally (the rule
    # added, not committed) protects this working copy and no clone. The rule
    # must be in the COMMITTED blob, which is what a clone and CI check out.
    # Compare pattern text, not the line number: an unrelated edit above it
    # legitimately shifts the line in the working copy.
    blob = _git(repo_root, "show", f"HEAD:{rel}")
    if blob.returncode != 0:
        return rule, (f"cannot read {rel} from HEAD — the rule is not in the "
                      "committed tree")
    committed = [line.strip() for line in blob.stdout.splitlines()]
    try:
        committed_line = committed.index(pattern.strip()) + 1
    except ValueError:
        return rule, (f"the matching rule ({rel}:{m.group(2)}:{pattern}) is "
                      f"only in the working copy — HEAD:{rel} does not hold "
                      f"{pattern.strip()!r}, so a fresh clone is unprotected")
    # Tracked, committed and named .gitignore is still not proof that a clone
    # reads THIS rule for THIS path: `core.excludesFile` may point at a tracked
    # `ci/.gitignore` (a decoy) whose pattern never governs the probe, and a
    # nested .gitignore governs only its own directory. Re-resolve with the
    # machine's excludes file disabled — that is a clone's view — and require
    # the same source and pattern (t_03040086). An empty `core.excludesFile=`
    # behaves as unset (measured on git 2.56), so the probe still resolves
    # through .gitignore files alone.
    clean = _git(repo_root, "-c", "core.excludesFile=", "check-ignore", "-v",
                 "--", probe_rel)
    if clean.returncode == 1:
        return rule, (f"the matching rule ({rel}:{m.group(2)}:{pattern}) is "
                      "only active with this machine's core.excludesFile — "
                      "no clone reads it for this path")
    if clean.returncode != 0:
        why = (clean.stderr.strip().splitlines() or
               [f"git rc={clean.returncode}"])[0]
        return rule, (f"cannot re-resolve the ignore rule for {probe_rel} "
                      f"without this machine's core.excludesFile: {why}")
    clean_rule = clean.stdout.split("\t", 1)[0].strip()
    cm = IGNORE_RULE.match(clean_rule)
    if not cm:
        return rule, (f"cannot parse an ignore-rule source out of "
                      f"{clean_rule!r}")
    clean_source, clean_pattern = cm.group(1), cm.group(3)
    clean_src = os.path.realpath(
        clean_source if os.path.isabs(clean_source)
        else os.path.join(repo_root, clean_source))
    if clean_src != src or clean_pattern != pattern:
        return rule, (f"the matching rule ({rel}:{m.group(2)}:{pattern}) is "
                      "not the rule a clone resolves for this path — with "
                      "this machine's core.excludesFile disabled git reports "
                      f"{clean_rule}")
    return f"{rel}:{committed_line}:{pattern}", ""


def dbt_projects(dbt_root: str) -> list[str]:
    """Every dbt project under `dbt_root` — any dir holding dbt_project.yml.

    `dbt_packages/`, `target/` and `logs/` are pruned: a package's own
    dbt_project.yml is not a project of this repo, and an installed tree at a
    checkout that predates its ignore rule would otherwise be walked as one.
    """
    found: list[str] = []
    if not os.path.isdir(dbt_root):
        return found
    for dirpath, dirnames, filenames in os.walk(dbt_root):
        dirnames[:] = sorted(d for d in dirnames
                             if d not in (DBT_PACKAGES, "target", "logs"))
        if "dbt_project.yml" in filenames:
            found.append(dirpath)
    return found


class GitUnavailable(RuntimeError):
    """git could not be executed at all, so the check cannot run."""


def _git(root: str, *argv: str) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(["git", "-C", root, *argv],
                              capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:
        raise GitUnavailable(
            "git is not installed (no `git` binary on PATH) — the dbt package "
            "contract cannot be checked without it; install git and re-run"
        ) from exc


def _git_failure_reason(proc: subprocess.CompletedProcess) -> str:
    """Name WHY git could not answer, instead of calling every failure
    "not a git work tree" (t_5fda34e2).

    `detected dubious ownership` is not a tree without a repository: the
    repository is there and git declined to read it because it is owned by a
    different uid. Reporting "no repository" there sent a full-cycle verdict
    off to blame the docs for a doc count that was right. The remedy is one
    config entry, so name it; any other failure carries git's own stderr.
    """
    lines = [ln.strip() for ln in (proc.stderr or "").splitlines() if ln.strip()]
    msg = lines[0] if lines else f"git exited {proc.returncode} with no message"
    if "dubious ownership" in msg:
        hit = re.search(r"repository at '([^']+)'", msg)
        where = hit.group(1) if hit else "the repository root"
        return (f"git refused this tree as dubious ownership ({msg}) — it is "
                f"owned by a uid other than this one; mark it safe for this "
                f"user: `git config --global --add safe.directory {where}` "
                f"(or `git config --system --add safe.directory {where}`)")
    return f"git rev-parse --show-toplevel failed: {msg}"


def _repo_root_for(dbt_root: str) -> tuple[str, str]:
    """(work tree, "") that OWNS `dbt_root`, or ("", reason it could not be
    established).

    `git rev-parse --show-toplevel` answers for an ENCLOSING repository, which
    is the wrong answer for a tree that is merely nested inside one — an
    exported tree under $HOME, or a `git archive` unpacked beside a checkout.
    Reading that repository's index and .gitignore would judge this tree by
    files it does not own. Measured on the 9684733 archive restored under the
    profile cache: grocery's present lock read as "untracked" and BOTH
    `dbt_packages/` probes matched an unrelated ancestor's `cache/` rule, i.e.
    a green line on the shape this guard exists to reject. So the top level
    must be the repository whose `airflow/dbt` this is; anything else is
    unverifiable and fails closed.

    The reason is carried back to the caller so the verdict names the real
    cause (dubious ownership, git absent, wrong top level) rather than
    flattening every failure to "not a git work tree" (t_5fda34e2).
    """
    top = _git(dbt_root, "rev-parse", "--show-toplevel")
    if top.returncode != 0:
        return "", _git_failure_reason(top)
    root = top.stdout.strip()
    owned = os.path.join(root, "airflow", "dbt")
    if os.path.realpath(owned) == os.path.realpath(dbt_root):
        return root, ""
    return "", (f"git top level is {root}, which does not own {dbt_root} "
                f"(expected {owned})")


def check_package_contract(dbt_root: str) -> None:
    """The lock/ignore contract for every dbt project under `dbt_root`.

    Reports one PASS line per project with the ignore rule's `file:line`, or a
    FAIL line naming the absent lock / missing rule. `check()` records both, so
    main()'s exit code follows.
    """
    projects = dbt_projects(dbt_root)
    if not projects:
        check("dbt package contract: a dbt project exists to check", False,
              f"no dbt_project.yml under {dbt_root}")
        return

    repo_root, reason = _repo_root_for(dbt_root)
    if not repo_root:
        print(f"  note: cannot establish the git work tree that owns {dbt_root}"
              f" — {reason}")
        print("  note: tracked-ness and ignore rules are FAILED below rather "
              "than read from a repository that does not own this tree")

    for project in projects:
        if repo_root:
            label = os.path.relpath(project, repo_root).replace(os.sep, "/")
        else:
            label = "airflow/dbt/" + os.path.relpath(
                project, dbt_root).replace(os.sep, "/")

        if os.path.isfile(os.path.join(project, "packages.yml")):
            lock_rel = f"{label}/{PACKAGE_LOCK}"
            lock_path = os.path.join(project, PACKAGE_LOCK)
            if not os.path.isfile(lock_path):
                check(f"dbt package contract: {lock_rel} exists", False,
                      f"{label}/packages.yml declares packages; without the "
                      "lock a fresh clone resolves them unpinned")
            elif not repo_root:
                check(f"dbt package contract: {lock_rel} is tracked and "
                      "committed", False,
                      f"{reason} — cannot prove the lock is in the "
                      "repository (an untracked lock is absent from every "
                      "clone and from CI)")
            else:
                r = _git(repo_root, "ls-files", "--error-unmatch", "--",
                         lock_rel)
                detail = ""
                committed = r.returncode == 0
                if not committed:
                    detail = (r.stderr.strip().splitlines() or
                              ["not tracked"])[0]
                    detail += (" — commit it: a lock that is not tracked is "
                               "absent from every clone and from CI")
                else:
                    # Tracked is not enough — the same reason the ignore half
                    # proves its rule from HEAD. A lock `git add`ed but never
                    # committed sits in this machine's index; a fresh clone and
                    # CI check out no file and resolve the packages unpinned
                    # (t_03040086).
                    head = _git(repo_root, "cat-file", "-e",
                                f"HEAD:{lock_rel}")
                    if head.returncode != 0:
                        committed = False
                        detail = (f"staged but not committed — HEAD does not "
                                  f"hold {lock_rel}, so a fresh clone and CI "
                                  "check out no lock")
                check(f"dbt package contract: {lock_rel} is tracked and "
                      "committed", committed, detail)

        probe_rel = f"{label}/{IGNORE_PROBE}"
        name = f"dbt package contract: {label}/{DBT_PACKAGES}/ is ignored"
        if not repo_root:
            check(name, False,
                  f"{reason} — cannot resolve an ignore rule")
            continue
        r = _git(repo_root, "check-ignore", "-v", "--", probe_rel)
        if r.returncode == 0:
            # "<source>:<line>:<pattern>\t<path>" — the file:line IS the
            # product (it names which .gitignore keeps the tree invisible),
            # but only when that file is tracked here, named .gitignore, and
            # still resolves for this probe without the machine's
            # core.excludesFile: check-ignore also answers from an untracked
            # .gitignore or a machine-local info/exclude, which protect no
            # clone (see _ignore_rule_source).
            rule, problem = _ignore_rule_source(repo_root, r.stdout, probe_rel)
            check(name, not problem,
                  f"rule {rule} covers {probe_rel}" if not problem else problem)
        elif r.returncode == 1:
            check(name, False,
                  f"no ignore rule matches {probe_rel} — add "
                  f"`{DBT_PACKAGES}/` (or `{label}/{DBT_PACKAGES}/`) to a "
                  "tracked .gitignore, or every `dbt deps` dirties the tree")
        else:
            check(name, False, r.stderr.strip() or f"git rc={r.returncode}")


def _run_package_contract(dbt_root: str) -> bool:
    """Run check_package_contract; False if git cannot be executed at all.

    A missing `git` binary is "could not run", not "the contract is violated":
    main() exits 2 (the check_slot_tree_freshness shape) with a clean message
    instead of a traceback, and never reports a PASS either (t_5fda34e2).
    """
    try:
        check_package_contract(dbt_root)
    except GitUnavailable as exc:
        # stdout, like every other line this script prints: the truth lines
        # already written stay above the refusal in a captured log.
        print(f"dbt package contract UNRUNNABLE: {exc}")
        return False
    return True


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dbt-parse", action="store_true",
                    help="run `dbt parse` first so the manifest matches the working tree")
    ap.add_argument("--packages-only", action="store_true",
                    help="check only the dbt package contract (lock tracked, "
                         "dbt_packages/ ignored) and exit; no dbt, no network")
    ap.add_argument("--project", default=None,
                    help="the grocery dbt project (default: the one in this "
                         "checkout)")
    ap.add_argument("--support-project", default=None,
                    help="path to the support dbt project (default: sibling of --project)")
    args = ap.parse_args()
    project = args.project or DBT_PROJECT

    # The package contract needs no dbt, no manifest and no checkout docs: it
    # asks git about the repository. `--packages-only` is the CI entry point —
    # it must answer before anything is installed and exit with the same
    # PASS/FAIL accounting as the doc claims.
    if args.packages_only:
        # Honour --project: a tree that is not this checkout (the 9684733
        # control archive) must be judged, not silently replaced by REPO's.
        if args.project:
            proj = os.path.abspath(args.project)
            dbt_root = (os.path.dirname(proj)
                        if os.path.isfile(os.path.join(proj, "dbt_project.yml"))
                        else proj)
        elif REPO:
            dbt_root = os.path.join(REPO, "airflow", "dbt")
        else:
            dbt_root = os.path.dirname(os.path.abspath(DBT_PROJECT))
        if not _run_package_contract(dbt_root):
            return 2
        print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
        if FAIL:
            print("failed:", FAIL)
            return 1
        return 0

    support_project = args.support_project or os.path.join(
        os.path.dirname(os.path.abspath(project)), "support")

    # profiles.yml lives one level above the dbt project (airflow/dbt/),
    # NOT at the repo root — pointing dbt at the wrong dir makes it fall
    # back to ~/.dbt and fail on a missing profile.
    parse_failed = False
    if args.dbt_parse:
        for project_path in (project, support_project):
            if not os.path.isdir(project_path):
                print(f"dbt parse SKIP {project_path} (no such project)")
                continue
            profiles_dir = os.path.dirname(os.path.abspath(project_path))
            r = subprocess.run(
                ["dbt", "parse", "--profiles-dir", profiles_dir, "--no-use-colors"],
                cwd=project_path, capture_output=True, text=True,
            )
            print(f"dbt parse rc={r.returncode} {project_path} (profiles-dir={profiles_dir})")
            if r.returncode != 0:
                print((r.stdout or "")[-1500:] + (r.stderr or "")[-1500:])
                print("FAIL dbt parse — cannot check docs against a manifest")
                parse_failed = True
    if parse_failed:
        return 1

    def truth_for(project: str) -> tuple[dict, str]:
        manifest = os.path.join(project, "target", "manifest.json")
        if os.path.exists(manifest):
            return counts_from_manifest(manifest, package_of(project)), "manifest"
        return counts_from_files(project), \
            "model files (no manifest; run with --dbt-parse to use one)"

    truth, source = truth_for(project)
    split = truth["test_split"]
    print(f"truth from {source}: "
          f"staging={truth['layers']['staging']} marts={truth['layers']['marts']} "
          f"intermediate={truth['layers']['intermediate']} "
          f"custom_tests={truth['custom_tests']} sources={truth['sources']} "
          f"raw_schemas={truth['raw_schemas']} macros={truth['macros']} "
          f"test_split={split['mart_or_intermediate']}+{split['other']}\n")

    support_truth = None
    if os.path.isdir(support_project):
        support_truth, s_source = truth_for(support_project)
        print(f"truth from {s_source} [support]: "
              f"staging={support_truth['layers']['staging']} "
              f"intermediate={support_truth['layers']['intermediate']} "
              f"marts={support_truth['layers']['marts']} "
              f"custom_tests={support_truth['custom_tests']} "
              f"sources={support_truth['sources']} "
              f"raw_schemas={support_truth['raw_schemas']}\n")

    if not REPO:
        # Run against a deployed project from outside the repo (a container's
        # /tmp). The counts above are real, but there are no docs to check, so
        # there is nothing to fail — say so instead of reporting every claim as
        # a missing file.
        print("SKIP no doc claims checked: this file is not inside the data-lab "
              "checkout (the docs it guards live in the repo).")
        return 0

    # t_b4420e33. One addition to this checker rather than a third script: the
    # package contract is a dbt-tree property like the doc counts, it needs no
    # dbt, and it must be checked on every project the tree holds — not just
    # the two this file knows by name.
    if not _run_package_contract(os.path.join(REPO, "airflow", "dbt")):
        return 2

    # t_983b1608: the shared profile's comments are prose like any other doc,
    # but they belong to neither project's docs tree, so this is where they
    # are checked. Count-free by design: nothing derives these comments.
    check_profile_prose()

    # The split must cover exactly the custom tests the count above names: two
    # independent derivations (globs, or manifest nodes) that disagree would let
    # both arms be "right" about different sets. Reported separately so a fork
    # fails here instead of surfacing as a confusing doc mismatch.
    split = truth["test_split"]
    check("the custom-test split covers every custom test",
          split["mart_or_intermediate"] + split["other"] == truth["custom_tests"],
          "" if split["mart_or_intermediate"] + split["other"] == truth["custom_tests"]
          else f"split {split['mart_or_intermediate']}+{split['other']} does not "
               f"sum to custom_tests={truth['custom_tests']}")

    check_claims(truth, CLAIMS)

    # grocery_dbt.py carries NO hardcoded count any more (t_15daab4a). Its
    # docstring and DAG description are GENERATED from the dbt manifest by
    # `dbt_inventory.py`, so there is nothing for a frozen regex to check:
    # such a match would only prove the number the GENERATOR emitted equals the
    # number the manifest holds, which is the generator's own test
    # (tests/test_dbt_inventory.py, cases 4 and 12). The two claims that used to
    # live in CLAIMS are deliberately GONE rather than rewritten — a pattern
    # matching nothing would report "claim not found" every run and teach
    # everyone to ignore this file.
    #
    # What replaces them is the structural claim: the file must derive its
    # documentation from the manifest, and must not also carry a hand-typed
    # count alongside it. It is checked on the GROCERY file only — the support
    # DAG is separately covered by check_support_dag_prose() below, which holds
    # its description to the same no-hand-typed-count rule (t_3c8e36ba).
    GENERATED_CLAIMS = [
        ("airflow/dags/grocery_dbt.py",
         "grocery_dbt.py: documentation numbers are GENERATED from the "
         "manifest, not typed"),
    ]

    for rel, label in GENERATED_CLAIMS:
        # check_generated_claim() returns a bool and does its own per-reason
        # diagnostics; check() reports the verdict. Don't print in both — that
        # double-reports every line.
        ok = check_generated_claim(rel, label)
        (PASS if ok else FAIL).append(label)
        print(("PASS " if ok else "FAIL ") + label)

    if support_truth is None:
        # Not a silent pass: say which project was not checked and why. A
        # deployed container that carries only grocery gets this line.
        print(f"SKIP support: no dbt project at {support_project} "
              f"(pass --support-project to point at one)")
    else:
        check_claims(support_truth, SUPPORT_CLAIMS)
        check_support_dag_prose(support_truth)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
