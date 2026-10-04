#!/usr/bin/env python3
"""
check_manifest_matches_files.py — is the dbt manifest describing THIS tree?
===============================================================================

Run before any dbt invocation that is expensive enough to be worth stopping
(the DAG wires it into `run_marts`, the layer pinned at a 30-minute
`execution_timeout`):

    python /opt/airflow/dags/tools/check_manifest_matches_files.py
    python /opt/airflow/dags/tools/check_manifest_matches_files.py --project /path/to/grocery

Exit 0 = the manifest and the model files describe the same tree.
Exit 1 = they do not; every disagreement is named.
Exit 2 = the check could not run (missing/unreadable manifest). This is
deliberately DISTINCT from exit 1: a gate that cannot read its input must not
report the same verdict as a gate that found a problem, or a broken deploy
reads as a clean one.

WHAT IT GUARDS, AND WHY `target/run/` IS NOT THE THING
--------------------------------------------------------
CT107, 2026-10-04: `run_marts` hung for 30 minutes on
`mart_product_price_elasticity` while executing a correlated subquery reading
`stg_pos_price_history`. That SQL exists in no commit after `c4125774`
("measure price elasticity and promo lift", t_75b61c1a), and the shipped model
materialises in 38.7 ms against the 988.68 s dbt reported — so the node was not
slow, it was running SQL that is not in the repo.

The tempting fix is to check `target/run/<node>.sql` against the model file,
because that is where the stale SQL was recovered from. **That guards nothing.**
Measured on the same slot, read-only:

  * `target/run/` is an OUTPUT artifact. dbt writes it; it does not read it back
    to execute anything.
  * `target/` is gitignored (`airflow/dbt/.gitignore`), so no checkout can leave
    an artifact in it. It changes only when dbt itself runs.
  * The stale SQL was executed at 02:13:59 and 02:42:34 EDT while HEAD was
    `41e72b6c` — a tree that ALREADY contained `c4125774`
    (`merge-base --is-ancestor c4125774 41e72b6c` → yes). The model file on disk
    at run time was clean.
  * dbt logged `Partial parsing enabled: 0 files deleted, 0 files added, 0 files
    changed` → `no changes found, skipping parsing` for both runs. The parse
    that finally noticed the checkout (`4 files added, 1 files changed`) is at
    02:47:53, after both hangs.

dbt executes each node's `raw_code` **as held in `target/partial_parse.msgpack`**.
With partial parsing skipping, that is a previous generation's body, and the
only thing in the tree that still disagrees with the checkout. So the invariant
worth asserting is not "the compiled SQL matches" — it is "the manifest's record
of each node matches the file on disk".

THE INVARIANT
-------------
    manifest node['checksum']['checksum'] == sha256(<model file>, trailing newline stripped)

Verified exact on 101 of 101 SQL nodes on CT107. `raw_code` itself is the same
bytes minus the trailing newline dbt strips, so the checksum is the strict form:
it also catches a model whose body changed without dbt noticing.

One pass over the files, no dbt, no database, no Jinja render — which is what
keeps it inside the run's existing overhead instead of adding a re-parse.

CASES IT MAKES (each covered by ci/tests/test_check_manifest_matches_files.py)
  1  a node whose body changed on disk but not in the manifest — THE defect
  2  a model file with no node in the manifest: dbt would silently not build it
  3  a manifest node whose file is gone: dbt would run against nothing
  4  a disabled model (`enabled: false`) is not a disagreement — dbt skips it
  5  a node from an installed package (dbt_date) is not this project's model
  6  a manifest that is absent or unparseable is exit 2, never a pass and never
     reported as "the tree disagrees"
  7  the DAG wires this into run_marts, and the command actually runs the check
     (a helper nothing calls is not a guard — t_9d5620f9's lesson)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

# dbt resources whose body is a .sql file on disk and therefore comparable. The
# list is of RESOURCE TYPES, never of models: a name list here is the defect
# ci/check_manifest_vs_dag_docs.py 12a/12d exist to prevent.
SQL_RESOURCE_TYPES = ("model", "snapshot")


class ManifestUnreadable(RuntimeError):
    """The manifest could not be read — distinct from "it disagrees"."""


def file_digest(path: str) -> str:
    """sha256 of a model file, matching how dbt computes node['checksum'].

    dbt strips the trailing newline before hashing; hashing the raw bytes
    instead reports every model in the project as changed, which is a guard that
    cries wolf on all 101 nodes and is therefore ignored within a day.
    """
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read().decode().rstrip("\n").encode()).hexdigest()


def read_manifest(project: str, target_path: str = "target") -> dict:
    """Load target/manifest.json, or raise ManifestUnreadable."""
    path = os.path.join(project, target_path, "manifest.json")
    if not os.path.isfile(path):
        raise ManifestUnreadable(f"no manifest at {path} — run `dbt parse` first")
    try:
        manifest = json.load(open(path))
    except (OSError, ValueError) as exc:
        raise ManifestUnreadable(f"cannot read {path}: {exc}") from exc
    if not isinstance(manifest.get("nodes"), dict):
        raise ManifestUnreadable(f"{path} is not a dbt manifest (no nodes map)")
    return manifest


def project_nodes(manifest: dict, project_name: str | None = None) -> dict:
    """This project's enabled SQL nodes, by unique_id.

    Three filters, each earning its place:

    * resource_type in SQL_RESOURCE_TYPES — a test's SQL is generated, not a
      file, so there is nothing on disk to compare it to.
    * package_name == project_name — dbt_date's models live under
      dbt_packages/ and are not this project's models (the same trap
      check_manifest_vs_dag_docs case 13 pins).
    * not disabled — dbt excludes `enabled: false` nodes from the graph, so a
      parked model that has not been re-parsed is not a disagreement.
    """
    out = {}
    for uid, node in manifest["nodes"].items():
        if node.get("resource_type") not in SQL_RESOURCE_TYPES:
            continue
        if project_name and node.get("package_name") != project_name:
            continue
        if (node.get("config") or {}).get("enabled") is False:
            continue
        out[uid] = node
    return out


def sql_files_on_disk(project: str, dirs=("models", "snapshots")) -> dict:
    """{relative_path: abspath} for every .sql under the project's input dirs.

    Keyed by the relative path, because that is the join key both sides
    actually share: the manifest node's `original_file_path` and the file's
    location on disk are the same string. (Keying by a reconstructed
    unique_id instead is the trap this signature exists to avoid —
    `model.<name>` and `model.<package>.<name>` are different strings, so every
    node falsely reports itself out of scope.)

    Scans the DIRECTORIES rather than trusting the manifest's own list of them:
    a node added on disk but absent from a stale manifest is precisely one of
    the two defects this check exists for, so the file side has to be discovered
    independently of the manifest being tested.
    """
    found: dict[str, str] = {}
    for sub in dirs:
        base = os.path.join(project, sub)
        if not os.path.isdir(base):
            continue
        for dirpath, _dirs, files in os.walk(base):
            for fn in sorted(files):
                if fn.endswith(".sql"):
                    full = os.path.join(dirpath, fn)
                    found[os.path.relpath(full, project)] = full
    return found


def compare(manifest: dict, disk: dict, project: str) -> list[tuple[str, str]]:
    """Disagreements as (kind, detail), sorted.

    kind is a stable machine-readable word so a caller can distinguish a model
    that changed from a model that vanished without parsing prose.
    """
    problems: list[tuple[str, str]] = []
    nodes = project_nodes(manifest, manifest.get("metadata", {}).get("project_name"))

    # What the manifest TALKS ABOUT, which is not the same set as what it will
    # BUILD. A disabled node and a package's node are both absent from the graph
    # dbt builds, so neither is checksum-compared — but dbt did parse them, so
    # their files are not unknown files either. Measuring the file side against
    # the built set alone reports every parked or vendored model as
    # `file-unknown`, which is the cry-wolf this check cannot afford.
    mentioned = {
        node.get("original_file_path")
        for node in manifest["nodes"].values()
        if node.get("original_file_path")
    }

    for uid, node in sorted(nodes.items()):
        rel = node.get("original_file_path")
        if not rel:
            continue
        path = os.path.join(project, rel)
        if not os.path.isfile(path):
            problems.append(("file-gone",
                             f"{uid}: manifest lists {rel} but it is not on disk"))
            continue
        recorded = (node.get("checksum") or {}).get("checksum")
        try:
            actual = file_digest(path)
        except OSError as exc:
            problems.append(("unreadable", f"{uid}: {rel}: {exc}"))
            continue
        if recorded != actual:
            problems.append((
                "body-changed",
                f"{uid}: {rel} on disk is {actual[:12]} but the manifest holds "
                f"{(recorded or '<none>')[:12]} — dbt would execute the "
                f"manifest's copy, not this file; re-parse before running"))

    for rel, _path in sorted(disk.items()):
        if rel not in mentioned:
            name = os.path.basename(rel)[:-4]
            problems.append((
                "file-unknown",
                f"{name}: {rel} is on disk but absent from the manifest — dbt "
                f"would not build it at all; re-parse before running"))
    return problems


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Is the dbt manifest describing this tree?")
    ap.add_argument("--project", default=os.environ.get("DBT_PROJECT_DIR",
                                                        "/opt/airflow/dbt/grocery"),
                    help="dbt project dir (default: $DBT_PROJECT_DIR or "
                         "/opt/airflow/dbt/grocery)")
    ap.add_argument("--target-path", default="target",
                    help="dbt target-path (default: target)")
    args = ap.parse_args(argv)

    try:
        manifest = read_manifest(args.project, args.target_path)
    except ManifestUnreadable as exc:
        print(f"UNVERIFIABLE: {exc}", file=sys.stderr)
        print("This check cannot certify the tree. Refusing to pass.", file=sys.stderr)
        return 2

    disk = sql_files_on_disk(args.project)
    problems = compare(manifest, disk, args.project)

    print(f"project          : {args.project}")
    print(f"manifest nodes   : {len(project_nodes(manifest, manifest.get('metadata', {}).get('project_name')))}"
          f" (sql, enabled, this package)")
    print(f"sql files on disk: {len(disk)}")
    print(f"disagreements    : {len(problems)}")
    for kind, detail in problems:
        print(f"  [{kind}] {detail}")

    if problems:
        print(
            "\nThe dbt manifest does not describe the tree on disk. dbt executes\n"
            "the manifest's copy of each model, so building now runs code that is\n"
            "not in the checkout. Re-parse (`dbt parse`, or delete\n"
            "target/partial_parse.msgpack) and re-run.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())