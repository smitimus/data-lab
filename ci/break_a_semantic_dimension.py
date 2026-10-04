#!/usr/bin/env python3
"""Break a semantic dimension on purpose, so the CI gate can be proven to go RED.

A gate that has never been seen failing is not a gate. The defect this breaker
exists for is LATENT in the worst way: `sm_inventory_turnover.yml` declared
`product_name` and `category` as categorical dimensions while
`mart_inventory_turnover` projected neither, and `dbt parse` returned rc=0 on
that tree. Nothing short of resolving the name in a query surfaced it:

    mf query --metrics units_sold_30d --group-by inventory_turnover__product_name
      -> ERROR: Database Error
         column "product_name" does not exist

So the breaker reproduces that exact shape, which is the only honest negative
control: a dimension the model does not project, with everything else intact --
valid YAML, a parse that succeeds, a real mart behind it.

Two break modes, because they are different defects and a check that only
catches one is half a gate:

  phantom-dimension  the semantic model declares a dimension the mart does not
                     project -- the t_d6812b2a defect, reproduced.
  phantom-entity     an `entities:` expr names a column the mart lacks. Caught
                     by the same check, and it is the shape currently live on
                     `supply_chain_summary` (`warehouse` -> warehouse_location_id).

`--restore` undoes the break in place. With no argument the break is applied and
the tree is left broken, so the caller can run the gate and then restore:

    python3 ci/break_a_semantic_dimension.py --project DIR phantom-dimension
    python3 ci/check_semantic_columns.py --project DIR ...   # expect exit 1
    python3 ci/break_a_semantic_dimension.py --project DIR --restore

SAFETY: refuses to touch a tree that already has a break in it, and writes a
marker so `--restore` can only undo a break this tool made.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

MARKER = ".semantic-dimension-broken"

BREAKS = {
    "phantom-dimension": {
        "file": "models/semantics/sm_inventory_turnover.yml",
        # A real column of the mart, renamed to a name it does not project. The
        # YAML stays valid and dbt still parses it -- that is the point.
        "find": "  - name: location_name\n    type: categorical\n",
        "replace": "  - name: location_name\n    type: categorical\n"
                   "  - name: not_a_real_column\n    type: categorical\n",
        "why": "declared dimension `not_a_real_column`, which mart_inventory_"
               "turnover does not project",
    },
    "phantom-entity": {
        "file": "models/semantics/sm_transport_load_summary.yml",
        "find": "  - name: warehouse\n    type: foreign\n"
                "    expr: warehouse_location_id\n",
        "replace": "  - name: warehouse\n    type: foreign\n"
                   "    expr: not_a_real_location_key\n",
        "why": "rewired entity `warehouse` to `not_a_real_location_key`, which "
               "mart_transport_load_summary does not project",
    },
}


def resolve_project(root: Path) -> Path:
    """Accept a REPO ROOT or a DBT PROJECT dir; return the project dir.

    Two callers with different conventions, measured on CT107: a repo checkout
    holds `airflow/dbt/grocery`, while a slot's deployed tree IS that project
    (`/opt/airflow/dbt/grocery`) with no `airflow/` above it. Hard-coding the
    first made every break report "fixture drift" against the second, which
    would have looked like the gate failing for the wrong reason.
    """
    nested = root / "airflow" / "dbt" / "grocery"
    if (nested / "models").is_dir():
        return nested
    if (root / "models").is_dir():
        return root
    return nested


def target_file(project: Path, rel: str) -> Path:
    return project / rel


def apply_break(project: Path, markers: Path, mode: str) -> str:
    """Break `mode` in the tree at `project`, and record it in `markers`.

    `markers` is passed rather than derived, because the marker deliberately
    sits BESIDE the project dir (`<dbt root>/.semantic-dimension-broken`) and not
    inside it: a marker file inside the project would land inside the dbt tree,
    where `dbt parse` sees an extra non-model file and the tree no longer
    matches the deployed one being tested.
    """
    spec = BREAKS[mode]
    target = target_file(project, spec["file"])
    if not target.is_file():
        raise SystemExit(f"FAIL: {target} not found -- fixture drift")
    text = target.read_text()
    if spec["find"] not in text:
        raise SystemExit(
            f"FAIL: fixture drift -- the anchor text is not in {spec['file']}.\n"
            f"  looking for:\n{spec['find']!r}\n"
            f"  This tool only breaks a tree whose shape it recognises; update "
            f"BREAKS when the semantic models change.")
    marker = markers / MARKER
    if marker.exists():
        raise SystemExit(
            f"FAIL: {marker} exists -- this tree is already broken. Run with "
            f"--restore first; refusing to stack breaks so the restore is "
            f"unambiguous.")
    target.write_text(text.replace(spec["find"], spec["replace"], 1))
    try:
        marker.write_text(f"{mode}\n{spec['file']}\n")
    except PermissionError:
        # The tree is not writable by this user, so the break cannot be undone
        # and must not be left behind silently. Revert and say so: a break that
        # outlives its marker would make every later run report "fixture drift"
        # for a reason nobody can find.
        target.write_text(text)
        raise SystemExit(
            f"FAIL: cannot write the marker {marker} (permission denied), so the "
            f"break would not be reversible. The edit has been reverted. Run as "
            f"the owner of the tree, or copy it somewhere writable first.")
    return spec["why"]


def restore(project: Path, markers: Path) -> None:
    marker = markers / MARKER
    if not marker.is_file():
        raise SystemExit(f"nothing to restore: no {marker}")
    lines = marker.read_text().splitlines()
    mode, rel = lines[0], lines[1]
    spec = BREAKS[mode]
    target = target_file(project, rel)
    text = target.read_text()
    if spec["replace"] not in text:
        raise SystemExit(f"FAIL: the break is not in {rel} any more -- refusing "
                         f"to guess. Restore it from version control.")
    target.write_text(text.replace(spec["replace"], spec["find"], 1))
    marker.unlink()
    print(f"restored {rel} (broke: {mode})")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("mode", nargs="?", choices=sorted(BREAKS),
                    help="which break to inject")
    ap.add_argument("--project", default=".",
                    help="repo root (holding airflow/dbt/grocery) OR a dbt "
                         "project dir such as /opt/airflow/dbt/grocery")
    ap.add_argument("--restore", action="store_true",
                    help="undo a break previously applied to this tree")
    args = ap.parse_args()

    project = resolve_project(Path(args.project).resolve())
    # The marker lives BESIDE the project, never inside it: inside, it would be
    # part of the dbt tree under test. On a slot that is <dbt root>/.
    markers = project.parent
    if args.restore:
        restore(project, markers)
        return 0
    if not args.mode:
        ap.error("give a break mode, or --restore")
    why = apply_break(project, markers, args.mode)
    print(f"broke ({args.mode}): {why}")
    print(f"  marker written to {markers / MARKER} -- undo with --restore")
    return 0


if __name__ == "__main__":
    sys.exit(main())
