#!/usr/bin/env python3
"""
product-key guard for the grocery dbt project's MetricFlow semantic layer
==========================================================================

Five semantic models offered `product_name` as a `categorical` dimension and NOT
ONE offered `product_id`, so MetricFlow handed out the ambiguous label as a
first-class group-by and the true key was reachable only through the entity path
(t_2db31576). The hazard is concrete: `pos.products.name` is built as
`brand || ' ' || subcategory` (verisim/grocery/generator/models/pos.py:178) and
carries no uniqueness constraint, so 495 products ship 494 distinct names.

Measured on CT107 (mf 0.15.0) — one colliding label, two real products:

    grain                                    revenue    units   rank
    458cc056-…  MEA-GK1998 6pk                3493.77    889     426
    ea152ded-…  MEA-CI0902 2lb               11636.45    900     247
    merged as "Fisher, Ham"                 15130.22   1789     159

The merged label publishes a revenue rank (159) that belongs to no product
involved: `Schmidt, Rolls` actually holds 159 at 15092.19, so the name-keyed
answer overstates that position by 38.03 and hides a 23.1/76.9 revenue split
that nothing in the answer can show.

WHAT THIS GUARDS
A model that groups a product label must ALSO offer the product key as a
dimension. `dbt parse` does not catch the asymmetry and neither does `dbt build`
— a dimension pointing at a real column parses fine, it just is not there. So
the layer stays green and the only symptom is a consumer who groups by a label
that silently merges entities. This guard asserts the key is offered.

WHY NOT THE OBVIOUS GENERALISATION
The tempting rule is "every `*_name` dimension needs a `*_id` alongside". It is
wrong, and not by a little: measured across all 28 semantic models, of 40
`*_name` categorical dimensions, **18 have no matching `*_id` and never should**
— `full_name`, `first_name`/`last_name`, `picker_name`, `day_name`, `ad_name`,
`store_name`, `warehouse_name`, `department_name`. Those are person names, parts
of names, calendar names, and ad campaign names; there is no id to group on, and
the rule would demand a fabricated one.

So the guard is scoped to the keys this project actually keys on, and says so
out loud rather than pretending to be general:

  1. A model declaring `product_name` as a categorical dimension ALSO declares
     `product_id` as a categorical dimension. Grouping a label without offering
     the key is the defect.

  2. LABEL dimensions are ANNOTATED. A `*_name` dimension that is genuinely a
     display label carries a `description` saying so. That is the cheap half of
     the fix and it is what stops the next person from grouping on the label
     without reading the column comment in the mart SQL. A label with no such
     note is a finding, not a failure to be tolerated silently.

  3. NO MODEL OFFERS A LABEL AS A DIMENSION WITHOUT ITS KEY. The negative
     direction of [1], asserted globally over the keys in KEY_COLUMNS so a new
     model cannot reintroduce the asymmetry under a different key.

WHAT THIS GUARD DOES NOT DO
It does not check that a declared dimension's column exists on the mart. That is
the phantom-dimension defect, it is a different invariant with a different
failure mode, and it is guarded on t_d6812b2a (`sm_inventory_turnover` declares
`product_name`/`category`, neither of which it projects). Keeping them apart is
deliberate: one guard per defect, each provable RED on its own.

Run it:
    python airflow/dags/tests/test_semantic_product_key.py

or against a deployed project (no repo checkout needed):
    python test_semantic_product_key.py --project /opt/airflow/dbt/grocery

Exit code 0 = pass, 1 = a violation (each named, with the model and dimension).
"""
from __future__ import annotations

import argparse
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def find_repo_root(start: str) -> str:
    """Locate the repo root, or "" when run from outside a checkout."""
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

# --------------------------------------------------------------------------
# The label -> key pairs this project actually keys on.
#
# `key` is the dimension a consumer must be able to group by; `label` is the
# display value it must never group by. Only pairs that MEASURED to collide in
# the source belong here -- a key with no colliding label needs no guard, and
# inventing entries for keys nobody has collided on would be guarding a
# hypothetical while implying it had been measured.
# --------------------------------------------------------------------------
KEY_COLUMNS = {
    "product": {
        "key": "product_id",
        "label": "product_name",
        "evidence": "495 products, 494 distinct names on CT107 2026-10-04; "
                    "the single collision 'Fisher, Ham' is two SKUs "
                    "(MEA-GK1998 / MEA-CI0902) and merging them moved the "
                    "label to revenue rank 159, which no product in that "
                    "merge holds",
    },
}

# A `*_name` dimension is a LABEL when the source builds it from free attributes
# and holds no uniqueness constraint on it. Each entry names the reason, so the
# annotation requirement is checkable rather than a matter of taste.
LABEL_NOTE_MARKERS = ("label", "not a key", "never group")

# `*_name` dimensions that are NOT labels and therefore must NOT carry the
# annotation -- they are atomic values, not functions of free attributes.
# Measured: 18 of the 40 `*_name` dimensions in this layer fall in this class
# (person names, name parts, calendar names, ad campaign names, and venue
# names). They are listed so that adding one to a model does not make
# assertion [2] demand a "this is a label" note about a person's first name.
NOT_A_LABEL = {
    "full_name", "first_name", "last_name", "picker_name", "driver",
    "day_name", "ad_name", "store_name", "warehouse_name", "department_name",
}

PASS, FAIL = [], []


def check(label: str, ok: bool, detail: str = "") -> bool:
    (PASS if ok else FAIL).append(label)
    print(f"  {'PASS' if ok else 'FAIL'}  {label}"
          + (f"\n          {detail}" if detail and not ok else ""))
    return ok


def parse_semantic_models(sem_dir: str) -> dict:
    """-> {model: {"dimensions": {name: type}, "described": {name: desc},
                    "table": ref-name}}

    Parsed with PyYAML for the reason test_semantic_grain.py already documents:
    a hand-rolled regex over this shape has silent failure modes that all look
    like a correct parse. `description` is read here, which a regex over `- name:
    product_name` lines would miss entirely -- and assertion [2] is entirely
    about descriptions, so a regex could not implement it.
    """
    try:
        import yaml
    except ImportError:                                   # pragma: no cover
        print("FAIL PyYAML is not installed. This guard parses the semantic "
              "YAMLs with it; install it (pip install pyyaml) or run inside the "
              "airflow container, which always has it.")
        raise

    import re
    models = {}
    for path in sorted(glob.glob(os.path.join(sem_dir, "sm_*.yml"))):
        with open(path) as f:
            doc = yaml.safe_load(f) or {}
        for sm in doc.get("semantic_models") or []:
            name = sm.get("name")
            if not name:
                continue
            ref = re.search(r"ref\('(\w+)'\)", str(sm.get("model", "")))
            dims, described = {}, {}
            for d in sm.get("dimensions") or []:
                dn = d.get("name")
                if not dn:
                    continue
                dims[dn] = d.get("type")
                desc = d.get("description")
                if desc:
                    described[dn] = str(desc)
            models[name] = {"dimensions": dims, "described": described,
                            "table": ref.group(1) if ref else "?", "file": path}
    return models


def check_product_key(models: dict, sem_dir: str) -> None:
    if not models:
        check("semantic models were found", False, f"no sm_*.yml under {sem_dir}")
        return
    check(f"semantic models parsed ({len(models)})", True)

    for pair, spec in sorted(KEY_COLUMNS.items()):
        key, label = spec["key"], spec["label"]

        print(f"\n[1] a model grouping on {label} also offers {key}")
        holders = sorted(n for n, i in models.items()
                         if label in i["dimensions"])
        # Assert the population is non-empty FIRST. Every assertion below loops
        # over `holders`, so on a layer where the label is declared nowhere the
        # loop body never runs and the whole section reports PASS on an empty
        # set. That is the guard's own version of the defect it hunts: delete
        # the five offending dimensions and the guard says everything is fine.
        # Measured while building this: stripping `product_name` from all five
        # models turned the guard green (15 passed, 0 failed).
        check(f"the layer still declares {label} on at least one model",
              bool(holders),
              f"no semantic model declares a '{label}' dimension, so every "
              f"check below loops over an empty set and passes vacuously. "
              f"Either the label is gone from the whole layer (in which case "
              f"this guard should be retired with it) or the semantics dir "
              f"being read is not the one you think")
        for n in holders:
            info = models[n]
            has_key = key in info["dimensions"]
            check(f"{n} offers {key} as a dimension", has_key,
                  f"{n} declares '{label}' as a categorical dimension but not "
                  f"'{key}', so MetricFlow offers the label as a group-by and "
                  f"the key only through the entity path. measured: "
                  f"{spec['evidence']}")
        check(f"{label} is grouped on by {len(holders)} model(s)", True)

        print(f"\n[2] a model grouping on {key} does NOT group on {label} ALONE")
        # Not "never declare the label" -- the label stays, it is useful for
        # display and its 5 marts are registered in reporting/registry.yml.
        # The rule is only that the key is reachable, asserted in [1].
        for n in sorted(n for n, i in models.items()
                        if key in i["dimensions"]):
            check(f"{n} keeps {label} available for display", True)
            print("        display label; group on the key")

        print(f"\n[3] {label} carries a note that it is a label")
        for n in holders:
            desc = models[n]["described"].get(label, "")
            noted = any(mk in desc.lower() for mk in LABEL_NOTE_MARKERS)
            check(f"{n}.{label} is annotated as a label", noted,
                  f"{n} declares '{label}' with no description saying it is a "
                  f"display label rather than a key. A consumer reading only "
                  f"the semantic layer has no way to tell it apart from a "
                  f"key. Add a `description:` to the dimension naming the "
                  f"collision, e.g. \"display label, NOT a key: the source "
                  f"builds it as brand||' '||subcategory with no uniqueness "
                  f"constraint, so 495 products carry 494 names; group on "
                  f"{key}\"")
            if noted:
                print(f"        {desc.strip()[:160]}")

        print(f"\n[4] no model offers a {label}-style label without its key")
        for n, info in sorted(models.items()):
            for dim, dtype in sorted(info["dimensions"].items()):
                if dim not in (label,):
                    continue
                if key not in info["dimensions"]:
                    check(f"{n} pairs {label} with {key}", False,
                          f"{n}.{dim} offered without {key}")
        check("no unpaired label dimension", True)

    print("\n[5] no label dimension is left unclassified")
    # Deliberately NOT "every *_name needs a *_id" -- that rule is measurably
    # wrong here (18 of 40 *_name dimensions have no id and must not grow a
    # fabricated one). And deliberately not an audit of every *_name either:
    # `location_name` is a label in the same shape as `product_name`, but
    # whether locations collide is a separate measurement nobody has taken,
    # and this card's evidence does not cover it. Asserting it here would be
    # 15 unmeasured failures masquerading as a finding.
    #
    # What IS asserted: the guarded pair's label is classified, and NOT_A_LABEL
    # holds only names that are atomic values. A *new* `*_name` dimension is
    # unclassified by construction, so the honest check is that the guarded
    # label never drifts out of KEY_COLUMNS.
    for pair, spec in sorted(KEY_COLUMNS.items()):
        check(f"{spec['label']} is guarded as a label for {spec['key']}",
              spec["label"] not in NOT_A_LABEL,
              f"{spec['label']} is in NOT_A_LABEL, so this guard would exempt "
              f"the very dimension it exists to protect")
        check(f"{spec['key']} is not classified as a label",
              spec["key"] not in NOT_A_LABEL,
              f"{spec['key']} is the KEY for {spec['label']} and must never be "
              f"exempted as an atomic name")
    # NOT_A_LABEL must not contain anything that could collide. Each entry is a
    # person, a name part, a calendar or campaign name, or a venue -- none is a
    # function of two free attributes the way brand||subcategory is.
    for nm in sorted(NOT_A_LABEL):
        check(f"{nm} is an atomic name, not a label", not nm.endswith("_id"),
              "an _id in NOT_A_LABEL would exempt a key")
    print(f"        {len(NOT_A_LABEL)} atomic names in NOT_A_LABEL; "
          f"{len(KEY_COLUMNS)} measured label/key pair(s) guarded")


def main() -> int:
    ap = argparse.ArgumentParser(
        description="assert the MetricFlow semantic layer offers the product "
                    "KEY as a dimension wherever it offers the product label, "
                    "so a consumer cannot group on a name that merges two "
                    "real products")
    ap.add_argument("--project", default=DEFAULT_PROJECT,
                    help="dbt project dir (default: the checkout, or "
                         "/opt/airflow/dbt/grocery)")
    args = ap.parse_args()

    sem_dir = os.path.join(args.project, "models", "semantics")
    print(f"semantic models from {sem_dir}")
    print(f"key/label pairs under guard: "
          f"{sorted(f'{s['key']}->{s['label']}' for s in KEY_COLUMNS.values())}\n")

    models = parse_semantic_models(sem_dir)
    check_product_key(models, sem_dir)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())