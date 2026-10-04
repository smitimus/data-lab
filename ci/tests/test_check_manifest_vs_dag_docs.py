#!/usr/bin/env python3
"""
test_check_manifest_vs_dag_docs.py — tests for the manifest-vs-DAG-docs CI check
===============================================================================
No pytest, no warehouse, no dbt on PATH: plain asserts, exit 0 = pass, in the
style of the other guards in this repo (see tests/doctor/run.sh in the infra
repo for the same convention). Every case runs against a SYNTHETIC project and
a SYNTHETIC manifest written to a tmpdir, so the suite is deterministic and
cannot be affected by a running slot.

    python3 ci/tests/test_check_manifest_vs_dag_docs.py

WHY THE FAKE PROJECT IS USED AT ALL
    The check's whole job is to compare two sides, and the failure that matters
    is a DISAGREEMENT. Building that disagreement needs a manifest and a DAG
    documentation string that differ on demand — which on the real project can
    only be done by breaking the real tree. So the fixtures are synthetic and
    every case states which side it moved.

THE RULE THESE TESTS ENFORCE ON THE CHECK ITSELF
    The check must never pass for the wrong reason. Three shapes of that are
    covered below, each of which was a real design mistake while writing it:

      * it must FAIL when a model is added, removed or renamed on either side;
      * it must not contain an inventory of its own — every expected value in
        this file is a fixture the test BUILDS, never a name copied from the
        real project, so the check cannot be re-implemented as a pinned list
        and still pass here (case 12 pins this down);
      * it must distinguish "could not run" (exit 2) from "the docs are wrong"
        (exit 1), because a gate that cannot tell those apart fails open.

CASES
  1  matching fixture: manifest and DAG docs agree -> no problems
  2  a model ADDED to the manifest, absent from the docs -> fails, named
  3  a model REMOVED from the manifest, still in the docs -> fails (phantom)
  4  a model RENAMED in the manifest, docs keep the old name -> fails, both names
  5  the docs carry every name but the WRONG count -> fails on the count only
  6  a whole layer absent from the docs -> fails as `layer absent`
  7  a name documented under the WRONG layer -> fails
  8  the 13 marts the deleted MART_MODELS omitted are caught when undocumented
  9  a manifest that is not a manifest -> ValueError, never a pass
 10  a disabled (enabled: false) model is not counted on either side
 11  the DAG no longer importing dbt_inventory -> reported, never passed
 12  the check file contains no hardcoded model inventory of its own
 13  a model from an installed package (dbt_date) is not this project's model
 14  doc_md rendered with the renderer's exact shape round-trips
 18  a per-model NAME list in the DAG is caught; counts, ordinary words,
    docstrings and comments are not false-positived
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
CI_DIR = HERE.parent
CHECK_PATH = CI_DIR / "check_manifest_vs_dag_docs.py"

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))
    return bool(cond)


def load_check_module():
    spec = importlib.util.spec_from_file_location("t_01c3854c_check", CHECK_PATH)
    assert spec and spec.loader, f"cannot load {CHECK_PATH}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------- fixtures ----
# Fixture model names. Chosen to be ODD and short so a name in the check's own
# source can never coincide with one by accident.
S = ["stg_one", "stg_two", "stg_three"]
I = ["int_one", "int_two"]
M = ["mart_one", "mart_two"]

# The 13 marts t_5697f5b4 named as missing from grocery_dbt.py's MART_MODELS
# list. Named HERE, as the negative fixture — never in the check itself. If the
# check ever gains an allowlist, case 12 fails.
OMITTED_MARTS = (
    "mart_attendance_compliance", "mart_category_sales_performance",
    "mart_fleet_cost", "mart_inventory_valuation",
    "mart_labor_cost_by_department", "mart_loyalty_engagement",
    "mart_loyalty_rfm", "mart_order_cycle_time",
    "mart_product_price_elasticity", "mart_promotion_redemption",
    "mart_route_efficiency", "mart_shrinkage_analysis",
    "mart_supply_chain_kpis",
)


def make_manifest(layers: dict[str, list[str]], disabled=(),
                  package: str | None = "grocery", with_nodes: bool = True) -> dict:
    """A structurally real dbt manifest (v12-shaped) for the given layers."""
    nodes = {}
    for layer, names in layers.items():
        for name in names:
            uid = f"model.{package}.{name}"
            nodes[uid] = {
                "unique_id": uid, "resource_type": "model", "name": name,
                "package_name": package, "path": f"{layer}/{name}.sql",
                "original_file_path": f"models/{layer}/{name}.sql",
                "config": {"materialized": "table",
                           **({"enabled": False} if name in disabled else {})},
            }
    manifest = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
                     "dbt_version": "1.11.12", "generated_at": "2026-01-01T00:00:00.000000Z",
                     "project_name": "grocery"},
        "nodes": nodes, "sources": {}, "macros": {},
    }
    if not with_nodes:
        del manifest["nodes"]
    return manifest


def render_docs(layers: dict[str, list[str]], counts: dict | None = None,
                singular: dict[str, str] | None = None,
                skip_layers: tuple[str, ...] = ()) -> str:
    """doc_md in the EXACT shape dbt_inventory.Inventory.markdown() renders.

    Reproduced rather than imported because the fixture must be able to render a
    table the real generator would NOT produce — a truncated table, a wrong
    count, a layer placed under the wrong heading, a layer omitted entirely.
    Those are the negatives, and a fixture built from the generator cannot
    express them. `skip_layers` renders a layer with no heading at all, which is
    the one shape the real renderer never produces — which is the point: it is
    what a truncated or hand-edited documentation page looks like.
    """
    singular = singular or {"staging": "staging", "intermediate": "intermediate",
                            "marts": "mart"}
    counts = counts or {}
    lines = ["## dbt model inventory", "", "**fixture**", "", "Source: fixture.", ""]
    for layer in ("staging", "intermediate", "marts"):
        if layer in skip_layers:
            continue
        names = layers.get(layer, [])
        noun = {"views": "views", "tables": "tables"}.get(
            singular.get(layer, ""), "models")
        lines += ["", f"### {singular.get(layer, layer)} — "
                      f"{counts.get(layer, len(names))} {noun}", ""]
        if not names:
            lines.append("_none_")
            continue
        lines += ["| # | model |", "| ---: | --- |"]
        lines += [f"| {i} | `{n}` |" for i, n in enumerate(names, 1)]
    return "\n".join(lines)


def write_manifest(root: Path, manifest: dict) -> str:
    target = root / "target"
    target.mkdir(parents=True, exist_ok=True)
    path = target / "manifest.json"
    path.write_text(json.dumps(manifest))
    return str(path)


def kinds(problems) -> str:
    return " | ".join(p[0] for p in problems)


def main() -> int:
    mod = load_check_module()
    base_layers = {"staging": list(S), "intermediate": list(I), "marts": list(M)}

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # ------------------------------------------------------------- 1 ----
        # The happy path, asserted first and in full: a fixture where the two
        # sides agree must produce ZERO problems. Every negative below is only
        # meaningful because this passes first.
        man = write_manifest(root, make_manifest(base_layers))
        got = mod.manifest_inventory(man)
        check("1a manifest_inventory reads every layer",
              {k: sorted(v) for k, v in got.items()} ==
              {k: sorted(v) for k, v in base_layers.items()}, str(got))
        docs = render_docs(base_layers)
        pub = mod.published_inventory("", docs)
        expected = {k: sorted(v) for k, v in base_layers.items()}
        check("1b published_inventory round-trips the renderer's shape",
              {k: sorted(v[0]) for k, v in pub.items()} == expected,
              str({k: sorted(v[0]) for k, v in pub.items()}))
        check("1c published counts are read from the headings",
              {k: v[1] for k, v in pub.items()} ==
              {"staging": 3, "intermediate": 2, "marts": 2}, str(pub))
        check("1d a matching project produces no problems",
              mod.compare(got, pub) == [], kinds(mod.compare(got, pub)))

        # ------------------------------------------------------------- 2 ----
        # A model ADDED to the project. This is the ordinary case — someone adds
        # a mart — and the one the deleted MART_MODELS list got wrong 13 times.
        added = {"staging": S, "intermediate": I, "marts": M + ["mart_new"]}
        man2 = write_manifest(root, make_manifest(added))
        got2 = mod.manifest_inventory(man2)
        p2 = mod.compare(got2, pub)
        check("2a a model added to the manifest fails the check", bool(p2), kinds(p2))
        check("2b ...and the new model is NAMED in the output",
              any("mart_new" in p[2] for p in p2),
              "; ".join(p[2] for p in p2)[:160])
        check("2c ...and the failure is attributed to the marts layer",
              any(p[1] == "marts" and "mart_new" in p[2] for p in p2))

        # ------------------------------------------------------------- 3 ----
        # A model REMOVED: still documented, no longer in the project. A
        # phantom name sends a reader chasing a relation that is gone.
        gone = {"staging": S, "intermediate": I, "marts": ["mart_one"]}
        man3 = write_manifest(root, make_manifest(gone))
        p3 = mod.compare(mod.manifest_inventory(man3), pub)
        check("3a a model removed from the manifest fails the check", bool(p3), kinds(p3))
        check("3b ...reported as documentation-without-a-model",
              any("but not in the manifest" in p[0] and "mart_two" in p[2] for p in p3),
              "; ".join(p[2] for p in p3)[:160])

        # ------------------------------------------------------------- 4 ----
        # A RENAME. The new name is undocumented and the old name is a phantom,
        # so both halves of the story appear — which is what makes the output
        # actionable ("rename X to Y" is visible in one line).
        renamed = {"staging": S, "intermediate": I, "marts": ["mart_one", "mart_renamed"]}
        man4 = write_manifest(root, make_manifest(renamed))
        p4 = mod.compare(mod.manifest_inventory(man4), pub)
        check("4a a renamed model fails the check", bool(p4), kinds(p4))
        check("4b ...naming both the new and the old name",
              any("mart_renamed" in p[2] for p in p4)
              and any("mart_two" in p[2] for p in p4),
              "; ".join(p[2] for p in p4)[:200])

        # ------------------------------------------------------------- 5 ----
        # RIGHT names, WRONG count. This is the case that a naive "are the
        # names present?" check cannot see: a docs table can list all 47 marts
        # under a heading that says 46 and be internally inconsistent.
        wrong_count = mod.published_inventory(
            "", render_docs(base_layers, counts={"marts": 99}))
        p5 = mod.compare(got, wrong_count)
        check("5a a wrong published count fails even when every name matches",
              any("count disagrees" in p[0] for p in p5), kinds(p5))
        check("5b ...and it is reported as a count problem, not a missing model",
              not any("but not in the DAG documentation" in p[0] for p in p5), kinds(p5))
        check("5c ...with both numbers in the message",
              any("99" in p[2] and "2" in p[2] for p in p5),
              "; ".join(p[2] for p in p5)[:160])

        # ------------------------------------------------------------- 6 ----
        # A layer TRULY absent from the docs — no `### intermediate` heading at
        # all, which is what a generator that stopped emitting a layer looks
        # like. (A heading that says 0 models is a different state: see 6c.)
        partial = mod.published_inventory("", render_docs(
            {"staging": S, "marts": M}, skip_layers=("intermediate",)))
        p6 = mod.compare(got, partial)
        check("6a a layer with no heading at all fails the check",
              any("absent" in p[0] for p in p6), kinds(p6))
        check("6b ...named as the intermediate layer, with its size",
              any(p[1] == "intermediate" and "2 model" in p[2] for p in p6),
              "; ".join(p[2] for p in p6)[:160])

        # ------------------------------------------------------------ 6c ----
        # The distinction 6a does not cover: a heading that exists and says
        # `_none_` / 0 models. That is what dbt_inventory renders for a
        # genuinely EMPTY layer, so it must NOT be reported as "absent" — it is
        # a truthful statement about an empty layer, and only the name/count
        # comparison should fire.
        empty_layer = mod.published_inventory(
            "", render_docs({"staging": S, "intermediate": [], "marts": M}))
        p6c = mod.compare(got, empty_layer)
        check("6c an EMPTY layer section is not called 'absent'",
              not any("absent" in p[0] for p in p6c), kinds(p6c))
        check("6d ...it is reported as the models it fails to name",
              any(p[1] == "intermediate" and "int_one" in p[2] for p in p6c),
              "; ".join(p[2] for p in p6c)[:160])

        # ------------------------------------------------------------- 7 ----
        # A name documented under the WRONG layer. Proves the per-layer split
        # matters: a global "is this name mentioned anywhere" check would pass.
        crossed = render_docs({"staging": S + ["mart_one"],
                               "intermediate": I, "marts": ["mart_two"]})
        p7 = mod.compare(got, mod.published_inventory("", crossed))
        check("7a a model documented under the wrong layer fails", bool(p7), kinds(p7))
        check("7b ...reported on BOTH layers (phantom + undocumented)",
              any(p[1] == "staging" and "mart_one" in p[2] for p in p7)
              and any(p[1] == "marts" and "mart_one" in p[2] for p in p7),
              "; ".join(f"[{p[1]}] {p[0]}" for p in p7)[:200])

        # ------------------------------------------------------------- 8 ----
        # The original defect, named. A docs table missing exactly the 13 marts
        # the deleted list omitted must fail and must name them.
        short_docs = mod.published_inventory(
            "", render_docs({"staging": S, "intermediate": I, "marts": ["mart_one"]}))
        full = {"staging": S, "intermediate": I, "marts": ["mart_one", *OMITTED_MARTS]}
        p8 = mod.compare(mod.manifest_inventory(write_manifest(root, make_manifest(full))),
                         short_docs)
        check("8a the 13 previously-omitted marts are caught when undocumented",
              bool(p8), kinds(p8))
        named = [p for p in p8 if p[1] == "marts"]
        check("8b ...all 13 are named in the failure output",
              all(any(m in p[2] for p in named) for m in OMITTED_MARTS),
              "missing from output: "
              + str([m for m in OMITTED_MARTS if not any(m in p[2] for p in named)]))

        # ------------------------------------------------------------- 9 ----
        # A manifest that is not one. Must raise, not quietly count zero and
        # report a mismatch — a check that cannot read its input must not
        # report anything at all.
        bad = write_manifest(root, make_manifest(base_layers, with_nodes=False))
        try:
            mod.manifest_inventory(bad)
            check("9a a manifest with no nodes map raises", False, "returned normally")
        except ValueError as exc:
            check("9a a manifest with no nodes map raises", "not a dbt manifest" in str(exc),
                  str(exc))
        broken = root / "target" / "broken.json"
        broken.write_text("{not json")
        try:
            mod.manifest_inventory(str(broken))
            check("9b unparseable JSON raises", False, "returned normally")
        except ValueError:
            check("9b unparseable JSON raises", True)
        except OSError as exc:
            check("9b unparseable JSON raises", False, f"wrong error {exc!r}")

        # ------------------------------------------------------------ 10 ----
        # `enabled: false` is dbt's own exclusion rule: the node is in the
        # manifest but is NOT in the graph dbt builds. Both sides must honour
        # it or the check would fail on a technicality every time one model is
        # parked — training people to ignore it.
        dis = mod.manifest_inventory(
            write_manifest(root, make_manifest(base_layers, disabled={"mart_two"})))
        check("10a a disabled model is not counted from the manifest",
              "mart_two" not in dis["marts"], str(sorted(dis["marts"])))
        p10 = mod.compare(dis, pub)
        check("10b ...and the DAG documenting it is then reported as a phantom",
              any("mart_two" in p[2] for p in p10), kinds(p10))

        # ------------------------------------------------------------ 11 ----
        # The DAG stops importing the generator. Reported as a FAILURE, not
        # skipped: a DAG publishing no inventory at all is precisely the defect.
        dags = root / "dags"
        dags.mkdir(exist_ok=True)
        (dags / "grocery_dbt.py").write_text(
            '"""Prose that mentions dbt_inventory in a comment."""\n'
            'from pipeline_dag import build_dag\n'
            'DESCRIPTION = "47 mart models"\n')
        check("11a a DAG that does not import dbt_inventory is detected",
              mod.dag_delegates_to_generator(str(dags)) is False)
        (dags / "grocery_dbt.py").write_text(
            'from pipeline_dag import build_dag\n'
            'from dbt_inventory import load\n')
        check("11b ...and the real import form is accepted",
              mod.dag_delegates_to_generator(str(dags)) is True)
        check("11c ...including `import dbt_inventory` (not just from-import)",
              (dags / "grocery_dbt.py").write_text("import dbt_inventory\n") is not None
              and mod.dag_delegates_to_generator(str(dags)) is True)
        (dags / "grocery_dbt.py").write_text(
            '"""docstring naming dbt_inventory"""\nfrom pipeline_dag import build_dag\n')
        check("11d prose mentioning dbt_inventory does NOT count as importing it "
              "(the substring trap)", mod.dag_delegates_to_generator(str(dags)) is False)

        # ------------------------------------------------------------ 12 ----
        # The check itself must hold no model inventory. If it ever grows an
        # allowlist or an EXPECTED_MARTS tuple, this fails — which is how the
        # "no fourth inventory" rule is enforced rather than merely asserted in
        # a comment.
        src = CHECK_PATH.read_text()
        tree = ast.parse(src)
        docstrings = set()
        for node in ast.walk(tree):
            body = getattr(node, "body", None)
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef,
                                 ast.ClassDef)) and body and \
                    isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                    and isinstance(body[0].value.value, str):
                docstrings.add(id(body[0].value))
        # Names in executable code only; the module docstring names the 13 marts
        # as the history that explains why the check exists.
        code_model_names = [
            node.value for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
            and id(node) not in docstrings
            and re.fullmatch(r"(?:stg|int|mart|snap|metricflow)_[A-Za-z0-9_]+", node.value)
        ]
        check("12a the check holds no model name in executable code",
              not code_model_names, f"found {code_model_names[:8]}")
        # A named-tuple/list of layers is fine; a list of MODELS is not.
        layer_tuple = re.search(r"^LAYERS\s*=.*$", src, re.M)
        check("12b LAYERS names directories, and no model list sits beside it",
              bool(layer_tuple) and "mart_" not in layer_tuple.group(0),
              layer_tuple.group(0) if layer_tuple else "LAYERS not found")
        # Scanned over EXECUTABLE code only, with every DOCSTRING removed. The check's
        # own docstrings NAME `MART_MODELS` and `EXPECTED_MARTS` on purpose —
        # they are the history explaining why this check may not grow a list —
        # so scanning raw text fails on the explanation of the rule it enforces.
        #
        # An allowlist is a BINDING — a name assigned a collection of models.
        # So the banned identifiers are scanned in code identifiers only, not in
        # arbitrary strings: the check legitimately NAMES `MART_MODELS` inside
        # its own failure message, because that is the variable it is telling the
        # reader not to reintroduce, and failing on that would make the guard
        # impossible to write. What an allowlist cannot do is hide its CONTENTS,
        # and those are caught structurally by 12a (no model name in any
        # executable string) and 12d (no collection holding models).
        code_idents = "\n".join(
            n.id for n in ast.walk(tree) if isinstance(n, ast.Name)) + "\n" + "\n".join(
            n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)) + "\n" + "\n".join(
            n.arg for n in ast.walk(tree) if isinstance(n, ast.arg))
        for banned in ("EXPECTED_MARTS", "EXPECTED_MODELS", "MODEL_ALLOWLIST",
                       "KNOWN_MARTS", "MART_MODELS", "STAGING_MODELS"):
            check(f"12c no `{banned}` binding anywhere in the check",
                  banned not in code_idents)
        # Belt and braces: no module-level collection of models at all, whatever
        # it is called. `LAYERS` is the one legitimate name-collection.
        model_collections = []
        for node in tree.body:
            if not (isinstance(node, ast.Assign)
                    and isinstance(node.value, (ast.List, ast.Tuple, ast.Set))
                    and any(isinstance(t, ast.Name) for t in node.targets)):
                continue
            name = next(t.id for t in node.targets if isinstance(t, ast.Name))
            elts = getattr(node.value, "elts", ())
            if any(isinstance(el, ast.Constant)
                   and re.fullmatch(r"(?:stg|int|mart|snap|metricflow)_[A-Za-z0-9_]+",
                                    str(el.value))
                   for el in elts):
                model_collections.append(name)
        check("12d no module-level collection contains a model name",
              not model_collections, f"model-valued={model_collections}")

        # ------------------------------------------------------------ 13 ----
        # A node from an INSTALLED PACKAGE is not this project's model. dbt_date
        # and dbt_expectations are in packages.yml, and their nodes live in
        # dbt_packages/ — a package model that happened to sit under a layer
        # directory must not be counted as a grocery mart.
        pkg_manifest = make_manifest(base_layers)
        pkg_manifest["nodes"]["model.dbt_date.date_spine"] = {
            "unique_id": "model.dbt_date.date_spine", "resource_type": "model",
            "name": "date_spine", "package_name": "dbt_date",
            "path": "dbt_packages/dbt_date/models/date_spine.sql",
            "original_file_path": "models/date_spine.sql", "config": {},
        }
        # A worse shape: a package node whose PATH collides with a layer dir.
        pkg_manifest["nodes"]["model.dbt_date.fake_mart"] = {
            "unique_id": "model.dbt_date.fake_mart", "resource_type": "model",
            "name": "fake_mart", "package_name": "dbt_date",
            "path": "marts/fake_mart.sql",
            "original_file_path": "models/marts/fake_mart.sql", "config": {},
        }
        got13 = mod.manifest_inventory(write_manifest(root, pkg_manifest))
        check("13a an installed package's models are not counted as project models",
              sorted(got13["marts"]) == sorted(M), str(sorted(got13["marts"])))

        # ------------------------------------------------------------ 14 ----
        # The parser must not be fooled by prose that merely LOOKS like a row,
        # and must not read a snapshot list as a mart model (dbt_inventory
        # renders snapshots as `1. \`name\``, not as a table row).
        tricky = ("## dbt model inventory\n\n"
                  "### mart — 1 tables\n\n"
                  "| # | model |\n| ---: | --- |\n"
                  "| 1 | `mart_one` |\n\n"
                  "### snapshots — 2 SCD2 snapshots\n\n"
                  "1. `snap_alpha`\n2. `snap_beta`\n")
        pub14 = mod.published_inventory("", tricky)
        check("14a snapshots are not mistaken for mart models",
              pub14["marts"][0] == ["mart_one"], str(pub14["marts"]))
        check("14b a snapshot heading does not overwrite a layer section",
              sorted(pub14["marts"][0]) == ["mart_one"], str(pub14))
        noise = ("### mart — 1 tables\n\n| 1 | `mart_one` |\n"
                 "The pipeline also mentions `mart_not_a_row` in prose.\n")
        check("14c a backticked name in prose is not counted as a table row",
              mod.published_inventory("", noise)["marts"][0] == ["mart_one"],
              str(mod.published_inventory("", noise)["marts"]))

    # ------------------------------------------------------------ 15 ----
        # The third reading, added after a negative control proved the
        # two-sided check VACUOUS: deleting a mart node from the manifest and
        # re-running left the check reporting OK, because the docs are rendered
        # from that same manifest — `A == f(A)` is true for any f. The model
        # FILES cannot move with the manifest, so they are what makes the check
        # falsifiable.
        proj = root / "proj"
        for layer, names in base_layers.items():
            d = proj / "models" / layer
            d.mkdir(parents=True, exist_ok=True)
            for n in names:
                (d / f"{n}.sql").write_text("select 1 as id\n")
        files = mod.file_inventory(str(proj))
        check("15a file_inventory reads every layer from disk",
              {k: sorted(v) for k, v in files.items()} ==
              {k: sorted(v) for k, v in base_layers.items()}, str(files))
        check("15b a project whose files and manifest agree produces no problems",
              mod.compare_manifest_to_files(got, files) == []
              and mod.compare(got, pub, files) == [],
              kinds(mod.compare_manifest_to_files(got, files)))

        # a) ADDED on disk, not in the manifest: the state a PR is IN when
        #    someone adds a mart. Must fail on its own.
        (proj / "models" / "marts" / "mart_added.sql").write_text("select 1\n")
        files2 = mod.file_inventory(str(proj))
        p15c = mod.compare_manifest_to_files(got, files2)
        check("15c a model file with no manifest entry fails the check",
              bool(p15c) and "mart_added" in p15c[0][2], kinds(p15c))
        check("15d ...on the marts layer, with the re-parse instruction",
              p15c[0][1] == "marts" and "dbt parse" in p15c[0][2], str(p15c)[:160])

        # b) REMOVED from disk, still in the manifest: a stale manifest.
        (proj / "models" / "marts" / "mart_added.sql").unlink()
        (proj / "models" / "marts" / "mart_one.sql").unlink()
        files3 = mod.file_inventory(str(proj))
        p15e = mod.compare_manifest_to_files(got, files3)
        check("15e a deleted model still listed in the manifest fails",
              any("mart_one" in p[2] for p in p15e), kinds(p15e))
        check("15f ...reported as a stale manifest, not as a docs problem",
              all(".sql file is gone" in p[0] for p in p15e), kinds(p15e))

        # c) RENAMED on disk: both halves visible, which is what makes the
        #    output actionable in one line.
        (proj / "models" / "marts" / "mart_one_renamed.sql").write_text("select 1\n")
        files4 = mod.file_inventory(str(proj))
        p15g = mod.compare_manifest_to_files(got, files4)
        check("15g a rename on disk fails naming both the old and new name",
              any("mart_one" in p[2] for p in p15g)
              and any("mart_one_renamed" in p[2] for p in p15g),
              "; ".join(p[2] for p in p15g)[:200])

        # d) A layer directory that does not exist at all is not a phantom
        #    problem — it is an empty layer, and `compare` reports that once.
        empty_proj = root / "emptyproj"
        (empty_proj / "models" / "marts").mkdir(parents=True)
        check("15h a project with no staging dir reads as empty, not as an error",
              mod.file_inventory(str(empty_proj))["staging"] == set(),
              str(mod.file_inventory(str(empty_proj))))

    # ------------------------------------------------------------ 16 ----
        # The DAG-documents-the-WRONG-project bug, found by running the check
        # against a staged copy of the project next to a deployed one: the
        # no-airflow path called the generator without pinning the project, so
        # `project_dir()` fell back to its own default and the docs were
        # rendered from a DIFFERENT project (41 staging models reported against
        # the candidate's 40).
        #
        # Tested BEHAVIOURALLY, not by grepping the check's source: a real
        # stand-in generator that records which project it was asked for is put
        # on sys.path, DBT_PROJECT_DIR is pointed at a decoy, and the pinned
        # path is asserted to win. Grepping for the assignment would pass on a
        # file that assigns it and then never uses it.
        decoy = root / "decoy"
        for layer, names in base_layers.items():
            d = decoy / "models" / layer
            d.mkdir(parents=True, exist_ok=True)
            for n in names:
                (d / f"{n}.sql").write_text("select 1 as id\n")

        ask_log = root / "asked.txt"
        fake_gen = root / "fake_gen" / "dbt_inventory.py"
        fake_gen.parent.mkdir(parents=True)
        fake_gen.write_text(
            # Mirrors the REAL dbt_inventory.project_dir() resolution order:
            # explicit argument, then DBT_PROJECT_DIR, then the sibling of the
            # dags dir, then a container default. The bug was that the check
            # called load() with NO argument, so the env var decided — and this
            # fixture has to reproduce that faithfully or the case passes even
            # with the pin removed (verified: it did).
            "import os\n"
            f"ASKED = {str(ask_log)!r}\n"
            "class InventoryError(RuntimeError):\n    pass\n"
            "class _Inv:\n"
            "    project = ''\n"
            "    def dag_description(self):\n        return ''\n"
            "    def markdown(self):\n        return ''\n"
            "def project_dir(explicit=None):\n"
            "    if explicit:\n        return explicit\n"
            "    env = os.environ.get('DBT_PROJECT_DIR')\n"
            "    if env:\n        return env\n"
            "    return '<container-default>'\n"
            "def load(project=None):\n"
            "    chosen = project_dir(project)\n"
            "    open(ASKED, 'w').write(chosen)\n"
            "    inv = _Inv()\n    inv.project = chosen\n"
            "    return inv\n")
        want_dir = root / "staged-airflow" / "dbt" / "grocery"
        for layer, names in base_layers.items():
            d = want_dir / "models" / layer
            d.mkdir(parents=True, exist_ok=True)
            for n in names:
                (d / f"{n}.sql").write_text("select 1 as id\n")
        fake_dags = root / "fake-dags"
        fake_dags.mkdir()
        # The fixture DAG imports what a real DAG imports; the check imports the
        # DAG by module name, so both names must resolve off the same sys.path.
        (fake_dags / "pipeline_dag.py").write_text(
            "class _Dag:\n"
            "    description = ''\n    doc_md = ''\n"
            "def build_dag(*a, **k):\n    return _Dag()\n")
        (fake_dags / "grocery_dbt.py").write_text(
            # Imports `airflow` for the same reason the real DAG does, so the
            # check's FIRST reading path (import the DAG) is what runs wherever
            # Airflow is installed — which is what the workflow's dbt job has.
            #
            # It does NOT import dbt_inventory: the DAG is expected to import it,
            # but this fixture is about PROJECT RESOLUTION, and having the DAG
            # pull the generator in would hide which branch the check took. The
            # generator fixture below is reached through the no-airflow path,
            # which case 16 only exercises when Airflow is absent — hence the
            # skip below rather than a silent pass.
            "import airflow\n"
            "from pipeline_dag import build_dag\n"
            "dag = build_dag('grocery_dbt')\n")

        # Does this host have Airflow? It decides which reading path the check
        # takes, so the fixture has to be built for the path that will run. An
        # earlier version of this case asserted only the no-airflow path and so
        # failed inside airflow-worker (where Airflow IS importable) while
        # passing on a bare host — an environment-dependent test result, which
        # is its own kind of wrong.
        # Which reading path will run? This has to be decided by whether the
        # DAG can actually be imported, not by whether a name is findable: the
        # branch is chosen by the `ModuleNotFoundError` the import raises, and a
        # find_spec-based probe disagreed with it (an earlier version took the
        # airflow branch on a host with no Airflow at all, because the probe and
        # the import were testing different things).
        have_airflow = True
        probe_dir = root / "probe-dags"
        probe_dir.mkdir()
        (probe_dir / "grocery_dbt.py").write_text("import airflow\n")
        sys.path.insert(0, str(probe_dir))
        try:
            importlib.import_module("grocery_dbt")
        except ModuleNotFoundError:
            have_airflow = False
        finally:
            sys.modules.pop("grocery_dbt", None)
            while sys.path and sys.path[0] == str(probe_dir):
                sys.path.pop(0)

        saved_path = list(sys.path)
        saved_env = os.environ.get("DBT_PROJECT_DIR")
        try:
            sys.path.insert(0, str(fake_gen.parent))
            sys.path.insert(0, str(fake_dags))
            os.environ["DBT_PROJECT_DIR"] = str(decoy)   # the WRONG project
            if have_airflow:
                # Airflow is installed, so the check imports the DAG and reads
                # the inventory off the constructed object. There is no
                # generator call to intercept, so what is asserted here is the
                # property that still holds on this path: the DECOY must not
                # leak into the description the DAG publishes. The DAG reads
                # the project from DBT_PROJECT_DIR, so if the check failed to
                # pin it, the fixture DAG would document the decoy.
                fake_dags2 = root / "fake-dags-airflow"
                fake_dags2.mkdir()
                (fake_dags2 / "pipeline_dag.py").write_text(
                    "class _Dag:\n"
                    "    description = ''\n    doc_md = ''\n"
                    "def build_dag(*a, **k):\n    return _Dag()\n")
                (fake_dags2 / "grocery_dbt.py").write_text(
                    "import airflow\n"
                    "from pipeline_dag import build_dag\n"
                    "import dbt_inventory\n"
                    "from dbt_inventory import load\n"
                    "inv = load()\n"          # resolves from DBT_PROJECT_DIR
                    "dag = build_dag('grocery_dbt')\n"
                    "dag.description = ('project=' + str("
                    "    getattr(inv, 'project', '')))\n")
                sys.modules.pop("dbt_inventory", None)
                description, _ = mod.render_dag_docs(str(fake_dags2), str(want_dir))
                check("16a (airflow present) the DAG is documented from the "
                      "project asked for, not the decoy in DBT_PROJECT_DIR",
                      str(want_dir) in description and str(decoy) not in description,
                      f"description={description!r}")
                check("16b ...and DBT_PROJECT_DIR is restored afterwards, so a "
                      "leak cannot redirect a later call",
                      os.environ.get("DBT_PROJECT_DIR") == str(decoy),
                      f"left as {os.environ.get('DBT_PROJECT_DIR')!r}")
                check("16c ...skipping the no-airflow generator assertions: "
                      "Airflow is installed here, so that path cannot run",
                      True, "no-airflow path not exercised in this environment")
            else:
                sys.modules.pop("grocery_dbt", None)
                mod.render_dag_docs(str(fake_dags), str(want_dir))
                asked = ask_log.read_text().strip() if ask_log.exists() else "<no log>"
                check("16a (no airflow) the generator is asked for the project "
                      "the check was given, not the decoy in DBT_PROJECT_DIR",
                      asked == str(want_dir), f"generator was asked for {asked!r}")
                # 16a is covered by EITHER defence, so it does not fail when only
                # one is removed — that is the point of having both. 16c is the
                # one that pins the env var specifically, and it does fail when
                # that is the defence taken out (verified by removing each).
                check("16b ...and DBT_PROJECT_DIR is restored afterwards, so a "
                      "leak cannot redirect a later call",
                      os.environ.get("DBT_PROJECT_DIR") == str(decoy),
                      f"left as {os.environ.get('DBT_PROJECT_DIR')!r}")

                fake_gen.write_text(
                    "import os\n"
                    f"ASKED = {str(ask_log)!r}\n"
                    "class InventoryError(RuntimeError):\n    pass\n"
                    "class _Inv:\n"
                    "    def dag_description(self):\n        return ''\n"
                    "    def markdown(self):\n        return ''\n"
                    "def load(project=None):\n"
                    "    open(ASKED, 'a').write('|env=' "
                    "+ str(os.environ.get('DBT_PROJECT_DIR')))\n"
                    "    return _Inv()\n")
                # The DAG module is popped too, not just the generator: 16a's
                # call already imported it, so without popping it the fixture
                # DAG would come from sys.modules and the rewritten generator
                # would never be consulted.
                for name in ("grocery_dbt", "pipeline_dag", "pipeline_alerts",
                             "dbt_inventory"):
                    sys.modules.pop(name, None)
                mod.render_dag_docs(str(fake_dags), str(want_dir))
                recorded = ask_log.read_text() if ask_log.exists() else "<no log>"
                check("16c ...and pins the env var DURING the call, so a DAG "
                      "that resolves the project itself cannot go wrong",
                      f"env={want_dir}" in recorded, recorded.replace("\n", " "))
        finally:
            sys.path[:] = saved_path
            if saved_env is None:
                os.environ.pop("DBT_PROJECT_DIR", None)
            else:
                os.environ["DBT_PROJECT_DIR"] = saved_env
            for name in ("grocery_dbt", "pipeline_dag", "pipeline_alerts",
                         "dbt_inventory"):
                sys.modules.pop(name, None)

    # ------------------------------------------------------------ 17 ----
        # The no-manifest refusal. Without a manifest, dbt_inventory renders the
        # docs from the model FILES — the same reading the check would compare
        # them against, so docs == files by construction. Measured: with no
        # manifest, adding a mart AND deleting one both reported OK.
        #
        # So the docs half must be reported UNVERIFIABLE in that state. This
        # asserts the policy rather than running main(), because main()'s branch
        # is what the policy lives in and a fixture cannot reach it without a
        # dbt install.
        no_man_src = CHECK_PATH.read_text()
        check("17a main() refuses to certify the docs when there is no manifest",
              'if manifest_layers is None:' in no_man_src
              and "cannot be verified without a manifest" in no_man_src)
        check("17b ...rather than falling back to compare() with the files",
              no_man_src.count("compare(manifest_layers, published, file_layers)") == 1
              and "else:\n        problems = compare(manifest_layers, published, file_layers)"
              in no_man_src,
              "the file-backed compare must be reachable only when a manifest exists")
        check("17c ...and the refusal tells the reader how to get a manifest",
              "drop --no-parse" in no_man_src or "dbt parse" in no_man_src)

    # ------------------------------------------------------------ 18 ----
        # The frozen NAME LIST. Case 12 proves the CHECK holds no inventory of
        # its own; this proves the CHECK REFUSES one in the DAG — which is the
        # defect t_5697f5b4 actually was.
        #
        # Measured gap that motivated these: re-adding `MART_MODELS` with two
        # real mart names to grocery_dbt.py left the gate at rc=0. The
        # count check could not see it, because a name list carries no count,
        # and the docs comparison could not see it, because dead code
        # publishes nothing. Both sides were correct about what the DAG
        # PUBLISHED while the file carried a fourth, unreadable answer.
        m = load_check_module()

        def dag_with(body: str) -> str:
            """A minimal grocery_dbt.py whose executable code is `body`."""
            return (
                "from __future__ import annotations\n"
                "from dbt_inventory import load as load_inventory\n"
                "STAGING_SELECT = 'staging'\n"
                f"{body}\n"
            )

        with tempfile.TemporaryDirectory() as td:
            dags = Path(td) / "dags"
            dags.mkdir()

            (dags / "grocery_dbt.py").write_text(
                dag_with('def run_staging():\n    return "x"\n'))
            check("18a a clean DAG names no models",
                  m.model_names_in_code(str(dags)) == [],
                  str(m.model_names_in_code(str(dags))))

            # The exact shape of the deleted list.
            (dags / "grocery_dbt.py").write_text(
                dag_with('MART_MODELS = ["mart_alpha", "mart_beta"]\n'))
            hit = m.model_names_in_code(str(dags))
            check("18b a per-model NAME list is caught, each model named",
                  len(hit) == 2
                  and any("mart_alpha" in h for h in hit)
                  and any("mart_beta" in h for h in hit), str(hit))

            # The sibling case the count check covers, kept here so the pair is
            # asserted together: a frozen COUNT.
            (dags / "grocery_dbt.py").write_text(
                dag_with('DESCRIPTION = "47 mart tables"\n'))
            check("18c a frozen COUNT is still caught (the sibling defect)",
                  m.frozen_count_literals(str(dags)) != [],
                  "frozen_count_literals regressed")

            # A staging name must trip it too — the check is not mart-specific.
            (dags / "grocery_dbt.py").write_text(
                dag_with('STAGING_MODELS = ["stg_pos_products"]\n'))
            check("18d a staging name list is caught as well",
                  any("stg_pos_products" in h
                      for h in m.model_names_in_code(str(dags))))

            # FALSE-POSITIVE controls. A guard that cries wolf gets suppressed
            # and is then worse than no guard, so both of these must stay
            # silent.
            (dags / "grocery_dbt.py").write_text(
                dag_with('LOG = "integration internal_ metrics staging airflow"\n'))
            check("18e ordinary words do not trip it",
                  m.model_names_in_code(str(dags)) == [],
                  str(m.model_names_in_code(str(dags))))

            # The notes explaining WHY the list was deleted must be able to
            # name models — that prose is the invariant a reader relies on.
            (dags / "grocery_dbt.py").write_text(
                dag_with('def _note():\n'
                         '    """mart_fleet_cost is named here on purpose."""\n\n'
                         '    return None\n'))
            check("18f a docstring naming models does not trip it",
                  m.model_names_in_code(str(dags)) == [],
                  str(m.model_names_in_code(str(dags))))

            # A comment is not code either, and the deleted-list rationale
            # lives in one.
            (dags / "grocery_dbt.py").write_text(
                dag_with("# mart_fleet_cost used to live in a list here\n"
                         "def _f():\n    return None\n"))
            check("18g a comment naming models does not trip it",
                  m.model_names_in_code(str(dags)) == [],
                  str(m.model_names_in_code(str(dags))))

            # The prefix table is a convention, not an inventory: naming a
            # PREFIX must not itself be a list of models, and adding a prefix
            # must not require touching any other part of the check.
            check("18h the prefix table holds prefixes, never whole model names",
                  all(p.endswith("_") for p in m.MODEL_NAME_PREFIXES),
                  str(m.MODEL_NAME_PREFIXES))
            check("18i ...and every prefix is a bare prefix, not a mart name",
                  not any("mart" in p[4:] for p in m.MODEL_NAME_PREFIXES
                          if p.startswith("mart_")))

        # The vacuity trap this file already fell into once (case 16c: the DAG
        # module was cached in sys.modules, so the fixture generator was never
        # consulted and the case passed with its own fix removed).
        #
        # Cases 18a-18i call `model_names_in_code` DIRECTLY, so they all still
        # pass when main() stops calling it — measured: unwiring the call left
        # this suite 66/66 green while the gate had silently stopped checking.
        # A helper that is never invoked is not a gate. So pin the CALL, in
        # main()'s problem-building, not just the helper.
        wiring = CHECK_PATH.read_text()
        check("18j main() calls the name-list check (not just the helper)",
              "for named in model_names_in_code(str(dags)):" in wiring)
        check("18k ...and a hit becomes a reported problem, not a warning",
              'problems.append((' in wiring
              and "names dbt models in executable code again" in wiring)
        check("18l ...on the same path as the frozen-COUNT refusal it siblings",
              wiring.index("frozen_count_literals(str(dags))")
              < wiring.index("for named in model_names_in_code(str(dags)):"))

        # ...and the finding must reach the VERDICT, not just `problems`.
        # Measured: filtering this one finding out of `problems` immediately
        # before the `if not problems` verdict left this suite 69/69 green
        # while the gate reported rc=0 on a DAG carrying a name list. Pinned
        # structurally: nothing between the append and the verdict may drop
        # or rewrite the problems list.
        verdict = wiring.index("    if not problems:")
        appended = wiring.index('"the DAG names dbt models in executable code again"')
        between = wiring[appended:verdict]
        for bad, why in (
                ("problems = [", "rebuilds the problems list"),
                ("problems.remove", "removes problems"),
                ("problems.pop", "pops problems"),
                ("continue", "skips a problem mid-loop")):
            check(f"18m nothing between the finding and the verdict {why}",
                  bad not in between)
        check("18n the verdict reads the same `problems` the finding was added to",
              "if not problems:" in wiring
              and wiring.count("if not problems:") == 1)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())