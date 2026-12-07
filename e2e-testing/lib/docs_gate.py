#!/usr/bin/env python3
"""Gate: does every dbt model carry a description, a documented grain, and
do the exposures stay in sync with reporting/registry.yml?

WHY A GATE. `dbt docs generate` renders whatever the properties files say, and
silently renders nothing for a model that says nothing. On 2026-10-04 that was
the state of this project: 78 of 86 models had no description, so the dbt Docs
catalog on :8082 was a bare column dump — every mart rendered with its columns
and its grain unstated, and no lineage past the mart layer. That is not a bug
anything reports, which is exactly why it survived: `dbt parse` succeeds, the
DAG succeeds, the mart gate passes. Only a human opening the catalog notices.

So this gate makes documentation a PROPERTY with a floor, the same way the
tiered test severity makes a test a property (t_03a3b9fd). A new mart lands
with no description and the gate says so by name, in CI, before review.

WHAT IT CHECKS.
  1. Every registered model has a non-empty `description`.
  2. Every model carries `config.meta.grain` — the one field a mart's grain
     must never be guessed at, so it is required, not optional.
  3. Every model that is NOT an obvious 1:1 source passthrough has at least
     one COLUMN described. Staging models that mirror a raw table row-for-row
     are exempt: their description plus the source contract is the whole story.
  4. `depends_on` of every exposure resolves to a model that exists.
  5. Every exposure's `depends_on` set matches its reporting/registry.yml
     `datasets_used` — the registry is the contract, so drift is a failure.

WHY IT READS target/manifest.json AND NOT THE YAML. The manifest is what dbt
itself parsed: it knows which `description:` keys landed on a model versus on a
column versus on a semantic model, which no amount of grepping the YAML can
tell you. A text scan of these files reports the 46 `description:` hits in
marts.yml as model documentation when every one of them belongs to a nested
semantic_models/metrics block. Earlier in this card a hand-rolled indentation
parser "found" 45 model descriptions in a file that had none; the manifest is
what settled it.

usage:
  python3 docs_gate.py <dbt_project_dir> [--manifest PATH] [--registry PATH]
                        [--json] [--quiet]
exit: 0 = clean, 1 = gate failure, 2 = could not run (missing manifest)
"""
import argparse
import json
import os
import re
import sys

# A staging model that is a faithful 1:1 view of one source table has nothing
# to say about individual columns. This is the exemption set: models whose
# description already carries the source contract.
PASSTHROUGH_OK = set()


def load(path):
    with open(path) as fh:
        return json.load(fh)


def model_nodes(manifest):
    return {k: v for k, v in manifest["nodes"].items() if v.get("resource_type") == "model"}


def described_columns(node):
    return [c for c in (node.get("columns") or {}).values() if c.get("description")]


def check_models(manifest, quiet):
    nodes = model_nodes(manifest)
    problems = []
    ok_models = ok_grain = ok_cols = 0

    for uid, n in sorted(nodes.items(), key=lambda kv: kv[1]["name"]):
        name = n["name"]
        desc = (n.get("description") or "").strip()
        grain = ((n.get("meta") or {}).get("grain") or "").strip()
        cols = described_columns(n)

        if not desc:
            problems.append(("model description missing", name))
        else:
            ok_models += 1

        if not grain:
            problems.append(("config.meta.grain missing", name))
        else:
            ok_grain += 1

        if not cols and name not in PASSTHROUGH_OK:
            problems.append(("no described column", name))
        else:
            ok_cols += 1

    if not quiet:
        print("models: %d | described %d | grain %d | with a described column %d"
              % (len(nodes), ok_models, ok_grain, ok_cols))
    return problems, len(nodes)


REF_RE = re.compile(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)")


def check_exposures(manifest, registry_path, quiet):
    exposures = manifest.get("exposures") or {}
    node_names = {n["name"] for n in model_nodes(manifest).values()}
    problems = []

    if not exposures:
        problems.append(("no exposures declared", "<project>"))

    # registry contract: domain -> datasets_used
    contract = {}
    if registry_path and os.path.exists(registry_path):
        text = open(registry_path).read()
        # A deliberately small reader: registry.yml is a flat `dashboards:` list
        # of mappings with scalar keys and two list-of-string keys, so this is
        # enough to extract the contract without a YAML dependency.
        cur = None
        key = None
        for line in text.split("\n"):
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            if line.startswith("- domain:"):
                cur = line.split(":", 1)[1].strip()
                contract[cur] = {"datasets": [], "slug": None}
                key = None
                continue
            if cur is None:
                continue
            s = line.strip()
            if s.startswith("dashboard_slug:"):
                contract[cur]["slug"] = s.split(":", 1)[1].strip()
                key = None
            elif s.startswith("datasets_used:"):
                key = "datasets"
            elif s.startswith("-") and key == "datasets":
                contract[cur]["datasets"].append(s[1:].strip())

    # A registry that parses to ZERO entries is an EMPTY contract, not "nothing to
    # check": with no entries every exposure skips the comparison below
    # (`if slug is None and contract`) and this gate reports a clean bill of health
    # over a contract that promises nothing. Fail it loudly — the same input
    # `superset/_superset_registry.entries()` refuses for the coverage gate
    # (t_0f626849).
    if registry_path and os.path.exists(registry_path) and not contract:
        problems.append(("registry declares no dashboards", registry_path))

    for uid, e in sorted(exposures.items(), key=lambda kv: kv[1]["name"]):
        ename = e["name"]
        if not (e.get("description") or "").strip():
            problems.append(("exposure description missing", ename))
        if not e.get("owner", {}).get("email"):
            problems.append(("exposure owner missing", ename))
        deps = set()
        for d in e.get("depends_on", {}).get("nodes", []):
            # a dependency unique_id is `model.<package>.<name>` — the resource
            # type is the FIRST segment. Testing for ".model." (dots on both
            # sides) matches nothing and silently reported every exposure as
            # depending on zero models, which read as "registry drifted" rather
            # than "the gate's own parser is wrong".
            parts = d.split(".")
            if len(parts) < 3 or parts[0] != "model":
                continue
            mname = parts[-1]
            deps.add(mname)
            if mname not in node_names:
                problems.append(("exposure depends on a missing model", "%s -> %s" % (ename, mname)))

        # match against the registry by slug
        slug = None
        for dom, meta in contract.items():
            if meta["slug"] and meta["slug"] in ename:
                slug = dom
                break
        if slug is None and contract:
            problems.append(("exposure does not map to a registry slug", ename))
        elif slug:
            want = set(contract[slug]["datasets"])
            if want != deps:
                problems.append((
                    "exposure depends_on != registry datasets_used",
                    "%s: exposure has %s, registry has %s" % (ename, sorted(deps), sorted(want))))
            else:
                for m in sorted(want):
                    if m not in node_names:
                        problems.append(("registry lists a missing model", "%s: %s" % (ename, m)))

    if not quiet:
        print("exposures: %d | registry entries: %d" % (len(exposures), len(contract)))
    return problems


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("project")
    ap.add_argument("--manifest", default=None)
    ap.add_argument("--registry", default=None)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    man = a.manifest or os.path.join(a.project, "target", "manifest.json")
    reg = a.registry or os.path.join(a.project, "..", "..", "..", "reporting", "registry.yml")
    reg = os.path.normpath(reg)

    if not os.path.exists(man):
        print("CANNOT RUN: no manifest at %s (run `dbt parse` first)" % man, file=sys.stderr)
        return 2

    manifest = load(man)
    problems, nmodels = check_models(manifest, a.quiet or a.json)
    problems += check_exposures(manifest, reg, a.quiet or a.json)

    if a.json:
        print(json.dumps({"models": nmodels, "problems": problems}, indent=1))
        return 1 if problems else 0

    if not problems:
        print("OK: all %d models described with a documented grain; exposures match reporting/registry.yml"
              % nmodels)
        return 0

    by_kind = {}
    for kind, who in problems:
        by_kind.setdefault(kind, []).append(who)
    print("DOCS GATE FAILED: %d problem(s)" % len(problems))
    for kind in sorted(by_kind):
        print("  %s (%d):" % (kind, len(by_kind[kind])))
        for w in sorted(by_kind[kind]):
            print("      %s" % w)
    print()
    print("Every model needs a `description:` (what a reader cannot infer) and a")
    print("`config.meta.grain:` (the one field a mart's grain must never be guessed")
    print("at). See snapshots/snapshots.yml for the shape.")
    return 1


if __name__ == "__main__":
    sys.exit(main())