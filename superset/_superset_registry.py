#!/usr/bin/env python3
"""
`_superset_registry` — the one reader of `reporting/registry.yml`.

WHY THIS EXISTS
---------------
`reporting/registry.yml` is the reporting contract every domain appends to: the
dashboard it publishes, the marts that back it, the KPIs it promises. Until now
that file had NO readers in the provisioning path — the seed scripts hardcoded
their own dashboard titles, slugs and mart lists, and `verify_seed.sh` only
counted rows. Two consequences, both of which this module exists to remove:

  1. Nothing detected a registry/dashboard DIVERGENCE. A domain that appended a
     mart and forgot to build a chart on its dashboard shipped a registry that
     lied, and every existing gate stayed green — the dashboards were counted,
     not checked against the contract.
  2. The dashboard identities lived in two places (the registry and the Python),
     so a rename in one silently desynchronised the other.

This module is the single place that knows how to read the registry, so the seed
and the gate can never disagree about what the contract says.

WHAT IS ASSERTED, AND WHAT IS DELIBERATELY NOT
-----------------------------------------------
Asserted: every `datasets_used` mart backs at least one chart ON that entry's
`dashboard_title`. That is the contract the registry actually states, and it is
checkable against Superset's own meta DB.

NOT asserted: that each `kpi_cards` entry is a column some chart plots. Measured
live against CT107 on 2026-10-04, 5 of the 26 entries are ASPIRATIONAL labels
that match no column on any of their own domain's marts — `avg_cycle_time`,
`pick_accuracy`, `coupon_redemption_rate`, `labor_cost_pct_revenue` and
`overtime_rate` — and a 6th (`actual_labor_cost`) IS a column that no chart
plots. So `kpi_cards` is a naming sketch for the BI layer, not a schema
contract. Asserting it would ship a gate that is RED on a healthy instance and
teaches everyone to ignore it; a gate that is always red is worse than no gate.
Treating those 5 as a real gap instead is a Verisim/data-lab naming decision, not
a provisioning one, so it is raised here rather than enforced here.
"""

import os
import sys

try:
    import yaml
except ImportError:  # pragma: no cover - the seed image always has it
    yaml = None

# Where the registry lives. init.sh copies this module to $CONF/superset/ and
# copies reporting/registry.yml to $CONF/reporting/, so the sibling-directory
# layout holds in BOTH places the module runs from:
#
#     /opt/data-lab/superset/_superset_registry.py  ->  /opt/data-lab/reporting/
#     $CONF/superset/_superset_registry.py           ->  $CONF/reporting/
#
# Walking up to a directory that actually CONTAINS reporting/registry.yml is what
# makes that work; hardcoding a depth broke the moment init.sh copied the module
# somewhere else. SUPERSET_REGISTRY overrides both.
CANDIDATE_ROOTS = (
    os.path.dirname(os.path.abspath(__file__)),                       # repo checkout
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),      # _conf/superset/
    "/opt/data-lab",
)


def _default_registry():
    for root in CANDIDATE_ROOTS:
        p = os.path.join(root, "reporting", "registry.yml")
        if os.path.exists(p):
            return p
    # No candidate has it. Return the most likely location anyway so the error
    # names a concrete path the operator can act on, rather than "<unset>".
    return os.path.join(CANDIDATE_ROOTS[0], "reporting", "registry.yml")


DEFAULT_REGISTRY = _default_registry()


def registry_path(path=None):
    return path or os.environ.get("SUPERSET_REGISTRY") or DEFAULT_REGISTRY


def load(path=None):
    """Parse the registry -> {"dashboards": [entry, ...]}.

    Raises SystemExit with the path when PyYAML is missing or the file is
    unreadable: a gate that silently treats "no registry" as "no contract" would
    pass vacuously on a host that simply lacks the parser, which is the single
    worst failure mode a contract gate can have.
    """
    p = registry_path(path)
    if yaml is None:
        raise SystemExit(
            "PyYAML is required to read the reporting registry "
            f"({p}). Install it (pip install pyyaml) or run this inside the "
            "superset image, which ships it."
        )
    try:
        with open(p) as fh:
            doc = yaml.safe_load(fh)
    except OSError as e:
        raise SystemExit(f"cannot read the reporting registry {p}: {e}")
    if not isinstance(doc, dict) or not isinstance(doc.get("dashboards"), list):
        raise SystemExit(f"{p} has no top-level `dashboards:` list")
    return doc


def entries(path=None):
    """Every registry entry, validated for the fields the gate depends on.

    An EMPTY `dashboards:` list is a hard failure, not a legitimate "nothing is
    promised" state. That is the single input on which both directions of the
    gate go silent at once: with zero entries there is no dashboard to look for
    and no mart to compare, so the gate would print OK over a live instance and
    exit 0 — a contract gate passing vacuously, which is the failure mode this
    module exists to prevent. It is also reachable by accident (a truncated
    file, a merge that drops the list, someone "disabling" the check), so it
    must be loud.
    """
    doc = load(path)
    if not doc["dashboards"]:
        raise SystemExit(
            f"{registry_path(path)} declares NO dashboards: its `dashboards:` "
            "list is empty. An empty contract would let the registry<->dashboard "
            "gate pass vacuously (every live dashboard unchecked, every declared "
            "mart uncompared), so it is treated as an unreadable contract. The "
            "shipped registry has 7 entries — restore them, or delete the file, "
            "which also fails loudly."
        )
    out = []
    for i, d in enumerate(doc["dashboards"]):
        missing = [k for k in ("domain", "dashboard_title", "datasets_used")
                   if not d.get(k)]
        if missing:
            raise SystemExit(
                f"reporting/registry.yml entry {i} ({d.get('domain', '?')}) "
                f"is missing {', '.join(missing)} — the registry contract "
                "requires them for the registry<->dashboard gate"
            )
        out.append(d)
    return out


def mart_pairs(path=None):
    """[(dashboard_title, mart), ...] — the pairs the gate asserts, in file order."""
    return [(d["dashboard_title"], m) for d in entries(path) for m in d["datasets_used"]]


def declared_marts(path=None):
    """Every distinct mart the registry names."""
    return sorted({m for d in entries(path) for m in d["datasets_used"]})


def main(argv=None):
    """`python3 superset/_superset_registry.py [REGISTRY]` — a smoke test."""
    argv = argv if argv is not None else sys.argv[1:]
    path = argv[0] if argv else None
    pairs = mart_pairs(path)
    print(f"registry: {registry_path(path)}")
    print(f"entries: {len(entries(path))}  pairs: {len(pairs)}  "
          f"marts: {len(declared_marts(path))}")
    for title, mart in pairs:
        print(f"  {title:46} {mart}")
    return 0


if __name__ == "__main__":
    sys.exit(main())