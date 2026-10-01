#!/usr/bin/env python3
"""Every model .sql must be documented in a YAML, and vice versa.

The bug class this catches
-------------------------
A model .sql lands on disk and nobody adds it to the models YAML, so it has no
description, no tests and no MetricFlow exposure. dbt does not complain: the
model builds, ships, and quietly escapes the contract. The reverted marts
expansion (t_08134a54) was exactly this.

Both directions fail, because each is a silent defect:

  undocumented -- a .sql with no YAML entry (no tests, no docs)
  orphaned     -- a YAML entry whose .sql was deleted or renamed, which leaves
                  the contract promising a relation that does not exist

Scope, and why it is not just models/marts/
---------------------------------------------
The YAML is spread over several files and the layer boundaries are not tidy:

  models/marts/marts.yml       42 mart .sql AND the 7 int_*.sql models
                               documented under a `models:` block
  models/marts/time_spine.yml  metricflow_time_spine
  models/staging/staging.yml   the stg_* models
  models/semantics/*.yml       semantic_models only (no `models:` block)

So the check is two-sided over the WHOLE project: every `*.sql` under models/
must be named by some `models:` entry in some YAML, and every `models:` entry
must have a `.sql` somewhere under models/. Testing marts.yml alone produces
41 false failures on today's main (t_08134a54, verified 2026-10-01) because it
ignores both time_spine.yml and the intermediate models marts.yml happens to
also document — a gate that is red before the first commit teaches people to
ignore it.

Read-only. Exits non-zero with the offending model names.
"""

from __future__ import annotations

import sys
from pathlib import Path

try:
    import yaml
except ImportError:  # pragma: no cover
    print("FAIL: PyYAML is required (pip install pyyaml)", file=sys.stderr)
    raise SystemExit(2)

REPO_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = REPO_ROOT / "airflow" / "dbt" / "grocery" / "models"


def documented_models() -> dict[str, str]:
    """{model_name: yaml file it is documented in} across every models/*.yml.

    Parsed, not scraped: every one of these files interleaves model, column,
    metric and semantic-model `name` keys, so a regex over the raw text picks up
    every column name instead. Only the `models:` block of each YAML document
    is read, which is what dbt itself binds to a .sql file.
    """
    found: dict[str, str] = {}
    for yml in sorted(MODELS_DIR.rglob("*.yml")) + sorted(MODELS_DIR.rglob("*.yaml")):
        for doc in yaml.safe_load_all(yml.read_text()):
            if not isinstance(doc, dict):
                continue
            for entry in doc.get("models") or []:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                    found.setdefault(entry["name"], yml.relative_to(MODELS_DIR).as_posix())
    return found


def main() -> int:
    if not MODELS_DIR.is_dir():
        print(f"FAIL: {MODELS_DIR} is missing -- the model contract is not enforceable",
              file=sys.stderr)
        return 1

    on_disk = {p.stem: p.relative_to(MODELS_DIR).as_posix()
               for p in MODELS_DIR.rglob("*.sql")}
    documented = documented_models()

    undocumented = sorted(set(on_disk) - set(documented))
    orphaned = sorted(set(documented) - set(on_disk))

    if not undocumented and not orphaned:
        print(f"OK: all {len(on_disk)} models are documented and every documented "
              f"model has a .sql")
        return 0

    if undocumented:
        print(f"FAIL: {len(undocumented)} model(s) on disk have no YAML entry:")
        for name in undocumented:
            print(f"  - {name}  ({on_disk[name]})")
        print("  fix: add it under a `models:` block, with at least a description"
              " and a not_null test on its grain column")
    if orphaned:
        print(f"FAIL: {len(orphaned)} documented model(s) have no .sql file:")
        for name in orphaned:
            print(f"  - {name}  (documented in {documented[name]})")
        print("  fix: either restore the .sql or delete the YAML entry")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())