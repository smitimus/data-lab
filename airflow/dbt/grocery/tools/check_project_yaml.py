"""Parse every dbt YAML and report the source tables declared under raw_inv."""
import sys
from pathlib import Path

import yaml

PROJ = Path(__file__).resolve().parents[1]

bad = 0
for p in sorted(PROJ.rglob("*.yml")):
    if "dbt_packages" in p.parts or "target" in p.parts:
        continue
    try:
        yaml.safe_load(p.read_text())
    except Exception as exc:  # noqa: BLE001
        bad += 1
        print(f"YAML FAIL {p.relative_to(PROJ)}: {exc}")
print(f"parsed all yml, {bad} failures")

doc = yaml.safe_load((PROJ / "models" / "sources.yml").read_text())
for src in doc["sources"]:
    if src["name"] == "raw_inv":
        names = [t["name"] for t in src["tables"]]
        print("raw_inv tables:", names)
        for want in ("stockout_events", "sku_demand_daily"):
            assert want in names, f"{want} missing from raw_inv"
        print("both new source tables declared")

# The two new relations must carry NO source-level columns/tests: a source()
# test queries the raw relation directly and cannot degrade when the relation is
# absent, so declaring one errors and fails the build on every slot predating
# t_959cd040. Their invariants live on the staging models instead.
inv_src = next(s for s in doc["sources"] if s["name"] == "raw_inv")
for t in ("stockout_events", "sku_demand_daily"):
    tbl = next(x for x in inv_src["tables"] if x["name"] == t)
    assert "columns" not in tbl, (
        f"{t} declares source-level columns; a source test cannot degrade on an "
        f"absent relation")
    assert "meta" in tbl and "note" in tbl["meta"], f"{t} has no recorded rationale"
    print(f"{t}: no source-level tests, rationale recorded ({len(tbl['meta']['note'])} chars)")

# ...and the lost_quantity > 0 invariant must have MOVED, not vanished.
staging_doc = yaml.safe_load(
    (PROJ / "models" / "staging" / "staging.yml").read_text())
so = next(m for m in staging_doc["models"] if m["name"] == "stg_inv_stockout_events")
lq = next(c for c in so["columns"] if c["name"] == "lost_quantity")
assert "data_tests" in lq, "lost_quantity lost its > 0 expectation"
print("lost_quantity data_tests on staging:", lq["data_tests"])
sd = next(m for m in staging_doc["models"] if m["name"] == "stg_inv_sku_demand_daily")
assert any(d.get("dbt_expectations.expect_compound_columns_to_be_unique")
           for d in sd.get("data_tests", [])), "composite-key uniqueness missing"
print("sku_demand_daily composite uniqueness present")

# 8. NO column anywhere may declare BOTH `tests` and `data_tests`. dbt rejects it
# at parse time with "Invalid test config: cannot have both 'tests' and
# 'data_tests' defined" — and a YAML parse check cannot see the error, because
# the document is valid YAML; only `dbt build` catches it. This bit the
# lost_quantity column on its first run.
both = []
for p in PROJ.rglob("*.yml"):
    if "dbt_packages" in p.parts or "target" in p.parts:
        continue
    doc = yaml.safe_load(p.read_text()) or {}
    # Not every yml in the project has a `models:` list, and some spell it as a
    # scalar — this walk is a guard over the whole project, so it has to tolerate
    # whatever shape it finds rather than assume the two files it was written for.
    models = doc.get("models")
    if not isinstance(models, list):
        continue
    for model in models:
        if not isinstance(model, dict):
            continue
        for col in model.get("columns") or []:
            if isinstance(col, dict) and "tests" in col and "data_tests" in col:
                both.append(f"{p.name}:{model.get('name')}.{col.get('name')}")
assert not both, f"columns declaring both tests and data_tests: {both}"
print("no column declares both tests and data_tests (all yml checked)")
sys.exit(0)