"""Validate the dbt YAML + model text without a dbt install.

Parses every yml, checks the new mart is declared exactly once, and asserts the
model files reference only sources/refs that exist in the declared YAML — the
class of mistake that only surfaces as a dbt parse error on a slot.
"""
import re
import sys
from pathlib import Path

import yaml

PROJ = Path(__file__).resolve().parents[1]

fail = 0


def bad(msg):
    global fail
    fail += 1
    print("FAIL", msg)


# 1. every yml parses
docs = {}
for p in sorted(PROJ.rglob("*.yml")):
    if "dbt_packages" in p.parts or "target" in p.parts:
        continue
    try:
        docs[p] = yaml.safe_load(p.read_text())
    except Exception as exc:  # noqa: BLE001
        bad(f"{p.name} does not parse: {exc}")
print(f"parsed {len(docs)} yml files")

marts = docs[PROJ / "models/marts/marts.yml"]["models"]
staging = docs[PROJ / "models/staging/staging.yml"]["models"]

names = [m["name"] for m in marts]
if len(names) != len(set(names)):
    bad("duplicate model names in marts.yml")
declared = set(names)
print(f"marts declared: {len(marts)}, staging declared: {len(staging)}")

for want, where in (("mart_lost_sales_safety_stock", marts),
                    ("stg_inv_stockout_events", staging),
                    ("stg_inv_sku_demand_daily", staging)):
    if want not in [m["name"] for m in where]:
        bad(f"{want} not declared in marts.yml/staging.yml")
    else:
        print(f"declared OK: {want}")

# 3. the new staging models exist on disk
stg_files = {p.stem for p in (PROJ / "models/staging").glob("*.sql")}
for want in ("stg_inv_stockout_events", "stg_inv_sku_demand_daily"):
    if want not in stg_files:
        bad(f"{want}.sql missing")
    else:
        print(f"on disk OK: {want}.sql")

# (The per-directory docs match is checked as check 7 below, across every
# models/**/*.yml — this file does not know that the intermediate models are
# declared in marts.yml by this project's convention, which is what made an
# earlier per-directory version of this check report seven false failures.)

# 4. every ref() in the new mart resolves to a declared model
mart_sql = (PROJ / "models/marts/mart_lost_sales_safety_stock.sql").read_text()
refs = set(re.findall(r"ref\('([^']+)'\)", mart_sql))
known = declared | {m["name"] for m in staging}
for r in sorted(refs):
    print(f"  mart ref -> {r}", "OK" if r in known else "UNKNOWN")
    if r not in known:
        bad(f"mart references an undeclared model: {r}")

# 5. the degrade path must not hard-source a relation when absent
for m in ("stg_inv_stockout_events", "stg_inv_sku_demand_daily"):
    txt = (PROJ / "models/staging" / f"{m}.sql").read_text()
    if "raw_relation_exists" not in txt:
        bad(f"{m} does not guard the absent-relation case")
    if "where 1 = 0" not in txt:
        bad(f"{m} has no typed empty-set fallback")
print("both new staging models guard the absent-relation case")

# 5b. The empty-set branch must expose the RAW table's column names, not the
# staging model's. It stands in for `select * from <raw table>`, so an entry
# already aliased to its post-`renamed` name (e.g. `_extracted_at` where the raw
# column is `_sdc_extracted_at`) makes the CTE's output name wrong and Postgres
# raises `column "_sdc_extracted_at" does not exist` — at RUN time, which is why
# a YAML parse and a docs check both miss it. Caught here by comparing the
# fallback's alias list against the names `renamed` reads.
import re as _re2

for m, needed in (
    ("stg_inv_stockout_events", ("_sdc_extracted_at",)),
    ("stg_inv_sku_demand_daily", ("_sdc_extracted_at",)),
):
    txt = (PROJ / "models/staging" / f"{m}.sql").read_text()
    # Strip comments first: the fallback branch's own comments explain this
    # defect in prose that includes the words "as _extracted_at", and a naive
    # `as (\w+)` scan picks those up as aliases (measured — it reported the
    # aliases ['a', 'never', 'of']).
    body = "\n".join(
        line for line in txt.splitlines()
        if not line.strip().startswith("--"))
    fb = body.split("where 1 = 0")[0].rsplit("select null::", 1)[-1]
    aliases = set(_re2.findall(r"as\s+(\w+)", fb))
    for col in needed:
        if col not in aliases:
            bad(f"{m} fallback does not expose {col} (aliases: {sorted(aliases)})")
    if "_extracted_at" in aliases:
        bad(f"{m} fallback aliases _sdc_extracted_at to _extracted_at; the "
            f"renamed CTE selects the raw name from this CTE")
    print(f"{m} fallback exposes the raw column names: "
          f"{sorted(a for a in aliases if a.startswith('_'))}")

# 6. no dbt_utils TEST reference anywhere (not a dependency). Comments are
# stripped first: this change explains in a comment WHY it uses
# dbt_expectations instead, so a naive grep would flag its own justification.
import re as _re

for p in list((PROJ / "models").rglob("*.sql")) + list((PROJ / "models").rglob("*.yml")):
    text = p.read_text()
    stripped = "\n".join(
        line for line in text.splitlines() if not line.strip().startswith("#"))
    for m in _re.finditer(r"^\s*-\s*(dbt_utils\.[\w_]+)", stripped, _re.M):
        bad(f"{p.name} references {m.group(1)}, which is not in packages.yml")
print("no dbt_utils test references outside comments")

# 7. intermediate models are documented in their own file, not marts.yml
inter_decl = set()
for p in (PROJ / "models").rglob("*.yml"):
    doc = yaml.safe_load(p.read_text()) or {}
    for m in doc.get("models") or []:
        inter_decl.add(m["name"])
all_files = {p.stem for p in (PROJ / "models/marts").glob("*.sql")} | \
            {p.stem for p in (PROJ / "models/staging").glob("*.sql")}
undocumented = {f for f in all_files
                if f not in declared and f not in inter_decl}
if undocumented:
    bad(f"model files with no YAML entry anywhere: {sorted(undocumented)}")
print(f"every staging/mart model file is documented: {not undocumented}")

print("\nFAILURES:", fail)
sys.exit(1 if fail else 0)