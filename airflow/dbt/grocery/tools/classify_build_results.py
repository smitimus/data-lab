"""Classify the dbt build's failures: mine vs the empty-fixture environment.

The throwaway database carries the real raw SCHEMA but no rows, so every
expect_table_row_count_to_be_between test is expected to fail. The question this
answers is whether any failure is one my change introduced.
"""
import json
import sys
from collections import Counter
from pathlib import Path

RES = Path(sys.argv[1])
res = json.loads(RES.read_text())["results"]
print("counts:", dict(Counter(r["status"] for r in res)))

NEW = ("stockout", "sku_demand", "lost_sales", "compound_columns")
bad = [r for r in res if r["status"] in ("error", "fail", "warn")]
print(f"\n{len(bad)} failing/erroring nodes\n")

mine, env = [], []
for r in bad:
    uid = r["unique_id"]
    (mine if any(n in uid for n in NEW) else env).append(uid)

print("=== attributable to the t_959cd040 change ===")
print("\n".join("  " + u for u in mine) or "  (none)")

env_by_kind = Counter(
    "row_count_band" if "row_count_to_be_between" in u else u.split(".")[0]
    for u in env)
print("\n=== NOT attributable — environment (schema-only fixture) ===")
for k, v in env_by_kind.most_common():
    print(f"  {v:3d}  {k}")

print("\n=== did the new models and tests actually RUN? ===")
for n in NEW:
    ran = [r for r in res if n in r["unique_id"]]
    if ran:
        print(f"  {n}: {[r['status'] for r in ran]}")
    else:
        print(f"  {n}: DID NOT RUN")

models = {r["unique_id"] for r in res
          if r.get("resource_type") == "model"
          or ".model." in r["unique_id"]}
for want in ("stg_inv_stockout_events", "stg_inv_sku_demand_daily",
             "mart_lost_sales_safety_stock"):
    hit = [r for r in res if r["unique_id"].endswith("." + want)]
    print(f"  model {want}: {hit[0]['status'] if hit else 'ABSENT'}")
print(f"  total models run: {len(models)}")