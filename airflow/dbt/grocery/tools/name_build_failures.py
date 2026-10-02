"""Name the 8 remaining failures and prove they are the empty-fixture ones.

The throwaway database carries the real raw SCHEMA and zero rows, so every
expect_table_row_count_to_be_between is expected to fail. This prints them by
name so the claim is checkable rather than asserted.
"""
import json
import sys
from pathlib import Path

res = json.loads(Path(sys.argv[1]).read_text())["results"]
bad = [r for r in res if r["status"] in ("error", "fail", "warn")]

row_band, other = [], []
for r in bad:
    (row_band if "row_count_to_be_between" in r["unique_id"] else other).append(r)

print(f"{len(bad)} failing nodes: {len(row_band)} row-count bands, {len(other)} other\n")
print("=== row-count bands (empty fixture: the raw tables hold 0 rows) ===")
for r in sorted(row_band, key=lambda x: x["unique_id"]):
    print(f"  {r['unique_id'].split('.', 1)[1][:78]}")

print("\n=== other ===")
for r in other:
    print(f"  [{r['status']}] {r['unique_id']}")
    msg = (r.get("message") or "")[:500]
    for line in msg.splitlines()[:6]:
        print(f"       {line}")