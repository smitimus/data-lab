"""Compare the candidate's dbt failures against unmodified main's, node by node.

Both runs are the same project against the same kind of schema-only fixture, so
any node failing in one and not the other is attributable to the change. The
claim being checked is "the change adds no failures", so this prints the SET
DIFFERENCE in both directions rather than a count.
"""
import json
import sys
from pathlib import Path


def failing(p):
    res = json.loads(Path(p).read_text())["results"]
    return {r["unique_id"] for r in res if r["status"] in ("error", "fail", "warn")}


base, cand = failing(sys.argv[1]), failing(sys.argv[2])
print(f"baseline (main)   : {len(base)} failing nodes")
print(f"candidate (change): {len(cand)} failing nodes")

added = sorted(cand - base)
fixed = sorted(base - cand)
print(f"\n=== NEW failures introduced by the change ({len(added)}) ===")
print("\n".join("  " + u for u in added) or "  (none)")

print(f"\n=== failures the change RESOLVED ({len(fixed)}) ===")
print("\n".join("  " + u for u in fixed) or "  (none)")

print("\n=== shared (pre-existing, environment or earlier cards) ===")
for u in sorted(base & cand):
    kind = "row_count_band" if "row_count_to_be_between" in u else "OTHER"
    print(f"  [{kind}] {u.split('.', 1)[1][:74]}")

sys.exit(1 if added else 0)