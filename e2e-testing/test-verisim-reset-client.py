#!/usr/bin/env python3
"""Offline tests for lib/verisim_reset.py's wipe check (t_bd653ceb).

The wipe check is the assertion that decides whether the cycle is allowed to drop
the raw layer and rebuild. It used to re-read count(*) over the API after the reset
and demand 0 — which cannot work, because the reset re-arms the generator in the same
transaction. Measured on test/107 2026-11-22: the reset cleared 86,339 transactions
and the re-read a second later saw 47 freshly generated ones, so a perfectly good
reset was reported as "the reset did not clear it".

It also listed `inv.stock_levels` as generated data. On the source side that table is
SEED-ONLY (`seed_inventory()` runs once inside `seed_all()`), so a wipe of it is a
platform defect, not an expectation — the verisim suite asserts it survives.

So the check now reads the route's own `tables_cleared` accounting, and these cases
pin both directions: a wipe that skipped a held relation must FAIL, and a wipe that
touched the seed-only shelf must FAIL.

usage: python3 e2e-testing/test-verisim-reset-client.py
"""
from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("verisim_reset", HERE / "lib" / "verisim_reset.py")
assert SPEC is not None and SPEC.loader is not None, "cannot load lib/verisim_reset.py"

# The module talks to the source only through `requests`; the wipe check is pure.
# Stub it when the host does not have it, so this test runs anywhere.
try:
    import requests  # noqa: F401
except Exception:  # pragma: no cover - only on a bare host
    stub = types.ModuleType("requests")
    stub.RequestException = Exception  # type: ignore[attr-defined]
    stub.get = lambda *a, **k: None  # type: ignore[attr-defined]
    stub.post = lambda *a, **k: None  # type: ignore[attr-defined]
    sys.modules["requests"] = stub

vr = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(vr)

FAILS = 0
CHECKS = 0


def check(label: str, cond: bool) -> None:
    global FAILS, CHECKS
    CHECKS += 1
    print(f"  {'ok  ' if cond else 'BAD '} {label}")
    if not cond:
        FAILS += 1


BEFORE = {
    "pos.transactions": 86339,
    "pos.transaction_items": 477409,
    "online.orders": 6510,
    "inv.receipts": 80,
    "hr.schedules": 2708,
    "control.generation_stats": None,   # no data route — must not be required
}
GOOD_CLEARED = {
    "pos.transactions": 86339,
    "pos.transaction_items": 477409,
    "online.orders": 6510,
    "inv.receipts": 80,
    "hr.schedules": 2708,
    "inv.stockout_events": 32490,
}

# 1. the honest reset
ok, why = vr.assert_wipe_took(BEFORE, GOOD_CLEARED)
print(f"\n1. healthy wipe -> {ok}: {why}")
check("healthy wipe passes", ok)
check("summary names the shelf as untouched", "inv.stock_levels untouched" in why)
check("summary counts every deleted row",
      f"{sum(GOOD_CLEARED.values()):,}" in why)

# 2. a relation that held rows and is absent from the accounting: the wipe skipped it
partial = dict(GOOD_CLEARED)
partial.pop("hr.schedules")
ok, why = vr.assert_wipe_took(BEFORE, partial)
print(f"\n2. hr.schedules skipped -> {ok}: {why}")
check("skipped relation fails", not ok)
check("names the skipped relation", "hr.schedules" in why and "absent" in why)

# 3. the accounting says it deleted 0 rows from a relation that held rows
zeroed = dict(GOOD_CLEARED, **{"inv.receipts": 0})
ok, why = vr.assert_wipe_took(BEFORE, zeroed)
print(f"\n3. inv.receipts reports 0 deleted -> {ok}: {why}")
check("zero-delete fails", not ok)
check("names the relation", "inv.receipts" in why)

# 4. a reset that emptied the seed-only shelf — the defect the verisim suite guards
shelf = dict(GOOD_CLEARED, **{"inv.stock_levels": 1485})
ok, why = vr.assert_wipe_took(BEFORE, shelf)
print(f"\n4. seed-only shelf cleared -> {ok}: {why}")
check("clearing inv.stock_levels fails", not ok)
check("explains why the shelf matters", "seed-only" in why and "no sales" in why)

# 5. a 200 with no accounting at all
ok, why = vr.assert_wipe_took(BEFORE, None)
print(f"\n5. no tables_cleared -> {ok}: {why}")
check("missing accounting fails", not ok)
check("says it cannot certify", "cannot certify" in why)

# 6. an already-empty source proves nothing (unchanged behaviour)
ok, why = vr.assert_wipe_took({"pos.transactions": 0, "inv.receipts": None}, GOOD_CLEARED)
print(f"\n6. nothing held before -> {ok}: {why}")
check("empty source is not certified", not ok)

# 7. the reference list must NOT call the shelf generated data
check("inv.stock_levels is not in GENERATED_RELATIONS",
      "inv.stock_levels" not in vr.GENERATED_RELATIONS)
check("inv.stock_levels is in REFERENCE_RELATIONS",
      "inv.stock_levels" in vr.REFERENCE_RELATIONS)
check("pos.deals (does not exist) is gone from REFERENCE_RELATIONS",
      "pos.deals" not in vr.REFERENCE_RELATIONS)

# 8-12. the reference-data half: a reset must KEEP these, and only the loyalty roster
# may grow (replayed sales sign members up).
REF_BEFORE = {
    "hr.locations": 4, "hr.employees": 181, "pos.products": 495,
    "inv.suppliers": 7, "inv.stock_levels": 1485, "pos.loyalty_members": 17492,
}
ok, why = vr.assert_reference_intact(REF_BEFORE, dict(REF_BEFORE))
print(f"\n8. reference intact -> {ok}: {why}")
check("unchanged reference passes", ok)
check("names the shelf count", "inv.stock_levels=1485" in why)

grow = dict(REF_BEFORE, **{"pos.loyalty_members": 17680})
ok, why = vr.assert_reference_intact(REF_BEFORE, grow)
print(f"\n9. loyalty roster grew -> {ok}: {why}")
check("a growing roster passes", ok)
check("says growth is allowed", "allowed to grow" in why)

shrunk = dict(REF_BEFORE, **{"pos.loyalty_members": 17000})
ok, why = vr.assert_reference_intact(REF_BEFORE, shrunk)
print(f"\n10. loyalty roster shrank -> {ok}: {why}")
check("a shrinking roster fails", not ok)
check("names the roster", "pos.loyalty_members" in why)

lost = dict(REF_BEFORE, **{"inv.suppliers": 3})
ok, why = vr.assert_reference_intact(REF_BEFORE, lost)
print(f"\n11. inv.suppliers lost rows -> {ok}: {why}")
check("a shrunken reference table fails", not ok)
check("names the table and both counts", "inv.suppliers" in why and "7 -> 3" in why)

blind = dict(REF_BEFORE, **{"hr.locations": None})
ok, why = vr.assert_reference_intact(REF_BEFORE, blind)
print(f"\n12. hr.locations unreadable -> {ok}: {why}")
check("an unreadable reference table fails", not ok)
check("says it cannot prove survival", "cannot prove it survived" in why)

print()

# 13. source_counts must read BOTH envelope shapes the API uses. Measured 2026-11-22:
# hr/locations, pos/departments, pos/combo-deals and transport/trucks answer a bare
# JSON array (no `total`), so a dict-only reader reported them UNREADABLE and the
# reference check failed a healthy reset for a reason that was in this module.
_orig_get = vr._get


def _fake_get(path, params=None):
    if "locations" in path:
        return 200, [{"location_id": i} for i in range(4)], None
    if "departments" in path:
        return 200, [{"department_id": i} for i in range(11)], None
    if "employees" in path:
        return 200, {"data": [{"employee_id": 1}], "total": 181}, None
    if "coupons" in path:
        return 200, {"data": []}, None          # paginated but no total -> unreadable
    return 404, None, "not found"


setattr(vr, "_get", _fake_get)
counts = vr.source_counts(["hr.locations", "pos.departments", "hr.employees",
                           "pos.coupons", "inv.not_a_route"])
setattr(vr, "_get", _orig_get)
print(f"\n13. source_counts over mixed envelopes -> {counts}")
check("bare-array route counts len()", counts["hr.locations"] == 4)
check("a bigger bare array counts len()", counts["pos.departments"] == 11)
check("paginated route uses total", counts["hr.employees"] == 181)
check("paginated without total is unreadable", counts["pos.coupons"] is None)
check("a relation with no route is unreadable", counts["inv.not_a_route"] is None)

print()
if FAILS == 0:
    print(f"WIPE-CHECK TESTS: PASS ({CHECKS} assertions)")
    sys.exit(0)
print(f"WIPE-CHECK TESTS: FAIL ({FAILS} of {CHECKS} assertions)")
sys.exit(1)
