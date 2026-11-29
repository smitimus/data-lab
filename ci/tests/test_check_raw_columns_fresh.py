#!/usr/bin/env python3
"""Unit tests for ci/check_raw_columns_fresh.py — the guard's own negative
controls, so it is known to bite rather than assumed to.

A freshness guard that has never been seen failing is not a guard, and this one
guards a SNAPSHOT: the failure mode where a check silently certifies a stale
file is precisely the bug that produced the incident. Every case here is
hermetic — a synthetic EDW served by a fake cursor, no warehouse.

Run:  python3 ci/tests/test_check_raw_columns_fresh.py
"""
from __future__ import annotations

import importlib.util
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
GUARD = REPO / "ci" / "check_raw_columns_fresh.py"
SNAPSHOT = REPO / "ci" / "raw_columns.py"

PASS, FAIL = 0, 0


def check(name: str, got, want) -> None:
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  ok   {name}")
    else:
        FAIL += 1
        print(f"  FAIL {name}: got {got!r}, want {want!r}")


def load_guard():
    spec = importlib.util.spec_from_file_location("fresh", GUARD)
    if spec is None or spec.loader is None:
        raise SystemExit(f"cannot import {GUARD}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def write_snapshot(tmp: Path, tables: dict[str, list[str]], **meta) -> Path:
    """Emit a snapshot file shaped exactly like ci/dump_raw_columns.py's output."""
    lines = ["# test snapshot", "RAW_COLUMNS: dict[str, list[str]] = {"]
    for key in sorted(tables):
        cols = ", ".join(f'"{c}"' for c in tables[key])
        lines.append(f'    "{key}": [{cols}],')
    lines.append("}")
    lines.append("")
    lines.append(f"SNAPSHOT_TABLE_COUNT = {meta.get('tables', len(tables))}")
    n = meta.get("cols", sum(len(v) for v in tables.values()))
    lines.append(f"SNAPSHOT_COLUMN_COUNT = {n}")
    lines.append(f'SNAPSHOT_DUMPED_ON = "{meta.get("dumped", "2026-10-04")}"')
    p = tmp / "raw_columns.py"
    p.write_text("\n".join(lines) + "\n")
    return p


def main() -> int:
    if not GUARD.is_file():
        print(f"missing {GUARD}")
        return 1
    mod = load_guard()
    tmp = Path(tempfile.mkdtemp(prefix="fresh-test-"))

    print("snapshot loading")
    real_cols, real_meta = mod.load_snapshot(SNAPSHOT)
    check("real snapshot loads", len(real_cols) > 0, True)
    check("real snapshot carries counters",
          all(k in real_meta for k in mod.SNAPSHOT_KEYS), True)
    check("real snapshot counters agree with contents",
          (real_meta["SNAPSHOT_TABLE_COUNT"], real_meta["SNAPSHOT_COLUMN_COUNT"]),
          (len(real_cols), sum(len(c) for c in real_cols.values())))

    print("\na snapshot with no counters is rejected")
    bare = tmp / "bare.py"
    bare.write_text('RAW_COLUMNS = {"raw_pos.products": ["product_id"]}\n')
    try:
        mod.load_snapshot(bare)
        check("bare snapshot rejected", "no error", "SystemExit")
    except SystemExit as e:
        check("bare snapshot rejected", "SNAPSHOT_TABLE_COUNT" in str(e), True)

    print("\nthe two columns this card fixed are in the committed snapshot")
    # Asserted against a snapshot WITHOUT them, because the incident was that
    # they were absent and the build said nothing about it. A check that only
    # confirms what is already there cannot fail.
    for table, col in (("raw_pos.combo_deals", "is_active"),
                       ("raw_pos.price_history", "product_id")):
        cols = list(real_cols[table])
        check(f"{table} carries {col}", col in cols, True)
        without = [c for c in cols if c != col]
        check(f"{table} without {col} is a strictly smaller set",
              len(without) < len(cols), True)

    print("\nend-to-end against a FAKE EDW, each drift direction")
    # Each case supplies the WHOLE fake EDW, not just a probe column: the guard
    # compares two complete pictures, and a case that injected a fixed
    # `raw_pos.price_history` into every EDW meant even "exactly in sync" had a
    # table the snapshot did not -- so it was reporting real table drift and the
    # case could never pass. (Exit code 1 was correct behaviour; the case was
    # wrong.)
    deal_all = ["deal_id", "is_active"]
    cases = [
        ("EDW has a column the snapshot lacks",
         {"raw_pos.combo_deals": ["deal_id"]},
         {"raw_pos.combo_deals": {"deal_id", "is_active"}}, 1),
        ("snapshot has a column the EDW lacks",
         {"raw_pos.combo_deals": ["deal_id", "is_active"]},
         {"raw_pos.combo_deals": {"deal_id"}}, 1),
        ("table only on the EDW",
         {},
         {"raw_pos.customers": {"customer_id"}}, 1),
        ("table only in the snapshot",
         {"raw_pos.customers": ["customer_id"]},
         {}, 1),
        ("exactly in sync",
         {"raw_pos.combo_deals": deal_all},
         {"raw_pos.combo_deals": set(deal_all)}, 0),
        # SCOPE. The guard compares the schemas models/sources.yml declares, not
        # every schema matching `raw%`: a slot that also hosts another domain's
        # landzone must not read as permanent drift (measured 2026-11-29, dev 106
        # carries raw_support/raw_chat/raw_voice/... beside the grocery schemas).
        # The first case is what would be RED under the old wholesale rule; the
        # second is the other direction -- a snapshot dumped from such a slot
        # would build another domain's tables into the grocery fixture, so it
        # must not be certified either.
        ("an undeclared schema on the EDW is out of scope, not drift",
         {"raw_pos.combo_deals": deal_all},
         {"raw_pos.combo_deals": set(deal_all),
          "raw_support.tickets": {"ticket_id"}}, 0),
        ("a snapshot holding an undeclared schema is rejected",
         {"raw_pos.combo_deals": deal_all, "raw_support.tickets": ["ticket_id"]},
         {"raw_pos.combo_deals": set(deal_all),
          "raw_support.tickets": {"ticket_id"}}, 1),
    ]
    for name, tables, live_map, want_rc in cases:
        snap_path = write_snapshot(tmp, tables)
        # The fake EDW is rendered with repr() of SETS, because that is
        # `fetch_live`'s contract: it builds `{table: set(columns)}`, and the
        # guard does set arithmetic on the result. Passing lists raised a
        # TypeError inside the guard that looked like a drift failure but was a
        # broken double -- worth pinning here, since a test that fabricates the
        # wrong shape proves nothing about the thing it is testing.
        # repr() rather than an f-string literal too: nesting a dict inside an
        # f-string's braces is a formatting error, and it bit the first run.
        live_repr = repr(live_map)
        script = f'''
import sys
import importlib.util
spec = importlib.util.spec_from_file_location("fresh", {str(GUARD)!r})
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
mod.fetch_live = lambda dsn: {live_repr}
sys.argv = ["check_raw_columns_fresh.py", "--pgurl", "x", "--snapshot", {str(snap_path)!r}]
raise SystemExit(mod.main())
'''
        r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
        check(name, r.returncode, want_rc)

    print("\nan unreachable EDW: skip by default, fail with --require")
    for flags, want_rc in [((), 0), (("--require",), 1)]:
        # argv is built as a LIST of real arguments: passing an empty string for
        # "no flags" made argparse exit 2 on an unrecognized argument, which is
        # a different failure from the one under test and looked like one.
        argv_repr = repr(["check_raw_columns_fresh.py", "--pgurl", "x",
                          "--snapshot", str(SNAPSHOT), *flags])
        script = f'''
import sys, importlib.util
spec = importlib.util.spec_from_file_location("fresh", {str(GUARD)!r})
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
def boom(dsn):
    raise RuntimeError("no route to host")
mod.fetch_live = boom
sys.argv = {argv_repr}
raise SystemExit(mod.main())
'''
        r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
        check(f"unreachable EDW with {' '.join(flags) or 'default flags'}",
              r.returncode, want_rc)

    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())