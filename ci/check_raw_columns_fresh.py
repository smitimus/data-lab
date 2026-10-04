#!/usr/bin/env python3
"""Fail when ci/raw_columns.py no longer matches the live raw landzone.

WHY THIS EXISTS
---------------
ci/raw_columns.py is a hand-dumped snapshot of a schema that is decided at RUN
TIME. `grocery_ingest_api._ensure_table` creates each raw table from the first
page the running Verisim image serves, and ALTERs in a new column when the image
starts serving one (grocery_ingest_api.py ~L1869). So the live landzone changes
without any commit, and the snapshot only changes when a human remembers to
re-dump it.

That is how the snapshot went 51 columns and 3 whole tables behind (measured
CT107, 2026-10-04) while ci/dbt-build-ci.sh sat on main unable to build the
project's own staging layer: `stg_pos_combo_deals` and `stg_pos_price_history`
both read columns the fixture did not have. A gate that cannot compile the
project is worse than no gate, because it reads as green.

Nothing that runs in CI can notice, for two reasons that have to be fixed
together:

  * the snapshot is compared against ITSELF (the fixture is built from it, then
    the load asserts the fixture's table count against the same number) — a
    self-consistent snapshot stays self-consistent forever, however far it
    drifts from reality;
  * the CI workflow runs on GitHub, and the mirror-push that feeds it needs
    explicit approval, so the gate that would have caught a source change is
    not on the path a source change takes.

This check is the missing half: it compares the committed snapshot against the
EDW and refuses to certify it when they disagree. It cannot make the snapshot
keep itself current — nothing can, short of dumping the EDW on every commit —
but it converts a silent drift into a named one, with the offending columns
printed.

WHAT IT CHECKS
--------------
Both directions, because each is a defect on its own:

  * snapshot MISSING a column the EDW has — the fixture cannot build the
    staging model that reads it. This is the case that broke the build.
  * snapshot HAS a column the EDW lacks — the fixture would build a table the
    real one does not have, which HIDES a genuine source regression: the model
    compiles in CI against a column the source stopped serving.
  * table present on one side only — schema drift.

USAGE
-----
  ci/check_raw_columns_fresh.py --pgurl <conninfo> [--snapshot ci/raw_columns.py]

Read-only: information_schema SELECTs only. Never writes to the EDW.

Offline default: with no reachable EDW it exits 0 and says it was skipped, so a
developer can run it anywhere. Pass --require to make an unreachable EDW a
failure instead — that is the form for CI, where skipping would reintroduce
exactly the silence this check exists to remove.
"""
from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SNAPSHOT = REPO_ROOT / "ci" / "raw_columns.py"

SNAPSHOT_KEYS = ("SNAPSHOT_TABLE_COUNT", "SNAPSHOT_COLUMN_COUNT", "SNAPSHOT_DUMPED_ON")


def load_snapshot(path: Path) -> tuple[dict[str, set[str]], dict[str, int]]:
    spec = importlib.util.spec_from_file_location("raw_columns_snapshot", path)
    if spec is None or spec.loader is None:
        raise SystemExit(f"cannot import {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    cols = {k: set(v) for k, v in mod.RAW_COLUMNS.items()}
    meta = {}
    for key in SNAPSHOT_KEYS:
        if not hasattr(mod, key):
            raise SystemExit(
                f"{path} has no {key}.\n"
                "That means it was hand-edited or predates the generator's "
                "counters. Re-dump it: python3 ci/dump_raw_columns.py <tsv> "
                "ci/raw_columns.py"
            )
        meta[key] = getattr(mod, key)
    return cols, meta


def fetch_live(dsn: str) -> dict[str, set[str]]:
    import psycopg2

    conn = psycopg2.connect(dsn, connect_timeout=10)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                select table_schema, table_name, column_name
                from information_schema.columns
                where table_schema like 'raw%'
                order by table_schema, table_name, ordinal_position
                """
            )
            live: dict[str, set[str]] = {}
            for schema, table, col in cur:
                live.setdefault(f"{schema}.{table}", set()).add(col)
            return live
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pgurl", required=True,
                    help="libpq conninfo for the EDW (host=... dbname=grocery)")
    ap.add_argument("--snapshot", default=str(DEFAULT_SNAPSHOT))
    ap.add_argument("--require", action="store_true",
                    help="treat an unreachable EDW as a failure (use in CI)")
    args = ap.parse_args()

    snap, meta = load_snapshot(Path(args.snapshot))
    snap_tables = sum(len(c) for c in snap.values())

    print(f"snapshot : {len(snap)} tables / {snap_tables} columns "
          f"(dumped {meta['SNAPSHOT_DUMPED_ON']})")
    # The emitted counters must agree with the dict they describe, or the
    # freshness reading is meaningless: a hand-edited counter would let a stale
    # snapshot pass by asserting a fresh number.
    if meta["SNAPSHOT_TABLE_COUNT"] != len(snap) or meta["SNAPSHOT_COLUMN_COUNT"] != snap_tables:
        print(f"FAIL: the snapshot's own counters disagree with its contents "
              f"(says {meta['SNAPSHOT_TABLE_COUNT']}/{meta['SNAPSHOT_COLUMN_COUNT']}, "
              f"holds {len(snap)}/{snap_tables})")
        return 1

    try:
        live = fetch_live(args.pgurl)
    except Exception as exc:                      # noqa: BLE001 - reported, not raised
        print(f"note: EDW unreachable ({type(exc).__name__}: {exc}) -- "
              "cannot compare. Re-dump with:")
        print("  python3 ci/dump_raw_columns.py <tsv> ci/raw_columns.py")
        return 1 if args.require else 0

    live_cols = sum(len(c) for c in live.values())
    print(f"live EDW : {len(live)} tables / {live_cols} columns")

    missing = {t: sorted(live[t] - snap.get(t, set()))
               for t in live if live[t] - snap.get(t, set())}
    extra = {t: sorted(snap.get(t, set()) - live.get(t, set()))
             for t in snap if snap.get(t, set()) - live.get(t, set())}
    new_tbl = sorted(set(live) - set(snap))
    gone_tbl = sorted(set(snap) - set(live))

    ok = True
    if missing:
        ok = False
        print(f"\nFAIL: {sum(len(v) for v in missing.values())} column(s) the EDW has "
              f"that the snapshot does not -- a staging model reading one of "
              f"these cannot build:")
        for t, cols in sorted(missing.items()):
            print(f"    {t}: {', '.join(cols)}")
        print("\n  Re-dump:  psql <edw> -tA -F'|' -c \"select table_schema, "
              "table_name, ordinal_position, column_name, data_type, "
              "is_nullable, coalesce(column_default,'') from "
              "information_schema.columns where table_schema like 'raw%' order "
              "by 1,2,3\" > raw_ddl.tsv")
        print("             python3 ci/dump_raw_columns.py raw_ddl.tsv ci/raw_columns.py")
    if extra:
        ok = False
        print(f"\nFAIL: {sum(len(v) for v in extra.values())} column(s) the snapshot has "
              f"that the EDW does not -- the fixture would invent a column the "
              f"source does not serve, hiding a regression:")
        for t, cols in sorted(extra.items()):
            print(f"    {t}: {', '.join(cols)}")
    if new_tbl or gone_tbl:
        ok = False
        print(f"\nFAIL: table drift -- only on the EDW: {new_tbl or 'none'}; "
              f"only in the snapshot: {gone_tbl or 'none'}")

    if ok:
        print("\nOK: the snapshot matches the live raw landzone exactly.")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())