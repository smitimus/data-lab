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
  * the CI workflow runs on GitHub-hosted runners, which have no landzone: the
    only live one is on a slot (built by that slot's ingest from the Verisim
    image it runs), so a CI step pointed at `host=localhost` can only ever fail
    to connect. The comparison therefore runs where the landzone is —
    `e2e-testing/full-cycle.sh` phase 8a-0, on every cycle (t_0d0162a3). It is
    deliberately NOT a CI step; see ci/README.md's row for the guard.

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
  ci/check_raw_columns_fresh.py --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery'

Exactly one transport is required. `--pgurl` opens a libpq connection (needs
psycopg2); `--psql-cmd` shell-outs to psql instead, which is what the SLOT-side
gate uses: `e2e-testing/full-cycle.sh` runs on the slot, has no psycopg2 and no
password for the role, and already reaches the EDW as
`docker exec -i postgres psql -U postgres -d grocery` in every other phase
(t_0d0162a3). Same query, same comparison, same exit codes — only the transport
differs, so a caller can never get a weaker verdict by choosing one over the
other.

Read-only: information_schema SELECTs only. Never writes to the EDW.

SCOPE: THE PROJECT'S OWN SCHEMAS, NOT "EVERYTHING THAT STARTS WITH raw_"
-------------------------------------------------------------------------
Both sides are scoped to the schemas declared in
`airflow/dbt/grocery/models/sources.yml` (via `ci/raw_schema_scope.py`), because
a slot can host another domain's landzone in the same database. Measured
2026-11-29: dev 106's `grocery` database carries the nine grocery schemas PLUS 31
tables / 431 columns in raw_chat, raw_support, raw_survey, raw_training and
raw_voice (the support stack's ingest and its postgres-FDW verification
artefacts), while test 107 carries only the grocery schemas. Comparing
wholesale therefore reports another project's tables as drift forever, and the
fixture this snapshot feeds is a GROCERY fixture — those tables would never be
built. The comparison is table-for-table within the declared schemas, so a new
table or column in a schema the project reads is still caught; a schema nobody
declares is named in a `note:` line rather than silently ignored.
`--all-schemas` restores the wholesale comparison, `--schemas a,b` overrides the
scope.

Offline default: with no reachable EDW it exits 0 and says it was skipped, so a
developer can run it anywhere. Pass --require to make an unreachable EDW a
failure instead — that is the form `e2e-testing/full-cycle.sh` uses, where
skipping would reintroduce exactly the silence this check exists to remove.
"""
from __future__ import annotations

import argparse
import importlib.util
import shlex
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from raw_schema_scope import declared_schemas, schema_of  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SNAPSHOT = REPO_ROOT / "ci" / "raw_columns.py"

SNAPSHOT_KEYS = ("SNAPSHOT_TABLE_COUNT", "SNAPSHOT_COLUMN_COUNT", "SNAPSHOT_DUMPED_ON")

# The one query both transports run. Kept as a module constant so the libpq and
# psql paths cannot drift into asking two slightly different questions — the
# comparison would then be transport-dependent, which is the class of defect
# this guard exists to remove.
LIVE_SQL = """
select table_schema, table_name, column_name
from information_schema.columns
where table_schema like 'raw%'
order by table_schema, table_name, ordinal_position
"""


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
            cur.execute(LIVE_SQL)
            live: dict[str, set[str]] = {}
            for schema, table, col in cur:
                live.setdefault(f"{schema}.{table}", set()).add(col)
            return live
    finally:
        conn.close()


def fetch_live_psql(psql_cmd: str) -> dict[str, set[str]]:
    """The same reading through psql, for a caller that has no libpq client.

    The e2e gate runs ON the slot, where the EDW is reachable only as
    `docker exec -i postgres psql` (no psycopg2 on the guest, no role password
    in the harness). Every failure mode is raised, not swallowed, so `--require`
    can turn it into the same exit 1 the libpq path produces — a transport must
    never be able to downgrade the verdict to a skip.
    """
    argv = shlex.split(psql_cmd)
    if not argv:
        raise RuntimeError("--psql-cmd is empty")
    try:
        proc = subprocess.run(
            argv + ["-tA", "-F|", "-v", "ON_ERROR_STOP=1"],
            input=LIVE_SQL, capture_output=True, text=True, timeout=120,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"{argv[0]}: {type(exc).__name__}: {exc}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip().splitlines()
        raise RuntimeError(
            f"psql exited {proc.returncode}"
            + (f": {detail[-1][:300]}" if detail else "")
        )
    live: dict[str, set[str]] = {}
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError(f"unparseable psql row: {line!r}")
        schema, table, col = parts
        live.setdefault(f"{schema}.{table}", set()).add(col)
    return live


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--pgurl",
                     help="libpq conninfo for the EDW (host=... dbname=grocery)")
    src.add_argument("--psql-cmd",
                     help="command that runs psql against the EDW, e.g. "
                          "'docker exec -i postgres psql -U postgres -d grocery' "
                          "(needs no psycopg2; what the slot-side e2e gate uses)")
    ap.add_argument("--snapshot", default=str(DEFAULT_SNAPSHOT))
    ap.add_argument("--require", action="store_true",
                    help="treat an unreachable EDW as a failure (use in a gate)")
    ap.add_argument("--schemas",
                    help="comma-separated schema list to compare "
                         "(default: the schemas declared in models/sources.yml)")
    ap.add_argument("--all-schemas", action="store_true",
                    help="compare every schema matching raw%% (the old wholesale behaviour)")
    args = ap.parse_args()

    if args.all_schemas:
        scope: list[str] | None = None
    elif args.schemas:
        scope = [s.strip() for s in args.schemas.split(",") if s.strip()]
    else:
        scope = declared_schemas()

    snap, meta = load_snapshot(Path(args.snapshot))
    snap_tables = sum(len(c) for c in snap.values())

    print(f"snapshot : {len(snap)} tables / {snap_tables} columns "
          f"(dumped {meta['SNAPSHOT_DUMPED_ON']})")
    if args.psql_cmd:
        print(f"read via : psql ({args.psql_cmd})")
    else:
        print("read via : libpq (--pgurl)")
    if scope is None:
        print("scope    : every schema matching raw%% (--all-schemas)")
    else:
        print(f"scope    : {len(scope)} schema(s) declared in models/sources.yml: "
              f"{', '.join(scope)}")

    # The emitted counters must agree with the dict they describe, or the
    # freshness reading is meaningless: a hand-edited counter would let a stale
    # snapshot pass by asserting a fresh number.
    if meta["SNAPSHOT_TABLE_COUNT"] != len(snap) or meta["SNAPSHOT_COLUMN_COUNT"] != snap_tables:
        print(f"FAIL: the snapshot's own counters disagree with its contents "
              f"(says {meta['SNAPSHOT_TABLE_COUNT']}/{meta['SNAPSHOT_COLUMN_COUNT']}, "
              f"holds {len(snap)}/{snap_tables})")
        return 1

    try:
        live = fetch_live_psql(args.psql_cmd) if args.psql_cmd else fetch_live(args.pgurl)
    except Exception as exc:                      # noqa: BLE001 - reported, not raised
        print(f"note: EDW unreachable ({type(exc).__name__}: {exc}) -- "
              "cannot compare. Re-dump with:")
        print("  python3 ci/dump_raw_columns.py <tsv> ci/raw_columns.py")
        return 1 if args.require else 0

    live_cols = sum(len(c) for c in live.values())
    print(f"live EDW : {len(live)} tables / {live_cols} columns")

    if scope is not None:
        outside: dict[str, int] = {}
        for t in live:
            s = schema_of(t)
            if s not in scope:
                outside[s] = outside.get(s, 0) + 1
        if outside:
            print("note     : " + f"{sum(outside.values())} table(s) on this EDW belong to "
                  "schema(s) this project declares no source for and are not compared: "
                  + ", ".join(f"{s} ({n})" for s, n in sorted(outside.items())))
        live = {t: c for t, c in live.items() if schema_of(t) in scope}
        live_cols = sum(len(c) for c in live.values())
        print(f"live EDW : {len(live)} tables / {live_cols} columns in scope")

    missing = {t: sorted(live[t] - snap.get(t, set()))
               for t in live if live[t] - snap.get(t, set())}
    extra = {t: sorted(snap.get(t, set()) - live.get(t, set()))
             for t in snap if snap.get(t, set()) - live.get(t, set())}
    new_tbl = sorted(set(live) - set(snap))
    gone_tbl = sorted(set(snap) - set(live))

    snap_outside: dict[str, int] = {}
    if scope is not None:
        for t in snap:
            s = schema_of(t)
            if s not in scope:
                snap_outside[s] = snap_outside.get(s, 0) + 1

    ok = True
    if snap_outside:
        ok = False
        print(f"\nFAIL: the snapshot holds {sum(snap_outside.values())} table(s) in schema(s) "
              "this project declares no source for -- a dump taken from a slot that hosts "
              "another domain's landzone would build those tables into the GROCERY fixture:")
        for s, n in sorted(snap_outside.items()):
            print(f"    {s}: {n} table(s)")
        print("  Re-dump with ci/dump_raw_columns.py, which drops out-of-scope schemas "
              "by default.")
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
        print("  (dump_raw_columns.py drops schemas this project declares no source for "
              "in models/sources.yml)")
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