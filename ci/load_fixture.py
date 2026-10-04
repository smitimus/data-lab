#!/usr/bin/env python3
"""Load a generated raw fixture into the CI database.

Separate from the generator because the load is the only part that needs a live
connection, and it must work identically on a GitHub runner (where the postgres
service container is on a docker network and there is no psql client) and
inside the airflow-worker container on a slot (where there is no service
container but psycopg2 is installed). psycopg2 is the common denominator.

Exits non-zero on the first error: ON_ERROR_STOP semantics, because a fixture
that half-loads and lets `dbt build` produce a confusing failure is worse than
a load that stops loudly.
"""

from __future__ import annotations

import os
import sys

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from raw_columns import RAW_COLUMNS  # noqa: E402  (needs the sys.path above)

DDL = """
drop schema if exists staging cascade;
drop schema if exists mart cascade;
drop schema if exists intermediate cascade;
drop schema if exists analytics cascade;
-- The raw schemas go too. The fixture is built from ci/raw_columns.py, and that
-- file CHANGES when the source's shape changes, so a table created by a previous
-- run keeps the old column set: the generator emits `create table if not exists`,
-- which is a no-op against a table that is already there, and the load then fails
-- on `column "product_id" ... does not exist` for a column that is plainly in the
-- CREATE statement above the failing insert. On a fresh database this never
-- happens, which is exactly why it survives CI -- the throwaway DB is new every
-- run, so the stale-table path is only ever taken by someone re-running the
-- harness against an existing one (measured here, 2026-10-04).
--
-- Scoped to the schemas the fixture owns, and the CI target is the throwaway
-- database by construction (see dbt-build-ci.sh), so this cannot touch a slot's
-- EDW.
"""


def drop_raw_schemas(cur, schemas: list[str]) -> None:
    for s in schemas:
        cur.execute(f'drop schema if exists "{s}" cascade')


def connect():
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=int(os.environ.get("PGPORT", "5432")),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ.get("PGPASSWORD", "postgres"),
        dbname=os.environ.get("PGDATABASE", "grocery_ci"),
        connect_timeout=10,
    )


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: load_fixture.py <fixture.sql>", file=sys.stderr)
        return 2
    sql = open(sys.argv[1]).read()

    conn = connect()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(DDL)
        # Only the schemas the snapshot declares, derived from it rather than
        # globbed: `raw%` would also catch a half-created schema from an
        # interrupted run, and dropping something the fixture does not own is
        # not this script's call.
        raw_schemas = sorted({q.split(".", 1)[0] for q in RAW_COLUMNS})
        drop_raw_schemas(cur, raw_schemas)
        cur.execute(sql)

        # Report what actually landed: a fixture that generated 35 tables but
        # loaded 34 is a CI failure that would otherwise surface as a confusing
        # dbt "relation does not exist".
        cur.execute(
            """
            select schemaname, count(*)
            from pg_stat_user_tables
            where schemaname like 'raw%'
            group by 1 order by 1
            """
        )
        rows = cur.fetchall()
        print(f"loaded {len(sql) / 1e6:.1f} MB into {os.environ.get('PGDATABASE')}")
        for schema, n in rows:
            print(f"  {schema}: {n} tables")

    # pg_stat_user_tables.n_live_tup is an estimate; count the real thing for
    # the tables whose size the row-count floors actually depend on.
    with conn.cursor() as cur:
        for schema, table in (
            ("raw_pos", "transactions"),
            ("raw_pos", "transaction_items"),
            ("raw_pos", "products"),
            ("raw_hr", "employees"),
            ("raw_hr", "locations"),
        ):
            cur.execute(f"select count(*) from {schema}.{table}")
            print(f"  {schema}.{table}: {cur.fetchone()[0]:,} rows")
        cur.execute(
            """
            select count(*) from information_schema.tables
            where table_schema like 'raw%'
            """
        )
        n = cur.fetchone()[0]
        # Against the SNAPSHOT's count, not a literal. The 32 this used to
        # hardcode was correct on 2026-10-01 and wrong from the next source
        # change onward; because it compared the fixture against itself, it
        # never noticed the snapshot had drifted from the live EDW -- it just
        # sat there asserting a number nobody re-derived, until the drift made
        # `dbt build` fail for a reason that had nothing to do with this check.
        expected = len(RAW_COLUMNS)
        if n != expected:
            print(f"FAIL: expected {expected} raw tables (ci/raw_columns.py), "
                  f"found {n}", file=sys.stderr)
            return 1
        cols = sum(len(c) for c in RAW_COLUMNS.values())
        print(f"  raw landzone: {n} tables / {cols} columns (matches the snapshot)")
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())