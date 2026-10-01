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

DDL = """
drop schema if exists staging cascade;
drop schema if exists mart cascade;
drop schema if exists intermediate cascade;
drop schema if exists analytics cascade;
"""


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
        cur.execute(sql)

        # Report what actually landed: a fixture that generated 32 tables but
        # loaded 31 is a CI failure that would otherwise surface as a confusing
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
        if n != 32:
            print(f"FAIL: expected 32 raw tables, found {n}", file=sys.stderr)
            return 1
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())