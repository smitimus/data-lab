#!/usr/bin/env python3
"""
record_volume_history.py — how big is the EDW, and how much is the generator producing?
=======================================================================================

WHY THIS EXISTS
---------------
"How much data are we generating?" had no answer inside the platform. Producing the
numbers in `data-tests/AUDIT-2026-11-15.md` took a hand-written `information_schema`
sweep plus a manual read of `verisim.control.generation_stats`; nothing recorded
either over time, so growth was invisible until a disk filled. The audit found dev
at 15 GB with 86 % of its filesystem in use, and could only *estimate* the growth
rate from a 52-day window on a different slot — that is not a measurement, and it
cannot tell you when the next burst will arrive.

So this recorder writes three things, on one clock, every time it runs:

  `ops.edw_volume_history`        one row per (run, relation): exact `count(*)` and
                                  `pg_total_relation_size()` for every table and
                                  matview in the database.
  `ops.edw_database_size_history` one row per (run, database): `pg_database_size()`
                                  plus the cluster's `pg_wal` size and the relation
                                  total the sweep above measured.
  `ops.generator_volume_history`  the SOURCE's own tick ledger
                                  (`control.generation_stats`), copied in, so
                                  "what the generator produced" and "what the EDW
                                  kept" can be compared on one axis.

`ops.generator_volume_daily` is the day-grain series derived from the tick table (see
RETENTION AND THE TWO GENERATOR GRAINS), and `ops.edw_volume_daily` is a VIEW giving the
day-grain read of the relation history — the last snapshot of each day, because a
`sum(total_bytes)` over `ops.edw_volume_history` multiplies the database by the number of
runs in that day (see WHY THE DAY-GRAIN READ IS A VIEW).

WHY A SCRIPT AND NOT A dbt MODEL
--------------------------------
The same reason `record_source_freshness.py` is a script (read its docstring): a dbt
model can only be built by `dbt run`, and a history model that is only rebuilt when
some unrelated `dbt run --select marts` sweeps it up is a history that freezes the
moment nobody runs dbt. These tables are also *measurements of the database*, not
transformations of source data — a dbt model selecting `pg_total_relation_size()`
would additionally have to be materialised somewhere, growing the very thing it
measures. `ops.source_freshness_history` set this precedent (t_c033bbf2).

WHY EXACT `count(*)` AND NOT `pg_stat_user_tables.n_live_tup`
-------------------------------------------------------------
`n_live_tup` is a statistics-collector ESTIMATE. Measured on dev 2026-11-15, the two
disagree in the direction that matters: `raw_online.order_items` reported
`n_live_tup = 10,297,156` (last autoanalyzed 2026-10-25, three weeks stale) while
`count(*)` returned `10,296,292`. A row-count history built on the estimate records
the ANALYZE schedule, not the data. The whole sweep is also cheap enough to make
that argument moot: 95 relations / 40.4 M rows took **10.5 s** end to end on dev.

`pg_stat_user_tables` is also not a complete census — it only carries relations this
cluster has touched since the last statistics reset (95 rows there versus 136
relations in `information_schema`). The relation list comes from `pg_class` instead,
filtered to `relkind in ('r','m')` — regular tables and materialized views, the
things that occupy bytes. Views (`staging.*`) occupy none and are correctly absent.

A relation that cannot be counted is recorded as a row with `row_count IS NULL` and
`count_error` naming why, rather than dropped or defaulted to zero: a missing row
would silently shrink the total, and a zero would be a lie. The count runs under a
statement timeout because the ingest truncates and reloads whole raw tables inside
one transaction, so a `count(*)` can legitimately block behind a multi-minute load;
timing out is recorded, not fatal.

WHY THE GENERATOR LEDGER IS PULLED FROM THE SOURCE DB, NOT THE API
------------------------------------------------------------------
`control.generation_stats` is the generator's own append-only ledger: one row per
30 s tick while it is in `realtime` mode, one row per simulated hour when it is
backfilling. Its primary key (`stat_id`) is a monotone sequence, which makes an
incremental pull exact: `where stat_id > max(stat_id) in our copy`. The HTTP route
(`/{industry}/stats`) pages the same rows but gives no key to resume from, and it
would make a monitoring write depend on an API contract this repo does not own.
`grocery_ingest_api` already reads the source DB by Docker service name for
reconciliation (`verify_raw_vs_source`), so this is an established path, not a new
one. The connection is cleartext for the same documented, owned-by-verisim reason:
see the long note on `VERISIM_DB` in `grocery_ingest_api.py` (t_2cecee9b).

THE ONE NON-OBVIOUS THING: A SOURCE WINDOW CAN BE REGENERATED
-------------------------------------------------------------
`generation_stats` is not immutable. A forced backfill DELETEs the ledger rows for
the simulated window it is about to re-generate and rewrites them (verisim
`base/api/main.py` `_clear_date_range`, and the comment at t_ac80c514 there says
exactly why). Those rewritten rows carry NEW `stat_id`s, so an incremental pull sees
them — but the OLD rows for that window are still in our copy, and a naive append
would leave two ledgers describing one day, differing in counts, with nothing to say
which one matches the data on disk.

So the write is not an append: the pulled rows are used to identify the
`simulation_date`s they touch, and each touched day is REPLACED with the source's
current truth for that whole day (one extra query per pull, ~2,880 rows for a live
day). That is idempotent for the ordinary case (a day that only grew gets its full
day re-read and re-written, same values) and convergent for the regenerated case
(the stale generation disappears). It also means the table is correct without a
source-side `updated_at` to compare against, which `control.generation_stats` does
not have.

RETENTION AND THE TWO GENERATOR GRAINS
--------------------------------------
An unbounded history of the thing that measures growth becomes the thing that grows,
so all four tables are pruned on every run:

  `ops.edw_volume_history`         EDW_RETENTION_DAYS         (90) by `captured_at`
  `ops.edw_database_size_history`  EDW_RETENTION_DAYS         (90) by `captured_at`
  `ops.generator_volume_history`   GENERATOR_TICK_RETENTION_DAYS (90) by
                                   `simulation_date`, DAY-ALIGNED
  `ops.generator_volume_daily`     GENERATOR_DAILY_RETENTION_DAYS (400) by
                                   `simulation_date`

Why two generator grains: a tick-grain table is ~2,880 rows/day, and 90 days of it is
what makes per-tick questions answerable (the audit's headline — "September ran at
28.5 POS transactions a tick versus 1.1 today" — is a tick metric). The day-grain
rollup is one row per day, so 400 days of it costs ~50 KB and keeps the txns/day
series alive long after the detail behind it is gone. The tick prune is aligned to a
whole day on purpose: a partial day left behind would let the next rollup rebuild
that day from only its surviving ticks and quietly under-count it.

Both of those keep "volume produced" and "volume kept" comparable over the same
window without keeping every tick forever.

WHY THE DAY-GRAIN READ IS A VIEW (`ops.edw_volume_daily`)
---------------------------------------------------------
Because the obvious query is the wrong one. `ops.edw_volume_history` holds one row per
relation per RUN, so a day with 16 runs holds 16 snapshots of every relation and
`sum(total_bytes) group by captured_at::date` reports 16x the database — a figure that
grows with the DAG's cadence rather than with the data. This was not hypothetical: the
first day of this table on dev (4 script runs + 12 probe runs) summed to **59 GB** for a
15.9 GB database, and the card that asked for this table wrote its verify command that
way. The view takes the LAST snapshot of each day, which is the number a human means, so
the correct query is also the short one. The per-relation grain is still there for anyone
who wants it (`ops.edw_volume_daily` is one row per day, the table is one row per relation
per run).

RUN
---
As an Airflow task (this is how it is wired — see `grocery_ops_volume`):

    docker exec airflow-worker python /opt/airflow/dags/tools/record_volume_history.py \\
        --target edw --run-id manual-2026-11-15

    docker exec airflow-worker python /opt/airflow/dags/tools/record_volume_history.py \\
        --target generator --run-id manual-2026-11-15

`--target edw` touches only the EDW; `--target generator` touches only the source and
the two generator tables. They are separate tasks because a source outage must not
stop the EDW half from being recorded, and a broken EDW sweep must not cost the tick
pull its run.

WHY `run_id` IS PART OF THE KEY
-------------------------------
Airflow can retry a task, and a retry must repair a half-written snapshot rather than
append a second one. Keying the EDW tables on `(run_id, relation)` and upserting makes
a retry idempotent *and* self-healing: rows already written are corrected in place,
rows the first attempt never reached are inserted. `captured_at` is therefore the
retry's clock, not the first attempt's, which is what you want — the row describes the
measurement that is now in the table.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

import psycopg2
import psycopg2.extras
from psycopg2 import sql as pgsql

# The tools directory goes on sys.path before the sibling import below, so this module
# loads the same way however it is reached: as a script (`python tools/<this>.py`, which
# puts it there already), by path from the guard suite, or by an importer that guesses.
# Without it the one import below is a ModuleNotFoundError under a by-path load — which
# is exactly how the suite loads it, so the failure would look like a broken tool.
_TOOLS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

# EDW credentials + TLS policy live in ONE place for every tool that writes history:
# dbt's own profiles.yml, read by the freshness recorder (t_c033bbf2). Importing it
# rather than copying means a future move of the EDW, or a change to the sslmode /
# sslrootcert pair that t_2cecee9b made load-bearing, cannot reach one writer and miss
# the other. `python /opt/airflow/dags/tools/<script>.py` puts this directory first on
# sys.path, so the import works both as an Airflow task and standalone.
from record_source_freshness import connect as connect_edw

OPS_SCHEMA = os.environ.get("OPS_SCHEMA", "ops")

# The stack's business timezone (global.env `TZ=America/New_York`). It is the clock the
# generator's operators read, so it is the clock a "day" of generation is cut on: a tick
# at 23:55 local belongs to that local day, not to tomorrow in UTC. Only ticks within
# ~4 hours of midnight local are affected by this choice, but a chart that splits one
# local evening across two bars looks like a data defect and is not one.
BUSINESS_TZ = os.environ.get("DATA_LAB_BUSINESS_TZ", "America/New_York")

EDW_RETENTION_DAYS = int(os.environ.get("OPS_EDW_RETENTION_DAYS", "90"))
GENERATOR_TICK_RETENTION_DAYS = int(os.environ.get("OPS_GENERATOR_TICK_RETENTION_DAYS", "90"))
GENERATOR_DAILY_RETENTION_DAYS = int(os.environ.get("OPS_GENERATOR_DAILY_RETENTION_DAYS", "400"))

# A `count(*)` can wait behind the ingest's truncate+reload transaction. 120 s is far
# longer than the 10.5 s the whole sweep takes when nothing is locked, and short enough
# that a wedged relation is reported inside the task's own timeout instead of hanging it.
COUNT_STATEMENT_TIMEOUT_MS = int(os.environ.get("OPS_COUNT_TIMEOUT_MS", "120000"))

# The source's embedded Postgres, addressed by Docker service name over the shared
# network (never the host's IP — a stale IP makes a read land on another instance's
# dataset, t_05b48b69). Same values and same cleartext caveat as `grocery_ingest_api.py`;
# see the long note on its `VERISIM_DB` for why that residual is documented there rather
# than closed here.
VERISIM_DB = {
    "host": os.environ.get("VERISIM_DB_HOST", "verisim-grocery"),
    "port": int(os.environ.get("VERISIM_DB_PORT", "5432")),
    "dbname": os.environ.get("VERISIM_DB_NAME", "grocery"),
    "user": os.environ.get("VERISIM_DB_USER", "verisim"),
    "password": os.environ.get("VERISIM_DB_PASSWORD", "verisim"),
}

EDW_VOLUME_TABLE = "edw_volume_history"
EDW_DB_SIZE_TABLE = "edw_database_size_history"
GENERATOR_TICK_TABLE = "generator_volume_history"
GENERATOR_DAILY_TABLE = "generator_volume_daily"

# `relkind` 'r' = ordinary table, 'm' = materialized view. Sequences ('S') hold a few
# pages, indexes are counted inside `pg_total_relation_size()`, and views ('v') hold no
# storage at all — so this is the complete set of relations that occupy the database.
RELATION_SWEEP = """
    select n.nspname as schema_name,
           c.relname as table_name,
           pg_total_relation_size(c.oid) as total_bytes
      from pg_class c
      join pg_namespace n on n.oid = c.relnamespace
     where c.relkind in ('r', 'm')
       and n.nspname not in ('pg_catalog', 'information_schema')
       and n.nspname not like 'pg_toast%'
       and n.nspname not like 'pg_temp%'
     order by n.nspname, c.relname
"""

DDL = """
create schema if not exists {schema};

-- One row per (run, relation). `row_count` is exact `count(*)`, captured at
-- `captured_at`; NULL with `count_error` set means this relation could not be counted
-- at that instant (see the module docstring) — never a silent zero.
create table if not exists {schema}.{edw_volume} (
    run_id        text        not null,
    captured_at   timestamptz not null,
    schema_name   text        not null,
    table_name    text        not null,
    -- schema_name || '.' || table_name, denormalised: it is the grouping key of the
    -- "top relations by size" tile, and a concatenation inside a chart metric would be
    -- a second place for the naming rule to live.
    relation_name text        not null,
    row_count     bigint,
    count_error   text,
    total_bytes   bigint      not null,
    primary key (run_id, schema_name, table_name)
);

-- Time-range scans (every volume chart) and "one relation's history" (growth of
-- raw_online.order_items) are the two access shapes.
create index if not exists {edw_volume}_captured_at_idx
    on {schema}.{edw_volume} (captured_at);
create index if not exists {edw_volume}_relation_idx
    on {schema}.{edw_volume} (relation_name, captured_at desc);

-- One row per (run, database). `wal_bytes` is cluster-wide and therefore recorded on
-- every row rather than joined from somewhere: this stack writes one database's worth
-- of history, and a WAL figure with no transaction-time to attach it to is a number
-- nobody can compare against anything. `relation_bytes`/`relation_count` are the same
-- sweep's totals, so "the relations I measured" and "what the database says" stay
-- visibly reconcilable instead of trusting that they agree.
create table if not exists {schema}.{edw_db_size} (
    run_id          text        not null,
    captured_at     timestamptz not null,
    datname         text        not null,
    bytes           bigint      not null,
    wal_bytes       bigint,
    relation_bytes  bigint,
    relation_count  integer,
    primary key (run_id, datname)
);

create index if not exists {edw_db_size}_captured_at_idx
    on {schema}.{edw_db_size} (captured_at);

-- The day-grain read of the relation history: the LAST snapshot of each day, not a sum
-- over every snapshot in it.
--
-- WHY THIS EXISTS. `edw_volume_history` holds one row per relation PER RUN, so a day
-- with 16 runs holds 16 snapshots of every relation. `sum(total_bytes) group by
-- captured_at::date` is then 16x the database and grows with the DAG's cadence — a
-- number that is not wrong about the table, just not what anyone means by "how big is
-- the EDW". Making the correct aggregation a view means the obvious query is the right
-- one. (Measured while building this, on dev: the naive sum reported 59 GB for a 15.9 GB
-- database after 16 runs, and the card's own verify command was written that way.)
create or replace view {schema}.edw_volume_daily as
with last_run_of_day as (
    select distinct on (h.captured_at::date) h.run_id, h.captured_at
      from {schema}.{edw_volume} h
     order by h.captured_at::date, h.captured_at desc
)
select l.captured_at::date     as captured_date,
       l.run_id                as run_id,
       l.captured_at           as captured_at,
       sum(h.total_bytes)      as total_bytes,
       sum(h.row_count)        as row_count,
       count(*)                as relations,
       count(h.count_error)    as uncountable
  from last_run_of_day l
  join {schema}.{edw_volume} h on h.run_id = l.run_id
 group by 1, 2, 3;

-- The source generator's tick ledger, copied in. `simulation_date` is the day the tick
-- belongs to on the business clock (BUSINESS_TZ) and is the replace key: see "THE ONE
-- NON-OBVIOUS THING" in the module docstring.
create table if not exists {schema}.{gen_tick} (
    stat_id                    bigint      primary key,
    recorded_at                timestamptz not null,
    simulation_dt              timestamptz not null,
    simulation_date            date        not null,
    pos_transactions_generated integer     not null,
    orders_generated           integer     not null,
    timeclock_events_generated integer     not null,
    scenario_tag               text,
    wall_clock_ms              integer,
    captured_at                timestamptz not null,
    run_id                     text        not null
);

create index if not exists {gen_tick}_simulation_date_idx
    on {schema}.{gen_tick} (simulation_date);

-- Day grain, derived from the tick table while the ticks still exist. This is the
-- series a human charts and the one that outlives the 90-day tick detail.
create table if not exists {schema}.{gen_daily} (
    simulation_date  date        primary key,
    ticks            integer     not null,
    pos_transactions bigint      not null,
    orders           bigint      not null,
    timeclock_events bigint      not null,
    first_tick_at    timestamptz,
    last_tick_at     timestamptz,
    refreshed_at     timestamptz not null
);
"""


def ddl(schema=OPS_SCHEMA):
    return DDL.format(
        schema=schema,
        edw_volume=EDW_VOLUME_TABLE,
        edw_db_size=EDW_DB_SIZE_TABLE,
        gen_tick=GENERATOR_TICK_TABLE,
        gen_daily=GENERATOR_DAILY_TABLE,
    )


def ensure_tables(cur, schema=OPS_SCHEMA):
    """Create the schema and all four tables if absent. Idempotent.

    `create ... if not exists` rather than a migration step, for the reason
    `record_source_freshness.py` gives: a fresh slot (wipe + reseed) must get these
    tables on its first run with no manual action. The standing rule is that a fix
    lands in version-controlled process, not in a hand-run command.
    """
    cur.execute(ddl(schema))


# ---------------------------------------------------------------------------
# EDW side
# ---------------------------------------------------------------------------

def sweep_relations(cur):
    """Every table/matview in this database, with the bytes it occupies."""
    cur.execute(RELATION_SWEEP)
    return cur.fetchall()


def count_relation(cur, schema_name, table_name):
    """Exact row count for one relation. Returns (count, error).

    The statement timeout is set SESSION-wide by `sweep_relations`' caller, not with
    `set local` here: the sweep runs under autocommit, where `set local` is a no-op
    outside a transaction block (PostgreSQL warns and ignores it), so a `set local`
    guard would silently guard nothing. A relation that times out, is cancelled, or
    errors is REPORTED rather than raised: one pathological table must not cost the
    whole snapshot.
    """
    try:
        cur.execute(pgsql.SQL("select count(*) from {}.{}").format(
            pgsql.Identifier(schema_name), pgsql.Identifier(table_name)))
        return cur.fetchone()[0], None
    except Exception as exc:  # noqa: BLE001 — recorded, see the docstring
        # Under autocommit a failed statement leaves no broken transaction behind, so
        # the sweep carries on with the next relation; the message is all that is kept.
        return None, f"{type(exc).__name__}: {exc}".strip()[:500]


def capture_edw(conn, run_id, captured_at=None, schema=OPS_SCHEMA, log=print):
    """Record one run's relation sweep + database size. Returns a summary dict."""
    captured_at = captured_at or datetime.now(timezone.utc)
    rows = []

    old_autocommit = conn.autocommit
    # Autocommit for the sweep: each `count(*)` sees its own snapshot, and one relation's
    # failure cannot abort the others. The consequence, stated because it is a property
    # of the measurement: the counts are per-relation instants inside one capture, not a
    # single database-wide snapshot. A row landing between two relations is counted once
    # either way; a row MOVING between them (an ingest copying then truncating) can be
    # counted in both. `captured_at` names the window, which is all a growth series needs.
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            ensure_tables(cur, schema)
            # SESSION-wide, because autocommit below makes `set local` inert (see
            # count_relation). Reset before the writes so an insert is never judged
            # against a timeout meant for a scan.
            cur.execute("set statement_timeout = %s", (COUNT_STATEMENT_TIMEOUT_MS,))
            relations = sweep_relations(cur)
            relation_bytes = sum(rel[2] or 0 for rel in relations)
            for schema_name, table_name, total_bytes in relations:
                count, error = count_relation(cur, schema_name, table_name)
                rows.append({
                    "run_id": run_id,
                    "captured_at": captured_at,
                    "schema_name": schema_name,
                    "table_name": table_name,
                    "relation_name": f"{schema_name}.{table_name}",
                    "row_count": count,
                    "count_error": error,
                    "total_bytes": total_bytes or 0,
                })
            if not rows:
                raise RuntimeError(
                    "relation sweep returned no relations — the stats history would be "
                    "empty, which is the silent failure this table exists to prevent")

            # The writes must not inherit the scan's timeout: a legitimate upsert of a
            # few hundred rows should never be judged against a bound meant to bound a
            # blocked `count(*)`.
            cur.execute("set statement_timeout = 0")
            cur.execute("select current_database(), pg_database_size(current_database()), "
                        "(select coalesce(sum(size), 0) from pg_ls_waldir())")
            datname, db_bytes, wal_bytes = cur.fetchone()

            psycopg2.extras.execute_values(cur, f"""
                insert into {schema}.{EDW_VOLUME_TABLE}
                    (run_id, captured_at, schema_name, table_name, relation_name,
                     row_count, count_error, total_bytes)
                values %s
                on conflict (run_id, schema_name, table_name) do update set
                    captured_at   = excluded.captured_at,
                    relation_name = excluded.relation_name,
                    row_count     = excluded.row_count,
                    count_error   = excluded.count_error,
                    total_bytes   = excluded.total_bytes
            """, [tuple(r[k] for k in (
                "run_id", "captured_at", "schema_name", "table_name", "relation_name",
                "row_count", "count_error", "total_bytes")) for r in rows])

            cur.execute(f"""
                insert into {schema}.{EDW_DB_SIZE_TABLE}
                    (run_id, captured_at, datname, bytes, wal_bytes,
                     relation_bytes, relation_count)
                values (%s, %s, %s, %s, %s, %s, %s)
                on conflict (run_id, datname) do update set
                    captured_at    = excluded.captured_at,
                    bytes          = excluded.bytes,
                    wal_bytes      = excluded.wal_bytes,
                    relation_bytes = excluded.relation_bytes,
                    relation_count = excluded.relation_count
            """, (run_id, captured_at, datname, db_bytes, wal_bytes,
                  relation_bytes, len(rows)))

            pruned = prune_edw(cur, schema)
    finally:
        conn.autocommit = old_autocommit

    uncountable = [r["relation_name"] for r in rows if r["row_count"] is None]
    total_rows = sum(r["row_count"] or 0 for r in rows)
    if uncountable:
        # Loud, but not fatal: the row says which relation and why, and the rest of the
        # sweep is real. A page for "one table was locked" would teach people to ignore
        # the DAG.
        log(f"WARNING: {len(uncountable)} relation(s) could not be counted at "
            f"{captured_at.isoformat()}: {', '.join(uncountable)}")
    return {
        "target": "edw",
        "run_id": run_id,
        "captured_at": captured_at.isoformat(),
        "relations": len(rows),
        "uncountable": uncountable,
        "rows_total": total_rows,
        "database_bytes": db_bytes,
        "wal_bytes": wal_bytes,
        "relation_bytes": relation_bytes,
        "relation_share": round(relation_bytes / db_bytes, 6) if db_bytes else None,
        "pruned": pruned,
        "schema": schema,
    }


def prune_edw(cur, schema=OPS_SCHEMA):
    """Drop history older than the retention window. Returns rows deleted per table."""
    cut = datetime.now(timezone.utc) - timedelta(days=EDW_RETENTION_DAYS)
    deleted = {}
    for table in (EDW_VOLUME_TABLE, EDW_DB_SIZE_TABLE):
        cur.execute(f"delete from {schema}.{table} where captured_at < %s", (cut,))
        deleted[table] = cur.rowcount
    return deleted


# ---------------------------------------------------------------------------
# Generator side
# ---------------------------------------------------------------------------

_TZ_CACHE: list = []


def _business_tz():
    """The zone the generator's "day" is cut on. Raises rather than falling back.

    A silent fallback to UTC would move the day boundary by four hours and split one
    local evening across two bars — a chart defect with no error anywhere. The image
    ships tzdata (Airflow needs it), so a missing zone is a real misconfiguration and
    the task should say so.
    """
    if not _TZ_CACHE:
        from zoneinfo import ZoneInfo
        _TZ_CACHE.append(ZoneInfo(BUSINESS_TZ))
    return _TZ_CACHE[0]


TICK_SELECT = """
    select stat_id,
           recorded_at,
           simulation_dt,
           (simulation_dt at time zone %s)::date as simulation_date,
           coalesce(pos_transactions_generated, 0),
           coalesce(orders_generated, 0),
           coalesce(timeclock_events_generated, 0),
           scenario_tag,
           wall_clock_ms
      from control.generation_stats
"""


def connect_source(**overrides):
    """Open the source (verisim) connection. Raises with a named host on failure."""
    params = dict(VERISIM_DB)
    params.update({k: v for k, v in overrides.items() if v is not None})
    return psycopg2.connect(**params)


def pull_ticks(src_cur, watermark):
    """Ticks newer than `watermark` (0 means everything). Returns a list of dicts."""
    src_cur.execute(TICK_SELECT + " where stat_id > %s order by stat_id",
                    (BUSINESS_TZ, watermark))
    return [_tick_row(r) for r in src_cur.fetchall()]


def pull_days(src_cur, days):
    """The source's CURRENT truth for the given simulation days (the replace set).

    Filtered through a subquery over the same `TICK_SELECT`, so the business-timezone
    placeholder appears exactly once even though the day is both computed and filtered
    on. (Writing the filter beside the expression meant the tz had to be passed twice and
    the third placeholder silently had no parameter — an IndexError one call in.)
    """
    if not days:
        return []
    src_cur.execute("select * from (" + TICK_SELECT + ") t "
                    "where t.simulation_date = any(%s) order by t.stat_id",
                    (BUSINESS_TZ, sorted(days)))
    return [_tick_row(r) for r in src_cur.fetchall()]


def _tick_row(row):
    return {
        "stat_id": row[0],
        "recorded_at": row[1],
        "simulation_dt": row[2],
        "simulation_date": row[3],
        "pos_transactions_generated": row[4],
        "orders_generated": row[5],
        "timeclock_events_generated": row[6],
        "scenario_tag": row[7],
        "wall_clock_ms": row[8],
    }


def tick_watermark(cur, schema=OPS_SCHEMA):
    """The highest `stat_id` already copied in, or 0 on an empty table."""
    cur.execute(f"select coalesce(max(stat_id), 0) from {schema}.{GENERATOR_TICK_TABLE}")
    return cur.fetchone()[0]


def source_max_stat_id(src_cur):
    """The source's newest `stat_id`, or 0 when the ledger is empty."""
    src_cur.execute("select coalesce(max(stat_id), 0) from control.generation_stats")
    return src_cur.fetchone()[0]


def reset_tick_table(cur, schema=OPS_SCHEMA):
    """Forget the copied tick ledger after the source's sequence restarted.

    `stat_id` is the pull watermark, so a source reset to a fresh data directory (whose
    sequence restarts below ours) would otherwise make every later pull a no-op: the
    table would look healthy and frozen, which is the worst possible failure for a
    growth metric. The day-grain rollup is deliberately KEPT — it is this platform's
    own record of what was produced, and it still describes the window it measured even
    though the ledger behind it no longer exists.
    """
    cur.execute(f"delete from {schema}.{GENERATOR_TICK_TABLE}")
    return cur.rowcount


def replace_days(cur, rows, run_id, captured_at, schema=OPS_SCHEMA):
    """Replace every touched simulation day with the rows given. Returns (days, inserted).

    The caller passes the source's full truth for those days, not a delta — that is what
    makes a regenerated window converge instead of duplicating (module docstring).
    """
    if not rows:
        return 0, 0
    days = sorted({r["simulation_date"] for r in rows})
    cur.execute(f"delete from {schema}.{GENERATOR_TICK_TABLE} "
                f"where simulation_date = any(%s)", (days,))
    values = [(r["stat_id"], r["recorded_at"], r["simulation_dt"], r["simulation_date"],
               r["pos_transactions_generated"], r["orders_generated"],
               r["timeclock_events_generated"], r["scenario_tag"], r["wall_clock_ms"],
               captured_at, run_id) for r in rows]
    psycopg2.extras.execute_values(cur, f"""
        insert into {schema}.{GENERATOR_TICK_TABLE}
            (stat_id, recorded_at, simulation_dt, simulation_date,
             pos_transactions_generated, orders_generated, timeclock_events_generated,
             scenario_tag, wall_clock_ms, captured_at, run_id)
        values %s
        on conflict (stat_id) do update set
            recorded_at                = excluded.recorded_at,
            simulation_dt              = excluded.simulation_dt,
            simulation_date            = excluded.simulation_date,
            pos_transactions_generated = excluded.pos_transactions_generated,
            orders_generated           = excluded.orders_generated,
            timeclock_events_generated = excluded.timeclock_events_generated,
            scenario_tag               = excluded.scenario_tag,
            wall_clock_ms              = excluded.wall_clock_ms,
            captured_at                = excluded.captured_at,
            run_id                     = excluded.run_id
    """, values)
    return len(days), len(rows)


def refresh_daily(cur, days, schema=OPS_SCHEMA):
    """Rebuild the day-grain rollup for the given days from the tick table."""
    if not days:
        return 0
    cur.execute(f"""
        insert into {schema}.{GENERATOR_DAILY_TABLE}
            (simulation_date, ticks, pos_transactions, orders, timeclock_events,
             first_tick_at, last_tick_at, refreshed_at)
        select simulation_date,
               count(*)::integer,
               coalesce(sum(pos_transactions_generated), 0),
               coalesce(sum(orders_generated), 0),
               coalesce(sum(timeclock_events_generated), 0),
               min(recorded_at),
               max(recorded_at),
               now()
          from {schema}.{GENERATOR_TICK_TABLE}
         where simulation_date = any(%s)
         group by simulation_date
        on conflict (simulation_date) do update set
            ticks            = excluded.ticks,
            pos_transactions = excluded.pos_transactions,
            orders           = excluded.orders,
            timeclock_events = excluded.timeclock_events,
            first_tick_at    = excluded.first_tick_at,
            last_tick_at     = excluded.last_tick_at,
            refreshed_at     = excluded.refreshed_at
    """, (sorted(days),))
    return cur.rowcount


def prune_generator(cur, schema=OPS_SCHEMA):
    """Day-aligned prune of the tick detail; flat age prune of the daily rollup."""
    today = datetime.now(_business_tz()).date()
    tick_cut = today - timedelta(days=GENERATOR_TICK_RETENTION_DAYS)
    daily_cut = today - timedelta(days=GENERATOR_DAILY_RETENTION_DAYS)
    cur.execute(f"delete from {schema}.{GENERATOR_TICK_TABLE} where simulation_date < %s",
                (tick_cut,))
    tick_deleted = cur.rowcount
    cur.execute(f"delete from {schema}.{GENERATOR_DAILY_TABLE} where simulation_date < %s",
                (daily_cut,))
    return {GENERATOR_TICK_TABLE: tick_deleted, GENERATOR_DAILY_TABLE: cur.rowcount}


def capture_generator(edw_conn, run_id, captured_at=None, schema=OPS_SCHEMA,
                      src_conn=None, log=print):
    """Copy the source's tick ledger in, rebuild touched days, prune. Summary dict."""
    captured_at = captured_at or datetime.now(timezone.utc)
    own_source = src_conn is None
    src_conn = src_conn or connect_source()
    edw_conn.autocommit = False
    try:
        with src_conn.cursor() as src_cur:
            with edw_conn.cursor() as cur:
                ensure_tables(cur, schema)
                watermark = tick_watermark(cur, schema)
            edw_conn.commit()

            source_max = source_max_stat_id(src_cur)
            reset = bool(watermark) and source_max < watermark
            if reset:
                log(f"WARNING: the source's generation_stats sequence restarted "
                    f"(source max stat_id {source_max} < ours {watermark}) — the copied "
                    f"tick ledger no longer describes this source and is being replaced. "
                    f"The day-grain rollup is kept.")
                with edw_conn.cursor() as cur:
                    dropped = reset_tick_table(cur, schema)
                edw_conn.commit()
                log(f"  dropped {dropped} copied tick(s); re-pulling the source's ledger")
                watermark = 0

            new_ticks = pull_ticks(src_cur, watermark)
            days = sorted({r["simulation_date"] for r in new_ticks})
            # The full-day re-read is what makes a regenerated window converge. On the
            # ordinary path it costs one query per pull and returns the day already
            # stored, so the write is idempotent rather than merely additive.
            truth = pull_days(src_cur, days) if days else []
    finally:
        if own_source:
            src_conn.close()

    with edw_conn:
        with edw_conn.cursor() as cur:
            replaced_days, written = replace_days(cur, truth, run_id, captured_at, schema)
            rolled_up = refresh_daily(cur, days, schema)
            pruned = prune_generator(cur, schema)
            cur.execute(f"select count(*), count(distinct simulation_date), "
                        f"coalesce(sum(pos_transactions_generated), 0) "
                        f"from {schema}.{GENERATOR_TICK_TABLE}")
            ticks_total, days_total, pos_total = cur.fetchone()

    summary = {
        "target": "generator",
        "run_id": run_id,
        "captured_at": captured_at.isoformat(),
        "source_max_stat_id": source_max,
        "watermark": watermark,
        "source_reset": reset,
        "new_ticks": len(new_ticks),
        "touched_days": [d.isoformat() for d in days],
        "replaced_days": replaced_days,
        "ticks_written": written,
        "rollup_days_refreshed": rolled_up,
        "pruned": pruned,
        "ticks_stored": ticks_total,
        "days_stored": days_total,
        "pos_transactions_stored": pos_total,
        "schema": schema,
    }
    if not new_ticks:
        # Not an error: the generator may legitimately have produced nothing since the
        # last pull (it is paused, or its tick interval is longer than ours). The
        # summary says which, so a quiet ledger is distinguishable from a broken one.
        summary["reason"] = f"no ticks newer than stat_id {watermark}"
    return summary


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def run(target, run_id, schema=OPS_SCHEMA, log=print, edw_conn=None, src_conn=None,
        captured_at=None):
    """Record one target ('edw' or 'generator'). Returns the summary dict."""
    own_edw = edw_conn is None
    edw_conn = edw_conn or connect_edw()
    try:
        if target == "edw":
            return capture_edw(edw_conn, run_id, captured_at=captured_at,
                               schema=schema, log=log)
        if target == "generator":
            return capture_generator(edw_conn, run_id, captured_at=captured_at,
                                     schema=schema, src_conn=src_conn, log=log)
        raise ValueError(f"unknown target {target!r} (expected 'edw' or 'generator')")
    finally:
        if own_edw:
            edw_conn.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--target", required=True, choices=("edw", "generator"),
                    help="'edw' = this database's sizes; 'generator' = the source ledger")
    ap.add_argument("--run-id", default=os.environ.get("AIRFLOW_CTX_DAGRUN_ID", ""),
                    help="the Airflow run id (default: AIRFLOW_CTX_DAGRUN_ID)")
    ap.add_argument("--schema", default=OPS_SCHEMA, help=f"history schema (default: {OPS_SCHEMA})")
    args = ap.parse_args(argv)

    if not args.run_id:
        print("ERROR: --run-id is required (the run id is part of the history key, so a "
              "retry can repair its own snapshot instead of appending a second one)",
              file=sys.stderr)
        return 2

    started = time.time()
    summary = run(args.target, args.run_id, schema=args.schema)
    summary["elapsed_s"] = round(time.time() - started, 2)
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
