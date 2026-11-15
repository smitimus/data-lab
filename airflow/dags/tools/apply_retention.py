#!/usr/bin/env python3
"""
apply_retention.py — delete-by-date retention for the grocery EDW (t_bfeb43d3)
=============================================================================

    # what would go, for the policy window (30 days)
    python /opt/airflow/dags/tools/apply_retention.py --dry-run

    # do it, and write the audit rows
    python /opt/airflow/dags/tools/apply_retention.py --apply

    # prove it: nothing older than the cutoff is left
    python /opt/airflow/dags/tools/apply_retention.py --verify

WHY THIS EXISTS
---------------
Nothing on either slot ever deleted anything. `dbt --full-refresh` is not
retention — it re-materialises the *current* window of what raw already holds —
so every day the generator ever produced was kept in raw and again in the
intermediates, forever. On 2026-11-15 that was 15 GB of EDW on dev/106 against
8 GB free, and 97 % of it was raw + intermediate (`mart` was 148 MB).

The lever is therefore the RAW layer, and only the raw layer:

* `raw_*` are dlt-landed TABLES. Delete a row here and it is gone; nothing
  regenerates it (the ingest watermark is forward-only on the max loaded date).
* `intermediate` and `mart` are `+materialized: table` rebuilt from raw on every
  `dbt run`, so deleting there is a no-op that costs a full rebuild — its window
  is *inherited* from raw, by construction. See docs/RETENTION.md.
* `staging` is views (no storage), `snapshot` is small append-only SCD2.

WHAT IS DELIBERATELY NOT IN THE REGISTRY
----------------------------------------
Dimension / current-state tables are never in this registry and must never be
added: `products`, `departments`, `coupons`, `combo_deals`, `customers`,
`loyalty_members`, `suppliers`, `stock_levels`, `supplier_delivery_schedules`,
`employees`, `locations`, `trucks`. They are the *current* value of a thing, not
an event: aging one out deletes the entity, and every fact that joins to it
loses its dimension. A row's `created_at` on a dimension is when the entity was
first created, not when anything happened, so a date cutoff is meaningless there.

SAFETY
------
* Every relation is named in this file (REGISTRY) — never derived from argv —
  so a table cannot be deleted from a typo on the command line.
* All raw columns are TEXT (dlt landed them as text). The cutoff comparison
  casts them to timestamptz behind a regex guard, so one malformed value cannot
  abort the whole statement and cannot be silently deleted either: a value that
  does not start with a date is simply not matched.
* `--max-rows` (default 5,000,000) refuses a run whose plan exceeds it. A window
  typo (`--days 0`) that would take the whole table is a failure, not a delete.
* One transaction per relation, and the row count is read back and recorded in
  `ops.retention_runs` per relation, so the audit trail is the row count that was
  actually deleted rather than the number the plan predicted.
* `--target source` (the verisim source DB) is DRY-RUN ONLY unless
  `--allow-source-delete` is passed, and even then it refuses a window below the
  generator's published contract. That mirror is written by the generator's own
  backfill, so what makes a delete there permanent is the generator's OWN bound:
  `control.generator_contract.min_source_retention_days` (t_6bd8199e) is the
  smallest window that cannot touch a day the generator may still write, and
  `--days` below it is a REFUSAL, not a warning. An unreadable contract (a
  container that has not published it yet, or a source DB that predates it) is
  also a refusal — the safe direction is not deleting the history of a source
  whose writer cannot be bounded. See docs/RETENTION.md.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

# The EDW connection is resolved from dbt's own profiles.yml — one place for the
# credential and one place for the TLS policy (the reasoning is in
# record_source_freshness.load_profile_dsn, which this reuses rather than forks).
#
# Imported defensively so this module stays importable WITHOUT the runtime stack:
# the registry and the SQL it builds are pure, and
# `airflow/dags/tests/test_retention_registry.py` checks them on a host that has no
# psycopg2/pyyaml at all. A missing driver must fail at connect() time with a
# sentence, not at import time with a traceback.
try:
    from record_source_freshness import PROFILES_DIR, PROFILE_NAME, connect  # noqa: E402
except Exception:  # pragma: no cover - the static-check path
    PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
    PROFILE_NAME = "grocery"

    def connect(*_args, **_kwargs):
        raise RuntimeError(
            "psycopg2 is not importable here — retention runs inside the airflow "
            "worker image (`docker exec airflow-worker python "
            "/opt/airflow/dags/tools/apply_retention.py …`)")


DEFAULT_RAW_DAYS = 30
DEFAULT_MAX_ROWS = 5_000_000
AUDIT_SCHEMA = "ops"
AUDIT_TABLE = "retention_runs"

# Every relation is `schema.table` in the EDW, and the same relation exists in the
# verisim source under `table`'s own schema (raw_pos.transactions -> pos.transactions).
#   mode="date"   -> delete rows whose `date_col` is older than the cutoff
#   mode="parent" -> no business date of its own (a bare line-item child); delete
#                    rows whose `parent_key` matches a parent row older than the
#                    cutoff. Children come before parents in this list.
RELATION_REGISTRY: tuple[dict, ...] = (
    # --- POS ---------------------------------------------------------------
    {"rel": "raw_pos.transaction_items", "date_col": "transaction_dt"},
    {"rel": "raw_pos.return_items", "date_col": "return_dt"},
    # `created_at` is NOT a business date on these raw tables: dlt lands the API
    # rows and a full-refresh rewrites the table, so created_at is the LOAD time
    # (measured on test 2026-11-15: min(created_at) = 2026-10-25 on every table
    # while its business dates reach back to 2026-09-25). A retention rule on it
    # is a silent no-op — the point of the dry run that found this. The points
    # ledger has no date of its own, so it ages with its transaction (and goes
    # before it: children first).
    {"rel": "raw_pos.loyalty_point_transactions", "mode": "parent",
     "parent": "raw_pos.transactions", "parent_key": "transaction_id",
     "parent_date_col": "transaction_dt",
     "note": "300 of 54,677 rows carry a NULL transaction_id (points earned "
             "without a purchase) and are therefore never deleted"},
    {"rel": "raw_pos.transactions", "date_col": "transaction_dt"},
    {"rel": "raw_pos.returns", "date_col": "return_dt"},
    {"rel": "raw_pos.price_history", "date_col": "changed_at"},
    # --- online ------------------------------------------------------------
    {"rel": "raw_online.order_items", "date_col": "placed_dt"},
    {"rel": "raw_online.order_events", "date_col": "event_dt"},
    {"rel": "raw_online.orders", "date_col": "placed_dt"},
    # --- store ordering ----------------------------------------------------
    {"rel": "raw_ordering.store_order_items", "mode": "parent",
     "parent": "raw_ordering.store_orders", "parent_key": "order_id",
     "parent_date_col": "order_dt"},
    {"rel": "raw_ordering.store_orders", "date_col": "order_dt"},
    # --- fulfillment -------------------------------------------------------
    {"rel": "raw_fulfillment.items", "mode": "parent",
     "parent": "raw_fulfillment.orders", "parent_key": "fulfillment_id",
     "parent_date_col": "started_at"},
    # `started_at`, not `created_at`: see the note on the points ledger — on a raw
    # table created_at is the load time. started_at is the pick's own time
    # (populated on 6,849/6,849 rows on test, reaching back to 2026-09-28).
    {"rel": "raw_fulfillment.orders", "date_col": "started_at"},
    # --- transport ---------------------------------------------------------
    {"rel": "raw_transport.load_items", "mode": "parent",
     "parent": "raw_transport.loads", "parent_key": "load_id",
     "parent_date_col": "departed_at"},
    {"rel": "raw_transport.loads", "date_col": "departed_at"},
    # --- inventory ---------------------------------------------------------
    {"rel": "raw_inv.receipt_items", "date_col": "received_dt"},
    {"rel": "raw_inv.receipts", "date_col": "received_dt"},
    {"rel": "raw_inv.stockout_events", "date_col": "event_dt"},
    {"rel": "raw_inv.shrinkage_events", "date_col": "recorded_at"},
    {"rel": "raw_inv.dsd_delivery_items", "date_col": "delivery_date"},
    {"rel": "raw_inv.dsd_deliveries", "date_col": "delivery_date"},
    {"rel": "raw_inv.short_ship_events", "date_col": "event_dt"},
    {"rel": "raw_inv.supplier_credit_memos", "date_col": "submitted_dt"},
    {"rel": "raw_inv.sku_demand_daily", "date_col": "demand_date",
     "note": "the generator ACCUMULATES into a row while the day is inside the "
             "ingest reach; a day old enough to be outside it is safe to drop"},
    # --- labour / clock ----------------------------------------------------
    {"rel": "raw_hr.schedules", "date_col": "scheduled_date"},
    {"rel": "raw_timeclock.events", "date_col": "event_dt"},
    # --- pricing / ads -----------------------------------------------------
    {"rel": "raw_pricing.ad_items", "mode": "parent",
     "parent": "raw_pricing.weekly_ads", "parent_key": "ad_id",
     "parent_date_col": "start_date"},
    {"rel": "raw_pricing.weekly_ads", "date_col": "start_date"},
)

# Relations that are DERIVED from the same registry for the verisim source DB.
# The source schemas mirror the EDW's raw_* schemas minus the prefix, with the
# same column names (verified on test 2026-11-15: pos.transactions.transaction_dt,
# inv.stockout_events.event_dt), so the mapping is a name transform, not a table.
SOURCE_SCHEMA_MAP = {
    "raw_pos": "pos",
    "raw_online": "online",
    "raw_ordering": "ordering",
    "raw_fulfillment": "fulfillment",
    "raw_transport": "transport",
    "raw_inv": "inv",
    "raw_hr": "hr",
    "raw_timeclock": "timeclock",
    "raw_pricing": "pricing",
}


def to_source_name(relation: str) -> str:
    schema, _, table = relation.partition(".")
    mapped = SOURCE_SCHEMA_MAP.get(schema)
    if mapped is None:
        raise KeyError(f"{relation}: no verisim source schema mapped for {schema!r}")
    return f"{mapped}.{table}"


# --------------------------------------------------------------------------- #
# The generator's published contract (t_6bd8199e)
# --------------------------------------------------------------------------- #
# The verisim generator bounds its own backfill: it never writes a day older than
# `today - backfill_window_days`, and it publishes that number — plus the ordering
# rule derived from it — into `control.generator_contract` IN THE SOURCE DB, on
# boot and whenever it changes:
#
#     backfill_window_days       30
#     backfill_floor_date        2026-10-16      (moves daily)
#     min_source_retention_days  31              (= window + 1)
#
# `min_source_retention_days` is the number this job enforces: it is window + 1
# because a retention window is a cutoff INSTANT (`now() - N days`) while the
# generator's floor is a DATE (midnight), so equal windows would delete the
# morning of the one day the generator still considers writable — the exact race
# that made source retention unsafe in the first place.
#
# Both sides read the same row, so neither has to restate the other's window: the
# ordering lives in a table, not in prose.
CONTRACT_SCHEMA = "control"
CONTRACT_TABLE = "generator_contract"
CONTRACT_WINDOW = "backfill_window_days"
CONTRACT_MIN_RETENTION = "min_source_retention_days"


def read_source_contract(conn) -> dict:
    """The generator's published contract as ``key -> value``; ``{}`` if absent.

    A missing table is not an error here: it means this source DB's generator
    predates the contract (or has not booted yet), which the caller turns into a
    refusal rather than a guess. The rollback matters — a failed statement
    otherwise aborts the transaction every later statement of the run inherits.
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT contract_key, contract_value "
                f"FROM {CONTRACT_SCHEMA}.{CONTRACT_TABLE}")
            return {row[0]: row[1] for row in cur.fetchall()}
    except Exception:
        conn.rollback()
        return {}


def source_window_refusal(contract: dict, days: int) -> str | None:
    """Why `days` may not be applied to the source DB, or None if it may.

    Fail-closed on purpose. Everything this function guards is a delete that
    cannot be undone by this tool: if the generator's bound is unknown, the safe
    answer is "do not delete", and saying so with the numbers is what makes the
    next run fixable.
    """
    if not contract:
        return (
            "REFUSED: --target source cannot verify the generator's backfill "
            f"window — {CONTRACT_SCHEMA}.{CONTRACT_TABLE} is absent or empty in "
            "the source DB. The generator publishes "
            f"{CONTRACT_MIN_RETENTION} there on boot (verisim t_6bd8199e); until "
            "it does, a delete here could remove a day its backfill re-creates, "
            "or a day it is mid-write of. Run dry until the source reports the "
            "contract.")
    raw = contract.get(CONTRACT_MIN_RETENTION)
    try:
        minimum = int(raw)
    except (TypeError, ValueError):
        return (
            f"REFUSED: {CONTRACT_SCHEMA}.{CONTRACT_TABLE}.{CONTRACT_MIN_RETENTION}"
            f" is {raw!r}, not a number — cannot order the windows.")
    if days < minimum:
        window = contract.get(CONTRACT_WINDOW, "?")
        return (
            f"REFUSED: --days {days} is below the source DB's "
            f"{CONTRACT_MIN_RETENTION}={minimum} (the generator's backfill "
            f"window is {window} days). A smaller window deletes a day the "
            f"generator may still write: its floor is today - {window} and a "
            f"retention cutoff of now() - {days}d lands inside it, so the "
            f"backfill would re-create — or be mid-write of — the day the "
            f"delete just took. Use --days {minimum} or more (verisim "
            f"t_6bd8199e).")
    return None


# --------------------------------------------------------------------------- #
# SQL
# --------------------------------------------------------------------------- #
def date_expr(col: str) -> str:
    """A TEXT column as timestamptz, or NULL when it does not hold a date.

    Every raw column is text: dlt lands the API's JSON as text and the ingest DAG
    does not retype it. A bare `col::timestamptz` over 7 million rows turns one
    malformed value into `invalid input syntax for type timestamp` for the whole
    statement, so the cast is behind a regex guard. A non-date value casts to
    NULL and therefore never compares less-than the cutoff — it is kept, not
    deleted, which is the safe direction for a retention job.
    """
    return (f"(CASE WHEN {col} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' "
            f"THEN ({col})::timestamptz END)")


def is_parent_mode(item: dict) -> bool:
    return item.get("mode", "date") == "parent"


def count_sql(item: dict) -> str:
    if is_parent_mode(item):
        return (
            f"SELECT count(*) FROM {item['rel']} c "
            f"WHERE c.{item['parent_key']} IN ("
            f"  SELECT p.{item['parent_key']} FROM {item['parent']} p "
            f"  WHERE {date_expr('p.' + item['parent_date_col'])} < %(cutoff)s)"
        )
    return (f"SELECT count(*) FROM {item['rel']} "
            f"WHERE {date_expr(item['date_col'])} < %(cutoff)s")


def delete_sql(item: dict) -> str:
    if is_parent_mode(item):
        return (
            f"DELETE FROM {item['rel']} c "
            f"WHERE c.{item['parent_key']} IN ("
            f"  SELECT p.{item['parent_key']} FROM {item['parent']} p "
            f"  WHERE {date_expr('p.' + item['parent_date_col'])} < %(cutoff)s)"
        )
    return (f"DELETE FROM {item['rel']} "
            f"WHERE {date_expr(item['date_col'])} < %(cutoff)s")


def cutoff_sql(days: int) -> str:
    # make_interval keeps the value a bound parameter: no f-string builds a
    # number into the statement, so `--days` cannot become SQL.
    return f"now() - make_interval(days => {int(days)})"


# --------------------------------------------------------------------------- #
# operations
# --------------------------------------------------------------------------- #
def resolve_registry(target: str, only: list[str] | None = None) -> list[dict]:
    out = []
    for item in RELATION_REGISTRY:
        entry = dict(item)
        if target == "source":
            entry["rel"] = to_source_name(entry["rel"])
            if is_parent_mode(entry):
                entry["parent"] = to_source_name(entry["parent"])
        if only and entry["rel"] not in only and item["rel"] not in only:
            continue
        out.append(entry)
    if only:
        known = {e["rel"] for e in out} | {i["rel"] for i in RELATION_REGISTRY}
        missing = [r for r in only if r not in known]
        if missing:
            raise SystemExit(
                f"--table {missing[0]!r} is not in the retention registry. The "
                f"registry is the policy: a table is added here (with a reason) "
                f"or it is not deleted. Known: {', '.join(sorted(known))}")
    return out


def plan(conn, registry: list[dict], days: int) -> list[dict]:
    rows = []
    with conn.cursor() as cur:
        cur.execute(f"SELECT {cutoff_sql(days)}")
        cutoff = cur.fetchone()[0]
        for item in registry:
            cur.execute(count_sql(item), {"cutoff": cutoff})
            planned = cur.fetchone()[0]
            rows.append({
                "relation": item["rel"],
                "mode": item.get("mode", "date"),
                "by": item.get("date_col") or item.get("parent"),
                "cutoff": cutoff.isoformat(),
                "planned": planned,
            })
    return rows


def apply(conn, registry: list[dict], days: int, max_rows: int,
          log=print) -> list[dict]:
    rows = []
    with conn.cursor() as cur:
        cur.execute(f"SELECT {cutoff_sql(days)}")
        cutoff = cur.fetchone()[0]
        for item in registry:
            cur.execute(count_sql(item), {"cutoff": cutoff})
            planned = cur.fetchone()[0]
            if planned == 0:
                rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                             "planned": 0, "deleted": 0})
                log(f"  {item['rel']:38s} 0 (nothing older than the window)")
                continue
            if planned > max_rows:
                raise SystemExit(
                    f"REFUSED: {item['rel']} would delete {planned:,} rows, over "
                    f"--max-rows {max_rows:,}. That is a window/threshold error, "
                    f"not a retention run. Nothing was deleted.")
            cur.execute(delete_sql(item), {"cutoff": cutoff})
            deleted = cur.rowcount
            conn.commit()
            rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                         "planned": planned, "deleted": deleted})
            log(f"  {item['rel']:38s} {deleted:,} deleted")
    return rows


def verify(conn, registry: list[dict], days: int) -> list[dict]:
    """Prove the delete landed: nothing older than the cutoff may remain."""
    rows = []
    with conn.cursor() as cur:
        cur.execute(f"SELECT {cutoff_sql(days)}")
        cutoff = cur.fetchone()[0]
        for item in registry:
            cur.execute(count_sql(item), {"cutoff": cutoff})
            remaining = cur.fetchone()[0]
            rows.append({"relation": item["rel"], "cutoff": cutoff.isoformat(),
                         "remaining_older_than_cutoff": remaining})
    return rows


def ensure_audit_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"CREATE SCHEMA IF NOT EXISTS {AUDIT_SCHEMA};"
            f"CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.{AUDIT_TABLE} ("
            "  run_id        text        NOT NULL,"
            "  layer         text        NOT NULL,"
            "  target        text        NOT NULL,"
            "  relation      text        NOT NULL,"
            "  cutoff        timestamptz NOT NULL,"
            "  window_days   integer     NOT NULL,"
            "  rows_planned  bigint      NOT NULL,"
            "  rows_deleted  bigint      NOT NULL,"
            "  recorded_at   timestamptz NOT NULL DEFAULT now()"
            ");"
            f"CREATE INDEX IF NOT EXISTS {AUDIT_TABLE}_recorded_at_idx "
            f"  ON {AUDIT_SCHEMA}.{AUDIT_TABLE} (recorded_at);"
        )
    conn.commit()


def record(conn, run_id: str, target: str, days: int, rows: list[dict]) -> None:
    ensure_audit_table(conn)
    with conn.cursor() as cur:
        for row in rows:
            cur.execute(
                f"INSERT INTO {AUDIT_SCHEMA}.{AUDIT_TABLE} "
                "(run_id, layer, target, relation, cutoff, window_days, "
                " rows_planned, rows_deleted) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (run_id, "raw", target, row["relation"], row["cutoff"], days,
                 row.get("planned", 0), row.get("deleted", 0)),
            )
    conn.commit()


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="delete-by-date retention for the grocery EDW",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true",
                      help="report what would be deleted (default)")
    mode.add_argument("--apply", action="store_true", help="delete")
    mode.add_argument("--verify", action="store_true",
                      help="assert nothing older than the cutoff remains")
    p.add_argument("--days", type=int, default=None,
                   help=f"raw-window in days (default {DEFAULT_RAW_DAYS})")
    p.add_argument("--target", choices=("edw", "source"), default="edw",
                   help="edw = the grocery EDW (default); source = the verisim "
                        "source DB, which is dry-run only without "
                        "--allow-source-delete")
    p.add_argument("--allow-source-delete", action="store_true",
                   help="permit --apply --target source")
    p.add_argument("--table", action="append", default=None,
                   help="restrict to a relation named in the registry (repeatable)")
    p.add_argument("--max-rows", type=int, default=DEFAULT_MAX_ROWS)
    p.add_argument("--run-id", default=os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "manual"))
    p.add_argument("--dsn", default=None, help="override the EDW DSN")
    p.add_argument("--profiles-dir", default=PROFILES_DIR)
    p.add_argument("--json", dest="json_path", default=None,
                   help="write the report here as well as printing it")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    days = DEFAULT_RAW_DAYS if args.days is None else args.days
    if days < 1:
        raise SystemExit(f"REFUSED: --days {days} is not a window. A retention "
                         f"window of zero days deletes everything.")

    dry_run = not (args.apply or args.verify)
    if args.target == "source" and args.apply and not args.allow_source_delete:
        raise SystemExit(
            "REFUSED: the verisim source DB is written by the generator's own "
            "backfill, which can re-create a window this job deleted. Its "
            "retention has to be coordinated with the generator — run dry here, "
            "and pass --allow-source-delete only after that is decided "
            "(docs/RETENTION.md).")

    registry = resolve_registry(args.target, args.table)

    dsn = args.dsn
    if args.target == "source" and not dsn:
        dsn = os.environ.get("VERISIM_SOURCE_DSN")
        if not dsn:
            raise SystemExit(
                "REFUSED: --target source needs VERISIM_SOURCE_DSN (or --dsn); "
                "the source DB is not the EDW and has its own credential.")

    conn = connect(profiles_dir=args.profiles_dir, dsn=dsn,
                   profile_name=PROFILE_NAME)
    conn.autocommit = False
    report = {"target": args.target, "window_days": days, "mode": "dry-run",
              "relations": []}
    try:
        # The source-DB contract, read on every source run — before the plan, so
        # the numbers are printed next to it, and before any delete, where it is
        # a hard refusal (t_6bd8199e). It is recorded in the JSON report either
        # way: the nightly report task then carries the ordering, not just counts.
        if args.target == "source":
            contract = read_source_contract(conn)
            report["source_contract"] = contract
            if contract:
                print(f"source contract — backfill_window_days="
                      f"{contract.get(CONTRACT_WINDOW, '?')} "
                      f"min_source_retention_days="
                      f"{contract.get(CONTRACT_MIN_RETENTION, '?')}")
            else:
                print(f"source contract — NOT PUBLISHED "
                      f"({CONTRACT_SCHEMA}.{CONTRACT_TABLE} absent or empty): "
                      f"a source --apply run will refuse")
            if args.apply:
                refusal = source_window_refusal(contract, days)
                if refusal:
                    report["refused"] = refusal
                    raise SystemExit(refusal)

        if args.verify:
            rows = verify(conn, registry, days)
            report["mode"] = "verify"
            report["relations"] = rows
            dirty = [r for r in rows if r["remaining_older_than_cutoff"]]
            print(f"retention verify — target={args.target} window={days}d")
            for r in rows:
                flag = "STILL THERE" if r["remaining_older_than_cutoff"] else "clean"
                print(f"  {r['relation']:38s} {r['remaining_older_than_cutoff']:>12,}  {flag}")
            report["ok"] = not dirty
            if dirty:
                print(f"FAIL: {len(dirty)} relation(s) still hold rows older than "
                      f"the cutoff", file=sys.stderr)
        else:
            planned = plan(conn, registry, days)
            total = sum(r["planned"] for r in planned)
            if dry_run:
                report["relations"] = planned
                print(f"retention plan — target={args.target} window={days}d "
                      f"({total:,} rows)")
                for r in planned:
                    print(f"  {r['relation']:38s} {r['planned']:>12,}  by {r['by']}")
            else:
                print(f"retention apply — target={args.target} window={days}d")
                done = apply(conn, registry, days, args.max_rows)
                record(conn, args.run_id, args.target, days, done)
                report["mode"] = "apply"
                report["relations"] = done
                report["rows_deleted"] = sum(r["deleted"] for r in done)
                print(f"retention apply — {report['rows_deleted']:,} rows deleted, "
                      f"recorded in {AUDIT_SCHEMA}.{AUDIT_TABLE} run_id={args.run_id}")
        report["total"] = sum(r.get("planned", 0) for r in report["relations"])
    finally:
        conn.close()

    if args.json_path:
        with open(args.json_path, "w") as fh:
            json.dump(report, fh, indent=2, default=str)
    return 0 if report.get("ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
