#!/usr/bin/env python3
"""
prune_metadata_versions.py — bounded retention for Airflow's version tables
===========================================================================
WHY
---
Airflow 3.3.0's `serialized_dag` is versioned (`serialized_dag.dag_version_id`
is unique, `dag_version` is unique on `(dag_id, version_number)`), and
`SerializedDagModel.write_dag` writes a new version whenever the serialized
content changes. It skips the write when `dag_hash` is unchanged, so a DAG whose
definition is stable costs one row — but the tables have NO retention of their
own, and a DAG whose serialized content moves (a timestamp in its description, a
generated doc table, a lot of deploys) accumulates one row per change forever.
Measured on dev/106 before the DAG-side fix (t_7d7292c1): 635 rows for
`grocery_dbt` and 1,122 for `grocery_ingest_api` in `serialized_dag`, 17 MB, and
`airflow dags list` printing every one of them.

This tool is the second half of that fix: the DAG-side change stops NEW churn,
and this bounds what a long-running metadata DB keeps.

WHAT IT DELETES — Airflow's rules, not ours
-------------------------------------------
The delete is delegated to Airflow's own cleaner:

    airflow db clean -t dag_version --clean-before-timestamp <cutoff> -y ...
        --batch-size 500 --skip-archive --error-on-cleanup-failure

`dag_version` is in `airflow db clean`'s table list, and its configuration
(`airflow/utils/db_cleanup.py`) already encodes the three rules a safe prune
needs — deleting `dag_version` cascades `serialized_dag` and `dag_code`, so none
of this is repeated here as hand-written SQL against a live metadata DB:

  1. `keep_last=True, keep_last_group_by=["dag_id"]` — the newest version of
     every DAG is never touched (it is the one a parse reuses).
  2. `skip_if_referenced=[("task_instance", "dag_version_id")]` — a version a
     task instance still points at cannot be deleted (`task_instance`'s FK is
     ON DELETE RESTRICT). This is why a version that RAN survives: it is run
     history, not parse noise, and it becomes eligible only after its task
     instances age out of whatever run history the slot keeps.
  3. `--clean-before-timestamp` — nothing inside the retention window is
     considered.

`--skip-archive` because the archive table would itself grow without bound, and
the rows this job exists to remove are duplicate serializations of definitions
that never ran; the versions that DID run are protected by rule 2.

This module does not delete anything itself. It reports the plan (the same three
rules, in Python), runs Airflow's cleaner, and then re-plans: a row still
eligible afterwards is a disagreement between the two implementations and exits
non-zero rather than passing quietly.

RUN
---
    # inside a worker (needs the metadata DB + the airflow CLI)
    docker exec airflow-worker python /opt/airflow/dags/tools/prune_metadata_versions.py
    docker exec airflow-worker python /opt/airflow/dags/tools/prune_metadata_versions.py --apply

Dry run is the DEFAULT — `--apply` is the only way to delete.

Scheduled runs go through `airflow_metadata_maintenance`, and that is the path
with the trap: Airflow 3 rewrites `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` to
`airflow-db-not-allowed:///` in every task subprocess
(`airflow/sdk/execution_time/supervisor.py:block_orm_access`), so a bare
`BashOperator` running this file fails with "cannot reach the Airflow metadata
DB" while the `docker exec` above succeeds — the exact split that made the DAG
look like a tool bug (t_77e29cbc). The DAG re-exports the DSN from
`AIRFLOW_METADATA_DSN` (carried by `airflow/compose.yaml`) before starting this
tool; the message below names that when it detects the blocked scheme.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

# 14 days: long enough that a debugging session can still read the version that
# produced last week's runs, short enough that a re-churning DAG cannot rebuild a
# 17 MB table between cleanups. Changing this is a code change on purpose — a
# metadata DB retention window is a pipeline property, not a per-slot variable.
DEFAULT_RETENTION_DAYS = 14

# What `airflow db clean` is told to work on. `serialized_dag` is NOT in the
# cleaner's table list and must not be deleted directly: it is a child of
# `dag_version` (ON DELETE CASCADE), so the versions are the unit of retention.
CLEAN_TABLES = "dag_version"
BATCH_SIZE = 500


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def cutoff_for(retention_days: int, now: datetime) -> datetime:
    """The oldest timestamp this run leaves alone. Timezone-aware, always."""
    if retention_days < 1:
        raise ValueError(f"retention days must be >= 1, got {retention_days}")
    return now - timedelta(days=retention_days)


def _aware(value: datetime) -> datetime:
    """A datetime that can be compared with a cutoff.

    The metadata DB stores `timestamptz`; psycopg returns them aware. A SQLite or
    naive value is treated as UTC rather than silently comparing apples to
    oranges, which is how a prune deletes the wrong rows.
    """
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def plan(rows, cutoff: datetime) -> list[str]:
    """Ids eligible for deletion, given the three rules above.

    `rows` are mappings with `id`, `dag_id`, `version_number`, `created_at` and
    `ti_pinned`. Sorted output so a report is reproducible.

    A version is deletable only when it is (a) not the newest for its dag_id,
    (b) referenced by no task instance, and (c) older than the cutoff. Rule (a)
    alone would delete run history; rule (c) alone would leave the duplicate
    parses of the last 14 days — the exact rows this job exists for.
    """
    newest: dict[str, int] = {}
    for row in rows:
        number = row["version_number"]
        if row["dag_id"] not in newest or number > newest[row["dag_id"]]:
            newest[row["dag_id"]] = number

    eligible: list[str] = []
    for row in rows:
        if row["ti_pinned"]:
            continue
        if row["version_number"] == newest[row["dag_id"]]:
            continue
        if _aware(row["created_at"]) >= cutoff:
            continue
        eligible.append(str(row["id"]))
    return sorted(eligible)


def summarise(rows, cutoff: datetime) -> dict:
    """Per-dag_id counts, for the run log and for an operator asking why."""
    eligible = set(plan(rows, cutoff))
    per_dag: dict[str, dict[str, int]] = {}
    for row in rows:
        entry = per_dag.setdefault(str(row["dag_id"]),
                                   {"versions": 0, "pinned": 0, "eligible": 0})
        entry["versions"] += 1
        entry["pinned"] += 1 if row["ti_pinned"] else 0
        entry["eligible"] += 1 if str(row["id"]) in eligible else 0
    return {
        "versions": len(rows),
        "pinned": sum(1 for r in rows if r["ti_pinned"]),
        "eligible": len(eligible),
        "per_dag": dict(sorted(per_dag.items())),
    }


def fetch_rows(engine) -> list[dict]:
    """The plan input: every version, its dag, its number, and whether it is pinned.

    One query, no ORM. `EXISTS` rather than a join so a version referenced by
    many task instances is still one row.
    """
    from sqlalchemy import text

    sql = text(
        """
        select dv.id::text        as id,
               dv.dag_id          as dag_id,
               dv.version_number  as version_number,
               dv.created_at      as created_at,
               exists (select 1 from task_instance ti
                        where ti.dag_version_id = dv.id) as ti_pinned
          from dag_version dv
         order by dv.dag_id, dv.version_number
        """
    )
    with engine.connect() as conn:
        return [dict(row._mapping) for row in conn.execute(sql)]


def clean_command(cutoff: datetime) -> list[str]:
    """The `airflow db clean` invocation this job is willing to run.

    Exposed as a function so the test can assert the flags instead of grepping
    the module for strings: `--skip-archive` (do not grow an archive table),
    `--error-on-cleanup-failure` (a failed delete must not read as success) and
    the table list (versions only — `serialized_dag` is a cascade child).
    """
    return [
        "airflow", "db", "clean",
        "-t", CLEAN_TABLES,
        "--clean-before-timestamp", cutoff.isoformat(),
        "--batch-size", str(BATCH_SIZE),
        "--skip-archive",
        "--error-on-cleanup-failure",
        "-y",
        "-v",
    ]


def report(label: str, rows, cutoff: datetime) -> dict:
    summary = summarise(rows, cutoff)
    print(f"\n{label}: {summary['versions']} dag_version rows, "
          f"{summary['pinned']} referenced by a task instance, "
          f"{summary['eligible']} eligible for deletion "
          f"(cutoff {cutoff.isoformat()})")
    print(f"  {'dag_id':<28} {'versions':>8} {'pinned':>7} {'eligible':>8}")
    for dag_id, counts in summary["per_dag"].items():
        print(f"  {dag_id:<28} {counts['versions']:>8} {counts['pinned']:>7} "
              f"{counts['eligible']:>8}")
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Bounded retention for Airflow's dag_version table "
                    "(and the serialized_dag rows that cascade from it).")
    ap.add_argument("--retention-days", type=int, default=DEFAULT_RETENTION_DAYS,
                    help=f"keep versions newer than N days (default "
                         f"{DEFAULT_RETENTION_DAYS})")
    ap.add_argument("--apply", action="store_true",
                    help="actually delete; without it this is a dry run")
    args = ap.parse_args(argv)

    try:
        cutoff = cutoff_for(args.retention_days, utcnow())
    except ValueError as exc:
        print(f"REFUSING: {exc}")
        return 2

    try:
        from airflow.settings import engine
    except Exception as exc:  # noqa: BLE001 - a tool, not the pipeline
        print(f"UNAVAILABLE: cannot reach the Airflow metadata DB ({exc})")
        if "airflow-db-not-allowed" in os.environ.get(
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", ""):
            print("  That is Airflow 3's task supervisor, not a missing "
                  "connection string: it rewrites "
                  "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN to "
                  "`airflow-db-not-allowed:///` in every task subprocess, so the "
                  "metastore is unreachable from DAG code by design. Run this "
                  "here with `docker exec airflow-worker python …`, or let "
                  "`airflow_metadata_maintenance` run it — that DAG re-exports "
                  "the DSN from AIRFLOW_METADATA_DSN first.")
        return 2

    rows = fetch_rows(engine)
    if not rows:
        print("No dag_version rows — nothing to do.")
        return 0

    summary = report("BEFORE", rows, cutoff)
    if not args.apply:
        note = "" if summary["eligible"] else " (nothing is eligible)"
        print(f"\nDRY RUN — nothing deleted{note}. Re-run with --apply to prune.")
        return 0
    if not summary["eligible"]:
        print("\nNothing eligible: every version is the newest for its DAG, "
              "referenced by a task instance, or inside the retention window.")
        return 0

    command = clean_command(cutoff)
    print("\nRunning: " + " ".join(command))
    result = subprocess.run(command, capture_output=True, text=True)
    print(result.stdout.strip() or "(no output)")
    if result.returncode != 0:
        print(f"FAILED: `airflow db clean` exited {result.returncode}")
        if result.stderr.strip():
            print(result.stderr.strip()[-2000:])
        return 1

    after_rows = fetch_rows(engine)
    after = report("AFTER", after_rows, cutoff)
    if after["eligible"]:
        print(f"\nDISAGREEMENT: {after['eligible']} row(s) are still eligible "
              "after `airflow db clean` reported success. The two implementations "
              "of the retention rule have diverged — investigate before the next "
              "scheduled run.")
        return 1
    print(f"\nPruned {summary['versions'] - after['versions']} dag_version "
          f"row(s); {after['versions']} remain "
          f"({after['pinned']} of them pinned by task instances).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
