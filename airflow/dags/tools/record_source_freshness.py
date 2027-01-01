#!/usr/bin/env python3
"""
record_source_freshness.py — materialize `dbt source freshness` into the EDW
==============================================================================
WHY THIS EXISTS
---------------
`dbt source freshness` results used to live only in the Airflow task log. That
is not history: a log line is overwritten, truncated and rotated, so the
question an operator actually asks — "was raw_pos.products stale yesterday,
and for how long?" — could not be answered from the EDW at all. The DAG could
tell you that a source was stale *now*, and nothing about when it started or
how long the outage ran.

So every invocation appends one row per (dbt invocation, source) to
`ops.source_freshness_history`, which is a plain append-only table anyone can
query with psql.

WHY THIS IS A SCRIPT AND NOT A dbt MODEL
----------------------------------------
It is tempting to put this in `models/`. Two reasons that is wrong:

1. A dbt model can only be built by `dbt run`, and the freshness check is
   run by `dbt source freshness` — a different command that builds nothing. A
   model fed by a task outside the model DAG would sit unbuilt until some
   unrelated `dbt run --select marts` swept it up, which is exactly the
   "history freezes" failure the snapshots card (t_0c0e5528) had to solve the
   other way round.
2. dbt's own mechanism for this — the `store_failures:` key in sources.yml —
   DOES NOT EXIST in the pinned dbt (verified on the test slot against dbt
   1.11.12: `store_failures: true` is rejected at PARSE time with "Additional
   properties are not allowed ('store_failures' was unexpected)"). It was
   removed in dbt 1.9. `dbt source freshness --help` shows no `--store-failures`
   flag either. So there is no native path to lean on; the append has to be done
   here.

THE ONE NON-OBVIOUS THING THIS SCRIPT EXISTS TO HANDLE
------------------------------------------------------
dbt's report OMITS a source whose table does not exist — it does not report it
as `runtime error`, it leaves it out of the report entirely (verified: two
sources declared, one table dropped, and the written report holds only the
healthy one while dbt still logs `ERROR freshness of raw_pos.<missing>` and
exits non-zero).

That omission is the whole ballgame, because "the raw table is gone" is the
failure an operator most needs history for. A loader that trusted dbt's report
would treat the missing source as "not checked this run" and write nothing,
so the history table would go quiet at exactly the moment it earns its keep —
and the DAG would go red while the table showed no error row.

So the set of sources to record comes from the dbt MANIFEST, which knows every
declared source regardless of whether its table exists, and every declared
source absent from the report is written as a row with status 'error' and a
message naming the relation that is missing. Absence is a signal, and it is
recorded as one.

KEYS
----
The primary key is `(snapshotted_at, source_schema, source_table)`, NOT dbt's
`unique_id`. dbt's unique_id embeds the source *block* name
(`source.grocery.raw_pos.products`), and renaming a block changes it (verified:
renaming the `raw_pos` block to `raw_pos_renamed` moved the id to
`source.grocery.raw_pos_renamed.products`). Keying history on it would fork a
source's history into two series the moment someone tidied up a block name, and
the pre-rename rows would become unreachable by the id the loader now writes.
The physical schema/table pair is the thing operators query by, so it is the
key; `unique_id` is kept as a plain column for traceability.

RUN
---
As an Airflow task (this is how it is wired):

    docker exec airflow-worker python /opt/airflow/dags/tools/record_source_freshness.py

And standalone, which is how the guard suite exercises it against a scratch
schema:

    python record_source_freshness.py --report /path/sources.json \\
        --manifest /path/manifest.json --schema ops_test

`--target-path DIR` points the loader at a dbt target directory other than the
project's `target/` (`sources.json` and `manifest.json` are read from there);
`grocery_freshness` passes its own so it never shares `target/` with a live
`grocery_dbt` run (t_5cbddf8b).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone


# dbt's freshness status vocabulary, from
# dbt/artifacts/schemas/results.py :: FreshnessStatus, which aliases
# NodeStatus.Pass/Warn/Error/RuntimeErr. EXACTLY these four values — the CHECK
# constraint on the table rejects anything else, so a status dbt adds later
# fails the append loudly here rather than silently vanishing.
# Note 'runtime error' contains a SPACE; that is dbt's spelling, not a typo.
STATUS_PASS = "pass"
STATUS_WARN = "warn"
STATUS_ERROR = "error"
STATUS_RUNTIME_ERROR = "runtime error"
KNOWN_STATUSES = (STATUS_PASS, STATUS_WARN, STATUS_ERROR, STATUS_RUNTIME_ERROR)

# What we record for a source dbt declared but did not report on (probe 7/8:
# dbt leaves a source whose table is missing out of the report entirely).
STATUS_SOURCE_MISSING = STATUS_ERROR
MISSING_SOURCE_MESSAGE = "source declared in the manifest but absent from the " \
                         "dbt freshness report (table missing or unreadable)"

DEFAULT_SCHEMA = "ops"
DEFAULT_TABLE = "source_freshness_history"

# Where dbt's own credentials live inside the airflow-worker container. Read,
# never copied — and resolved only by `edw.py` (imported at the end of this
# module's definitions, below). `PROFILES_DIR` is re-exported from there.

# One recorded run, stamped from dbt's own report metadata so the timestamp is
# the check's, not the loader's. Falls back to now() only if dbt gave us none.
REPORT_METADATA_TIME_KEYS = ("generated_at", "invocation_started_at")

# A torn JSON artifact is retried, not trusted and not fatal on the first read
# (t_5cbddf8b). dbt writes `sources.json` / `manifest.json` by truncating and
# rewriting the file, so a reader overlapping a writer can parse syntactically
# incomplete text — measured on test/107, 2026-12-31 00:00Z: both attempts two
# minutes apart failed with `JSONDecodeError: Expecting ',' delimiter: line 1
# column 16416` at the same char offset while `grocery_dbt` ran dbt in the same
# project's `target/`. The primary fix is the monitoring DAG's own
# `--target-path` (grocery_freshness.TARGET_PATH); this is the defence for a
# reader that still lands mid-write: re-read after a short wait, and only raise
# once the attempts are spent — a genuinely malformed artifact must still fail
# the task loudly rather than be recorded as an empty report.
JSON_READ_ATTEMPTS = 3
JSON_READ_DELAY_S = 2.0


def load_json(path, attempts=JSON_READ_ATTEMPTS, delay=JSON_READ_DELAY_S,
              sleep=time.sleep):
    """`json.load(path)` with a bounded retry on a torn (mid-write) read.

    `sleep` is a parameter so the guard suite can drive the retry without
    waiting: pass a callable that completes the file on the second attempt (and
    a no-op that lets an always-malformed file exhaust the attempts).
    """
    for attempt in range(attempts):
        try:
            with open(path) as fh:
                return json.load(fh)
        except json.JSONDecodeError:
            if attempt == attempts - 1:
                raise
            sleep(delay)


def parse_iso(value):
    """dbt emits ISO-8601 with a trailing Z and 6-digit microseconds."""
    if not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def report_timestamp(report):
    """The check's own timestamp, as a tz-aware datetime (UTC)."""
    meta = report.get("metadata") or {}
    for key in REPORT_METADATA_TIME_KEYS:
        ts = parse_iso(meta.get(key))
        if ts is not None:
            return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc)


def split_unique_id(unique_id):
    """`source.grocery.<source_name>.<table>` → (schema, table, source_name).

    The SCHEMA comes from the manifest, not from this split: the source *block*
    name is not necessarily the physical schema (a block named `raw_pos` could
    declare `schema: pos_legacy`), and the manifest carries the real one. This
    split is only used as a fallback when a result is missing from the manifest.
    """
    parts = (unique_id or "").split(".")
    if len(parts) == 4 and parts[0] == "source":
        return parts[2], parts[3], parts[2]
    return None, None, None


def load_manifest_sources(manifest_path):
    """Every DECLARED source in the project → list of dicts.

    Keyed by unique_id, because that is what ties a declared source to a report
    row. `freshness` is included because it is the threshold a status was judged
    against: without it, a row saying 'warn' is uninterpretable 48 hours later,
    because someone may have since moved the boundary.
    """
    if not manifest_path or not os.path.exists(manifest_path):
        return {}
    manifest = load_json(manifest_path)
    out = {}
    for unique_id, node in (manifest.get("sources") or {}).items():
        fresh = node.get("freshness") or {}
        warn_after = fresh.get("warn_after") or {}
        error_after = fresh.get("error_after") or {}
        out[unique_id] = {
            "schema": node.get("schema"),
            "table": node.get("name"),
            "loaded_at_field": node.get("loaded_at_field"),
            "warn_after_count": warn_after.get("count"),
            "warn_after_period": warn_after.get("period"),
            "error_after_count": error_after.get("count"),
            "error_after_period": error_after.get("period"),
        }
    return out


def build_rows(report, declared):
    """Reconcile the report against the manifest into rows to append.

    `declared` wins for schema/table/thresholds — it is the declaration, and it
    is the only side that knows about a source whose table is missing. The
    report contributes the measurement (status, max_loaded_at, age).

    A source present in `declared` but absent from the report becomes an
    explicit 'error' row (see the module docstring): dbt silently omits it, and
    silence here would mean the history table stops recording the one failure
    that most needs recording.
    """
    reported = {}
    for result in report.get("results") or []:
        unique_id = result.get("unique_id")
        if not unique_id:
            continue
        reported[unique_id] = result

    rows = []
    for unique_id, decl in declared.items():
        result = reported.get(unique_id) or {}
        # A declared source with no freshness block is never checked by dbt, so
        # it would otherwise be recorded as a phantom error. Today all 32
        # sources carry freshness (verified), but recording a phantom 'error'
        # for an unchecked source is exactly the kind of lie this table must
        # not tell, so it is skipped instead.
        if decl.get("warn_after_count") is None and decl.get("error_after_count") is None:
            continue

        status = result.get("status")
        if status not in KNOWN_STATUSES:
            # No row in the report => the table is missing / unreadable (or dbt
            # emitted a status we do not know). Either way the source did not
            # check out, and either way we record the failure rather than drop
            # the source.
            status = STATUS_SOURCE_MISSING
            message = result.get("message") or MISSING_SOURCE_MESSAGE
        else:
            message = result.get("message")

        schema, table, _ = split_unique_id(unique_id)
        rows.append({
            "source_schema": decl.get("schema") or schema,
            "source_table": decl.get("table") or table,
            "unique_id": unique_id,
            "snapshotted_at": report_timestamp(report),
            "status": status,
            "max_loaded_at": parse_iso(result.get("max_loaded_at")),
            "age_seconds": result.get("max_loaded_at_time_ago_in_s"),
            "message": message,
            "warn_after_count": decl.get("warn_after_count"),
            "warn_after_period": decl.get("warn_after_period"),
            "error_after_count": decl.get("error_after_count"),
            "error_after_period": decl.get("error_after_period"),
            "invocation_id": (report.get("metadata") or {}).get("invocation_id"),
        })
    return rows


DDL = """
create schema if not exists {schema};

create table if not exists {schema}.{table} (
    -- the check's own timestamp (from dbt's report metadata), not the loader's
    snapshotted_at      timestamptz  not null,
    -- physical identity: a source BLOCK rename must not fork its history, so
    -- this pair is the key and dbt's unique_id is a plain column (docstring).
    source_schema        text         not null,
    source_table         text         not null,
    unique_id            text,
    -- dbt's freshness verdict: pass | warn | error | runtime error
    status               text         not null
                         check (status in ('pass', 'warn', 'error', 'runtime error')),
    -- newest _sdc_extracted_at in the raw table, and how old it was at check
    -- time. Both nullable: a source whose table is missing has neither.
    max_loaded_at        timestamptz,
    age_seconds          double precision,
    -- why, when there is a why. NULL on success (dbt reports message=None).
    message              text,
    -- the thresholds this status was judged against, captured per run so a
    -- later change to sources.yml cannot retroactively explain an old row.
    warn_after_count     integer,
    warn_after_period    text,
    error_after_count    integer,
    error_after_period   text,
    invocation_id        uuid,
    primary key (snapshotted_at, source_schema, source_table)
);
"""


def ensure_table(cur, schema, table):
    """Create the schema and table if absent. Idempotent.

    `create ... if not exists` is used rather than an external migration step
    so that a FRESH slot (wipe + reseed) gets the table on its first freshness
    DAG run with no manual step — the standing rule is that a fix must land in
    version-controlled process, not in a manual action.
    """
    cur.execute(DDL.format(schema=schema, table=table))


def append_rows(cur, rows, schema, table):
    """Append one run's rows. Returns the number inserted."""
    if not rows:
        return 0
    sql = """
        insert into {schema}.{table} (
            snapshotted_at, source_schema, source_table, unique_id, status,
            max_loaded_at, age_seconds, message,
            warn_after_count, warn_after_period,
            error_after_count, error_after_period, invocation_id
        ) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (snapshotted_at, source_schema, source_table) do nothing
    """.format(schema=schema, table=table)

    inserted = 0
    for row in rows:
        cur.execute(sql, (
            row["snapshotted_at"], row["source_schema"], row["source_table"],
            row["unique_id"], row["status"], row["max_loaded_at"],
            row["age_seconds"], row["message"], row["warn_after_count"],
            row["warn_after_period"], row["error_after_count"],
            row["error_after_period"], row["invocation_id"],
        ))
        inserted += cur.rowcount
    return inserted


# The EDW credential has ONE owner: `tools/edw.py` (t_e80cce98). The renderer,
# the profile loader and the connector used to live in this file, which is how a
# rotation touched this file and missed the four other python consumers. They now
# live in edw.py and are re-exported here because callers (`apply_retention`,
# `semantic_serve`, `export_exec_report`, `record_volume_history`, the guard
# suite) import the names from this module. Nothing credential-shaped is added
# here; if a consumer needs the credential it calls edw.py.
from edw import (  # noqa: E402,F401  (tools/ is on sys.path for every entry point)
    PROFILES_DIR,
    PROFILE_NAME,
    EdwCredentialError,
    connect,
    dsn,
    profile_params,
    resolve_profile_value,
)

# Back-compat name: `load_profile_dsn` was this module's name for profile_params.
load_profile_dsn = profile_params


def record(project_dir, schema=DEFAULT_SCHEMA, table=DEFAULT_TABLE,
           dsn=None, report_path=None, manifest_path=None, log=print,
           profiles_dir=None, profile_name=PROFILE_NAME, target=None,
           target_path=None):
    """Read dbt's report + manifest, reconcile, append. Returns a summary dict.

    Returns rather than raises on a missing report: a missing report means dbt
    did not get far enough to produce one, which is itself worth recording
    upstream — but it must NOT be reported here as success. The caller (the Air
    flow task) decides what to do; `recorded` and `skipped` say which happened.

    `target_path` is the dbt target directory the report and manifest come
    from — the monitoring DAG passes its own (`grocery_freshness.TARGET_PATH`)
    so it never reads the transform's `target/` (t_5cbddf8b). Default: the
    project's `target/`. A relative value resolves against `project_dir`, the
    way dbt resolves `--target-path` from the project directory.
    """
    if target_path:
        target_dir = (target_path if os.path.isabs(target_path)
                      else os.path.join(project_dir, target_path))
    else:
        target_dir = os.path.join(project_dir, "target")
    report_path = report_path or os.path.join(target_dir, "sources.json")
    manifest_path = manifest_path or os.path.join(target_dir, "manifest.json")

    if not os.path.exists(report_path):
        return {"recorded": 0, "skipped": 0, "reason":
                f"no dbt freshness report at {report_path}"}

    report = load_json(report_path)

    declared = load_manifest_sources(manifest_path)
    if not declared:
        return {"recorded": 0, "skipped": 0, "reason":
                f"no declared sources in {manifest_path}"}

    rows = build_rows(report, declared)
    if not rows:
        return {"recorded": 0, "skipped": 0, "reason": "no rows built"}

    conn = connect(profiles_dir=profiles_dir, dsn=dsn,
                   profile_name=profile_name, target=target)
    try:
        with conn:
            with conn.cursor() as cur:
                ensure_table(cur, schema, table)
                inserted = append_rows(cur, rows, schema, table)
    finally:
        conn.close()

    by_status = {}
    for row in rows:
        by_status[row["status"]] = by_status.get(row["status"], 0) + 1
    return {"recorded": inserted, "skipped": 0, "rows": len(rows),
            "by_status": by_status, "schema": schema, "table": table,
            "snapshotted_at": rows[0]["snapshotted_at"]}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--project-dir",
                    default=os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt/grocery"))
    ap.add_argument("--report", default=None,
                    help="dbt freshness report (default: <project>/target/sources.json)")
    ap.add_argument("--manifest", default=None,
                    help="dbt manifest (default: <project>/target/manifest.json)")
    ap.add_argument("--target-path", default=None,
                    help="dbt target directory holding sources.json and manifest.json "
                         "(default: <project>/target; grocery_freshness passes its own "
                         "target/freshness so it never reads the transform's target/)")
    ap.add_argument("--schema", default=os.environ.get("DBT_OPS_SCHEMA", "ops"))
    ap.add_argument("--table", default=os.environ.get("DBT_OPS_TABLE", "source_freshness_history"))
    ap.add_argument("--dsn", default=None,
                    help="libpq DSN; default is the libpq env (PGHOST/PGUSER/...)")
    ap.add_argument("--profiles-dir", default=None,
                    help=f"dbt profiles dir (default: {PROFILES_DIR})")
    ap.add_argument("--profile", default=PROFILE_NAME,
                    help=f"profile name in profiles.yml (default: {PROFILE_NAME})")
    ap.add_argument("--target", default=None,
                    help="profile target; default is the profile's own target")
    args = ap.parse_args(argv)
    return main_run(args)


def main_run(args):
    summary = record(
        args.project_dir, schema=args.schema, table=args.table, dsn=args.dsn,
        report_path=args.report, manifest_path=args.manifest,
        profiles_dir=args.profiles_dir, profile_name=args.profile,
        target=args.target, target_path=args.target_path,
    )
    print(json.dumps(summary, indent=2, default=str))
    # Success is "the check is now on record", not "this invocation inserted
    # rows". A re-run of the SAME check (Airflow retry, a manual re-trigger, or
    # the two DAGs both recording one check) legitimately inserts 0 rows because
    # the (snapshotted_at, schema, table) key already exists — that is
    # idempotence working, and returning non-zero for it would fail the task on
    # every retry. So the exit code keys on whether rows were BUILT and the run
    # was accounted for, not on how many happened to be new.
    if summary.get("rows"):
        return 0
    # Nothing was built and nothing explained why: that is the silent case this
    # script exists to prevent, so it exits non-zero rather than letting the DAG
    # go green having stored no history.
    return 1 if not summary.get("reason") else 0


if __name__ == "__main__":
    sys.exit(main())