"""
semantic_serve.py — the wire between the MetricFlow layer and Superset
======================================================================

The dbt project already describes 70 metrics, and `mf query --explain` already
emits **re-runnable Postgres** for any of them, including the 21 that a plain
Superset dataset cannot express (ratios, cumulatives, derived/offset metrics).
What was missing was the wire: nothing materialised a metric where a BI tool can
read it, so the layer had no consumer at all (t_219d91a2 §0, t_8ce57e40).

This module is that wire, and deliberately nothing more:

    for each Serving in SERVINGS:
        sql = mf query --metrics <metric> --group-by <group_by...> --explain
        CREATE TABLE semantic.<table> AS <sql>     (staged, see serve_one)

Why MATERIALISE instead of pointing Superset at `mf query` output or at a view
---------------------------------------------------------------------------
* Superset's dataset model is a physical relation + a column list. It can read a
  view, but the view would still have to contain hand-written ratio SQL — the
  exact duplication this exists to remove.
* The compiled SQL is stable and cheap (`--explain` needs no warehouse round
  trip), while re-running it per dashboard render would put MetricFlow's planner
  on the BI read path.
* A table is a measurable artifact: "the metric total reconciles with the same
  metric ungrouped from `mf query`" is a check you can run against it.

Why the schema is ONE constant and not part of every spec
---------------------------------------------------------
`SCHEMA = "semantic"` is owned here, so a spec cannot name `mart` or `staging`
(the two schemas dbt owns and rebuilds on every run — a table written there would
be dropped by a `dbt run`). The guard test asserts the composed name is
`semantic.<table>` for every spec and that SCHEMA is neither of dbt's.

Why the compile is `--explain`, not `--csv` or the Python API
--------------------------------------------------------------
`--explain` prints the SQL and exits: no result set to re-parse, no duckdb (not
installed on the slot), no warehouse connection from this process. The SQL is
then executed by the same psycopg2 connection that owns the target table, so
there is exactly one write path here.

ATOMICITY (the part that is easy to get wrong)
---------------------------------------------
Postgres DDL is transactional, so a served table is replaced as:

    CREATE TABLE semantic.<table>__build AS <sql>   -- new data, temp name
    DROP TABLE semantic.<table>                     -- old data
    ALTER TABLE semantic.<table>__build RENAME TO <table>
    COMMIT

Any failure before COMMIT rolls all three statements back, leaving the previous
table exactly as it was — never a half-written one under the real name, and
never a window where readers see "relation does not exist". Do not "simplify"
this to `DROP … ; CREATE …`: that is not atomic to a concurrent reader, and
Superset renders tiles concurrently.

Usage::

    python semantic_serve.py                        # serve every spec
    python semantic_serve.py --dry-run              # compile + print, no writes
    python semantic_serve.py --only metric_fill_rate_month
    python semantic_serve.py --project /opt/airflow/dbt/grocery \\
                             --profiles-dir /opt/airflow/dbt

The DAG that calls this is `grocery_semantic_serve.py`; it runs after `transform`
in `grocery_complete_pipeline` because the specs read marts and MetricFlow reads
the `manifest.json` a dbt invocation writes.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from dataclasses import dataclass

# The only schema this module writes to. See the docstring: not a per-spec field
# on purpose.
SCHEMA = "semantic"

# Inside the Airflow worker the project is mounted here and the profile sits one
# level up (that is what every `dbt … --profiles-dir /opt/airflow/dbt` in this
# repo already uses).
DBT_PROJECT = "/opt/airflow/dbt/grocery"
DBT_PROFILES = "/opt/airflow/dbt"

# Postgres truncates identifiers at 63 bytes; a longer name would be silently
# cut and collide with a sibling.
_TABLE_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

# The grains MetricFlow derives `metric_time` into.
TIME_GRAINS = ("day", "week", "month", "quarter", "year")


class ServeError(RuntimeError):
    """A spec could not be compiled or materialised."""


@dataclass(frozen=True)
class Serving:
    """One served metric × grain.

    ``table`` is the bare relation name; ``SCHEMA`` supplies the schema. ``grain``
    is the human label AND the table's suffix (the guard asserts
    ``table == f"metric_{metric}_{grain}"``), so the name tells the reader what
    the rows are without opening the table.
    """

    table: str
    metric: str
    group_by: tuple[str, ...]
    grain: str

    @property
    def qualified(self) -> str:
        return f"{SCHEMA}.{self.table}"

    @property
    def main_dttm_col(self) -> str | None:
        """The temporal column Superset can use as `main_dttm_col`.

        The first `metric_time*` group-by item is the time axis; a spec with no
        time grouping is a snapshot and returns None (Superset then gets no
        date column, which is the correct answer for a snapshot — see the
        seed's `params_metric_table`).
        """
        for item in self.group_by:
            if item == "metric_time" or item.startswith("metric_time__"):
                return item
        return None


# ---------------------------------------------------------------------------
# SPECS
# ---------------------------------------------------------------------------
# The 21 non-`simple` metrics (14 ratio / 5 cumulative / 2 derived) are served
# here; the 49 `simple` ones are deliberately NOT (t_219d91a2 §2: a simple metric
# is a column alias — `total_revenue` is literally `sum(total_revenue)` — which
# Superset's aggregate dropdown already does, so a table per simple metric is
# noise). One line per metric, plus three extra grain variants that prove the
# cross-model JOIN compiles (`location__city` is addressed through the grain
# sm_location_performance OWNS, per t_305d5b36).
#
# Grain choices are NOT cosmetic (t_629a4c7a):
#   * cumulative metrics (ytd_*, mtd_*) are served per DAY, and only per day.
#     MetricFlow evaluates a cumulative at each `metric_time__<grain>` bucket's
#     FIRST available date, so a coarser grain is a series of "as of the bucket
#     start" values, not a series of bucket totals. Measured on CT107
#     2026-11-22: `ytd_revenue` at month grain reads 212.86 / 4,391,255.72 /
#     40,718,237.23 for the Oct/Nov/Dec buckets — the first two are Oct 1 and
#     Nov 1 only — while the true running totals are 4,138,280.37 /
#     40,718,237.23 / 40,718,237.23. At day grain the same metric is a correct,
#     non-decreasing running total (40,147,700 on 2026-11-20, 40,718,237 on
#     2026-11-21), and grouped by city it is non-decreasing in all 256 rows.
#     A cumulative at day grain ALSO carries dates past the last loaded day:
#     MetricFlow fills the spine to the end of the accumulation window
#     (`grain_to_date: year` → 2026-12-31) holding the last value, 40 such rows
#     on CT107. Do not clip that with hand-written SQL — the served table must
#     stay row-for-row equal to `mf query`; consumers must read the LAST real
#     date, and a `table` tile on the 256-row location variant is not usable.
#   * `revenue_wow_growth` compares a week to the week 7 days earlier — at a
#     month grain the offset no longer lines up with the bucket, so it is served
#     per week;
#   * `revenue_dod_growth` is a 1-day offset — served per day.
SERVINGS: tuple[Serving, ...] = (
    # --- sales / revenue (ratio, derived, cumulative) ----------------------
    Serving("metric_gross_margin_pct_month", "gross_margin_pct",
            ("metric_time__month",), "month"),
    Serving("metric_gross_margin_pct_location_month", "gross_margin_pct",
            ("metric_time__month", "location__city"), "location_month"),
    Serving("metric_discount_rate_pct_month", "discount_rate_pct",
            ("metric_time__month",), "month"),
    Serving("metric_avg_transaction_value_month", "avg_transaction_value",
            ("metric_time__month",), "month"),
    Serving("metric_avg_transaction_value_location_month", "avg_transaction_value",
            ("metric_time__month", "location__city"), "location_month"),
    Serving("metric_ytd_revenue_day", "ytd_revenue",
            ("metric_time__day",), "day"),
    Serving("metric_ytd_revenue_location_day", "ytd_revenue",
            ("metric_time__day", "location__city"), "location_day"),
    Serving("metric_mtd_revenue_day", "mtd_revenue",
            ("metric_time__day",), "day"),
    Serving("metric_revenue_wow_growth_week", "revenue_wow_growth",
            ("metric_time__week",), "week"),
    Serving("metric_revenue_dod_growth_day", "revenue_dod_growth",
            ("metric_time__day",), "day"),
    # --- fulfillment ------------------------------------------------------
    Serving("metric_fill_rate_month", "fill_rate",
            ("metric_time__month",), "month"),
    Serving("metric_fulfillment_completion_rate_month", "fulfillment_completion_rate",
            ("metric_time__month",), "month"),
    Serving("metric_ytd_fulfillment_volume_day", "ytd_fulfillment_volume",
            ("metric_time__day",), "day"),
    # --- inventory / shrink ----------------------------------------------
    Serving("metric_ytd_shrink_value_day", "ytd_shrink_value",
            ("metric_time__day",), "day"),
    # --- labor / attendance ----------------------------------------------
    Serving("metric_attendance_rate_month", "attendance_rate",
            ("metric_time__month",), "month"),
    Serving("metric_no_show_rate_month", "no_show_rate",
            ("metric_time__month",), "month"),
    Serving("metric_schedule_attainment_rate_month", "schedule_attainment_rate",
            ("metric_time__month",), "month"),
    Serving("metric_labor_cost_variance_month", "labor_cost_variance",
            ("metric_time__month",), "month"),
    Serving("metric_ytd_labor_cost_day", "ytd_labor_cost",
            ("metric_time__day",), "day"),
    # --- loyalty ----------------------------------------------------------
    Serving("metric_avg_lifetime_value_month", "avg_lifetime_value",
            ("metric_time__month",), "month"),
    Serving("metric_avg_points_per_member_month", "avg_points_per_member",
            ("metric_time__month",), "month"),
    Serving("metric_avg_loyalty_transaction_value_month", "avg_loyalty_transaction_value",
            ("metric_time__month",), "month"),
    # --- transport --------------------------------------------------------
    Serving("metric_on_time_delivery_pct_month", "on_time_delivery_pct",
            ("metric_time__month",), "month"),
    Serving("metric_transport_completion_rate_month", "transport_completion_rate",
            ("metric_time__month",), "month"),
)


# ---------------------------------------------------------------------------
# Compile
# ---------------------------------------------------------------------------

def mf_command(serving: Serving) -> list[str]:
    return [
        "mf", "query",
        "--metrics", serving.metric,
        "--group-by", ",".join(serving.group_by),
        "--explain",
        # The CLI still prints its "new version available" banner on stdout with
        # --quiet; the parser below keys on the first `SELECT` line, not silence.
        "--quiet",
    ]


def extract_sql(stdout: str) -> str:
    """The compiled statement, from the first line that STARTS it.

    Everything before is MetricFlow's console furniture (version banner,
    spinner). The statement does not always start with `SELECT`: a derived metric
    with an offset window compiles to a CTE-prefixed statement —

        WITH sma_10003_cte AS ( SELECT … ) SELECT … FROM sma_10003_cte …

    — so keying on `SELECT` alone truncated the query at its first inner SELECT
    and produced a `CREATE TABLE … AS` that failed with `syntax error at or near
    ")"` (measured on CT107, this card). `WITH` is a statement start too.
    """
    lines = stdout.splitlines()
    for index, line in enumerate(lines):
        head = line.lstrip().upper()
        if head.startswith("SELECT") or head.startswith("WITH"):
            return "\n".join(lines[index:]).strip()
    raise ServeError("no SELECT/WITH statement in mf's output:\n" + stdout[-2000:])


def validate_sql(sql: str, serving: Serving) -> None:
    """Refuse anything that is not exactly one SELECT over a dbt relation.

    The spec is code, not user input, so this is not an injection defence — it is
    a CONTRACT check. A future MetricFlow that prints two statements, or a
    `--explain` variant that prints a plan, must fail loudly here instead of
    being concatenated into a `CREATE TABLE … AS` and executed.
    """
    body = sql.strip()
    head = body.upper()
    if not (head.startswith("SELECT") or head.startswith("WITH")):
        raise ServeError(f"{serving.table}: compiled SQL does not start with "
                         f"SELECT/WITH")
    if ";" in body:
        raise ServeError(f"{serving.table}: compiled SQL contains a statement "
                         f"terminator — refusing to run more than one statement")
    if not re.search(r'\bFROM\b', body):
        raise ServeError(f"{serving.table}: compiled SQL has no FROM clause")


def compile_sql(serving: Serving, project: str = DBT_PROJECT,
                timeout: int = 180) -> str:
    """Run `mf query … --explain` and return the SQL. No warehouse round trip."""
    try:
        proc = subprocess.run(
            mf_command(serving), cwd=project, capture_output=True, text=True,
            timeout=timeout,
        )
    except FileNotFoundError as exc:                      # pragma: no cover
        raise ServeError(f"`mf` is not on PATH ({exc}); it ships with "
                         f"dbt-metricflow in the airflow image") from exc
    except subprocess.TimeoutExpired as exc:
        raise ServeError(f"{serving.metric}: mf timed out after {timeout}s "
                         f"(is the manifest stale?)") from exc
    if proc.returncode != 0:
        tail = (proc.stdout or "")[-1500:] + (proc.stderr or "")[-1500:]
        raise ServeError(f"{serving.metric} by {','.join(serving.group_by)}: "
                         f"mf exited {proc.returncode}\n{tail}")
    sql = extract_sql(proc.stdout)
    validate_sql(sql, serving)
    return sql


# ---------------------------------------------------------------------------
# Connection — from the dbt profile, so there is one source of truth
# ---------------------------------------------------------------------------

# Keys psycopg2.connect accepts straight from a dbt postgres profile. Anything
# else in the profile (threads, schema, type) is dbt's business, not libpq's.
_LIBPQ_KEYS = ("host", "port", "user", "password", "dbname", "sslmode",
               "sslrootcert", "connect_timeout")


def profile_connection_kwargs(profiles_dir: str = DBT_PROFILES,
                              profile: str = "grocery",
                              target: str = "dev") -> dict:
    """libpq kwargs from `dbt/profiles.yml`.

    Reusing the profile is the point: the serve step connects exactly as dbt
    does, so TLS (`sslmode=verify-full` + the CA path, t_2cecee9b) and the
    superuser credential cannot drift between the transform and the serve.
    """
    import yaml

    path = os.path.join(profiles_dir, "profiles.yml")
    try:
        with open(path) as handle:
            doc = yaml.safe_load(handle) or {}
    except OSError as exc:
        raise ServeError(f"cannot read the dbt profile at {path}: {exc}") from exc
    try:
        output = doc[profile]["outputs"][target]
    except (KeyError, TypeError) as exc:
        raise ServeError(f"{path} has no {profile}/{target} output") from exc
    kwargs = {k: output[k] for k in _LIBPQ_KEYS if output.get(k) is not None}
    missing = [k for k in ("host", "user", "dbname") if k not in kwargs]
    if missing:
        raise ServeError(f"{path} {profile}/{target} is missing {missing}")
    return kwargs


# ---------------------------------------------------------------------------
# Write
# ---------------------------------------------------------------------------

def serve_one(cursor, serving: Serving, sql: str, schema: str = SCHEMA) -> int:
    """Atomically replace `schema.<table>` with the compiled query. Returns rows.

    Caller owns the transaction (see `serve`): the three statements below must
    commit together, or none of them (see the module docstring).
    """
    for ident in (schema, serving.table):
        if not _TABLE_RE.match(ident):
            raise ServeError(f"unsafe identifier {ident!r} (must match {_TABLE_RE.pattern})")
    build = f"{serving.table}__build"
    cursor.execute(f"DROP TABLE IF EXISTS {schema}.{build}")
    cursor.execute(f"CREATE TABLE {schema}.{build} AS {sql}")
    cursor.execute(f"SELECT count(*) FROM {schema}.{build}")
    rows = int(cursor.fetchone()[0])
    cursor.execute(f"DROP TABLE IF EXISTS {schema}.{serving.table}")
    cursor.execute(f"ALTER TABLE {schema}.{build} RENAME TO {serving.table}")
    cursor.execute(
        f"COMMENT ON TABLE {schema}.{serving.table} IS "
        f"'MetricFlow: {serving.metric} by {','.join(serving.group_by)} "
        f"(served by semantic_serve.py; do not edit by hand)'"
    )
    return rows


def serve(servings=SERVINGS, *, schema: str = SCHEMA, project: str = DBT_PROJECT,
          profiles_dir: str = DBT_PROFILES, only=None, dry_run: bool = False,
          log=print) -> list[dict]:
    """Compile (and unless `dry_run`) materialise every spec. Returns a report."""
    if not _TABLE_RE.match(schema):
        raise ServeError(f"unsafe schema {schema!r}")
    only = set(only or ())
    unknown = only - {s.table for s in servings}
    if unknown:
        raise ServeError(f"--only names no such served table: {sorted(unknown)}")

    selected = [s for s in servings if not only or s.table in only]

    if dry_run:
        report = []
        for serving in selected:
            sql = compile_sql(serving, project)
            report.append(_entry(serving, sql=sql))
            log(f"  ✓ {serving.qualified} ← {serving.metric} "
                f"by {','.join(serving.group_by)} (dry run, "
                f"{len(sql.splitlines())} lines)")
        return report

    import psycopg2

    report = []
    conn = psycopg2.connect(**profile_connection_kwargs(profiles_dir))
    try:
        conn.autocommit = False
        with conn.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            conn.commit()
            for serving in selected:
                sql = compile_sql(serving, project)
                try:
                    rows = serve_one(cursor, serving, sql, schema)
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                report.append(_entry(serving, rows=rows))
                if rows == 0:
                    # Not a failure: a domain can legitimately be empty (no
                    # transport loads in the window). The summary counts these so
                    # a slot whose every table is empty is visible as such rather
                    # than as "green".
                    log(f"  ! {serving.qualified}: 0 rows — the metric is empty at "
                        f"this grain; the table exists and is readable")
                else:
                    log(f"  ✓ {serving.qualified} ← {serving.metric} "
                        f"by {','.join(serving.group_by)} ({rows} rows)")
    finally:
        conn.close()
    return report


def _entry(serving: Serving, *, rows: int | None = None,
           sql: str | None = None) -> dict:
    """One report row (the shape `--json` prints)."""
    entry = {
        "table": serving.qualified,
        "metric": serving.metric,
        "group_by": list(serving.group_by),
        "grain": serving.grain,
        "main_dttm_col": serving.main_dttm_col,
        "rows": rows,
    }
    if sql is not None:
        entry["sql"] = sql
    return entry


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Materialise MetricFlow metrics into the `semantic` schema")
    parser.add_argument("--project", default=DBT_PROJECT,
                        help=f"dbt project dir (default: {DBT_PROJECT})")
    parser.add_argument("--profiles-dir", default=DBT_PROFILES,
                        help=f"dir holding profiles.yml (default: {DBT_PROFILES})")
    parser.add_argument("--only", action="append", default=[],
                        metavar="TABLE", help="serve only this table (repeatable)")
    parser.add_argument("--dry-run", action="store_true",
                        help="compile and print, write nothing")
    parser.add_argument("--json", action="store_true",
                        help="print the report as JSON instead of a table")
    args = parser.parse_args(argv)

    import json

    try:
        report = serve(project=args.project, profiles_dir=args.profiles_dir,
                       only=args.only, dry_run=args.dry_run)
    except ServeError as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 1

    empty = [r["table"] for r in report if r["rows"] == 0]
    total_rows = sum(r["rows"] or 0 for r in report)
    if args.json:
        print(json.dumps({"servings": report, "empty": empty,
                          "total_rows": total_rows}, indent=2))
    else:
        print(f"\n{len(report)} spec(s); {total_rows} row(s) across the served "
              f"tables" + (f"; {len(empty)} empty: {', '.join(empty)}" if empty else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
