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

PRUNE — the one place this module DELETES, and why the contract changed
----------------------------------------------------------------------
The rule above ("this module writes only what its specs name") is about WRITES,
and it stays true. But writes alone left a failure mode this module created:
when a spec's grain or shape changes, the old table is never written again and
stays in `semantic` **forever, frozen at its last build**, with nothing marking
it as superseded. That is not a stale cache — it is a table of wrong numbers
that a dataset picker still offers (t_bf9db359: the six month-grain cumulative
tables left behind when the cumulatives moved to day grain; the `2026-10-01`
bucket in one of them reads 212.86 where the true cumulative is 4,138,280.37).

So the contract is restated DELIBERATELY, in these terms:

    this module OWNS the `semantic.metric_*` namespace. It writes the tables in
    SERVINGS, and it PRUNES — drops — only tables that satisfy ALL of:

      1. the relation is in schema `semantic` (this module's single constant);
      2. its name matches `metric_[a-z0-9_]*` — `mart_*`, `staging_*` and every
         other relation in the schema are reported and never touched;
      3. its COMMENT carries this module's stamp (`served by semantic_serve.py`),
         which only `serve_one` writes — a hand-made table in the schema is
         never a candidate;
      4. it is not named by any current `Serving` (a spec's own table is never a
         candidate, even if a stale one shares the name); and
      5. it is either
           * SUPERSEDED — a spec still serves its metric at another grain
             (`metric_ytd_revenue_month` while `metric_ytd_revenue_day` is
             served); these are dropped by default; or
           * RETIRED — no spec serves its metric at all; dropped only with
             `--force`, because that is the shape a spec from a NEWER commit
             takes, and a checkout that is behind must not delete the tables a
             newer checkout created; and
      6. no chart still reads it. The Superset metadata database (same Postgres
         server, dbname `superset`) is queried for `slices` bound to the table;
         a table with a chart is KEPT and its COMMENT is rewritten to
         `SUPERSEDED …` naming the chart, because dropping it would break a
         chart that a dashboard may still show. This is the one rule whose
         input lives outside Postgres-EDW; if the metadata database cannot be
         read the prune is SKIPPED (loudly) rather than run blind — serving is
         unaffected.

`semantic_serve.__doc__` used to promise "writes only what its specs name" with
no delete path at all; this is the deliberate replacement, and the guard
(`tests/test_semantic_serve_spec.py` check [J]) asserts each of the five rules
above with a purpose-built mutant. The prune is not silent: every candidate is
printed with its verdict and row count, and `--json` carries `pruned`/`kept`.

What prune canNOT do, and what covers the remaining gap:
  * It never runs inside a spec's replace. `serve()` prunes only after every
    spec has been materialised and committed, so a failed compile leaves both
    the tables and the orphans exactly as they were.
  * It cannot see Superset. A dataset (and a chart) bound to a superseded table
    is `superset/setup.py`'s business: that seed lists `semantic` datasets not
    in `SEMANTIC_TABLES` and refuses to delete one that any chart still
    references, naming the chart — and refuses ALL of them as long as any
    referencing chart is linked to a dashboard. So a table a live dashboard
    still reads cannot disappear silently: a chart on a dropped table 500s
    loudly and the seed says which dataset and chart to retire.
  * A slot runs the code in its own checkout. If two different generations of
    this file run on the same EDW, the older one prunes only `superseded`
    tables; a table with no surviving spec for its metric is `retired` and
    needs `--force`, which the DAG never passes.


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
    python semantic_serve.py --prune                # + drop superseded leftovers
    python semantic_serve.py --prune --force        # + drop retired tables too
    python semantic_serve.py --prune --dry-run      # report what would be dropped
    python semantic_serve.py --project /opt/airflow/dbt/grocery \\
                             --profiles-dir /opt/airflow/dbt

The DAG that calls this is `grocery_semantic_serve.py`; it runs after `transform`
in `grocery_complete_pipeline` because the specs read marts and MetricFlow reads
the `manifest.json` a dbt invocation writes. It passes `--prune` and never
`--force`: a re-spec that renames a grain must not leave its predecessor behind,
and the superseded class is the only one a re-spec creates.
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

# tools/ holds the shared profile loader; a DAG task gets dags/ on sys.path, not
# its subdirectories, so this module resolves the helper the same way
# grocery_retention.py does (sys.path.insert of <dags>/tools).
_TOOLS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")


def _render_profile_password(value, where):
    """Resolve a `{{ env_var('X'[, 'default']) }}` profile password, or raise."""
    if _TOOLS_DIR not in sys.path:
        sys.path.insert(0, _TOOLS_DIR)
    try:
        from record_source_freshness import resolve_profile_value
    except ImportError as exc:                      # noqa: BLE001 - loud
        raise ServeError(
            f"cannot resolve the profile password in {where}: {exc}") from exc
    return resolve_profile_value(value, where)

# Postgres truncates identifiers at 63 bytes; a longer name would be silently
# cut and collide with a sibling.
_TABLE_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

# The naming convention this module owns. A table that does NOT match this is
# never a prune candidate, whatever its comment says: `semantic` is a namespace,
# and another tool (or a hand-written table) is not this module's to delete.
_PRUNE_RE = re.compile(r"^metric_[a-z0-9_]{1,56}$")

# The one marker that proves a table was written by THIS module. It goes into the
# COMMENT that `serve_one` stamps after every rename, and `classify_orphan` will
# not drop a relation without it — a hand-made `semantic.metric_*` table stays.
STAMP = "served by semantic_serve.py"

# The `__build` suffix `serve_one` uses for the transactional replace. A build
# table left behind by a crashed run matches _PRUNE_RE too; it is a candidate on
# its own (it is by construction this module's), reported separately.
BUILD_SUFFIX = "__build"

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
    if "password" in kwargs:
        # profiles.yml is rendered by dbt, not by yaml.safe_load, so
        # `password: "{{ env_var('POSTGRES_PASSWORD', '') }}"` arrives here as the
        # template text. Sending that to libpq authenticates with the expression
        # itself (measured on test/107, t_f4bd4e9b). Reuse the ONE renderer the
        # other profile consumers use, so this cannot drift from them.
        kwargs["password"] = _render_profile_password(kwargs["password"], path)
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
    build = f"{serving.table}{BUILD_SUFFIX}"
    cursor.execute(f"DROP TABLE IF EXISTS {schema}.{build}")
    cursor.execute(f"CREATE TABLE {schema}.{build} AS {sql}")
    cursor.execute(f"SELECT count(*) FROM {schema}.{build}")
    rows = int(cursor.fetchone()[0])
    cursor.execute(f"DROP TABLE IF EXISTS {schema}.{serving.table}")
    cursor.execute(f"ALTER TABLE {schema}.{build} RENAME TO {serving.table}")
    cursor.execute(
        f"COMMENT ON TABLE {schema}.{serving.table} IS "
        f"'MetricFlow: {serving.metric} by {','.join(serving.group_by)} "
        f"({STAMP}; do not edit by hand)'"
    )
    return rows


# ---------------------------------------------------------------------------
# Prune — the ONLY delete path (see the module docstring)
# ---------------------------------------------------------------------------

_STAMP_METRIC_RE = re.compile(r"^MetricFlow: ([a-z0-9_]+) by ([a-z0-9_,]+) \(")


def parse_stamp(comment: str | None):
    """`(metric, group_by tuple)` from a COMMENT `serve_one` wrote, else None.

    The stamp is the provenance token that makes a table prunable at all. It is
    parsed, not sniffed for a substring, so a table whose comment says
    "superseded by …" but was never served here (a hand-written marker) is still
    not this module's to delete.
    """
    if not comment or STAMP not in comment:
        return None
    match = _STAMP_METRIC_RE.match(comment)
    if not match:
        return None
    return match.group(1), tuple(match.group(2).split(","))


def classify_orphan(name: str, comment: str | None, servings, **_) -> tuple[str, str]:
    """Classify ONE relation that a spec does not name. Pure — no connection.

    Verdicts (the guard exercises every one of them):

      ``build``      a `<table>__build` leftover of a crashed replace. This
                     module's by construction; dropped on ``--prune``.
      ``superseded`` a spec still serves its metric, at another grain. Dropped
                     on ``--prune`` — this is the class a re-spec creates.
      ``retired``    no spec serves its metric any more. Dropped only with
                     ``--force``: a checkout behind a newer commit would
                     otherwise delete the newer commit's tables.
      ``foreign``    not this module's. Never dropped, whatever the flags.
    """
    if not _PRUNE_RE.match(name):
        return "foreign", "name does not match metric_*"
    if name.endswith(BUILD_SUFFIX):
        base = name[: -len(BUILD_SUFFIX)]
        if base in {s.table for s in servings}:
            return "build", f"leftover build table of the served {base}"
        return "build", f"leftover build table of the unserved {base}"
    stamp = parse_stamp(comment)
    if stamp is None:
        return "foreign", f"no `{STAMP}` stamp in the table COMMENT"
    metric = stamp[0]
    siblings = sorted(s.table for s in servings if s.metric == metric)
    if siblings:
        return "superseded", (f"{metric} is still served as "
                              f"{', '.join(siblings)}")
    return "retired", f"no spec in SERVINGS serves {metric} any more"


def superseded_comment(comment: str | None, servings, refs) -> str:
    """The COMMENT a superseded-but-charted table gets instead of being dropped.

    Keeps the `MetricFlow: … (`served by semantic_serve.py`…)` prefix `serve_one`
    writes, so the table stays recognisably this module's and a later prune (after
    the chart is retired) can still classify it — and appends the marker naming
    the replacement and the chart that blocks the drop.
    """
    stamp = parse_stamp(comment)
    replacement = ", ".join(sorted(s.table for s in servings if s.metric == stamp[0])) \
        if stamp else ""
    head = (f"MetricFlow: {stamp[0]} by {','.join(stamp[1])} ({STAMP}; do not edit "
            f"by hand)") if stamp else f"({STAMP})"
    return (f"{head} — {SUPERSEDED_MARK}"
            + (f" by {replacement}" if replacement else "")
            + f" (t_bf9db359): no spec names this table any more, but "
              f"{', '.join(refs)} still read(s) it. Retire that chart "
              f"(RETIRED_CHARTS in superset/setup.py); the next prune drops "
              f"this table.")


def list_relations(cursor, schema: str) -> list[tuple[str, str]]:
    """`[(name, table_comment)]` for every ordinary table in `schema`.

    Read from the catalogue, not from a caller-supplied list: the whole point is
    to find what the spec list does not know about. Only `relkind='r'`
    (ordinary tables) — a view or a sequence in `semantic` is not a served table
    and stays untouched.
    """
    cursor.execute(
        "select c.relname, coalesce(obj_description(c.oid, 'pg_class'), '') "
        "from pg_class c join pg_namespace n on n.oid = c.relnamespace "
        "where n.nspname = %s and c.relkind = 'r' order by c.relname",
        (schema,),
    )
    return [(row[0], row[1]) for row in cursor.fetchall()]


# The Superset metadata database, on the SAME Postgres server as the EDW in this
# stack. Read ONLY by the prune, to answer "does any chart still read this
# table?" — a table a chart reads is never dropped, it is marked instead.
SUPERSET_METADATA_DB = os.environ.get("SUPERSET_METADATA_DB", "superset")

# The marker written into the COMMENT of a superseded table that cannot be
# dropped yet because a chart still reads it. Parsed by nothing; read by humans.
SUPERSEDED_MARK = "SUPERSEDED"


def charted_tables(names, *, profiles_dir: str = DBT_PROFILES) -> dict:
    """``{table_name: ["chart <id> '<name>' on dashboard <id> '<title>'", …]}``.

    The prune's view of its consumers, read from the Superset metadata database on
    the same Postgres server (same credentials as the EDW, different `dbname`).
    This is deliberately NOT part of serving: nothing about materialising a metric
    needs Superset, and a stack that keeps its metadata elsewhere still serves
    every spec. It is only the DELETE path that must know, because a table a chart
    still reads must not vanish from under it (t_bf9db359).

    Raises on any connection/query problem; ``serve()`` turns that into "prune
    skipped" rather than an error, so a failure here can never fail a serve.
    """
    names = [n for n in names if _TABLE_RE.match(n)]
    if not names:
        return {}
    kwargs = profile_connection_kwargs(profiles_dir)
    kwargs["dbname"] = SUPERSET_METADATA_DB
    kwargs.setdefault("connect_timeout", 10)

    import psycopg2

    conn = psycopg2.connect(**kwargs)
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "select t.table_name, s.id, s.slice_name, d.id, d.dashboard_title "
                "from tables t "
                "join slices s on s.datasource_id = t.id "
                # `datasource_type` is 'table' for every chart on this instance
                # (measured: 130/130 on CT107), but a NULL means "assume a table
                # chart" on purpose — the safe direction is to KEEP the table.
                "and (s.datasource_type = 'table' or s.datasource_type is null) "
                "left join dashboard_slices ds on ds.slice_id = s.id "
                "left join dashboards d on d.id = ds.dashboard_id "
                "where t.schema = %s and t.table_name = any(%s) "
                "order by t.table_name, s.id",
                (SCHEMA, names),
            )
            charted: dict = {}
            for table, chart_id, chart_name, dash_id, dash_title in cursor.fetchall():
                label = f"chart {chart_id} '{chart_name}'"
                if dash_id:
                    label += f" on dashboard {dash_id} '{dash_title}'"
                charted.setdefault(table, []).append(label)
            return charted
    finally:
        conn.close()


def prune_orphans(cursor, servings, *, schema: str = SCHEMA, force: bool = False,
                  dry_run: bool = False, charted: dict | None = None,
                  log=print) -> tuple[list[dict], list[dict]]:
    """Drop the tables in `schema` that this module built and no spec still names.

    Returns ``(dropped, kept)``. Caller owns the transaction — `serve()` calls
    this once, after every spec has been replaced and committed, and rolls the
    whole prune back if a drop fails. Nothing is dropped silently: every
    candidate and every refusal is printed with its reason and row count.

    The six rules are in the module docstring; `classify_orphan` is their pure
    form and the guard asserts each verdict with a fake catalogue cursor. `charted`
    is the external half (rule 6): ``{table: [chart label, …]}`` from
    `charted_tables` — a table a chart still reads is kept and MARKED, never
    dropped.
    """
    if schema != SCHEMA:
        raise ServeError(f"refusing to prune schema {schema!r}: this module owns "
                         f"{SCHEMA!r} only (mart/staging belong to dbt)")
    if not _TABLE_RE.match(schema):
        raise ServeError(f"unsafe schema {schema!r}")

    served = {s.table for s in servings}
    dropped: list[dict] = []
    kept: list[dict] = []
    for name, comment in list_relations(cursor, schema):
        if name in served:
            continue        # a spec's own table: not a candidate, not reported
        if not _TABLE_RE.match(name):        # pragma: no cover - defensive
            kept.append({"table": f"{schema}.{name}",
                         "reason": "not a legal identifier"})
            continue
        verdict, detail = classify_orphan(name, comment, servings)
        if verdict == "foreign":
            kept.append({"table": f"{schema}.{name}", "reason": detail})
            log(f"  · kept {schema}.{name}: {detail}")
            continue
        if verdict == "retired" and not force:
            kept.append({"table": f"{schema}.{name}", "reason": detail})
            log(f"  · kept {schema}.{name}: {detail} — pass --force to drop a "
                f"retired table (the DAG never does)")
            continue
        refs = (charted or {}).get(name) or ()
        if refs:
            # A chart still reads it. Dropping the table would break that chart
            # (and a dashboard may show it), so MARK instead of drop — the
            # chart/dataset half is RETIRED_CHARTS in superset/setup.py.
            kept.append({"table": f"{schema}.{name}",
                         "reason": f"still read by {', '.join(refs)}"})
            log(f"  · kept {schema}.{name}: {detail}, but {', '.join(refs)} still "
                f"read(s) it — marked {SUPERSEDED_MARK} instead of dropped")
            if not dry_run:
                cursor.execute(f"COMMENT ON TABLE {schema}.{name} IS %s",
                               (superseded_comment(comment, servings, refs),))
            continue
        cursor.execute(f"SELECT count(*) FROM {schema}.{name}")
        rows = int(cursor.fetchone()[0])
        if not dry_run:
            cursor.execute(f"DROP TABLE {schema}.{name}")
        dropped.append({"table": f"{schema}.{name}", "rows": rows,
                        "verdict": verdict, "reason": detail})
        log(f"  {'− would drop' if dry_run else '− dropped'} {schema}.{name} "
            f"({rows} row(s)): {detail}")
    return dropped, kept


def _charted_or_skip(cursor, servings, schema: str, profiles_dir: str,
                     log) -> dict | None:
    """`charted_tables(…, names=…)` for the prune, or None when it cannot be read.

    FAIL CLOSED. Rule 6 of the prune is "no chart still reads it", and that fact
    lives in the Superset metadata database, not in the EDW. If that read fails,
    the prune does not run at all: a delete path that cannot see its consumers
    must not delete. Serving has already succeeded by this point, so the run stays
    green — the line below is the signal, and the next --prune tries again.
    """
    names = {name for name, _comment in list_relations(cursor, schema)}
    try:
        return charted_tables(names, profiles_dir=profiles_dir)
    except Exception as exc:                              # noqa: BLE001 - reported
        log(f"  ⚠ prune SKIPPED: cannot read the Superset metadata database "
            f"({SUPERSET_METADATA_DB}): {exc}. A table a chart still reads must "
            f"not be dropped blind — fix the connection and re-run with --prune. "
            f"Serving is unaffected.")
        return None


def serve(servings=SERVINGS, *, schema: str = SCHEMA, project: str = DBT_PROJECT,
          profiles_dir: str = DBT_PROFILES, only=None, dry_run: bool = False,
          prune: bool = False, force_prune: bool = False,
          log=print) -> dict:
    """Compile (and unless `dry_run`) materialise every spec, then optionally prune.

    Returns ``{"servings": [...], "pruned": [...], "kept": [...]}``.

    ORDER IS LOAD-BEARING: pruning runs after every spec has been replaced and
    COMMITTED, in its own transaction. A compile failure therefore leaves the
    orphan set exactly as it was, and a drop failure rolls the whole prune back
    instead of deleting half of it. Each spec's replace is still its own
    transaction (see the docstring) — one bad spec never removes a good table.
    """
    if not _TABLE_RE.match(schema):
        raise ServeError(f"unsafe schema {schema!r}")
    only = set(only or ())
    unknown = only - {s.table for s in servings}
    if unknown:
        raise ServeError(f"--only names no such served table: {sorted(unknown)}")

    selected = [s for s in servings if not only or s.table in only]
    report: list[dict] = []
    pruned: list[dict] = []
    kept: list[dict] = []

    if dry_run:
        for serving in selected:
            sql = compile_sql(serving, project)
            report.append(_entry(serving, sql=sql))
            log(f"  ✓ {serving.qualified} ← {serving.metric} "
                f"by {','.join(serving.group_by)} (dry run, "
                f"{len(sql.splitlines())} lines)")
        if prune:
            import psycopg2

            conn = psycopg2.connect(**profile_connection_kwargs(profiles_dir))
            try:
                with conn.cursor() as cursor:
                    charted = _charted_or_skip(cursor, servings, schema,
                                               profiles_dir, log)
                    if charted is not None:
                        pruned, kept = prune_orphans(
                            cursor, servings, schema=schema, force=force_prune,
                            dry_run=True, charted=charted, log=log)
                conn.rollback()     # a dry run writes nothing, not even the drops
            finally:
                conn.close()
        return {"servings": report, "pruned": pruned, "kept": kept}

    import psycopg2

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
            if prune:
                charted = _charted_or_skip(cursor, servings, schema, profiles_dir,
                                           log)
                if charted is None:
                    # Fail closed: the drops stay undone, and the reason is on the
                    # line above. A serve must not fail because a read-only
                    # consumer check could not run.
                    conn.rollback()
                else:
                    try:
                        pruned, kept = prune_orphans(
                            cursor, servings, schema=schema, force=force_prune,
                            charted=charted, log=log)
                        conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
    finally:
        conn.close()
    return {"servings": report, "pruned": pruned, "kept": kept}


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
    parser.add_argument("--prune", action="store_true",
                        help="after serving, drop `semantic.metric_*` tables this "
                             "module built and no spec names any more "
                             "(superseded grains are dropped; a table whose "
                             "metric no spec serves needs --force)")
    parser.add_argument("--force", action="store_true",
                        help="with --prune: also drop RETIRED tables, whose metric "
                             "no spec in SERVINGS serves any more — the shape a "
                             "spec from a NEWER commit takes, so the DAG never "
                             "passes this")
    parser.add_argument("--json", action="store_true",
                        help="print the report as JSON instead of a table")
    args = parser.parse_args(argv)

    if args.force and not args.prune:
        parser.error("--force only means something together with --prune")

    import json

    try:
        result = serve(project=args.project, profiles_dir=args.profiles_dir,
                       only=args.only, dry_run=args.dry_run,
                       prune=args.prune, force_prune=args.force)
    except ServeError as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 1

    report = result["servings"]
    pruned = result["pruned"]
    kept = result["kept"]
    empty = [r["table"] for r in report if r["rows"] == 0]
    total_rows = sum(r["rows"] or 0 for r in report)
    if args.json:
        print(json.dumps({"servings": report, "empty": empty,
                          "total_rows": total_rows,
                          "pruned": pruned, "kept": kept}, indent=2))
    else:
        print(f"\n{len(report)} spec(s); {total_rows} row(s) across the served "
              f"tables" + (f"; {len(empty)} empty: {', '.join(empty)}" if empty else ""))
        if args.prune:
            print(f"{len(pruned)} left-over table(s) "
                  f"{'would be ' if args.dry_run else ''}dropped, "
                  f"{len(kept)} left alone")
    return 0


if __name__ == "__main__":
    sys.exit(main())
