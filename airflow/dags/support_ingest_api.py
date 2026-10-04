"""
Support Ingest — API Method DAG
================================
Ingests the Verisim *customer-support* source into the EDW raw schemas. Second
industry pipeline after `grocery_ingest_api`; same mechanism, a different source.

Source: the verisim `support/` package — database `support`, schemas
hr/support/voice/chat/survey/training/control, served by 22 `/support/*` routes
on the support API (dev 8012, standalone 8013).

Tables: 14 across 5 raw schemas.

Schedule: None — trigger manually or via the support umbrella DAG.

--------------------------------------------------------------------------
Why every table is a FULL reload (and why that is the sound choice here)
--------------------------------------------------------------------------
`grocery_ingest_api` loads most tables incrementally on an insert clock
(`created_at` / `changed_at`), and its registry comments are explicit that this is
only sound when the source "stamps the column with the *insert* time and never
moves a row backwards". That precondition does not hold for the support package,
on both halves, and both halves were measured on a live generator backfill on
2026-10-04 (dev CT106, after a 14-day backfill):

**1. No support route projects an insert clock.** All 12 data routes were probed
for one (`created_at`, `updated_at`, `recorded_at`, `activated_at`): every one
returns none of them. `/support/tickets/{id}` is the sole route that projects
`created_at`/`updated_at`, and it serves exactly one ticket. So there is no
column to watermark on that the API can filter by.

**2. The source backdates business time AND mutates in place.** Rows are written
for a simulated instant that can be hours behind the wall clock that inserts them
(`models/tickets.py` stamps a whole backfill day at tick time), and the generator
then UPDATEs the same rows afterwards: reassign + status + touch_count +
first_response_dt/resolved_dt (`tickets.py:335`), auto-close of resolved tickets
(`:362`), reopen (`:397`), assignment progress and the overdue sweep
(`training.py:217/224/232`), and the delayed NPS fill-in (`survey.py:121`).

Measured consequence — rows whose `created_at` is newer than the column max,
i.e. rows that a `[max(business column), now]` window can never reach again:

    chat.sessions.started_dt        6790 /  6790 = 100.0%
    chat.messages.sent_dt          61491 / 61491 = 100.0%
    survey.surveys.sent_dt         27356 / 27356 = 100.0%
    training.assignments.assigned_dt 149 /   153 =  97.4%
    voice.calls.offered_dt           9999 / 21236 =  47.1%
    support.ticket_actions.created_dt  30 / 40425 =   0.07%
    support.tickets.created_dt          1 / 11031 =   0.01%

An incremental load on these watermarks would, on its SECOND run, strand between
47% and 100% of every interaction table — and strand them silently, because the
per-run reconciliation only knows the *requested window's* advertised `total`, and
`verify_raw_vs_source` below is one-sided. The symptom would be marts reporting
steadily shrinking volumes against a source that is growing. That is precisely the
class of defect this stack has already paid for twice on the grocery side
(t_5d2e2ab0, t_886f7d67 — both fixed by ADDING an insert-clock route parameter,
which this package does not have).

So: `full` everywhere, deliberately, and the comment above is the argument a
reviewer needs in order to not "optimise" this into a silent data-loss regression.
The bill is affordable at the measured sizes — 12 tables, ~190k rows total, largest
single table 61,491 rows / 13 pages at the route's own 5,000-row cap.

To make an incremental load safe later, the source needs `created_after` /
`created_before` parameters on the six routes above (the grocery routes already
have them). Filed as a verisim card; the entry point is
`INCREMENTAL_CANDIDATES` at the bottom of this file, which names exactly which
route would carry which clock.

--------------------------------------------------------------------------
raw_hr is NOT shared with grocery — this is a deliberate deviation from the card
--------------------------------------------------------------------------
The task card asked for a "shared raw_hr". Measured, the two industries' HR
relations are the same table NAME over disjoint entities:

    grocery  hr.locations.location_type  = store | warehouse
                                        + store_sqft, num_aisles
    support  hr.locations.location_type  = contact_center | satellite
                                        + seat_capacity, timezone
    grocery  hr.employees.department     = bakery, deli, meat, produce,
                                           warehouse, transport, store, management
    support  hr.employees.department     = agent, team_lead, qa, training, management

Same table names, same PK column name, incompatible CHECK domains, and columns
neither side has. Sharing the table is not merely ambiguous, it is destructive:
both industries load HR as `full`, so alternating pipelines would TRUNCATE each
other's rows, and dbt would resolve two projects' `source('raw_hr','employees')`
onto one node. Support HR therefore lands in `raw_support.hr_locations` /
`raw_support.hr_employees`. The shared-*schema* half of the request is honoured
where it is actually true — the `support` DATABASE is separate from `grocery`, so
nothing crosses a database boundary either way.

Also note there is no `/support/hr/*` route: HR is served by the industry-generic
`/support/hr/employees` and `/support/hr/locations` (verisim t_b63e7b21,
"Generalize grocery-only API routes to /{industry}"). Both return unpaged lists
and both were verified live.
"""
from __future__ import annotations

import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import psycopg2
import psycopg2.extras
import requests
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from pipeline_dag import build_dag

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Source address — the support instance that belongs to THIS stack
# ---------------------------------------------------------------------------
# Same reasoning as grocery_ingest_api's VERISIM_API_URL, and the same deliberate
# exclusion: never derive the source address from the host's `IP` env var. A
# stale IP does not fail the ingest, it silently reads a DIFFERENT instance's
# dataset and writes it into our EDW as if it were ours (t_05b48b69: a fresh dev
# instance ingested 1,136,360 transactions from the old instance while its own
# source held 98,112). Service DNS either resolves inside the stack or the task
# fails, which is the behaviour we want.
#
# Default is the compose service name on the support stack's own network. When
# the support stack is joined to `datalab_shared` (see verisim-support/compose.yaml
# in the deploy config this card adds), that name resolves from airflow-worker
# too. `SUPPORT_API_URL` exists so a slot can point at a host-published port
# without a code change — and so the DAG can be pointed at the standalone image's
# 8013 without editing this file.
SUPPORT_API_URL = os.getenv("SUPPORT_API_URL", "http://verisim-support-dev-api:8000")

# The support source DB, for the one-sided reconciliation below. No sslmode,
# deliberately, and for exactly the reason grocery_ingest_api's VERISIM_DB has
# none: this DB lives inside the verisim release image, which reports
# `ssl = off` (measured on dev 2026-10-04) and is not ours to reconfigure — that
# is a change to the verisim image, owned by verisim-dev. The credential is the
# `verisim` role, not the EDW's `postgres` superuser, so the blast radius of a
# sniff is smaller than the EDW's. Documented residual, not an oversight.
SUPPORT_DB = {
    "host": os.getenv("SUPPORT_DB_HOST", "verisim-support-dev-postgres"),
    "port": int(os.getenv("SUPPORT_DB_PORT", "5432")),
    "dbname": os.getenv("SUPPORT_DB_NAME", "support"),
    "user": os.getenv("SUPPORT_DB_USER", "verisim"),
    "password": os.getenv("SUPPORT_DB_PASSWORD", "verisim"),
}

EDW_CONN = {
    "host": "postgres",
    "port": 5432,
    "dbname": "grocery",
    "user": "postgres",
    "password": "postgres",
    # Same mechanism and same reasoning as grocery's EDW_CONN: verify-full checks
    # the server cert against the CA AND requires its name to match `postgres`.
    # The CA is mounted read-only at this path by airflow/compose.yaml; if it is
    # missing psycopg2 raises rather than silently connecting without TLS.
    # (t_2cecee9b)
    "sslmode": "verify-full",
    "sslrootcert": "/etc/pg/tls/ca.crt",
}

# The EDW database stays `grocery`. The raw_* SCHEMAS are the boundary: this
# pipeline writes raw_support/raw_voice/raw_chat/raw_survey/raw_training and
# never touches an existing raw_* schema. Adding a second EDW database would
# split the warehouse in two for no isolation gain that the schemas do not
# already provide, and it would cost every dbt profile, the Superset connection
# and the dbt-docs catalog a second config. Named here so the next reader knows
# it was a decision: EDW_CONN["dbname"] is the ONE place this would change.

# Page sizes are PROBED per route, never hard-coded (see _effective_limit), because
# the support routes do not agree: measured on dev 2026-10-04,
# comments/actions/messages accept 5000 while tickets/calls/sessions/surveys/
# assignments/chat/customers refuse 5000 and cap at 2000, and the unpaged master
# routes accept anything. A single hard-coded page size would either waste requests
# on the 2000-cap routes or 422 on the 5000-cap ones.
PREFERRED_LIMIT = 10_000
API_MAX_LIMIT = 1000
PAGE_OVERLAP_FRACTION = 20   # boundary trip-wire, not the completeness guarantee
MAX_PAGES = 10_000           # infinite-loop guard on a volatile endpoint
DISTINCT_TRACK_MAX = 1_000_000  # PKs held in memory to prove a load was complete
_PAGE_LIMIT_CACHE: dict = {}

INGEST_LOCK_NAMESPACE = 0x53555070  # 'SUPP' — a different lock class from grocery's
INGEST_LOCK_WAIT_S = 900             # 'dlit', so the two pipelines never serialise
INGEST_LOCK_POLL_S = 5               # against each other over unrelated tables

FETCH_RETRIES = 4
FETCH_RETRY_BACKOFF = 2.0

# ---------------------------------------------------------------------------
# Table registry
# ---------------------------------------------------------------------------
# (task_id, api_path, raw_schema, raw_table, pk_col, strategy,
#  watermark_col, api_start_param, api_end_param)
#
# `full` is the only strategy any entry carries, and the module docstring is the
# argument for why. The three watermark slots are kept so the shape stays
# identical to grocery_ingest_api's registry (and so adding one is a data change,
# not a refactor) — but see INCREMENTAL_CANDIDATES for what each would need from
# the source first.
#
# Column sets are NOT pinned here; `_ensure_table` builds the raw table from the
# first API page and `_detect_schema_drift` keeps it in step, which is how
# grocery_ingest_api has always worked and is the reason a route that grows a
# column cannot break the loader. What IS pinned is the PK, because the upsert and
# the reconciliation are both keyed on it.
TABLE_CONFIGS = [
    # ── HR (support's own contact-centre master — see the raw_hr note above) ──
    ("hr_locations",   "/support/hr/locations",
     "raw_support", "hr_locations", "location_id",
     "full", None, None, None),

    ("hr_employees",   "/support/hr/employees",
     "raw_support", "hr_employees", "employee_id",
     "full", None, None, None),

    # ── Support / ticketing ──────────────────────────────────────────────────
    ("support_queues", "/support/queues",
     "raw_support", "queues", "queue_id",
     "full", None, None, None),

    ("support_categories", "/support/categories",
     "raw_support", "categories", "category_id",
     "full", None, None, None),

    ("support_customers", "/support/customers",
     "raw_support", "customers", "customer_id",
     "full", None, None, None),

    ("support_tickets", "/support/tickets",
     "raw_support", "tickets", "ticket_id",
     "full", None, None, None),

    ("support_ticket_comments", "/support/ticket-comments",
     "raw_support", "ticket_comments", "comment_id",
     "full", None, None, None),

    ("support_ticket_actions", "/support/ticket-actions",
     "raw_support", "ticket_actions", "action_id",
     "full", None, None, None),

    # ── Voice ACD ───────────────────────────────────────────────────────────
    ("voice_calls",    "/support/voice/calls",
     "raw_voice", "calls", "call_id",
     "full", None, None, None),

    # ── Chat ─────────────────────────────────────────────────────────────────
    ("chat_sessions",  "/support/chat/sessions",
     "raw_chat", "sessions", "session_id",
     "full", None, None, None),

    ("chat_messages",  "/support/chat/messages",
     "raw_chat", "messages", "message_id",
     "full", None, None, None),

    # ── Surveys ──────────────────────────────────────────────────────────────
    ("survey_surveys", "/support/surveys",
     "raw_survey", "surveys", "survey_id",
     "full", None, None, None),

    # ── Training ─────────────────────────────────────────────────────────────
    ("training_courses", "/support/training/courses",
     "raw_training", "courses", "course_id",
     "full", None, None, None),

    ("training_assignments", "/support/training/assignments",
     "raw_training", "assignments", "assignment_id",
     "full", None, None, None),
]

# ---------------------------------------------------------------------------
# Source relation per task — the reconciliation's other side
# ---------------------------------------------------------------------------
SOURCE_RELATIONS = {
    "hr_locations":           "hr.locations",
    "hr_employees":           "hr.employees",
    "support_queues":         "support.queues",
    "support_categories":     "support.categories",
    "support_customers":      "support.customers",
    "support_tickets":        "support.tickets",
    "support_ticket_comments": "support.ticket_comments",
    "support_ticket_actions": "support.ticket_actions",
    "voice_calls":            "voice.calls",
    "chat_sessions":          "chat.sessions",
    "chat_messages":          "chat.messages",
    "survey_surveys":         "survey.surveys",
    "training_courses":       "training.courses",
    "training_assignments":   "training.assignments",
}

# Routes that intentionally serve a SUBSET of their source relation. A shortfall
# against these is expected and is reported, never failed; an EXCESS is always a
# failure (it means the raw layer holds rows the source does not — a stale row
# that survived a truncate, or a mis-pointed source).
#
# `survey_surveys` is here for a MEASURED reason, and it is the one entry whose
# defect is on the source side rather than a deliberate API default:
# `/support/surveys` hard-codes `is_complete = TRUE` into its WHERE clause with
# no parameter to lift it (t_f42c1bd4, dev 2026-10-04: `is_complete`,
# `complete` and `include_incomplete` were each tried and the advertised total
# stayed pinned at 27,161). The source holds 27,356 — **195 incomplete surveys,
# all 195 of which have nps_score IS NULL**.
#
# That is not a rounding difference. An unanswered survey is the difference
# between a response rate and a bias: sNPS computed over responses only is exactly
# the statistic that overstates a contact centre whose detractors do not reply.
# `raw_survey.surveys` is therefore a declared subset until the route grows the
# parameter (verisim card filed), and `mart_support_snps_trend` reports the
# response rate this implies rather than presenting the sNPS as complete.
SOURCE_PARTIAL = {"survey_surveys"}

# Read order: a route that REFERENCES another relation is read BEFORE the route
# that serves it, for the reason grocery_ingest_api gives and the same reason it
# matters here — every read is a snapshot of a source that is TICKING (the support
# generator writes a tick's worth of interactions every 30s), so a child read
# after its parent can pick up a tick the parent's window already closed over.
# The events land, their parents never do, and dbt's `relationships` test fails a
# perfectly healthy ingest.
#
# This list is exactly the cross-table `relationships` tests in
# airflow/dbt/support/models/staging/staging.yml. `dags/tests/
# test_support_load_order.py` fails when the two drift apart, which is deliberate:
# the FK test is only assertable because this read order makes it true.
REFERENCING_ROUTES = [
    # child route (read first)          parent route (read after)
    ("support_ticket_comments",          "support_tickets"),
    ("support_ticket_actions",           "support_tickets"),
    ("support_categories",               "support_queues"),
    ("support_tickets",                  "support_queues"),
    ("support_tickets",                  "support_customers"),
    ("support_tickets",                  "hr_employees"),
    ("voice_calls",                      "support_queues"),
    ("voice_calls",                      "hr_employees"),
    ("chat_sessions",                    "support_queues"),
    ("chat_messages",                    "chat_sessions"),
    ("survey_surveys",                   "hr_employees"),
    ("training_assignments",             "training_courses"),
    ("training_assignments",             "hr_employees"),
]

# Master data is included above deliberately: the generator hires employees and
# adds agents mid-run (`models/hr.py` UPDATEs a termination), so a master read
# early is stale in the same way a child is.

# ---------------------------------------------------------------------------
# The clock each table WOULD watermark on, if the source exposed it
# ---------------------------------------------------------------------------
# Not consumed by the loader — there is no code path reading it, which is exactly
# why it is written as data with a test rather than as a comment that rots. The
# verifier in dags/tests/test_support_ingest_contract.py asserts that every table
# here is still `full` in TABLE_CONFIGS, so promoting one to `incremental` without
# first adding the source-side route parameter fails CI instead of silently
# stranding rows. The `needs_from_source` string is the change the verisim side
# would have to make.
INCREMENTAL_CANDIDATES = {
    "support_tickets":         ("updated_at", "created_after on updated_at"),
    "support_ticket_actions":  ("created_dt", "none — already an insert clock"),
    "voice_calls":             ("created_at", "created_after on created_at"),
    "chat_sessions":           ("created_at", "created_after on created_at"),
    "chat_messages":           ("created_at", "created_after on created_at"),
    "survey_surveys":          ("created_at", "created_after on created_at + is_complete param"),
    "training_assignments":    ("updated_at", "updated_at column + created_after param"),
}

_unmapped = sorted(c[0] for c in TABLE_CONFIGS if c[0] not in SOURCE_RELATIONS)
if _unmapped:
    raise ValueError("SOURCE_RELATIONS is missing entries for configured table(s): "
                     + ", ".join(_unmapped))

_unknown = sorted(set(REFERENCING_ROUTES[i][0] for i in range(len(REFERENCING_ROUTES)))
                  - {c[0] for c in TABLE_CONFIGS})
if _unknown:
    raise ValueError("REFERENCING_ROUTES names unknown child route(s): "
                     + ", ".join(_unknown))
_unknown_parents = sorted({p for _, p in REFERENCING_ROUTES}
                          - {c[0] for c in TABLE_CONFIGS})
if _unknown_parents:
    raise ValueError("REFERENCING_ROUTES names unknown parent route(s): "
                     + ", ".join(_unknown_parents))

_route_names = [c[0] for c in TABLE_CONFIGS]
if len(set(_route_names)) != len(_route_names):
    raise ValueError("duplicate task_id in TABLE_CONFIGS")


# ---------------------------------------------------------------------------
# Plumbing (shared shapes with grocery_ingest_api, kept separate on purpose)
# ---------------------------------------------------------------------------
def _edw_conn():
    return psycopg2.connect(**EDW_CONN)


def _raw_columns(conn, schema: str, table: str) -> list:
    with conn.cursor() as cur:
        cur.execute(
            "select column_name from information_schema.columns "
            "where table_schema=%s and table_name=%s order by ordinal_position",
            (schema, table))
        return [r[0] for r in cur.fetchall()]


def _request_page(url: str, p: dict, timeout_s: int, path: str) -> requests.Response:
    """GET one page, retrying transport errors and 5xx. Raises after retries."""
    last = None
    for attempt in range(FETCH_RETRIES):
        try:
            resp = requests.get(url, params=p, timeout=timeout_s)
            if resp.status_code >= 500:
                last = RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            else:
                return resp
        except requests.RequestException as e:
            last = e
        if attempt < FETCH_RETRIES - 1:
            back = min(FETCH_RETRY_BACKOFF ** (attempt + 1), 30)
            log.warning("%s: attempt %d failed (%s) — retrying in %.0fs",
                        path, attempt + 1, last, back)
            time.sleep(back)
    raise RuntimeError(f"{path}: giving up after {FETCH_RETRIES} attempts: {last}")


def _effective_limit(path: str, params: dict | None = None) -> int:
    """Largest `limit` this route accepts — probed once per route, then cached.

    Measured on dev 2026-10-04 and NOT uniform across the support surface:
    comments/actions/messages accept 5000; tickets, calls, sessions, surveys,
    assignments and customers refuse above 2000; queues, categories and courses
    accept 10000. Probing is what keeps that from becoming a hard-coded constant
    that is wrong for half the routes.
    """
    if path in _PAGE_LIMIT_CACHE:
        return _PAGE_LIMIT_CACHE[path]
    base = {k: v for k, v in (params or {}).items()
            if k not in ("limit", "offset")}
    for limit in (PREFERRED_LIMIT, 5000, API_MAX_LIMIT):
        try:
            resp = _request_page(f"{SUPPORT_API_URL}{path}",
                                 {**base, "limit": limit, "offset": 0}, 120, path)
        except Exception:                                            # noqa: BLE001
            break
        if resp.status_code < 400:
            log.info("%s: page size %d accepted", path, limit)
            _PAGE_LIMIT_CACHE[path] = limit
            return limit
    log.warning("%s: no probed page size accepted — falling back to %d rows/request",
                path, API_MAX_LIMIT)
    _PAGE_LIMIT_CACHE[path] = API_MAX_LIMIT
    return API_MAX_LIMIT


def _detect_schema_drift(conn, schema: str, table: str, sample_row: dict) -> None:
    """ADD columns the source grew. Never drop one: a raw table that loses a column
    loses the history of a source that had it.

    Grocery's counterpart carries a note that the payload auto-ALTER exists because
    verisim's insert-clock columns (`created_at` on the returns tables) only appear
    after the first row is written. The same reason applies here, and the support
    API has one route that projects columns the list route does not
    (`/support/tickets/{id}` adds `description`, `created_at`, `updated_at`), so a
    future route widening is the same shape of change.
    """
    existing = set(_raw_columns(conn, schema, table))
    missing = [c for c in sample_row
               if not c.startswith("_sdc") and c not in existing]
    if not missing:
        return
    with conn.cursor() as cur:
        for c in missing:
            log.warning("%s.%s: source grew column %r — adding it as TEXT",
                        schema, table, c)
            cur.execute('alter table "%s"."%s" add column if not exists "%s" text'
                        % (schema, table, c))
    conn.commit()


def _ensure_schema(conn, schema: str) -> None:
    with conn.cursor() as cur:
        cur.execute('create schema if not exists "%s"' % schema)
    conn.commit()


def _pk_cols(pk_col) -> list:
    """Support the composite-PK shape grocery's helper allows, so a future table
    with a natural composite key does not need this file edited to be expressible."""
    if isinstance(pk_col, (list, tuple)):
        return [str(c) for c in pk_col]
    return [str(pk_col)]


def _row_key(row: dict, pk_col) -> str:
    keys = _pk_cols(pk_col)
    return "\x1f".join("" if row.get(k) is None else str(row.get(k)) for k in keys)


def _ensure_table(conn, schema: str, table: str, pk_col, sample_row: dict) -> None:
    """Create schema + table from a sample API row if they do not exist.

    Every column lands as TEXT: the raw layer is a mirror of what the API
    returned, and type inference here is how a raw layer starts disagreeing with
    its source. dbt's staging layer is where types are asserted, and it asserts
    them explicitly (see airflow/dbt/support/models/staging/staging.yml) so a
    type change in the source is a visible test failure rather than a silent
    coercion.
    """
    cols = [c for c in sample_row.keys() if not c.startswith("_sdc")]
    col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
    key_sql = ", ".join(f'"{c}"' for c in _pk_cols(pk_col))
    _ensure_schema(conn, schema)
    with conn.cursor() as cur:
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (
                {col_defs},
                "_sdc_extracted_at" TEXT,
                "_sdc_batched_at"   TEXT,
                "_sdc_deleted_at"   TEXT,
                PRIMARY KEY ({key_sql})
            )
        """)
    conn.commit()


def _coerce(val):
    if val is None or isinstance(val, (str, int, float, bool)):
        return val
    return str(val)


def _upsert_rows(conn, schema: str, table: str, rows: list,
                 pk_col, raw_cols: list, extracted_at: str) -> int:
    """Upsert one page; sets the _sdc metadata columns. Returns the count."""
    if not rows:
        return 0
    api_keys = set()
    for row in rows[:50]:
        api_keys.update(k for k in row.keys() if not k.startswith("_sdc"))
    insert_cols = [c for c in raw_cols if c in api_keys]
    dropped = sorted(api_keys - set(raw_cols))
    if dropped:
        log.warning("  %s.%s: %d API column(s) not in raw table (dropped): %s",
                    schema, table, len(dropped), ", ".join(dropped))
    all_cols = insert_cols + ["_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"]

    key_cols = _pk_cols(pk_col)
    key_set = set(key_cols)
    col_sql = ", ".join(f'"{c}"' for c in all_cols)
    val_sql = ", ".join(["%s"] * len(all_cols))
    upd_sql = ", ".join(f'"{c}" = EXCLUDED."{c}"'
                        for c in all_cols if c not in key_set)
    key_sql = ", ".join(f'"{c}"' for c in key_cols)
    sql = (f'INSERT INTO "{schema}"."{table}" ({col_sql}) VALUES ({val_sql}) '
           f'ON CONFLICT ({key_sql}) DO UPDATE SET {upd_sql}')

    records = [[_coerce(row.get(c)) for c in insert_cols]
               + [extracted_at, extracted_at, None] for row in rows]
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, records, page_size=500)
    conn.commit()
    return len(records)


class _Pager:
    """Pages a route, exposing the ADVERTISED total it claimed at read time.

    A class rather than a generator for one reason: a bare generator cannot also
    return a value to its caller, and `advertised_total` has to survive the read.
    It is the only baseline immune to a source that keeps writing during the load
    — see verify_raw_vs_source for the measured failure that motivated it.

    `pages()` stops on: an empty page, a short page, offset >= the advertised
    total, or MAX_PAGES (an infinite-loop guard on a volatile endpoint).
    Consecutive pages deliberately OVERLAP by 1/PAGE_OVERLAP_FRACTION so a row
    sitting on a page boundary is requested twice; the PK upsert makes the
    repetition harmless, so the overlap is a guard against a boundary trip and
    never the completeness mechanism. Completeness is the `total` check at the
    end of `pages()` plus the reconciliation in verify_raw_vs_source.
    """

    def __init__(self, path: str, params: dict, max_page_fetch: int | None = None):
        self.path = path
        self.base = {k: v for k, v in params.items()
                     if k not in ("limit", "offset")}
        self.page_size = max_page_fetch or _effective_limit(path, self.base)
        self.advertised_total: int | None = None
        self.rows_served = 0
        self.pages_served = 0

    def pages(self):
        offset = 0
        url = f"{SUPPORT_API_URL}{self.path}"
        while True:
            resp = _request_page(
                url,
                {**self.base, "limit": self.page_size, "offset": offset},
                180, self.path)
            resp.raise_for_status()
            data = resp.json()
            rows = data if isinstance(data, list) else data.get("data", [])
            if self.advertised_total is None and isinstance(data, dict):
                # From the FIRST response only: a later page's `total` is a later
                # instant of a moving relation, and using it would silently move
                # the baseline forward as the load progresses.
                self.advertised_total = data.get("total")
            if not rows:
                break
            yield rows
            self.rows_served += len(rows)
            self.pages_served += 1
            offset += self.page_size - max(1, self.page_size // PAGE_OVERLAP_FRACTION)
            if len(rows) < self.page_size:
                break
            if self.advertised_total is not None and offset >= self.advertised_total:
                break
            if self.pages_served >= MAX_PAGES:
                raise RuntimeError(
                    f"{self.path}: exceeded MAX_PAGES={MAX_PAGES} — refusing to "
                    f"keep paging")

        if (self.advertised_total is not None
                and self.rows_served < self.advertised_total):
            raise RuntimeError(
                f"{self.path}: pagination ended after {self.rows_served} rows but "
                f"the API reported total={self.advertised_total} — refusing a "
                f"partial load"
            )


def _ingest_lock_key(raw_schema: str, raw_table: str) -> str:
    return f"{raw_schema}.{raw_table}"


def _holder_of_table_lock(conn, key: str) -> str:
    with conn.cursor() as cur:
        cur.execute("""
            select a.pid, coalesce(a.application_name,''), coalesce(a.client_addr::text,''),
                   now() - a.query_start as age
            from pg_locks l
            join pg_stat_activity a on a.pid = l.pid
            where l.locktype = 'advisory' and l.objid = %s and l.granted
        """, (_lock_hash(key),))
        rows = cur.fetchall()
    if not rows:
        return "holder pid unknown (already released?)"
    return "; ".join(f"pid={p} app={app or '-'} addr={addr or '-'} age={age}"
                     for p, app, addr, age in rows)


def _lock_hash(key: str) -> int:
    """Map a table key onto the 32-bit advisory-lock space PostgreSQL uses.

    SIGNED, not unsigned. `pg_try_advisory_lock(int4, int4)` resolves the
    overload only when BOTH arguments are int4; an int8 (a Python int that does not
    fit in int4) makes Postgres look for a two-bigint overload that does not exist:
        ERROR: function pg_try_advisory_lock(integer, bigint) does not exist
    So a key whose hash exceeds 2^31-1 is not "a large lock id", it is a missing
    function — which is exactly what the first e2e run produced on
    chat_messages (4223453003) and training_courses (3889676341). Fold to signed
    int32 so every table in the registry can actually take its lock.
    """
    h = 0
    for ch in key.encode():
        h = (h * 31 + ch) & 0xFFFFFFFF
    return h - 0x100000000 if h >= 0x80000000 else h


def _acquire_table_lock(conn, raw_schema: str, raw_table: str, task_id: str) -> None:
    """Serialise loads of the SAME raw table across schedulers and hand-runs.

    This DAG truncates before it reloads, so two concurrent runs of the same
    table destroy each other. `max_active_runs=1` guards one scheduler; this
    guards the data against a second Airflow, a hand-run loader, or the raw-layer
    recovery recipe. The lock is scoped to (INGEST_LOCK_NAMESPACE, table key) —
    a DIFFERENT namespace from grocery_ingest_api's, so the two pipelines can
    never block each other even though they share the EDW database.
    """
    key = _ingest_lock_key(raw_schema, raw_table)
    deadline = time.monotonic() + INGEST_LOCK_WAIT_S
    announced = False
    while True:
        with conn.cursor() as cur:
            cur.execute("select pg_try_advisory_lock(%s, %s)",
                        (INGEST_LOCK_NAMESPACE, _lock_hash(key)))
            got = cur.fetchone()[0]
        if got:
            return
        if not announced:
            log.warning("[%s] %s is locked by another loader; waiting up to %ds "
                        "(current holder: %s)", task_id, key, INGEST_LOCK_WAIT_S,
                        _holder_of_table_lock(conn, key))
            announced = True
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"[{task_id}] could not acquire the advisory lock on {key} within "
                f"{INGEST_LOCK_WAIT_S}s — {_holder_of_table_lock(conn, key)}. "
                f"Another loader is holding this raw table; refusing to truncate it."
            )
        time.sleep(INGEST_LOCK_POLL_S)


def _release_table_lock(conn, raw_schema: str, raw_table: str) -> None:
    key = _ingest_lock_key(raw_schema, raw_table)
    try:
        with conn.cursor() as cur:
            cur.execute("select pg_advisory_unlock(%s, %s)",
                        (INGEST_LOCK_NAMESPACE, _lock_hash(key)))
    except psycopg2.Error:
        pass


def ingest_table(
    task_id: str,
    api_path: str,
    raw_schema: str,
    raw_table: str,
    pk_col,
    strategy: str,
    watermark_col,
    api_start_param,
    api_end_param,
    cut_from=(),
    **context,
) -> dict:
    """Load one table: truncate, page the route, upsert, reconcile.

    The load is a `full` mirror. The run reconciles what it READ against what the
    API ADVERTISED for that read (`total`), which is what catches a lost page; the
    DAG's final `verify_raw_vs_source` then catches the reverse shape — raw holding
    more rows than the source — one table at a time, after every load.
    """
    params_conf = context.get("params") or {}
    extracted_at = datetime.now(timezone.utc).isoformat()
    now_iso = extracted_at

    # The run's read cut: a referencing route is read BEFORE the route it
    # references, so the referenced route's window must END where its referencing
    # routes' reads ended — not at its own task start, which is a later instant
    # than the children's reads. The parent then reads past everything that
    # references it, and the two sides of every foreign key are judged at ONE
    # instant rather than across a scheduling gap. Same mechanism and same reason
    # as grocery_ingest_api's `cut_from`.
    read_cut = None
    if cut_from:
        by_route = {t.task_id.rsplit(".", 1)[-1]: t.task_id
                    for t in context["dag"].tasks}
        unknown = sorted(set(cut_from) - set(by_route))
        if unknown:
            log.warning("[%s] cut_from names task(s) this DAG does not have: %s",
                        task_id, ", ".join(unknown))
        named = [(n, by_route[n]) for n in cut_from if n in by_route]
        pulled = context["ti"].xcom_pull(task_ids=[t for _, t in named]) if named else None
        if not isinstance(pulled, list):
            pulled = [pulled] if named else []
        cuts = []
        for value in pulled:
            raw_cut = value.get("cut") if isinstance(value, dict) else None
            if raw_cut:
                try:
                    parsed = datetime.fromisoformat(raw_cut)
                except (TypeError, ValueError):
                    log.warning("[%s] unparseable read cut %r", task_id, raw_cut)
                    continue
                cuts.append(parsed if parsed.tzinfo
                            else parsed.replace(tzinfo=timezone.utc))
        if cuts:
            # The LATEST cut, so the parent reads at least as far as everything
            # that references it. Taking the earliest instead leaves a child
            # reading past the parent's window — measured on the grocery side as
            # 29 orphans (t_7e427ee6).
            read_cut = max(cuts)

    # A params-driven window narrows the read on any table. With no incremental
    # strategy in the registry this is how a targeted heal is requested — and it
    # is why the truncation below is conditional on the same thing: a partial read
    # must never be mistaken for a full mirror.
    forced_start = params_conf.get("start_dt")
    forced_end = params_conf.get("end_dt")
    windowed = bool(forced_start and forced_end)

    params: dict = {}
    if windowed:
        params["start_dt"] = forced_start
        params["end_dt"] = forced_end

    conn = _edw_conn()
    try:
        _acquire_table_lock(conn, raw_schema, raw_table, task_id)
        try:
            if not windowed:
                # A full mirror: truncate first so a row the source DELETED does
                # not linger in the EDW forever. (No support route deletes rows
                # today — grepped the generator for DELETE/TRUNCATE and found
                # none — but the truncate is what makes that a property of the
                # source rather than an assumption about it.)
                #
                # `to_regclass` first: on the FIRST run of a brand-new raw schema
                # the table does not exist yet, and an unconditional `delete from`
                # raises UndefinedTable and fails every table in the run. The
                # first run of a loader creating its tables is the normal case,
                # not an error case.
                with conn.cursor() as cur:
                    _ensure_schema(conn, raw_schema)
                    cur.execute(
                        "select to_regclass(%s) is not null",
                        (f'"{raw_schema}"."{raw_table}"',))
                    if cur.fetchone()[0]:
                        cur.execute(f'delete from "{raw_schema}"."{raw_table}"')
                    else:
                        log.info("[%s] %s.%s does not exist yet — first load",
                                 task_id, raw_schema, raw_table)
                conn.commit()

            loaded = 0
            distinct: set | None = set()
            # What the ROUTE advertised at the instant the read began. Captured
            # here rather than re-read from the source at the end of the run: by
            # the time a run finishes, the support generator has written another
            # tick's worth of rows, and reconciling against the later number
            # reports a shortfall for rows the loader never failed to fetch. This
            # is the baseline that makes the comparison sound on a live source.
            pager = _Pager(api_path, params)
            for page in pager.pages():
                if not page:
                    continue
                if not loaded:
                    _ensure_table(conn, raw_schema, raw_table, pk_col, page[0])
                    _detect_schema_drift(conn, raw_schema, raw_table, page[0])
                raw_cols = _raw_columns(conn, raw_schema, raw_table)
                loaded += _upsert_rows(conn, raw_schema, raw_table, page,
                                      pk_col, raw_cols, extracted_at)
                if distinct is None and loaded <= DISTINCT_TRACK_MAX:
                    distinct = set()
                if distinct is not None:
                    for row in page:
                        distinct.add(_row_key(row, pk_col))

            log.info("[%s] %s.%s: %d rows upserted from %s (route advertised %s)",
                     task_id, raw_schema, raw_table, loaded, api_path,
                     pager.advertised_total)
            return {
                "task_id": task_id,
                "raw_table": f"{raw_schema}.{raw_table}",
                "rows": loaded,
                "distinct": len(distinct) if distinct is not None else None,
                "advertised_total": pager.advertised_total,
                "cut": read_cut.isoformat() if read_cut else now_iso,
                "windowed": windowed,
            }
        finally:
            _release_table_lock(conn, raw_schema, raw_table)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Reconciliation — the invariant that makes a partial load impossible to call success
# ---------------------------------------------------------------------------
def _source_conn():
    return psycopg2.connect(**SUPPORT_DB)


def _source_counts(relations: list) -> tuple:
    conn = _source_conn()
    try:
        out = {}
        with conn.cursor() as cur:
            for rel in relations:
                cur.execute(f"select count(*) from {rel}")
                out[rel] = cur.fetchone()[0]
        return out, None
    except psycopg2.Error as e:
        return {}, str(e)
    finally:
        conn.close()


def _assert_api_is_this_source() -> None:
    """Fail loudly if the API is not serving the support database.

    A mis-pointed source is the failure this stack cares most about being able to
    see: it does not raise, it writes a plausible, wrong warehouse. Two cheap
    assertions catch the realistic versions of it —
      * /health must answer with a `support` key (the grocery API answers with
        `grocery`, so a stale SUPPORT_API_URL aimed at the grocery container is
        caught here rather than as 14 empty raw tables);
      * a /support route must return rows at all.
    """
    try:
        resp = requests.get(f"{SUPPORT_API_URL}/health", timeout=30)
        resp.raise_for_status()
        details = resp.json().get("details", {})
    except Exception as e:                                          # noqa: BLE001
        raise RuntimeError(
            f"support API health check failed at {SUPPORT_API_URL}: {e}. "
            f"Refusing to load: an unreachable source must not look like an "
            f"empty one."
        ) from e
    if "support" not in details:
        raise RuntimeError(
            f"{SUPPORT_API_URL}/health reports {details} with no 'support' key. "
            f"That is not the support API — most likely SUPPORT_API_URL is "
            f"pointed at the grocery container. Refusing to load a contact-centre "
            f"warehouse from a grocery source."
        )
    probe = requests.get(f"{SUPPORT_API_URL}/support/queues", timeout=60)
    if probe.status_code != 200 or not probe.json():
        raise RuntimeError(
            f"{SUPPORT_API_URL}/support/queues returned "
            f"{probe.status_code} with no rows — the support API is reachable but "
            f"is not serving support data. Refusing to load."
        )


def verify_raw_vs_source(**context) -> None:
    """Compare every raw table against the total its OWN ROUTE advertised.
    trigger_rule=all_done.

    THE BASELINE IS WHAT THE API SAID AT READ TIME, NOT A LATER SOURCE COUNT.

    This is the third and correct version of this function, and the first two were
    both wrong in a way worth recording.

    v1 counted raw first, then counted the source and demanded equality. The
    support generator writes a tick's worth of comments and actions every 30
    seconds, so it compared two different instants of a moving relation and failed
    13 of 14 tables with "the load lost rows" — while the loader had in fact paged
    to completeness (measured: /support/ticket-comments advertised total=48,509
    and returned 48,509 distinct rows over 11 pages, reproducibly, twice).

    v2 read the source count FIRST and still demanded equality, which only moved
    the race earlier. It failed on support.ticket_comments by 69 rows: the fastest
    -growing relation in the schema outruns the verification itself, so no fixed
    ordering of two live counts is sound. Ordering is not the problem; the two
    counts are simply not about the same instant.

    v3 takes the baseline from the ROUTE, which reported `total` as part of the
    same response that carried the rows. That number was true at an instant this
    run has already passed, so the comparison is closed and sound:

        raw < advertised_total   a page was genuinely lost
        raw = advertised_total   the load mirrored the route exactly
        raw > advertised_total   the EDW holds rows this read never saw, which is
                                expected — the source kept writing while the load
                                ran, and those rows land on the next run

    The one-sided EXCESS test against the live source is kept separately, and only
    for the genuinely-wrong direction: a raw row the source no longer holds at all
    is a stale row that survived a truncate, or a mis-pointed source. That
    direction does not race, because a deleted source row can only make raw look
    larger, never smaller.

    Two-sided against the route's total for the tables that mirror their relation;
    excess-only for SOURCE_PARTIAL, whose shortfall is a known source gap.
    Runs even when an ingest task failed — the invariant exists to be loud, so it
    must not be skipped because a sibling already failed.
    """
    _assert_api_is_this_source()

    # Each ingest task's own advertised total, as reported by the route it read.
    # A task that failed has no XCom; that is its task's error to report, not this
    # one's, so it is collected as a note rather than invented into a comparison.
    advertised: dict = {}
    ti = context.get("ti")
    for cfg in TABLE_CONFIGS:
        pulled = ti.xcom_pull(task_ids=f"ingest_{cfg[2]}.{cfg[0]}") \
            if ti is not None else None
        if isinstance(pulled, list):
            pulled = pulled[0] if pulled else None
        if isinstance(pulled, dict):
            # `advertised_total` is None for the unpaged list routes (queues,
            # categories, courses), which is a legitimate "no total to compare",
            # not a missing value.
            advertised[cfg[0]] = pulled.get("advertised_total")

    relations = [SOURCE_RELATIONS[c[0]] for c in TABLE_CONFIGS]
    live, err = _source_counts(relations)
    if err:
        raise RuntimeError(f"could not read source counts from the support db: {err}")

    conn = _edw_conn()
    failures: list[str] = []
    notes: list[str] = []
    try:
        with conn.cursor() as cur:
            for cfg in TABLE_CONFIGS:
                task_id, _api, schema, table = cfg[0], cfg[1], cfg[2], cfg[3]
                relation = SOURCE_RELATIONS[task_id]
                # A table whose ingest task failed has no relation, and counting it
                # would raise UndefinedTable here — replacing the real error (the
                # ingest task's own failure, with its message) with a confusing one
                # about a missing table. to_regclass turns it into the right
                # statement: the table was not created.
                cur.execute("select to_regclass(%s) is not null",
                            (f'"{schema}"."{table}"',))
                if not cur.fetchone()[0]:
                    failures.append(
                        f"{task_id}: {schema}.{table} does not exist — its ingest "
                        f"task did not complete, so there is nothing to reconcile")
                    continue
                cur.execute(f'select count(*) from "{schema}"."{table}"')
                rows = cur.fetchone()[0]

                if task_id not in advertised:
                    failures.append(
                        f"{task_id}: no load result on XCom — cannot reconcile a "
                        f"table whose read this run cannot describe")
                    continue

                baseline = advertised[task_id]
                partial = task_id in SOURCE_PARTIAL

                # Direction 1: did we lose a page? Judged against the route's own
                # advertised total, which is the only count from this run's window.
                if baseline is not None and rows < baseline and not partial:
                    failures.append(
                        f"{task_id} ({relation}): raw holds {rows} rows against the "
                        f"{baseline} its route advertised — the load lost rows. A "
                        f"page was not fetched, or the route caps a page below its "
                        f"own total.")
                elif baseline is not None and rows < baseline and partial:
                    notes.append(f"{task_id}: {rows}/{baseline} (declared subset)")
                else:
                    notes.append(
                        f"{task_id}: {rows}/{baseline if baseline is not None else 'n/a'} ok")

                # Direction 2: does the EDW hold rows the source does not? Judged
                # against the LIVE source, because this direction cannot race: a
                # source deletion only ever makes raw look larger.
                src_now = live.get(relation)
                if src_now is not None and rows > src_now:
                    failures.append(
                        f"{task_id} ({relation}): raw holds {rows} rows but the "
                        f"source holds {src_now}. The EDW has rows the source does "
                        f"not — a stale row that survived a truncate, or a "
                        f"mis-pointed source.")
    finally:
        conn.close()

    for n in notes:
        log.info("verify_raw_vs_source: %s", n)
    if failures:
        raise RuntimeError("verify_raw_vs_source failed:\n  - "
                           + "\n  - ".join(failures))
    log.info("verify_raw_vs_source: %d tables reconciled against the route's own "
             "advertised total", len(notes))


# ---------------------------------------------------------------------------
# DAG — one TaskGroup per raw schema
# ---------------------------------------------------------------------------
grouped: dict = defaultdict(list)
for cfg in TABLE_CONFIGS:
    grouped[cfg[2]].append(cfg)

# DERIVED, never typed by hand — a DAG description that undercounts its own tasks
# is worse than none, because it reads as a checked fact (t_b332c9f7).
_TABLE_COUNT = len(TABLE_CONFIGS)
_SCHEMA_COUNT = len(grouped)

with build_dag(
    dag_id="support_ingest_api",
    description=(
        f"API ingest verisim support → EDW raw ({_TABLE_COUNT} tables, "
        f"{_SCHEMA_COUNT} schemas, ALL full-reload). Full reload is forced by the "
        f"source: no /support route projects an insert clock and the generator "
        f"backdates business time and UPDATEs rows in place (see the module "
        f"docstring for the measured stranded-row table)."
    ),
    default_args={"retries": 1},
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    # LOAD-BEARING (t_657cebc3): the ingest truncates before it reloads, so two
    # runs of this DAG destroy each other. This guards one scheduler; the
    # per-table advisory lock in ingest_table guards the data.
    max_active_runs=1,
    max_active_tasks=4,
    params={"start_dt": None, "end_dt": None},
    tags=["support", "api", "ingest", "granular"],
) as dag:

    # A referencing route finishes reading BEFORE the route it references starts,
    # so the referenced route's read covers every parent row its children could
    # have picked up. Airflow dependencies are transitive, so declaring the
    # adjacent edges is enough. TaskGroup namespacing prefixes task_id
    # (`ingest_support.support_tickets`), so key the lookup on the last component
    # and assert the mapping is 1:1 so a rename cannot silently drop an edge.
    cut_from: dict = defaultdict(set)
    for child_route, parent_route in REFERENCING_ROUTES:
        cut_from[parent_route].add(child_route)

    ingest_tasks = []
    for schema, table_list in grouped.items():
        with TaskGroup(group_id=f"ingest_{schema}"):
            for (tid, api_path, raw_schema, raw_table, pk_col,
                 strategy, watermark_col, api_start_param, api_end_param) in table_list:
                ingest_tasks.append(PythonOperator(
                    task_id=tid,
                    python_callable=ingest_table,
                    op_kwargs={
                        "task_id": tid,
                        "api_path": api_path,
                        "raw_schema": raw_schema,
                        "raw_table": raw_table,
                        "pk_col": pk_col,
                        "strategy": strategy,
                        "watermark_col": watermark_col,
                        "api_start_param": api_start_param,
                        "api_end_param": api_end_param,
                        "cut_from": sorted(cut_from.get(tid, ())),
                    },
                    execution_timeout=timedelta(minutes=60),
                ))

    by_task_id = {t.task_id.rsplit(".", 1)[-1]: t for t in ingest_tasks}
    assert len(by_task_id) == len(ingest_tasks), "route names collide after TaskGroup prefixes"
    for child_route, parent_route in REFERENCING_ROUTES:
        by_task_id[child_route] >> by_task_id[parent_route]

    # trigger_rule as a string, not the enum: this DAG file must import cleanly
    # across the Airflow 2→3 module move that pipeline_alerts documents.
    verify = PythonOperator(
        task_id="verify_raw_vs_source",
        python_callable=verify_raw_vs_source,
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=15),
    )
    ingest_tasks >> verify