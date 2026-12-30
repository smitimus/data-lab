"""
Support Ingest — API Method DAG
================================
Ingests the Verisim *customer-support* source into the EDW raw schemas. Second
industry pipeline after `grocery_ingest_api`; same mechanism, a different source.

Source: the verisim `support/` package — database `support`, schemas
hr/support/voice/chat/survey/training/control, served by 22 `/support/*` routes
on the support API (dev 8012, standalone 8013).

Tables: 14 across 5 raw schemas.

Schedule: None — the ONLY trigger is `support_complete_pipeline` (the umbrella:
readiness gate → this DAG → `support_dbt` → `seed_support_dashboard`, daily
04:00 UTC), which the
provisioning path arms on every slot as part of `ARMED_DAGS`. A manual
`airflow dags trigger support_ingest_api` still works and is the way to apply a
`start_dt`/`end_dt` window without the umbrella (and the umbrella forwards both
bounds too — see its BACKFILL_CONF_TEMPLATE).

--------------------------------------------------------------------------
Strategy: FULL for master data, INCREMENTAL (delta) for the six interaction routes
--------------------------------------------------------------------------
`grocery_ingest_api` loads most tables incrementally on an insert clock. The
support package could not, until verisim t_d2f7dae5: no `/support` route
projected an insert clock, the generator backdates business time AND mutates rows
in place, and a `[max(business column), now]` window was measured to strand
between 47% and 100% of every interaction table on its SECOND run (the numbers
are kept in `git log` for this file; the shape was t_51bbc12e on grocery's online
orders — an insert-clock window silently returns a row's CURRENT state and loses
every later transition).

The source now carries what a delta needs, and this loader uses it:

  * an INSERT clock on six routes — `created_at` (`TIMESTAMPTZ NOT NULL DEFAULT
    NOW()`, written by the same statement as the row), filtered by
    `created_after` / `created_before` (inclusive bounds);
  * a STATE clock on the three of them whose rows are mutated in place —
    `survey.surveys.updated_at` (a survey is inserted unanswered and ANSWERED IN
    PLACE) and `training.assignments.updated_at` (inserted `assigned`, then
    driven up the status ladder, where `overdue` carries no business timestamp
    at all). `support.tickets` already had `updated_at` and now projects it,
    with `updated_after` / `updated_before` to filter it.

So a mutable table is read in TWO passes, `created_after=<MAX(created_at)>` and
`updated_after=<MAX(updated_at)>`, each upserted by PK; an insert-once table
needs only the first. The authoritative rule, stated once:

    insert-once  -> created_after = MAX(created_at) of the last load is COMPLETE
    mutated      -> the delta is created_at >= W OR updated_at >= W

Two states make that rule uncomputable, and both are the TRANSITION case rather
than an error: the clock column is absent (the source grew it after this table
was first loaded), or it is present and every loaded row is NULL (the table was
loaded by a build whose route did not serve the clock, then promoted to
`incremental`, so `_detect_schema_drift` ALTERed the column in as a typed NULL
and every pre-promotion row kept it). Neither can yield a watermark. Both are
answered with the same move — warn, then a whole-table read, which fills the
clock and makes the NEXT run a delta. The one thing ruled out is the quiet
alternative: reading with no lower bound and calling it a delta (t_3c8e4bdd).

The rest of the registry — the 8 master tables (HR, queues, categories,
customers, ticket comments/actions, courses) — stays `full`. Nothing on those
routes projects a clock: `ticket_comments`/`ticket_actions` are append-only but
their payload carries only business time (`created_dt`), which the generator
backdates, so a watermark on it would strand exactly the rows a backfill writes
late. They are also almost the whole surface by count — `ticket_comments` 3.34M
rows and `ticket_actions` 3.29M are 96% of the 14-relation surface (route
advertised totals at the 2026-12-28 23:00 ET run; 3.35M / 3.30M at the 12-28
23:52 ET run) — and still cheap enough to re-read that a full mirror costs less
than the guard a delta would need.
Both ticket walks page by verisim's KEYSET CURSOR since t_194a7be7 (`_Pager`):
page 1 is the offset=0 page whose `total` is the completeness baseline, pages
2..N ask for rows strictly older than the last (created_dt, id) pair with
`count=false` (so `total` is omitted on later pages and nobody reads it there).
Each cursor page is one Index Scan on t_1002fa38's order indexes
(`idx_tcom_created` / `idx_tact_created`) — 2-3 ms in-DB at 1.4M and 2.8M depth
(measured on test/107, 2026-12-27), flat at any table size, and the walk needs
no page overlap (rows are strictly older than the cursor, so a head insert
cannot shift the window). The cost left is the client-side work no paging
scheme removes: ~0.72 s/page of JSON parse + EDW upsert plus ~0.2 s/page of
cursor HTTP (5,000 rows, 1.47 MB), ~0.9-1.0 s/page. Measured on test/107,
2026-12-29 manual cursor run (`manual__2026-12-29T08:27:10.607704+00:00`,
image 1.3.16): `ticket_comments` 676 pages / 665 s (11m05s) and
`ticket_actions` 667 pages / 547 s (9m07s), both `success` on `try_number=1`,
each landing exactly its first-page advertised total (3,376,809 / 3,330,370
rows landed = advertised; no overlap rows, so pages = rows/5,000 + 1 for the
partial tail). That is FLAT at any table size — the 2026-12-27 2.93M / 2.88M
surface projected 586 / 578 pages ≈ 9.2 / 8.9 min; today's larger tables are
just more 5,000-row pages
Before the cursor the same two walks ran by OFFSET: `success` on
`try_number=1` on the 12-27 and 12-28 23:00 ET scheduled nightlies at 1,377 s
then 2,943 s (`ticket_comments`, 3,118,861 -> 3,338,882 rows advertised) and
1,254 s then 2,848 s (`ticket_actions`, 3,074,993 -> 3,291,219); the 12-28 pair
ran inside the 4-walk NVMe window after a CT107 reboot, and `max_active_tasks=1`
(t_994774df) is what removes that contention on the test DAG (capped manual run
1,000 s / 952 s at 3,345,438 / 3,299,936 rows). Worst OFFSET measured = 2,943 s
= 49m03s of the 60-min `execution_timeout` (1.22x headroom), and the OFFSET page
cost grows linearly with offset, so that walk grew quadratically (the 60-min
bound again at ~8.3M rows). A support image older than 1.3.16 serves no cursor
params — `_Pager` detects the ignored params (or a 422) on the first cursor page
and falls back to the OFFSET walk, so the DAG still runs unchanged against it.
Promoting one is a data change to TABLE_CONFIGS plus the source-side route
parameter, and `dags/tests/test_support_ingest_contract.py` fails by name if a
table claims a clock its route does not serve.

--------------------------------------------------------------------------
The delta is not trusted: every load proves it landed its own window
--------------------------------------------------------------------------
A delta that loses rows is invisible to every check this stack had — the run
reconciliation only knows the *requested window's* advertised `total` (a row
never inside a window was never advertised), and `verify_raw_vs_source` fails on
EXCESS only. So the loader carries three separate proofs:

  1. per pass, the route's own advertised total must be met (`_Pager` raises);
  2. after every run, `verify_raw_vs_source` re-checks that no source row whose
     window clock is at or before this run's window end is missing from raw —
     compared on the SOURCE PKs, not counts (`_assert_window_covered`);
  3. `verify_raw_vs_source` still fails when raw holds a row the source no longer
     holds (a stale row that survived, or a mis-pointed source).

Overlap is deliberate: `created_after`/`updated_after` are INCLUSIVE in the
source, so a row sitting exactly on the watermark is re-read and re-upserted
every run. That is idempotent by PK and it is what heals a partial load left by
an earlier run.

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
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import psycopg2
import psycopg2.extras
import requests
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from pipeline_dag import build_dag

# The EDW credential/connection owner (t_e80cce98). Imported here, once, so every
# EDW connection in this DAG goes through the same resolver instead of building a
# dict — the defect this task exists for. Same path handling as
# grocery_ingest_api: `tools/` when this file is read from its bundle, the
# deployed path when a probe copy lives somewhere else.
_TOOLS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools")
if not os.path.isdir(_TOOLS_DIR):
    _TOOLS_DIR = "/opt/airflow/dags/tools"
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)
from edw import connect as edw_connect  # noqa: E402  (path set above)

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
# Default is the DEPLOY stack's compose service name — one all-in-one container
# named `verisim-support` (verisim-support/compose.yaml) that publishes the API on
# 8000 and postgres on 5432 on the same network. That stack is joined to
# `datalab_shared`, so the name resolves from airflow-worker too, and start.sh now
# brings it up before airflow (t_f335d8ce). `SUPPORT_API_URL`/`SUPPORT_DB_HOST`
# exist so a slot can point at a different stack without a code change — e.g. the
# verisim repo's own dev stack, whose services are `verisim-support-dev-api` /
# `verisim-support-dev-postgres`.
SUPPORT_API_URL = os.getenv("SUPPORT_API_URL", "http://verisim-support:8000")

# The support source DB, for the one-sided reconciliation below. No sslmode,
# deliberately, and for exactly the reason grocery_ingest_api's VERISIM_DB has
# none: this DB lives inside the verisim release image, which reports
# `ssl = off` (measured on dev 2026-10-04) and is not ours to reconfigure — that
# is a change to the verisim image, owned by verisim-dev. The credential is the
# `verisim` role, not the EDW's `postgres` superuser, so the blast radius of a
# sniff is smaller than the EDW's. Documented residual, not an oversight.
SUPPORT_DB = {
    "host": os.getenv("SUPPORT_DB_HOST", "verisim-support"),
    "port": int(os.getenv("SUPPORT_DB_PORT", "5432")),
    "dbname": os.getenv("SUPPORT_DB_NAME", "support"),
    "user": os.getenv("SUPPORT_DB_USER", "verisim"),
    "password": os.getenv("SUPPORT_DB_PASSWORD", "verisim"),
}

# The EDW database stays `grocery`. The raw_* SCHEMAS are the boundary: this
# pipeline writes raw_support/raw_voice/raw_chat/raw_survey/raw_training and
# never touches an existing raw_* schema. Adding a second EDW database would
# split the warehouse in two for no isolation gain that the schemas do not
# already provide, and it would cost every dbt profile, the Superset connection
# and the dbt-docs catalog a second config. The one place this would change is
# `dbname` in `airflow/dbt/profiles.yml`'s `support` output, which is where the
# owner below reads the connection from — never a dict in this file.
#
# There is NO local EDW dict here (t_e80cce98). This file used to carry
#     EDW_CONN = {"host": "postgres", ..., "password": "postgres", ...}
# with the published superuser literal, so the rotation of t_521f96b2 missed it
# and 20+ ingest tasks failed with `password authentication failed for user
# "postgres"`. `edw.connect()` resolves the credential from
# `airflow/dbt/profiles.yml` at run time (host/dbname/sslmode/sslrootcert
# included — verify-full still checks the cert against /etc/pg/tls/ca.crt and
# requires its name to match `postgres`, t_2cecee9b), refuses an empty
# credential before opening a socket, and is the ONE place a rotation would
# matter. A python consumer that builds its own dict is what
# `bash e2e-testing/test-edw-python-credential.sh` fails on.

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

# Routes that serve verisim's keyset cursor (t_194a7be7) and the row column that
# breaks ties on `created_dt` — the same column each route orders by. Only these
# two routes have the cursor parameters; every other route keeps the OFFSET
# walk, and a route that answers 422 (or ignores the params — an older support
# image) falls back to it too. See `_Pager`.
KEYSET_CURSOR_ID_COLS = {
    "/support/ticket-comments": "comment_id",
    "/support/ticket-actions": "action_id",
}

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
# `full` truncates and re-reads the whole table; `incremental` computes a window
# from the raw table's own MAX(watermark_col) and upserts. For an incremental
# entry the three watermark slots describe the INSERT clock (always
# `created_at`/`created_after`/`created_before` on this source); a table that is
# ALSO mutated in place names its state clock in STATE_CLOCKS below, and that is
# what makes its delta the union `created_at >= W OR updated_at >= W`.
#
# A `full` entry carries `None` in all three slots — there is no watermark to
# take, and a filled-in one would read as "this table is windowed" to the next
# reader. `test_support_ingest_contract.py` asserts the two halves agree: every
# incremental entry names a clock its route really serves, and every full entry
# names none.
#
# Column sets are NOT pinned here; `_ensure_table` builds the raw table from the
# first API page and `_detect_schema_drift` keeps it in step, which is how
# grocery_ingest_api has always worked and is the reason a route that grows a
# column cannot break the loader. That is also how `updated_at` reaches a raw
# table that predates it: the first payload carrying it ALTERs the column in.
# What IS pinned is the PK, because the upsert and the reconciliation are both
# keyed on it.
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

    # Mutated in place: assigned, first-responded, resolved, auto-closed,
    # reopened — each one a statement that bumps `updated_at`. Two passes.
    ("support_tickets", "/support/tickets",
     "raw_support", "tickets", "ticket_id",
     "incremental", "created_at", "created_after", "created_before"),

    # Append-only, and `created_dt` is business time the generator backdates —
    # full, deliberately (see the docstring's last paragraph).
    ("support_ticket_comments", "/support/ticket-comments",
     "raw_support", "ticket_comments", "comment_id",
     "full", None, None, None),

    ("support_ticket_actions", "/support/ticket-actions",
     "raw_support", "ticket_actions", "action_id",
     "full", None, None, None),

    # ── Voice ACD ───────────────────────────────────────────────────────────
    # One INSERT per call, complete when it lands (models/voice.py).
    ("voice_calls",    "/support/voice/calls",
     "raw_voice", "calls", "call_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Chat ─────────────────────────────────────────────────────────────────
    ("chat_sessions",  "/support/chat/sessions",
     "raw_chat", "sessions", "session_id",
     "incremental", "created_at", "created_after", "created_before"),

    ("chat_messages",  "/support/chat/messages",
     "raw_chat", "messages", "message_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Surveys ──────────────────────────────────────────────────────────────
    # Inserted unanswered, ANSWERED IN PLACE (survey.py sets responded_dt /
    # nps_score / is_complete in one UPDATE) — so both clocks, and both halves
    # of the is_complete partition (SELECTOR_PASSES below) to mirror the whole
    # relation rather than the respondent subset the route defaults to.
    ("survey_surveys", "/support/surveys",
     "raw_survey", "surveys", "survey_id",
     "incremental", "created_at", "created_after", "created_before"),

    # ── Training ─────────────────────────────────────────────────────────────
    ("training_courses", "/support/training/courses",
     "raw_training", "courses", "course_id",
     "full", None, None, None),

    # Inserted `assigned`, then driven up the ladder in place. `overdue` is a
    # state with no business timestamp of its own, so `updated_at` is the only
    # clock that can report it.
    ("training_assignments", "/support/training/assignments",
     "raw_training", "assignments", "assignment_id",
     "incremental", "created_at", "created_after", "created_before"),
]

# ---------------------------------------------------------------------------
# The state clock, for the routes whose rows are mutated in place
# ---------------------------------------------------------------------------
# task_id -> (column, filter-start param, filter-end param). An entry here turns
# a table's delta into a SECOND read pass on top of its insert-clock pass:
#
#     created_after=<MAX(created_at)>   an insert is caught even if the row is
#                                       updated before the next run
#     updated_after=<MAX(updated_at)>   a transition on a row the watermark has
#                                       already passed is caught at all
#
# Neither pass alone is complete for a mutable table: the insert clock returns a
# row's CURRENT state (so a resolve/answer/assignment transition never arrives),
# and the state clock alone would miss a row inserted and updated between two
# runs only if its updated_at were <= the previous MAX — impossible for a server
# clock, but the insert pass costs one request and removes the argument.
#
# The watermark each pass takes is its OWN column's MAX from the raw table: the
# two clocks are not interchangeable. Both are server clocks, so a run's window
# end is `now` (or the read cut), never a business instant.
STATE_CLOCKS = {
    "support_tickets":       ("updated_at", "updated_after", "updated_before"),
    "survey_surveys":        ("updated_at", "updated_after", "updated_before"),
    "training_assignments":  ("updated_at", "updated_after", "updated_before"),
}

# ---------------------------------------------------------------------------
# Routes that serve a PARTITION of their relation, read once per selector
# ---------------------------------------------------------------------------
# `/support/surveys` answers only RESPONDED surveys by default (`is_complete=true`,
# the behaviour it had before t_d2f7dae5) and the sent-and-never-answered half on
# `is_complete=false`. The two halves partition the table, so the loader reads
# both and raw_survey.surveys mirrors the relation exactly — which is what makes
# the response rate a measured denominator instead of a bound on missing rows.
#
# Each selector is fetched with the same window in the same pass; the PK upsert
# makes a row that flips halves (unanswered -> answered) a single-row update
# rather than a duplicate.
#
# The values are STRINGS because they go straight into a query string.
SELECTOR_PASSES = {
    "survey_surveys": (("responded", {"is_complete": "true"}),
                       ("unanswered", {"is_complete": "false"})),
}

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

# Routes that intentionally serve a SUBSET of their source relation. This set is
# EMPTY, and it is kept because the reconciliation reads it: a shortfall against
# an entry here would be reported, never failed.
#
# It held exactly one member until verisim t_d2f7dae5: `/support/surveys`
# hard-coded `is_complete = TRUE` with no parameter to lift it, so raw_survey
# held 27,161 of 27,356 surveys and every one of the 195 missing rows was an
# unanswered survey (measured on dev 2026-10-04). The route now takes
# `is_complete`, and SELECTOR_PASSES reads both halves, so `survey_surveys`
# mirrors its relation and belongs here no more.
#
# An entry may only be added with a measurement and the route parameter that
# causes it; a shortfall on an incremental table is legal only as LAG (rows above
# the window) and is proven row-for-row by `_assert_window_covered`, not excused
# here.
SOURCE_PARTIAL: set = set()


# Read order: a route that REFERENCES another relation is read BEFORE the route
# that serves it, for the reason grocery_ingest_api gives and the same reason it
# matters here — every read is a snapshot of a source that is TICKING (the support
# generator writes a tick's worth of interactions every 30s), so a child read
# after its parent can pick up a tick the parent's window already closed over.
# The events land, their parents never do, and dbt's `relationships` test fails
# a perfectly healthy ingest.
#
# The cut each route reports is the instant its own reads ENDED, never its task
# start (see `ingest_table`): a child read that STARTED at T can still page rows
# the source writes after T — page 1 runs a COUNT(*) over 3.5M rows first
# (~20 s) — so a parent window ending at T excludes a parent row the child's
# pages landed. Before t_b3f4b7b8 the cut WAS the task start, and a ticket plus
# its two actions written inside that ~22 s window left 2 orphan
# `raw_support.ticket_actions` rows on test/107 and reddened
# `dbt_test_staging` on `relationships_stg_support_ticket_actions_ticket_id`.
#
# This list is every cross-table `relationships` test in
# airflow/dbt/support/models/staging/staging.yml, plus the two `survey.surveys`
# foreign keys that `stg_support_surveys` projects and the yml does not test
# (customer_id -> support.customers, agent_id -> hr.employees; verisim
# support/generator/schema.sql:234-235). `dags/tests/
# test_support_load_order.py` fails when the list and the suite drift apart in
# EITHER direction, which is deliberate: the FK test is only assertable because
# this read order makes it true. It also holds each source-FK credit to the
# column the child model exposes (checks 1b/1c/1g), so an edge nothing asserts
# cannot become a standing exemption. Before t_e2095aa8 this comment named that
# test and the test did not exist anywhere — while suite edges were already
# undeclared.
REFERENCING_ROUTES = [
    # child route (read first)          parent route (read after)
    ("support_ticket_comments",          "support_tickets"),
    ("support_ticket_comments",          "hr_employees"),
    ("support_ticket_actions",           "support_tickets"),
    ("support_ticket_actions",           "hr_employees"),
    ("support_categories",               "support_queues"),
    ("support_tickets",                  "support_queues"),
    ("support_tickets",                  "support_customers"),
    ("support_tickets",                  "hr_employees"),
    ("voice_calls",                      "support_queues"),
    ("voice_calls",                      "hr_employees"),
    ("chat_sessions",                    "support_queues"),
    ("chat_sessions",                    "hr_employees"),
    ("chat_messages",                    "chat_sessions"),
    ("chat_messages",                    "hr_employees"),
    ("survey_surveys",                   "hr_employees"),
    ("survey_surveys",                   "support_customers"),
    ("hr_employees",                     "hr_locations"),
    ("training_assignments",             "training_courses"),
    ("training_assignments",             "hr_employees"),
]

# Master data is included above deliberately: the generator hires employees and
# adds agents mid-run (`models/hr.py` UPDATEs a termination), so a master read
# early is stale in the same way a child is.

# ---------------------------------------------------------------------------
# What each remaining `full` table would need from the source to go incremental
# ---------------------------------------------------------------------------
# Not consumed by the loader, which is exactly why it is written as data with a
# test rather than as a comment that rots: the verifier in
# dags/tests/test_support_ingest_contract.py asserts that every table here is
# still `full` in TABLE_CONFIGS, so promoting one without first adding the
# source-side route parameter fails CI instead of silently stranding rows.
# `needs_from_source` is the change verisim would have to make.
INCREMENTAL_CANDIDATES = {
    "support_ticket_comments": ("created_at", "created_after on created_at (payload projects created_dt only)"),
    "support_ticket_actions":  ("created_at", "created_after on created_at (payload projects created_dt only)"),
}

for _tid, (_clock, _start, _end) in STATE_CLOCKS.items():
    _cfg = {c[0]: c for c in TABLE_CONFIGS}.get(_tid)
    if _cfg is None:
        raise ValueError(f"STATE_CLOCKS names {_tid!r}, which TABLE_CONFIGS does not declare")
    if _cfg[5] != "incremental":
        raise ValueError(
            f"{_tid!r} declares a state clock ({_clock}) but its strategy is "
            f"{_cfg[5]!r}; a state clock only means anything for an incremental load")
    if _start != "updated_after" or _end != "updated_before":
        raise ValueError(
            f"STATE_CLOCKS[{_tid!r}] must filter the state clock with "
            f"updated_after/updated_before, got {_start!r}/{_end!r} — the source "
            f"filter is `{_clock} >=` on exactly those two parameters")

for _tid, _passes in SELECTOR_PASSES.items():
    if _tid not in {c[0] for c in TABLE_CONFIGS}:
        raise ValueError(f"SELECTOR_PASSES names {_tid!r}, which TABLE_CONFIGS does not declare")
    if not _passes or any(not isinstance(p, dict) or not p for _, p in _passes):
        raise ValueError(f"SELECTOR_PASSES[{_tid!r}] must be a non-empty tuple of (label, params)")

_full_with_clock = sorted(c[0] for c in TABLE_CONFIGS
                          if c[5] == "full" and any(c[6:9]))
if _full_with_clock:
    raise ValueError("full-reload table(s) name a watermark, which reads as windowed: "
                     + ", ".join(_full_with_clock))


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
    """The EDW connection, from the one owner (t_e80cce98).

    Was `psycopg2.connect(**EDW_CONN)` with the published literal in the dict.
    `edw.connect()` renders the credential from `airflow/dbt/profiles.yml`, keeps
    the verify-full TLS pair, and raises `EdwCredentialError` naming
    `POSTGRES_PASSWORD` before a socket is opened when it is unset.
    """
    return edw_connect()


def _raw_columns(conn, schema: str, table: str) -> list:
    with conn.cursor() as cur:
        cur.execute(
            "select column_name from information_schema.columns "
            "where table_schema=%s and table_name=%s order by ordinal_position",
            (schema, table))
        return [r[0] for r in cur.fetchall()]


def _clock_watermarks(conn, schema: str, table: str, clocks: list) -> tuple:
    """`(row count, {clock: MAX(clock) or None})` for a loaded raw table, one query.

    Both numbers come from the SAME scan on purpose: "does this table hold rows"
    and "does this clock carry any value" have to describe one instant, because
    the pair decides whether a delta is computable at all (t_3c8e4bdd).

    The watermark is returned as text, not parsed: the source filters on
    `>=`/`<=` against a timestamptz, and handing back the stored ISO string keeps
    the comparison in the source's own clock and timezone offset rather than
    round-tripping it through this process's locale. The raw layer stores every
    column as TEXT, so the MAX is cast back to timestamptz for the comparison —
    sound only because the source's serialisation is ISO-8601 with a fixed width,
    which is the same assumption the staging layer makes when it casts. A NULL
    means "no watermark on this clock", and the caller decides what that means
    for its table.
    """
    cols = ", ".join(f'max("{c}"::timestamptz)' for c in clocks)
    with conn.cursor() as cur:
        cur.execute(f'select count(*), {cols} from "{schema}"."{table}"')
        row = cur.fetchone()
    values = {}
    for i, clock in enumerate(clocks, start=1):
        value = row[i]
        values[clock] = value.isoformat() if value is not None else None
    return row[0], values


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

    Two page walks, chosen per route:

      * KEYSET (the two ticket routes, `KEYSET_CURSOR_ID_COLS`, verisim
        t_194a7be7): page 1 is the plain `limit=<page_size>&offset=0` request
        (its `total` becomes `advertised_total`); pages 2..N send
        `created_before` + `created_before_id` from the previous response with
        `count=false`, so the query is `(created_dt, <id>) < ($dt, $id)` at
        OFFSET 0 — one Index Scan, flat 2-3 ms in-DB at 1.4M and 2.8M depth
        (measured on test/107, 2026-12-27) instead of the OFFSET walk's
        linear-in-offset per-page cost. A keyset walk needs NO page overlap:
        every page is strictly older than the cursor, so a row prepended while
        the walk runs cannot shift the window.
      * OFFSET (every other route, and the fallback when the cursor params are
        not served — an older support image answers 200 and ignores them, a
        route that knows them answers 422): `offset += page_size -
        page_size // PAGE_OVERLAP_FRACTION`, so consecutive pages OVERLAP by
        250 rows; a row sitting on a page boundary is requested twice, and the
        PK upsert makes the repetition harmless.

    `count=false` on the keyset pages makes the route skip its per-page
    `COUNT(*)` and OMIT `total` from the envelope — which is why
    `advertised_total` is read from the FIRST page only (never off a later
    page, where on a moving relation it would also be a later instant).

    `pages()` stops on: an empty page, a short page, or MAX_PAGES (an
    infinite-loop guard on a volatile endpoint). It deliberately does NOT stop
    when the offset reaches the FIRST page's `total` (t_f7698f0e, measured on
    prod/109 2026-12-19): these routes page a MOVING list — `ORDER BY created_dt
    DESC, comment_id DESC` — so a live generator prepends rows while the walk is
    in progress, and stopping at the first `total` left the TAIL (its OLDEST
    rows) beyond the cutoff: raw landed fewer rows than advertised and
    `verify_raw_vs_source` failed direction 1. Walking to the list's own end (a
    short page) reads them. `advertised_total` is still exposed as the
    completeness baseline (raw >= total = no lost page); it is just not a stop
    bound.

    Cost (test/107, 2026-12-29 manual cursor run): the keyset walk is FLAT at
    any table size — `ticket_comments` 676 pages / 665 s (11m05s) at 3.38M rows
    and `ticket_actions` 667 pages / 547 s (9m07s) at 3.33M rows, both on try 1,
    each landing exactly its first-page advertised total with NO overlap rows
    (pages = rows/5,000). The OFFSET walk of the same tables measured 1,377 s
    then 2,943 s (comments) and 1,254 s then 2,848 s (actions) on the 12-27 /
    12-28 23:00 ET scheduled nightlies and grew with the square of the table
    size (60-min `execution_timeout` again at ~8.3M rows). The remaining
    ~0.9-1.0 s/page is client parse + EDW upsert (~0.72 s, unchanged by paging)
    plus ~0.2 s of cursor HTTP for a 5,000-row / 1.47 MB page.
    """

    def __init__(self, path: str, params: dict, max_page_fetch: int | None = None):
        self.path = path
        self.base = {k: v for k, v in params.items()
                     if k not in ("limit", "offset")}
        self.page_size = max_page_fetch or _effective_limit(path, self.base)
        self.advertised_total: int | None = None
        self.rows_served = 0
        self.pages_served = 0
        self.walk_mode = "offset"     # becomes "keyset" once a cursor page is served
        self.cursor_id_col = KEYSET_CURSOR_ID_COLS.get(path)

    def pages(self):
        offset = 0
        cursor = None                 # (created_before, created_before_id)
        can_cursor = bool(self.cursor_id_col)
        url = f"{SUPPORT_API_URL}{self.path}"
        while True:
            use_cursor = cursor is not None
            if use_cursor:
                # Pages 2..N of a keyset walk: rows strictly older than the last
                # cursor row. `offset=0` is tolerated beside a cursor (a non-zero
                # offset is a 422); count=false skips the route's COUNT(*) and
                # omits `total` — advertised_total is already taken from page 1.
                req = {**self.base, "limit": self.page_size, "offset": 0,
                       "count": "false",
                       "created_before": cursor[0],
                       "created_before_id": cursor[1]}
            else:
                req = {**self.base, "limit": self.page_size, "offset": offset}
            resp = _request_page(url, req, 180, self.path)
            if use_cursor and resp.status_code == 422:
                log.warning("%s: route rejected the keyset cursor params (HTTP 422)"
                            " — falling back to the OFFSET walk for the rest of "
                            "this read", self.path)
                can_cursor = False
                cursor = None
                continue
            resp.raise_for_status()
            data = resp.json()
            if use_cursor:
                if not isinstance(data, dict) or "next_created_before" not in data:
                    # An older support image (before verisim t_194a7be7) declares
                    # no cursor params and ignores unknown query params: the
                    # request above came back as an OFFSET page at offset 0 — the
                    # first page again. Discard it and resume the OFFSET walk.
                    log.warning("%s: route ignored the keyset cursor params (no "
                                "next_created_before in the envelope) — falling "
                                "back to the OFFSET walk for the rest of this read",
                                self.path)
                    can_cursor = False
                    cursor = None
                    continue
                rows = data.get("data", [])
                self.walk_mode = "keyset"
            else:
                rows = data if isinstance(data, list) else data.get("data", [])
                if (self.advertised_total is None and self.pages_served == 0
                        and isinstance(data, dict)):
                    # From the FIRST response only: a later page's `total` is a
                    # later instant of a moving relation, and on a keyset page
                    # (`count=false`) it is absent altogether.
                    self.advertised_total = data.get("total")
            if not rows:
                break
            yield rows
            self.rows_served += len(rows)
            self.pages_served += 1
            if len(rows) < self.page_size:
                break
            if use_cursor:
                nxt = (data.get("next_created_before"),
                       data.get("next_created_before_id"))
                if nxt[0] is None or nxt[1] is None:
                    break
                if nxt == cursor:
                    raise RuntimeError(
                        f"{self.path}: keyset cursor did not advance ({nxt!r}) — "
                        f"refusing to re-read the same page")
                cursor = nxt
            else:
                offset += self.page_size - max(
                    1, self.page_size // PAGE_OVERLAP_FRACTION)
                if can_cursor:
                    last = rows[-1]
                    if (isinstance(last, dict)
                            and last.get("created_dt") is not None
                            and last.get(self.cursor_id_col) is not None):
                        cursor = (last["created_dt"], last[self.cursor_id_col])
                    else:
                        can_cursor = False
                        log.warning("%s: last row carries no created_dt/%s — "
                                    "staying on the OFFSET walk for the rest of "
                                    "this read", self.path, self.cursor_id_col)
            if self.pages_served >= MAX_PAGES:
                raise RuntimeError(
                    f"{self.path}: exceeded MAX_PAGES={MAX_PAGES} — refusing to "
                    f"keep paging")

        log.info("%s: walked %d page(s), %d row(s) (%s walk) against route "
                 "advertised total %s", self.path, self.pages_served,
                 self.rows_served, self.walk_mode, self.advertised_total)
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

    A `full` load truncates before it reloads, and a delta load's window must not
    be read by two writers at once either: two concurrent runs of the same table
    would each compute a watermark from a table the other is filling, and the
    second would re-read a window the first is still writing. `max_active_runs=1`
    guards one scheduler; this guards the data against a second Airflow, a
    hand-run loader, or the raw-layer recovery recipe. The lock is scoped to
    (INGEST_LOCK_NAMESPACE, table key) — a DIFFERENT namespace from
    grocery_ingest_api's, so the two pipelines can never block each other even
    though they share the EDW database.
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
    """Load one table: `full` truncates and re-reads, `incremental` takes a delta.

    A `full` load is a mirror: truncate, page the whole route, upsert. Its
    completeness is the route's advertised `total` for that read.

    An `incremental` load reads ONE PASS PER CLOCK — the insert clock always, and
    the state clock as well when STATE_CLOCKS names one — each over the window
    `[MAX(<that clock>) in raw, <run end>]`, with a SELECTOR_PASSES split read
    inside each window where the route serves a partition. Nothing is truncated:
    the raw table is the accumulated history and the delta is the only thing
    fetched. Every pass still reconciles against its own window's advertised
    total, and `verify_raw_vs_source` then proves the union landed (see
    `_assert_window_covered`).

    The delta's window end is the run's read cut when a referencing route
    reported one, so a row written after a child's read cannot be loaded as a
    parent that child never saw.

    What this load REPORTS as its own `cut` is the instant its reads ENDED —
    captured after the last page response of its last pass — never its task
    start. A task that starts at T can still be paging rows the source writes
    after T: a full route's page 1 runs its `COUNT(*)` first (~20 s over the
    3.5M-row ticket tables) and its keyset walk then returns rows committed
    after that, so a cut of T under-bounds the rows the route actually landed.
    A referencing route that windowed to T left a ticket created in that gap
    outside the parent while the child's page 1 carried its rows — 2 orphan
    `ticket_actions` rows and a red `relationships` test (t_b3f4b7b8). The read
    END is also after the FIRST page query, so the bound can never precede it.
    """
    params_conf = context.get("params") or {}
    task_start = datetime.now(timezone.utc)
    extracted_at = task_start.isoformat()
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
        else:
            log.warning(
                "[%s] none of %s returned a read cut — this window ends at this "
                "task's own start instead, so a row written between their reads "
                "and this one can be loaded as a parent whose child read never "
                "saw it", task_id, ", ".join(cut_from))

    run_end = read_cut.isoformat() if read_cut else now_iso

    # A params-driven window widens or narrows the read on any table. On a `full`
    # table it selects a slice of business time; on an incremental table it
    # REPLACES the watermark window (a heal, or a first load with a known start).
    # Either way the truncation below stays conditional on it: a partial read must
    # never be mistaken for a full mirror.
    forced_start = params_conf.get("start_dt")
    forced_end = params_conf.get("end_dt")
    windowed = bool(forced_start and forced_end)

    conn = _edw_conn()
    try:
        _acquire_table_lock(conn, raw_schema, raw_table, task_id)
        try:
            _ensure_schema(conn, raw_schema)
            raw_cols = _raw_columns(conn, raw_schema, raw_table)
            table_exists = bool(raw_cols)
            clocks = [c for c in (watermark_col,
                                  (STATE_CLOCKS.get(task_id) or (None,))[0]) if c]
            # A table that predates a clock column cannot yield a watermark on it.
            # That is the transition case (the source grew `updated_at` and this
            # is the first run to see it): there is no delta to compute, so the
            # load is a whole-table read, which both fills the column and proves
            # the mirror. Same reasoning as grocery_ingest_api's
            # missing-watermark branch, except that here a full read is affordable
            # and a bounded fallback window is not worth the risk of stranding
            # history that sits outside it.
            missing_clocks = [c for c in clocks if c not in raw_cols]
            # A clock column can EXIST and still carry no value. A raw table
            # loaded by a build whose route did not serve the clock gets the
            # column ALTERed in as a typed NULL by `_detect_schema_drift`, and
            # every pre-promotion row keeps its NULL — so MAX(<clock>) is NULL
            # while the table holds thousands of rows. That is the same "there is
            # no watermark to delta from" state as a missing column, reached from
            # the other side, and it is a state the load itself must heal: it
            # cannot compute a delta, and refusing to run leaves the table
            # unhealable forever (measured on dev CT106, the first run of this
            # DAG, manual_t_e2095aa8_ingest: five of the six incremental routes
            # failed on both attempts, chat_sessions upstream_failed at try 0
            # behind chat_messages, and verify_raw_vs_source ran and failed).
            #
            # Both cases take the whole-table read below. What must NOT happen is
            # a delta from the beginning of time: an absent `created_after` is an
            # unbounded read reported as a delta, which looks like a clean run.
            watermarks: dict = {}
            blocked_clocks: list = []
            raw_rows = 0
            if (strategy == "incremental" and table_exists
                    and not windowed and not missing_clocks):
                raw_rows, watermarks = _clock_watermarks(
                    conn, raw_schema, raw_table, clocks)
                blocked_clocks = [c for c in clocks if watermarks[c] is None]
            delta = (strategy == "incremental" and table_exists
                     and not windowed and not missing_clocks
                     and not blocked_clocks)
            if missing_clocks and table_exists:
                log.warning(
                    "[%s] %s.%s has rows but not the clock column(s) %s — this is "
                    "the first run after the source grew them, so the load is a "
                    "whole-table read (nothing to watermark on yet)",
                    task_id, raw_schema, raw_table, ", ".join(missing_clocks))
            elif blocked_clocks:
                # Say which of the two shapes it is, because they need different
                # follow-up: an EMPTY table is just a first load, whereas rows
                # whose every value is NULL mean a build that did not serve the
                # clock wrote this table before it was promoted to incremental.
                log.warning(
                    "[%s] %s.%s holds %d row(s) but MAX(%s) is NULL — the loaded "
                    "rows carry no value on this clock (%s), so there is no "
                    "watermark to delta from. This is a transition case too: the "
                    "load is a whole-table read, which fills the clock and makes "
                    "the next run a delta",
                    task_id, raw_schema, raw_table, raw_rows,
                    "/".join(blocked_clocks),
                    "every row is NULL — a pre-promotion load did not serve it"
                    if raw_rows else "the table is empty")

            if not delta:
                # Whole-table read: truncate first so a row the source DELETED
                # does not linger in the EDW forever, then page everything.
                # `to_regclass` first: on the FIRST run of a brand-new raw schema
                # the table does not exist yet, and an unconditional `delete from`
                # raises UndefinedTable and fails every table in the run.
                with conn.cursor() as cur:
                    cur.execute(
                        "select to_regclass(%s) is not null",
                        (f'"{raw_schema}"."{raw_table}"',))
                    if cur.fetchone()[0]:
                        cur.execute(f'delete from "{raw_schema}"."{raw_table}"')
                    else:
                        log.info("[%s] %s.%s does not exist yet — first load",
                                 task_id, raw_schema, raw_table)
                conn.commit()
                passes = [{"label": "full",
                           "params": ({api_start_param: forced_start,
                                       api_end_param: forced_end}
                                      if windowed else {}),
                           "clock": None,
                           "start": forced_start if windowed else None}]
            else:
                passes = []
                state = STATE_CLOCKS.get(task_id)
                clock_specs = [(watermark_col, api_start_param, api_end_param)]
                if state:
                    clock_specs.append(state)
                for clock, start_param, end_param in clock_specs:
                    # Present by construction: `blocked_clocks` (an absent
                    # watermark) would have sent this table down the whole-table
                    # read above, so a KeyError here is a broken invariant, not a
                    # data state.
                    wm = watermarks[clock]
                    passes.append({"label": clock,
                                    "params": {start_param: wm, end_param: run_end},
                                    "clock": clock,
                                    "start": wm})

            # Windows are per pass; selectors fan out INSIDE a window, because a
            # partition read is still the same window (`is_complete` is not a
            # time bound). A route with no selector is one pass per window.
            selectors = SELECTOR_PASSES.get(task_id, (("all", {}),))
            loaded = 0
            prepared = False
            advertised = {}
            window_starts = []
            for spec in passes:
                for label, selector in selectors:
                    params = {**spec["params"], **selector}
                    pass_label = (f'{spec["label"]}/{label}' if len(selectors) > 1
                                  else spec["label"])
                    pager = _Pager(api_path, params)
                    written = 0
                    distinct: set | None = set()
                    for page in pager.pages():
                        if not page:
                            continue
                        if not prepared:
                            if not table_exists:
                                _ensure_table(conn, raw_schema, raw_table, pk_col, page[0])
                                table_exists = True
                                log.info("[%s] created table %s.%s", task_id,
                                         raw_schema, raw_table)
                            # One call per run: a route's payload shape cannot
                            # change mid-pass, and this is what ALTERs a clock
                            # column into a raw table that predates it.
                            _detect_schema_drift(conn, raw_schema, raw_table, page[0])
                            raw_cols = _raw_columns(conn, raw_schema, raw_table)
                            prepared = True
                        written += _upsert_rows(conn, raw_schema, raw_table, page,
                                                pk_col, raw_cols, extracted_at)
                        if distinct is not None:
                            for row in page:
                                distinct.add(_row_key(row, pk_col))
                            if len(distinct) > DISTINCT_TRACK_MAX:
                                distinct = None
                                log.warning("[%s] more than %d distinct keys — "
                                            "stopping the landed-row check for this "
                                            "pass", task_id, DISTINCT_TRACK_MAX)
                    advertised[pass_label] = pager.advertised_total
                    landed = len(distinct) if distinct is not None else written
                    if (pager.advertised_total is not None
                            and landed < pager.advertised_total):
                        # `_Pager.pages()` raises on this before returning; stated
                        # again here because a delta's window is the only place a
                        # lost page can hide — the accumulated raw table cannot
                        # show it.
                        raise RuntimeError(
                            f"[{task_id}] {pass_label}: {landed} distinct rows "
                            f"landed against the route's advertised "
                            f"{pager.advertised_total} for this window — refusing "
                            f"to report a partial delta as success")
                    log.info("[%s] %s.%s [%s]: %d rows upserted from %s "
                             "(route advertised %s over %s)",
                             task_id, raw_schema, raw_table, pass_label, written,
                             api_path, pager.advertised_total,
                             ", ".join(f"{k}={v}" for k, v in params.items()))
                    loaded += written
                    if spec["start"]:
                        window_starts.append(spec["start"])

            # The instant this route's reads ENDED — after the last page response
            # of the last pass (the loop above is the only thing that talks to
            # the source). This is the `cut` the route hands to the routes that
            # reference it (`cut_from`), and it is never earlier than its own
            # task start (window_end above may be). Mathematically it is the
            # only sound upper bound on the rows this load landed: page 1 is not
            # the newest PAGE — the ticket walks page by backdated business time
            # (`created_dt`), so a row inserted while the walk runs can be served
            # on a later page with an insert clock later than page 1's response.
            # A cut stamped at task start preceded both.
            read_end = datetime.now(timezone.utc)

            return {
                "task_id": task_id,
                "raw_table": f"{raw_schema}.{raw_table}",
                "rows": loaded,
                "strategy": strategy,
                "delta": delta,
                "clock_columns": clocks,
                "windows": {p["label"]: p["start"] for p in passes},
                "window_start": min(window_starts) if window_starts else None,
                "window_end": run_end,
                "advertised_total": (None if delta else advertised.get("full")),
                "advertised": advertised,
                "cut": read_end.isoformat(),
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


def _raw_pks(conn, schema: str, table: str, pk_col) -> set:
    cols = _pk_cols(pk_col)
    if len(cols) != 1:
        raise RuntimeError(
            f"_raw_pks assumes a single-column key; {schema}.{table} declares "
            f"{cols}. Extend the window guard before registering a composite key.")
    with conn.cursor() as cur:
        cur.execute(f'select "{cols[0]}" from "{schema}"."{table}"')
        return {str(r[0]) for r in cur.fetchall()}


def _source_window_pks(relation: str, pk_col: str, clock_cols: list,
                       window_end: str) -> set:
    """Primary keys of `relation` whose WINDOW clock is at or before `window_end`.

    The clock set is the tables' own pass clocks: `created_at` for an insert-once
    route, `created_at`/`updated_at` for a mutated one. `>=`/`<=` are inclusive on
    the source, so `<= window_end` is exactly the set this run could have seen.
    """
    cond = " or ".join(f"{c} <= %s" for c in clock_cols)
    conn = _source_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"select {pk_col}::text from {relation} where {cond}",
                        [window_end] * len(clock_cols))
            return {r[0] for r in cur.fetchall()}
    finally:
        conn.close()


def _assert_window_covered(task_id: str, relation: str, pk_col: str,
                           clock_cols: list, window_end: str,
                           conn, schema: str, table: str) -> tuple:
    """Prove no source row inside this run's window is missing from raw.

    THIS IS THE GUARD A DELTA NEEDS AND DID NOT HAVE.
    A full reload cannot lose a row silently: it truncates and re-reads, so a
    lost page shows up as a shortfall against the route's advertised total. A
    delta can: the row was inside a window nobody re-reads, so no later run
    revisits it, and the accumulated raw table cannot show what it never held.
    `verify_raw_vs_source`'s count comparison is no help either — the window's
    advertised total was met, and the raw total legitimately differs from the
    source total by whatever landed after the window closed.

    So the comparison is on KEYS, against the source itself, bounded by this
    run's own window end: every source row whose clock is at or before that
    instant must already be in raw. Rows written after it are LAG, which the next
    run takes.

    Returns (checked, missing_examples) so the caller can report how much it
    looked at — a "0 missing" from an empty set is not evidence.
    """
    src = _source_window_pks(relation, pk_col, clock_cols, window_end)
    raw = _raw_pks(conn, schema, table, pk_col)
    missing = sorted(src - raw)
    return len(src), missing


def verify_raw_vs_source(**context) -> None:
    """Reconcile every raw table against its route and, for deltas, its window.
    trigger_rule=all_done.

    Two strategies mean two different proofs, and each is stated where it is
    enforced — this function is the second opinion, not the only one.

    `full` tables
      Direction 1 (lost page): raw < the `total` its route advertised for the
      read that produced it. The baseline is the route's own number from the same
      response that carried the rows — NOT a later source count. That distinction
      is measured history: v1 of this function counted raw then counted the live
      source and failed 13 of 14 tables, because the generator writes a tick of
      comments and actions every 30 seconds and the two counts were never about
      the same instant. v2 reordered the two counts and failed by 69 rows on the
      fastest-growing table. Ordering was never the problem.
      Direction 3 (excess): raw > the LIVE source count, which cannot race — a
      deleted source row only ever makes raw look larger.

    `incremental` tables
      Direction 1 is enforced per pass inside `ingest_table` (the route's total
      for that window, on distinct keys), because the accumulated raw table is
      deliberately larger than any window.
      Direction 2 is `_assert_window_covered`: every source row whose window clock
      is at or before this run's window end must be in raw, compared KEY BY KEY
      against the source. That is the only check that can catch a delta that
      quietly skipped rows — the shape t_51bbc12e cost the grocery pipeline twice.
      Direction 3 (excess vs the live source) still applies.

    Runs even when an ingest task failed — the invariant exists to be loud, so it
    must not be skipped because a sibling already failed.
    """
    _assert_api_is_this_source()

    # Each ingest task's own load result. A task that failed has no XCom; that is
    # its task's error to report, not this one's, so it is collected as a note
    # rather than invented into a comparison.
    results: dict = {}
    ti = context.get("ti")
    for cfg in TABLE_CONFIGS:
        pulled = ti.xcom_pull(task_ids=f"ingest_{cfg[2]}.{cfg[0]}") \
            if ti is not None else None
        if isinstance(pulled, list):
            pulled = pulled[0] if pulled else None
        if isinstance(pulled, dict):
            results[cfg[0]] = pulled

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
                task_id, _api, schema, table, pk_col, strategy = \
                    cfg[0], cfg[1], cfg[2], cfg[3], cfg[4], cfg[5]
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

                if task_id not in results:
                    failures.append(
                        f"{task_id}: no load result on XCom — cannot reconcile a "
                        f"table whose read this run cannot describe")
                    continue

                result = results[task_id]
                relation_summary = f"{task_id}: {rows} raw"

                if strategy == "full":
                    # `advertised_total` is None for the unpaged list routes
                    # (queues, categories, courses), which is a legitimate "no
                    # total to compare", not a missing value.
                    baseline = result.get("advertised_total")
                    partial = task_id in SOURCE_PARTIAL
                    if baseline is not None and rows < baseline and not partial:
                        failures.append(
                            f"{task_id} ({relation}): raw holds {rows} rows against "
                            f"the {baseline} its route advertised — the load lost "
                            f"rows. A page was not fetched, or the route caps a page "
                            f"below its own total.")
                    elif baseline is not None and rows < baseline:
                        notes.append(f"{relation_summary}/{baseline} (declared subset)")
                    else:
                        notes.append(f"{relation_summary}/"
                                     f"{baseline if baseline is not None else 'n/a'} ok")
                else:
                    window_end = result.get("window_end")
                    clocks = result.get("clock_columns") or [cfg[6]]
                    if not window_end:
                        failures.append(
                            f"{task_id}: incremental load returned no window_end — "
                            f"cannot prove the delta covered anything")
                    elif result.get("delta") is False:
                        # A whole-table read that will be a delta next run: the
                        # mirror is judged by direction 3 only, and direction 2
                        # would compare the entire source against raw (true by
                        # construction after a truncate).
                        notes.append(f"{relation_summary} (whole-table load; "
                                     f"delta from the next run)")
                    else:
                        checked, missing = _assert_window_covered(
                            task_id, relation, pk_col, clocks, window_end,
                            conn, schema, table)
                        if missing:
                            failures.append(
                                f"{task_id} ({relation}): {len(missing)} source "
                                f"row(s) inside this run's window (<= {window_end}) "
                                f"are not in {schema}.{table} — the delta stranded "
                                f"them and no later window will re-read them. First "
                                f"keys: {missing[:5]}"
                                + (f" (of {checked} checked)" if checked else ""))
                        else:
                            notes.append(f"{relation_summary} window "
                                         f"{result.get('window_start')} -> "
                                         f"{window_end}: {checked} source key(s) "
                                         f"checked, all present")

                # Direction 3: does the EDW hold rows the source does not? Judged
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
    log.info("verify_raw_vs_source: %d tables reconciled (%d full, %d incremental)",
             len(notes),
             sum(1 for c in TABLE_CONFIGS if c[5] == "full"),
             sum(1 for c in TABLE_CONFIGS if c[5] != "full"))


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
_INCREMENTAL_COUNT = sum(1 for c in TABLE_CONFIGS if c[5] != "full")

with build_dag(
    dag_id="support_ingest_api",
    description=(
        f"API ingest verisim support → EDW raw ({_TABLE_COUNT} tables, "
        f"{_SCHEMA_COUNT} schemas: {_INCREMENTAL_COUNT} delta on the source's "
        f"insert clock (its state clock too where rows mutate in place), "
        f"{_TABLE_COUNT - _INCREMENTAL_COUNT} full-reload master data — see the "
        f"module docstring). Every delta is proven landed row-for-row against the "
        f"source by verify_raw_vs_source."
    ),
    # retries stays 1 and execution_timeout stays 60 min, measured against the
    # keyset walk and its OFFSET fallback (see the comment on execution_timeout
    # below): with both ticket tasks back inside the bound the retry covers a
    # transient API error, not a second full walk from offset 0.
    default_args={"retries": 1},
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    # LOAD-BEARING (t_657cebc3): the ingest truncates before it reloads, so two
    # runs of this DAG destroy each other. This guards one scheduler; the
    # per-table advisory lock in ingest_table guards the data.
    max_active_runs=1,
    # CAPPED TO 1 (t_994774df; Chris's 2026-12-28 ruling "cap CT107 celery
    # concurrency"): the two full-reload ticket walks — support_ticket_comments
    # (3.34M rows) and support_ticket_actions (3.29M), 96% of this DAG's surface —
    # used to run IN PARALLEL on two Celery worker slots and held pve2 at its
    # load ceiling while they wrote the same local-lvm. Measured on test/107
    # 2026-12-28 23:00-23:49 ET, concurrent (prod/109's two walks ran at the same
    # time): loadavg 17-30 on 12 threads with node cpu only ~0.48; the NVMe was
    # 78-85% busy at an average queue depth of 50-60, and the walks took 2848 s /
    # 2943 s against 1254 s / 1377 s on 107 the night before. Worker-level
    # concurrency is NOT the lever — AIRFLOW__CELERY__WORKER_CONCURRENCY=1 in
    # airflow/compose.yaml would starve grocery_complete_pipeline's blocking
    # monitor (t_7c88f2f9) — so the cap is per-DAG: one task at a time, the two
    # walks one after the other.
    # Re-measured after the cap on test/107 alone (manual run 2026-12-28 23:52 —
    # 2026-12-29 00:25 ET, no other support walk on the node): loadavg1 mean
    # 7.35 / max 11.69 (the peak is the 00:00 grocery_retention DAG running on
    # both slots) against mean 14.99 / max 20.21 for the same two walks together;
    # the walks took 1000 s and 952 s and the DAG 32m51s, vs 49m17s before.
    max_active_tasks=1,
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
                    # 60 min KEPT — now against the KEYSET walk (`_Pager`,
                    # verisim t_194a7be7), which is FLAT at any table size:
                    # measured on test/107 in the 2026-12-29 manual cursor run
                    # (`manual__2026-12-29T08:27:10.607704+00:00`, image 1.3.16),
                    # ticket_comments 665 s (11m05s, 676 pages, 3,376,809 rows)
                    # and ticket_actions 547 s (9m07s, 667 pages, 3,330,370),
                    # both `success` on try 1 with rows landed == page-1
                    # advertised total (18.5% / 15.2% of this bound). Before the
                    # cursor the same two walks ran by OFFSET: 1,377 s / 1,254 s
                    # on the 12-27 23:00 ET nightly and 2,943 s / 2,848 s on
                    # 12-28 (inside the 4-walk NVMe window after a CT107 reboot;
                    # `max_active_tasks=1`, t_994774df, is what removes that
                    # contention) — worst 2,943 s = 49m03s of this bound (1.22x
                    # headroom), and the OFFSET page cost grows linearly with
                    # offset so that walk grew quadratically (this bound again at
                    # ~8.3M rows). The bound stays at 60 min because it still has
                    # to cover the OFFSET fallback: a support image older than
                    # 1.3.16 serves no cursor params — page 1 is the offset=0
                    # page and the next request is answered 200 with the params
                    # ignored (no next_created_before key) or 422, so `_Pager`
                    # falls back to the OFFSET walk, which is the old O(n^2) one
                    # (its walk re-reaches this 60-min bound at ~8.3M rows,
                    # `retries: 1` stays for transient API failures; no resume
                    # state was added because the durable fix — the keyset cursor
                    # (verisim t_194a7be7 + loader t_bd8b0c03) — is now in place.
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