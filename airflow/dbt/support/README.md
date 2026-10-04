# Support pipeline — the source contract

The support-industry pipeline: the verisim `support/` package into the EDW.

This file is the contract half of AGENTS.md's "Source Tables Contract" section,
written standalone because AGENTS.md is a protected instruction file and this run
had no approver available to consent to editing it. The content below is what
belongs there; promoting it is a one-step follow-up.

Layout:

- Ingest DAG: `airflow/dags/support_ingest_api.py` (14 tables, 5 raw schemas)
- dbt DAG: `airflow/dags/support_dbt.py` (separate dbt project + profile)
- dbt project: `airflow/dbt/support/` (14 staging views → 1 intermediate → 5 marts)
- Superset seed: `superset/create_support_ops_dashboard.py` (12 charts, one dashboard)
- Registry contract test: `airflow/dags/tests/test_support_ingest_contract.py`
- dbt profile: `airflow/dbt/profiles.yml` → `support:`

It is a **separate dbt project** with its own profile, sharing the `grocery` EDW
database. The isolation boundary is the raw SCHEMA, not the database.

## The Superset dashboard

`superset/create_support_ops_dashboard.py` builds a "Contact Center Operations"
dashboard (slug `support-operations`, 12 charts) over the five marts, and is
appended to the `superset-setup` service's `&&` chain — LAST, deliberately, so a
support-side failure cannot stop grocery's dashboards being provisioned on every
stack start.

It resolves the SAME `Grocery` EDW connection the other dashboards use. A
support-specific connection is deliberately not created: the two industries share
one EDW database, so a second Superset connection would be a second credential and
a second place for them to diverge, in exchange for nothing.

**What the dashboard deliberately does NOT show**, because this data cannot support
it honestly:

- **A bare sNPS number.** `snps` is computed over survey RESPONDENTS and the source
  cannot return an unanswered survey, so the sNPS chart is paired with
  `response_rate_pct`. A standalone "our NPS is +42" tile is the single most
  misleading thing this data can produce, and the mart was built to make that
  impossible — the dashboard must not undo it.
- **Agent occupancy.** No login/available state exists in this source, so an
  occupancy figure could not be true.
- **Ticket-category breakdowns.** `category_id` is served by no route.
- **A ticket-channel NPS.** The source sends zero surveys to tickets, so the series
  is absent rather than zero — visible as a missing line rather than a flattering
  one.

Verified on dev CT106: 5 datasets registered, 12/12 charts created, and
`superset/verify_dashboard_charts.py` reports **all 12 PASS with non-zero rows**.
That verifier is the meaningful check — the seed's own checkmarks only mean the
API accepted the payload, and the repo documents that distinction as the reason the
verifier exists.

## Source tables

| Source Schema | Table | dbt Staging Model | Notes |
|--------------|-------|-------------------|-------|
| hr | locations | stg_support_hr_locations | Contact-centre sites — served by `/support/hr/locations` |
| hr | employees | stg_support_hr_employees | Agents/staff — served by `/support/hr/employees`; **`skill_groups`/`aht_factor` not served** |
| support | queues | stg_support_queues | Service queues; `sla_hours`, `avg_resolve_hours` |
| support | categories | stg_support_categories | Category reference list — **no ticket can join to it** (`category_id` not served) |
| support | customers | stg_support_customers | `email` arrives without an @domain (source defect, not repaired) |
| support | tickets | stg_support_tickets | `created_dt`/`first_response_dt`/`resolved_dt`/`closed_dt`, `reopen_count`, `touch_count`; **`category_id`/`description` not served** |
| support | ticket_comments | stg_support_ticket_comments | `is_internal` splits agent note from customer-visible reply |
| support | ticket_actions | stg_support_ticket_actions | Audit trail — the ONLY source of reassignment/escalation/SLA-breach |
| voice | calls | stg_support_voice_calls | `offered_dt`→`connect_dt` is the answer time; `abandoned` + `disposition` |
| chat | sessions | stg_support_chat_sessions | `first_response_dt` is the source's claim, NULL when abandoned while waiting |
| chat | messages | stg_support_chat_messages | `sender_type` customer\|agent\|**system** — exclude system to count conversation |
| survey | surveys | stg_support_surveys | `interaction_id` is a **bare UUID with no FK** — join it channel-typed |
| training | courses | stg_support_training_courses | **`is_active` not served**, though the route filters on it |
| training | assignments | stg_support_training_assignments | `overdue` is a source SWEEP, not a state a row passes through |

14 tables, one staging model each. Counts are checked against
`support_ingest_api.TABLE_CONFIGS` by `test_support_ingest_contract.py`, so the
table cannot drift from the loader the way a hand-maintained AGENTS.md table can.

## There is no `/support/hr/*` route

HR comes from the **industry-generic** `/support/hr/employees` and
`/support/hr/locations` — verisim t_b63e7b21 generalised grocery's HR routes to
`/{industry}`. Both verified live; `/grocery/hr/*` 404s on the support API build.
Asserted by `test_no_support_table_uses_a_shared_hr_route_shape`.

## Five things that will mislead you

These are all measured against a live support source (dev CT106, 2026-10-04), and
each is asserted by a test so it cannot quietly stop being true.

### 1. `raw_hr` is NOT shared with grocery

Support HR is `raw_support.hr_*`. Measured on both live sources, the two
industries' HR relations are the same table names over disjoint entities:

| | grocery | support |
|---|---|---|
| `locations.location_type` | store \| warehouse | contact_center \| satellite |
| `locations` extra cols | `store_sqft`, `num_aisles` | `seat_capacity`, `timezone` |
| `employees.department` | bakery, deli, meat, produce, warehouse, transport, store, management | agent, team_lead, qa, training, management |

Both industries load HR as a full reload, so a shared table would have the two
pipelines wipe each other's rows on every alternate run — and dbt would resolve
two projects' `source('raw_hr','employees')` onto one node, where at least one
project's value-domain test is wrong by construction.

What IS shared is the **database**: the support source is its own (`support`),
separate from `grocery`, so nothing crosses a database boundary either way.

Enforced by `test_support_hr_lands_in_raw_support_not_raw_hr`, which also fails if
the loader is ever pointed at any grocery-owned raw schema.

### 2. Every table is a FULL reload — forced, not chosen

No `/support` route projects an insert clock, while the generator both backdates
business time and UPDATEs rows in place (`models/tickets.py:335` reassigns +
re-resolves, `:362` auto-closes, `:397` reopens; `training.py:217/224/232`;
`survey.py:121` fills in NPS after the row was written).

Measured rows a `[max(business column), now]` window can never reach again:

| table.column | stranded | pct |
|---|---|---|
| `chat.sessions.started_dt` | 6,790 | **100.0%** |
| `chat.messages.sent_dt` | 61,491 | **100.0%** |
| `survey.surveys.sent_dt` | 27,356 | **100.0%** |
| `training.assignments.assigned_dt` | 149 | **97.4%** |
| `voice.calls.offered_dt` | 9,999 | **47.1%** |
| `support.ticket_actions.created_dt` | 30 | 0.07% |
| `support.tickets.created_dt` | 1 | 0.01% |

An incremental load would strand between 47% and 100% of every interaction table
on its second run, silently — the run reconciliation knows only the requested
window's advertised total, and `verify_raw_vs_source` is one-sided. Enforced by
`test_every_table_is_a_full_reload`.

To make a table incremental, the SOURCE needs a `created_after` route parameter
first (grocery's routes already have them). `support_ingest_api.INCREMENTAL_CANDIDATES`
names the clock and the change for each of the seven candidates.

### 3. `survey.surveys` is a declared SUBSET

`/support/surveys` hard-codes `is_complete = TRUE` with no parameter to lift it.
Tried `is_complete`, `complete`, `include_incomplete` — each rejected or ignored,
and the advertised total stayed pinned at 27,161 against a source holding 27,356.

The ~195 missing rows are exactly the surveys sent and never answered: every one
has `nps_score IS NULL`. The exclusion is invisible in the data (every staged row
looks answered), which is the dangerous part — an sNPS over respondents alone is
the statistic most likely to look best exactly when service is worst.

So `mart_support_snps_trend` ships `surveys_sent`, `surveys_responded` and
`response_rate_pct` in the same row as `snps`, always. The shortfall is REPORTED,
never failed (`SOURCE_PARTIAL`).

### 4. Five columns exist in the tables and are projected by NO route

| column | consequence |
|---|---|
| `hr.employees.skill_groups` | "was this agent qualified for this queue?" is unanswerable |
| `hr.employees.aht_factor` | no per-agent handle-time target; the scorecard uses the per-day median instead |
| `support.tickets.category_id` | category-level ticket analysis is unavailable; marts are built on queue and channel |
| `support.tickets.description` | — |
| `training.courses.is_active` | a retired course is invisible rather than flaggable; every staged course is active by the ROUTE's filter |

Measured by diffing each route's projected keys against `information_schema`.

### 5. The source sends ZERO surveys to tickets

0 surveys against 10,872 closed tickets, despite `support/config.yaml` declaring
`response_rate_ticket: 0.22` and `schema.sql` permitting `channel='ticket'`. The
ticket survey path does not run.

So `mart_support_snps_trend` has **no `ticket` rows at all** — not a zero row —
and anyone reading "NPS by channel" sees two channels and may reasonably assume
the third is merely quiet.

Separately: surveys EXCEED closed contacts on voice and chat (20,764 vs 19,847),
so a 100.00% response rate means "one survey per closed contact", **not** "everyone
answered". `surveys_sent_is_estimated` reports where the denominator does not
cover every survey.

## The mart layer's load-bearing definitions

Each is stated once, in the model header, and asserted by a test.

**FCR is defined once**, in `int_support_interactions.is_first_contact_resolution`,
and every mart reads that column rather than recomputing it. Two implementations
in one project is how a dashboard and a mart end up disagreeing with no way to tell
which is right. The definition is a POSITIVE claim of resolution on the first
pass, so an open interaction falls through to false rather than to "not yet".

**Abandoned calls stay in the ASA denominator.** Average speed of answer over
answered calls only is the standard vanity metric — it describes the people lucky
enough to be picked up, and improves as abandonment rises. Both denominators are
published: `avg_speed_of_answer_seconds` (connected) and
`avg_speed_of_answer_offered_seconds` (every offered call).

**`follow_up_ticket` is not a resolution.** The source raises a ticket when the
caller calls back, so counting it as resolved claims the contact centre solved it
on the phone. `strict_resolution_pct` subtracts it.

**sNPS aggregates on the CONTACT's day, not the survey's `sent_date`.** Measured
lag over 27,355 surveys: 25,876 (94.6%) same day, 1,479 (5.4%) one day later.
Aggregating responses by `sent_date` against a same-date denominator compares two
populations either side of that lag and produced response rates of **122.09%** and
105.05% — impossible, and should have been read as a modelling error immediately.

**`snps` is %promoters − %detractors**, never `avg(nps_score)`. Averaging 0-10
scores and calling it sNPS is the most common NPS arithmetic error, and it
compresses every score toward the middle. `avg_nps_score` is published separately
and labelled as a different quantity.

**Occupancy is absent** from the agent scorecard. It needs login/available state
this source does not have — an agent who took two calls and a chat is not
distinguishable from one who was idle for six hours — so a number computed without
it could not be true. `handle_minutes` is the honest effort measure.

**`is_resolved` on a ticket is `resolved_dt IS NOT NULL`, not `status`.** The
generator reopens a resolved ticket by setting `status='open'` AND
`resolved_dt=NULL`, while auto-closing resolved tickets to `'closed'` while KEEPING
`resolved_dt`. Filtering on status counts reopened tickets as never-resolved and
inflates the backlog.

**Ticket SLA is measured against each queue's OWN `sla_hours`**, and against
RESOLVE time — because that is what `queues.avg_resolve_hours` describes. Both
stamps are reported and their difference is `avg_closure_lag_seconds`, so the
closure backlog is visible instead of hidden in a choice of column.

**Chat's first response is derived from the transcripts**, not taken from
`sessions.first_response_dt`, which the source asserts but leaves NULL for a
session abandoned while waiting. It is the earliest `sender_type='agent'` message —
never "first row with a non-null sender_id", which would credit the system routing
banner to an agent.

## Verification status

Verified end to end on dev CT106 against a live support source stood up from
`admin/verisim` @ main:

- ingest: 14/14 tables, reconciliation PASS against each route's advertised total
- dbt: `dbt build` → **PASS=214 ERROR=0** (20 models, 194 data tests)
- contract tests: **8/8**
- 20 mart headline figures independently recomputed in Python from the raw TEXT
  layer and matched: FCR 9,840/11,033, calls_offered 21,237, abandonment 6.545%,
  per-row sNPS deviation 0.00, compliance obligations 146, agent-handled 37,011

Note the EDW TLS: `support_ingest_api.EDW_CONN` and the dbt profile both carry
`sslmode: verify-full`, matching grocery. The dev slot is deployed at `f6bffa80`,
older than `5284b2f` (t_2cecee9b), so its postgres still reports `ssl = off` and
the verification harness relaxes it there only — never in committed config. A
committed env-var escape hatch for `sslmode` would be a security regression the
next deploy would inherit.