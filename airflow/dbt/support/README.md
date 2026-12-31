# Support pipeline — the source contract

The support-industry pipeline: the verisim `support/` package into the EDW.

This file is the contract half of AGENTS.md's "Source Tables Contract" section,
written standalone because AGENTS.md is a protected instruction file and this run
had no approver available to consent to editing it. The content below is what
belongs there; promoting it is a one-step follow-up.

Layout:

- Umbrella DAG: `airflow/dags/support_complete_pipeline.py` — the support chain's
  only schedule: source readiness gate (`verisim_support_readiness.py`) →
  `support_ingest_api` → `support_dbt` → `seed_support_dashboard`, daily at 04:00
  UTC (`0 4 * * *`). The last task runs `create_support_ops_dashboard.py` after the
  transform has built the marts (t_e6470d88), so a freshly provisioned slot gets
  the Contact Center Operations dashboard without a manual re-seed. Armed
  on every provisioned slot (`ARMED_DAGS`, + infra's `app-layer.sh`).
- Ingest DAG: `airflow/dags/support_ingest_api.py` (14 tables, 5 raw schemas)
- dbt DAG: `airflow/dags/support_dbt.py` (separate dbt project + profile)
- dbt project: `airflow/dbt/support/` (14 staging views → 1 intermediate → 7 marts)
- Superset seed: `superset/create_support_ops_dashboard.py` (15 charts, one dashboard)
- Registry contract test: `airflow/dags/tests/test_support_ingest_contract.py`
- dbt profile: `airflow/dbt/profiles.yml` → `support:`

It is a **separate dbt project** with its own profile, sharing the `grocery` EDW
database. The isolation boundary is the raw SCHEMA, not the database.

## Cadence: everything the support chain does is driven by one DAG

Both `support_ingest_api` and `support_dbt` are `schedule=None`; the only thing
that runs them is `support_complete_pipeline`. That became true in t_f0d87e47 —
until it landed, the pair was armed by provisioning but had no schedule, so
`mart_support_*` existed only from manual triggers and went stale while the
source kept writing (measured on prod/109, 2026-12-19: 0 support runs in six
days of a live `verisim-support`).

Why DAILY and not grocery's 6-hourly tick: eight of the 14 tables are `full`
reloads — `support.ticket_comments` and `support.ticket_actions` (1,325,221 and
1,303,700 rows on prod/109, 2026-12-19) are re-read whole on every run because
neither route projects an insert clock — and every dated mart is daily-grained
(the two dateless snapshot marts added by t_474c3b27 — `mart_support_category_mix`
and `mart_support_customer_value`, one row per category / per tier — are
whole-history aggregates). One
whole chain measured on that population: ingest 7.0 min, dbt 0.8 min.

## The Superset dashboard

`superset/create_support_ops_dashboard.py` builds a "Contact Center Operations"
dashboard (slug `support-operations`, 15 charts) over the seven marts. It has two
callers, and they are not interchangeable:

* the `superset-setup` service's `&&` chain — LAST, deliberately, so a
  support-side failure cannot stop grocery's dashboards being provisioned on
  every stack start. That container is a one-shot that runs at stack start,
  BEFORE the support chain's first run, so on a fresh slot the
  `mart_support_*` relations do not exist yet and the script DEFERs (exits 0,
  creates nothing);
* `support_complete_pipeline`'s last task `seed_support_dashboard` — a
  BashOperator that runs the same script from the read-only
  `${CONF}/superset` mount AFTER `support_dbt`, with `--require-dashboard`, so a
  DEFER or a failed dashboard create FAILS the task (t_e6470d88). This is the
  seed that actually creates the dashboard on a fresh slot, and every daily
  support run keeps it in step with the seed code.

Before t_e6470d88 the one-shot was the only caller, so a fresh slot had the
support marts and no dashboard until someone re-ran `superset-setup` by hand.

It resolves the SAME `Grocery` EDW connection the other dashboards use. A
support-specific connection is deliberately not created: the two industries share
one EDW database, so a second Superset connection would be a second credential and
a second place for them to diverge, in exchange for nothing.

**What the dashboard deliberately does NOT show**, because this data cannot support
it honestly:

- **A bare sNPS number.** `snps` is computed over survey RESPONDENTS and the source
  cannot return an unanswered survey, so the sNPS chart plots `snps` and
  `response_rate_pct` as two series on one shared axis — the score can never be read
  without the rate that qualifies it. (Shared axis, not two axes: both are
  percentages, and independent axes would let the two lines cross at a point that
  means nothing.) A standalone "our NPS is +42" tile is the single most
  misleading thing this data can produce, and the mart was built to make that
  impossible — the dashboard must not undo it.
- **Agent occupancy.** No login/available state exists in this source, so an
  occupancy figure could not be true.
- **A cross-channel category cut.** `category_id` is served since 2026-11-22 and
  staged (`stg_support_tickets.category_id` → `int_support_interactions.category_id`),
  and the category tile "Ticket Mix by Category" (t_474c3b27) charts it — but
  voice/chat interactions carry a typed NULL because the source has no category
  on those channels, so a category cut is a TICKET cut, never a cross-channel
  one. No channel-blended tile filters by category.
- **A "retired courses" cut.** `is_active` is served and staged now, but no
  generator path writes FALSE, so the retired side is empty on every data dir and
  such a chart would render nothing.
- **A ticket-channel NPS, until 2026-10-04.** The source sent zero surveys to tickets
  before that date, so the series used to be absent rather than zero. It is present
  now (27,465 ticket surveys on the long-running dev dir, all from 2026-10-04 on)
  and the chart plots it with a shorter history than the other two channels.
  On a BACKFILLED dir the same series starts at the backfill's first day: the zero
  surveys there were a second defect (`resolved_dt` stamped with the replay's wall
  clock), fixed in the same source change.

Verified on dev CT106 at the original 12-chart seed: 5 datasets registered,
12/12 charts created, and
`superset/verify_dashboard_charts.py` reports **all 12 PASS with non-zero rows**.
(Tile counts are not restated here: the chart list is `CHARTS` in the seed.)
That verifier is the meaningful check — the seed's own checkmarks only mean the
API accepted the payload, and the repo documents that distinction as the reason the
verifier exists.

## Source tables

| Source Schema | Table | dbt Staging Model | Notes |
|--------------|-------|-------------------|-------|
| hr | locations | stg_support_hr_locations | Contact-centre sites — served by `/support/hr/locations` |
| hr | employees | stg_support_hr_employees | Agents/staff — served by `/support/hr/employees`; `skill_groups` (queue codes) + `aht_factor` staged since 2026-11-22 |
| support | queues | stg_support_queues | Service queues; `sla_hours`, `avg_resolve_hours` |
| support | categories | stg_support_categories | Category reference list — joinable from 2026-11-22 via `tickets.category_id` |
| support | customers | stg_support_customers | `email` always carries an @domain since 2026-11-22; old rows repaired at source boot |
| support | tickets | stg_support_tickets | `created_dt`/`first_response_dt`/`resolved_dt`/`closed_dt`, `reopen_count`, `touch_count`, `category_id`, `description`, both clocks |
| support | ticket_comments | stg_support_ticket_comments | `is_internal` splits agent note from customer-visible reply; **full reload** (no insert clock projected) |
| support | ticket_actions | stg_support_ticket_actions | Audit trail — the ONLY source of reassignment/escalation/SLA-breach; **full reload** |
| voice | calls | stg_support_voice_calls | `offered_dt`→`connect_dt` is the answer time; `abandoned` + `disposition`; delta on `created_at` |
| chat | sessions | stg_support_chat_sessions | `first_response_dt` is the source's claim, NULL when abandoned while waiting; delta on `created_at` |
| chat | messages | stg_support_chat_messages | `sender_type` customer\|agent\|**system** — exclude system to count conversation; delta on `created_at` |
| survey | surveys | stg_support_surveys | Whole relation (both `is_complete` halves); `interaction_id` is a **bare UUID with no FK** — channel-typed join |
| training | courses | stg_support_training_courses | `is_active` staged since 2026-11-22 — TRUE on every row today (no generator path writes FALSE) |
| training | assignments | stg_support_training_assignments | `overdue` is a source SWEEP, not a state a row passes through; both clocks staged |

14 tables, one staging model each. Counts are checked against
`support_ingest_api.TABLE_CONFIGS` by `test_support_ingest_contract.py`, so the
table cannot drift from the loader the way a hand-maintained AGENTS.md table can.

## Load strategy: six deltas, eight full reloads

| route | strategy | clock(s) |
|---|---|---|
| `/support/tickets` | incremental | `created_at` + `updated_at` (mutated in place) |
| `/support/voice/calls` | incremental | `created_at` (insert-once) |
| `/support/chat/sessions` | incremental | `created_at` (insert-once) |
| `/support/chat/messages` | incremental | `created_at` (insert-once) |
| `/support/surveys` | incremental | `created_at` + `updated_at`, both `is_complete` halves |
| `/support/training/assignments` | incremental | `created_at` + `updated_at` (mutated in place) |
| the other eight (HR, queues, categories, customers, ticket comments/actions, courses) | full | none served |

The source grew `created_at` on those six routes plus `updated_after`/`updated_before`
on the three whose rows are mutated in place (verisim 2fe5b37, t_d2f7dae5), which
is what makes a delta sound: an insert-only window returns a row's CURRENT state
and would never deliver an answer, a resolution or an assignment transition.

A delta is not trusted — every run proves it:
* each pass must land the route's advertised `total` for its own window (`_Pager`
  raises otherwise);
* `verify_raw_vs_source` then compares SOURCE PRIMARY KEYS, not counts: every
  source row whose clock is at or before the run's window end must be in raw
  (`_assert_window_covered`). That is the check that catches a quietly stranded
  delta, which is the one failure a full reload cannot have;
* raw holding a row the source no longer holds still fails the run.

Measured on a 30-day backfilled dir (CT106, 2026-11-22): the six deltas cost
~2-284 rows each in ~0.1 s per table, against 20k-60k rows per full reload of the
same tables; `verify_raw_vs_source` checked 36,384 survey keys, 20,774 call keys,
59,188 message keys and every other table's window with 0 missing.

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

### 2. Six tables load incrementally — and the two clocks are not interchangeable

This section used to say the opposite ("every table is a FULL reload"), and the
measurement behind that is worth keeping because it is the reason the delta looks
the way it does. On 2026-10-04 no `/support` route projected an insert clock, and
watermarking on business time stranded these shares of each table on the second
run:

| table.column | stranded | pct |
|---|---|---|
| `chat.sessions.started_dt` | 6,790 | **100.0%** |
| `chat.messages.sent_dt` | 61,491 | **100.0%** |
| `survey.surveys.sent_dt` | 27,356 | **100.0%** |
| `training.assignments.assigned_dt` | 149 | **97.4%** |
| `voice.calls.offered_dt` | 9,999 | **47.1%** |

The generator backdates business time and mutates rows in place, so a business
clock can never reach a late write. The source now projects an insert clock
(`created_at`, `DEFAULT NOW()`, written by the same statement as the row) and, on
the three routes whose rows are UPDATEd in place, a state clock (`updated_at`).
`support_ingest_api` reads `created_after=MAX(created_at)` **and**, where it
exists, `updated_after=MAX(updated_at)`.

An insert-clock-only delta on a mutable table is the subtle failure: it returns
the row's CURRENT state, so it can never deliver a transition that happened to a
row it already holds. Measured, on this slot, on a real survey: unanswered →
`is_complete=false, nps NULL` in raw; answered in place in the source; the
insert-clock-only delta left raw **still unanswered**; the state-clock pass then
delivered `is_complete=true, nps=9`. That probe is re-runnable —
`probe_state_clock.py` in the t_6652a5bc workspace.

Enforced by `test_exactly_the_six_interaction_routes_are_incremental`,
`test_every_incremental_table_names_the_insert_clock_its_route_serves` and
`test_the_mutated_tables_also_delta_on_their_state_clock`. The eight remaining
tables stay `full` because no route serves a clock for them
(`INCREMENTAL_CANDIDATES` names what each would need).

### 3. `survey.surveys` is a full mirror now — and the response rate it enables

Until 2026-11-22 `/support/surveys` hard-coded `is_complete = TRUE` with no
parameter to lift it, so raw held answered surveys only (27,161 of 27,356
measured 2026-10-04). The exclusion was invisible — every staged row looked
answered — which is the dangerous part, because an sNPS over respondents alone is
the statistic most likely to look best exactly when service is worst.

The route now takes `is_complete` (default true, so old callers are unchanged) and
the loader reads BOTH halves. Two consequences:

* `stg_support_surveys` carries non-respondents (nps_score NULL, `has_nps` false).
  Anything that means "a respondent" filters on `has_nps`.
* `mart_support_snps_trend` takes its denominator from the survey rows
  (`surveys_sent`), not from contacts closed, so `response_rate_pct` is
  answered / sent. Measured after the change (30-day backfill): chat 45.01%
  (configured 0.45), ticket 22.34% (0.22), voice 29.94% (0.30). Before, the same
  denominator read ~100% because the generator re-drew the answer decision every
  tick (~2,880 draws/day): 100,416 of 100,418 surveys complete on the
  long-running dev dir.

### 4. The five columns that were unserved are served

| column | state since 2026-11-22 |
|---|---|
| `hr.employees.skill_groups` | served and staged (`skill_group` codes, `''` when none) → "was this agent qualified for this queue?" is answerable |
| `hr.employees.aht_factor` | served and staged (0.81-1.35 measured) → a per-agent handle-time target is derivable |
| `support.tickets.category_id` | served, staged, and carried into `int_support_interactions` → category-level ticket analysis is available |
| `support.tickets.description` | served and staged |
| `training.courses.is_active` | served and staged — but TRUE on every row (no generator path writes FALSE), so a retired-course cut is empty, not broken |

`hr`'s two are guarded by `_has_column` on the source side, so grocery/gas-station
OMIT the keys rather than publishing NULLs; only the support project stages them.

### 5. Ticket surveys: the channel exists, and why it used to be empty on a backfill

Measured 2026-10-04 over a 14-day backfill: **0 ticket surveys against 10,872
closed tickets**, despite the source declaring `response_rate_ticket: 0.22`. Two
independent source defects caused it, both fixed in t_d2f7dae5:

* `models/tickets.py` stamped `resolved_dt = NOW()` — the wall clock of the replay
  — instead of the simulated instant, and the survey selector asks for tickets
  resolved 1-2 days before that instant. On a backfilled window it matched nothing.
  Measured effect on the SLA mart: on the dev dir, tickets averaged **181.25 h** to
  resolution with 9,710 of 28,324 over 7 days. After the fix, a 30-day backfill
  gives **9.49 h** average, 68 h max, **0** over 7 days, and 9,801 ticket surveys.
* the per-tick answer draw in section 3.

`surveys_sent_is_estimated` reports where a day's survey count exceeds the contacts
the EDW holds for it — the one remaining way the denominator can be a lower bound.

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

**`follow_up_ticket` in the resolution pair.** `disposition` is one enum, so the
two rates are a naive/strict pair over the same denominator:
`resolution_pct = (resolved + follow_up_ticket) / answered` and
`strict_resolution_pct = resolved / answered`. A raised follow-up ticket means the
customer had to contact the business again, so the strict rate is the honest one —
but it is never subtracted twice: strict ≤ resolution always, and the gap between
them *is* the follow-up rate. Asserted row by row by
`tests/assert_support_resolution_rates_ordered.sql`.

**Per-agent abandonment is a CHAT signal, and the column says so.** An abandoned
voice call has no agent (3,789 measured, 0 attributed), so voice abandonment is a
queue fact measured over OFFERED calls in
`mart_support_voice_service_level.abandonment_pct`. Abandoned chat sessions are
different: 991 of 2,805 carry the agent the customer was talking to. So the
scorecard's `abandon_rate_pct` is `abandoned / handled` — numerator a subset of its
own denominator by construction. It used to be `abandoned / answered`, which published
the *same* number on the data measured on dev 2026-11-21 (`answered` and `handled`
coincided on all 4,858 scorecard rows, because `was_answered` is `response_seconds is
not null` and every agent-attributed interaction THEN carried a response timestamp) but
is a different definition: an agent-attributed row with no response yet would push
`answered` below the numerator — and since verisim t_d7b54aac (1.3.18) such rows
EXIST: an UNANSWERED outbound callback carries an agent_id and has connect_dt NULL, so
`was_answered` is false and `interactions_answered` sits below `interactions_handled`
on any scorecard row carrying one. `handled` is chosen so the subset relation is
structural rather than a coincidence of the data. Asserted row by row by
`tests/assert_support_abandon_rate_definition.sql`; the voice half is guarded by
`tests/assert_support_voice_abandonment_has_no_agent.sql`. The two abandon measures
answer different questions and are not interchangeable.

**Direction scope on `mart_support_voice_service_level`: BLENDED by default, with
an additive INBOUND-ONLY ACD SLA alongside (decision t_48812cac, 2026-12-30).**
Since verisim t_d7b54aac (release 1.3.18) `voice.calls` carries both
`direction='inbound'` (queue offers) and `direction='outbound'` (agent-dialled
callbacks triggered by an inbound contact that ended abandoned, follow_up_ticket or
voicemail). The mart reports the queue's whole voice-channel workload, so it blends
both over TWO explicit populations: ALL-OFFERED (every row in the day, queue group,
inbound + outbound) — `calls_offered`, `calls_abandoned`, `abandonment_pct`,
`avg_speed_of_answer_offered_seconds` / `p80_offered_seconds`, `avg_queue_wait_seconds` /
`p80_queue_wait_seconds`, `avg_talk_seconds` / `avg_hold_seconds` / `avg_acw_seconds`,
`talk_minutes` and the disposition counts (`calls_resolved`, `calls_follow_up_ticket`,
`calls_transferred`, `calls_voicemail`, `calls_abandoned_by_disposition`,
`calls_with_follow_up_ticket`, `calls_with_second_contact`); and CONNECTED / ANSWERED
(`was_connected` rows only — connected inbound calls + answered callbacks) —
`calls_answered`, `avg_speed_of_answer_seconds`, `resolution_pct` and
`strict_resolution_pct` (both divide by `calls_answered`), while `avg_handle_seconds` /
`handle_minutes` average / sum non-NULL `handle_seconds` only, so abandoned inbound
calls and unanswered callbacks (`handle_seconds` IS NULL there) drop out of those two
as well. Two consequences are
published rather than left to be discovered on a dashboard: an outbound callback is
never abandoned, so outbound rows widen `abandonment_pct`'s denominator without ever
adding to its numerator; and an UNANSWERED callback (`connect_dt` NULL,
`disposition='voicemail'`) is in `calls_offered` / `abandonment_pct` denominator /
`avg_speed_of_answer_offered_seconds` / `avg_queue_wait_seconds` / `calls_voicemail`
but NOT in `calls_answered`, `avg_speed_of_answer_seconds` or either resolution
rate.

Chris picked option 2 on decision card t_48812cac: the blended columns stay exactly
as published (no published value changes; option 3, redefining them, was rejected)
and the inbound-only ACD queue SLA is ADDITIVE — seven `_inbound` columns over
`direction='inbound'` only:

| inbound-only column | definition |
|---|---|
| `calls_answered_inbound` | connected inbound calls (`was_connected AND direction='inbound'`) — denominator of both inbound rates |
| `abandonment_pct_inbound` | `calls_abandoned / calls_inbound`, NULL when `calls_inbound = 0` (outbound abandoned is always false, so `calls_abandoned` is the inbound abandoned count) |
| `avg_speed_of_answer_seconds_inbound` | ASA over connected inbound calls |
| `avg_speed_of_answer_offered_seconds_inbound` | ASA over every inbound offer, unconnected counted `offered_dt -> end_dt` |
| `avg_queue_wait_seconds_inbound` | source `wait_seconds`, inbound only |
| `resolution_pct_inbound` | `(resolved + follow_up_ticket) / calls_answered_inbound` |
| `strict_resolution_pct_inbound` | `resolved / calls_answered_inbound` |

The six rate and average columns are NULL when their own denominator is empty;
`calls_answered_inbound` is a count, has no denominator, and reads 0 when the
row has no connected inbound call (including a day/queue row whose calls are
all outbound). `tests/assert_support_voice_inbound_sla_recomputes.sql`
(added with the columns) recomputes all seven from `stg_support_voice_calls` row by
row, so the additive columns cannot drift from the source filter. The Contact
Center Operations dashboard renders BOTH populations: each ACD SLA tile carries the
inbound-only series beside the blended one, so the direction effect (outbound
callbacks widen the blended abandonment denominator) is visible rather than hidden.
The source contract of record is verisim `support/generator/docs/voice_model.md`
§ Downstream contract.

**The unanswered ticket population, and the blended resolution denominators
(t_529c17bb, verisim-support 1.3.21).** `support.tickets.first_response_dt` is now
NULL unless an agent actually replied: the creation touch answers
`queues.first_response_rate` (0.9) of agent-assigned tickets at `created_dt + 2..90
min`, the lifecycle stamps a later reply's own instant (pending branch / answered
resolve) and never a queue move, escalation or push-back, and a ticket still
unanswered when it resolves at `queues.unanswered_resolve_rate` (0.35) resolves
silently — no customer-visible agent comment, the `resolved` action carries
`performed_by` NULL. That leaves a real unanswered population (`has_first_response
false`, ~2.5% of tickets), so `mart_support_ticket_sla.tickets_unanswered` is no
longer structurally 0 and the first-response percentiles (over ANSWERED tickets
only; an unanswered ticket's response time is NULL, never 0) can shift. The
decisions, made here rather than left implicit: (a) `tickets_resolved` — the
denominator of `sla_compliance_pct` / `sla_breach_pct` — BLENDS
resolved-without-response tickets with answered ones, because `resolve_vs_sla_ratio`
is over `resolved_seconds` and a silent close that resolved inside the queue's
`sla_hours` met the resolve promise (measured 300 of 13,268 tickets on the 1.3.21
source); excluding them would need its own column and redefine every published
percentage. (b) `is_first_contact_resolution` for tickets still reads TRUE for a
resolved-without-response ticket unless it was reopened or handed off — it resolved
on its first pass. (c) No comment-based check may assume every resolved ticket has
an agent comment: only an answered ticket does.

**Outbound callbacks in `mart_support_agent_scorecard`.** Every outbound callback
carries an `agent_id`, so through `int_support_interactions` it is agent-attributed
and enters the scorecard (`where i.agent_id is not null`): `interactions_handled` /
`calls_handled` count it; `interactions_resolved` counts EVERY outbound row (voice
`is_resolved` is `resolution_state = 'resolved'`, and `resolution_state` is
`'abandoned'` only when `abandoned`, always false on outbound — the same treatment an
inbound `voicemail` already gets); `avg_response_seconds` gains answered callbacks'
short dialer+ring response; answered callbacks' `handle_seconds` enters
`avg_handle_seconds` / `handle_minutes` while unanswered ones have `handle_seconds`
NULL; and an unanswered callback is handled but NOT answered (`was_answered` is
`response_seconds IS NOT NULL`), so `interactions_answered` no longer coincides with
`interactions_handled` on rows carrying one. `interactions_abandoned` stays 0 for
voice and `assert_support_abandon_rate_definition` still holds — the HANDLED
denominator is why.

**Team leads are agents here, and since verisim t_4b597c40 (1.3.19) the source
routes to them.** `department in ('agent','team_lead')` matches the source's
`/support/agents/performance` endpoint. Before 1.3.19 the generator routed
contacts to `department='agent'` only, so team leads had zero interactions and
this mart's `department` column was constant `'agent'`; since 1.3.19
`support.tickets.assigned_agent_id`, `voice.calls.agent_id` and
`chat.sessions.agent_id` can name an active team lead (routing on
`department in ('agent','team_lead')` + queue skill). Measured on test/107
2026-12-30 after the delta re-ingest: 27 `team_lead` rows of 2,930, present on
all three channels, 0 `qa`/`training`/`management` rows. The share is a staffing
fact, not a performance one: team leads carry all six queue codes in
`skill_groups` while agents hold 1-3, so in verisim-dev's fresh 11-of-57 probe
they took 47-49% of contacts (tickets 6,465/13,348, voice 11,760/24,017, chat
3,579/7,615) and `handle_seconds_vs_typical`'s per-day peer median moves with
them. A delta-fed slot keeps its historical days agent-only until reseeded.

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
stamps are reported and the closure backlog is `avg_closure_lag_seconds`: the
mean per-ticket `close_seconds - resolve_seconds` over tickets carrying BOTH
stamps — not the difference of the two column means, which have different
denominators (a closed ticket is one whose 48h auto-close already happened) and
can go negative on a recent day. Visible instead of hidden in a choice of column.

**Chat's first response is derived from the transcripts**, not taken from
`sessions.first_response_dt`, which the source asserts but leaves NULL for a
session abandoned while waiting. It is the earliest `sender_type='agent'` message —
never "first row with a non-null sender_id", which would credit the system routing
banner to an agent.

**The ticket-category cut, and what a category row is (`t_474c3b27`).**
`mart_support_category_mix` is one row per ticket `category_id` that has at least
one ticket, joined from `int_support_interactions` (tickets only) to
`stg_support_categories`. Three decisions are load-bearing:

* **the category cut is a TICKET cut** — only tickets carry `category_id`;
  voice/chat keep a typed NULL, so the mart filters `interaction_type = 'ticket'`;
* **`severity` is the CATEGORY's** kind of problem (low/normal/high/critical), not
  the ticket's `priority`;
* **`category_queue_code` is the category's HOME queue**, not the ticket's routed
  queue — measured on test/107 2026-12-30, 1,281 of 13,480 tickets sit in a
  different queue than their category's home queue, so the mart joins on
  `category_id` only and leaves the ticket's queue/SLA to `mart_support_ticket_sla`;
* **an uncategorised ticket is outside the mix**, not an invented "unknown"
  bucket (`support.tickets.category_id` is NULLABLE; 0 of 13,480 NULL on test/107
  2026-12-30). `first_contact_resolution_pct` and `reopen_pct` use the ticket-SLA
  mart's denominators (all tickets of the category).

**Customer value bands use the source's own `tier`, and count ATTRIBUTED
contacts only (`t_474c3b27`).** `mart_support_customer_value` is one row per
`tier` (standard|plus|premium|vip). `tier` is the source's customer-value segment
— lifetime_value overlaps across tiers (standard max 899.23 vs plus min 100.05 on
test/107 2026-12-30), so no threshold cut is invented; lifetime_value is
published averaged and summed and is never reconciled against contacts.
`customer_count` sums to every staged customer (including the ones who never
called — the point of `contact_rate_pct`), while `contacts` covers ATTRIBUTED
contacts only: a voice call with `customer_id` NULL (6,562 of 27,254 voice rows on
test/107 2026-12-30) cannot be assigned to a tier and is excluded, never forced
into a bucket. `repeat_contact_pct` = customers with ≥2 contacts / customers who
contacted at least once. Resolution and FCR come from
`int_support_interactions`' own definitions, with every attributed contact of the
tier in both denominators (matching `mart_support_ticket_sla`).

**`has_assignment` is constant true in the steady state — and the `not_assigned`
state is still real (`t_9c85e1bf`).** `mart_support_training_compliance.has_assignment`
is derived as `assignment_id is not null`; it is not a source column. The five
assignment-derived columns (`assignment_id`, `assigned_dt`, `due_dt`, `passed`,
`is_compliant`) are NULL exactly on the `not_assigned` rows, and `marts.yml`
covers them with conditional not-null tests (`row_condition: "has_assignment"`),
not a `nullable_by_design` exemption (it expires when every obligation is
assigned) and not a bare `not_null` (it would forbid the surfaced state): the
invariant asserted is `has_assignment => column not null`. The state is not dead:
verisim-support assigns a new active employee's mandatory courses in the daily
`sim_dt.hour == 0` sweep (`training.assign_missing_mandatory`), so a hire created
between sweeps carries `not_assigned` obligations until the next one. Measured on
test/107 2026-12-30: 0 of 359 at 17:32 EST, 4 of 363 at 23:50 EST (one hire
created 19:18 EST, 4 mandatory courses).

## Verification status

Verified end to end on dev CT106 against a live support source stood up from
`admin/verisim` @ main:

- ingest: 14/14 tables, reconciliation PASS against each route's advertised total
- dbt: `dbt build` → **PASS=214 ERROR=0** (20 models, 194 data tests)
- contract tests: **8/8**
- 20 mart headline figures independently recomputed in Python from the raw TEXT
  layer and matched: FCR 9,840/11,033, calls_offered 21,237, abandonment 6.545%,
  per-row sNPS deviation 0.00, compliance obligations 146, agent-handled 37,011

### Round 2 — the review fixes, re-measured on the FULL live source (2026-11-21)

`dbt build` → **PASS=216 ERROR=0 SKIP=0** (20 models, 196 data tests, 8 singular).
The marts hold ~6.5k rows over 79 contact days and every test passed on data, not on
an empty build.

*Resolution pair.* 478 (day, queue) rows: **0** ordering violations, **0** rows where
`strict_resolution_pct` differs from `100*calls_resolved/calls_answered` by more than
rounding, **0** rows where the naive−strict gap differs from the follow-up rate. Mean
naive **81.56%** vs mean strict **75.02%** — a 6.54-point gap that *is* the
`follow_up_ticket` share. The previous expression would have averaged **68.48%** on
the same rows: a 6.5-point, in-range, entirely fictional penalty.

*Per-agent abandonment.* 991 abandoned interactions over 97,021 handled (1.021%),
spread over 828 of 4,859 scorecard rows, max 50%; **0** rows with the numerator above
its denominator. Voice contributes no numerator: 3,789 abandoned calls, **0** with an
agent — the invariant `assert_support_voice_abandonment_has_no_agent` now guards. The
column's population is therefore chat, which is what the description says.

*sNPS tile.* Asserted offline against the committed chart definition: both
`params.metrics` and the generated `query_context` carry `snps` **and**
`response_rate_pct`, with `y_axis_bounds = [-100, 100]`. Chart-data execution was NOT
re-verified: the dev Superset instance returns 500 for every chart on every dashboard
(it cannot decrypt its stored database password — the grocery dashboards fail the same
way), which is an instance/key defect outside this project. Filed as t_afa0c93e.

**How round 2's raw layer was produced (a verification shim, stated because it is not
the deployed path).** The source has been running since 2026-09-04 and now holds 9.3M
ticket comments and 9.2M actions — accumulated by realtime ticks, not by backfill. The
pipeline's only strategy is `full`, so re-running the ingest against it would move
~20M rows and take hours. Round 2 therefore read the 14 source relations through a
`postgres_fdw` mapping and 1:1 views in the `raw_*` schemas (with the routes' derived
`queue_code` / `course_code` columns added exactly as the API projects them), then ran
the real dbt project over that. It exercises every mart and every test on full live
data; it does not re-exercise `support_ingest_api`'s loader, which round 1 verified
14/14 and which round 2 did not change.

Note the EDW TLS: `support_ingest_api.EDW_CONN` and the dbt profile both carry
`sslmode: verify-full`, matching grocery. The dev slot is deployed at `f6bffa80`,
older than `5284b2f` (t_2cecee9b), so its postgres still reports `ssl = off` and
the verification harness relaxes it there only — never in committed config. A
committed env-var escape hatch for `sslmode` would be a security regression the
next deploy would inherit.
### Round 3 — the abandon denominator's test and rationale (2026-11-22)

Round 2's fix to `abandon_rate_pct` was the right *definition* with the wrong
*justification*, and it shipped no guard. Both are corrected here; nothing about the
model's numbers changed, so this round required no data rebuild.

*The justification.* `abandoned / answered` was not a column that "could never see an
abandonment" — it published identical values. On the 4,858 scorecard rows measured on
dev 2026-11-21, `interactions_answered` equalled `interactions_handled` on **every**
row, because `was_answered` is `response_seconds is not null` and every
agent-attributed interaction carried a response timestamp THEN. Same 828 non-zero
rows, same 1.021% overall, same 50.00 maximum, **0 rows different**. The change is
definitional: `handled` is chosen so the numerator sits inside its own denominator *by
construction*, which the old denominator only achieved by coincidence of the data — an
agent-attributed row with no response yet would put `answered` below the numerator.
The header, `models/marts/marts.yml` (the mart's model and column descriptions) and
this page now say exactly that.

*That coincidence has since broken in the direction the definition predicted:* since
verisim t_d7b54aac (1.3.18) an UNANSWERED outbound callback is agent-attributed with
`connect_dt` NULL → `was_answered` false, so `interactions_answered` is below
`interactions_handled` on scorecard rows carrying one (the "equals on every row"
figure above is a 2026-11-21 measurement; see the direction-scope note above and
`tests/assert_support_abandon_rate_definition.sql`'s header).

*The guard.* `tests/assert_support_abandon_rate_definition.sql` asserts
`abandon_rate_pct = round(100 * interactions_abandoned / interactions_handled, 2)` row
by row, tolerating 0.011 for the shared 2dp rounding. Stated plainly in the test's own
header: where the two denominators still coincide a green run does not discriminate,
so it is preventive — it fires the moment the relation breaks while the number
stays a plausible percentage, which `assert_support_mart_percentages_within_bounds`
cannot see (that test passes unchanged on the old denominator).
