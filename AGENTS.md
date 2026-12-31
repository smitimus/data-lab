# AGENTS.md — Data Lab Analytics Stack

## THIS repo is the deploy source. `project-data-dock` is NOT a second copy of it.

**`admin/data-lab` is the only repo the slots are deployed from.**
`infra/scripts/refresh-slot-tree.sh` bundles *this* repo's `origin/main` to a slot, and
`deploy.sh` tars `$DEPLOY_ROOT/data-lab` (a clone of this repo) to the guest. `infra/slots.md`
states it: "A slot's `/opt/data-lab` is a deployment target, not a working copy."

`admin/project-data-dock` is a **full-tree workspace backup** of `/opt` — it carries this tree
under a `data-lab/` prefix, alongside `verisim/`, `tradelab/`, `wiki/` and its own docs. It is
not a deploy input and it is not a sibling to keep in sync. Two independent Gitea repos
covering one tree is what let a closed CRITICAL fix be committed to the wrong one: on
2026-10-01 the slots' refresh source was still missing audit C5, so `refresh-slot-tree.sh
--force` on dev/106 would have overwritten the only deployed copy of the ownership
hardening with `init.sh`'s original `chmod 777` grants (kanban t_9219e4fe).

**Rules that follow:**

- Commit a fix to **this** repo, even if you are standing in the dock repo or in a slot's
  `/opt/data-lab` tree. Then let the normal deploy path carry it.
- `project-data-dock`'s `data-lab/` subtree will keep drifting behind — that is expected and
  harmless. Do not "reconcile" it by porting main's newer files backwards into the dock, and
  do not treat a dock-only commit as missing security work: check whether *this* repo's
  content already covers it. The two repos share **no commit lineage** (patch-id matching
  between them is ~0%), so commit identity proves nothing — compare file content.
- Never carry a `global.env` between them. The dock copy has committed literal secret values;
  this repo ships `GENERATE_ME_SECRET` placeholders and a host's rotated secrets live only in
  that host's own `global.env`.

## Git & push policy

- **Gitea is the source of truth, and pushing to it is automatic.** `origin` is
  `https://<gitea-host>/admin/data-lab.git`; commit and `git push origin main` without
  asking. A **slot's** `/opt/data-lab` has no credential at all — it is a deployment target, moved
  by `infra/scripts/refresh-slot-tree.sh`, never pushed from.
- **The GitHub mirror (`smitimus/data-lab`) is never pushed from here.** It is published only by
  `infra/scripts/mirror-push.sh data-lab --publish-github`, which needs an explicit approval in the
  session that runs it. A plain run of that script publishes Gitea and *reports* what the mirror is
  missing; `--pending` is the read-only queue and exits 1 while commits are waiting.
- **Git identity is not global** — every commit needs
  `-c user.email="smity@bridgebum.net" -c user.name="smitimus"`, or the commit lands as
  `root@<docker-host>` and links to no avatar.

## Directory Layout

| Path | Purpose |
|------|---------|
| `/opt/data-lab/<service>/` | Deploy configs — compose.yaml, .env.example, README |
| `/opt/data-lab/_conf/<service>/` | Runtime data — config files, databases, logs. Seeded by init.sh |

**Self-contained stacks** (source mounted into container): airflow, postgres, verisim-grocery
**Seeded stacks** (init.sh copies stacks/ → _conf/): superset, cloudbeaver, homepage, marmot (runtime data dir only)

## Stack Lifecycle

From `/opt/data-lab/`:

```bash
bash init.sh    # seed _conf/ from stacks/
bash start.sh   # start all stacks (dependency order)
bash stop.sh    # stop in reverse order
bash setup.sh   # first-time only: adopt stacks in Dockhand
```

**Start order**: dockhand → homepage → postgres (**gated on readiness**, not a
sleep — see `wait_for_postgres` in start.sh) → verisim-grocery → airflow → superset → cloudbeaver → dbt-docs
→ objectstore → marmot (then `marmot/bootstrap.py`: admin password, EDW reader role, catalog pipelines)

**Fresh deploy** (repo already cloned): `bash init.sh && bash start.sh` then `bash setup.sh` (first-time only: adopt stacks in Dockhand).

**install.sh** uses `exec </dev/tty>` for interactive prompts — for non-interactive installs pipe a blank line: `echo '' | bash /tmp/install.sh`

## Installer Tokens (`fill_env()` in install.sh)

| Token | Replaced with |
|-------|--------------|
| `YOUR_SERVER_IP` | Detected LAN IP |
| `YOUR_INSTALL_DIR` | Repo clone path |
| `YOUR_CONF_DIR` | conf path |
| `YOUR_TIMEZONE` | System timezone |
| `DETECT_ME_DOCKER_GID` | Docker group numeric GID |
| `GENERATE_ME_FERNET_KEY` | Airflow Fernet key |
| `GENERATE_ME_SECRET` | Shared Airflow + Superset session key |
| `GENERATE_ME_ENCRYPTION_KEY` | Dockhand encryption key |

## Environment Variables

- **Source of truth**: `/opt/data-lab/global.env`
- **Universal console login (261220)**: `CONSOLE_PASSWORD` is the one hand-typed password for every web console (CloudBeaver, Superset, Airflow, Marmot). Each console's own key (`CB_ADMIN_PASSWORD`, `SUPERSET_ADMIN_PASSWORD`, `AIRFLOW_WWW_USER_PASSWORD`, `MARMOT_ADMIN_PASSWORD`) is kept equal to it by `generate-secrets.sh` / `install.sh`. Writing `global.env` is not a live rotation — rotate with each service's own reset; a rebuild keeps the value via infra's `global-env.overrides`. Marmot secrets: `MARMOT_DB_PASSWORD`, `MARMOT_ENCRYPTION_KEY`, `MARMOT_READER_PASSWORD` (marmot/README.md).
- **Sync**: `cd /opt/data-lab && python3 global-env-sync.py` (pushes globals to all service .env files)
- **Rule**: Docker Compose only reads `.env` from the same dir as `compose.yaml`. Never use `env_file:` directive.
- **Override protection**: global-env-sync.py preserves lines with comments: `different`, `override`, `service-specific`, `custom`, `note`
- **A credential line carries NO trailing comment.** compose's `${VAR}` strips it, docker's
  env-**file** parser (`docker run --env-file`, `env_file:`, `grep '^K=' | cut`) takes it as
  part of the value — so one line with a comment reads correct to the stacks and hands an
  outside consumer a 59-byte password. `POSTGRES_USER`/`POSTGRES_PASSWORD` are bare tokens
  for exactly this reason; `start.sh` asserts it and that the value authenticates
  (`scripts/check-edw-credential.sh`). Full story: [docs/edw-credential.md](docs/edw-credential.md)

## Docker Compose Conventions

- Extension: `.yaml` (not `.yml`)
- No version field, 2-space indentation
- Change notes at file top: `# YYMMDD - description`
- Volume paths use env vars: `${CONF}/<service>:/config`
- Homepage labels required for all web-facing services:

```yaml
labels:
  - homepage.group=${HOMEPAGE_GROUP}
  - homepage.name=ServiceName
  - homepage.icon=service-name.png
  - homepage.href=http://${IP}:<port>/
  - homepage.description=Brief description — user/pass
```

- `PGID` (not `GUID`) for group ID
- **Colon-in-label gotcha**: Values with `key: value` patterns break YAML parsing. Quote the whole label: `- "homepage.description=Grocery — UI: no auth"`
- **An image pin that must survive a reset goes in `.env`, never in `compose.yaml`.**
  A slot runs `git reset --hard origin/main` routinely (every dbt/DAG update, and
  `refresh-slot-tree.sh`), and a reset restores tracked files — so a digest recorded in
  `compose.yaml` is reverted to whatever main says, and the next `docker compose up`
  silently starts an older image. `verisim-grocery` therefore keeps its digest in
  `verisim-grocery/.env` as `VERISIM_IMAGE_DIGEST` (gitignored, and preserved across
  `global-env-sync.py` under `# Service-Specific Variables`), and moves it with
  `bash verisim-grocery/pin-image.sh sha256:<digest>` — which refuses a digest that is
  neither on the host nor pullable, then proves the result with
  `docker compose config --images`. On 2026-10-25 the tracked-pin version of this cost
  a data dir: the reverted pin started an older image, that image bootstrapped the
  volume with the old `schema.sql`, and the current image could not seed against it
  (t_66647bbd).

  A data dir that predates `schema.sql` is otherwise SILENT: `bootstrap_database` only
  applies `schema.sql` to a fresh dir, and the boot-time `schema_reconcile` runs as the
  generator's role, which cannot ALTER the tables the entrypoint created as `postgres`
  (it reports `applied 30 of 91 … 61 refused` and continues). So `start.sh` runs
  `verisim-grocery/schema-gate.sh` after that stack comes up, and the stack's
  healthcheck asks for a recent `control.generation_stats` row instead of
  `pg_isready` — a crash-looping generator must not read as healthy.

## Running dbt

dbt runs inside the Airflow worker container:

```bash
docker exec airflow-worker bash -c \
  "cd /opt/airflow/dbt/grocery && dbt <cmd> --profiles-dir /opt/airflow/dbt"
```

Common commands:
```bash
dbt run --select staging
dbt run --select marts
dbt snapshot --select snapshots
dbt test --select staging
dbt test --select marts
dbt test --select snapshots
```

dbt project: `airflow/dbt/grocery/` (41 staging models, 53 mart models, 63 custom tests)

## PostgreSQL Access

Shared EDW:
```bash
docker exec postgres psql -U postgres -d grocery -c "SELECT ..."
```

**The superuser credential is `POSTGRES_USER` / `POSTGRES_PASSWORD` in
`global.env` — one location, and it is the only one.** The database's `pg_authid` is
what decides, `global.env` is the declaration that must agree with it, and
`airflow/dbt/profiles.yml` (a tracked copy) plus the pane's `/opt/pg-exporter/.env`
are copies. Do not read the credential out of a container to find the "real" one —
run `bash scripts/check-edw-credential.sh` on the slot and read
[docs/edw-credential.md](docs/edw-credential.md) before changing anything.

Verisim source DB (separate container):
```bash
docker exec verisim-grocery psql -U verisim -d grocery -c "SELECT ..."
```

## Source Tables Contract (verisim → dbt)

The dbt staging layer expects these 41 source tables from Verisim's generator:

| Source Schema | Table | dbt Staging Model | Notes |
|--------------|-------|-------------------|-------|
| hr | locations | stg_locations | Store/warehouse locations |
| hr | employees | stg_employees | Employee roster |
| hr | schedules | stg_hr_schedules | Shift schedules |
| pos | departments | stg_pos_departments | Product departments |
| pos | products | stg_pos_products | SKU catalog |
| pos | price_history | stg_pos_price_history | Price changes |
| pos | coupons | stg_pos_coupons | Active coupons |
| pos | combo_deals | stg_pos_combo_deals | Multi-product deals |
| pos | customers | stg_pos_customers | Customer / household master — one row per HOUSEHOLD (`customer_id`), not per loyalty card; **degrades to an empty set on a slot whose source predates verisim t_2ffb43a0**, which means "no household dimension here yet", NOT "no shopper" |
| pos | loyalty_members | stg_pos_loyalty_members | Loyalty program |
| pos | loyalty_point_transactions | stg_pos_loyalty_point_transactions | Points ledger |
| pos | transactions | stg_pos_transactions | POS header |
| pos | transaction_items | stg_pos_transaction_items | Line items |
| pos | returns | stg_pos_returns | Customer returns (refund ≤ txn total; 1 per txn) |
| pos | return_items | stg_pos_return_items | Return line detail (qty ≤ sold qty) |
| online | orders | stg_online_orders | E-commerce order header (pickup + delivery); `completed_dt` ONLY for `status='completed'` |
| online | order_items | stg_online_order_items | Online order lines |
| online | order_events | stg_online_order_events | Append-only online lifecycle event stream |
| ordering | store_orders | stg_ordering_store_orders | Store replenishment orders |
| ordering | store_order_items | stg_ordering_store_order_items | Order line items |
| fulfillment | orders | stg_fulfillment_orders | Warehouse fulfillment |
| fulfillment | items | stg_fulfillment_items | Fulfillment line items |
| transport | trucks | stg_transport_trucks | Delivery truck fleet |
| transport | loads | stg_transport_loads | Truck dispatch records |
| transport | load_items | stg_transport_load_items | Load contents |
| inv | stock_levels | stg_inv_stock_levels | Inventory counts |
| inv | stockout_events | stg_inv_stockout_events | Recorded stockouts + channel — one row per stockout line; a row with no sale parent is a **walk-away** (whole basket out of stock), not an orphan |
| inv | sku_demand_daily | stg_inv_sku_demand_daily | Demand per SKU/day — **composite key** (`location_id`+`product_id`+`demand_date`) |
| inv | shrinkage_events | stg_inv_shrinkage_events | Loss/shrinkage |
| inv | receipts | stg_inv_receipts | Warehouse receipts |
| inv | receipt_items | stg_inv_receipt_items | Receipt line items |
| inv | products | stg_inv_products | Extended product data |
| inv | suppliers | stg_inv_suppliers | Supplier master (verisim t_57b1a1ab) |
| inv | supplier_delivery_schedules | stg_inv_supplier_delivery_schedules | Supplier delivery schedule |
| inv | short_ship_events | stg_inv_short_ship_events | Short-ship events vs schedule |
| inv | supplier_credit_memos | stg_inv_supplier_credit_memos | Supplier credit memos |
| inv | dsd_deliveries | stg_inv_dsd_deliveries | Direct-store-delivery headers |
| inv | dsd_delivery_items | stg_inv_dsd_delivery_items | Direct-store-delivery lines |
| pricing | weekly_ads | stg_pricing_weekly_ads | Ad circulars |
| pricing | ad_items | stg_pricing_ad_items | Ad line items |
| timeclock | events | stg_timeclock_events | Clock in/out, breaks |

**Two of the 41 are not a plain single-column mirror**, so a `primary key`
assumption written against this table is wrong for them:
`inv.sku_demand_daily` (`PRIMARY KEY (location_id, product_id, demand_date)`, and
the generator's `ON CONFLICT ... DO UPDATE` **accumulates** into the row, so its
totals are only correct while the day is inside the ingest reach), and
`pos.returns` (a transaction produces at most one return — generator behaviour,
not a DB constraint). `inv.stockout_events` IS keyed by a single `stockout_id`
(so a `unique` test belongs on it), but one of its two sale parents may be NULL
by design — see the row above.

**The count is derived, not maintained.** 41 = the `source()` blocks in
`airflow/dbt/grocery/models/sources.yml`, which was cross-checked against
`grocery_ingest_api.TABLE_CONFIGS` (the registry the ingest DAG loads from and
the readiness sensor probes) and `SOURCE_RELATIONS`: all three list the same 41,
and every one has exactly one staging model. The layer-size numbers in this file
are checked by `airflow/dags/tests/test_manifest_vs_docs.py`, and THIS table's
rows are checked BOTH ways — in both directions — by check 10 of
`airflow/dbt/grocery/tools/check_project_yaml.py`, which fails if a relation the
ingest loads has no row here, if a row here describes a relation the ingest does
not load, or if the stated count disagrees with the table's own row count.
**If a Verisim schema changes** (new column, renamed table), update the matching staging model in `/opt/data-lab/airflow/dbt/grocery/models/staging/` and the source definitions in `sources.yml`.

## Support Source Tables Contract (verisim `support/` → dbt `support/`)

The support pipeline is a **second dbt project** — `airflow/dbt/support/`, its own
`support:` profile, the *same* `grocery` EDW database — fed by a second ingest DAG,
`airflow/dags/support_ingest_api.py`. It expects 14 relations, and it lands them in
**five raw schemas of its own**. The isolation boundary between the two industries is
the raw SCHEMA, not the database, so read the raw-schema column below and never infer
one from the grocery table above.

| Source Schema | Table | Raw (support's own) | Load | dbt Staging Model | Notes |
|---|---|---|---|---|---|
| hr | locations | `raw_support.hr_locations` | full | `stg_support_hr_locations` | Contact-centre sites, not stores: carries `seat_capacity`, `timezone` |
| hr | employees | `raw_support.hr_employees` | full | `stg_support_hr_employees` | Agents/staff; `skill_groups` (queue codes) + `aht_factor` staged |
| support | queues | `raw_support.queues` | full | `stg_support_queues` | `sla_hours` is the per-queue SLA every ticket-SLA number measures against |
| support | categories | `raw_support.categories` | full | `stg_support_categories` | Category reference list, joinable via `tickets.category_id` |
| support | customers | `raw_support.customers` | full | `stg_support_customers` | `email` always carries an `@domain`; old rows repaired at source boot |
| support | tickets | `raw_support.tickets` | delta | `stg_support_tickets` | `created_dt`/`first_response_dt`/`resolved_dt`/`closed_dt`, `reopen_count`, `touch_count`; mutated in place |
| support | ticket_comments | `raw_support.ticket_comments` | full | `stg_support_ticket_comments` | `is_internal` splits agent note from customer-visible reply |
| support | ticket_actions | `raw_support.ticket_actions` | full | `stg_support_ticket_actions` | The ONLY source of reassignment / escalation / SLA-breach |
| voice | calls | `raw_voice.calls` | delta | `stg_support_voice_calls` | `offered_dt`→`connect_dt` is the answer time; `abandoned` + `disposition` |
| chat | sessions | `raw_chat.sessions` | delta | `stg_support_chat_sessions` | `first_response_dt` is the source's claim, NULL when abandoned while waiting |
| chat | messages | `raw_chat.messages` | delta | `stg_support_chat_messages` | `sender_type` is customer \| agent \| **system** — exclude system to count conversation |
| survey | surveys | `raw_survey.surveys` | delta | `stg_support_surveys` | Whole relation, BOTH `is_complete` halves; `interaction_id` is a bare UUID with no FK |
| training | courses | `raw_training.courses` | full | `stg_support_training_courses` | `is_active` is TRUE on every row (see 4 below) |
| training | assignments | `raw_training.assignments` | delta | `stg_support_training_assignments` | `overdue` is a source SWEEP, not a state a row passes through |

14 tables, one staging model each. The relation list, the raw schema per relation and
the load strategy are asserted against `support_ingest_api.TABLE_CONFIGS` by
`airflow/dags/tests/test_support_ingest_contract.py`, which is what keeps the loader
and the support project in step. The table above is prose: check 10 of
`check_project_yaml.py` machine-checks the **grocery** contract only — it counts every
`| schema | table | stg_… |` row across this whole file — which is why this table names
the **raw schema** in its third column rather than a staging model. A second
`stg_`-shaped table here would inflate that count and fail the guard. Keep this section
in step with `airflow/dbt/support/README.md`, the long-form reference for the same
contract.

### Five support properties that will mislead a grocery-only reader

**1. `raw_hr` is NOT shared, and the HR relation names collide.** Support HR is
`raw_support.hr_*`, deliberately. The two industries' HR relations are the same table
names over **different value domains** (only `management` appears in both):

| | grocery | support |
|---|---|---|
| `locations.location_type` | store \| warehouse | contact_center \| satellite |
| `locations` extra cols | `store_sqft`, `num_aisles` | `seat_capacity`, `timezone` |
| `employees.department` | bakery, deli, meat, produce, warehouse, transport, store, management | agent, team_lead, qa, training, management |

Both industries load HR as a `full` reload, so a shared table would have the two
pipelines **wipe each other's rows on every alternate run**, and dbt would resolve two
projects' `source('raw_hr','employees')` onto one node where at least one project's
value-domain test is wrong by construction. This is the single most expensive mistake
available here: it fails silently, on a schedule, in both directions. Enforced by
`test_support_hr_lands_in_raw_support_not_raw_hr`.

**2. Six tables delta, eight reload fully — and the two clocks are not
interchangeable.** `tickets`, `voice/calls`, `chat/sessions`, `chat/messages`,
`surveys` and `training/assignments` are incremental. The other eight (HR ×2, queues,
categories, customers, ticket comments, ticket actions, courses) are `full` because no
route serves a clock for them. **Do not put a business timestamp in a watermark**:
the generator backdates business time and mutates rows in place, so on 2026-10-04 a
business-time watermark stranded 47.1%–100% of every interaction table on the second
run (`chat.messages` 100.0% of 61,491, `voice.calls` 47.1% of 9,999). What makes a
delta sound here is a server **insert** clock (`created_at`) *plus*, on the three
tables whose rows are UPDATEd in place (`tickets`, `surveys`, `assignments`), a
server **state** clock (`updated_at`). Neither alone is complete: the insert clock
returns a row's CURRENT state and so never delivers a resolve, an answer or an
assignment transition; and each watermark is taken from its OWN column's `MAX`, never
the other's.

**3. `survey.surveys` mirrors the whole relation; a RESPONDENT is a filter, not the
table.** `raw_survey.surveys` holds both `is_complete` halves, so unanswered surveys
are present with `nps_score` NULL. Anything that means "a respondent" filters on
`has_nps`, and `mart_support_snps_trend.response_rate_pct` is **answered / sent**, not
"surveys over contacts closed". This mattered: while only respondents were loaded the
same denominator read ~100% and could not be sanity-checked, and an sNPS over
respondents alone is the statistic that looks *best* exactly when service is worst.
Measured after the fix (30-day backfill): chat 45.01%, ticket 22.34%, voice 29.94%
against configured 0.45 / 0.22 / 0.30.

**4. Five columns that used to be unserved are served — and one of them is a trap.**
`hr.employees.skill_groups` and `hr.employees.aht_factor` are published by the support
source only, under `_has_column` guards, so grocery/gas-station OMIT the keys rather
than publishing NULLs (only the support project stages them). `tickets.category_id`
and `tickets.description` are served and staged, with `category_id` carried into
`int_support_interactions`. `training.courses.is_active` is served and staged **but is
TRUE on every row** — no generator path writes FALSE — so a "retired courses" cut is
*empty, not broken*. Do not read an empty result there as "no courses were retired".

**5. Channel and clock traps that survive in the data.** An abandoned **voice** call
has no agent (3,789 measured, 0 attributed), so voice abandonment is a QUEUE fact over
OFFERED calls — do not build a per-agent voice abandon rate. Abandoned **chat**
sessions are different and 991 of 2,805 do carry the agent, so the scorecard's
`abandon_rate_pct` is `abandoned / handled` (numerator structurally inside its own
denominator) while the voice measure is a separate column. Chat's first response must
be derived from the transcripts (earliest `sender_type='agent'` message), never taken
from `sessions.first_response_dt` and never "first row with a non-null `sender_id`",
which would credit the system routing banner to an agent. On a ticket,
`is_resolved` is `resolved_dt IS NOT NULL`, **not** `status`: the generator reopens a
resolved ticket by setting `status='open'` AND `resolved_dt=NULL`, and auto-closes
others to `'closed'` while KEEPING `resolved_dt`, so filtering on `status` counts
reopened tickets as never-resolved and inflates the backlog.

### Support mart definitions that carry a decision

Stated once, in the model header, and asserted by a test — read them there rather than
re-deriving them in a query.

- **FCR is defined once**, in `int_support_interactions.is_first_contact_resolution`,
  and every mart reads that column. It is a POSITIVE claim of resolution on the first
  pass, so an open interaction falls to false rather than "not yet".
- **Abandoned calls stay in the ASA denominator.** `avg_speed_of_answer_seconds`
  (connected) and `avg_speed_of_answer_offered_seconds` (every offered call) are both
  published, because ASA over answered calls alone improves as abandonment rises.
- **The resolution pair is naive/strict over one denominator**:
  `resolution_pct = (resolved + follow_up_ticket) / answered` and
  `strict_resolution_pct = resolved / answered`. A raised follow-up ticket means the
  customer had to come back, so strict is the honest one; the gap between them *is*
  the follow-up rate and is never subtracted twice.
- **sNPS aggregates on the CONTACT's day, not the survey's `sent_date`** — measured
  lag put 5.4% of responses a day later, and `sent_date` aggregation produced
  response rates of 122.09%. **`snps` is %promoters − %detractors**, never
  `avg(nps_score)`, which compresses every score toward the middle; `avg_nps_score`
  is published separately as a different quantity.
- **Occupancy is deliberately absent** from the agent scorecard: no login/available
  state exists in this source, so such a number could not be true. `handle_minutes`
  is the honest effort measure, and `mart_support_voice_service_level` is where
  service level lives.

## Grocery Data Model — Non-Obvious Business Logic

These details come from the Verisim generator but are essential for dbt model work in this repo.

- **Transaction total**: `total = subtotal + tax - coupon_savings - deal_savings`
- **Line item total**: `line_total = (unit_price - discount) * quantity` — discount is per-unit
- **Timeclock events**: 4 types — `clock_in`, `clock_out`, `break_start`, `break_end`
- **`mart_loyalty_cohort.total_spend`**: nullable for members who signed up but never purchased
- **Online order total**: `total = subtotal + service_fee + tax`, with no coupon or
  deal discount column on the source at all (measured 2026-10-04: 500,679 rows,
  0 violations). The service fee is a flat **5.99, untaxed** — charged on
  `delivery` only, never on `pickup` (`assert_online_orders_reconcile` holds all
  of this)
- **Online order status is terminal-or-in-flight, never a funnel**: `stg_online_orders.status`
  cannot express how far an order progressed, so every funnel figure comes from
  `stg_online_order_events`. See `mart_online_channel_daily`'s `orders_*` columns.

### Online revenue is NOT in `mart_daily_revenue`, and `sum(total)` is not revenue

The two things most likely to produce a wrong number from this stack, both
measured on CT107 2026-10-04 (t_93880d32):

1. `mart_daily_revenue` is **POS-only** — it aggregates `stg_pos_transactions` and
   selects `pos_revenue as total_revenue`, so those are the same column
   (`sum` delta $0.00). Online orders are a separate source schema. Online
   COMPLETED revenue is **$360,080,310.09** against **$210,418,615.25** of POS
   revenue, so treating that mart as company revenue understates by ~63%. A
   company figure sums `mart_daily_revenue.total_revenue` and
   `mart_online_channel_daily.completed_revenue`.
2. **A cancelled or no-show online order still carries a full `total`** (29,840 of
   them, $23.2M). `total` is the value an order was PLACED at, not money earned,
   so `sum(total)` over all online orders overstates revenue by ~6.4%. Use
   `completed_revenue`; `placed_order_value` is demand.

Online revenue is also **gross**: `pos.returns` matches 0 of 116,276 rows against
`online.orders`, and `inv.shrinkage_events` carries no order reference at all, so
there is no return offset and no per-channel shrink rate to compute. Full note,
with the queries, in `reporting/DATA_DICTIONARY.md`.

## Superset Quirks

- **First init** `superset init` takes 20–40 min — normal (role/permission sync)
- Container runs as non-root with `HOME=/app/superset_home`. Pip user-installs hit the bind-mounted volume and fail. Use `--target /tmp/pip-extra` + set `PYTHONPATH`
- **Export dashboards**:

```bash
TOKEN=$(curl -s -X POST http://localhost:8088/api/v1/security/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin","provider":"db"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

curl -s \
  -H "Authorization: Bearer ***" \
  "http://localhost:8088/api/v1/dashboard/export/?q=!(1,2)" \
  -o superset/dashboards/export.zip
```

- **Import via API** (used in install.sh):

```bash
curl -s -X POST http://localhost:8088/api/v1/dashboard/import/ \
  -H "Authorization: Bearer $TOKEN" \
  -F "formData=@stacks/superset/dashboards/verisim_grocery_dashboards.zip" \
  -F 'passwords={"databases/Gas_Station.yaml":"postgres","databases/Grocery.yaml":"postgres"}'
```

## Pipeline Data Flow

```
verisim-grocery source DB (port 5499)
  │
  │ Airflow: grocery_ingest_api DAG
  │ (41 source tables → raw_* schemas via API)
  ▼
raw_hr, raw_pos, raw_timeclock, raw_ordering,
raw_fulfillment, raw_transport, raw_inv, raw_pricing, raw_online
  │
  │ dbt run --select staging
  │ (41 SQL views, one per source table)
  ▼
staging (stg_*) — cleaned, typed, renamed columns
  │
  │ dbt snapshot --select snapshots
  │ (SCD2 history; a DIFFERENT dbt command — dbt run never builds these)
  ▼
snapshot (snap_*) — one row per version, dbt_valid_from/dbt_valid_to
  │
  │ dbt run --select marts
  │ (53 materialized tables, business-domain aggregated)
  ▼
mart (mart_*) — revenue, labor, inventory, loyalty, products, etc.
  │
  ├── Superset dashboards (BI)
  ├── CloudBeaver (ad-hoc queries)
  ├── dbt Docs (catalog + lineage + tests)
  └── Marmot (searchable catalog, lineage, glossary)
```

### Staging Layer (41 models)
- Raw → staging is **light** cleanup: column rename, type cast, COALESCE nulls
- Materialized as views (no storage cost)
- One view per source table (1:1 mapping)

### Mart Layer (53 tables)
- Materialized as tables (refreshed on each run)
- Domain-based: daily_revenue, department_performance, loyalty_cohort, etc.
- 63 custom `assert_*` tests across the whole project (freshness, uniqueness, referential integrity); 27 of them read a mart or intermediate model, the other 36 assert staging-level, snapshot or cross-source invariants

### Snapshot Layer (3 SCD2 tables)
- Materialized as tables in the `snapshot` schema, updated IN PLACE — never truncated
- Built by `dbt snapshot` (t_0c0e5528), which is a different dbt command from `dbt run`
- One row per (unique_key, dbt_valid_from); at most one open version per key

## Service Health Checks

Paths here were MEASURED on test CT107 (2026-10-04, t_e348e37c). Two of the
previously documented URLs do not exist and answer 404 on a fully healthy
stack — they were documentation that reported DOWN for a running service:

| Service | URL / command | Measured |
|---------|---------------|----------|
| Postgres EDW | `docker exec postgres pg_isready -h 127.0.0.1 -U postgres -d grocery` | 200 |
| Verisim source DB | `docker exec verisim-grocery pg_isready -U verisim -d grocery` | 200 |
| Airflow webserver + scheduler | `curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/api/v2/monitor/health` | 200 (was `/health` → **404**) |
| Superset | `curl -s -o /dev/null -w "%{http_code}" http://localhost:8088/health` | 200 (was `/api/v1/health` → **404**) |
| dbt Docs | `curl -s -o /dev/null -w "%{http_code}" http://localhost:8082/index.html` | 200 |
| CloudBeaver | `curl -s -o /dev/null -w "%{http_code}" http://localhost:8978` | 200 |
| Marmot | `curl -s -o /dev/null -w "%{http_code}" http://localhost:8980/health` | 200 |

Airflow's is the richer one: `/api/v2/monitor/health` reports the metadatabase,
scheduler, triggerer and dag_processor separately.

**Postgres needs `-h 127.0.0.1`, and this is not cosmetic.** The official image
boots a TEMPORARY server with `-c listen_addresses=''` while it runs
`/docker-entrypoint-initdb.d/*`, so a unix-socket `pg_isready` answers
"accepting connections" DURING init — before `init/01_databases.sql` has
created the airflow/superset/grocery databases. The temp server is not listening
on TCP at all, so a TCP probe can only be answered by the post-init server.
`start.sh`'s readiness gate depends on this; see `wait_for_postgres` there.

```bash
# Postgres EDW (TCP, not the socket — see note above)
docker exec postgres pg_isready -h 127.0.0.1 -U postgres -d grocery

# Verisim source DB
docker exec verisim-grocery pg_isready -U verisim -d grocery

# Airflow webserver + scheduler
curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/api/v2/monitor/health

# Superset
curl -s -o /dev/null -w "%{http_code}" http://localhost:8088/health

# dbt Docs
curl -s -o /dev/null -w "%{http_code}" http://localhost:8082/index.html

# Marmot (trial stack: login bootstrap + pipelines via python3 marmot/bootstrap.py)
# CloudBeaver
curl -s -o /dev/null -w "%{http_code}" http://localhost:8978

# All containers healthy?
docker ps --format "table {{.Names}}\t{{.Status}}" | grep -v Exited
```

## Troubleshooting Guide

| Problem | Check First | Fix |
|---------|------------|-----|
| Pipeline DAG fails on ingest | Is verisim-grocery running? | `docker ps | grep verisim-grocery` |
| Pipeline DAG fails on dbt | Is postgres EDW accessible? | `docker exec postgres psql -U postgres -d grocery -c "SELECT 1"` |
| Airflow DB migration hangs | First start, container exited | `docker compose -f /opt/data-lab/airflow/compose.yaml restart` |
| Superset shows no data | Has the pipeline run successfully? | Check mart tables: `docker exec postgres psql -U postgres -d grocery -c "SELECT COUNT(*) FROM mart.mart_daily_revenue"` |
| Container won't start | Port conflict? | `ss -tlnp | grep <port>` |
| dbt test fails | Schema mismatch? | Re-run ingest first, then dbt |
| Pipeline run is stuck on `wait_for_verisim_readiness` | Is verisim still bootstrapping/backfilling? | `curl -s http://localhost:8010/grocery/status` (want `mode: realtime`) and `curl -s http://localhost:8010/grocery/stats/backfill-progress` (want `in_progress: false`) — the run resumes by itself once the source is ready |
| superset-init taking forever | Normal on first run | Wait 20-40 min; check `/tmp/superset-import.log` |
| Guest at `.x` behaves erratically — connection resets, timeouts, an apparent "sshd wedge" | **A duplicate vmid/MAC on another Proxmox host.** On 2026-09-21 vmid 107 existed on pve2 `.40` *and* on Betty `.10` at once, one MAC, one IP; sessions to `.7` flip-flopped between the two and one died mid-push | Look for the second copy **before rebooting anything**: `scripts/preflight-vmid.sh <vmid> --strict` in the `infra` repo (read-only, asks every host in `hosts.conf`). Rebooting the wrong copy is what made the original diagnosis worse — see `infra/slots.md` and kanban `t_9e2a355d` / `t_b1f18e60` |

## Pipeline Gotchas

- **DAGs start paused** — unpause before triggering (get a JWT first: `POST http://localhost:8080/auth/token`): `curl -X PATCH http://localhost:8080/api/v2/dags/<dag_id> -H 'Content-Type: application/json' -d '{"is_paused": false}'` with the `Authorization: Bearer <access_token>` header
- **The first pipeline run waits for verisim** — `grocery_complete_pipeline` begins with the `wait_for_verisim_readiness` sensor (`airflow/dags/verisim_readiness.py`), which holds `ingest` until the source API is healthy, the generator is in `realtime` mode (bootstrap + 30-day backfill finished), and **every source relation `grocery_ingest_api.TABLE_CONFIGS` loads** (32 tables) is served and — where the raw table does not exist yet — non-empty. The probe list is derived from the ingest DAG's own registry, so a table added to the ingest joins the gate in the same commit; a source that cannot serve one of them now fails *at the sensor* ("waiting for source relation online.orders …") instead of as five 404-ing ingest tasks (`t_17927141`, 2026-09-21). Unpausing the DAGs during provisioning is therefore safe: instead of failing once on `stg_pos_loyalty_point_transactions` (its raw table is never created when the endpoint returns no rows), the run waits for its input. Tuning: `VERISIM_READINESS_TIMEOUT_MIN` (default 120 min), `VERISIM_READINESS_POKE_S` (default 60 s)
- **dbt-docs**: runs `dbt docs generate` as same UID as Airflow. Don't change `user:` in dbt-docs/compose.yaml or PermissionError on logs/dbt.log
- **Ingest uses DROP TABLE ... CASCADE** for full-refresh tables because dbt staging views depend on raw tables; plain DROP TABLE raises DependentObjectsStillExist

## Archiving a Stack

1. Write `RESTORE.md` in the stack dir
2. `docker compose down`
3. `mv stacks/<name> archive/stacks/<name>` and `mv _conf/<name> archive/_conf/<name>`
4. Remove from: start.sh, stop.sh, init.sh (wipe-check list + mkdir + seed section), setup.sh
5. Update AGENTS.md active stacks list

## Init.sh Service Whitelist

init.sh only seeds _conf/ for these 6 services (hardcoded in the script):

```
superset cloudbeaver homepage postgres airflow verisim-grocery marmot
```

If adding a new seeded stack, add its name to: the wipe-check list, the mkdir section, and the seed section in init.sh.
