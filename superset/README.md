# Apache Superset

## Access
| Item     | Value                              |
|----------|------------------------------------|
| URL      | http://YOUR_SERVER_IP:8088         |
| Username | admin                              |
| Password | admin                              |
| Port     | 8088                               |

## What It Does
BI and dashboarding platform. Pre-loaded with dashboards built on the verisim grocery data marts. Connected to the `edw` PostgreSQL database.

## Served MetricFlow metrics — who reads `semantic.*`

Alongside the `mart` datasets, this instance binds **`semantic`** tables: materialised
MetricFlow metrics, one table per metric × grain (`semantic.metric_fill_rate_month`,
`semantic.metric_ytd_revenue_location_day`, …). They are not dbt models and must never be
edited by hand — `dbt run` does not build them and a hand change is overwritten on the next
pipeline cycle.

| Who | What it does |
|---|---|
| `airflow/dags/semantic_serve.py` | THE writer. A declarative `SERVINGS` tuple (24 specs) is compiled with `mf query --explain` and installed with a transactional `CREATE … __build` → `DROP` → `RENAME`, so a failure leaves the previous table intact. |
| `airflow/dags/grocery_semantic_serve.py` | The DAG (schedule `None`) that runs the writer, triggered by `grocery_complete_pipeline`'s `serve` task **after** `transform`. |
| `superset/setup.py` | Registers each table as a dataset (`SEMANTIC_TABLES`, schema `semantic`), sets `main_dttm_col` to the spec's `metric_time__*` column, and places four tiles on **Grocery Overview**: gross margin % and fill rate (ratios), YTD revenue (a `big_number` over the day-grain cumulative) and week-over-week revenue growth (derived). |
| `superset/create_missing_dashboards.py` | Charts the other 20 served tables on their domain dashboards (t_4b92c809): `list_mart_datasets(..., schema="semantic")` resolves the datasets `setup.py` registered (the mart lookup filters schema `mart`), then binds month-grain ratios as `table` tiles (MAX over the one served row per group), the YTD day-grain cumulatives as `big_number_total` (YTD revenue by city as a per-city `table`), and MTD revenue / DoD growth as day-series `table`s. |
| `airflow/dags/tests/test_semantic_serve_spec.py` | The guard: specs vs the semantic YAMLs, vs `SEMANTIC_TABLES`, vs the chart specs' dataset lookups, vs the DAG wiring. Blocking in CI. |

Why these tables exist at all: a ratio (`fill_rate = picked / requested`), a cumulative
(`ytd_revenue`) and an offset metric (`revenue_wow_growth`) cannot be expressed by a plain
Superset dataset without re-writing the metric's SQL by hand. Serving the compiled SQL keeps
one definition of each metric (the dbt semantics) instead of two.

## The cumulative tile — day grain, and why month grain was wrong

**A cumulative metric is served at `metric_time__day`, and only at day grain** (t_629a4c7a;
the guard asserts it, so a month/week spec fails in CI). MetricFlow evaluates a cumulative at
each `metric_time__<grain>` bucket's **first available date**, so a coarser grain is a series
of "as of the bucket start" values wearing period labels, not a series of period totals.
Measured on test/107 2026-11-22, `semantic.metric_ytd_revenue_month`:

| bucket | value | what it actually was |
|---|---|---|
| `2026-10-01` | 212.86 | revenue on 2026-10-01 alone — the first day with data (the true cumulative through Oct 31 was 4,138,280.37) |
| `2026-11-01` | 4,391,255.72 | cumulative through 2026-11-01 (the true cumulative through Nov 30 was 40,718,237.23) |
| `2026-12-01` | 40,718,237.23 | cumulative through 2026-11-21, the latest data |

Only the last row answered "year to date", and a joined dimension made it worse: month × city
summed to **1,877.46** at the October bucket across three cities against 212.86 ungrouped,
because every group is evaluated at *its own* first date. At `metric_time__day` the same
metric is a correct running total — 40,147,700 on 2026-11-20, 40,718,237 on 2026-11-21 — and
non-decreasing across all 256 rows of the by-city variant.

**Week grain was measured too, and is out for the same reason.** `ytd_revenue --group-by
metric_time__week` returns 13 buckets whose values are the cumulative through each week's
*first* date: `2026-10-12` reads 654,119 (through Oct 12) where the cumulative through Oct 18
is 1,455,034. So the choice is not "day versus month" — it is day versus any grain coarser than
the data, and only day is a running total.

**What day grain brings with it.** MetricFlow fills the day spine to the **end of the
accumulation window**, carrying the last value: `grain_to_date: year` → rows through
2026-12-31, `month` → through the month end. On test/107 that is 40 future-dated rows on every
YTD table (86 rows where 46 days have data). That is MetricFlow's own spine, not a serving
bug, and it is **not** clipped here: the served table stays row-for-row equal to `mf query`, so
a reconcile is a plain diff. Read the **last real date** (`metric_time__day <=` the max
`transaction_date` in `mart.mart_daily_revenue`), and do not build a "latest row" tile on the
future tail.

**Why the tile is a `big_number` and not a `table`.** The by-city day table is 256 rows and the
ungrouped one is 86 — both past a `table` tile's 60-row limit, so a table would truncate the
series mid-flight. The tile therefore shows `MAX(ytd_revenue)` over
`semantic.metric_ytd_revenue_day`, which *is* the latest cumulative because an YTD revenue
series is non-decreasing (measured: zero drops). That identity is a property of the metric, not
of the tile type: **`mtd_revenue` resets at a month boundary** and must never be read this way.
The by-city variant stays materialised and registered (`metric_ytd_revenue_location_day`) for
anyone who needs the JOINED grain, but it is deliberately not on the dashboard — every
non-aggregating tile shape over it is a truncated series. Changing a served table's grain
renames the table, so a tile over it is re-pointed at the new dataset — the seed **updates the
existing chart in place** (see "Chart specs are re-asserted" below), and the old dataset row is
pruned once no chart reads it (see "Left-over `semantic` datasets are pruned too").


**Left-over `semantic` datasets are pruned too (t_bf9db359).** `SEMANTIC_TABLES` lists what the
specs materialise *today*; a re-spec renames a table (`metric_ytd_revenue_location_month` →
`…_day`), so its old dataset was left registered for ever — a picker entry that answers with the
superseded series and no marker. The seed is the DATASET half of the cleanup:

* a dataset in schema `semantic` whose table is **not** in `SEMANTIC_TABLES` is stale;
* a stale dataset **no chart reads** is deleted (`− deleted stale dataset semantic.…`);
* a stale dataset a chart **still reads** is kept and its description stamped `SUPERSEDED — …
  (card t_bf9db359)` naming the chart, because deleting the dataset under a chart is how a tile
  dies with no error (retire that chart through `RETIRED_CHARTS`, below, which is what lets the
  next seed delete the dataset);
* a `semantic` relation whose name does not match `metric_*` is never touched.

This runs on every seed, so a stale dataset cannot outlive one. The table half — and why the
prune refuses a table a chart still reads — is in `airflow/README.md` § "Served MetricFlow
metrics".

**Chart specs are re-asserted, not merely created (t_fec9c741).** A chart's NAME used to be its
whole identity to this seed: an existing name meant "leave it alone", so `viz_type`, `params` and
`datasource_id` stayed frozen at whatever the first seed wrote, and changing a tile's shape in
`setup.py` had no effect on any instance that already had that name. A shape change could only be
shipped by RENAMING the tile — and every rename left the old chart behind as an orphan: on no
dashboard (`link_charts_to_dashboard()` replaces the link set), but still in the chart list and
still a reader of its dataset, so both prunes refused to delete that dataset and its table.

Every seed now compares each chart in `build_chart_specs()` against what it currently is:

| chart exists? | what the seed does |
|---|---|
| no | creates it — `viz_type`, `params`, `datasource_id`, `query_context` |
| yes, shape matches | nothing (`shape matches, nothing to update`) — a re-run of an unchanged seed rewrites no chart |
| yes, shape differs | ONE `PUT` carrying `viz_type`, `datasource_id`, `datasource_type`, `params` and a `query_context` rebuilt from the SAME params, so the saved shape and the saved query cannot disagree (that divergence is the failure the old reuse path would have produced) |
| yes, no `query_context` | rebuilds `query_context` — the zombie repair, unchanged |

"Shape" is `viz_type` + `datasource_id` + the **union** of `params` keys, so a key the spec stops
setting is re-asserted too rather than left behind pointing at a column nothing writes. The
comparison reads the chart **list** row, which carries `viz_type`, `params` and `datasource_id`;
the chart DETAIL endpoint answers `datasource_id: null` (Superset 4.1.2, measured on test/107) and
keeps the id only inside `params["datasource"]`.

A chart this seed no longer creates goes in **`RETIRED_CHARTS`** in `setup.py` — the name plus the
reason. Every seed then deletes the chart, its `dashboard_slices` links and its layout nodes in a
single transaction, so a retired tile cannot survive a seed and cannot render as "there is no
chart definition associated with this component". That is a code path, not a hand-run
`DELETE /api/v1/chart/<id>`: retirement runs **before** the dataset prune, which is what makes one
seed run finish the whole cleanup — chart (this run) → dataset (this run) → table
(`grocery_semantic_serve`'s next run, which no longer sees a chart reading it).

**Ordering, and what a fresh seed does.** The seed runs at stack start, before any pipeline
run, so `semantic.*` does not exist yet: registration is then SKIPPED with an explicit
`⏳ Skipping semantic/… — not materialised yet` line per table, and the 24 semantic tiles
(4 on Grocery Overview from `setup.py`, 20 on the domain dashboards from
`create_missing_dashboards.py`) are omitted from the layout. After the pipeline has run the
serve DAG, re-run the seed and they are created:

```bash
# on the slot (CT107), from the deployed tree's root:
docker compose -f /opt/data-lab/superset/compose.yaml up -d --force-recreate superset-setup
```

A chart bound to a table that did not exist would be created by nothing and render as a
missing tile with no error — which is the failure the Loyalty tiles taught on 2026-08-31.

The `mart` column-metadata gate (`verify_dataset_metadata.sh`) is scoped to `MART_SCHEMA=mart`
and deliberately does not police `semantic`: those tables have no dbt contract to disagree
with, and their column list is refreshed by the same seed path when a spec's shape changes.

## One seed at a time, and the two invariants that proves

Every seed script — `setup.py`, `create_grocery_ops_dashboard.py`,
`create_missing_dashboards.py`, `create_data_quality_dashboard.py`,
`create_support_ops_dashboard.py`, `create_pipeline_health_dashboard.py` —
decides *"does this chart exist?"* and then creates it. That is a check-then-act
over an HTTP API with no transaction behind it: **two seed runs that overlap both
see "absent" and both create**. Nothing removes the loser's row afterwards either, because the Grocery Operations
seed's link step only ever *adds* a link.

Measured on test/107 (2026-11-22, t_59b72ef4): dashboard 1 `grocery-operations` carried 20
`dashboard_slices` rows for the 10 `(slice_name, datasource_id)` pairs its layout places, and
`e2e-testing/dom-scan.sh` counted 20 tiles. The extra ten rows were the deploy's bundled-ZIP
import (`infra/scripts/app-layer.sh` step 8b — it ships its own chart *uuids*, so no seed
adopts its rows) landing while `superset-setup` was still seeding.

Two mechanisms fix that, and both live in the seed:

- **`_superset_seed_lock.py`** — an exclusive `flock` on `${CONF}/superset/.superset-seed.lock`
  (that directory is mounted as `/app/superset_home` by every Superset service, so the mutex
  spans `superset-setup`, a hand re-run in the `superset` container, and the next
  `docker compose up` of it). A second seed **waits** (up to `SUPERSET_SEED_LOCK_TIMEOUT`,
  default 900 s) and then exits 1 rather than becoming a second writer; `flock` is released by
  the kernel on any exit, so a killed seed cannot leave it stuck. It does not cover the ZIP
  import — that writer is ordered by the deploy (kanban t_7c61b262).
- **`_superset_reconcile.py`** — every seed now ends by enforcing the two invariants, so an
  instance converges on the next run whatever left it dirty:
  1. `dashboard_slices` == the chart ids the dashboard's `position_json` places (a linked but
     unplaced chart is drawn as an extra tile);
  2. one `slices` row per `(slice_name, datasource_id)` — the seed adopts the lowest id, so any
     other row is a second writer's leftover. A duplicate that a dashboard **places** is kept
     and reported: a rendered tile is not the cleanup's to delete.
  Both are plain REST calls (`PUT /api/v1/chart/<id>` with `dashboards`, `DELETE
  /api/v1/chart/<id>`), idempotent, and a no-op (two listings, no writes) on a clean instance.
  `setup.py`'s ORM link step additionally prunes a `dashboard_slices` row with *neither* side
  set — the importer leaves one behind and no API can see it.

`verify_seed.sh` [4e] asserts both invariants against the meta DB, and
`e2e-testing/test-seed-concurrent-writers.sh` proves the lock with two real concurrent seed
processes (plus a red control that reproduces the duplicate without it).

## Key Config Files
- `_conf/superset/superset_config.py` — Superset configuration (seeded from `superset/superset_config.py` by `init.sh`)
- `superset/*.py` — the seed scripts, which are the ONLY writer of dashboards and charts (see below)
- `reporting/registry.yml` — the reporting contract: which dashboard each domain publishes and which marts back it. Read by `superset/_superset_registry.py` and enforced by `superset/verify_registry_coverage.py`

## Usage Notes
- **There is ONE provisioning path: the scripted seed.** Dashboards are built by
  the Python scripts chained in `superset/compose.yaml`'s `superset-setup` service:
  `setup.py` → `create_grocery_ops_dashboard.py` → `create_missing_dashboards.py`
  → `create_data_quality_dashboard.py` → `create_support_ops_dashboard.py`
  → `create_pipeline_health_dashboard.py`. There is
  no exported bundle to import and no second writer to drift from (t_0f626849, which
  retired `superset/dashboards/verisim_grocery_dashboards.zip`). Every one of those
  scripts is listed in `init.sh`'s `seed_pairs` manifest — a script that is chained
  but not seeded cannot run on a fresh slot.
- **The support seed has a second caller because `superset-setup` is one-shot
  and runs too early for it.** `superset-setup` starts at stack bring-up, BEFORE
  the support chain's first run, so on a fresh slot the `mart_support_*`
  relations do not exist and `create_support_ops_dashboard.py` DEFERs there.
  `support_complete_pipeline`'s last task `seed_support_dashboard` therefore runs
  the same script (read-only `${CONF}/superset` mount at `/opt/airflow/superset`
  in the airflow containers) AFTER `support_dbt`, with `--require-dashboard` — a
  DEFER or a failed dashboard create FAILS the task (t_e6470d88). That is the
  seed that creates the Contact Center Operations dashboard on a freshly
  provisioned slot; `e2e-testing/full-cycle.sh` phase 9b asserts its 15 charts
  return rows after phase 9's umbrella catch-up run goes green.
- **Seeding waits for the marts.** Each dataset needs its `mart` table to exist, so
  on a fresh install this DEFERS (the first pipeline run has not happened yet);
  re-run it once the DAG has populated the marts:
  ```bash
  bash /opt/data-lab/install.sh --dashboards-only
  ```
  That runs `superset-setup`, then the registry coverage gate, then the metaschema
  assertions, and exits non-zero if any of them is unsatisfied
  (`DASH_STRICT=0` downgrades to a warning). It is idempotent — each chart is
  looked up by name scoped to its own dataset and `PUT` over its existing row — so
  repeating it is how an instance heals.
- **A dashboard whose marts do not exist is DEFERRED, never shipped empty.**
  `create_support_ops_dashboard.py` can only register a dataset for a table that
  exists, so on a slot where the support domain has never run (both support DAGs
  paused, no `raw_support`) its 15 charts cannot be built. Until t_0f626849 it
  created a "Contact Center Operations" dashboard with zero tiles and exited 0 —
  an empty page that `verify_seed.sh` [4c] then failed ("no charts placed in the
  layout") with no visible cause. It now prints `DEFERRED: no support dataset
  resolves`, names the missing `mart_support_*` relations, creates no
  dashboard, and still exits 0; a PARTIAL dashboard fails the seed. Same rule in
  `create_missing_dashboards.py`: a section whose dataset was never registered
  aborts the seed rather than dropping a tile in silence. The umbrella's
  `seed_support_dashboard` task passes `--require-dashboard`, which turns that
  DEFER (or a failed dashboard create) into exit 1 — it runs after the
  transform, where a defer is a defect (t_e6470d88).
- **Why the bundle was retired** (it was real, measured damage, not tidiness):
  - the bundle shipped `query_context: null` on every chart, and because
    Superset's importer leaves an existing chart untouched, re-importing could
    never heal them — 18 charts failed the acceptance gate indefinitely
    (`full-cycle.sh` phase 8, dev 2026-09-21);
  - a DASHBOARD converges by `slug` but a CHART converges by `uuid` alone
    (`commands/chart/importers/v1/utils.py`'s `import_chart()`), so the bundle
    and the seed created duplicate rows and overwrote each other's links, giving
    one page with both good tiles and "no chart definition" tiles;
  - that cost `install.sh` two repair functions, `reconcile_dashboard_links()`
    and `prune_superseded_charts()`, whose only job was repairing
    import-vs-seed collisions. Measured on CT107 with no import in play,
    `dashboard_slices` equals `position_json` on all 11 dashboards with 0
    unlinked slices — so that machinery had no other job and retired too.
  - `retired_dashboards.txt` stays as the record of what the two retired uuids
    were and why: the gas-station dashboard (no fuel mart exists in the EDW any
    more) and the bundle's second "Grocery Overview" (`slug: null`, so the
    importer had no identity to converge on and created a duplicate on every
    run). It has no reader now that there is no additive import to reconcile.
- **A seed owns its dashboard by SLUG, and links exactly what it places.** A seed
  addresses its own dashboard by SLUG (`grocery-operations`, `grocery-overview`,
  `data-quality-ops`, ...), never by title, and links exactly the charts its
  layout places — `link_charts_to_dashboard()` REPLACES `dashboard.slices`, so a
  title lookup that lands on somebody else's row rewrites that row's links and
  drops it to "There is no chart definition associated with this component"
  tiles (this is what `superset/setup.py` used to do to the bundled Grocery
  Overview). `GROCERY_OVERVIEW_LAYOUT` lists every chart the seed creates,
  because a chart that is linked but unplaced is still drawn as an extra tile.
- **A chart's identity is NAME + DATASET — adopting one by name alone renders the
  wrong mart.** `create_missing_dashboards.py` builds each dashboard from
  `{dataset, name, viz, params}` definitions and REUSES an existing chart instead of
  appending a duplicate on a re-run, so the lookup has to be scoped to the dataset
  the definition resolved. The same title is shipped on different marts by different
  scripts: `Labor Cost % of Revenue` exists on `mart_store_weekly_summary` (the
  Grocery Operations seed), on `mart_employee_cost` (the HR section)
  and on `mart_labor_cost_by_department` (the workforce section), and a name-only
  lookup handed dashboard 3 the store-weekly row — plausible numbers, right title,
  wrong mart, grouped by `location_name` instead of `department`. No gate can see
  that: the chart answers 200, its `query_context` is valid, and the DOM renders a
  chart. `_find_chart_id()` therefore requires `ds_id`, reports a same-named chart
  on another dataset and builds the chart the definition asks for
  (`create_grocery_ops_dashboard.py`'s `_find_chart_ids()` applies the same rule),
  and walks the listing page by page — Superset serves at most 100 rows per request
  whatever `page_size` asks (verified: Flask-AppBuilder's `_sanitize_page_args()`
  clamps to `FAB_API_MAX_PAGE_SIZE`, 100 by default and not overridden here), so a
  single "complete-looking" page never sees a chart past the 100th. Asserted offline
  by `bash e2e-testing/test-seed-chart-identity.sh`.
  **A `&` in the chart name breaks the `q` filter — and a refused filter is not an
  empty result (t_3255e0c9).** `q={"filters":[{"col":"slice_name","opr":"eq",
  "value":"A & B"}], …}` answers **400 `Not a valid rison/json argument`** (a space
  is fine; a name that does not exist fails the same way, so it is the character),
  while the unfiltered listing serves every such row. The lookup used to treat
  non-200 as "no such chart", so `Cancellation & No-Show Rate by Channel` grew one
  row per `superset-setup`: 15 chart rows by 2026-11-22, all 15 in dashboard 10's
  `dashboard_slices`. The lookup now falls back to walking the unfiltered listing
  and reports the refusal, and both dashboard seeds share ONE implementation —
  `superset/_superset_lookup.py` (`chart_rows_by_name()`, `dataset_id_by_table()`,
  `all_pages()`), which `init.sh` seeds into `_conf/superset/` beside them. It also
  re-matches the name **client-side** even on the filtered fast path, because a
  server that ignores a filter it was handed must not be able to hand back a
  foreign row; and it takes the LOWEST id, since the listing answers `changed_on`
  DESC. Asserted offline by `bash e2e-testing/test-seed-lookup.sh` (with red
  controls for the missing fallback and for a missing client-side match).
  **`setup.py` carried the same clamp and paid for it (t_8ce57e40).** Its chart
  existence map was one `page_size: 300` call, so once the instance passed 100 charts
  every overview chart looked absent and a reseed CREATED it again — measured on
  CT107 2026-11-22: the eight Grocery Overview tiles were duplicated as ids 122–129
  and the four `Semantic *` tiles as 130–133, with the layout moving to the copies and
  the originals orphaned. It now uses `existing_charts_by_name()`, which walks pages
  and keeps the lowest id per name. `setdefault` had kept the FIRST row the listing
  returned, and the listing answers `changed_on` DESC — the most recently changed
  row, not the oldest — so both that map and `existing_datasets_by_key()` compare
  ids (t_3255e0c9). `setup.py`'s walker is `_superset_lookup.all_pages()` now, the
  same one the two dashboard seeds use.
  **Reuse also RE-ASSERTS the definition.** The payload is built before the existence
  check and the reuse path `PUT`s it over the chart's oldest row (minus `dashboards`,
  which would unlink it), so a chart seeded before `_superset_query_context` existed
  heals on the next seed instead of being returned untouched (t_fc196131). A refused
  PUT (e.g. 422) is reported and the row is still reused, so a dashboard never
  silently loses the tile.
- **The singular-metric rule** — a pie / big_number / big_number_total chart reads
  the singular `params.metric`, and one carrying only the plural `metrics` sends
  `orderby: [[null, false]]` — Superset answers 400 "Field may not be null" and
  the tile renders "Unexpected error" forever *while its query_context, every API
  call and every DB gate stay green* (proved live 2026-09-21). The rule lives in
  `superset/_superset_chart_params.py` and is applied by
  `create_grocery_ops_dashboard.py` to everything it seeds. With the bundle gone it
  has exactly one enforcement point, so it is also asserted structurally by
  `bash e2e-testing/test-superset-provisioning.sh`.
- **Dataset column metadata is a snapshot — the seeds refresh it.** A dataset's column list (`table_columns`) is read once, at registration. The marts are CTAS-built on every dbt run, so a mart gaining or renaming a column leaves the dataset stale, and a chart that touches a new column then fails in the *browser* while every API and DB gate stays green (the real case: `mart_hourly_sales_pattern` gaining `as_of_date`, which the seeds point `main_dttm_col` at). Every seed therefore refreshes the datasets it binds charts to, through `_superset_dataset_metadata.py`:
  - `setup.py`, `create_missing_dashboards.py`, `create_grocery_ops_dashboard.py` refresh after resolving datasets and before setting `main_dttm_col` / building charts;
  - `create_data_quality_dashboard.py` calls the same helper,
  - so there is one implementation: `refresh_dataset()` / `refresh_datasets()`.
  The seed scripts import that module, so a slot whose `_conf/superset` is updated by hand must get it too (`init.sh` copies it on a reseed). A whole-instance sweep, without re-running a seed:
  ```bash
  docker exec superset python3 /app/superset_home/_superset_dataset_metadata.py --refresh-all
  ```
- **The registry<->dashboard coverage gate:** `reporting/registry.yml` states, per
  domain, the dashboard it publishes and the marts that back it — and until
  t_0f626849 nothing read it, so a domain could append a mart, never chart it,
  and every existing gate stayed green. `superset/verify_registry_coverage.py`
  now asserts, in both directions, that every declared `dashboard_title` exists
  as a dashboard AND that every declared `(dashboard, mart)` pair has at least one
  chart on that dashboard reading that mart. It measures by joining the superset
  meta DB (`slices → tables → dashboard_slices → dashboards`) rather than the REST
  API, because the chart list endpoint silently clamps `page_size` to 100 and a
  lookup that "found everything" while looking at the newest hundred is how 18
  charts stayed broken for a month (t_fc196131). It runs from
  `verify_seed.sh` step [5], from `install.sh`'s `verify_registry_coverage()` and as
  its own phase in `full-cycle.sh --verify`.
  ```bash
  docker exec superset python3 /app/superset_home/verify_registry_coverage.py
  docker exec superset python3 /app/superset_home/verify_registry_coverage.py --registry-only  # no DB
  ```
  It deliberately does NOT assert `kpi_cards`: measured live, 5 of the 26 are
  aspirational labels matching no column on any of their own domain's marts, so
  asserting them would ship a gate that is red on a healthy instance.
- **The stale-metadata gate:** `bash superset/verify_dataset_metadata.sh` compares every
  `mart` dataset's columns against the EDW and exits non-zero when they disagree (0 clean, 1 stale, 2 unreadable). It runs from `verify_seed.sh`, from `full-cycle.sh --verify` (phase 8) and from `install.sh`'s `verify_superset`, and it needs only the postgres container. Its logic is asserted offline by `bash e2e-testing/test-dataset-metadata-gate.sh`.
- **Adding a database connection:** Settings → Database Connections → + Database → PostgreSQL
  - Host: `postgres`, Port: `5432`, Database: `edw`, User: `postgres`, Password: the generated EDW password (`POSTGRES_PASSWORD` in `global.env`)
- **First login:** `admin`, with the password generated at install time (`SUPERSET_ADMIN_PASSWORD` in `global.env` — the installer and `generate-secrets.sh` write it, and the install banner names where it lives). It is no longer the literal `admin` (t_8bfb10c8), and Superset applies it on first init only, so rotating it later means changing the admin user as well.
- Data refreshes automatically as the Airflow DAG runs every 15 minutes
