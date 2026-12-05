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
`⏳ Skipping semantic/… — not materialised yet` line per table, and the four tiles are
omitted from the layout. After the pipeline has run the serve DAG, re-run the seed and they
are created:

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

Four scripts seed this instance — `setup.py`, `create_grocery_ops_dashboard.py`,
`create_missing_dashboards.py`, `create_data_quality_dashboard.py` — and every one of them
decides *"does this chart exist?"* and then creates it. That is a check-then-act over an HTTP
API with no transaction behind it: **two seed runs that overlap both see "absent" and both
create**. Nothing removes the loser's row afterwards either, because the Grocery Operations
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
- `_conf/superset/superset_config.py` — Superset configuration (seeded from `stacks/superset/superset_config.py` by `init.sh`)
- `stacks/superset/dashboards/` — Exported dashboard JSON files for import

## Usage Notes
- **Dashboard import:** `install.sh` imports `superset/dashboards/*.zip` in the background once Superset is healthy — but only after the marts exist, because each bundled dataset needs its `mart` table. On a fresh install it defers (the first pipeline run has not happened yet); re-run it once the DAG has populated the marts with `bash /opt/data-lab/install.sh --dashboards-only` (on the slot: the deployed tree's root), which imports idempotently (`overwrite=true`) and reports per object. Manual import: Dashboards → ⋮ → Import → select the zip.
- **The bundle is a contract with the importer** (`superset/dashboards/`):
  - A dashboard's layout only survives an import into another instance because
    every CHART node carries `meta.uuid`. Superset's importer rebinds
    `meta.chartId` (a per-instance slice id) from that uuid — `update_id_refs()`
    in `dashboard/importers/v1/utils.py` — and `find_chart_uuids(position)`
    decides which charts the dashboard needs and which ones get linked to it
    (`dashboard_slices`). A node without a uuid keeps the *exporting* instance's
    id, and a chart no node names is never imported: that is a tile saying
    "There is no chart definition associated with this component".
  - `bind_dashboard_layout.py` is the offline repair for that: it binds every
    CHART node to the uuid of the chart it names (through the `_<id>.yaml` suffix
    of the bundled chart file), refuses a node whose chart the bundle does not
    ship, drops a chart that appears twice on one dashboard (legacy layout next
    to the current one), and drops dashboards listed in `retired_dashboards.txt`
    — and then prunes the archive to the CLOSURE of the dashboards it still
    ships: a chart no shipped layout names, a dataset no shipped chart points at
    and a database no shipped dataset points at are dropped too, because the
    importer never imports them while `check_zip_landed()` demands that every
    bundled object landed (retiring a dashboard without its charts turns
    `--dashboards-only` red with "only 10/18 charts present"). `--check` asserts
    all of it without writing — bindings, no orphans, no retired dashboard. Run
    it after re-exporting. Asserted offline by
    `bash e2e-testing/test-bind-dashboard-layout.sh`.
  - `repair_query_context.py` is the sibling repair: every chart must carry a
    `query_context` or the tile renders "Chart has no query context saved".
  - `normalise_chart_metrics.py` is the third repair, for the *metric key of the
    chart family that reads it*: a pie / big_number / big_number_total chart
    reads the singular `params.metric`, and one carrying only the plural
    `metrics` sends `orderby: [[null, false]]` — Superset answers 400 "Field may
    not be null" and the tile renders "Unexpected error" forever *while its
    query_context, every API call and every DB gate stay green* (proved live
    2026-09-21). The rule itself lives in `superset/_superset_chart_params.py`
    and is applied by `create_grocery_ops_dashboard.py` to everything it seeds,
    so the seed and this repair cannot drift; `--check` is the dev-side
    assertion and `e2e-testing/lib/bundle_metrics.py` (run from
    `bash e2e-testing/test-install-dashboards.sh`) asserts the shipped bundle.
    Run all three repairs after re-exporting a bundle.
  - `retired_dashboards.txt` lists dashboards an older bundle shipped and the
    current one does not. The import is additive (`overwrite=true` re-creates and
    updates, never deletes), so `install.sh`'s `retire_dashboards()` deletes them
    by uuid on every import — that is how an instance that imported an older
    bundle converges on the current one.
  - **A dashboard the bundle ships must carry a `slug`.** Superset's importer
    resolves an imported dashboard by uuid first and, when that misses, by the
    model's unique constraint — for `dashboards` that is `slug`
    (`commands/dashboard/importers/v1/utils.py`, then `models/helpers.py`
    `ImportFromDictMixin.import_from_dict` via `cls._unique_constraints()`). A
    bundled dashboard with `slug: null` has nothing to match on, so every import
    creates a SECOND dashboard with the same title next to the one the scripted
    seed already built — plus a parallel generation of its charts, since chart
    identity is the uuid. That is how "Grocery Overview" had two owners
    (t_23a97d10, retired 2026-09-21): `Grocery_Operations_5.yaml` ships
    `slug: grocery-operations` and updates the seed's row in place, one row;
    `Grocery_Overview_4.yaml` shipped `slug: null` and produced a 12th dashboard
    where the gates expect 11. The rule of thumb: a dashboard the bundle cannot
    converge onto an existing row belongs in `retired_dashboards.txt`, not in the
    bundle — the scripted seeds own the dashboards they build.
- **...and the links are a contract too** (`install.sh`'s
  `reconcile_dashboard_links()`, right after the import). A dashboard stores its
  charts twice: `position_json` (the tiles) and `dashboard_slices` (the links the
  app hydrates from). The importer only *inserts* links — it never removes the
  ones an earlier import or a `superset-setup` seed run left behind — and a chart
  that is linked but unplaced in the layout is still DRAWN, as an extra tile. So
  after the import `install.sh` makes each bundled dashboard's links equal the
  chart ids its `position_json` names: it unlinks the orphans and re-links a
  layout slot that lost its link. No `slices` row is created or deleted; the
  reconcile is idempotent, so a second `--dashboards-only` reports `0 orphan
  link(s) unlinked, 0 missing link(s) linked`. Asserted offline by
  `bash e2e-testing/test-install-dashboards.sh`.
- **...and the chart ROWS an import displaces are deleted, not left dead**
  (`install.sh`'s `prune_superseded_charts()`, right after the link reconcile).
  A dashboard converges onto an existing row through its `slug`; a CHART has no
  such identity — `commands/chart/importers/v1/utils.py`'s `import_chart()`
  looks the chart up by `uuid` and nothing else — so an export's chart and a
  scripted seed's chart of the same name on the same dataset are two `slices`
  rows that can never merge. On a virgin instance the seed runs first (it is a
  compose service; the import only runs once the marts exist), so the import adds
  its own generation and points the layout at it: Grocery Operations ends up with
  its 10 charts twice (seed ids 9–18, bundle ids 97–106), the seed's rows linked
  to nothing and placed nowhere (measured 2026-09-21, t_a0dc1643).
  **Grocery Operations has one owner, and the bundle's layout decides it.** The
  seed's generation is the FALLBACK a fresh instance renders before the import
  has run — that is what a wipe cycle has (full-cycle.sh runs no import) and what
  its `11+ dashboards` and DOM gates certify — and the import supersedes it on
  every instance that runs the documented install step. What the import displaces
  is then deleted, under three conditions, all of them required: no dashboard's
  `position_json` names it, no dashboard links it in `dashboard_slices` (the
  precedent is `create_data_quality_dashboard.py`'s `_prune_duplicate_chart()`:
  unlink first, and delete only a chart no other dashboard uses — a chart a
  dashboard still links is kept), and a chart a dashboard THIS IMPORT SHIPPED
  places carries the same `slice_name` AND the same `datasource_id`. Scoped to the
  imported dashboards' uuids, so another dashboard's charts are never candidates;
  idempotent, and the DELETE goes through the API so Superset's own relationship
  handling runs. A chart another dashboard still uses is left alone (it renders
  nowhere on the imported one anyway: the layout does not name it). Asserted
  offline by `bash e2e-testing/test-install-dashboards.sh`. The last condition is
  what makes the prune see the WHOLE displaced generation: while
  `create_missing_dashboards.py` adopted a chart by name alone, its dashboard 3
  linked one of the seed's rows (t_0f87aab9), so that row was spared as "linked
  elsewhere" — a chart identity rule, not a prune rule.
- **The seeds own their dashboards, and assert the same link invariant.** A seed
  addresses its own dashboard by SLUG (`grocery-operations`, `grocery-overview`,
  `data-quality-ops`, ...), never by title, and links exactly the charts its
  layout places — `link_charts_to_dashboard()` REPLACES `dashboard.slices`, so a
  title lookup that lands on somebody else's row rewrites that row's links and
  drops it to "There is no chart definition associated with this component"
  tiles (this is what `superset/setup.py` used to do to the bundled Grocery
  Overview, and why the seed now resolves `grocery-overview` and leaves a
  same-titled dashboard it cannot prove is its own completely alone).
  `GROCERY_OVERVIEW_LAYOUT` lists every chart the seed creates, because a chart
  that is linked but unplaced is still drawn as an extra tile.
- **A chart's identity is NAME + DATASET — adopting one by name alone renders the
  wrong mart.** `create_missing_dashboards.py` builds each dashboard from
  `{dataset, name, viz, params}` definitions and REUSES an existing chart instead of
  appending a duplicate on a re-run, so the lookup has to be scoped to the dataset
  the definition resolved. The same title is shipped on different marts by different
  scripts: `Labor Cost % of Revenue` exists on `mart_store_weekly_summary` (the
  Grocery Operations seed AND the bundle), on `mart_employee_cost` (the HR section)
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
  — or imported with `query_context: null`, which renders "Chart has no query context
  saved. Please save the chart again." — heals on the next seed instead of being
  returned untouched (t_fc196131; its `create_missing_dashboards.py` half did not
  survive the CT106 refresh and is re-landed here as t_8d37df71's disposition). A
  refused PUT (e.g. 422) is reported and the row is still reused, so a dashboard
  never silently loses the tile.
  Note the consequence on a chart the seed used to adopt across datasets: it is now
  built on its own mart, so an instance seeded before the fix carries two tiles of
  that title on one dashboard and heals on the next seed + `install.sh
  --dashboards-only` (the reconcile unlinks the orphan, the prune deletes it when a
  placed chart shares its name and dataset).
- **Dataset column metadata is a snapshot — the seeds refresh it.** A dataset's column list (`table_columns`) is read once, at registration. The marts are CTAS-built on every dbt run, so a mart gaining or renaming a column leaves the dataset stale, and a chart that touches a new column then fails in the *browser* while every API and DB gate stays green (the real case: `mart_hourly_sales_pattern` gaining `as_of_date`, which the seeds point `main_dttm_col` at). Every seed therefore refreshes the datasets it binds charts to, through `_superset_dataset_metadata.py`:
  - `setup.py`, `create_missing_dashboards.py`, `create_grocery_ops_dashboard.py` refresh after resolving datasets and before setting `main_dttm_col` / building charts;
  - `create_data_quality_dashboard.py` calls the same helper,
  - so there is one implementation: `refresh_dataset()` / `refresh_datasets()`.
  The seed scripts import that module, so a slot whose `_conf/superset` is updated by hand must get it too (`init.sh` copies it on a reseed). A whole-instance sweep, without re-running a seed:
  ```bash
  docker exec superset python3 /app/superset_home/_superset_dataset_metadata.py --refresh-all
  ```
- **The stale-metadata gate:** `bash superset/verify_dataset_metadata.sh` compares every `mart` dataset's columns against the EDW and exits non-zero when they disagree (0 clean, 1 stale, 2 unreadable). It runs from `verify_seed.sh`, from `full-cycle.sh --verify` (phase 8) and from `install.sh`'s `verify_superset`, and it needs only the postgres container. Its logic is asserted offline by `bash e2e-testing/test-dataset-metadata-gate.sh`.
- **Adding a database connection:** Settings → Database Connections → + Database → PostgreSQL
  - Host: `postgres`, Port: `5432`, Database: `edw`, User: `postgres`, Password: the generated EDW password (`POSTGRES_PASSWORD` in `global.env`)
- **First login:** `admin`, with the password generated at install time (`SUPERSET_ADMIN_PASSWORD` in `global.env` — the installer and `generate-secrets.sh` write it, and the install banner names where it lives). It is no longer the literal `admin` (t_8bfb10c8), and Superset applies it on first init only, so rotating it later means changing the admin user as well.
- Data refreshes automatically as the Airflow DAG runs every 15 minutes
