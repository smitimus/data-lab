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

## Key Config Files
- `_conf/superset/superset_config.py` — Superset configuration (seeded from `stacks/superset/superset_config.py` by `init.sh`)
- `stacks/superset/dashboards/` — Exported dashboard JSON files for import

## Usage Notes
- **Dashboard import:** `install.sh` imports `superset/dashboards/*.zip` in the background once Superset is healthy — but only after the marts exist, because each bundled dataset needs its `mart` table. On a fresh install it defers (the first pipeline run has not happened yet); re-run it once the DAG has populated the marts with `bash /opt/data-lab/install.sh --dashboards-only`, which imports idempotently (`overwrite=true`) and reports per object. Manual import: Dashboards → ⋮ → Import → select the zip.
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
    to the current one), and drops dashboards listed in `retired_dashboards.txt`.
    `--check` asserts all of it without writing. Run it after re-exporting.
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
- **...and the links are a contract too** (`install.sh`'s
  `reconcile_dashboard_links()`, right after the import). A dashboard stores its
  charts twice: `position_json` (the tiles) and `dashboard_slices` (the links the
  app hydrates from). The importer only *inserts* links — it never removes the
  ones an earlier import or a `superset-setup` seed run left behind — and a chart
  that is linked but unplaced in the layout is still DRAWN, as an extra tile. So
  after the import `install.sh` makes each bundled dashboard's links equal the
  chart ids its `position_json` names: it unlinks the orphans and re-links a
  layout slot that lost its link (which `superset/setup.py`'s grocery seed does
  on every run, by replacing dash 3's links with its own chart generation). No
  `slices` row is created or deleted; the reconcile is idempotent, so a second
  `--dashboards-only` reports `0 orphan link(s) unlinked, 0 missing link(s)
  linked`. Asserted offline by `bash e2e-testing/test-install-dashboards.sh`.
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
  - Host: `postgres`, Port: `5432`, Database: `edw`, User: `postgres`, Password: `postgres`
- **First login:** admin / admin → prompted to change password (optional, skip for lab use)
- Data refreshes automatically as the Airflow DAG runs every 15 minutes
