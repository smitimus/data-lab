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
  - `retired_dashboards.txt` lists dashboards an older bundle shipped and the
    current one does not. The import is additive (`overwrite=true` re-creates and
    updates, never deletes), so `install.sh`'s `retire_dashboards()` deletes them
    by uuid on every import — that is how an instance that imported an older
    bundle converges on the current one.
- **Adding a database connection:** Settings → Database Connections → + Database → PostgreSQL
  - Host: `postgres`, Port: `5432`, Database: `edw`, User: `postgres`, Password: `postgres`
- **First login:** admin / admin → prompted to change password (optional, skip for lab use)
- Data refreshes automatically as the Airflow DAG runs every 15 minutes
