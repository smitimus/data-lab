# Cross-Domain Reporting Suite

Executive reporting for the grocery data platform, tying the six data-domain
dashboards into one coherent view. Built as **data-lab#32**.

## Dashboards

| Dashboard | Slug | Domains covered |
|---|---|---|
| **Store — Executive Performance Overview** | `store_performance_exec` | All six (top-line KPIs) |
| Store — Sales, Promotions & Pricing | `store_pos_promotions` | POS & Sales |
| Store — Inventory, Stock & Shrinkage | `store_inventory_shrinkage` | Inventory & Shrinkage |
| Store — Workforce, Attendance & Labor Cost | `store_hr_labor` | HR & Labor |
| Store — Supply Chain & Fulfillment | `store_supply_chain` | Fulfillment / Supply Chain |
| Store — Transport & Fleet | `store_transport_fleet` | Transport & Logistics |
| Store — Loyalty & Retention | `store_loyalty_crm` | Loyalty & CRM |

The Executive Overview surfaces one headline KPI per domain on a single screen:
total revenue, on-hand inventory value, shrink value lost, labor cost, supply-chain
fill rate, transport on-time %, loyalty active rate, and outstanding points liability.

## Refresh cadence

All domain marts are produced by the `grocery_dbt` Airflow DAG (daily). The
Executive Overview reads the same materialized `mart` tables, so it refreshes on
the same daily cadence. Superset charts query the live `grocery` Postgres DB.

## How to add a KPI / domain

Each domain owns a registry entry in `reporting/registry.yml`:

```yaml
- domain: <stable_key>
  dashboard_slug: store_<domain>
  dashboard_title: "Store — <Human Title>"
  kpi_cards: [<metric>, ...]
  datasets_used: [<mart_table>, ...]
  refresh_cadence: daily (grocery_dbt DAG)
```

The per-domain dashboard scripts in `superset/create_missing_dashboards.py`
consume these entries to register datasets and build charts. To add a new
domain: create its marts, append a `reporting/registry.yml` entry, and add a
builder section to `create_missing_dashboards.py`.

## Data dictionary

See `reporting/DATA_DICTIONARY.md` for the mart → business-question mapping per
domain.

## Scheduled reports (executive daily digest)

**Delivery pivoted to S3 (data-lab#35/#36).** Instead of Superset email, the
daily exec digest exports each of the exec dashboard's 8 KPI charts as a CSV (plus a
`manifest.json`) into the object store's `s3://reports/exec-report/<date>/` bucket. The
export runs from the Airflow DAG **`exec_report_s3_export`**
(`airflow/dags/exec_report_s3_export_dag.py`, `airflow/dags/export_exec_report.py`),
scheduled `0 6 * * *`. The store is RustFS since 2026-12-09 (`t_2c9dfdd8`; it was
MinIO), provisioned in `objectstore/compose.yaml` (bucket `reports`; the root
credential is `S3_ACCESS_KEY`/`S3_SECRET_KEY` from `global.env`, generated per host —
see `objectstore/README.md`). The dashboard is resolved **by title**
("Store — Executive Performance Overview"), never by id — ids drift across reseeds
(13 when this section was first written, 10 after the 2026-08 reseed, 11 on the
rebuilt dev/106 of 2026-11-16), which is why a hardcoded id here would be a time bomb.

### Status: armed by provisioning since infra `9cc8f55` (t_ab994210, t_79c54bc0, t_3f6e5dd3)

Measured 2026-11-16 20:42Z, the export now runs by itself: on dev/106
`exec_report_s3_export` is `is_paused=f`, the scheduler created and ran
`scheduled__2026-11-16T06:00:00+00:00` to `success`, and
`reporting/schedule_exec_report.py` inside `airflow-worker` prints **OK/OK/OK**
(`is_paused=False, latest_run=success`) with 8 CSVs + `manifest.json` in
`s3://reports/exec-report/2026-11-16/`. test/107 still reads `t` with zero `dag_run` rows
because it has not run a `deploy.sh` since `9cc8f55`: it arms at its next deploy, not by a
hand unpause (a manual unpause fires the current interval's catch-up run).

That gap is worth keeping in view. Until 2026-11-15 the DAG was paused on both slots with
**zero** `dag_run` rows — no successful run, no failed run, no run — because
`infra/scripts/app-layer.sh` step 8's unpause list did not name it and this script only
*checks* `is_paused` (it reports the state, it does not change it). A provisioned slot
therefore delivered no daily export and looked exactly as healthy as one that did. The last
export in the object store before the fix was `exec-report/2026-10-01/` on dev/106; test/107's
`reports` bucket is empty.

**Decision: it runs on every slot**, not a manual/opt-in job. Nothing about it
is slot-specific — the object store is one of app-layer's required containers,
`objectstore-init` creates the `reports` bucket, and `global.env` carries the `S3_*` keys
the DAG defaults to, on both slots. Two cards carry the fix:

* **t_79c54bc0** (data-lab) — **done.** The DAG could not succeed as originally written:
  unpausing it fires the current `06:00Z` interval, and both attempts failed in ~2 s with
  `429 Client Error: TOO MANY REQUESTS for url: http://superset:8088/api/v1/sqllab/execute/`
  because `superset/superset_config.py` caps `/api/v1/sqllab` at **5 per minute** per
  source IP (`SUPERSET_RL_SQLLAB`, t_d41042aa) while `export()` issued one SQL Lab query
  per chart (8 here). Rather than widen a security control, the export now reads the mart
  tables **straight from the EDW** through the shared connector
  (`record_source_freshness.connect`, read-only session) and keeps Superset only for the
  chart→dataset→table map: 6 metadata calls, **zero** SQL Lab calls. Verified on dev/106
  2026-11-16: both intervals reached `success`, `s3://reports/exec-report/2026-11-16/`
  holds 8 CSVs + `manifest.json`, and the Superset access log for the window has no
  `sqllab/execute` line. `dags/tests/test_exec_report_export.py` (21 cases) fails if a
  per-chart SQL Lab execute is reintroduced.
* **t_3f6e5dd3** (infra) — **done** (`9cc8f55`): added the name to step 8 and `restore.md`
  step 5, so every slot arms it during provisioning. The list those two carry is the
  authority on the count, never a number in prose: as of infra `2c6072f` step 8 names
  **nine** — `grocery_complete_pipeline`, `grocery_dbt`, `grocery_freshness`,
  `grocery_ingest_api`, `grocery_ops_volume`, `grocery_retention`,
  `exec_report_s3_export` (the seventh, `9cc8f55`, this card),
  `airflow_metadata_maintenance` (the eighth, `0862297`, t_fd3b0eec) and
  `grocery_semantic_serve` (the ninth, `2c6072f`, t_0a732573 — the pipeline's `serve`
  child, which a paused slot stalls in `wait_for_completion`). A slot whose `infra`
  checkout predates one of those commits arms exactly one fewer, so read the step 8 list in
  the tree in front of you rather than "eight" or "nine" here.

`airflow/README.md` » "Provisioning arms `exec_report_s3_export`" carries the same decision
and the measured state next to the DAG table.

`reporting/schedule_exec_report.py` is now a **readiness/verification** script
(no longer the Superset `/api/v1/report/` registerer). It confirms the
dashboard, the DAG (via CLI in the worker), and that the S3 bucket holds the
expected files for a given date. Use it to satisfy the "verify a scheduled
report delivers" acceptance criterion of #32:

It reads the console credentials the same way the export DAG does — the
generated `SUPERSET_ADMIN_PASSWORD` / `AIRFLOW_WWW_USER_PASSWORD` first, then the
pre-`t_8bfb10c8` names `SUPERSET_PASS` / `AIRFLOW_PASS`, then the published
`admin` **with a note printed** on the run. Both generated keys reach the worker
through `airflow/compose.yaml`'s shared `environment:` block, so running this
from the host against a rotated stack needs `-e`-equivalent exports (or
`--env-file`); running it in the worker needs nothing. A `note:` line means the
credential is not wired in that shell — it is not a pipeline failure
(`t_8bfb10c8`, review round 1; the failure mode `t_79c54bc0` cost a month).

```bash
python3 reporting/schedule_exec_report.py                # verify (no changes)
python3 reporting/schedule_exec_report.py --run          # also trigger a fresh DAG run
python3 reporting/schedule_exec_report.py --date 2026-07-20
```

It resolves the dashboard by title from bucket `reports` and prints
`PASS: executive S3 report pipeline is verified and delivering.` when all
checks pass — true on a slot that has run a `deploy.sh` since `9cc8f55` (dev/106, measured
2026-11-16). On a slot still behind that commit it reports the paused DAG, which is that
slot's truth, not a bug in the script: the fix there is a deploy, not an edit here.

(Superset's built-in `/api/v1/report/` email/PDF blueprint is intentionally
**not** used — Superset 4.1.2's `/chart/data` endpoint is broken server-side,
and the stock image has no headless browser for screenshots. The Airflow + object-storage
path is the right one; the SQL-Lab step in the middle of it is what t_79c54bc0 removes, and
the rate limit above is why it cannot stay.)

## Regenerating docs

```
cd airflow/dbt/grocery && dbt docs generate
```
