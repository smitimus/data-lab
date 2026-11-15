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
`manifest.json`) into the MinIO `s3://reports/exec-report/<date>/` bucket. The
export runs from the Airflow DAG **`exec_report_s3_export`**
(`airflow/dags/exec_report_s3_export_dag.py`, `airflow/dags/export_exec_report.py`),
scheduled `0 6 * * *`. MinIO is provisioned in `minio/compose.yaml` (bucket
`reports`, creds `admin`/`adminadmin`). The dashboard is resolved **by title**
("Store — Executive Performance Overview"), never by id — ids drift across reseeds
(13 when this section was first written, 10 after the 2026-08 reseed, 4 on dev/106
today), which is why a hardcoded id here would be a time bomb.

### Status: paused on every slot, and it has never delivered a run (t_ab994210)

Do not read this section as "the export runs daily". Measured 2026-11-15 21:04Z:
`exec_report_s3_export` is `is_paused=t` on dev/106 **and** test/107, and
`select count(*) from dag_run where dag_id='exec_report_s3_export'` was **0 on both
slots** — no successful run, no failed run, no run. Nothing arms it:
`infra/scripts/app-layer.sh` step 8's unpause list does not name it, and
`reporting/schedule_exec_report.py` only *checks* `is_paused` (it reports the state, it
does not change it). The last export in MinIO is `exec-report/2026-10-01/` on dev/106;
test/107's `reports` bucket is empty.

The only `dag_run` rows this DAG has ever had are the two failed attempts the measurement
below created on dev/106 — they are evidence, not history, and the DAG was re-paused after
them. A reader who sees them and nothing else is looking at the whole record.

**Decision: it should run on every slot**, not be a manual/opt-in job. Nothing about it
is slot-specific — MinIO is one of app-layer's 14 required containers, `minio-init`
creates the `reports` bucket, and `global.env` carries the `S3_*` keys the DAG defaults
to, on both slots. Two cards carry the fix:

* **t_79c54bc0** (data-lab) — the DAG cannot succeed as written. Unpausing it fires the
  current `06:00Z` interval, and both attempts fail in ~2 s with
  `429 Client Error: TOO MANY REQUESTS for url: http://superset:8088/api/v1/sqllab/execute/`:
  `superset/superset_config.py` caps `/api/v1/sqllab` at **5 per minute** per source IP
  (`SUPERSET_RL_SQLLAB`, t_d41042aa) while `export()` issues one SQL Lab query per chart
  (8 here). The access log shows five `200`s then a `429`, every attempt.
* **t_3f6e5dd3** (infra) — add the name to step 8 and `restore.md` step 5 ("the same
  six" becomes seven). Gated on the card above so no slot starts failing a daily export
  it cannot deliver.

`airflow/README.md` » "The one scheduled DAG provisioning still leaves paused:
`exec_report_s3_export`" carries the same decision next to the DAG table.

`reporting/schedule_exec_report.py` is now a **readiness/verification** script
(no longer the Superset `/api/v1/report/` registerer). It confirms the
dashboard, the DAG (via CLI in the worker), and that the S3 bucket holds the
expected files for a given date. Use it to satisfy the "verify a scheduled
report delivers" acceptance criterion of #32:

```bash
python3 reporting/schedule_exec_report.py                # verify (no changes)
python3 reporting/schedule_exec_report.py --run          # also trigger a fresh DAG run
python3 reporting/schedule_exec_report.py --date 2026-07-20
```

It resolves the dashboard by title from bucket `reports` and prints
`PASS: executive S3 report pipeline is verified and delivering.` when all
checks pass — so on today's slots it reports the paused DAG, which is the truth, not a
bug in the script.

(Superset's built-in `/api/v1/report/` email/PDF blueprint is intentionally
**not** used — Superset 4.1.2's `/chart/data` endpoint is broken server-side,
and the stock image has no headless browser for screenshots. The Airflow + MinIO path
is the right one; the SQL-Lab step in the middle of it is what t_79c54bc0 removes, and
the rate limit above is why it cannot stay.)

## Regenerating docs

```
cd airflow/dbt/grocery && dbt docs generate
```
