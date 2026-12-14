#!/usr/bin/env python3
"""
Create the Grocery Operations dashboard in Superset via REST API.

Creates/refreshes the datasets for the 4 mart tables it needs, builds the 10
charts, assembles the dashboard, and links exactly the charts its layout places.

WHO OWNS THIS DASHBOARD
-----------------------
This seed. It used to have a second owner: the hand-exported bundle
`superset/dashboards/verisim_grocery_dashboards.zip` shipped this same dashboard
(`dashboards/Grocery_Operations_5.yaml`) with the same 10 charts, and on every
instance that ran the documented install step the BUNDLE's layout and chart
generation were the ones that rendered — the export converged onto this seed's
dashboard row (its `slug: grocery-operations` is the unique constraint the
importer falls back to) and the layout then named the bundle's charts, leaving
the seed's rows linked to nothing and placed nowhere.

That second writer is retired (t_0f626849). This seed is the ONLY writer of this
dashboard, which is what makes `wipe + reseed` reproduce it: there is no exported
artifact that a reseed could miss.

An instance that ran the OLD install step may still carry the export's chart
generation next to this seed's — the two could never merge, because a dashboard
converges by slug while a CHART converges only by `uuid`
(`commands/chart/importers/v1/utils.py`'s `import_chart()`), so the export's rows
were second `slices` rows with the same names on the same datasets. That is
harmless now: this seed adopts a chart by name+dataset (`_find_chart_ids`,
oldest first) and `PUT`s the canonical payload over it, so re-running the seed
converges the two generations onto ONE row per chart rather than appending
another copy. A one-off clear, if you want the rows gone rather than merged:

```sql
-- remove duplicate-name charts on the same dataset, keeping the lowest id
delete from slices s where exists (
  select 1 from slices t where t.slice_name = s.slice_name
    and t.datasource_id is not distinct from s.datasource_id and t.id < s.id);
```

Usage:
  python3 create_grocery_ops_dashboard.py [--superset-url URL] [--username USER] [--password PASS]
"""

import argparse
import json
import sys
import os
from urllib.parse import urljoin

try:
    import requests
except ImportError:
    print("Installing requests...")
    os.system(f"{sys.executable} -m pip install requests -q")
    import requests

# ── Config ──────────────────────────────────────────────────────────────────
SUPERSET_URL = "http://superset:8088"


def find_grocery_db_id(token, base_url):
    """Find the Grocery database ID by name."""
    r = requests.get(f"{base_url}/api/v1/database/", headers=headers(token))
    r.raise_for_status()
    for db in r.json().get("result", []):
        if db["database_name"] == "Grocery":
            return db["id"]
    raise RuntimeError("Grocery database not found in Superset")


def find_dataset_ids(token, base_url, db_id, table_names):
    """Find dataset IDs for the given mart table names. Returns {table_name: id}.

    Walked page by page (`_superset_lookup.all_pages`): FAB clamps `page_size` to
    100 whatever the request says, so the single `page_size: 200` call this
    replaced saw one page and would have re-registered every dataset past the
    100th. Lowest id per table wins — the listing is `changed_on` DESC, not
    id-ordered (t_3255e0c9).
    """
    from _superset_lookup import all_pages
    result = {}
    for d in all_pages(token, base_url, "/api/v1/dataset/"):
        db = d.get("database")
        row_db_id = db.get("id") if isinstance(db, dict) else db
        if row_db_id != db_id or d["table_name"] not in table_names:
            continue
        if d["table_name"] not in result or d["id"] < result[d["table_name"]]:
            result[d["table_name"]] = d["id"]
    for t in table_names:
        if t not in result:
            print(f"  WARNING: dataset '{t}' not found — registering...")
            ds_id = register_dataset(token, base_url, db_id, t)
            if ds_id:
                result[t] = ds_id
    return result


def register_dataset(token, base_url, db_id, table_name, schema="mart"):
    """Register an existing database table as a Superset dataset."""
    payload = {"database": db_id, "schema": schema, "table_name": table_name}
    r = requests.post(f"{base_url}/api/v1/dataset/", headers=headers(token), json=payload, timeout=10)
    if r.status_code in (200, 201):
        ds_id = r.json()["id"]
        print(f"  ✓ Registered '{schema}.{table_name}' (id={ds_id})")
        return ds_id
    else:
        print(f"  ✗ Failed to register '{schema}.{table_name}': {r.status_code} {r.text[:200]}")
        return None

# ── Auth ─────────────────────────────────────────────────────────────────────
def get_token(url, username, password):
    resp = requests.post(urljoin(url, "/api/v1/security/login"),
        json={"username": username, "password": password, "provider": "db"}, timeout=10)
    resp.raise_for_status()
    return resp.json()["access_token"]

def headers(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

# ── Set main_dttm_col on datasets ────────────────────────────────────────────
def set_main_dttm(token, base_url, ds_id, col):
    """Set the main datetime column on a dataset via PUT."""
    resp = requests.put(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
        headers=headers(token),
        json={"main_dttm_col": col}, timeout=10)
    if resp.status_code == 200:
        print(f"  ✓ Set main_dttm_col='{col}' on dataset {ds_id}")
    else:
        print(f"  ✗ Failed: {resp.status_code} {resp.text[:200]}")

# ── Chart definitions ──────────────────────────────────────────────────────
def build_chart_payload(ds_id, slice_name, viz_type, params_extra, token=None, base_url=SUPERSET_URL):
    """Build a chart payload dict."""
    from _superset_query_context import build_query_context
    base_params = {
        "datasource": f"{ds_id}__table",
        "viz_type": viz_type,
        "time_range": "No filter",
        "datasource_type": "table",
        "adhoc_filters": [],
    }
    base_params.update(params_extra)

    from _superset_chart_params import NON_TIME_VIZ, normalise_metric_params, resolve_viz_type
    # Charts on a temporal dataset need granularity_sqla in params (used by the
    # legacy /superset/explore_json/ endpoint). Auto-resolve from main_dttm_col.
    # Only inject for TIME-SERIES viz types; non-time-series charts (dist_bar,
    # pie, big_number, table, ...) must NOT carry a temporal column or the legacy
    # endpoint applies a broken rolling window ("Applied rolling window did not
    # return any data"). The viz lists live in ONE place — the shared chart-param
    # module — because a local copy is how a `bar` chart is seeded onto a dateless
    # dataset, which the API accepts and the browser 400s (t_13f7778b).
    declared = base_params.get("granularity_sqla") or base_params.get("granularity")
    dttm = None
    if token and not declared and viz_type not in NON_TIME_VIZ:
        try:
            r = requests.get(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
                              headers=headers(token), timeout=10)
            if r.status_code == 200:
                dttm = r.json().get("result", {}).get("main_dttm_col")
                if dttm:
                    base_params["granularity_sqla"] = dttm
        except Exception:
            pass
    viz_type = resolve_viz_type(viz_type, dttm or declared, slice_name)
    base_params["viz_type"] = viz_type

    # pie / big_number charts read the SINGULAR "metric"; without it the tile
    # renders "Unexpected error" forever (orderby: [[null, false]]). The rule and
    # its rationale live in ONE place — superset/_superset_chart_params.py — so
    # the seed, the offline bundle repair and the bundle's regression gate cannot
    # drift apart. Normalise unconditionally: charts seeded before the rule
    # landed are still on live instances, so the payload built here must be able
    # to *repair* them as well as create them (see create_chart). It runs AFTER
    # the viz substitution above, because the substitution can turn a `bar` into
    # `pie` — a family that reads the singular key.
    normalise_metric_params(viz_type, base_params, slice_name)
    
    return {
        "slice_name": slice_name,
        "viz_type": viz_type,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(base_params),
        "query_context": build_query_context(ds_id, base_params, token, base_url),
        "dashboards": [],
    }

def make_metric(col, agg="SUM", label=None):
    # Clean snake_case label so the SQL alias survives pandas postprocessing.
    clean = label or f"{agg.lower()}_{col}"
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col, "type": ""},
        "aggregate": agg,
        "label": clean,
    }

def make_filter(col, op, val, clause="WHERE"):
    """Helper to create an adhoc filter with both old and new API formats."""
    return {
        # New API format (col, op, comparator)
        "col": col,
        "op": op,
        "comparator": val,
        # Old explore_json format (subject, operator, comparator, clause, expressionType)
        "subject": col,
        "operator": op,
        "clause": clause,
        "expressionType": "SIMPLE",
    }

CHARTS = [
    # ── Row 1: Inventory Health KPIs ──
    {
        "ds_key": "mart_inventory_turnover",
        "slice_name": "Stock Aging Breakdown",
        "viz_type": "pie",
        "params": {
            "metrics": [make_metric("quantity_on_hand", "SUM")],
            "groupby": ["stock_aging_category"],
            "show_labels": True,
            "number_format": "SMART_NUMBER",
            "label_type": "key_value_percent",
            "show_legend": True,
            "row_limit": 10,
            "outerRadius": 70,
            "innerRadius": 30,
        },
    },
    {
        "ds_key": "mart_inventory_turnover",
        "slice_name": "Stock Alerts",
        "viz_type": "big_number_total",
        "params": {
            "metric": {
                "expressionType": "SIMPLE",
                "column": {"column_name": "quantity_on_hand", "type": ""},
                "aggregate": "COUNT",
                "label": "COUNT(*)",
            },
            "adhoc_filters": [
                make_filter("stock_aging_category", "IN", ["REORDER_NEEDED", "OUT_OF_STOCK"]),
            ],
            "header_font_size": 0.4,
            "subheader_font_size": 0.15,
            "subheader": "Items Below Reorder or Out of Stock",
            "y_axis_format": ",.0f",
        },
    },
    {
        "ds_key": "mart_inventory_turnover",
        "slice_name": "Avg Days of Supply by Category",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [make_metric("days_of_supply", "AVG")],
            "groupby": ["stock_aging_category"],
            "adhoc_filters": [make_filter("days_of_supply", "IS NOT NULL", None)],
            "row_limit": 10,
            "order_bars": True,
            "y_axis_format": ",.1f",
            "show_legend": False,
            "color_scheme": "supersetColors",
        },
    },
    # ── Row 2: Hourly Patterns ──
    {
        "ds_key": "mart_hourly_sales_pattern",
        "slice_name": "Peak Hours Heatmap",
        "viz_type": "heatmap",
        "params": {
            "all_columns_x": "hour_of_day",
            "all_columns_y": "day_name",
            "metric": make_metric("total_revenue", "SUM"),
            "linear_color_scheme": "blue_white_yellow",
            "normalize_across": "heatmap",
            "y_axis_format": "$,.0f",
            "show_values": True,
        },
    },
    {
        "ds_key": "mart_hourly_sales_pattern",
        "slice_name": "Weekend Revenue by Hour",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [make_metric("total_revenue", "SUM")],
            "groupby": ["hour_of_day"],
            "columns": ["location_name"],
            "adhoc_filters": [make_filter("day_name", "IN", ["Saturday", "Sunday"])],
            "row_limit": 24,
            "order_bars": False,
            "bar_stacked": True,
            "y_axis_format": "$,.0f",
            "show_legend": True,
            "color_scheme": "supersetColors",
        },
    },
    # ── Row 3: Delivery SLA ──
    {
        "ds_key": "mart_delivery_performance",
        "slice_name": "Delivery SLA Trend",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "report_week_start",
            "time_grain_sqla": "P1W",
            "metrics": [
                make_metric("on_time_delivery_pct", "AVG"),
                make_metric("total_orders", "SUM"),
            ],
            "groupby": ["warehouse_name"],
            "seriesType": "line",
            "showLegend": True,
            "y_axis_format": ",.1f",
            "x_axis_time_format": "smart_date",
            "zoomable": True,
        },
    },
    # ── Row 4: Store Weekly KPIs ──
    {
        "ds_key": "mart_store_weekly_summary",
        "slice_name": "Weekly Revenue by Store",
        "viz_type": "dist_bar",
        "params": {
            "granularity_sqla": "week_start",
            "metrics": [make_metric("total_revenue", "SUM")],
            "groupby": ["location_name"],
            "row_limit": 50,
            "order_bars": True,
            "y_axis_format": "$,.0f",
            "show_legend": True,
            "color_scheme": "supersetColors",
        },
    },
    {
        "ds_key": "mart_store_weekly_summary",
        "slice_name": "Shrink % of Revenue Trend",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "week_start",
            "time_grain_sqla": "P1W",
            "metrics": [make_metric("shrink_pct_of_revenue", "AVG")],
            "groupby": ["location_name"],
            "seriesType": "line",
            "showLegend": True,
            "y_axis_format": ",.1f",
            "x_axis_time_format": "smart_date",
            "zoomable": True,
        },
    },
    {
        "ds_key": "mart_store_weekly_summary",
        "slice_name": "Out of Stock Count Trend",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "week_start",
            "time_grain_sqla": "P1W",
            "metrics": [make_metric("out_of_stock_count", "SUM")],
            "groupby": ["location_name"],
            "seriesType": "line",
            "showLegend": True,
            "y_axis_format": ",.0f",
            "x_axis_time_format": "smart_date",
            "zoomable": True,
        },
    },
    {
        "ds_key": "mart_store_weekly_summary",
        "slice_name": "Labor Cost % of Revenue",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "week_start",
            "time_grain_sqla": "P1W",
            "metrics": [make_metric("labor_cost_pct_of_revenue", "AVG")],
            "groupby": ["location_name"],
            "seriesType": "line",
            "showLegend": True,
            "y_axis_format": ",.2f",
            "x_axis_time_format": "smart_date",
            "zoomable": True,
        },
    },
]

def _find_chart_ids(token, base_url, slice_name, ds_id=None):
    """Existing chart ids carrying this slice name on this dataset, oldest first.

    Superset chart ids are instance-local (they drift on every seed/reseed), so
    every lookup in this file is by NAME — never by a hardcoded id. Results are
    oldest-first on purpose: the chart a *first* seed run created is the one most
    likely to predate a later params fix, and reusing it is what lets an already
    seeded instance heal in place instead of accumulating another duplicate.

    Charts that carry the same name but live on a DIFFERENT dataset are reported
    and skipped: re-asserting our params onto them is the "chart built against
    the wrong mart" failure mode, not a repair.

    The lookup lives in `_superset_lookup.chart_rows_by_name()`, shared with
    create_missing_dashboards.py: it pages (FAB serves 100 rows whatever is
    asked — a 500-row request silently hid the OLDEST 'Stock Aging Breakdown',
    id 9, so the broken tile stayed broken) and it walks the unfiltered listing
    when the API refuses the name filter, which it does for any name containing
    `&` (400 "Not a valid rison/json argument"). That refusal used to end this
    function early with an empty list, so the caller created the chart AGAIN on
    every run (t_3255e0c9).
    """
    from _superset_lookup import chart_rows_by_name

    ids = []
    foreign = []
    for c in chart_rows_by_name(token, base_url, slice_name):
        if ds_id is not None and c.get("datasource_id") != ds_id:
            foreign.append((c["id"], c.get("datasource_id")))
            continue
        ids.append(c["id"])
    if foreign:
        print(f"  ℹ '{slice_name}' also exists on other datasets "
              f"{sorted(set(d for _, d in foreign))} — left untouched, "
              f"this chart is seeded on ds {ds_id}")
    if len(ids) > 1:
        print(f"  ⚠ '{slice_name}' has {len(ids)} rows on ds {ds_id} "
              f"(ids {sorted(ids)}) — the oldest is reused and re-asserted; the "
              f"rest are leftovers a failed lookup appended (t_3255e0c9)")
    return sorted(ids)


def create_chart(token, base_url, chart_def, ds_ids):
    ds_id = ds_ids.get(chart_def["ds_key"])
    if not ds_id:
        print(f"  ✗ No dataset ID for '{chart_def['ds_key']}'")
        return None

    payload = build_chart_payload(
        ds_id,
        chart_def["slice_name"],
        chart_def["viz_type"],
        chart_def["params"],
        token,
        base_url,
    )

    # Idempotent AND self-healing: if a chart with this name already exists on the
    # resolved dataset, PUT the canonical payload over the OLDEST one instead of
    # POSTing yet another row. Two defects are closed by that:
    #   * legacy charts built by an earlier version of this seed (e.g. a pie whose
    #     params only carry "metrics", which makes the frontend send
    #     orderby:[[null,false]] and render "Unexpected error") are repaired in
    #     place, so an instance that was seeded before the fix heals without a wipe;
    #   * re-running the seed stops appending a duplicate chart set per run — that
    #     accumulation is how dashboard 1 grew to 80 charts (and 80 rendered tiles)
    #     from 10 definitions.
    existing = _find_chart_ids(token, base_url, chart_def["slice_name"], ds_id)
    if existing:
        cid = existing[0]
        # Never send `dashboards` on a PUT: the payload carries [] for create, and
        # PUTting that would silently UNLINK the chart from its dashboard (the
        # "no chart definition associated with this component" failure).
        update_payload = {k: v for k, v in payload.items() if k != "dashboards"}
        resp = requests.put(urljoin(base_url, f"/api/v1/chart/{cid}"),
            headers=headers(token), json=update_payload, timeout=30)
        if resp.status_code == 200:
            print(f"  ~ Chart '{chart_def['slice_name']}' reused + repaired (ID={cid})")
            return {"id": cid, "slice_name": chart_def["slice_name"]}
        print(f"  ✗ Repair failed '{chart_def['slice_name']}' (ID={cid}): "
              f"{resp.status_code} {resp.text[:300]}")
        return None

    resp = requests.post(urljoin(base_url, "/api/v1/chart/"),
        headers=headers(token), json=payload, timeout=30)

    if resp.status_code == 201:
        result = resp.json()
        cid = result["id"]
        cname = result.get("result", {}).get("slice_name", chart_def["slice_name"])
        print(f"  ✓ Chart '{cname}' (ID={cid})")
        return {"id": cid, "slice_name": cname}
    else:
        print(f"  ✗ Failed '{chart_def['slice_name']}': {resp.status_code} {resp.text[:300]}")
        return None

def _link_charts(token, base_url, dash_id, chart_ids):
    """Link charts to dashboard via the chart's dashboards relationship.

    Without this the frontend shows 'no chart definition associated with this
    component' because the chart metadata isn't hydrated into the dashboard.
    """
    for cid, cname in chart_ids:
        try:
            resp = requests.get(urljoin(base_url, f"/api/v1/chart/{cid}"),
                                headers=headers(token), timeout=10)
            if resp.status_code == 200:
                existing = resp.json().get("result", {}).get("dashboards", [])
                dash_ids = [d["id"] for d in existing if isinstance(d, dict)]
                if dash_id not in dash_ids:
                    dash_ids.append(dash_id)
                requests.put(urljoin(base_url, f"/api/v1/chart/{cid}"),
                             headers=headers(token),
                             json={"dashboards": dash_ids}, timeout=10)
        except Exception as e:
            print(f"  ⚠ Failed to link chart {cid} to dashboard {dash_id}: {e}")


def create_dashboard(token, base_url, chart_ids):
    """Create dashboard with charts arranged in rows of 3."""
    import random, string
    
    def rand_id(prefix="R", n=4):
        return prefix + "".join(random.choices(string.ascii_uppercase + string.digits, k=n))

    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }

    row_idx = 0
    for i in range(0, len(chart_ids), 3):
        row_charts = chart_ids[i:i+3]
        row_id = f"ROW-{row_idx}"
        row_children = []

        for j, (cid, cname) in enumerate(row_charts):
            ckey = f"CHART-{cid}"
            position[ckey] = {
                "type": "CHART", "id": ckey, "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": cid, "width": 4, "height": 60, "sliceName": cname},
            }
            row_children.append(ckey)

        position[row_id] = {
            "type": "ROW", "id": row_id, "children": row_children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        position["GRID_ID"]["children"].append(row_id)
        row_idx += 1

    payload = {
        "dashboard_title": "Grocery Operations",
        "slug": "grocery-operations",
        "published": True,
        "position_json": json.dumps(position),
        "json_metadata": json.dumps({
            "chart_configuration": {},
            "global_chart_configuration": {
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "chartsInScope": [c[0] for c in chart_ids],
            },
            "refresh_frequency": 0,
            "color_scheme": "",
            "label_colors": {},
            "cross_filters_enabled": True,
        }),
    }

    resp = requests.post(urljoin(base_url, "/api/v1/dashboard/"),
        headers=headers(token), json=payload, timeout=30)

    if resp.status_code == 201:
        result = resp.json()
        print(f"  ✓ Dashboard 'Grocery Operations' (ID={result['id']})")
        _link_charts(token, base_url, result["id"], chart_ids)
        return result
    else:
        # Dashboard may already exist — try fetching it
        if resp.status_code == 422:
            list_r = requests.get(urljoin(base_url, "/api/v1/dashboard/"),
                headers=headers(token),
                params={"q": '(page:0,page_size:50,filters:!((col:slug,opr:eq,value:grocery-operations)))'},
                timeout=10)
            if list_r.status_code == 200:
                for d in list_r.json().get("result", []):
                    if d.get("slug") == "grocery-operations":
                        print(f"  ℹ Dashboard already exists (ID={d['id']}) — updating with PUT")
                        resp2 = requests.put(urljoin(base_url, f"/api/v1/dashboard/{d['id']}"),
                            headers=headers(token), json=payload, timeout=30)
                        if resp2.status_code == 200:
                            print(f"  ✓ Dashboard updated (ID={d['id']})")
                            _link_charts(token, base_url, d["id"], chart_ids)
                            return resp2.json()
                        else:
                            print(f"  ✗ Update failed: {resp2.status_code} {resp2.text[:300]}")
                            return None
        print(f"  ✗ Dashboard create/update failed: {resp.status_code} {resp.text[:400]}")
        return None


def _main():
    # The admin credential is the SLOT's, resolved at use by its one owner.
    # `setup.py` reads SUPERSET_ADMIN_PASSWORD (global.env -> global-env-sync.py ->
    # superset/.env -> compose) and refuses rather than fall back to a published
    # value. These literals were only right on a slot whose admin password was
    # never rotated: measured on the first fresh sandbox (pr-1/140, 2026-12-13),
    # setup.py logged in and this script answered 401 — so its dashboard was
    # never seeded at all.
    from setup import USERNAME, admin_password

    parser = argparse.ArgumentParser(description="Create Grocery Operations dashboard")
    parser.add_argument("--superset-url", default=SUPERSET_URL)
    parser.add_argument("--username", default=USERNAME)
    parser.add_argument("--password", default=admin_password())
    args = parser.parse_args()

    print("=" * 60)
    print("Grocery Operations Dashboard Creator")
    print("=" * 60)
    
    token = get_token(args.superset_url, args.username, args.password)
    print("✓ Authenticated\n")

    # Dynamically discover grocery DB ID and dataset IDs
    print("Discovering database and datasets...")
    grocery_db_id = find_grocery_db_id(token, args.superset_url)
    print(f"  Grocery DB ID: {grocery_db_id}")

    needed_tables = [
        "mart_inventory_turnover",
        "mart_hourly_sales_pattern",
        "mart_delivery_performance",
        "mart_store_weekly_summary",
    ]
    ds_ids = find_dataset_ids(token, args.superset_url, grocery_db_id, needed_tables)
    print(f"  Found datasets: {list(ds_ids.keys())}")

    # Step 0: re-sync each dataset's column list from the physical table before
    # anything points at a column. A dataset's columns are a snapshot taken at
    # registration and the marts are CTAS-built on every dbt run, so a dataset can
    # be missing a column that exists today. This is the exact case for
    # mart_hourly_sales_pattern below: it gains the snapshot column `as_of_date`,
    # and Step 1 then sets main_dttm_col to it. With stale metadata that step points
    # the dataset at a column it does not have, and the chart 400s in the browser
    # while the chart API keeps answering 200.
    print("\nStep 0: Refreshing dataset column metadata...")
    from _superset_dataset_metadata import refresh_datasets
    refresh_datasets(token, args.superset_url, ds_ids)
    print()

    # Step 1: Set main_dttm_col on datasets that have date columns
    print("\nStep 1: Configure dataset date columns...")
    for table, col in [
        ("mart_delivery_performance", "report_week_start"),
        ("mart_store_weekly_summary", "week_start"),
        ("mart_hourly_sales_pattern", "as_of_date"),
    ]:
        if table in ds_ids and ds_ids[table]:
            set_main_dttm(token, args.superset_url, ds_ids[table], col)
    print()

    # Step 2: Create charts
    print("Step 2: Creating charts...")
    chart_results = []
    for ch in CHARTS:
        result = create_chart(token, args.superset_url, ch, ds_ids)
        if result:
            chart_results.append((result["id"], result["slice_name"]))
    print(f"  Charts created: {len(chart_results)}/{len(CHARTS)}\n")

    # Step 3: Create/update dashboard
    print("Step 3: Creating dashboard...")
    dash = create_dashboard(token, args.superset_url, chart_results)
    if dash:
        dash_id = dash.get("id") or (dash.get("result", {}) or {}).get("id", "?")
        print(f"\n✅ Dashboard ready!")
        print(f"   URL: {args.superset_url}/superset/dashboard/{dash_id}/")
    else:
        print("❌ Dashboard creation failed. Charts are still available individually.")
        for cid, cname in chart_results:
            print(f"   Chart: {args.superset_url}/explore/?datasource_type=table&datasource_id={cid}")

    # Converge the instance on the seeding contract (superset/_superset_reconcile.py,
    # t_59b72ef4): this seed's link step only ADDS, so a chart a second writer
    # linked to this dashboard stays linked — and renders — unless something
    # unlinks it. Also drops duplicate rows no dashboard places.
    print("\nReconciling chart links and duplicate chart rows...")
    from _superset_reconcile import reconcile
    reconcile(token, args.superset_url)

    print("\nDone.")


def main():
    # One seed at a time (superset/_superset_seed_lock.py, t_59b72ef4): two
    # overlapping seeds both see a chart as absent and both create it, and this
    # seed's link step only ADDS links, so the duplicate renders for ever.
    from _superset_seed_lock import run_locked
    run_locked(_main, "create_grocery_ops_dashboard.py")


if __name__ == "__main__":
    main()
