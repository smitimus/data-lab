#!/usr/bin/env python3
"""
Create missing Superset dashboards for HR & Labor, Shrink & Loss, Fulfillment,
Supply Chain, and Store (per-domain) dashboards.

Registers unused mart tables, builds charts, and creates dedicated dashboards
instead of cramming everything into the Data Quality catch-all.

Usage:
  python3 create_missing_dashboards.py [--superset-url URL] [--username USER] [--password PASS]
"""

import json
import sys
import os
from urllib.parse import urljoin

try:
    import requests
except ImportError:
    os.system(f"{sys.executable} -m pip install requests -q")
    import requests

SUPERSET_URL = "http://superset:8088"


def find_grocery_db_id(token, base_url):
    """Find the Grocery database ID by name."""
    r = requests.get(f"{base_url}/api/v1/database/", headers=headers(token))
    r.raise_for_status()
    for db in r.json().get("result", []):
        if db["database_name"] == "Grocery":
            return db["id"]
    raise RuntimeError("Grocery database not found in Superset")


def get_token(url, username, password):
    resp = requests.post(
        urljoin(url, "/api/v1/security/login"),
        json={"username": username, "password": password, "provider": "db"},
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def headers(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def make_metric(col, agg="SUM", label=None):
    # Use a clean snake_case label (no parentheses / function name) so the
    # generated SQL alias survives pandas postprocessing in all viz types.
    # Superset derives the result-column alias from `label`, and labels like
    # "AVG(redemption_rate_pct)" break dist_bar / time-series postprocessing
    # ("None of [Index(...)] are in the [columns]"). A clean label avoids that.
    clean = label or f"{agg.lower()}_{col}"
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col, "type": ""},
        "aggregate": agg,
        "label": clean,
    }


def register_dataset(token, base_url, db_id, table_name, schema="mart"):
    payload = {
        "database": db_id,
        "schema": schema,
        "table_name": table_name,
        "owners": [1],
    }
    resp = requests.post(
        urljoin(base_url, "/api/v1/dataset/"),
        headers=headers(token),
        json=payload,
        timeout=10,
    )
    if resp.status_code in (200, 201):
        ds_id = resp.json().get("id")
        print(f"  ✓ Registered '{schema}.{table_name}' (id={ds_id})")
        return ds_id
    elif resp.status_code == 422:
        # Already exists — recover the existing dataset id so callers can build charts on it.
        ds_id = _find_dataset_id(token, base_url, db_id, table_name, schema)
        if ds_id:
            print(f"  ~ '{schema}.{table_name}' already exists (id={ds_id})")
            return ds_id
        print(f"  ~ '{schema}.{table_name}' may already exist")
        return None
    else:
        print(f"  ✗ Failed '{schema}.{table_name}': {resp.status_code} {resp.text[:100]}")
        return None


def set_main_dttm(token, base_url, ds_id, col):
    resp = requests.put(
        urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
        headers=headers(token),
        json={"main_dttm_col": col},
        timeout=10,
    )
    if resp.status_code == 200:
        print(f"  ✓ Set main_dttm_col='{col}' on dataset {ds_id}")
        return True
    else:
        print(f"  ✗ Failed: {resp.status_code} {resp.text[:100]}")
        return False


def _dataset_dttm_col(token, base_url, ds_id):
    """Fetch the dataset's main_dttm_col (the temporal column), or None."""
    try:
        r = requests.get(
            urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
            headers=headers(token), timeout=10,
        )
        if r.status_code == 200:
            return r.json().get("result", {}).get("main_dttm_col")
    except Exception:
        pass
    return None


def create_chart(token, base_url, ds_id, slice_name, viz_type, params_extra):
    # The payload is built BEFORE the existence check, because a chart this
    # definition already owns is RE-ASSERTED over the existing row rather than
    # returned untouched: a chart seeded before _superset_query_context existed
    # (or imported from the bundle with `query_context: null`) is a zombie that
    # renders "Chart has no query context saved. Please save the chart again.",
    # and every reseed used to skip straight past it (t_fc196131, whose
    # create_missing_dashboards.py half did not survive the CT106 refresh —
    # re-landed here as t_8d37df71's disposition). Reuse is by NAME + DATASET: a
    # same-named chart on ANOTHER dataset is not this definition's chart, and is
    # neither adopted nor overwritten — see _find_chart_id().
    from _superset_query_context import build_query_context
    base_params = {
        "datasource": f"{ds_id}__table",
        "viz_type": viz_type,
        "time_range": "No filter",
        "datasource_type": "table",
        "adhoc_filters": [],
    }
    base_params.update(params_extra)
    from _superset_chart_params import NON_TIME_VIZ, resolve_viz_type
    # Charts on a temporal dataset need granularity_sqla in BOTH params (used by
    # the legacy /superset/explore_json/ endpoint) and query_context (new endpoint).
    # Without it, Superset 4.x returns "Datetime column not provided" for charts
    # whose params don't otherwise reference time (e.g. snapshot marts grouped by a
    # dimension). Auto-resolve from the dataset's main_dttm_col.
    # Only inject for TIME-SERIES viz types; non-time-series charts (dist_bar,
    # pie, big_number, table, ...) must NOT carry a temporal column or the legacy
    # endpoint applies a broken rolling window ("Applied rolling window did not
    # return any data"). The viz lists and the substitution rule live in ONE place
    # — superset/_superset_chart_params.py — because a local copy is how a chart
    # ends up seeded as a time-series viz onto a dateless dataset, which the API
    # accepts and the browser 400s (t_13f7778b).
    declared = base_params.get("granularity_sqla") or base_params.get("granularity")
    dttm = None
    if token and not declared and viz_type not in NON_TIME_VIZ:
        dttm = _dataset_dttm_col(token, base_url, ds_id)
        if dttm:
            base_params["granularity_sqla"] = dttm
    effective_viz = resolve_viz_type(viz_type, dttm or declared, slice_name)
    if effective_viz != viz_type:
        viz_type = effective_viz
        base_params["viz_type"] = viz_type
    # Fix: pie and big_number charts expect singular "metric", not "metrics"
    if viz_type in ("pie", "big_number_total", "big_number"):
        if "metrics" in base_params and "metric" not in base_params:
            val = base_params.pop("metrics")
            if isinstance(val, list) and len(val) > 0:
                base_params["metric"] = val[0]
            elif isinstance(val, dict):
                base_params["metric"] = val
    payload = {
        "slice_name": slice_name,
        "viz_type": viz_type,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(base_params),
        "query_context": build_query_context(ds_id, base_params, token, base_url),
        "dashboards": [],
    }
    # Idempotent AND self-healing: reuse a chart this definition already owns (same
    # name, same dataset) by re-asserting the payload over its OLDEST row, so a
    # reseed repairs params/query_context in place instead of appending another copy
    # or leaving a zombie chart it cannot see. A row on another dataset is never
    # reached here: _find_chart_id() scopes the match (t_0f87aab9).
    existing = _find_chart_id(token, base_url, slice_name, ds_id)
    if existing:
        # Never send `dashboards` on a PUT: the create payload carries [] for it,
        # and PUTting that would silently UNLINK the chart from its dashboard (the
        # "no chart definition associated with this component" failure).
        update_payload = {k: v for k, v in payload.items() if k != "dashboards"}
        resp = requests.put(
            urljoin(base_url, f"/api/v1/chart/{existing}"),
            headers=headers(token),
            json=update_payload,
            timeout=30,
        )
        if resp.status_code == 200:
            print(f"  ~ Chart '{slice_name}' already exists on dataset {ds_id} "
                  f"(id={existing}) — params/query_context re-asserted")
        else:
            # The row is still usable as it stands (a stale chart renders), so the
            # dashboard keeps the tile and the failure is operator-visible here.
            print(f"  ✗ Re-assert failed '{slice_name}' (id={existing}): "
                  f"{resp.status_code} {resp.text[:200]} — the existing chart is reused as-is")
        return {"id": existing, "slice_name": slice_name}
    resp = requests.post(
        urljoin(base_url, "/api/v1/chart/"),
        headers=headers(token),
        json=payload,
        timeout=30,
    )
    if resp.status_code == 201:
        result = resp.json()
        print(f"  ✓ Chart '{slice_name}' (id={result['id']})")
        return {"id": result["id"], "slice_name": slice_name}
    else:
        print(f"  ✗ Failed '{slice_name}': {resp.status_code} {resp.text[:200]}")
        return None


def _find_dataset_id(token, base_url, db_id, table_name, schema="mart"):
    """Existing dataset id for (schema, table_name, db_id), or None.

    Shared with the Grocery Operations seed: `_superset_lookup` pages the
    listing (FAB clamps `page_size` to 100) and takes the LOWEST id, since the
    list is `changed_on` DESC rather than id-ordered. The single
    `page_size: 500` call this replaced saw one clamped page — 70 datasets
    today, so latent, and one more mart or semantic table would have started
    re-registering datasets instead of reusing them (t_8ce57e40, t_3255e0c9).
    """
    from _superset_lookup import dataset_id_by_table
    return dataset_id_by_table(token, base_url, db_id, table_name, schema)


def _find_chart_id(token, base_url, slice_name, ds_id):
    """Existing chart id carrying this slice name ON THIS DATASET, or None.

    Superset chart ids are instance-local, so charts are addressed by NAME — but a
    name is not an identity. Three scripts ship a "Labor Cost % of Revenue": the
    Grocery Operations seed and the bundle both build it on
    `mart_store_weekly_summary`, the HR section below builds it on
    `mart_employee_cost`, and the workforce section builds it on
    `mart_labor_cost_by_department`. Adopting by name alone handed dashboard 3's
    tile the STORE-WEEKLY chart grouped by location instead of the department mart
    grouped by department its own definition declares (t_0f87aab9) — a tile no gate
    can see is wrong, because it renders fine, from the wrong mart. So the dataset
    the caller resolved is part of the lookup: a same-named chart on a DIFFERENT
    dataset is reported and skipped, and the chart this definition asks for is
    built (precedent: create_grocery_ops_dashboard.py's `_find_chart_ids()`).

    The name lookup itself lives in `_superset_lookup.chart_rows_by_name()`: it
    pages, it re-matches the name client-side, and for a name the API refuses to
    filter on (`&` in the value -> 400) it walks the unfiltered listing. A
    refused lookup used to read as "no such chart" here and appended another row
    every seed run — 15 rows for one tile by 2026-11-22 (t_3255e0c9).
    """
    from _superset_lookup import chart_rows_by_name
    rows = chart_rows_by_name(token, base_url, slice_name)
    ids = []
    foreign = []
    for c in rows:
        if c.get("datasource_id") != ds_id:
            foreign.append((c["id"], c.get("datasource_id")))
            continue
        ids.append(c["id"])
    if foreign:
        print(f"  ℹ '{slice_name}' also exists on other datasets "
              f"{sorted(set(d for _, d in foreign))} — not adopted, this "
              f"definition asks for dataset {ds_id}")
    if len(ids) > 1:
        # Not deleted here: a chart another dashboard places must not vanish
        # under it, and this lookup cannot see the layout. Say it out loud
        # instead — an instance seeded before t_3255e0c9 carries one extra row
        # per run, and this is the list an operator deletes.
        print(f"  ⚠ '{slice_name}' has {len(ids)} rows on dataset {ds_id} "
              f"(ids {sorted(ids)}) — reusing {min(ids)}; the rest are leftovers "
              f"a failed lookup appended, not this definition's chart")
    # Oldest first, like the Grocery Operations seed: the row a first seed run
    # created is the one a later run should extend, not the newest duplicate.
    return min(ids) if ids else None


def create_dashboard(token, base_url, chart_ids, title, slug):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    row_idx = 0
    for i in range(0, len(chart_ids), 3):
        row_charts = chart_ids[i : i + 3]
        row_id = f"ROW-{row_idx}"
        row_children = []
        for c in row_charts:
            ckey = f"CHART-{c['id']}"
            position[ckey] = {
                "type": "CHART",
                "id": ckey,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": c["id"], "width": 4, "height": 60, "sliceName": c["slice_name"]},
            }
            row_children.append(ckey)
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": row_children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        position["GRID_ID"]["children"].append(row_id)
        row_idx += 1

    payload = {
        "dashboard_title": title,
        "slug": slug,
        "published": True,
        "position_json": json.dumps(position),
        "json_metadata": json.dumps(
            {
                "chart_configuration": {},
                "global_chart_configuration": {
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "chartsInScope": [c["id"] for c in chart_ids],
                },
                "refresh_frequency": 0,
                "color_scheme": "",
                "label_colors": {},
                "cross_filters_enabled": True,
            }
        ),
    }

    # Check if dashboard with this slug already exists
    list_r = requests.get(
        urljoin(base_url, "/api/v1/dashboard/"),
        headers=headers(token),
        params={"q": f'(page:0,page_size:50,filters:!((col:slug,opr:eq,value:{slug})))'},
        timeout=10,
    )
    if list_r.status_code == 200:
        for d in list_r.json().get("result", []):
            if d.get("slug") == slug:
                print(f"  ℹ Dashboard '{title}' exists (ID={d['id']}) — updating")
                resp2 = requests.put(
                    urljoin(base_url, f"/api/v1/dashboard/{d['id']}"),
                    headers=headers(token),
                    json=payload,
                    timeout=30,
                )
                if resp2.status_code == 200:
                    print(f"  ✓ Updated (ID={d['id']})")
                    # Re-link charts
                    _link_charts(token, base_url, d["id"], chart_ids)
                    return resp2.json()
                print(f"  ✗ Update failed: {resp2.status_code}")
                return None

    # Create new dashboard
    resp = requests.post(
        urljoin(base_url, "/api/v1/dashboard/"),
        headers=headers(token),
        json=payload,
        timeout=30,
    )
    if resp.status_code == 201:
        result = resp.json()
        print(f"  ✓ Dashboard '{title}' (ID={result['id']})")
        _link_charts(token, base_url, result["id"], chart_ids)
        return result
    else:
        print(f"  ✗ Dashboard create failed: {resp.status_code} {resp.text[:200]}")
        return None


def _link_charts(token, base_url, dash_id, chart_ids):
    """Link charts to dashboard via dashboard_slices through the API."""
    for c in chart_ids:
        try:
            # Get current chart's dashboards
            resp = requests.get(
                urljoin(base_url, f"/api/v1/chart/{c['id']}"),
                headers=headers(token),
                timeout=10,
            )
            if resp.status_code == 200:
                chart_data = resp.json()
                existing = chart_data.get("result", {}).get("dashboards", [])
                dash_ids = [d["id"] for d in existing if isinstance(d, dict)]
                if dash_id not in dash_ids:
                    dash_ids.append(dash_id)
                update_resp = requests.put(
                    urljoin(base_url, f"/api/v1/chart/{c['id']}"),
                    headers=headers(token),
                    json={"dashboards": dash_ids},
                    timeout=10,
                )
        except Exception as e:
            print(f"  ⚠ Failed to link chart {c['id']} to dashboard {dash_id}: {e}")


def _main():
    import argparse

    # The slot's admin credential, resolved at use by its one owner (setup.py);
    # a published literal here authenticated only on a never-rotated slot —
    # measured 401 on the first fresh sandbox, pr-1/140, 2026-12-13.
    from setup import USERNAME, admin_password

    parser = argparse.ArgumentParser()
    parser.add_argument("--superset-url", default=SUPERSET_URL)
    parser.add_argument("--username", default=USERNAME)
    parser.add_argument("--password", default=admin_password())
    args = parser.parse_args()

    print("=== Missing Dashboards Creator ===\n")
    token = get_token(args.superset_url, args.username, args.password)
    print("✓ Authenticated\n")

    # Discover grocery DB ID
    grocery_db_id = find_grocery_db_id(token, args.superset_url)
    print(f"Grocery DB ID: {grocery_db_id}\n")

    # ── Step 1: Register unused datasets ─────────────────────────────────────
    print("--- Step 1: Register Datasets ---")
    new_tables = [
        "mart_department_labor",
        "mart_labor_efficiency",
        "mart_employee_productivity",
        "mart_employee_cost",
        "mart_loyalty_cohort",
        # 260831 fix: register the loyalty RFM/engagement datasets up-front.
        # The Loyalty & Retention dashboard (data-lab#26) builds 7 of its 8
        # charts on these two tables; they were only registered later (exec
        # section), so a fresh-seed run silently skipped those charts.
        "mart_loyalty_rfm",
        "mart_loyalty_engagement",
        "mart_shrink_analysis",
        "mart_department_shrinkage",
        "mart_promotion_effectiveness",
        "mart_supply_chain_summary",
        # Vendor & supplier-management (t_3927c122): the mart_vendor_performance
        # vendor view on the Supply Chain dashboard. Registered up-front like the
        # rest so the sections below never skip on an unresolved dataset.
        "mart_vendor_performance",
        # data-lab#26: POS & Sales + Promotions domain
        # mart_daily_revenue is registered by setup.py for Grocery Overview, so
        # `register_dataset` resolves the existing row; it must still be listed
        # here or `ds` never carries it and pos_sections' Daily Revenue Trend is
        # skipped (measured on a wiped meta DB, 2026-12-07 — the chart was absent
        # and nothing said so). setup.py already sets its main_dttm_col.
        "mart_daily_revenue",
        "mart_category_sales_performance",
        "mart_product_price_elasticity",
        "mart_promotion_redemption",
        "mart_promotion_effectiveness",
        # Returns (t_28a1142a): the two returns marts charted on the POS
        # dashboard — the daily detail (refund value by location) and the
        # department-grain rate summary (Return Rate by Department). Registered
        # up-front like the rest so the sections below never skip on an
        # unresolved dataset.
        "mart_returns_analysis",
        "mart_department_returns",
        # Household dimension reads (t_6dbe206b): the two customer-household
        # marts charted on the Loyalty & Retention dashboard. Registered up-front
        # like the rest so the sections below never skip on an unresolved
        # dataset — both are dateless snapshots (segment / household_size grain),
        # so neither carries a main_dttm_col and both tiles are `table` vizzes.
        "mart_customer_segment_penetration",
        "mart_customer_household_size_profile",
        # Price history (t_94abe5ec): the per-category price-change mart charted
        # on the POS dashboard. Registered up-front like the rest so the section
        # below never skips on an unresolved dataset — a dateless per-category
        # snapshot, so it carries no main_dttm_col and its tile is a `table` viz.
        "mart_category_price_changes",
        # data-lab#27: Inventory & Shrinkage domain
        "mart_inventory_valuation",
        "mart_shrinkage_analysis",
        "mart_inventory_turnover",
        # Lost-sales / safety-stock (t_7154d311): the per store-SKU-day demand
        # ledger charted on the Inventory & Shrinkage dashboard. Registered
        # up-front like the rest so the sections below never skip on an
        # unresolved dataset.
        "mart_lost_sales_safety_stock",
        # data-lab#28: HR & Labor domain
        "mart_labor_cost_by_department",
        "mart_attendance_compliance",
        # data-lab#30: Transport & Logistics domain
        "mart_route_efficiency",
        "mart_fleet_cost",
        "mart_fleet_utilization",
        "mart_transport_daily_metrics",
        # Online / e-commerce domain (t_93880d32). Registered with the rest rather
        # than lazily inside the section: the section's charts bind by the resolved
        # dataset id, and a dataset registered only when the section runs is what
        # made the Loyalty tiles silently skip on a fresh seed (see the 260831 note
        # above). The marts themselves must exist first — registration 422s on a
        # missing table — so this domain appears only once `run_marts` has built
        # them, which is the same dependency the other domains have.
        "mart_online_channel_daily",
        "mart_online_fulfillment",
    ]

    ds = {}
    for table in new_tables:
        ds_id = register_dataset(token, args.superset_url, grocery_db_id, table)
        if ds_id:
            ds[table] = ds_id

    # Also pick up the ids of tables we'll build charts on that were already
    # registered (registration answers 422 for those and resolves them by name, so
    # this is the belt-and-braces path). The listing goes through the shared helper
    # because this endpoint IGNORES a plain `page`/`page_size` param — it only
    # honours the RISON `q` form, and a listing that silently returns one short page
    # is how a seed ends up binding charts to whatever it happened to see.
    from _superset_dataset_metadata import list_mart_datasets, refresh_datasets
    registered = list_mart_datasets(token, args.superset_url, grocery_db_id)
    for tbl in new_tables:
        if tbl not in ds and tbl in registered:
            ds[tbl] = registered[tbl]

    # Served MetricFlow semantic tables (t_4b92c809): the 20 `semantic.metric_*`
    # datasets registered by `setup.py` (`SEMANTIC_TABLES`) that had no chart.
    # They live in schema `semantic`, which the mart listing above filters OUT
    # (`list_mart_datasets` defaults to schema 'mart'), so they are listed
    # separately and merged into the same `ds` map `_bind` resolves against.
    # `setup.py` runs first in the seed chain and registers every one of them; a
    # table absent here is the fresh-slot state before the serve DAG has run —
    # `_bind` prints the skip and continues rather than failing the seed, and a
    # later seed run adds the tile (the mart sections keep the hard failure).
    semantic_tables = [
        # labor / attendance
        "metric_attendance_rate_month",
        "metric_no_show_rate_month",
        "metric_schedule_attainment_rate_month",
        "metric_labor_cost_variance_month",
        "metric_ytd_labor_cost_day",
        # sales / revenue (POS & promotions)
        "metric_avg_transaction_value_month",
        "metric_avg_transaction_value_location_month",
        "metric_discount_rate_pct_month",
        "metric_gross_margin_pct_location_month",
        "metric_mtd_revenue_day",
        "metric_revenue_dod_growth_day",
        "metric_ytd_revenue_location_day",
        # fulfillment / supply chain
        "metric_fulfillment_completion_rate_month",
        "metric_ytd_fulfillment_volume_day",
        # inventory / shrink
        "metric_ytd_shrink_value_day",
        # loyalty
        "metric_avg_lifetime_value_month",
        "metric_avg_points_per_member_month",
        "metric_avg_loyalty_transaction_value_month",
        # transport
        "metric_on_time_delivery_pct_month",
        "metric_transport_completion_rate_month",
    ]
    semantic = list_mart_datasets(token, args.superset_url, grocery_db_id,
                                  schema="semantic")
    for tbl in semantic_tables:
        if tbl in semantic:
            ds[tbl] = semantic[tbl]
    print()

    # ── Step 1b: Refresh dataset column metadata ─────────────────────────────
    # A dataset's column list is a snapshot taken at registration; the marts are
    # CTAS-built on every dbt run, so a mart gaining or renaming a column leaves the
    # dataset stale. Stale metadata is invisible to the chart API (200 with data) and
    # breaks the tile in the browser only, so it has to be healed before Step 2 sets
    # main_dttm_col and Step 3 binds the charts.
    print("--- Step 1b: Refresh Dataset Column Metadata ---")
    ok, failed = refresh_datasets(token, args.superset_url, ds)
    print(f"  ✓ {ok} dataset(s) refreshed, {failed} failed\n")

    # ── Step 2: Set date columns ─────────────────────────────────────────────
    print("--- Step 2: Configure Date Columns ---")
    date_map = {
        "mart_department_labor": "report_date",
        "mart_labor_efficiency": "scheduled_date",
        "mart_employee_productivity": "sale_date",
        "mart_employee_cost": "scheduled_date",
        "mart_loyalty_cohort": "signup_date",
        "mart_shrink_analysis": "event_date",
        "mart_department_shrinkage": "report_date",
        "mart_promotion_effectiveness": "ad_week_start",
        "mart_supply_chain_summary": "order_date",
        # data-lab#26: POS & Sales + Promotions domain
        "mart_category_sales_performance": "transaction_date",
        "mart_product_price_elasticity": "sale_month",
        "mart_promotion_redemption": "valid_from",
        "mart_promotion_effectiveness": "ad_week_start",
        # Returns (t_28a1142a): mart_returns_analysis is dated on return_date
        # (the day the refund was processed), so its `bar` tile stays a
        # time-series chart. mart_department_returns is an all-time snapshot
        # with NO date column — it carries no main_dttm_col (and its single
        # tile is a `table`, not a time-series viz).
        "mart_returns_analysis": "return_date",
        # data-lab#27: Inventory & Shrinkage domain
        "mart_inventory_valuation": "as_of_date",
        "mart_shrinkage_analysis": "event_date",
        "mart_inventory_turnover": "last_receipt_dt",
        # Lost-sales / safety-stock (t_7154d311): the mart's grain is
        # (location_id, product_id, demand_date), so `demand_date` is its
        # temporal column. It is set even though the two tiles are `bar` (which
        # create_chart treats as time-series): resolve_viz_type() reads this
        # column, and a dateless dataset would silently rewrite `bar` to `pie`.
        "mart_lost_sales_safety_stock": "demand_date",
        # data-lab#28: HR & Labor domain
        "mart_labor_cost_by_department": "report_date",
        "mart_attendance_compliance": "report_date",
        # data-lab#30: Transport & Logistics domain
        "mart_route_efficiency": "as_of_date",
        "mart_fleet_cost": "as_of_date",
        "mart_fleet_utilization": "first_load_date",
        "mart_transport_daily_metrics": "load_date",
        # Online / e-commerce domain (t_93880d32). Both marts are keyed on the
        # PLACEMENT day (`order_date`), not the day the order completed, so that
        # is the temporal column — the same reason mart_daily_revenue uses
        # `transaction_date` rather than a settlement date.
        "mart_online_channel_daily": "order_date",
        "mart_online_fulfillment": "order_date",
    }
    for table, col in date_map.items():
        if table in ds and ds[table]:
            set_main_dttm(token, args.superset_url, ds[table], col)
    print()

    # ── Step 3: Create charts ────────────────────────────────────────────────
    print("--- Step 3: Create Charts ---")

    # _bind SECTIONS CHARTS — create one chart per section and collect it.
    #
    # A section whose `key` is not in `ds` used to be skipped in SILENCE, and
    # that is the exact defect that cost the Loyalty dashboard 7 of its 8 charts
    # (260831 note above) — and, measured on a wiped CT107 meta DB 2026-12-07,
    # the Daily Revenue Trend and Pick Accuracy tiles were missing the same way.
    # A chart that cannot be built because its dataset was never registered is a
    # PROVISIONING DEFECT, not a design choice: record it and fail the seed below
    # rather than shipping a dashboard that is quietly short a tile.
    skipped = []

    def _bind(sections, bucket):
        for sec in sections:
            ds_id = ds.get(sec["key"])
            if not ds_id:
                if sec.get("schema") == "semantic":
                    # A served MetricFlow table that is not materialised yet is a
                    # legitimate fresh-slot state, not a provisioning defect: the
                    # serve DAG runs after the marts (setup.py omits its four
                    # Grocery Overview semantic tiles the same way — see
                    # superset/README.md "Ordering, and what a fresh seed does").
                    # Print it and continue; a seed run after the serve DAG
                    # creates the tile. Mart marts keep the hard failure below.
                    print(f"  ⏳ Skipping {sec['key']} — semantic table not "
                          f"materialised yet ({sec['name']})")
                    continue
                skipped.append((sec["key"], sec["name"]))
                continue
            c = create_chart(token, args.superset_url, ds_id, sec["name"],
                             sec["viz"], sec["params"])
            if c:
                bucket.append(c)

    # ═══ HR & LABOR DASHBOARD ════════════════════════════════════════════════
    hr_charts = []

    hr_sections = [
        {
            "key": "mart_department_labor",
            "name": "Attendance Rate by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("attendance_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_department_labor",
            "name": "Hours Utilization by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("hours_utilization_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_department_labor",
            "name": "Cost Variance by Location",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("cost_variance", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_labor_efficiency",
            "name": "Shift Completion Rate",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("completion_rate_pct", "AVG", label="Avg Completion %"),
                "subheader": "Shift Completion Rate",
            },
        },
        {
            "key": "mart_labor_efficiency",
            "name": "No-Show Rate by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("no_show_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_employee_productivity",
            "name": "Revenue per Hour by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("revenue_per_hour", "AVG")],
                "groupby": ["department"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_employee_cost",
            "name": "Labor Cost % of Revenue",
            "viz": "line",
            "params": {
                "metrics": [make_metric("labor_pct_of_revenue", "AVG")],
                "groupby": ["location_name"],
                "row_limit": 365,
            },
        },
        {
            "key": "mart_loyalty_cohort",
            "name": "Member Count by Tier",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("member_id", "COUNT_DISTINCT")],
                "groupby": ["loyalty_tier"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_loyalty_cohort",
            "name": "Avg Spend by Tier",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("tier_avg_spend", "AVG")],
                "groupby": ["loyalty_tier"],
                "row_limit": 10,
            },
        },
    ]
    _bind(hr_sections, hr_charts)

    # ═══ WORKFORCE / ATTENDANCE / LABOR COST DASHBOARD (data-lab#28) ════════
    # Re-uses existing HR/Labor datasets (mart_department_labor, mart_labor_efficiency,
    # mart_employee_productivity, mart_employee_cost) plus the two new marts.
    wf_charts = []
    wf_sections = [
        {
            "key": "mart_department_labor",
            "name": "Scheduled vs Actual Hours by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("scheduled_hours", "SUM"), make_metric("actual_hours", "SUM")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_labor_cost_by_department",
            "name": "Actual Labor Cost by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("actual_cost", "SUM")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_labor_cost_by_department",
            "name": "Labor Cost % of Revenue",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("labor_cost_pct_of_revenue", "AVG")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_attendance_compliance",
            "name": "No-Show Rate by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("no_show_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_attendance_compliance",
            "name": "Late-Arrival Rate by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("late_arrival_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_attendance_compliance",
            "name": "Break Compliance Rate",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("break_compliance_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_attendance_compliance",
            "name": "Overtime Rate by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("overtime_rate_pct", "AVG")],
                "groupby": ["department"],
                "row_limit": 20,
            },
        },
        # ── Served MetricFlow metrics — labor (t_4b92c809) ─────────────────
        # The 20 served `semantic.metric_*` tables that had a dataset and 0
        # charts (reach-map gap t_4b92c809, decision desk option 1) are charted
        # on their domain dashboard. The served table is ONE ROW PER MetricFlow
        # group-by (`airflow/dags/semantic_serve.py` SERVINGS), so MAX over a
        # group's single row IS that group's value and cannot multiply; `table`
        # is a NON_TIME_VIZ, so no granularity_sqla is injected (the legacy
        # endpoint applies its broken rolling window to one). The YTD tile is
        # the big-number shape the Grocery Overview YTD revenue tile
        # established: MAX of a non-decreasing day-grain cumulative is its
        # latest value (measured 0 drops across all 31 day rows on test/107).
        {
            "key": "metric_attendance_rate_month",
            "schema": "semantic",
            "name": "Semantic Attendance Rate % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("attendance_rate", "MAX",
                                        label="attendance_rate")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_no_show_rate_month",
            "schema": "semantic",
            "name": "Semantic No-Show Rate % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("no_show_rate", "MAX",
                                        label="no_show_rate")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_schedule_attainment_rate_month",
            "schema": "semantic",
            "name": "Semantic Schedule Attainment Rate (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("schedule_attainment_rate", "MAX",
                                        label="schedule_attainment_rate")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_labor_cost_variance_month",
            "schema": "semantic",
            "name": "Semantic Labor Cost Variance (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("labor_cost_variance", "MAX",
                                        label="labor_cost_variance")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_ytd_labor_cost_day",
            "schema": "semantic",
            "name": "Semantic YTD Labor Cost (latest)",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("ytd_labor_cost", "MAX",
                                      label="ytd_labor_cost"),
                "subheader": "year to date, through the latest loaded day",
                "y_axis_format": "$,.0f",
            },
        },
    ]
    _bind(wf_sections, wf_charts)

    # ═══ SHRINK & LOSS DASHBOARD ═════════════════════════════════════════════
    shrink_charts = []
    shrink_sections = [
        {
            "key": "mart_shrink_analysis",
            "name": "Shrink Value Lost by Type",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["shrinkage_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_shrink_analysis",
            "name": "Shrink Value Lost by Location",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_shrink_analysis",
            "name": "Daily Shrink Trend",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["shrinkage_type"],
                "granularity_sqla": "event_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
        {
            "key": "mart_department_shrinkage",
            "name": "Shrink % of Revenue by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("shrink_pct_of_revenue", "AVG")],
                "groupby": ["department_name"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_department_shrinkage",
            "name": "Value Lost by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["department_name"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_promotion_effectiveness",
            "name": "Promotion Revenue Impact",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_revenue", "SUM")],
                "groupby": ["ad_name"],
                "row_limit": 20,
            },
        },
        # Served MetricFlow metric — YTD shrink (t_4b92c809): big-number shape,
        # MAX of the non-decreasing day-grain cumulative (397 rows on test/107,
        # 0 drops through 12-31).
        {
            "key": "metric_ytd_shrink_value_day",
            "schema": "semantic",
            "name": "Semantic YTD Shrink Value (latest)",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("ytd_shrink_value", "MAX",
                                      label="ytd_shrink_value"),
                "subheader": "year to date, through the latest loaded day",
                "y_axis_format": "$,.0f",
            },
        },
    ]
    _bind(shrink_sections, shrink_charts)

    # ═══ SUPPLY CHAIN DASHBOARD (data-lab#29) ══════════════════════════════
    # Register the new #29 marts as datasets and build charts for the dedicated
    # store_supply_chain dashboard (replacing the legacy supply-chain slug).
    #
    # mart_fulfillment_pick_accuracy belongs to this list: its Pick Accuracy tile
    # is declared in supply_sections below, but with the mart absent from `ds` the
    # chart was skipped in silence (measured on a wiped meta DB 2026-12-07 — the
    # tile was missing and the seed still exited 0). The mart has no date column
    # (grain: one row per fulfillment), so it needs no main_dttm_col entry.
    for t in ("mart_supply_chain_kpis", "mart_order_cycle_time",
              "mart_order_fulfillment_funnel", "mart_fulfillment_pick_accuracy",
              "mart_vendor_performance"):
        if t not in ds:
            ds_id = register_dataset(token, args.superset_url, grocery_db_id, t)
            if ds_id:
                ds[t] = ds_id
    sc_date_map = {
        "mart_supply_chain_kpis": "report_date",
        "mart_order_cycle_time": "order_date",
        "mart_order_fulfillment_funnel": "order_date",
    }
    for t, col in sc_date_map.items():
        if t in ds and ds[t]:
            set_main_dttm(token, args.superset_url, ds[t], col)

    supply_charts = []
    supply_sections = [
        {
            "key": "mart_supply_chain_summary",
            "name": "Order-to-Delivery Days (All Stages)",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("hours_to_fulfill", "AVG")],
                "groupby": ["order_status"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_supply_chain_summary",
            "name": "Pipeline Stage Distribution (Supply Chain)",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("order_id", "COUNT_DISTINCT")],
                "groupby": ["order_status"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_supply_chain_summary",
            "name": "Days to Approve by Status",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("hours_to_fulfill", "AVG")],
                "groupby": ["order_status"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_supply_chain_summary",
            "name": "Hours in Transit by Route",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("hours_in_transit", "AVG")],
                "groupby": ["load_status"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_supply_chain_kpis",
            "name": "Fill Rate %",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("fill_rate_pct", "AVG")],
                "groupby": ["warehouse_location_id"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_supply_chain_kpis",
            "name": "On-Time Delivery Rate %",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("on_time_rate_pct", "AVG")],
                "groupby": ["warehouse_location_id"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_supply_chain_kpis",
            "name": "Short Rate %",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("short_rate_pct", "AVG")],
                "groupby": ["warehouse_location_id"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_order_cycle_time",
            "name": "Avg Order→Fulfillment Hours",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("order_to_fulfill_hours", "AVG")],
                "groupby": ["warehouse_location_id"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_order_cycle_time",
            "name": "Avg Order→Delivery Hours",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_order_to_delivery_hours", "AVG")],
                "groupby": ["store_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_fulfillment_pick_accuracy",
            "name": "Pick Accuracy (Fill Rate %)",
            # `pie`, NOT `bar`, and it is a property of the MART: this table's
            # grain is one row per fulfillment and it carries no date column, and
            # a time-series viz (`bar`) on a dataless dataset makes the browser's
            # legacy /superset/explore_json/ call answer 400 — the tile rendered
            # "Unexpected error" on a correctly seeded instance while
            # /api/v1/chart/data answered 200 with 8 rows, so every API/DB gate
            # stayed green (pr-1/140, slice 54, t_13f7778b). `pie` is the family
            # this stack renders on any dataset. create_chart also enforces the
            # rule (superset/_superset_chart_params.resolve_viz_type) so a future
            # tile cannot re-introduce the shape silently.
            "viz": "pie",
            # mart_fulfillment_pick_accuracy is grained one row per fulfillment
            # and carries NO warehouse_location_id (measured on CT107 2026-12-07):
            # grouping by it made the chart 400 with "Columns missing in dataset"
            # the moment the section was registered, which is how the tile had
            # been invisible before — it was skipped, not empty. `picker_name` is
            # the dimension this mart actually publishes.
            "params": {
                "metrics": [make_metric("total_fill_rate_pct", "AVG")],
                "groupby": ["picker_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_order_fulfillment_funnel",
            "name": "SLA Breaches (Late Deliveries)",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("days_late", "AVG", label="Avg Days Late (SLA Breach)"),
                "subheader": "Avg Days Late on Breached Orders",
            },
        },
        # ── Vendor & supplier-management (t_3927c122) ────────────────────────
        # mart_vendor_performance is one row per supplier with NO date column,
        # so these tiles are `pie` (a time-series viz on a dateless dataset is
        # the 400-and-broken-tile shape `resolve_viz_type` guards against). The
        # vendor fill/on-time measures are ratios (NULL for a vendor with no
        # short-ship feed), so the average is taken over the vendors that have
        # one. DSD Line Value reads the delivery-line feed folded into the mart.
        {
            "key": "mart_vendor_performance",
            "name": "Vendor Fill Rate (Average)",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("fill_rate", "AVG")],
                "groupby": ["supplier_name"],
                "row_limit": 15,
            },
        },
        {
            "key": "mart_vendor_performance",
            "name": "Vendor On-Time Delivery Rate",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("on_time_rate", "AVG")],
                "groupby": ["supplier_name"],
                "row_limit": 15,
            },
        },
        {
            "key": "mart_vendor_performance",
            "name": "DSD Line Value by Vendor",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("dsd_line_value", "SUM")],
                "groupby": ["supplier_name"],
                "row_limit": 15,
            },
        },
        {
            "key": "mart_vendor_performance",
            "name": "Vendor Outstanding Claims",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("money_outstanding", "SUM")],
                "groupby": ["supplier_name"],
                "row_limit": 15,
            },
        },
        # ── Served MetricFlow metrics — fulfillment (t_4b92c809) ───────────
        # Month-grain completion rate as a table (one row per month; MAX over a
        # group's single row is its value) and the YTD volume as a big number
        # (MAX of the non-decreasing day-grain cumulative — 401 day rows on
        # test/107, 0 drops through 12-31).
        {
            "key": "metric_fulfillment_completion_rate_month",
            "schema": "semantic",
            "name": "Semantic Fulfillment Completion Rate % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("fulfillment_completion_rate", "MAX",
                                        label="fulfillment_completion_rate")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_ytd_fulfillment_volume_day",
            "schema": "semantic",
            "name": "Semantic YTD Fulfillment Volume (latest)",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("ytd_fulfillment_volume", "MAX",
                                      label="ytd_fulfillment_volume"),
                "subheader": "year to date, through the latest loaded day",
                "y_axis_format": ",.0f",
            },
        },
    ]
    _bind(supply_sections, supply_charts)

    # ═══ TRANSPORT & FLEET DASHBOARD (data-lab#30) ══════════════════════════
    transport_charts = []
    transport_sections = [
        {
            "key": "mart_route_efficiency",
            "name": "On-Time Rate % by Route",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("on_time_rate_pct", "AVG")],
                "groupby": ["store_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_route_efficiency",
            "name": "Estimated Route Labor Cost",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("estimated_route_cost_labor", "SUM")],
                "groupby": ["store_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_route_efficiency",
            "name": "Avg Transit Hours by Route",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("avg_transit_hours", "AVG")],
                "groupby": ["store_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_fleet_cost",
            "name": "Estimated Labor Cost by Truck/Driver",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("estimated_labor_cost", "SUM")],
                "groupby": ["driver_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_fleet_utilization",
            "name": "Fleet On-Time Rate %",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("on_time_rate_pct", "AVG")],
                "groupby": ["utilization_status"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_fleet_utilization",
            "name": "Total Loads by Truck",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_loads", "SUM")],
                "groupby": ["license_plate"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_transport_daily_metrics",
            "name": "Daily Load Volume",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [make_metric("total_loads", "SUM")],
                "groupby": ["warehouse_location_id"],
                "granularity_sqla": "load_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
        {
            "key": "mart_transport_daily_metrics",
            "name": "Daily Completion Rate %",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [make_metric("completion_rate_pct", "AVG")],
                "groupby": ["warehouse_location_id"],
                "granularity_sqla": "load_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
        # ── Served MetricFlow metrics — transport (t_4b92c809) ─────────────
        # Two month-grain ratios from the semantic layer: one row per
        # `metric_time__month`, so the `table` tile groups by it and MAX is that
        # month's value.
        {
            "key": "metric_on_time_delivery_pct_month",
            "schema": "semantic",
            "name": "Semantic On-Time Delivery % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("on_time_delivery_pct", "MAX",
                                        label="on_time_delivery_pct")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_transport_completion_rate_month",
            "schema": "semantic",
            "name": "Semantic Transport Completion Rate % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("transport_completion_rate", "MAX",
                                        label="transport_completion_rate")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
    ]
    _bind(transport_sections, transport_charts)

    print()

    # ═══ LOYALTY & RETENTION DASHBOARD (data-lab#31) ═════════════════════
    loyalty_charts = []
    loyalty_sections = [
        {
            "key": "mart_loyalty_rfm",
            "name": "RFM Segment Distribution",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("member_id", "COUNT_DISTINCT")],
                "groupby": ["rfm_segment"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_loyalty_rfm",
            "name": "Avg Monetary Value by Segment",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("monetary", "AVG")],
                "groupby": ["rfm_segment"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_loyalty_rfm",
            "name": "Avg Frequency by Segment",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("frequency", "AVG")],
                "groupby": ["rfm_segment"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_loyalty_engagement",
            "name": "Active Rate %",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("active_rate_pct", "AVG", label="Active Rate %"),
                "subheader": "Share of members active in last 90 days",
            },
        },
        {
            "key": "mart_loyalty_engagement",
            "name": "Redemption Rate %",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("redemption_rate_pct", "AVG", label="Redemption Rate %"),
                "subheader": "Points redeemed / points earned",
            },
        },
        {
            "key": "mart_loyalty_engagement",
            "name": "Points Liability (Outstanding)",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("points_liability", "SUM", label="Outstanding Points Liability"),
                "subheader": "Sum of active member point balances",
            },
        },
        {
            "key": "mart_loyalty_engagement",
            "name": "Tier Migration (Upgrades)",
            # 260831: bar viz fails "Datetime column not provided" on this
            # snapshot mart (no date column); pie works on all datasets.
            "viz": "pie",
            "params": {
                "metrics": [make_metric("tier_upgrades", "SUM")],
                "groupby": ["current_tier"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_loyalty_cohort",
            "name": "Members by Tier",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("tier_total_members", "SUM")],
                "groupby": ["loyalty_tier"],
                "row_limit": 10,
            },
        },
        # ── Customer household reads (t_6dbe206b) ────────────────────────────
        # raw_pos.customers -> stg_pos_customers -> int_customer_household had no
        # consumer (reach map gap t_6dbe206b). One tile per household grain, both
        # `table` because both marts are dateless snapshots (a time-series viz on
        # a dataset with no main_dttm_col is rewritten to pie at seed time): the
        # segment penetration read (share of households, share of spend, active
        # household %) and the household-size profile (spend, basket and visit
        # frequency per household size). One row per group means AVG of a ratio
        # column is that group's own value; household_count/lifetime_spend are
        # SUMs so Superset aggregates them the same way.
        {
            "key": "mart_customer_segment_penetration",
            "name": "Household Penetration by Segment",
            "viz": "table",
            "params": {
                "metrics": [
                    make_metric("household_count", "SUM"),
                    make_metric("household_share_pct", "AVG", label="Household Share %"),
                    make_metric("active_household_pct", "AVG", label="Active Household %"),
                    make_metric("lifetime_spend", "SUM"),
                    make_metric("spend_share_pct", "AVG", label="Spend Share %"),
                    make_metric("avg_household_spend", "AVG", label="Avg Household Spend"),
                ],
                "groupby": ["segment"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_customer_household_size_profile",
            "name": "Household Value by Household Size",
            "viz": "table",
            "params": {
                "metrics": [
                    make_metric("household_count", "SUM"),
                    make_metric("avg_household_spend", "AVG", label="Avg Household Spend"),
                    make_metric("avg_basket_value", "AVG", label="Avg Basket Value"),
                    make_metric("avg_transactions_per_household", "AVG", label="Avg Transactions per Household"),
                    make_metric("avg_loyalty_cards", "AVG", label="Avg Loyalty Cards"),
                    make_metric("unprogrammed_people", "SUM"),
                ],
                "groupby": ["household_size"],
                "row_limit": 15,
            },
        },
        # ── Served MetricFlow metrics — loyalty (t_4b92c809) ───────────────
        # Three month-grain per-member metrics over the loyalty marts: one row
        # per `metric_time__month`, so the `table` tile groups by it and MAX of
        # the single row is that month's value (7 months on test/107).
        {
            "key": "metric_avg_lifetime_value_month",
            "schema": "semantic",
            "name": "Semantic Avg Lifetime Value (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("avg_lifetime_value", "MAX",
                                        label="avg_lifetime_value")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_avg_points_per_member_month",
            "schema": "semantic",
            "name": "Semantic Avg Points per Member (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("avg_points_per_member", "MAX",
                                        label="avg_points_per_member")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_avg_loyalty_transaction_value_month",
            "schema": "semantic",
            "name": "Semantic Avg Loyalty Transaction Value (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("avg_loyalty_transaction_value", "MAX",
                                        label="avg_loyalty_transaction_value")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
    ]
    _bind(loyalty_sections, loyalty_charts)

    print()

    # ═══ POS, SALES & PROMOTIONS DASHBOARD (data-lab#26) ════════════════════
    pos_charts = []
    pos_sections = [
        {
            "key": "mart_daily_revenue",
            "name": "Daily Revenue Trend",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [make_metric("total_revenue", "SUM")],
                "groupby": ["location_name"],
                "granularity_sqla": "transaction_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
        {
            "key": "mart_category_sales_performance",
            "name": "Category Revenue",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("category_revenue", "SUM")],
                "groupby": ["category"],
                "row_limit": 50,
            },
        },
        {
            "key": "mart_category_sales_performance",
            "name": "Avg Basket Size by Category",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("avg_basket_size", "AVG")],
                "groupby": ["category"],
                "row_limit": 50,
            },
        },
        {
            "key": "mart_category_sales_performance",
            "name": "Units Sold by Category",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("category_units", "SUM")],
                "groupby": ["category"],
                "row_limit": 50,
            },
        },
        {
            "key": "mart_promotion_effectiveness",
            "name": "Promo Lift vs Baseline %",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("promo_lift_vs_baseline_pct", "AVG")],
                "groupby": ["ad_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_promotion_redemption",
            "name": "Coupon Redemption Rate",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("redemption_rate_pct", "AVG")],
                "groupby": ["promotion_name"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_promotion_redemption",
            "name": "Coupon vs Combo Redemptions",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("coupon_txn_count", "SUM")],
                "groupby": ["promotion_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_product_price_elasticity",
            "name": "Price Elasticity Explorer",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("price_elasticity", "AVG")],
                "groupby": ["product_id"],
                "row_limit": 50,
            },
        },
        # ── Price history (t_94abe5ec) ────────────────────────────────────────
        # raw_pos.price_history was ingested and staged and nothing consumed it
        # (reach map gap t_94abe5ec). One tile on the per-category price-change
        # mart: a `table`, because the dataset is a dateless per-category
        # snapshot (a time-series viz would be rewritten to pie at seed time).
        # One row per category means AVG of a percentage column is that
        # category's own value and SUM of a count column is its own count.
        # Counts split into up / down / unchanged, with the mean absolute step
        # and the mean per-SKU net drift; the row counts reconcile to staging.
        {
            "key": "mart_category_price_changes",
            "name": "Price Change Activity by Category",
            "viz": "table",
            "params": {
                "metrics": [
                    make_metric("sku_count", "SUM", label="SKUs"),
                    make_metric("sku_changed_count", "SUM", label="SKUs Re-Priced"),
                    make_metric("change_count", "SUM", label="Price Changes"),
                    make_metric("price_increase_count", "SUM", label="Increases"),
                    make_metric("price_decrease_count", "SUM", label="Decreases"),
                    make_metric("avg_abs_change_pct", "AVG", label="Avg Abs Change %"),
                    make_metric("avg_net_change_pct", "AVG", label="Avg Net Change %"),
                ],
                "groupby": ["category"],
                "row_limit": 50,
            },
        },
        # ── Returns (t_28a1142a) ─────────────────────────────────────────────
        # The two returns feeds were staged from day one and never marted. Two
        # tiles, one per returns mart: the daily detail's refund value by store
        # (dated on return_date, so `bar` renders as a time series), and the
        # department-grain all-time rate table. The rate tile is a `table`, not
        # a pie: mart_department_returns has no temporal column (so a
        # time-series viz would be rewritten to pie) and its refund_rate_pct is
        # a ratio (a pie of ~22% slices would say nothing); one row per
        # department means AVG(refund_rate_pct) grouped by department_name is
        # the department's own weighted all-time rate.
        # refund_amount is item-level and reconciles to the header refund;
        # net_sales_revenue is net of line discount
        # (assert_returns_marts_reconcile.sql).
        {
            "key": "mart_returns_analysis",
            "name": "Refund Value by Location",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("refund_amount", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 15,
            },
        },
        {
            "key": "mart_department_returns",
            "name": "Return Rate by Department",
            "viz": "table",
            "params": {
                "metrics": [
                    make_metric("refund_rate_pct", "AVG", label="Return Rate %"),
                    make_metric("refund_amount", "SUM"),
                    make_metric("net_sales_revenue", "SUM"),
                ],
                "groupby": ["department_name"],
                "row_limit": 15,
            },
        },
        # ── Served MetricFlow metrics — sales / revenue (t_4b92c809) ───────
        # Seven served revenue tables over `mart_daily_revenue` /
        # `mart_product_performance`:
        #  * the month-grain metrics plot one row per month, MAX of the single
        #    row is that month's value; the two by-city ones group by
        #    (month, city) — 8 rows, city is the MetricFlow joined grain;
        #  * `metric_mtd_revenue_day` is MTD so it RESETS at a month boundary —
        #    it is a day-series `table`, never a big-number MAX (MAX would
        #    report the month's closing total, not today's);
        #  * `metric_revenue_dod_growth_day` is a signed day-over-day delta
        #    (negative rows exist), so a day-series `table` shows both signs;
        #  * `metric_ytd_revenue_location_day` groups by city and takes MAX per
        #    city = the latest YTD for that city (cumulative is non-decreasing;
        #    measured 0 drops through 12-31 across 3 cities / 863 rows on
        #    test/107 — a table grouped by city, not by day, so the day series
        #    is never truncated).
        {
            "key": "metric_avg_transaction_value_month",
            "schema": "semantic",
            "name": "Semantic Avg Transaction Value (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("avg_transaction_value", "MAX",
                                        label="avg_transaction_value")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_avg_transaction_value_location_month",
            "schema": "semantic",
            "name": "Semantic Avg Transaction Value by Location (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("avg_transaction_value", "MAX",
                                        label="avg_transaction_value")],
                "groupby": ["metric_time__month", "location__city"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_discount_rate_pct_month",
            "schema": "semantic",
            "name": "Semantic Discount Rate % (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("discount_rate_pct", "MAX",
                                        label="discount_rate_pct")],
                "groupby": ["metric_time__month"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_gross_margin_pct_location_month",
            "schema": "semantic",
            "name": "Semantic Gross Margin % by Location (monthly)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("gross_margin_pct", "MAX",
                                        label="gross_margin_pct")],
                "groupby": ["metric_time__month", "location__city"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_mtd_revenue_day",
            "schema": "semantic",
            "name": "Semantic MTD Revenue (daily)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("mtd_revenue", "MAX",
                                        label="mtd_revenue")],
                "groupby": ["metric_time__day"],
                "row_limit": 120,
            },
        },
        {
            "key": "metric_revenue_dod_growth_day",
            "schema": "semantic",
            "name": "Semantic Revenue DoD Growth (daily)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("revenue_dod_growth", "MAX",
                                        label="revenue_dod_growth")],
                "groupby": ["metric_time__day"],
                "row_limit": 60,
            },
        },
        {
            "key": "metric_ytd_revenue_location_day",
            "schema": "semantic",
            "name": "Semantic YTD Revenue by Location (latest)",
            "viz": "table",
            "params": {
                "metrics": [make_metric("ytd_revenue", "MAX",
                                        label="ytd_revenue")],
                "groupby": ["location__city"],
                "row_limit": 20,
            },
        },
    ]
    _bind(pos_sections, pos_charts)

    # ═══ INVENTORY, STOCK & SHRINKAGE DASHBOARD (data-lab#27) ═══════════════
    inv_charts = []
    inv_sections = [
        {
            "key": "mart_inventory_valuation",
            "name": "On-Hand Value by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("value_on_hand_cost", "SUM")],
                "groupby": ["department_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_inventory_valuation",
            "name": "On-Hand Value by Location",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("value_on_hand_cost", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_shrinkage_analysis",
            "name": "Shrink Value by Cause",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["shrinkage_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_shrinkage_analysis",
            "name": "Shrink Value by Department",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("total_value_lost", "SUM")],
                "groupby": ["department_name"],
                "row_limit": 20,
            },
        },
        {
            "key": "mart_inventory_turnover",
            "name": "Stock Aging Distribution",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("product_id", "COUNT_DISTINCT")],
                "groupby": ["stock_aging_category"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_inventory_turnover",
            "name": "Estimated Annual Turnover",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("estimated_annual_turnover", "AVG")],
                "groupby": ["location_name"],
                "row_limit": 20,
            },
        },
        # ── Lost-sales / safety-stock (t_7154d311) ───────────────────────────
        # mart_lost_sales_safety_stock is one row per store-SKU-day (demand in,
        # fulfilled, lost, and the priced gap). Two tiles, one per half of the
        # mart: `lost_value` is the priced lost sales, `days_of_demand_cover`
        # divides on-hand by REQUESTED units — the safety-stock read
        # mart_inventory_turnover.days_of_supply cannot give (it divides by
        # fulfilled units and reads long for exactly the SKU that cannot fill).
        # The mart is dated (`demand_date`), so `bar` is kept as a time-series
        # viz with main_dttm_col set in date_map above.
        {
            "key": "mart_lost_sales_safety_stock",
            "name": "Lost Sales Value by Location",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("lost_value", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 15,
            },
        },
        {
            "key": "mart_lost_sales_safety_stock",
            "name": "Days of Demand Cover by Category",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("days_of_demand_cover", "AVG")],
                "groupby": ["category"],
                "row_limit": 15,
            },
        },
    ]
    _bind(inv_sections, inv_charts)

    # ═══ ONLINE ORDERS & FULFILLMENT DASHBOARD (t_93880d32) ════════════════
    # The pickup-vs-delivery comparison and the online funnel. Two design
    # decisions here are load-bearing and both are forced by the marts' shape
    # (see reporting/DATA_DICTIONARY.md for the reconciliation note):
    #
    # 1. REVENUE CHARTS READ `completed_revenue`, NEVER `placed_order_value`.
    #    A cancelled or no-show order still carries a full `total` (measured
    #    2026-10-04: 29,840 orders, $23.2M), so a chart on the booked value is a
    #    demand chart wearing a revenue title. The label says "Completed" so the
    #    tile cannot be misread either.
    # 2. THE SLA CHARTS ARE NOT "AVG OF A RATE" CHARTS. `on_time_rate_pct` and
    #    `avg_minutes_late` are per-row rates over store-days of wildly different
    #    size, so a grouped AVG reads 83% delivery / 59% pickup where the
    #    volume-weighted truth is 99.41% / 98.72%. Both charts below therefore
    #    SUM THE COUNTS and divide in the mart's favour: the on-time chart plots
    #    `orders_on_time` against `orders_with_promise` (a stacked pair a reader
    #    can ratio themselves), and the lateness chart is deliberately NOT built —
    #    see the note at `avg_minutes_late`.
    online_charts = []
    online_sections = [
        # ── KPIs ───────────────────────────────────────────────────────────
        {
            "key": "mart_online_channel_daily",
            "name": "Online: Completed Revenue",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("completed_revenue", "SUM"),
                "subheader": "Completed online revenue (excludes cancelled / no-show)",
                "y_axis_format": "$,.0f",
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
            },
        },
        {
            "key": "mart_online_channel_daily",
            "name": "Online: Orders Placed",
            "viz": "big_number_total",
            "params": {
                "metric": make_metric("orders_placed", "SUM"),
                "subheader": "All online orders placed (pickup + delivery)",
                "y_axis_format": ",.0f",
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
            },
        },
        # ── Pickup vs delivery: the core comparison of this dashboard ────────
        {
            "key": "mart_online_channel_daily",
            "name": "Pickup vs Delivery: Completed Revenue",
            "viz": "pie",
            "params": {
                "metrics": [make_metric("completed_revenue", "SUM")],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_online_channel_daily",
            "name": "Pickup vs Delivery: Orders Placed",
            "viz": "dist_bar",
            "params": {
                "metrics": [make_metric("orders_placed", "SUM")],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_online_channel_daily",
            "name": "Pickup vs Delivery: Avg Order Value",
            "viz": "bar",
            "params": {
                # AVG of a per-row average, so it is weighted toward small
                # store-days — acceptable for a shape comparison between two
                # channels, but it is NOT the channel's mean order value. Read
                # `sum(completed_revenue)/sum(orders_completed)` for that.
                "metrics": [make_metric("avg_completed_order_value", "AVG")],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        # ── Funnel: how far orders got, per channel ─────────────────────────
        # Stage columns are event-presence flags summed per row, so the counts
        # are directly comparable down the funnel and the channel-exclusive
        # stages read as a structural 0 rather than missing data (which is what
        # makes pickup and delivery visibly different funnels).
        {
            "key": "mart_online_channel_daily",
            "name": "Online Funnel: Orders by Stage",
            "viz": "table",
            "params": {
                "metrics": [
                    make_metric("orders_placed", "SUM"),
                    make_metric("orders_confirmed", "SUM"),
                    make_metric("orders_picking", "SUM"),
                    make_metric("orders_ready", "SUM"),
                    make_metric("orders_out_for_delivery", "SUM"),
                    make_metric("orders_picked_up", "SUM"),
                    make_metric("orders_delivered", "SUM"),
                ],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        # ── Outcome quality ────────────────────────────────────────────────
        {
            "key": "mart_online_channel_daily",
            "name": "Cancellation & No-Show Rate by Channel",
            "viz": "bar",
            "params": {
                "metrics": [
                    make_metric("completion_rate_pct", "AVG"),
                    make_metric("cancellation_rate_pct", "AVG"),
                    make_metric("no_show_rate_pct", "AVG"),
                ],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_online_channel_daily",
            "name": "Completed Orders by Store",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("orders_completed", "SUM")],
                "groupby": ["location_name"],
                "row_limit": 20,
            },
        },
        # ── Fulfillment SLA ─────────────────────────────────────────────────
        # Counts, not an averaged rate — see decision 2 in the section header.
        {
            "key": "mart_online_fulfillment",
            "name": "On-Time vs Late Orders by Channel",
            "viz": "bar",
            "params": {
                "metrics": [
                    make_metric("orders_on_time", "SUM"),
                    make_metric("orders_with_promise", "SUM"),
                ],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_online_fulfillment",
            "name": "Avg Fulfillment Hours by Channel",
            "viz": "bar",
            "params": {
                "metrics": [make_metric("avg_hours_to_fulfil", "AVG")],
                "groupby": ["fulfillment_type"],
                "row_limit": 10,
            },
        },
        {
            "key": "mart_online_fulfillment",
            "name": "Fulfillment Duration Trend (p50 vs p95)",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [
                    make_metric("p50_hours_to_fulfil", "AVG"),
                    make_metric("p95_hours_to_fulfil", "AVG"),
                ],
                "groupby": ["fulfillment_type"],
                "granularity_sqla": "order_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
        {
            "key": "mart_online_fulfillment",
            "name": "Online Completion Trend by Channel",
            "viz": "echarts_timeseries_line",
            "params": {
                "metrics": [make_metric("orders_completed", "SUM")],
                "groupby": ["fulfillment_type"],
                "granularity_sqla": "order_date",
                "time_grain_sqla": "P1D",
                "row_limit": 10000,
            },
        },
    ]
    _bind(online_sections, online_charts)

    # ═══ EXECUTIVE MASTER DASHBOARD (data-lab#32) ══════════════════════════
    # Top-line KPIs across all six domains on one screen. Reads the same marts
    # the per-domain dashboards use (registry contract in reporting/registry.yml).
    exec_tables = [
        "mart_daily_revenue",
        "mart_inventory_valuation",
        "mart_shrinkage_analysis",
        "mart_labor_cost_by_department",
        "mart_supply_chain_kpis",
        "mart_route_efficiency",
        "mart_loyalty_engagement",
    ]
    exec_dttm = {
        "mart_daily_revenue": "transaction_date",
        "mart_inventory_valuation": "as_of_date",
        "mart_shrinkage_analysis": "event_date",
        "mart_labor_cost_by_department": "report_date",
        "mart_supply_chain_kpis": "report_date",
        "mart_route_efficiency": "as_of_date",
        "mart_loyalty_engagement": None,
    }
    for t in exec_tables:
        if t not in ds:
            ds_id = register_dataset(token, args.superset_url, grocery_db_id, t)
            if ds_id:
                ds[t] = ds_id
    for t, col in exec_dttm.items():
        if t in ds and ds[t] and col:
            set_main_dttm(token, args.superset_url, ds[t], col)

    exec_charts = []
    exec_kpis = [
        ("Exec: Total Revenue", "mart_daily_revenue", "total_revenue", "SUM", "$,.0f", "All-time POS revenue"),
        ("Exec: Inventory On-Hand Value", "mart_inventory_valuation", "value_on_hand_cost", "SUM", "$,.0f", "Cost value of stock on hand"),
        ("Exec: Shrink Value Lost", "mart_shrinkage_analysis", "total_value_lost", "SUM", "$,.0f", "Total shrinkage $ lost"),
        ("Exec: Labor Cost", "mart_labor_cost_by_department", "actual_cost", "SUM", "$,.0f", "Actual labor cost (dept/day)"),
        ("Exec: Supply Chain Fill Rate", "mart_supply_chain_kpis", "fill_rate_pct", "AVG", ".1f", "Order fill rate %"),
        ("Exec: Transport On-Time %", "mart_route_efficiency", "on_time_rate_pct", "AVG", ".1f", "Load on-time delivery %"),
        ("Exec: Loyalty Active Rate", "mart_loyalty_engagement", "active_rate_pct", "AVG", ".1f", "Members active in 90d"),
        ("Exec: Points Liability", "mart_loyalty_engagement", "points_liability", "AVG", ",.0f", "Outstanding points obligation"),
    ]
    for name, tbl, col, agg, fmt, sub in exec_kpis:
        ds_id = ds.get(tbl)
        if ds_id:
            c = create_chart(token, args.superset_url, ds_id, name, "big_number_total", {
                "metric": make_metric(col, agg),
                "subheader": sub,
                "y_axis_format": fmt,
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
            })
            if c:
                exec_charts.append(c)

    print()

    if skipped:
        print(f"\n  ✗ {len(skipped)} chart(s) could NOT be built — their dataset was never registered:")
        for key, name in skipped:
            print(f"      {key:40} {name}")
        print("      Add the mart to `new_tables` (or the section's own registration\n"
              "      block) so the seed provably places every chart it declares.")
        # A silent skip is what this guard exists to stop: the dashboard would
        # still be created, still answer 200, and simply be missing a tile — and
        # the registry<->dashboard gate would then be the only thing to notice.
        raise SystemExit(1)

    # ── Step 4: Create dashboards ────────────────────────────────────────────
    print("--- Step 4: Create Dashboards ---")

    if hr_charts or wf_charts:
        # hr_charts = existing HR/Labor charts; wf_charts = new workforce/compliance charts
        create_dashboard(token, args.superset_url, hr_charts + wf_charts, "Store — Workforce, Attendance & Labor Cost", "store_hr_labor")
    if shrink_charts:
        create_dashboard(token, args.superset_url, shrink_charts, "Shrink & Promotions", "shrink-promotions")
    if supply_charts:
        create_dashboard(token, args.superset_url, supply_charts, "Store — Supply Chain & Fulfillment", "store_supply_chain")
    if pos_charts:
        create_dashboard(token, args.superset_url, pos_charts, "Store — Sales, Promotions & Pricing", "store_pos_promotions")
    if inv_charts:
        create_dashboard(token, args.superset_url, inv_charts, "Store — Inventory, Stock & Shrinkage", "store_inventory_shrinkage")
    if transport_charts:
        create_dashboard(token, args.superset_url, transport_charts, "Store — Transport & Fleet", "store_transport_fleet")
    if loyalty_charts:
        create_dashboard(token, args.superset_url, loyalty_charts, "Store — Loyalty & Retention", "store_loyalty_crm")
    if online_charts:
        create_dashboard(token, args.superset_url, online_charts, "Store — Online Orders & Fulfillment", "store_online_channel")
    if exec_charts:
        create_dashboard(token, args.superset_url, exec_charts, "Store — Executive Performance Overview", "store_performance_exec")

    print("\n=== Done ===")
    print(f"\nSummary:")
    print(f"  HR & Labor:        {len(hr_charts)} charts")
    print(f"  Shrink & Promo:    {len(shrink_charts)} charts")
    print(f"  Supply Chain:      {len(supply_charts)} charts")
    print(f"  POS & Promotions:  {len(pos_charts)} charts")
    print(f"  Inventory & Shrink: {len(inv_charts)} charts")
    print(f"  Transport & Fleet:  {len(transport_charts)} charts")
    print(f"  Loyalty & Retention: {len(loyalty_charts)} charts")
    print(f"  Online & Fulfillment: {len(online_charts)} charts")
    print(f"  Executive Overview:  {len(exec_charts)} charts")

    # Converge the instance on the seeding contract (superset/_superset_reconcile.py,
    # t_59b72ef4). This script builds 9 of the 12 dashboards, so it is also where
    # a second writer's leftovers — extra links, duplicate chart rows — are most
    # likely to show up.
    print("\n--- Step 5: Reconcile chart links and duplicate chart rows ---")
    from _superset_reconcile import reconcile
    reconcile(token, args.superset_url)


def main():
    # One seed at a time (superset/_superset_seed_lock.py, t_59b72ef4).
    from _superset_seed_lock import run_locked
    run_locked(_main, "create_missing_dashboards.py")


if __name__ == "__main__":
    main()
