#!/usr/bin/env python3
"""
Create the Pipeline Health dashboard in Superset via REST API.

Registers the `mart.mart_source_freshness` dataset and builds 5 charts on it:
what the freshness thresholds say right now, per source, over time, and which
tables are stale.

WHY A SEED AND NOT A BUNDLED-DASHBOARD EXPORT. The other dashboards are also
shipped inside `dashboards/verisim_grocery_dashboards.zip`, which install.sh
imports once the marts exist. This one is deliberately NOT in that bundle:
`mart_source_freshness` is built by the dbt layer, so on a cold instance the
bundle's import is deferred until marts exist, and a health dashboard that only
appears after a successful import is useless exactly when it matters — during
the wipe+reseed window when something is broken. Registering the dataset from
this script, like the other three seeds, means the tiles exist early and simply
report nothing until the mart has been built once.

That is also why the `is_error` big-number below is filtered on
`observed_at = (select max(observed_at) ...)`: an empty table then reads 0
rather than erroring, and the "Latest observation" table beside it shows the
gap. A health surface that renders "Unexpected error" when the thing it
monitors has no data yet is a dashboard people learn to ignore.

THE CHARTS, AND WHAT EACH ONE IS FOR
  Source Health Now          the current verdict per source, colourable by
                             status — the "is anything broken" panel
  Freshness Status Mix       how many tables sit in each verdict
  Source Age Over Time       age_hours per source over time — the "was it ever
                             stale" panel, and the reason age_hours is frozen
                             at observation rather than recomputed on read
  Oldest Source Tables       the N stalest tables right now
  Freshness History          every observation, for drilling into a table

Usage:
  python3 create_pipeline_health_dashboard.py [--superset-url URL] [--username USER] [--password PASS]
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

# The mart this dashboard reads. Declared once: the dataset registration, the
# date column, and every chart's dataset lookup all key off this name.
MART = "mart_source_freshness"
# `observed_at` is the temporal column: it is the instant each row's verdict was
# taken, so it is what "over time" means for every chart here. NOT
# `max_loaded_at` (when the source loaded) and NOT `loaded_into_mart_at` (when
# dbt wrote the row) — the dashboard is about the observation.
TIME_COLUMN = "observed_at"

SUPERSET_URL = "http://superset:8088"
# No USERNAME/PASSWORD constants here: the admin credential is the SLOT's, and
# `setup.py` is its one owner (`setup.USERNAME` / `setup.admin_password()`).
# A published literal at module scope authenticated only on a never-rotated slot
# (t_3431ab85).

DASHBOARD_TITLE = "Pipeline Health"
DASHBOARD_SLUG = "pipeline-health"


# ── Auth ─────────────────────────────────────────────────────────────────────

def get_token(url, username, password):
    resp = requests.post(urljoin(url, "/api/v1/security/login"),
        json={"username": username, "password": password, "provider": "db"}, timeout=10)
    resp.raise_for_status()
    return resp.json()["access_token"]


def headers(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


# ── Datasets ────────────────────────────────────────────────────────────────

def find_grocery_db_id(token, base_url):
    r = requests.get(urljoin(base_url, "/api/v1/database/"), headers=headers(token), timeout=10)
    r.raise_for_status()
    for db in r.json().get("result", []):
        if db["database_name"] == "Grocery":
            return db["id"]
    raise RuntimeError("Grocery database not found in Superset")


def find_dataset_id(token, base_url, db_id, table_name, schema="mart"):
    """Existing dataset id for `schema.table_name`, or None.

    The lookup walks every page through the shared `_superset_lookup` helper:
    FAB clamps `page_size` to 100 whatever is asked, and a page_size: 200 request
    here silently saw only the first hundred datasets (t_8ce57e40).
    """
    from _superset_lookup import dataset_id_by_table
    return dataset_id_by_table(token, base_url, db_id, table_name, schema=schema)


def register_dataset(token, base_url, db_id, table_name, schema="mart"):
    payload = {"database": db_id, "schema": schema, "table_name": table_name}
    r = requests.post(urljoin(base_url, "/api/v1/dataset/"),
                      headers=headers(token), json=payload, timeout=10)
    if r.status_code in (200, 201):
        print(f"  ✓ Registered '{schema}.{table_name}' (id={r.json()['id']})")
        return r.json()["id"]
    if r.status_code == 422:
        # Already registered; the GET above raced us or paged past it.
        existing = find_dataset_id(token, base_url, db_id, table_name)
        if existing:
            print(f"  ~ '{schema}.{table_name}' already registered (id={existing})")
            return existing
    print(f"  ✗ Failed to register '{schema}.{table_name}': "
          f"{r.status_code} {r.text[:200]}")
    return None


def set_main_dttm(token, base_url, ds_id, col):
    r = requests.put(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
                     headers=headers(token), json={"main_dttm_col": col}, timeout=10)
    if r.status_code == 200:
        print(f"  ✓ Set main_dttm_col='{col}' on dataset {ds_id}")
    else:
        print(f"  ✗ Failed: {r.status_code} {r.text[:200]}")


# ── Params helpers ──────────────────────────────────────────────────────────

def make_metric(col, agg="SUM", label=None):
    clean = label or f"{agg.lower()}_{col}"
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col, "type": ""},
        "aggregate": agg,
        "label": clean,
    }


def make_filter(col, op, val, clause="WHERE"):
    """An adhoc filter carrying BOTH shapes the two browser render paths read.

    There is no single shape: the dashboard draws a modern viz (table, pie,
    big_number) through `/api/v1/chart/data`, where the frontend builds the query
    payload from the stored params, and a legacy viz (line, dist_bar, ...)
    through `/superset/explore_json/`, where the server converts the filter into
    a SQL clause. The three other dashboard seeds that filter
    (`create_data_quality_dashboard.py`, `create_grocery_ops_dashboard.py`,
    `create_support_ops_dashboard.py`) all carry the same dual shape in their
    `make_filter` for exactly this reason; this one wrote only the new-API half
    and broke 4 of 5 tiles (t_cdaf248c):

      * modern `table`/`pie`: the tile renders "Unexpected error" with NO request
        reaching Superset at all (access log shows no `/api/v1/chart/data` call
        for slices 121/122; the only js_errors are the legacy 500/400) — the
        client-side payload builder never gets as far as a fetch;
      * legacy `dist_bar`: the dashboard POST body carries `extra_filters` (an
        empty list), `merge_extra_filters` therefore walks the existing filters
        and reads `existing["expressionType"]` -> `KeyError` -> HTTP 500
        (`/superset/explore_json/?form_data={"slice_id":124}`);
      * legacy `line` (with a filter): `split_adhoc_filters_into_base_filters`
        only emits a WHERE clause for `expressionType == "SIMPLE"` +
        `clause == "WHERE"`, so a new-API-only filter is silently dropped.

    `clause` defaults to WHERE (the modern key is `op`; the legacy one is
    `operator` + `clause`).
    """
    return {
        "col": col,
        "op": op,
        "comparator": val,
        "expressionType": "SIMPLE",
        "subject": col,
        "operator": op,
        "clause": clause,
    }


def make_latest_filter(observed_at):
    """Restrict a chart to the most recent observation.

    `age_hours` is frozen at observation time on purpose (see the model's
    comment), so WITHOUT this every historical row would appear as a stale
    verdict forever: a table that was briefly stale a week ago would still be
    counted as an error in the "now" panels. This is the filter that makes "now"
    mean now, while the trend chart keeps the whole history.

    WHY A LITERAL VALUE, READ AT SEED TIME. The obvious form is a SQL-expression
    filter (`observed_at = (select max(observed_at) ...)`), and it does not work
    here: `_superset_query_context.py` maps a chart filter into the
    query_context schema as {col, op, val} with NO branch for a SQL expression,
    so the stored context ended up carrying {"col": "observed_at"} — no `op` —
    and every query against it failed with

        filters: {0: {op: ['Missing data for required field.']}}   (HTTP 400)

    while the chart API itself still answered 201 and every repo gate on
    datasource_id / query_context stayed green. It has to be the
    {col, op, comparator} form for the query_context. The endpoint accepts
    exactly: ==, !=, >, <, >=, <=, IN, IS NULL, IS NOT NULL (measured — `=` and
    `IS NOT DISTINCT FROM` are rejected with "Must be one of:").

    AND BOTH SHAPES (`make_filter`): the {col, op, comparator} half is what the
    query_context schema accepts; the {expressionType, subject, operator, clause}
    half is what the frontend (modern v1 charts) and `/superset/explore_json/`
    (legacy charts) actually read. A filter with only the first half renders four
    "Unexpected error" tiles — measured on CT107 2026-12-29 (t_cdaf248c).

    The cost of that is a literal timestamp, so the seed READS max(observed_at)
    from the EDW and re-asserts it on every run. Two consequences, both handled
    rather than ignored:
      * a re-seed after new observations re-stamps the "now" panels, because the
        seed is part of the provisioning path and always runs;
      * on a slot where the mart has NEVER been built there is no max to read, so
        the charts are created with NO filter at all (see main()). They then
        show the whole history — every row there is one observation, because
        there is only ever one — which is the correct thing to show, rather than
        a filter pinned to a timestamp that does not exist yet.
    """
    if observed_at is None:
        return []
    return [make_filter(TIME_COLUMN, "==", observed_at)]


# ── Charts ──────────────────────────────────────────────────────────────────

def build_charts(latest):
    """The five chart definitions, with the "now" filter bound to `latest`.

    A function rather than a module constant because three of the five charts
    carry the latest-observation filter, and that value is only known at run
    time — it is read from the EDW (see make_latest_filter for why it cannot be
    a SQL expression). A module-level constant would have been built before
    anything was read.
    """
    latest_filters = make_latest_filter(latest)
    return [
        {
            # The headline panel: one row per source with its current verdict.
            #
            # `relation_available` is here for a specific reason (t_3104b5bb). A
            # source absent from this slot reports is_error = true and a NULL
            # max_loaded_at — IDENTICAL, column for column, to a source that
            # exists but has never loaded. Both are correct, and an operator
            # triaging this panel needs to tell them apart immediately: one is a
            # slot-shape fact fixed by redeploying the verisim image, the other
            # is an ingest failure. Without this column the panel cannot answer
            # "which of these do I have?", and the answer decides the next step.
            "slice_name": "Source Health Now",
            "viz_type": "table",
            "params": {
                "metrics": [],
                "groupby": [
                    "source_name", "table_name", "relation_available",
                    "max_loaded_at", "age_hours", "has_loaded_data",
                    "is_fresh", "is_error",
                ],
                "adhoc_filters": list(latest_filters),
                "row_limit": 100,
                "order_desc": True,
            },
        },
        {
            # "How many tables are broken" — the first number an operator checks.
            #
            # Grouped by is_error, and that is the whole point of this panel: it
            # must show the split between "nothing is stale" and "something is".
            # With every source currently fresh it returns ONE row (32 tables,
            # is_error = false), which is the correct answer and is what makes
            # the panel worth having — it changes shape when something breaks.
            #
            # `has_loaded_data` is deliberately NOT on this chart. An empty
            # source table reports is_error = true by design (so it can never
            # read as healthy), and lumping that in with "stale" would hide the
            # more urgent case behind the more common one. The detail is in
            # "Source Health Now", which shows the flag per table.
            #
            # `relation_available` is on it for the same reason and then some
            # (t_3104b5bb). A source ABSENT from this slot also reports
            # is_error = true, and on a lagging slot those can outnumber the
            # genuinely stale ones — so the "is anything broken?" pie would
            # answer with a number dominated by "these tables do not exist here",
            # which is not a pipeline failure at all and is fixed by redeploying
            # the verisim image. Splitting by availability keeps this panel
            # answering the question it exists to answer.
            "slice_name": "Freshness Status Mix",
            "viz_type": "pie",
            "params": {
                "metrics": [make_metric("table_name", "COUNT", label="Tables")],
                "groupby": ["relation_available", "is_error"],
                "adhoc_filters": list(latest_filters),
                "show_labels": True,
                "label_type": "key_value_percent",
                "number_format": "SMART_NUMBER",
                "row_limit": 10,
            },
        },
        {
            # The history panel: the reason this mart keeps rows over time at
            # all. Deliberately UNFILTERED — it must show every observation.
            #
            # `timeseries_limit_metric` must be the METRIC OBJECT, never the bare
            # string "age_hours" (t_cdaf248c): explore_json resolves a string
            # entry against the dataset's metric definitions and answers 400
            # "Metric 'age_hours' does not exist" (the metric's label here is
            # "Age (hours)"), while the chart API answered 201 and every repo gate
            # stayed green. The legacy NVD3TimeSeriesViz matches the sort metric
            # against utils.get_metric_names(metrics) by label, so the same
            # make_metric dict used in `metrics` resolves.
            "slice_name": "Source Age Over Time",
            "viz_type": "line",
            "params": {
                "metrics": [make_metric("age_hours", "MAX", label="Age (hours)")],
                "groupby": ["source_name"],
                "timeseries_limit_metric": make_metric("age_hours", "MAX", label="Age (hours)"),
                "row_limit": 1000,
                "timeseries_limit": 500,
            },
        },
        {
            # Triage order: what is stalest right now.
            #
            # Grouped by source_name AND table_name, deliberately. Grouping by
            # `table_name` alone collapses `orders` (raw_online and
            # raw_fulfillment) and `products` (raw_pos and raw_inv) into single
            # bars, which loses which FEED is stale — the one thing someone
            # triaging this panel needs to know. Measured on CT107: grouping by
            # table_name alone returned 30 rows for 32 source tables, i.e. two
            # pairs silently merged and `max(age_hours)` reported whichever of
            # the two was older as if it were the whole story.
            "slice_name": "Oldest Source Tables",
            "viz_type": "dist_bar",
            "params": {
                "metrics": [make_metric("age_hours", "MAX", label="Age (hours)")],
                "groupby": ["source_name", "table_name"],
                "adhoc_filters": list(latest_filters),
                "row_limit": 15,
            },
        },
        {
            # The raw record, for "show me every observation of this one table".
            # Also deliberately UNFILTERED.
            "slice_name": "Freshness History",
            "viz_type": "table",
            "params": {
                "metrics": [],
                "groupby": [
                    "observed_at", "source_name", "table_name",
                    "max_loaded_at", "age_hours", "is_fresh", "is_error",
                ],
                "row_limit": 500,
                "order_desc": True,
            },
        },
    ]


def build_chart_payload(ds_id, slice_name, viz_type, params_extra,
                        token=None, base_url=SUPERSET_URL):
    from _superset_query_context import build_query_context
    # Both chart-param rules have ONE owner (superset/_superset_chart_params.py)
    # and every seed writer applies them: `NON_TIME_VIZ` is imported rather than
    # copied, `normalise_metric_params` turns the singular-metric families into
    # the shape the frontend reads, and `resolve_viz_type` refuses a time-series
    # viz on a dataset that has no temporal column
    # (`e2e-testing/test-superset-provisioning.sh` fails any seed script that
    # keeps a private copy of the viz list).
    from _superset_chart_params import (
        NON_TIME_VIZ, normalise_metric_params, resolve_viz_type,
    )
    base_params = {
        "datasource": f"{ds_id}__table",
        "viz_type": viz_type,
        "time_range": "No filter",
        "datasource_type": "table",
        "adhoc_filters": [],
    }
    base_params.update(params_extra)

    # The dataset's own temporal column, read once: rule 2 (a time-series viz
    # needs a temporal column) and the granularity column both key off it.
    dttm = None
    if token:
        try:
            r = requests.get(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
                             headers=headers(token), timeout=10)
            if r.status_code == 200:
                dttm = r.json().get("result", {}).get("main_dttm_col")
        except Exception:
            pass

    viz_type = resolve_viz_type(viz_type, dttm, slice_name)
    base_params["viz_type"] = viz_type
    # The same temporal-column rule the other seeds apply: only time-series
    # charts get a granularity column, because the legacy explore_json endpoint
    # applies a broken rolling window to a non-time-series chart that carries
    # one ("Applied rolling window did not return any data").
    if (not base_params.get("granularity_sqla") and not base_params.get("granularity")
            and viz_type not in NON_TIME_VIZ and dttm):
        base_params["granularity_sqla"] = dttm

    # pie / big_number read the SINGULAR "metric"; without it the tile renders
    # "Unexpected error" forever. One shared rule, so every seed cannot drift.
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


def find_chart_ids(token, base_url, slice_name, ds_id):
    """Existing chart ids with this name on this dataset, oldest first.

    Ids are instance-local (they drift on every reseed), so every lookup here is
    by NAME. Oldest-first so the seed repairs the chart most likely to predate a
    fix rather than appending another generation — that accumulation is how a
    dashboard grows duplicate tiles.

    The lookup lives in `_superset_lookup.chart_rows_by_name()`: it pages the
    chart list (FAB serves 100 rows whatever is asked) and walks the unfiltered
    listing when the API refuses the name filter. Charts with the same name on a
    DIFFERENT dataset are left untouched — re-asserting params onto them would
    be the "chart built against the wrong mart" failure mode, not a repair.
    """
    from _superset_lookup import chart_rows_by_name

    ids = []
    for c in chart_rows_by_name(token, base_url, slice_name):
        if c.get("datasource_id") == ds_id:
            ids.append(c["id"])
    return sorted(ids)


def create_chart(token, base_url, ds_id, chart_def):
    slice_name = chart_def["slice_name"]
    payload = build_chart_payload(
        ds_id, slice_name, chart_def["viz_type"], chart_def["params"],
        token, base_url,
    )
    existing = find_chart_ids(token, base_url, slice_name, ds_id)
    if existing:
        cid = existing[0]
        # Never PUT `dashboards`: the payload carries [] for create, and
        # PUTting that would silently UNLINK the chart from its dashboard
        # ("no chart definition associated with this component").
        update_payload = {k: v for k, v in payload.items() if k != "dashboards"}
        resp = requests.put(urljoin(base_url, f"/api/v1/chart/{cid}"),
                            headers=headers(token), json=update_payload, timeout=30)
        if resp.status_code == 200:
            print(f"  ~ Chart '{slice_name}' reused + repaired (ID={cid})")
            return {"id": cid, "slice_name": slice_name}
        print(f"  ✗ Repair failed '{slice_name}' (ID={cid}): "
              f"{resp.status_code} {resp.text[:300]}")
        return None

    resp = requests.post(urljoin(base_url, "/api/v1/chart/"),
                         headers=headers(token), json=payload, timeout=30)
    if resp.status_code == 201:
        result = resp.json()
        cid = result["id"]
        cname = result.get("result", {}).get("slice_name", slice_name)
        print(f"  ✓ Chart '{cname}' (ID={cid})")
        return {"id": cid, "slice_name": cname}
    print(f"  ✗ Failed '{slice_name}': {resp.status_code} {resp.text[:300]}")
    return None


def link_charts(token, base_url, dash_id, chart_ids):
    """Link each chart to the dashboard via the chart's dashboards relationship.

    Without this the frontend shows 'no chart definition associated with this
    component' because the chart metadata is never hydrated into the dashboard.
    """
    for c in chart_ids:
        cid = c["id"]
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
    """Create the dashboard with charts in rows of 3."""
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    row_idx = 0
    for i in range(0, len(chart_ids), 3):
        row_charts = chart_ids[i:i + 3]
        row_id = f"ROW-{row_idx}"
        row_children = []
        for c in row_charts:
            ckey = f"CHART-{c['id']}"
            position[ckey] = {
                "type": "CHART", "id": ckey, "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": c["id"], "width": 4, "height": 60,
                         "sliceName": c["slice_name"]},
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
        "dashboard_title": DASHBOARD_TITLE,
        "slug": DASHBOARD_SLUG,
        "published": True,
        "position_json": json.dumps(position),
        "json_metadata": json.dumps({
            "chart_configuration": {},
            "global_chart_configuration": {
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "chartsInScope": [c["id"] for c in chart_ids],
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
        print(f"  ✓ Dashboard '{DASHBOARD_TITLE}' (ID={result['id']})")
        link_charts(token, base_url, result["id"], chart_ids)
        return result

    if resp.status_code == 422:
        # Converge on the existing dashboard by slug, exactly as the other seeds
        # do, so a re-run repairs rather than duplicating.
        list_r = requests.get(
            urljoin(base_url, "/api/v1/dashboard/"),
            headers=headers(token),
            params={"q": json.dumps({
                "filters": [{"col": "slug", "opr": "eq", "value": DASHBOARD_SLUG}],
                "page": 0, "page_size": 50,
            })},
            timeout=10,
        )
        if list_r.status_code == 200:
            for d in list_r.json().get("result", []):
                if d.get("slug") == DASHBOARD_SLUG:
                    print(f"  ℹ Dashboard exists (ID={d['id']}) — updating")
                    resp2 = requests.put(urljoin(base_url, f"/api/v1/dashboard/{d['id']}"),
                                         headers=headers(token), json=payload, timeout=30)
                    if resp2.status_code == 200:
                        print(f"  ✓ Updated (ID={d['id']})")
                        link_charts(token, base_url, d["id"], chart_ids)
                        return resp2.json()
                    print(f"  ✗ Update failed: {resp2.status_code} {resp2.text[:300]}")
                    return None
    print(f"  ✗ Dashboard create failed: {resp.status_code} {resp.text[:300]}")
    return None


def _main():
    # The slot's admin credential, resolved at use by its one owner (setup.py);
    # a published literal here authenticated only on a never-rotated slot
    # (t_3431ab85).
    from setup import USERNAME, admin_password

    parser = argparse.ArgumentParser(description="Create Pipeline Health dashboard")
    parser.add_argument("--superset-url", default=SUPERSET_URL)
    parser.add_argument("--username", default=USERNAME)
    parser.add_argument("--password", default=admin_password())
    args = parser.parse_args()

    print("=" * 60)
    print("Pipeline Health Dashboard Creator")
    print("=" * 60)

    token = get_token(args.superset_url, args.username, args.password)
    print("✓ Authenticated\n")

    grocery_db_id = find_grocery_db_id(token, args.superset_url)
    print(f"Grocery DB ID: {grocery_db_id}")

    print("\nStep 1: Register the freshness dataset...")
    ds_id = find_dataset_id(token, args.superset_url, grocery_db_id, MART)
    if ds_id:
        print(f"  ~ '{MART}' already registered (id={ds_id})")
    else:
        ds_id = register_dataset(token, args.superset_url, grocery_db_id, MART)
    if not ds_id:
        # A mart that does not exist yet is a DEFERRED seed, never a failed chain
        # and never an empty dashboard: the freshness mart is built by the dbt
        # layer, so on a fresh install this seed runs before `mart.mart_source_freshness`
        # exists. `superset-setup` `&&`-chains every seed, so exiting non-zero
        # here would stop the chain and take every dashboard after it down with a
        # slot that simply has not run dbt yet. It creates nothing, names the
        # missing relation, and exits 0 (same rule as create_support_ops_dashboard.py,
        # t_0f626849); re-run after the first pipeline run.
        print(f"  DEFERRED: no dataset for mart.{MART} — the dashboard is NOT created")
        print(f"            (the dbt pipeline has not built mart.{MART} on this slot yet;")
        print("             re-run this seed once grocery_dbt has run)")
        return 0

    # Step 2: refresh the dataset's column list from the physical table BEFORE
    # anything points at a column. A dataset's columns are a snapshot taken at
    # registration and the mart is rebuilt on every dbt run, so a dataset can be
    # missing a column that exists today — which shows up only as a tile that
    # errors in the browser while every API gate stays green.
    print("\nStep 2: Refreshing dataset column metadata...")
    from _superset_dataset_metadata import refresh_datasets
    refresh_datasets(token, args.superset_url, {MART: ds_id})

    print("\nStep 3: Set the temporal column...")
    set_main_dttm(token, args.superset_url, ds_id, TIME_COLUMN)

    # Step 4: read the newest observation so the "now" panels can be filtered to
    # it. None is a legitimate answer — it means the mart has never been built on
    # this slot — and the charts are then created unfiltered rather than pinned
    # to a timestamp that does not exist (see make_latest_filter).
    print("\nStep 4: Reading the latest observation clock...")
    try:
        from _superset_freshness_clock import observed_at_max
        latest = observed_at_max()
    except Exception as e:
        print(f"  ⚠ Could not read max(observed_at): {e}")
        print("    Charts will be created unfiltered.")
        latest = None
    if latest is None:
        print(f"  ℹ {MART} has no observations yet — the 'now' panels will show "
              f"every row (which, with no history, is the whole table)")
    else:
        print(f"  ✓ latest observation = {latest}")

    print("\nStep 5: Creating charts...")
    chart_defs = build_charts(latest)
    charts = []
    for ch in chart_defs:
        result = create_chart(token, args.superset_url, ds_id, ch)
        if result:
            charts.append(result)
    print(f"  Charts ready: {len(charts)}/{len(chart_defs)}")

    if len(charts) < len(chart_defs):
        # The dataset resolved, so the mart exists; a chart that failed to create
        # is a provisioning defect and a short dashboard must not pass silently
        # (the support seed's rule, t_0f626849: a PARTIAL dashboard fails).
        print(f"  ✗ only {len(charts)}/{len(chart_defs)} charts could be built "
              f"against mart.{MART}")
        raise SystemExit(1)

    print("\nStep 6: Creating dashboard...")
    dash = create_dashboard(token, args.superset_url, charts)
    if dash:
        dash_id = dash.get("id") or (dash.get("result", {}) or {}).get("id", "?")
        print(f"\n✅ Dashboard ready: {args.superset_url}/superset/dashboard/{dash_id}/")
        # Converge the instance on the seeding contract (superset/_superset_reconcile.py,
        # t_59b72ef4): this seed's link step only ADDS, so a chart a second writer
        # linked to this dashboard stays linked — and renders — unless something
        # unlinks it. Also drops duplicate rows no dashboard places.
        print("\nReconciling chart links and duplicate chart rows...")
        from _superset_reconcile import reconcile
        reconcile(token, args.superset_url)
        print("\nDone.")
        return 0

    print("❌ Dashboard creation failed. Charts are still available individually.")
    for c in charts:
        print(f"   Chart: {args.superset_url}/explore/?datasource_type=table"
              f"&datasource_id={c['id']}")
    raise SystemExit(1)


def main():
    # One seed at a time (superset/_superset_seed_lock.py, t_59b72ef4): two
    # overlapping seeds both see a chart as absent and both create it, and this
    # seed's link step only ADDS links, so the duplicate renders for ever.
    from _superset_seed_lock import run_locked
    run_locked(_main, "create_pipeline_health_dashboard.py")


if __name__ == "__main__":
    main()