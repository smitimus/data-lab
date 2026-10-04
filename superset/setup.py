#!/usr/bin/env python3
"""
Superset setup script — creates database connections, mart datasets, charts,
and dashboards for Grocery via the REST API.

Idempotent: checks for existing objects before creating.
Run this after the superset service is healthy.
"""

import json
import os
import re
import sys
import time

import requests

BASE = "http://superset:8088"
USERNAME = os.environ.get("SUPERSET_ADMIN_USERNAME", "admin")


def admin_password() -> str:
    """The Superset admin password, from the environment, or a refusal.

    It is generated per host now (t_8bfb10c8): install.sh / generate-secrets.sh
    write it into global.env, global-env-sync.py carries it into superset/.env,
    and compose passes it here. The `admin` default that used to sit at module
    scope was the value the published template shipped, so a container built
    without the variable authenticated with a credential every reader of the
    repo has — and the login below is not cosmetic: it is how this script
    creates the EDW connection, the datasets and every dashboard.

    Resolved at USE rather than import, like `required_env` below: the offline
    guards import this module without a stack to read a password from.
    """
    value = os.environ.get("SUPERSET_ADMIN_PASSWORD")
    if not value:
        raise SystemExit(
            "SUPERSET_ADMIN_PASSWORD is not set, so the Superset API cannot be "
            "called. It comes from global.env through global-env-sync.py; a "
            "published default here would authenticate with a value the repo "
            "publishes (t_8bfb10c8).")
    return value


def required_env(name: str) -> str:
    """A credential from the environment, or a refusal — never a fallback.

    t_521f96b2 rotated the EDW password off the published literal `postgres`. A
    `postgres` DEFAULT here would have kept authenticating with the value the repo
    publishes on any container built without the variable — the same defect the
    airflow consumers had (t_e80cce98). `global.env` is the declaration and
    global-env-sync.py puts it in this container's environment.
    """
    value = os.environ.get(name)
    if not value:
        raise SystemExit(
            f"{name} is not set, so this URI cannot be built. A published default "
            f"here would authenticate with a value the repo publishes; the "
            f"credential comes from global.env through global-env-sync.py.")
    return value


def grocery_uri() -> str:
    """The EDW SQLAlchemy URI — built when a connection is actually created.

    Deliberately a function: the credential is required at USE, not at import, so
    the offline guards can import this module without a database environment.
    """
    return (
        f"postgresql+psycopg2://"
        f"{os.environ.get('POSTGRES_USER', 'postgres')}:"
        f"{required_env('POSTGRES_PASSWORD')}"
        f"@postgres:5432/grocery"
        # sslmode=verify-full (t_2cecee9b). This URI is stored in Superset as the
        # "Grocery — EDW" database connection and is the superuser credential, so
        # every chart and SQL Lab query on this instance authenticates with it.
        # Without an explicit sslmode, libpq takes whatever the server offers and
        # continues in cleartext when it offers nothing.
        #
        # verify-full also checks the server's NAME against the certificate, which
        # is what makes this a tripwire rather than decoration: if this EDW ever
        # moves to a remote host, an unexpected or self-signed certificate fails
        # the connection instead of quietly opening a plaintext session.
        #
        # The CA must exist at this path inside whichever container runs this
        # script (superset-setup) — mounted in superset/compose.yaml. setup.py is
        # idempotent and re-runs on every stack start, so if it ever fails to
        # connect, the dashboards stop being updated rather than silently querying
        # the database unauthenticated.
        f"?sslmode=verify-full&sslrootcert=/etc/pg/tls/ca.crt"
    )


# ── Auth ──────────────────────────────────────────────────────────────────────

def login():
    r = requests.post(f"{BASE}/api/v1/security/login", json={
        "username": USERNAME,
        "password": admin_password(),
        "provider": "db",
        "refresh": True,
    })
    r.raise_for_status()
    return r.json()["access_token"]


def h(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def wait_for_superset(retries=30, delay=5):
    print(f"Waiting for Superset at {BASE} ...")
    for i in range(retries):
        try:
            r = requests.get(f"{BASE}/health", timeout=5)
            if r.status_code == 200:
                print("Superset is up.")
                return
        except Exception:
            pass
        print(f"  Not ready yet ({i+1}/{retries}), retrying in {delay}s...")
        time.sleep(delay)
    print("ERROR: Superset did not become ready in time.", file=sys.stderr)
    sys.exit(1)


# ── Charts ────────────────────────────────────────────────────────────────────

def params_big_number(ds_id, column, aggregate, fmt, subheader="", force_timestamp_formatting=False):
    return json.dumps({
        "viz_type": "big_number_total",
        "datasource": f"{ds_id}__table",
        "metric": {
            "expressionType": "SIMPLE",
            "column": {"column_name": column, "type": "NUMERIC"},
            "aggregate": aggregate,
            "label": f"{aggregate}({column})",
        },
        "adhoc_filters": [],
        "time_range": "No filter",
        "header_font_size": 0.4,
        "subheader_font_size": 0.15,
        "subheader": subheader,
        "y_axis_format": fmt,
        "force_timestamp_formatting": force_timestamp_formatting,
    })


def params_line(ds_id, time_col, metrics, groupby, fmt="$,.0f"):
    return json.dumps({
        "viz_type": "echarts_timeseries_line",
        "datasource": f"{ds_id}__table",
        "granularity_sqla": time_col,
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "metrics": metrics,
        "groupby": groupby,
        "adhoc_filters": [],
        "seriesType": "line",
        "showLegend": True,
        "smooth": False,
        "stack": None,
        "area": False,
        "markerEnabled": False,
        "y_axis_format": fmt,
        "x_axis_time_format": "smart_date",
        "rowLimit": 10000,
        "zoomable": True,
        "truncate_metric": True,
        "show_empty_columns": True,
    })


def params_timeseries_bar(ds_id, time_col, metrics, groupby, fmt="$,.0f"):
    return json.dumps({
        "viz_type": "echarts_timeseries_bar",
        "datasource": f"{ds_id}__table",
        "granularity_sqla": time_col,
        "time_grain_sqla": "P1D",
        "time_range": "No filter",
        "metrics": metrics,
        "groupby": groupby,
        "adhoc_filters": [],
        "stack": True,
        "showLegend": True,
        "y_axis_format": fmt,
        "x_axis_time_format": "smart_date",
        "rowLimit": 10000,
        "zoomable": True,
    })


def params_dist_bar(ds_id, metrics, groupby, fmt="$,.0f"):
    return json.dumps({
        "viz_type": "dist_bar",
        "datasource": f"{ds_id}__table",
        "metrics": metrics,
        "adhoc_filters": [],
        "groupby": groupby,
        "columns": [],
        "row_limit": 50,
        "order_bars": True,
        "y_axis_format": fmt,
        "bottom_margin": "auto",
        "x_ticks_layout": "auto",
        "show_legend": True,
        "bar_stacked": False,
        "color_scheme": "supersetColors",
    })


def params_pie(ds_id, groupby, metric, fmt=".1f"):
    return json.dumps({
        "viz_type": "pie",
        "datasource": f"{ds_id}__table",
        "groupby": groupby,
        "metric": metric,
        "adhoc_filters": [],
        "row_limit": 10,
        "sort_by_metric": True,
        "donut": True,
        "show_legend": True,
        "show_labels": True,
        "labels_outside": True,
        "label_type": "key_percent",
        "number_format": fmt,
        "color_scheme": "supersetColors",
    })


def params_metric_table(ds_id, groupby, value_col, row_limit=60):
    """A `table` tile over a served `semantic.*` metric table (t_8ce57e40).

    The served table is ALREADY one row per group-by (`semantic_serve.py` runs
    `mf query --group-by …` and materialises the result), so this chart groups by
    every non-value column and aggregates the value with `MAX`. Each group holds
    exactly one row, which makes MAX that row's value rather than an opinion
    about it — and unlike SUM it cannot silently multiply if a group-by column is
    ever dropped from the spec.

    The metric label is the bare column name on purpose: Superset derives the SQL
    result alias from `label`, and a `MAX(col)` style label breaks pandas
    postprocessing for several viz types (see data-lab-startup » metric-label
    format). `table` is also a NON_TIME_VIZ — no `granularity_sqla` in `params`,
    or the legacy endpoint applies its broken rolling window.
    """
    metric = {
        "expressionType": "SIMPLE",
        "column": {"column_name": value_col, "type": "NUMERIC"},
        "aggregate": "MAX",
        "label": value_col,
    }
    return json.dumps({
        "viz_type": "table",
        "datasource": f"{ds_id}__table",
        "time_range": "No filter",
        "datasource_type": "table",
        "adhoc_filters": [],
        "groupby": list(groupby),
        "metrics": [metric],
        "query_mode": "aggregate",
        "row_limit": row_limit,
        "order_desc": True,
        "show_cell_bars": True,
        "include_search": False,
    })


def simple_metric(column, aggregate="SUM"):
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column, "type": "NUMERIC"},
        "aggregate": aggregate,
        "label": f"{aggregate}({column})",
    }


# ── Dashboard ─────────────────────────────────────────────────────────────────

def build_position(layout):
    """
    layout: list of rows, each row is list of (chart_id, name, width, height)
    Returns position_json dict.
    """
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": [],
            "parents": ["ROOT_ID"],
        },
    }
    for row_idx, row_charts in enumerate(layout):
        row_id = f"ROW-{row_idx}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for chart_id, name, width, height in row_charts:
            key = f"CHART-{chart_id}"
            pos[row_id]["children"].append(key)
            pos[key] = {
                "type": "CHART",
                "id": key,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": chart_id,
                    "width": width,
                    "height": height,
                    "sliceName": name,
                },
            }
    return pos


_APP = None


def _superset_app():
    """The Superset Flask app for this script's ORM calls, created ONCE.

    WHY CACHED (measured on test/107, Superset 4.1.2, t_fec9c741): a SECOND
    `create_app()` in the same process raises `AttributeError: 'NoneType' object
    has no attribute '__module__'` out of flask_limiter's view registration. It is
    not cosmetic: the second caller is `link_charts_to_dashboard()`, so once the
    retirement step creates an app first, the dashboard LINK step dies inside its
    own try/except, prints a WARNING, and the seed still exits 0 — the links
    silently stop being re-asserted. One app, shared by both callers.
    """
    global _APP
    if _APP is None:
        import os
        os.environ.setdefault("SUPERSET_CONFIG_PATH",
                              "/app/superset_home/superset_config.py")
        from superset import create_app as _create_app
        _APP = _create_app()
    return _APP


def link_charts_to_dashboard(dash_id, chart_ids):
    """
    The REST API does not expose the dashboard→slices M2M relationship.
    Use the Superset Python models directly to populate dashboard_slices.
    """
    try:
        with _superset_app().app_context():
            from superset.models.dashboard import Dashboard
            from superset.models.slice import Slice
            from superset.extensions import db
            from sqlalchemy import text
            dashboard = db.session.get(Dashboard, dash_id)
            slices = db.session.query(Slice).filter(Slice.id.in_(chart_ids)).all()
            dashboard.slices = slices
            # A `dashboard_slices` row with NEITHER side set is invisible to every
            # API: both list endpoints read through the FK, so nothing can list,
            # unlink or delete it, and it never renders. It is what Superset's
            # importer leaves behind when it inserts a link and the insert does
            # not resolve (measured on test/107 2026-11-22: id 161, dashboard_id
            # NULL, slice_id NULL, t_59b72ef4). This is the only caller with a
            # session, so it is the only place that can prune it.
            pruned = db.session.execute(text(
                "delete from dashboard_slices "
                "where dashboard_id is null and slice_id is null")).rowcount
            db.session.commit()
            print(f"  Linked {len(slices)} charts to dashboard.")
            if pruned:
                print(f"  − pruned {pruned} dashboard_slices row(s) with neither "
                      f"a dashboard nor a chart")
    except Exception as e:
        print(f"  WARNING: could not link charts via Python API: {e}")



# ── Grocery database ──────────────────────────────────────────────────────────

def _grocery_connection_ok(token, db_id):
    """Does the stored Grocery connection actually authenticate right now?"""
    try:
        r = requests.get(f"{BASE}/api/v1/database/{db_id}/connection",
                         headers=h(token), timeout=60)
    except Exception as exc:                              # network blip
        print(f"  WARNING: connection test raised {exc}")
        return False
    return r.status_code == 200


def heal_grocery_connection(token, db_id):
    """Re-assert the EDW URI when the stored one no longer authenticates.

    WHY THIS EXISTS (measured on CT107, t_8ce57e40). `generate-secrets.sh` rotated
    `POSTGRES_PASSWORD` on 2026-11-16 14:05 EST; the containers restarted on the
    new password, but the Superset `dbs` row kept the pre-rotation one — and this
    function's caller used to RETURN EARLY whenever the database row existed, so
    nothing ever re-asserted the URI. The symptom is not "connection refused": it
    is `POST /api/v1/dataset/` answering 422 `Table […] could not be found` for
    EVERY table, including marts that plainly exist, because the table-exists check
    has to open a connection first. Two full seed runs died on that before anyone
    looked at `/api/v1/database/<id>/schemas/`, which reports the real cause:
    `500 There was an error connecting to the database`.

    A connection test costs one request and only fires a PUT when it fails, so a
    healthy instance is never rewritten and a rotated one heals on the next seed.
    """
    if _grocery_connection_ok(token, db_id):
        return True
    print(f"  ⚠ Grocery connection failed its test — re-asserting sqlalchemy_uri "
          f"from this container's env")
    r = requests.put(f"{BASE}/api/v1/database/{db_id}", headers=h(token),
                     json={"sqlalchemy_uri": grocery_uri()})
    if r.status_code != 200:
        detail = r.text[:300]
        print(f"  ✗ Could not re-assert the URI: {r.status_code} {detail}")
        if "decryption key" in detail.lower():
            # The row's encrypted password was written with a PREVIOUS
            # SUPERSET_SECRET_KEY, so the ORM cannot even load it and no API call
            # can repair it. Say so, with the operation, instead of leaving the
            # next operator to read 422s about tables that exist. The durable fix
            # is at-rest re-encryption (data-lab t_002d0cd4), which now runs as
            # part of every provisioning rotation — scripts/superset-secret-key.sh:
            #   bash scripts/superset-secret-key.sh status   # candidates, hashed
            #   bash scripts/superset-secret-key.sh drain    # re-encrypt + verify
            # If no recorded key opens the row, the password has to be re-entered
            # (global.env, Secrets) — this seed cannot do either over the API.
            print("    The stored password cannot be DECRYPTED with the current "
                  "SUPERSET_SECRET_KEY — a key rotation left the metadata DB "
                  "behind. Re-encrypt it with the live key "
                  "(bash scripts/superset-secret-key.sh drain, on the host) or "
                  "re-enter the connection password; this seed cannot fix it "
                  "over the API.")
        return False
    healed = _grocery_connection_ok(token, db_id)
    print("  ✓ Grocery connection healed" if healed
          else "  ✗ URI rewritten but the connection still fails")
    return healed


def get_or_create_grocery_database(token):
    r = requests.get(f"{BASE}/api/v1/database/", headers=h(token))
    r.raise_for_status()
    for db in r.json().get("result", []):
        if db["database_name"] == "Grocery":
            print(f"  Database 'Grocery' already exists (id={db['id']})")
            # ...but "exists" is not "works": heal a rotated password / stale URI
            # before anything tries to read a table through it. If even that fails,
            # stop here — continuing means one 422 per table, all reporting a
            # missing table, when the real cause is the connection.
            if not heal_grocery_connection(token, db["id"]):
                sys.exit(f"  ABORT: the Grocery connection is not usable, so no "
                         f"dataset can be registered (see the message above).")
            return db["id"]

    r = requests.post(f"{BASE}/api/v1/database/", headers=h(token), json={
        "database_name": "Grocery",
        "sqlalchemy_uri": grocery_uri(),
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": True,
        "allow_cvas": True,
        "allow_dml": True,
    })
    r.raise_for_status()
    db_id = r.json()["id"]
    print(f"  Created database 'Grocery' (id={db_id})")
    return db_id


# ── Grocery datasets ──────────────────────────────────────────────────────────

GROCERY_MART_TABLES = [
    ("mart_daily_revenue",         "mart", "transaction_date"),
    ("mart_product_performance",   "mart", "transaction_date"),
    ("mart_department_performance","mart", "transaction_date"),
    ("mart_location_performance",  "mart", None),
    ("mart_inventory_summary",     "mart", None),
    ("mart_supply_chain_summary",  "mart", "order_date"),
]

# ── Served MetricFlow metrics (t_8ce57e40) ────────────────────────────────────
# `semantic` is NOT a dbt schema. Its tables are materialised from MetricFlow's
# own compiled SQL by the `grocery_semantic_serve` DAG
# (`airflow/dags/semantic_serve.py`), one row per group-by, and they are what
# makes a ratio/cumulative/derived metric readable in Superset without
# hand-writing the ratio again.
#
# Two facts follow, and both are load-bearing here:
#
#   * On a FRESH seed these tables do not exist yet — the seed runs at stack
#     start, before the first pipeline run materialises them. Their registration
#     is therefore SKIPPED with a loud line instead of being treated as an error,
#     and re-running `superset-setup` after the pipeline creates the datasets and
#     the tiles. That is the same ordering rule the Loyalty tiles taught on
#     2026-08-31: a chart bound before its dataset exists is silently skipped.
#   * This list must EQUAL `semantic_serve.SERVINGS` in both directions.
#     `airflow/dags/tests/test_semantic_serve_spec.py` asserts that: a served
#     table missing from here has no dataset and no tile (with no error raised),
#     and a table listed here that no spec materialises 422s on every reseed.
#
# (table, schema, main_dttm_col). The date column is the spec's `metric_time__*`
# group-by — a real timestamp, which is what lets the tile be time-filtered. A
# spec served without a time axis is a snapshot and registers with None.
SEMANTIC_TABLES = [
    # sales / revenue
    ("metric_gross_margin_pct_month", "semantic", "metric_time__month"),
    ("metric_gross_margin_pct_location_month", "semantic", "metric_time__month"),
    ("metric_discount_rate_pct_month", "semantic", "metric_time__month"),
    ("metric_avg_transaction_value_month", "semantic", "metric_time__month"),
    ("metric_avg_transaction_value_location_month", "semantic", "metric_time__month"),
    ("metric_ytd_revenue_day", "semantic", "metric_time__day"),
    ("metric_ytd_revenue_location_day", "semantic", "metric_time__day"),
    ("metric_mtd_revenue_day", "semantic", "metric_time__day"),
    ("metric_revenue_wow_growth_week", "semantic", "metric_time__week"),
    ("metric_revenue_dod_growth_day", "semantic", "metric_time__day"),
    # fulfillment
    ("metric_fill_rate_month", "semantic", "metric_time__month"),
    ("metric_fulfillment_completion_rate_month", "semantic", "metric_time__month"),
    ("metric_ytd_fulfillment_volume_day", "semantic", "metric_time__day"),
    # inventory / shrink
    ("metric_ytd_shrink_value_day", "semantic", "metric_time__day"),
    # labor / attendance
    ("metric_attendance_rate_month", "semantic", "metric_time__month"),
    ("metric_no_show_rate_month", "semantic", "metric_time__month"),
    ("metric_schedule_attainment_rate_month", "semantic", "metric_time__month"),
    ("metric_labor_cost_variance_month", "semantic", "metric_time__month"),
    ("metric_ytd_labor_cost_day", "semantic", "metric_time__day"),
    # loyalty
    ("metric_avg_lifetime_value_month", "semantic", "metric_time__month"),
    ("metric_avg_points_per_member_month", "semantic", "metric_time__month"),
    ("metric_avg_loyalty_transaction_value_month", "semantic", "metric_time__month"),
    # transport
    ("metric_on_time_delivery_pct_month", "semantic", "metric_time__month"),
    ("metric_transport_completion_rate_month", "semantic", "metric_time__month"),
]

# What the seed registers for Grocery: the curated marts it has always bound, plus
# the served semantic tables.
GROCERY_TABLES = GROCERY_MART_TABLES + SEMANTIC_TABLES



# ── Listing every page ────────────────────────────────────────────────────────

def all_pages(token, endpoint, page_size=100):
    """Yield EVERY row of a FAB list endpoint (`/api/v1/dataset/`, `/chart/`, …).

    FAB clamps `page_size` to `FAB_API_MAX_PAGE_SIZE` (100) whatever the request
    says, and a clamped page is indistinguishable from the last page: it is full,
    short, or exactly full. A single big-page call therefore sees only the first
    100 rows and reports success. That is not a cosmetic bug — the callers below
    decide "does this object already exist?", so a row past the clamp looks
    absent and gets created a second time.

    Measured twice on this instance (t_8ce57e40): charts (2026-11-22, 123 of
    them then / 126 a run later — a reseed re-created every chart past the first
    100 and moved the layout onto the copies) and datasets (70 then, so one page:
    latent, and one more mart + semantic table would have crossed it). Walk
    until a page comes back short; the `page >= 20` stop is a runaway guard, not
    an expected exit.

    `page_size` is a parameter so a probe can force the multi-page path on a
    small instance — at the default this returns one page and proves nothing.

    The walk itself is `_superset_lookup.all_pages()`: the two dashboard seeds
    (create_missing_dashboards.py, create_grocery_ops_dashboard.py) grew their
    own copies of this loop, and one implementation is what keeps the third
    caller from being written without the clamp in mind (t_3255e0c9).
    """
    from _superset_lookup import all_pages as _walk
    yield from _walk(token, BASE, endpoint, page_size)


def existing_datasets_by_key(token):
    """`{(schema, table_name, database_id): dataset_id}` for EVERY dataset.

    Keep the LOWEST id per key, for the same reason `existing_charts_by_name()`
    does: the row a first seed created is the one later seeds should extend.
    `setdefault` did NOT do that — the API answers `changed_on` DESC (dataset
    page 0 started 50, 47, 55 on test/107, 2026-11-22), so "the first row seen"
    is the most recently touched one, not the oldest. Harmless while no key is
    duplicated, and a misdirected re-assert the moment one is (t_3255e0c9).
    """
    found: dict = {}
    for d in all_pages(token, "/api/v1/dataset/"):
        key = (d["schema"], d["table_name"], d["database"]["id"])
        if key not in found or d["id"] < found[key]:
            found[key] = d["id"]
    return found


def dataset_table_missing(r, schema, table_name):
    """True when Superset refused a dataset because the TABLE is not there.

    Superset answers 422 with `Table [<db>.<schema>.<table>] could not be found,
    please double check your database connection, schema, and table name`
    (`superset/commands/dataset/exceptions.py`, `DatasetNotFoundError`) — NOT
    "does not exist", which is what this predicate used to look for. Measured on
    test/107 2026-11-22 (t_8ce57e40) against a deliberately absent table.

    Matching the table name as well as the phrase keeps a real connection or
    permission failure, whose body would not name this table, on the WARNING
    path where it belongs.
    """
    if r.status_code != 422:
        return False
    body = r.text.lower()
    return ("could not be found" in body
            and f"{schema}.{table_name}".lower() in body)


def get_or_create_grocery_datasets(token, db_id):
    existing = existing_datasets_by_key(token)

    datasets = {}
    for table_name, schema, dttm_col in GROCERY_TABLES:
        key = (schema, table_name, db_id)
        if key in existing:
            print(f"  Dataset grocery/{schema}.{table_name} already exists (id={existing[key]})")
            datasets[table_name] = existing[key]
        else:
            payload = {
                "database": db_id,
                "schema": schema,
                "table_name": table_name,
            }
            r = requests.post(f"{BASE}/api/v1/dataset/", headers=h(token), json=payload)
            if r.status_code in (200, 201):
                ds_id = r.json()["id"]
                datasets[table_name] = ds_id
                print(f"  Created dataset grocery/{schema}.{table_name} (id={ds_id})")
            elif schema == "semantic" and dataset_table_missing(r, schema, table_name):
                # Not an error, an ORDER: `semantic.*` is materialised by the
                # `grocery_semantic_serve` DAG, which runs after the marts exist.
                # A stack-start seed therefore always meets these tables missing.
                # Saying so by name is the whole point — the alternative (a bare
                # "could not create") is how a silently-missing tile looks.
                print(f"  ⏳ Skipping semantic/{table_name} — not materialised yet. "
                      f"Run `grocery_semantic_serve` (or the pipeline) and re-run "
                      f"superset-setup; the dataset, the chart and the tile are "
                      f"created then.")
            else:
                print(f"  WARNING: could not create grocery/{schema}.{table_name}: {r.text}")

    # Re-sync each dataset's column list from the physical table BEFORE anything
    # (main_dttm_col, a chart, a query_context) points at a column. A dataset's
    # columns are a snapshot taken at registration and the marts are CTAS-built on
    # every dbt run, so a dataset can be missing a column that exists today —
    # mart_hourly_sales_pattern gaining `as_of_date` is the real case. Stale
    # metadata is invisible to the API (the chart still answers 200) and breaks the
    # tile in the browser only. Also required for ordering: Superset validates
    # main_dttm_col against the dataset's columns, so setting it before the refresh
    # fails on a dataset that has not seen the column yet.
    from _superset_dataset_metadata import refresh_datasets
    refresh_datasets(token, BASE, datasets)

    # Set the date columns last, and for existing datasets too — a reseed re-asserts
    # main_dttm_col, so an instance that lost it is healed rather than left to render
    # "Datetime column not provided".
    for table_name, schema, dttm_col in GROCERY_TABLES:
        ds_id = datasets.get(table_name)
        if not dttm_col or not ds_id:
            continue
        r = requests.put(
            f"{BASE}/api/v1/dataset/{ds_id}",
            headers=h(token),
            json={"main_dttm_col": dttm_col},
        )
        if r.status_code != 200:
            print(f"  WARNING: could not set main_dttm_col='{dttm_col}' on "
                  f"grocery/{schema}.{table_name} (id={ds_id}): {r.text[:120]}")
    return datasets


# ── Prune stale `semantic` datasets ───────────────────────────────────────────
# `SEMANTIC_TABLES` says what a spec materialises TODAY. A re-spec renames a table
# (`metric_ytd_revenue_location_month` → `…_day`), the writer stops refreshing the
# old one, and its dataset used to stay registered for ever — a picker entry that
# answers with the superseded series and no marker (t_bf9db359). So the seed is
# also the DATASET half of the prune:
#
#   * a `semantic` dataset whose table is not in SEMANTIC_TABLES is a candidate;
#   * it is only deleted when NO chart still reads it, because deleting a dataset
#     out from under a chart is how a dashboard tile dies silently;
#   * a candidate that a chart still reads is KEPT and its description is stamped
#     `SUPERSEDED …`, naming the chart — the chart half is `RETIRED_CHARTS` in
#     this file: retire the chart and this prune deletes the dataset on the next
#     run (and `semantic_serve.py` its table, one run after that);
#   * a name that does not match `metric_*` is never touched: the semantic schema
#     is this deployment's, but a non-metric relation in it is somebody's.
#
# This runs on every seed, like the rest of setup.py: the seed is the only code
# that knows both the registry and the consumers.
METRIC_TABLE_RE = re.compile(r"^metric_[a-z0-9_]{1,56}$")
SUPERSEDED_DATASET_NOTE = (
    "SUPERSEDED — no spec in airflow/dags/semantic_serve.py SERVINGS names this "
    "table any more, so nothing refreshes it (card t_bf9db359). Kept only because "
    "a chart still reads it; add that chart's name to RETIRED_CHARTS in "
    "superset/setup.py and the next superset-setup removes it, which deletes "
    "this dataset too."
)


def prune_stale_semantic_datasets(token, db_id, dry_run=False):
    """Delete `semantic` datasets no spec registers any more; mark the blocked ones.

    Returns ``{"deleted": [...], "kept": [...], "ignored": [...]}`` (ids and
    table names). Caller has already created/verified the registry's datasets, so
    anything left in schema `semantic` and not in `SEMANTIC_TABLES` is by
    definition stale.
    """
    registered = {table for table, schema, _dttm in SEMANTIC_TABLES
                  if schema == "semantic"}

    stale, ignored = [], []
    for dataset in all_pages(token, "/api/v1/dataset/"):
        if dataset.get("schema") != "semantic":
            continue
        if (dataset.get("database") or {}).get("id") != db_id:
            continue
        name = dataset.get("table_name") or ""
        if name in registered:
            continue
        if not METRIC_TABLE_RE.match(name):
            ignored.append({"id": dataset["id"], "table": name})
            print(f"  · leaving semantic.{name} (dataset {dataset['id']}): not a "
                  f"metric_* name — not this seed's to delete")
            continue
        stale.append(dataset)

    if not stale:
        print("  No stale semantic datasets.")
        return {"deleted": [], "kept": [], "ignored": ignored}

    # One pass over every chart: which datasets do charts still read, and on which
    # dashboards. `datasource_id` on a chart row is the dataset id (datasource_type
    # 'table'), and `dashboards` is the FAB list column — verified on test/107
    # 2026-11-22 (t_bf9db359) rather than assumed.
    readers: dict = {}
    for chart in all_pages(token, "/api/v1/chart/"):
        ds_id = chart.get("datasource_id")
        if ds_id is None or chart.get("datasource_type") not in (None, "table"):
            continue
        readers.setdefault(ds_id, []).append(chart)

    deleted, kept = [], []
    for dataset in stale:
        ds_id, name = dataset["id"], dataset["table_name"]
        charts = readers.get(ds_id, [])
        if charts:
            where = []
            for chart in charts:
                dashes = chart.get("dashboards") or []
                label = f"chart {chart['id']} '{chart['slice_name']}'"
                if dashes:
                    label += " on dashboard " + ", ".join(
                        f"{d['id']} '{d.get('dashboard_title')}'" for d in dashes)
                where.append(label)
            print(f"  ⚠ keeping semantic.{name} (dataset {ds_id}) — still read by "
                  f"{'; '.join(where)}. Marked SUPERSEDED; retire that chart "
                  f"(RETIRED_CHARTS in this file) and the next seed deletes it.")
            if not dry_run:
                r = requests.put(f"{BASE}/api/v1/dataset/{ds_id}", headers=h(token),
                                 json={"description": SUPERSEDED_DATASET_NOTE})
                if r.status_code != 200:
                    print(f"    WARNING: could not set the SUPERSEDED description on "
                          f"dataset {ds_id}: {r.status_code} {r.text[:160]}")
            kept.append({"id": ds_id, "table": name,
                         "charts": [c["id"] for c in charts]})
            continue
        if dry_run:
            print(f"  − would delete semantic.{name} (dataset {ds_id}): no chart "
                  f"reads it")
            deleted.append({"id": ds_id, "table": name})
            continue
        r = requests.delete(f"{BASE}/api/v1/dataset/{ds_id}", headers=h(token))
        if r.status_code in (200, 204):
            print(f"  − deleted stale dataset semantic.{name} (id={ds_id})")
            deleted.append({"id": ds_id, "table": name})
        else:
            print(f"  WARNING: could not delete stale dataset {ds_id} "
                  f"({name}): {r.status_code} {r.text[:160]}")
            kept.append({"id": ds_id, "table": name, "charts": []})
    return {"deleted": deleted, "kept": kept, "ignored": ignored}


# ── Grocery charts ────────────────────────────────────────────────────────────

def existing_charts_by_name(token):
    """`{slice_name: chart_row}` for EVERY chart, walking every page.

    Superset clamps `page_size` to 100 whatever the request says (FAB's
    `FAB_API_MAX_PAGE_SIZE`), and this instance carries more than 100 charts. The
    single `page_size: 300` call this replaced therefore returned the first 100
    rows and nothing else, so any chart created after that point looked absent and
    was created AGAIN — measured 2026-11-22 (t_8ce57e40): the four Semantic tiles
    were duplicated as ids 130-133 while 102-105 still existed, and the layout
    moved to the copies, orphaning the originals.

    `all_pages()` does the walking (it is shared with the dataset lookup, which
    had the same clamp). Keep the LOWEST id per name: the row a first seed run
    created is the one later runs should extend, not the newest duplicate.
    `setdefault` did NOT do that — the API answers `changed_on` DESC (chart page 0
    ran 121, 120, 119 … 15 and page 1 continued 14, 13, 12 … 101, 100, 86 on
    test/107, 2026-11-22), so "the first row seen" is the most recently changed
    row. That is the same failure shape `_find_chart_id()`'s `min(ids)` already
    avoids: with a duplicate present the re-assert would land on the newest row
    while the dashboard places an older one (t_3255e0c9).

    The whole ROW is returned, not just the id, because the reuse path has to
    compare the spec against what the chart currently is: the list row carries
    `viz_type`, `params` and `datasource_id` (verified on test/107, Superset
    4.1.2, t_fec9c741). The DETAIL endpoint does NOT — its `datasource_id` is null
    and the id only survives inside `params["datasource"]` — so the shape
    comparison reads the list row and only the zombie check reads the detail.
    """
    found: dict = {}
    for chart in all_pages(token, "/api/v1/chart/"):
        cur = found.get(chart["slice_name"])
        if cur is None or chart["id"] < cur["id"]:
            found[chart["slice_name"]] = chart
    return found


def _params_datasource_id(params):
    """`params["datasource"]` (`"<ds_id>__table"`) -> the dataset id, or None."""
    ds = params.get("datasource")
    if isinstance(ds, str) and "__" in ds:
        head = ds.split("__", 1)[0]
        if head.isdigit():
            return int(head)
    return None


def chart_shape_changes(viz_type, new_params, ds_id, row):
    """How an existing chart row DIFFERS from the spec, as readable keys.

    `row` is a chart list row (see `existing_charts_by_name`). Returns `[]` when
    the chart already matches the spec, so re-running an unchanged seed PUTs
    nothing — this is the idempotency half.

    The params comparison covers the UNION of keys, not just the spec's: a key
    the spec stopped setting is a shape change too. Dropping it silently would
    leave the chart reading a column the spec no longer names, which is the
    `column not found` class of tile failure.

    `params["datasource"]` is skipped by name: it is `"<ds_id>__table"`, i.e. the
    same fact as `datasource_id`, and that is compared (and reported) above.
    """
    changed = []
    if viz_type != row.get("viz_type"):
        changed.append(f"viz_type {row.get('viz_type')!r} -> {viz_type!r}")
    cur_ds = row.get("datasource_id")
    if cur_ds is None:
        try:
            cur_ds = _params_datasource_id(json.loads(row.get("params") or "{}"))
        except (TypeError, ValueError):
            cur_ds = None
    if cur_ds != ds_id:
        changed.append(f"datasource_id {cur_ds} -> {ds_id}")
    try:
        cur_params = json.loads(row.get("params") or "{}")
    except (TypeError, ValueError):
        return changed + ["params (unparseable)"]
    for key in sorted(set(new_params) | set(cur_params)):
        if key == "datasource":
            continue
        if new_params.get(key) != cur_params.get(key):
            changed.append(f"params.{key}")
    return changed


def chart_has_query_context(token, chart_id):
    """Is the chart's `query_context` still there? `None` = could not tell.

    Three answers on purpose. The list endpoint does not carry `query_context`,
    so this is one detail GET; a failed read must NOT be read as "repair it",
    because a blind PUT on a chart whose shape matches is what t_fec9c741
    removed. A chart whose `query_context` is present is left alone.
    """
    r = requests.get(f"{BASE}/api/v1/chart/{chart_id}", headers=h(token), timeout=30)
    if r.status_code != 200:
        return None
    return bool((r.json().get("result") or {}).get("query_context"))


# Charts this seed USED to create under a name it no longer uses.
#
# WHY A LIST IN THIS FILE, and not a one-off `DELETE /api/v1/chart/<id>`: a chart
# a re-spec renamed is an ORPHAN. `link_charts_to_dashboard()` REPLACES the link
# set, so the old chart ends up on no dashboard — but it still exists in the chart
# list and is still a READER of its dataset, and both prunes refuse to delete
# anything a chart still reads (`prune_stale_semantic_datasets` here, and
# `semantic_serve.py`'s table prune one layer down). That single orphan row is
# what keeps a superseded dataset, and through it a superseded table, alive for
# ever. Retiring it therefore has to be a version-controlled step of the seed:
# add the name here with the reason, and every seed from now on removes it.
RETIRED_CHARTS = {
    "Semantic YTD Revenue by Location": (
        "replaced by 'Semantic YTD Revenue (latest)' — a big_number over "
        "semantic.metric_ytd_revenue_day — when the cumulative moved to day grain "
        "(t_629a4c7a); the month-grain table it read is superseded (t_bf9db359)"
    ),
}


def _position_without_chart(position_json, chart_id):
    """`position_json` with every node that places `chart_id` dropped.

    Returns the new JSON string, or None when the layout does not place it.
    """
    try:
        position = json.loads(position_json or "{}")
    except (TypeError, ValueError):
        return None
    dead = [key for key, node in position.items()
            if isinstance(node, dict) and node.get("type") == "CHART"
            and (key == f"CHART-{chart_id}"
                 or (node.get("meta") or {}).get("chartId") == chart_id)]
    if not dead:
        return None
    for key in dead:
        position.pop(key, None)
    for node in position.values():
        if isinstance(node, dict) and isinstance(node.get("children"), list):
            node["children"] = [child for child in node["children"]
                                if child not in dead]
    return json.dumps(position)


def retire_stale_charts(token, keep_names=()):
    """Delete the charts in RETIRED_CHARTS, plus their links and layout nodes.

    Runs BEFORE `prune_stale_semantic_datasets()` on purpose: the retired chart is
    the last reader of its dataset, so the prune can only delete that dataset (and,
    one layer down, `semantic_serve.py` its table) once the chart is gone — in the
    SAME seed run, instead of "two restarts from now".

    The links and the row go in ONE transaction. `dashboard_slices` has ON DELETE
    CASCADE on `slice_id` (verified on test/107, Superset 4.1.2), so the links
    would follow the row anyway; the LAYOUT node would not — a dashboard that
    still places the chart keeps a CHART node naming an id that no longer exists,
    which renders as "there is no chart definition associated with this
    component". Both are done together so a half-retired chart (unlinked but
    deleted, or the reverse) cannot survive a crash between them.

    A name that is still in this file's chart specs is never retired, whatever
    RETIRED_CHARTS says — that would delete a chart the same run just promised.
    Returns `[{"id", "name", "dashboards"}]`.
    """
    keep = set(keep_names)
    todo = {name: why for name, why in RETIRED_CHARTS.items() if name not in keep}
    for name in sorted(set(RETIRED_CHARTS) & keep):
        print(f"  WARNING: '{name}' is in RETIRED_CHARTS and still in the chart "
              f"specs — not retiring it")
    if not todo:
        return []
    existing = existing_charts_by_name(token)
    live = {name: (existing[name]["id"], why) for name, why in todo.items()
            if name in existing}
    if not live:
        print("  No retired charts left to remove.")
        return []

    removed = []
    try:
        with _superset_app().app_context():
            from superset.models.dashboard import Dashboard
            from superset.models.slice import Slice
            from superset.extensions import db
            for name, (cid, why) in live.items():
                chart = db.session.get(Slice, cid)
                if chart is None:
                    print(f"  · retired chart '{name}' (id={cid}) is already gone")
                    continue
                dashboards = []
                for dashboard in db.session.query(Dashboard).all():
                    touched = False
                    if any(s.id == cid for s in dashboard.slices):
                        dashboard.slices = [s for s in dashboard.slices
                                            if s.id != cid]
                        touched = True
                    cleaned = _position_without_chart(dashboard.position_json, cid)
                    if cleaned is not None:
                        dashboard.position_json = cleaned
                        touched = True
                    if touched:
                        dashboards.append(dashboard.id)
                db.session.delete(chart)
                db.session.flush()
                removed.append({"id": cid, "name": name, "dashboards": dashboards})
                where = (f"; removed from dashboard(s) {dashboards}" if dashboards
                         else "; it was on no dashboard")
                print(f"  − retired chart '{name}' (id={cid}){where}: {why}")
            db.session.commit()
    except Exception as exc:                              # noqa: BLE001 - reported
        print(f"  WARNING: could not retire {sorted(live)}: {exc}")
        return []
    return removed


def build_chart_specs(datasets):
    """The Grocery dashboard's chart specs: `[(name, viz_type, ds_id, params)]`.

    Module-level, not local to `get_or_create_grocery_charts()`, so that `main()`
    can ask which names this seed still creates: retiring a chart whose name is
    still here would delete a tile the same run just re-asserted.
    """
    daily_id   = datasets.get("mart_daily_revenue")
    dept_id    = datasets.get("mart_department_performance")
    product_id = datasets.get("mart_product_performance")
    loc_id     = datasets.get("mart_location_performance")

    return [
        (
            "Grocery Total Revenue",
            "big_number_total",
            loc_id,
            params_big_number(loc_id, "total_revenue", "SUM", "$,.0f", "All Time"),
        ),
        (
            "Grocery Loyalty Attach Rate",
            "big_number_total",
            loc_id,
            params_big_number(loc_id, "loyalty_attach_rate_pct", "AVG", ",.1f", "% loyalty attach rate"),
        ),
        (
            "Grocery Daily Revenue Trend",
            "echarts_timeseries_line",
            daily_id,
            params_line(
                daily_id,
                "transaction_date",
                [simple_metric("total_revenue")],
                ["location_name"],
                "$,.0f",
            ),
        ),
        (
            "Grocery Revenue by Department",
            "dist_bar",
            dept_id,
            params_dist_bar(
                dept_id,
                [simple_metric("net_revenue")],
                ["department_name"],
                "$,.0f",
            ),
        ),
        (
            "Grocery Revenue by Location",
            "dist_bar",
            loc_id,
            params_dist_bar(
                loc_id,
                [simple_metric("total_revenue")],
                ["location_name"],
                "$,.0f",
            ),
        ),
        (
            "Grocery Top Product Categories",
            "dist_bar",
            product_id,
            params_dist_bar(
                product_id,
                [simple_metric("gross_revenue")],
                ["category"],
                "$,.0f",
            ),
        ),
        (
            "Grocery Avg Daily Revenue by Location",
            "dist_bar",
            loc_id,
            params_dist_bar(
                loc_id,
                [simple_metric("avg_daily_revenue", "AVG")],
                ["location_name"],
                "$,.0f",
            ),
        ),
        (
            "Grocery Coupon vs Deal Savings",
            "echarts_timeseries_bar",
            daily_id,
            params_timeseries_bar(
                daily_id,
                "transaction_date",
                [simple_metric("coupon_savings_total"), simple_metric("deal_savings_total")],
                [],
                "$,.0f",
            ),
        ),
        # ── Served MetricFlow metrics (t_8ce57e40, regrained by t_629a4c7a) ───
        # Four tiles, one per shape the semantic layer exists for: a ratio a plain
        # dataset cannot express (gross margin, fill rate), a cumulative, and a
        # derived offset metric (week-over-week revenue growth). The tables may
        # not exist on a stack-start seed; the chart is then skipped with one
        # line, and a re-run of this seed after the pipeline creates it.
        #
        # The cumulative tile is a BIG NUMBER on purpose. A cumulative is served
        # at day grain (superset/README.md § "the cumulative tile"):
        #   * `metric_ytd_revenue_day` is 86 rows (46 real days + 40 future dates
        #     MetricFlow fills to the end of the accumulation window), and the
        #     by-city variant is 256 — both past a `table` tile's row limit, so a
        #     table would truncate the series mid-flight.
        #   * `MAX` over the day series is the latest value because an YTD
        #     revenue cumulative is non-decreasing (measured: 0 drops across all
        #     256 location rows on CT107). It is NOT a "latest row" shortcut for
        #     a cumulative that can reset — `mtd_revenue` drops at a month
        #     boundary and must never be charted this way.
        # The by-city variant stays materialised and registered
        # (`metric_ytd_revenue_location_day`) so the JOINED grain keeps a
        # consumer-ready table; it is deliberately not on this dashboard, because
        # every non-aggregating tile shape over it is a truncated series.
        (
            "Semantic Gross Margin % (monthly)",
            "table",
            datasets.get("metric_gross_margin_pct_month"),
            params_metric_table(datasets.get("metric_gross_margin_pct_month"),
                                ["metric_time__month"], "gross_margin_pct"),
        ),
        (
            "Semantic Fill Rate % (monthly)",
            "table",
            datasets.get("metric_fill_rate_month"),
            params_metric_table(datasets.get("metric_fill_rate_month"),
                                ["metric_time__month"], "fill_rate"),
        ),
        (
            "Semantic YTD Revenue (latest)",
            "big_number_total",
            datasets.get("metric_ytd_revenue_day"),
            params_big_number(datasets.get("metric_ytd_revenue_day"),
                              "ytd_revenue", "MAX", "$,.0f",
                              "year to date, through the latest loaded day"),
        ),
        (
            "Semantic Revenue WoW Growth (weekly)",
            "table",
            datasets.get("metric_revenue_wow_growth_week"),
            params_metric_table(datasets.get("metric_revenue_wow_growth_week"),
                                ["metric_time__week"], "revenue_wow_growth"),
        ),
    ]


def get_or_create_grocery_charts(token, datasets):
    """Create every chart in `build_chart_specs()` that is absent — and UPDATE
    every one that is present but no longer matches its spec.

    The update is the point of this function (t_fec9c741). Before it, "the name
    exists" was the whole test, so a spec could only ever change a chart by
    RENAMING it — and the rename left the old chart behind as an orphan whose
    dataset could never be pruned. What a chart IS, as far as this seed is
    concerned, is three fields: `viz_type`, `params` and `datasource_id`. All
    three are compared against the spec, and when any differs they are PUT
    together with a `query_context` rebuilt from the SAME params, in ONE request,
    so the rendered shape and the saved query cannot disagree.

    Shape identical → nothing is PUT (idempotency: a re-run of an unchanged seed
    must not rewrite 13 charts), except for a zombie: a chart with no
    `query_context` at all (created before `_superset_query_context` existed, or
    by the dashboards zip import) is still healed, because it renders "Chart has
    no query context saved" whatever its params say.
    """
    existing = existing_charts_by_name(token)
    charts = {}
    for name, viz_type, ds_id, chart_params in build_chart_specs(datasets):
        if ds_id is None:
            print(f"  Skipping chart '{name}' — dataset not available")
            continue
        if name in existing:
            row = existing[name]
            cid = row["id"]
            from _superset_query_context import build_query_context
            new_params = json.loads(chart_params)
            changed = chart_shape_changes(viz_type, new_params, ds_id, row)
            if changed:
                rr = requests.put(f"{BASE}/api/v1/chart/{cid}", headers=h(token), json={
                    "viz_type": viz_type,
                    "datasource_id": ds_id,
                    "datasource_type": "table",
                    "params": chart_params,
                    "query_context": build_query_context(ds_id, new_params, token, BASE),
                })
                if rr.status_code in (200, 201):
                    print(f"  ~ updated chart '{name}' (id={cid}): "
                          f"{', '.join(changed)}")
                else:
                    print(f"  ✗ could not update chart '{name}' (id={cid}) — "
                          f"it still has the old shape: {rr.status_code} "
                          f"{rr.text[:200]}")
            else:
                has_qc = chart_has_query_context(token, cid)
                if has_qc is False:
                    rr = requests.put(f"{BASE}/api/v1/chart/{cid}",
                                      headers=h(token),
                                      json={"query_context": build_query_context(
                                          ds_id, new_params, token, BASE)})
                    state = ("query_context repaired"
                             if rr.status_code in (200, 201)
                             else f"repair FAILED: {rr.text[:200]}")
                    print(f"  Chart '{name}' already exists (id={cid}) — {state}")
                elif has_qc is None:
                    print(f"  Chart '{name}' already exists (id={cid}) — shape "
                          f"matches; could not read its query_context to check "
                          f"for a zombie")
                else:
                    print(f"  Chart '{name}' already exists (id={cid}) — "
                          f"shape matches, nothing to update")
            charts[name] = cid
        else:
            from _superset_query_context import build_query_context
            r = requests.post(f"{BASE}/api/v1/chart/", headers=h(token), json={
                "slice_name": name,
                "viz_type": viz_type,
                "datasource_id": ds_id,
                "datasource_type": "table",
                "params": chart_params,
                "query_context": build_query_context(ds_id, json.loads(chart_params), token, BASE),
            })
            if r.status_code in (200, 201):
                cid = r.json()["id"]
                charts[name] = cid
                print(f"  Created chart '{name}' (id={cid})")
            else:
                print(f"  WARNING: could not create chart '{name}': {r.text}")
    return charts


# ── Grocery dashboard ─────────────────────────────────────────────────────────

GROCERY_OVERVIEW_TITLE = "Grocery Overview"
# This seed's identity for its own dashboard is the SLUG, not the title.
#
# It was a TITLE lookup once, and that was a real bug. The retired bundle shipped
# a dashboard with the same title and `slug: null`, and Superset's importer
# resolves an imported dashboard by uuid first, then by the model's unique
# constraint — for `dashboards` that is `slug`. A null slug is nothing to match
# on, so every import created a SECOND "Grocery Overview" next to this seed's
# row (plus a parallel generation of its 8 charts), and the title lookup below
# returned whichever row came first while `link_charts_to_dashboard()` REPLACES
# `dashboard.slices` — the two owners overwrote each other's links on every run.
#
# Fixed from both sides (t_23a97d10 retired the bundled copy; t_0f626849 removed
# the import path entirely). The slug below is what makes it durable: a
# same-titled dashboard this seed cannot prove is its own is now left completely
# alone rather than having its links rewritten.
GROCERY_OVERVIEW_SLUG = "grocery-overview"

# (chart name, width, height) — the dashboard's tiles, in order. EVERY chart the
# seed creates is here on purpose: a chart that is linked but not placed in the
# layout is still DRAWN by the frontend as an extra tile, so the links and the
# layout have to agree exactly (the shell asserts the same invariant for the
# bundled dashboards: install.sh's reconcile_dashboard_links()).
GROCERY_OVERVIEW_LAYOUT = [
    ("Grocery Total Revenue",                 3, 60),
    ("Grocery Loyalty Attach Rate",           3, 60),
    ("Grocery Revenue by Location",           6, 60),
    ("Grocery Daily Revenue Trend",           8, 80),
    ("Grocery Revenue by Department",         4, 80),
    ("Grocery Top Product Categories",        6, 80),
    ("Grocery Coupon vs Deal Savings",        6, 80),
    ("Grocery Avg Daily Revenue by Location", 12, 60),
    # Served MetricFlow metrics (t_8ce57e40). One row of four: two ratios, the
    # cumulative (a big number at day grain — t_629a4c7a), and a derived
    # week-over-week metric. Omitted automatically (with a WARNING) when their
    # dataset is not materialised yet — see SEMANTIC_TABLES.
    ("Semantic Gross Margin % (monthly)",      3, 60),
    ("Semantic Fill Rate % (monthly)",         3, 60),
    ("Semantic YTD Revenue (latest)",          3, 60),
    ("Semantic Revenue WoW Growth (weekly)",   3, 60),
]


def _list_dashboards(token):
    # Paged: the same FAB clamp applies here, and this instance already carries
    # six bundled dashboards plus the ops/quality ones (t_8ce57e40).
    return list(all_pages(token, "/api/v1/dashboard/"))


def _placed_chart_ids(dashboard):
    """The chart ids a dashboard's position_json places."""
    try:
        position = json.loads(dashboard.get("position_json") or "{}")
    except (TypeError, ValueError):
        return set()
    ids = set()
    for node in position.values():
        if isinstance(node, dict) and node.get("type") == "CHART":
            cid = (node.get("meta") or {}).get("chartId")
            if isinstance(cid, int):
                ids.add(cid)
    return ids


def _overview_rows(charts):
    """[(chart_id, name, width, height), ...] per row, for the charts we have."""
    rows, current, used = [], [], 0
    for name, width, height in GROCERY_OVERVIEW_LAYOUT:
        cid = charts.get(name)
        if not cid:
            print(f"  WARNING: chart '{name}' is missing — left out of the layout")
            continue
        if used + width > 12:
            rows.append(current)
            current, used = [], 0
        current.append((cid, name, width, height))
        used += width
    if current:
        rows.append(current)
    return rows


def get_or_create_grocery_dashboard(token, charts):
    """
    Resolve THIS seed's Grocery Overview and re-assert its layout.

    Returns (dashboard id, the chart ids its layout places), or None when the
    dashboard it finds is not this seed's to rewrite: a same-titled row that
    places none of this run's charts is left exactly as it is — its layout and
    its links are not touched, because the chart generation a row places is the
    only way to tell a legacy row of our own from the bundle's copy.
    """
    dashes = _list_dashboards(token)
    chart_ids = set(charts.values())

    mine = [d for d in dashes if (d.get("slug") or "") == GROCERY_OVERVIEW_SLUG]
    if not mine:
        # No row carries the slug yet. Adopt this seed's legacy row (created
        # before it stamped one) — provably ours only when its layout places the
        # charts we are about to bind.
        titled = [d for d in dashes
                  if d.get("dashboard_title") == GROCERY_OVERVIEW_TITLE]
        mine = [d for d in titled if _placed_chart_ids(d) & chart_ids]
        if not mine and titled:
            print(f"  WARNING: dashboard {titled[0]['id']} is titled "
                  f"'{GROCERY_OVERVIEW_TITLE}' but places none of this run's charts "
                  f"— not this seed's row; leaving its layout and links alone")
            return None

    rows = _overview_rows(charts)
    if not rows:
        print("  WARNING: no charts available — the Grocery Overview was not touched")
        return None
    layout_ids = [cid for row in rows for cid, _n, _w, _h in row]
    payload = {
        "dashboard_title": GROCERY_OVERVIEW_TITLE,
        "slug": GROCERY_OVERVIEW_SLUG,
        "published": True,
        "position_json": json.dumps(build_position(rows)),
    }

    if mine:
        dash = sorted(mine, key=lambda d: d["id"])[0]
        if len(mine) > 1:
            print(f"  WARNING: {len(mine)} dashboards titled "
                  f"'{GROCERY_OVERVIEW_TITLE}' — using id={dash['id']} (lowest id)")
        r = requests.put(
            f"{BASE}/api/v1/dashboard/{dash['id']}", headers=h(token), json=payload
        )
        if r.status_code not in (200, 201):
            print(f"  WARNING: could not re-assert dashboard {dash['id']} "
                  f"('{GROCERY_OVERVIEW_TITLE}'): {r.status_code} {r.text[:200]}")
            return None
        print(f"  Dashboard '{GROCERY_OVERVIEW_TITLE}' exists (id={dash['id']}) — "
              f"slug={GROCERY_OVERVIEW_SLUG}, layout re-asserted")
        return dash["id"], layout_ids

    r = requests.post(f"{BASE}/api/v1/dashboard/", headers=h(token), json=payload)
    if r.status_code not in (200, 201):
        print(f"  WARNING: could not create dashboard: {r.text}")
        return None
    dash_id = r.json()["id"]
    print(f"  Created dashboard '{GROCERY_OVERVIEW_TITLE}' "
          f"(id={dash_id}, slug={GROCERY_OVERVIEW_SLUG})")
    return dash_id, layout_ids


# ── Main ──────────────────────────────────────────────────────────────────────

def _main():
    wait_for_superset()

    print("Logging in...")
    token = login()

    # --- Grocery ---
    print("\n=== Grocery ===")
    print("Setting up database connection...")
    gr_db_id = get_or_create_grocery_database(token)

    print("Setting up datasets...")
    gr_datasets = get_or_create_grocery_datasets(token, gr_db_id)

    # Retire this seed's renamed charts BEFORE the dataset prune: the retired
    # chart is the last reader of its dataset, and the prune (and, one layer
    # down, semantic_serve.py's table prune) refuses to delete a relation a chart
    # still reads. Retiring first is what lets one seed run finish the whole
    # cleanup instead of leaving the dataset to the NEXT run.
    print("Retiring charts this seed no longer creates...")
    retire_stale_charts(token,
                        keep_names=[spec[0] for spec in build_chart_specs(gr_datasets)])

    # The DATASET half of the semantic prune (t_bf9db359): a table a re-spec
    # renamed leaves a dataset behind that answers with the superseded series.
    # Delete the chartless ones, mark the ones a chart still reads.
    print("Pruning stale semantic datasets...")
    prune_stale_semantic_datasets(token, gr_db_id)

    if gr_datasets:
        print("Setting up charts...")
        gr_charts = get_or_create_grocery_charts(token, gr_datasets)

        print("Setting up dashboard...")
        overview = get_or_create_grocery_dashboard(token, gr_charts)
        if overview:
            ov_id, ov_chart_ids = overview
            # Link exactly the charts the layout places: a linked-but-unplaced
            # chart is still drawn as an extra tile, and this call REPLACES the
            # dashboard's links, so "what the layout says" is the whole contract.
            link_charts_to_dashboard(ov_id, ov_chart_ids)
    else:
        print("WARNING: no grocery datasets created, skipping charts/dashboard.")

    # Converge the instance on the seeding contract: `dashboard_slices` == the
    # ids the layout places, and one `slices` row per (slice_name, datasource_id).
    # This is the seed's cleanup after ANY second writer — a hand re-run of one of
    # these scripts, or the deploy's bundle import — which creates its own chart
    # rows and only ever adds links (t_59b72ef4).
    print("\nReconciling chart links and duplicate chart rows...")
    from _superset_reconcile import reconcile
    reconcile(token, BASE)

    print("\nSetup complete.")


def main():
    # One seed at a time: two that overlap both see a chart as absent and both
    # create it (superset/_superset_seed_lock.py, t_59b72ef4).
    from _superset_seed_lock import run_locked
    run_locked(_main, "setup.py")


if __name__ == "__main__":
    main()
