#!/usr/bin/env python3
"""
Create the Contact Center Operations dashboard in Superset via REST API.

Creates/refreshes the datasets for the support mart tables it needs, builds the
charts, assembles the dashboard, and links exactly the charts its layout places.

Modelled directly on create_grocery_ops_dashboard.py and reuses its helpers
(`_superset_query_context.build_query_context`, `_superset_chart_params.
normalise_metric_params`, `_superset_dataset_metadata.refresh_datasets`) so the two
dashboards cannot drift apart on the parts Superset's API has changed shape on
twice. Anything genuinely industry-specific lives in CHARTS and DASHBOARD_TITLE.

WHAT THIS DASHBOARD DELIBERATELY DOES NOT SHOW
----------------------------------------------
**A bare sNPS number.** `mart_support_snps_trend.snps` is computed over survey
RESPONDENTS, and the source's `/support/surveys` route cannot return an unanswered
survey at all (it hard-codes `is_complete = TRUE`). So the sNPS chart here plots
TWO series — sNPS and `response_rate_pct` — on one shared axis, so the score is
never readable without the rate that qualifies it. They share an axis on purpose:
both are percentages, and giving them independent axes would let two
percentage-scale lines cross at a point that means nothing. A standalone "our NPS
is +42" big-number tile is the single most misleading thing this data can produce,
and the mart was built to make that impossible — the dashboard must not undo it.

**Agent occupancy.** This source has no login/available state, so an occupancy
figure would not be true. The scorecard tiles are volume, handle time vs the
per-day median, handoff ratio and FCR — all of which are measurable here.

**Ticket-category breakdowns are a TICKET cut, never a cross-channel one.**
`/support/tickets` projects `category_id` (staged and carried into
int_support_interactions since 2026-11-22), but voice calls and chat sessions
carry a typed NULL — the source has no category on those channels. So the
category tile (t_474c3b27) reads `mart_support_category_mix`, whose population is
tickets only; the channel-blended tiles above keep their queue / channel grains.
`severity` on that mart is the CATEGORY's kind of problem (low / normal / high /
critical), never the ticket's `priority`.

**A ticket-channel NPS, until recently.** Measured 2026-10-04, the source sent zero
surveys to tickets (0 against 10,872 closed tickets), so the mart had no ticket rows
and the chart simply showed two channels. Re-measured against the live source on
2026-11-21 there are 27,465 ticket surveys, all from 2026-10-04 onward — so the
channel is plotted now, with a later start date than voice and chat. Nothing here
filters it out.

Usage:
  python3 create_support_ops_dashboard.py [--superset-url URL] [--username USER] [--password PASS]
                                          [--require-dashboard]

Two callers, one script. `superset-setup` (compose, stack start) runs it WITHOUT
`--require-dashboard`: the marts do not exist yet on a fresh slot, so a DEFER is
honest there. `support_complete_pipeline`'s `seed_support_dashboard` task runs it
AFTER `support_dbt` with `--require-dashboard` (t_e6470d88), where a DEFER or a
failed dashboard create is a defect and exits 1 — that is the seed that creates
the dashboard on a freshly provisioned slot.
"""

import argparse
import json
import os
import sys
from urllib.parse import urljoin

try:
    import requests
except ImportError:
    print("Installing requests...")
    os.system(f"{sys.executable} -m pip install requests -q")
    import requests

# ── Config ──────────────────────────────────────────────────────────────────
SUPERSET_URL = "http://superset:8088"

DASHBOARD_TITLE = "Contact Center Operations"
DASHBOARD_SLUG = "support-operations"


# ── Auth ─────────────────────────────────────────────────────────────────────
def get_token(url, username, password):
    resp = requests.post(urljoin(url, "/api/v1/security/login"),
                         json={"username": username, "password": password,
                               "provider": "db"}, timeout=10)
    resp.raise_for_status()
    return resp.json()["access_token"]


def headers(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def find_grocery_db_id(token, base_url):
    """The EDW is ONE database for both industries.

    Support's marts live in `mart.` of the SAME `grocery` database — the isolation
    boundary between the two pipelines is the raw SCHEMA, not the database (see
    airflow/dbt/profiles.yml → `support:`). So this dashboard resolves the grocery
    database by name, exactly as the grocery dashboard does, and its datasets are
    `mart.mart_support_*` inside it.

    A support-specific database connection is deliberately NOT created: that would
    mean a second Superset DB, a second credential and a second place for the two
    industries' credentials to diverge, in exchange for nothing.
    """
    r = requests.get(f"{base_url}/api/v1/database/", headers=headers(token))
    r.raise_for_status()
    for db in r.json().get("result", []):
        if db["database_name"] == "Grocery":
            return db["id"]
    raise RuntimeError("Grocery database not found in Superset")


def find_dataset_ids(token, base_url, db_id, table_names):
    r = requests.get(
        f"{base_url}/api/v1/dataset/",
        headers=headers(token),
        params={"q": json.dumps({"page_size": 200})},
    )
    r.raise_for_status()
    result = {}
    for d in r.json().get("result", []):
        if d["database"]["id"] == db_id and d["table_name"] in table_names:
            result[d["table_name"]] = d["id"]
    for t in table_names:
        if t not in result:
            print(f"  WARNING: dataset '{t}' not found — registering...")
            ds_id = register_dataset(token, base_url, db_id, t)
            if ds_id:
                result[t] = ds_id
    return result


def register_dataset(token, base_url, db_id, table_name, schema="mart"):
    payload = {"database": db_id, "schema": schema, "table_name": table_name}
    r = requests.post(f"{base_url}/api/v1/dataset/", headers=headers(token),
                      json=payload, timeout=10)
    if r.status_code in (200, 201):
        ds_id = r.json()["id"]
        print(f"  ✓ Registered '{schema}.{table_name}' (id={ds_id})")
        return ds_id
    print(f"  ✗ Failed to register '{schema}.{table_name}': "
          f"{r.status_code} {r.text[:200]}")
    return None


def set_main_dttm(token, base_url, ds_id, col):
    resp = requests.put(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
                        headers=headers(token),
                        json={"main_dttm_col": col}, timeout=10)
    if resp.status_code == 200:
        print(f"  ✓ Set main_dttm_col='{col}' on dataset {ds_id}")
    else:
        print(f"  ✗ Failed: {resp.status_code} {resp.text[:200]}")


# ── Chart definitions ──────────────────────────────────────────────────────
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
    """Adhoc filter in both the old and new API shapes (same reason as grocery's)."""
    return {
        "col": col, "op": op, "comparator": val,
        "subject": col, "operator": op, "clause": clause,
        "expressionType": "SIMPLE",
    }


CHARTS = [
    # ── Row 1: the four numbers a contact-centre manager is asked for first ──
    # Deliberately NOT "NPS" on its own. See the module docstring: sNPS is
    # computed over respondents and the source cannot show an unanswered survey,
    # so a bare score is the most misleading number this data can produce. The
    # response rate is a SERIES on this chart, not a caption — a tile that plots
    # only `snps` is exactly the bare score the mart exists to prevent.
    {
        "ds_key": "mart_support_snps_trend",
        "slice_name": "sNPS by Channel (with response rate)",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "contact_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                make_metric("snps", "AVG", "sNPS"),
                make_metric("response_rate_pct", "AVG", "Response rate %"),
            ],
            "groupby": ["channel"],
            "adhoc_filters": [
                make_filter("nps_responses", "IS NOT NULL", None),
            ],
            # Both series are percentages on the same scale (sNPS -100..100,
            # response rate 0..100), so one axis is the honest presentation: a
            # second axis would let the two lines cross at a meaningless point.
            "y_axis_format": ",.1f",
            "y_axis_bounds": [-100, 100],
            "show_legend": True,
            "rich_tooltip": True,
        },
    },
    {
        "ds_key": "mart_support_ticket_sla",
        "slice_name": "Ticket SLA Compliance vs First Contact Resolution",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "ticket_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                make_metric("sla_compliance_pct", "AVG", "SLA %"),
                make_metric("first_contact_resolution_pct", "AVG", "FCR %"),
            ],
            "adhoc_filters": [make_filter("tickets_resolved", "IS NOT NULL", None)],
            "y_axis_format": ",.1f",
            "y_axis_bounds": [0, 100],
            "show_legend": True,
        },
    },
    {
        "ds_key": "mart_support_voice_service_level",
        "slice_name": "Abandonment Rate by Queue",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "offered_date",
            "time_grain_sqla": "P1D",
            # Both populations on purpose (decision t_48812cac): the ACD queue SLA
            # is the INBOUND-only rate; the blended one puts outbound callbacks in
            # the denominator and so reads lower wherever they exist.
            "metrics": [
                make_metric("abandonment_pct_inbound", "AVG",
                            "Abandoned % (inbound ACD)"),
                make_metric("abandonment_pct", "AVG", "Abandoned % (blended)"),
            ],
            "groupby": ["queue_code"],
            "y_axis_format": ",.2f",
            "y_axis_bounds": [0, 100],
            "show_legend": True,
        },
    },

    # ── Row 2: ACD service level ──
    # The two ASA columns side by side, because the difference between them IS the
    # story: answered-only vs every offered call. A mart that published only the
    # answered one would improve as abandonment rises. Each population is carried
    # for INBOUND-only (the ACD queue SLA, decision t_48812cac) and for the blended
    # inbound+outbound workload, so the outbound-callback effect is visible.
    {
        "ds_key": "mart_support_voice_service_level",
        "slice_name": "Speed of Answer: Connected vs All Offered Calls",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "offered_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                make_metric("avg_speed_of_answer_seconds_inbound", "AVG",
                            "ASA (connected, inbound)"),
                make_metric("avg_speed_of_answer_offered_seconds_inbound", "AVG",
                            "ASA (all offered, inbound)"),
                make_metric("avg_speed_of_answer_seconds", "AVG",
                            "ASA (connected, blended)"),
                make_metric("avg_speed_of_answer_offered_seconds", "AVG",
                            "ASA (all offered, blended)"),
            ],
            "y_axis_format": ",.1f",
            "show_legend": True,
        },
    },
    {
        "ds_key": "mart_support_voice_service_level",
        "slice_name": "Calls Offered and Abandoned",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "granularity_sqla": "offered_date",
            "time_grain_sqla": "P1D",
            # calls_offered is the blended total (inbound + outbound callbacks);
            # calls_inbound / calls_outbound show the split and calls_abandoned is
            # inherently inbound-only (outbound callbacks are never abandoned).
            "metrics": [
                make_metric("calls_offered", "SUM", "Offered (all)"),
                make_metric("calls_inbound", "SUM", "Inbound offers"),
                make_metric("calls_outbound", "SUM", "Outbound callbacks"),
                make_metric("calls_abandoned", "SUM", "Abandoned (inbound)"),
            ],
            "stack": None,
            "color_scheme": "supersetColors",
            "show_legend": True,
            "y_axis_format": ",.0f",
        },
    },
    # strict_resolution_pct is the honest one: 'follow_up_ticket' means the source
    # raised a ticket, i.e. the customer contacted the business again. Both the
    # inbound-only ACD queue pair and the blended pair are plotted (t_48812cac).
    {
        "ds_key": "mart_support_voice_service_level",
        "slice_name": "Call Resolution: Naive vs Strict",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [
                make_metric("resolution_pct_inbound", "AVG",
                            "resolution_pct (inbound)"),
                make_metric("strict_resolution_pct_inbound", "AVG",
                            "strict_resolution_pct (inbound)"),
                make_metric("resolution_pct", "AVG",
                            "resolution_pct (blended)"),
                make_metric("strict_resolution_pct", "AVG",
                            "strict_resolution_pct (blended)"),
            ],
            "groupby": ["queue_code"],
            "row_limit": 12,
            "order_bars": True,
            "y_axis_format": ",.1f",
            "show_legend": True,
            "color_scheme": "supersetColors",
        },
    },

    # ── Row 3: ticket backlog and rework ──
    {
        "ds_key": "mart_support_ticket_sla",
        "slice_name": "Ticket Resolve vs Close Time (closure lag)",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "granularity_sqla": "ticket_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                make_metric("avg_resolve_seconds", "AVG", "resolve s"),
                make_metric("avg_close_seconds", "AVG", "close s"),
            ],
            "y_axis_format": ",.0f",
            "show_legend": True,
        },
    },
    {
        "ds_key": "mart_support_ticket_sla",
        "slice_name": "Tickets Created vs Resolved vs Still Open",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "granularity_sqla": "ticket_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                make_metric("tickets_created", "SUM"),
                make_metric("tickets_resolved", "SUM"),
                make_metric("tickets_open", "SUM"),
            ],
            "color_scheme": "supersetColors",
            "show_legend": True,
            "y_axis_format": ",.0f",
        },
    },
    {
        "ds_key": "mart_support_ticket_sla",
        "slice_name": "Reopen Rate by Queue",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [make_metric("reopen_pct", "AVG")],
            "groupby": ["queue_code"],
            "adhoc_filters": [make_filter("tickets_created", "IS NOT NULL", None)],
            "row_limit": 12,
            "order_bars": True,
            "y_axis_format": ",.2f",
            "show_legend": False,
            "color_scheme": "supersetColors",
        },
    },

    # ── Row 4: agents ──
    {
        "ds_key": "mart_support_agent_scorecard",
        "slice_name": "Agent Handle Time vs Daily Median",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [
                make_metric("avg_handle_seconds", "AVG", "agent_avg_s"),
                make_metric("median_agent_handle_seconds", "AVG", "median_s"),
            ],
            "groupby": ["full_name"],
            "row_limit": 15,
            "order_bars": True,
            "y_axis_format": ",.0f",
            "show_legend": True,
            "color_scheme": "supersetColors",
        },
    },
    # handoff_ratio is the measure of SHARED work. A scorecard counting only the
    # final assignee ranks agents who hand off below agents who keep everything, so
    # this is on the dashboard deliberately rather than hidden in a tooltip.
    {
        "ds_key": "mart_support_agent_scorecard",
        "slice_name": "Agent Handoff Ratio (shared work)",
        "viz_type": "dist_bar",
        "params": {
            "metrics": [make_metric("handoff_ratio", "AVG")],
            "groupby": ["full_name"],
            "row_limit": 15,
            "order_bars": True,
            "y_axis_format": ",.1f",
            "show_legend": False,
            "color_scheme": "supersetColors",
        },
    },
    {
        "ds_key": "mart_support_training_compliance",
        "slice_name": "Training Compliance Status Mix",
        "viz_type": "pie",
        "params": {
            "metrics": [make_metric("agent_id", "COUNT")],
            "groupby": ["compliance_status"],
            "show_labels": True,
            "number_format": "SMART_NUMBER",
            "label_type": "key_value_percent",
            "show_legend": True,
            "row_limit": 10,
            "outerRadius": 70,
            "innerRadius": 30,
        },
    },

    # ── Row 5: the staged-only reference feeds (t_474c3b27) ──
    # raw_support.categories and raw_support.customers were ingested and staged
    # and nothing consumed them (reach map gap t_474c3b27, decision desk option 1:
    # chart category mix and customer value bands). Both marts are DATELESS
    # snapshots — one row per category / per tier — so the tiles are `table` and
    # `pie`, never a time-series viz (which resolve_viz_type would rewrite anyway).
    #
    # "Ticket Mix by Category": one row per category, so AVG of a percentage is
    # that category's own value and SUM of a count is its own count. Mix % sums to
    # 100 across the categories; FCR % and Reopen % use the same all-tickets
    # denominator as the ticket-SLA tiles above, and Avg Resolve (s) is over
    # resolved tickets only.
    {
        "ds_key": "mart_support_category_mix",
        "slice_name": "Ticket Mix by Category",
        "viz_type": "table",
        "params": {
            "metrics": [
                make_metric("ticket_count", "SUM", label="Tickets"),
                make_metric("ticket_share_pct", "AVG", label="Mix %"),
                make_metric("first_contact_resolution_pct", "AVG", label="FCR %"),
                make_metric("reopen_pct", "AVG", label="Reopen %"),
                make_metric("avg_resolve_seconds", "AVG", label="Avg Resolve (s)"),
            ],
            "groupby": ["category_name"],
            "row_limit": 50,
        },
    },
    # "Support Contacts by Customer Value Band": shares of attributed support
    # load (ticket + voice + chat) across the source's four customer tiers. It is
    # a PIE because the four slices are parts of one total (contacts_share_pct);
    # the contact and repeat RATES are on the table tile below, since rates do not
    # sum to anything and must not be drawn as pie slices.
    {
        "ds_key": "mart_support_customer_value",
        "slice_name": "Support Contacts by Customer Value Band",
        "viz_type": "pie",
        "params": {
            "metrics": [make_metric("contacts", "SUM", label="contacts")],
            "groupby": ["tier"],
            "show_labels": True,
            "number_format": "SMART_NUMBER",
            "label_type": "key_value_percent",
            "show_legend": True,
            "row_limit": 10,
            "outerRadius": 70,
            "innerRadius": 30,
        },
    },
    # "Customer Value Band Profile": the rates per band — who ever contacts
    # support (Contacted %), how often the contacted come back (Repeat Contact %),
    # how their contacts resolve (FCR %), on how large a base and at what
    # lifetime_value. Every metric is that tier's own value (one row per tier).
    {
        "ds_key": "mart_support_customer_value",
        "slice_name": "Customer Value Band Profile",
        "viz_type": "table",
        "params": {
            "metrics": [
                make_metric("customer_count", "SUM", label="Customers"),
                make_metric("avg_lifetime_value", "AVG", label="Avg Lifetime Value"),
                make_metric("contact_rate_pct", "AVG", label="Contacted %"),
                make_metric("contacts", "SUM", label="Contacts"),
                make_metric("repeat_contact_pct", "AVG", label="Repeat Contact %"),
                make_metric("first_contact_resolution_pct", "AVG", label="FCR %"),
            ],
            "groupby": ["tier"],
            "row_limit": 10,
        },
    },
]


def build_chart_payload(ds_id, slice_name, viz_type, params_extra,
                        token=None, base_url=SUPERSET_URL):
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
    # Same rule as grocery's: non-time-series viz types must NOT carry a temporal
    # column, or the legacy explore endpoint applies a broken rolling window
    # ("Applied rolling window did not return any data"); and a TIME-SERIES viz
    # must not be seeded onto a dataset with no temporal column at all, or that
    # endpoint answers 400 and the tile renders "Unexpected error" (t_13f7778b).
    # Both lists and the substitution live in the shared chart-param module.
    declared = base_params.get("granularity_sqla") or base_params.get("granularity")
    dttm = declared
    if not declared and token and viz_type not in NON_TIME_VIZ:
        try:
            r = requests.get(urljoin(base_url, f"/api/v1/dataset/{ds_id}"),
                             headers=headers(token), timeout=10)
            if r.status_code == 200:
                cols = (r.json().get("result", {}).get("columns") or [])
                for c in cols:
                    if c.get("is_dttm"):
                        dttm = c["column_name"]
                        base_params["granularity_sqla"] = dttm
                        print(f"    auto-resolved granularity_sqla="
                              f"{c['column_name']} for '{slice_name}'")
                        break
        except Exception as e:
            print(f"    ⚠ granularity auto-resolve failed for "
                  f"'{slice_name}': {e}")

    viz_type = resolve_viz_type(viz_type, dttm, slice_name)
    base_params["viz_type"] = viz_type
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


def _find_chart_ids(token, base_url, slice_name, ds_id):
    """Existing charts with this name on this dataset, oldest first."""
    r = requests.get(f"{base_url}/api/v1/chart/", headers=headers(token),
                     params={"q": json.dumps({
                         "filters": [
                             {"col": "slice_name", "opr": "eq", "value": slice_name},
                             {"col": "datasource_id", "opr": "eq", "value": ds_id},
                         ],
                         "page_size": 100,
                     })}, timeout=15)
    if r.status_code != 200:
        return []
    return sorted((c["id"] for c in r.json().get("result", [])))


def create_chart(token, base_url, chart_def, ds_ids):
    ds_id = ds_ids.get(chart_def["ds_key"])
    if not ds_id:
        print(f"  ✗ No dataset ID for '{chart_def['ds_key']}'")
        return None

    payload = build_chart_payload(ds_id, chart_def["slice_name"],
                                 chart_def["viz_type"], chart_def["params"],
                                 token, base_url)

    # Idempotent and self-healing, for grocery's documented reasons: re-running
    # the seed must not append a duplicate chart set per run, and a chart built by
    # an earlier version is repaired in place.
    existing = _find_chart_ids(token, base_url, chart_def["slice_name"], ds_id)
    if existing:
        cid = existing[0]
        # Never PUT `dashboards: []` — that silently UNLINKS the chart from its
        # dashboard ("no chart definition associated with this component").
        update_payload = {k: v for k, v in payload.items() if k != "dashboards"}
        resp = requests.put(urljoin(base_url, f"/api/v1/chart/{cid}"),
                            headers=headers(token), json=update_payload, timeout=30)
        if resp.status_code == 200:
            print(f"  ~ Chart '{chart_def['slice_name']}' reused + repaired (ID={cid})")
            return {"id": cid, "slice_name": chart_def["slice_name"]}
        print(f"  ✗ Repair failed '{chart_def['slice_name']}' (ID={cid}): "
              f"{resp.status_code} {resp.text[:300]}")
        return None

    resp = requests.post(f"{base_url}/api/v1/chart/", headers=headers(token),
                         json=payload, timeout=30)
    if resp.status_code == 201:
        result = resp.json()
        cid = result["id"]
        cname = result.get("result", {}).get("slice_name", chart_def["slice_name"])
        print(f"  ✓ Chart '{cname}' (ID={cid})")
        return {"id": cid, "slice_name": cname}
    print(f"  ✗ Failed '{chart_def['slice_name']}': "
          f"{resp.status_code} {resp.text[:300]}")
    return None


def _link_charts(token, base_url, dash_id, chart_ids):
    """Link charts to the dashboard via the chart's dashboards relationship.

    Without this the frontend shows 'no chart definition associated with this
    component' because the chart metadata is never hydrated into the dashboard.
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
    """Create the dashboard with charts arranged in rows of 3."""
    import random
    import string

    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [],
                    "parents": ["ROOT_ID"]},
    }

    row_idx = 0
    for i in range(0, len(chart_ids), 3):
        row_charts = chart_ids[i:i + 3]
        row_id = f"ROW-{row_idx}"
        row_children = []

        for cid, cname in row_charts:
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
        "dashboard_title": DASHBOARD_TITLE,
        "slug": DASHBOARD_SLUG,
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
        print(f"  ✓ Dashboard '{DASHBOARD_TITLE}' (ID={result['id']})")
        _link_charts(token, base_url, result["id"], chart_ids)
        return result

    if resp.status_code == 422:
        list_r = requests.get(urljoin(base_url, "/api/v1/dashboard/"),
                              headers=headers(token),
                              params={"q": json.dumps({
                                  "filters": [{"col": "slug", "opr": "eq",
                                               "value": DASHBOARD_SLUG}],
                                  "page_size": 50,
                              })}, timeout=10)
        if list_r.status_code == 200:
            for d in list_r.json().get("result", []):
                if d.get("slug") == DASHBOARD_SLUG:
                    print(f"  ℹ Dashboard already exists (ID={d['id']}) — "
                          f"updating with PUT")
                    resp2 = requests.put(
                        urljoin(base_url, f"/api/v1/dashboard/{d['id']}"),
                        headers=headers(token), json=payload, timeout=30)
                    if resp2.status_code == 200:
                        print(f"  ✓ Dashboard updated (ID={d['id']})")
                        _link_charts(token, base_url, d["id"], chart_ids)
                        return resp2.json()
                    print(f"  ✗ Update failed: {resp2.status_code} "
                          f"{resp2.text[:300]}")
                    return None
    print(f"  ✗ Dashboard create/update failed: {resp.status_code} {resp.text[:400]}")
    return None


def main():
    # The slot's admin credential, resolved at use by its one owner (setup.py);
    # a published literal here authenticated only on a never-rotated slot —
    # measured 401 on the first fresh sandbox, pr-1/140, 2026-12-13.
    from setup import USERNAME, admin_password

    parser = argparse.ArgumentParser(
        description="Create the Contact Center Operations dashboard")
    parser.add_argument("--superset-url", default=SUPERSET_URL)
    parser.add_argument("--username", default=USERNAME)
    parser.add_argument("--password", default=admin_password())
    parser.add_argument(
        "--require-dashboard", action="store_true",
        help=("exit 1 unless this run left the dashboard provisioned — a "
              "DEFERRED seed or a failed dashboard create is then a failure "
              "instead of a no-op. The support umbrella's `seed_support_dashboard` "
              "task passes this: it runs AFTER support_dbt, so a defer there "
              "means the marts or the EDW connection are broken (t_e6470d88). "
              "superset-setup does not pass it: at stack start a defer is honest."))
    args = parser.parse_args()

    print("=" * 60)
    print("Contact Center Operations Dashboard Creator")
    print("=" * 60)

    token = get_token(args.superset_url, args.username, args.password)
    print("✓ Authenticated\n")

    print("Discovering database and datasets...")
    db_id = find_grocery_db_id(token, args.superset_url)
    print(f"  EDW database ID: {db_id}")

    needed_tables = [
        "mart_support_ticket_sla",
        "mart_support_voice_service_level",
        "mart_support_snps_trend",
        "mart_support_agent_scorecard",
        "mart_support_training_compliance",
        # t_474c3b27: the two dateless snapshots that consume the staged-only
        # category and customer reference tables.
        "mart_support_category_mix",
        "mart_support_customer_value",
    ]
    ds_ids = find_dataset_ids(token, args.superset_url, db_id, needed_tables)
    print(f"  Found datasets: {list(ds_ids.keys())}")

    # Step 0: re-sync each dataset's column list from the physical table. A
    # dataset's columns are a snapshot taken at registration and the marts are
    # CTAS-rebuilt on every dbt run, so a dataset can be missing a column that
    # exists today — and then main_dttm_col below points at a column the dataset
    # does not have, which 400s in the browser while the chart API keeps answering
    # 200.
    print("\nStep 0: Refreshing dataset column metadata...")
    from _superset_dataset_metadata import refresh_datasets
    refresh_datasets(token, args.superset_url, ds_ids)
    print()

    # Step 1: the main datetime column per dataset. These are the DATE columns the
    # marts expose (ticket_date / offered_date / contact_date / interaction_date),
    # not the timestamp columns — the marts are date-grained on purpose, so a
    # timestamp would apply a rolling window the daily grain never meant.
    print("Step 1: Configure dataset date columns...")
    for table, col in [
        ("mart_support_ticket_sla", "ticket_date"),
        ("mart_support_voice_service_level", "offered_date"),
        ("mart_support_snps_trend", "contact_date"),
        ("mart_support_agent_scorecard", "interaction_date"),
    ]:
        if table in ds_ids and ds_ids[table]:
            set_main_dttm(token, args.superset_url, ds_ids[table], col)
    print()

    print("Step 2: Creating charts...")
    chart_results = []
    for ch in CHARTS:
        result = create_chart(token, args.superset_url, ch, ds_ids)
        if result:
            chart_results.append((result["id"], result["slice_name"]))
    print(f"  Charts created: {len(chart_results)}/{len(CHARTS)}\n")

    # A dashboard with NO charts is not a provisioned dashboard: the frontend
    # renders an empty page and `superset/verify_seed.sh` [4c] fails it ("no
    # charts placed in the layout") — correctly, but the cause was invisible
    # because this script exited 0. That happens on a slot where the support
    # domain has never run: the `mart_support_*` relations do not exist, so
    # `find_dataset_ids` cannot register them and every chart is skipped.
    #
    # Measured on test/107 2026-12-07: `support_dbt` and `support_ingest_api` are
    # PAUSED there, there is no `raw_support`, and this seed happily shipped an
    # empty "Contact Center Operations" through three wiped reseeds.
    #
    # Deferral is the honest end state (the dashboard appears on the next seed
    # after the support pipeline has built its marts); a PARTIAL dashboard is a
    # defect and fails the seed.
    if len(chart_results) < len(CHARTS):
        unresolved = sorted({ch["ds_key"] for ch in CHARTS
                             if not ds_ids.get(ch["ds_key"])})
        if not chart_results:
            if args.require_dashboard:
                # After support_dbt the marts exist, so "no support dataset
                # resolves" is a broken EDW connection or a missing mart — a
                # failure, never a silent green (t_e6470d88).
                print("  ✗ DEFERRED: no support dataset resolves — the dashboard is NOT created")
                print(f"    missing relations: {', '.join(unresolved)}")
                print("    --require-dashboard: the caller ran after the transform, "
                      "so a defer is a defect")
                raise SystemExit(1)
            print("  DEFERRED: no support dataset resolves — the dashboard is NOT created")
            print(f"            missing relations: {', '.join(unresolved)}")
            print("            (the support pipeline has not built its marts on this slot;")
            print("             re-run this seed once support_dbt/support_ingest_api have run)")
            return 0
        print(f"  ✗ only {len(chart_results)}/{len(CHARTS)} charts could be built — "
              f"missing datasets: {', '.join(unresolved)}")
        print("    A dashboard that is silently short tiles is a provisioning defect.")
        raise SystemExit(1)

    print("Step 3: Creating dashboard...")
    dash = create_dashboard(token, args.superset_url, chart_results)
    if dash:
        dash_id = dash.get("id") or (dash.get("result", {}) or {}).get("id", "?")
        print(f"\n✅ Dashboard ready!")
        print(f"   URL: {args.superset_url}/superset/dashboard/{dash_id}/")
    else:
        print("❌ Dashboard creation failed. Charts are still available individually.")
        for cid, cname in chart_results:
            print(f"   Chart: {args.superset_url}/explore/?"
                  f"datasource_type=table&datasource_id={cid}")
        if args.require_dashboard:
            print("✗ --require-dashboard: the dashboard was NOT created/updated")
            raise SystemExit(1)

    print("\nDone.")


if __name__ == "__main__":
    main()