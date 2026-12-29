#!/usr/bin/env python3
"""Offline tests for the Pipeline Health seed (t_ff8b1f28).

The seed talks to Superset over HTTP, so nothing about it can be checked without
a running instance — and the defects it actually had were all invisible to the
instance's own gates. All three charts carrying a "latest observation" filter
were created with HTTP 201, every repo gate on `datasource_id` /
`query_context` stayed green, and every tile returned

    filters: {0: {op: ['Missing data for required field.']}}   (HTTP 400)

on first render. So the properties that must hold are asserted HERE, against the
seed's own functions, with no Superset at all:

  1. every filter the seed builds survives the SHARED query_context builder
     (`_superset_query_context.py`) as a schema-valid {col, op, val}. That
     builder has no branch for a SQL expression, which is precisely how the
     three charts ended up carrying {"col": ...} with no `op`. This is the gate
     that would have caught it;
  2. the chart that groups by table name also groups by source name, because
     `orders` and `products` each exist under two schemas — grouping by table
     alone merged them and reported the older of the pair as the whole story;
  3. a pie chart in this seed carries the SINGULAR `metric` key, the shape that
     renders instead of "Unexpected error";
  4. with no observations yet (max(observed_at) is None) the seed builds NO
     filter, rather than pinning the panel to a timestamp that does not exist;
  5. the seed re-stamps its "now" panels from the clock it reads, so a re-seed
     after a new observation moves them.

Run:
  python e2e-testing/test_pipeline_health_seed.py
"""
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SEED = os.path.join(ROOT, "superset", "create_pipeline_health_dashboard.py")
QCB = os.path.join(ROOT, "superset", "_superset_query_context.py")

PASS = 0
FAIL = 0


def ok(msg):
    global PASS
    PASS += 1
    print("  PASS  " + msg)


def bad(msg):
    global FAIL
    FAIL += 1
    print("  FAIL  " + msg)


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# The endpoint's own accepted operator set, measured on CT107 2026-10-04: `=` and
# `IS NOT DISTINCT FROM` are rejected with "Must be one of: ==, !=, >, <, >=, <=".
VALID_OPS = {"==", "!=", ">", "<", ">=", "<=", "IN", "IS NULL", "IS NOT NULL"}

for p in (SEED, QCB):
    if not os.path.exists(p):
        print(f"missing {p}")
        sys.exit(1)

seed = load(SEED, "ph_seed")
qcb = load(QCB, "ph_qcb")

OBS = "2026-10-04 04:58:43.406912"

print("== 1. every filter survives the shared query_context builder ==")
# The builder is the one the seed calls, so a filter that loses a required key
# on the way through is exactly the defect being guarded.
for label, filters in [
    ("latest filter", seed.make_latest_filter(OBS)),
    ("no observations", seed.make_latest_filter(None)),
]:
    params = {"metrics": [], "groupby": ["table_name"],
              "adhoc_filters": filters, "row_limit": 10}
    qc = json.loads(qcb.build_query_context(42, params))
    qf = qc["queries"][0]["filters"]
    print(f"  -- {label}: {json.dumps(filters)} -> {json.dumps(qf)}")
    for f in qf:
        if "op" not in f:
            bad(f"{label}: stored filter has no 'op' -> HTTP 400 at query time")
        elif f["op"] not in VALID_OPS:
            bad(f"{label}: op {f['op']!r} is not accepted by the endpoint")
        elif "col" not in f:
            bad(f"{label}: stored filter has no 'col'")
        else:
            ok(f"{label}: stored as a schema-valid filter ({f['op']})")

print()
print("== 2. no SQL-expression filter survives into a stored context ==")
# A SQL-expression filter is silently dropped down to {col: ...} by the shared
# builder. Assert the seed never builds one at all.
for ch in seed.build_charts(OBS):
    for f in ch["params"].get("adhoc_filters", []):
        if f.get("expressionType") == "SQL" or "sqlExpression" in f:
            bad(f"chart '{ch['slice_name']}' uses a SQL-expression filter")
        else:
            ok(f"chart '{ch['slice_name']}': no SQL-expression filter")

print()
print("== 2b. every adhoc filter carries BOTH render-path shapes (t_cdaf248c) ==")
# A {col, op, comparator}-only filter satisfies the query_context schema and is
# ACCEPTED by the chart API — and put 4 of 5 tiles into "Unexpected error" on
# the browser (test/107, 2026-12-29):
#   * modern `table`/`pie` (slices 121/122): "Unexpected error", no HTTP request
#     issued at all;
#   * legacy `dist_bar` (124): explore_json 500 `KeyError: 'expressionType'` in
#     merge_extra_filters (the dashboard POST carries `extra_filters: []`, so the
#     server walks the existing filters and reads that key);
#   * legacy `line` (123): its own 400 was a bare-string timeseries_limit_metric
#     (checked in 2c); its filter is fine only because the line chart has none.
# The three other dashboard seeds that filter (data-quality, grocery-ops,
# support-ops) build their filters with make_filter() carrying the legacy
# {expressionType, subject, operator, clause} half as well; this asserts this
# seed does too, against the same predicate the server reads.


def metric_label(m):
    """utils.get_metric_name() for a SIMPLE adhoc metric or a bare string."""
    if isinstance(m, str):
        return m
    if isinstance(m, dict):
        return m.get("label") or m.get("column", {}).get("column_name")
    return None


for ch in seed.build_charts(OBS):
    filters = ch["params"].get("adhoc_filters") or []
    if not filters:
        ok(f"chart '{ch['slice_name']}': no adhoc filters")
        continue
    for f in filters:
        missing = [k for k in ("col", "op", "comparator",
                               "expressionType", "subject", "operator", "clause")
                   if k not in f]
        if missing:
            bad(f"chart '{ch['slice_name']}': filter is missing {missing} — "
                f"the legacy path reads expressionType/subject/operator/clause "
                f"(500 KeyError 'expressionType' / dropped WHERE clause)")
        elif f["expressionType"] != "SIMPLE" or f["clause"] != "WHERE":
            bad(f"chart '{ch['slice_name']}': legacy filter shape is "
                f"{f.get('expressionType')}/{f.get('clause')!r}, not SIMPLE/WHERE")
        elif (f["subject"] != f["col"] or f["operator"] != f["op"]):
            bad(f"chart '{ch['slice_name']}': the two filter halves disagree "
                f"(col={f['col']!r} subject={f['subject']!r}, "
                f"op={f['op']!r} operator={f['operator']!r})")
        else:
            ok(f"chart '{ch['slice_name']}': dual-shape filter on {f['col']} "
               f"{f['op']}")

print()
print("== 2c. timeseries_limit_metric resolves to a metric label (t_cdaf248c) ==")
# explore_json answers 400 "Metric 'age_hours' does not exist" when the chart's
# timeseries_limit_metric is the bare column name and the metric's label is
# something else ("Age (hours)"). Assert the sort metric is one the chart's own
# `metrics` list defines (matched the way utils.get_metric_name does it).
for ch in seed.build_charts(OBS):
    tlm = ch["params"].get("timeseries_limit_metric")
    if tlm is None:
        continue
    labels = [metric_label(m) for m in ch["params"].get("metrics", [])]
    tl = metric_label(tlm)
    if isinstance(tlm, str) and tl not in labels:
        bad(f"chart '{ch['slice_name']}': timeseries_limit_metric is the bare "
            f"string {tlm!r}, which is not a metric label here ({labels}) — "
            f"explore_json 400 'Metric {tlm!r} does not exist'")
    elif tl not in labels:
        bad(f"chart '{ch['slice_name']}': timeseries_limit_metric label "
            f"{tl!r} is not in the chart metrics {labels}")
    else:
        ok(f"chart '{ch['slice_name']}': timeseries_limit_metric resolves to "
           f"metric label {tl!r}")

print()
print("== 3. table-name groups also carry source_name ==")
# `orders` is raw_online AND raw_fulfillment; `products` is raw_pos AND raw_inv.
for ch in seed.build_charts(OBS):
    groupby = ch["params"].get("groupby") or []
    if "table_name" in groupby and "source_name" not in groupby:
        bad(f"chart '{ch['slice_name']}' groups by table_name alone "
            f"— merges same-named tables across schemas")
    else:
        ok(f"chart '{ch['slice_name']}': groupby={groupby}")

print()
print("== 3b. panels can tell ABSENT from EMPTY (t_3104b5bb) ==")
# A source absent from the slot and a source that exists but has never loaded
# report the SAME columns in the mart: is_error = true, max_loaded_at NULL,
# has_loaded_data = false. Only `relation_available` separates them.
#
# Why this must be asserted here rather than left to a visual check: the two
# cases need OPPOSITE responses. Absent means redeploy the verisim image
# (t_7e0a5412); present-but-empty means the ingest broke. An operator reading
# "is_error, no data" has to open the table again to learn which, and on a
# lagging slot the absent ones can outnumber the real failures — so if the
# headline panel drops the flag, the most urgent fact on the dashboard is the
# one thing it cannot show.
by_name = {ch["slice_name"]: ch for ch in seed.build_charts(OBS)}

# The headline table must carry the flag on every row it shows.
health_now = (by_name.get("Source Health Now") or {}).get("params", {}).get("groupby") or []
if "relation_available" in health_now:
    ok(f"'Source Health Now' shows relation_available: {health_now}")
else:
    bad("'Source Health Now' does not show relation_available — an operator "
        "cannot distinguish a source that is absent from this slot (redeploy "
        "the image) from one that is present but empty (broken ingest); both "
        "render as is_error with a NULL max_loaded_at")

# The "is anything broken" pie must not let absent sources swamp stale ones.
mix = (by_name.get("Freshness Status Mix") or {}).get("params", {}).get("groupby") or []
if "relation_available" in mix:
    ok(f"'Freshness Status Mix' splits by relation_available: {mix}")
else:
    bad("'Freshness Status Mix' groups by is_error alone, so sources absent "
        "from this slot are counted as broken alongside genuinely stale ones — "
        "and on a lagging slot they dominate the count")

print()
print("== 4. pie charts carry the singular metric in the BUILT payload ==")
# Asserted on the built payload, not the definition, because
# `_superset_chart_params.normalise_metric_params` is what converts the plural
# `metrics` a definition is written with into the singular `metric` the pie
# actually needs — the live chart's stored params confirm the conversion happens
# ("metric": {...}, no "metrics" key). Checking the definition would fail every
# correctly-written pie in the repo; checking the payload is the real assertion,
# and it is the layer that renders.
try:
    from _superset_chart_params import normalise_metric_params  # type: ignore
except ImportError:
    import os
    sys.path.insert(0, os.path.join(ROOT, "superset"))
    from _superset_chart_params import normalise_metric_params  # type: ignore

for ch in seed.build_charts(OBS):
    if ch["viz_type"] in ("pie", "big_number", "big_number_total"):
        p = dict(ch["params"])
        normalise_metric_params(ch["viz_type"], p, ch["slice_name"])
        if "metric" in p:
            ok(f"'{ch['slice_name']}' ({ch['viz_type']}) builds a singular metric")
        else:
            bad(f"'{ch['slice_name']}' ({ch['viz_type']}) builds no singular metric "
                f"— renders 'Unexpected error' forever (params keys: "
                f"{sorted(p)})")
    else:
        ok(f"'{ch['slice_name']}' ({ch['viz_type']}) not in the singular family")

print()
print("== 5. no observations -> no filter, rather than a filter on nothing ==")
for ch in seed.build_charts(None):
    filters = ch["params"].get("adhoc_filters") or []
    if filters:
        bad(f"'{ch['slice_name']}' filters on {json.dumps(filters)} but the mart "
            f"has no observations")
    else:
        ok(f"'{ch['slice_name']}' unfiltered")

print()
print("== 6. a new observation moves the 'now' panels ==")
a = json.dumps(seed.build_charts(OBS), sort_keys=True)
b = json.dumps(seed.build_charts("2026-10-05 00:00:00.000000"), sort_keys=True)
if a != b:
    ok("a different observed_at produces different filters")
else:
    bad("the observed_at value does not reach the chart definitions")

print()
print("== 7. the trend panel keeps the whole history ==")
for ch in seed.build_charts(OBS):
    if ch["slice_name"] == "Source Age Over Time":
        if ch["params"].get("adhoc_filters"):
            bad("the trend panel is filtered to one observation — it cannot "
                "show a trend")
        else:
            ok("Source Age Over Time is unfiltered (shows every observation)")
    if ch["slice_name"] == "Freshness History":
        if ch["params"].get("adhoc_filters"):
            bad("Freshness History is filtered — it cannot show history")
        else:
            ok("Freshness History is unfiltered")

print()
print("== 8. the seed is wired into provisioning ==")
compose = open(os.path.join(ROOT, "superset", "compose.yaml")).read()
if "create_pipeline_health_dashboard.py" in compose:
    ok("superset-setup runs the seed")
else:
    bad("superset-setup does not run the Pipeline Health seed")
initsh = open(os.path.join(ROOT, "init.sh")).read()
for f in ("create_pipeline_health_dashboard.py", "_superset_freshness_clock.py"):
    if f in initsh:
        ok(f"init.sh copies {f} into $CONF")
    else:
        bad(f"init.sh does not copy {f} — the container would not see it")

print()
print(f"test_pipeline_health_seed.py: {PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)