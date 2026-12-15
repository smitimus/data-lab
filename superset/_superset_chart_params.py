#!/usr/bin/env python3
"""
Shared Superset helper: the two chart-param rules a seeded tile needs to render.

Import this in any seed script that builds a chart payload and call:

    normalise_metric_params(viz_type, params, slice_name)   # rule 1
    resolve_viz_type(viz_type, main_dttm_col, slice_name)   # rule 2

Rule 1 normalises `params` in place (exactly one non-null `metric`, plural
`metrics` dropped) for the viz families whose frontend plugin reads the singular
key. Rule 2 decides whether the requested viz can be seeded onto THIS dataset at
all (a time-series viz needs a temporal column). Both return what the caller
should use, so they can be called inline.

WHY THE RULES EXIST
-------------------
Each rule is a shape that produces a tile the API says it accepted and the
browser cannot draw. Both were measured on a live instance, not derived.

Rule 1. Charts whose frontend plugin reads the SINGULAR `params.metric` — pie,
big_number and big_number_total — send an `orderby` built from it. The Echarts
pie plugin, for instance, builds

    orderby: [[metric, false]]        (only when sort_by_metric is set)

so a chart whose params carry the plural `metrics` (and therefore have no
`metric` at all) sends `orderby: [[null, false]]`, which the
/api/v1/chart/data validator rejects with

    Request is incorrect:
    {'queries': {0: {'orderby': {0: {0: ['Field may not be null.']}}}}}

and the tile renders "Unexpected error" forever — even though the chart's stored
query_context is perfectly valid. That asymmetry is why every API and DB gate
stays green while the browser shows a broken tile (proved live on 2026-09-21:
t_1b933f2d, then the bundle copy in t_0f50c0ab).

The rule is not cosmetic, and it is not "one of the accepted shapes": a chart in
this family whose params survive without a singular `metric` can never render.

WHERE IT IS ENFORCED
--------------------
  * `superset/create_grocery_ops_dashboard.py` and
    `superset/create_support_ops_dashboard.py` — every chart each of them
    seeds/PUTs, by calling `normalise_metric_params()` from here.

This used to be enforced in two more places, both of which went with the
exported dashboard bundle (t_0f626849):
  * `superset/dashboards/normalise_chart_metrics.py`, the offline repair of that
    bundle, so a fresh import could not re-create the shape; and
  * `e2e-testing/test-install-dashboards.sh`, which asserted the shipped bundle.
The bundle is gone, so the seed writers above are the only enforcement points,
and `e2e-testing/test-superset-provisioning.sh` asserts structurally that a seed
script does not re-implement the rule inline. A further writer must import it
from here rather than copy it; that is the defect class the bundle used to
cause.

A chart in this family with no metric at all is a definition error, not a data
condition: normalising raises ValueError rather than shipping a tile that can
never render.

Rule 2. Superset's `bar` (echarts time-series bar) — and every other
time-series viz — requires a temporal column on the dataset. The browser draws a
dashboard tile through the LEGACY `/superset/explore_json/` endpoint, and that
endpoint answers **400 "Datetime column not provided as part of table
configuration"** for such a chart, while the modern `/api/v1/chart/data`
endpoint answers **200 with rows** for the very same saved chart. So the
chart-data gate passes, the seed prints its checkmark, and the tile renders
"Unexpected error" — measured on pr-1/140, 2026-12-13, slice 54 "Pick Accuracy
(Fill Rate %)" against `mart.mart_fulfillment_pick_accuracy` (grain: one row per
fulfillment, no date column; card t_13f7778b).

The consequence is that the viz type is a property of the DATASET, not only of
the tile: a time-series viz may only be seeded onto a dataset whose
`main_dttm_col` is set. The seed scripts already decide which granularity to
inject from `NON_TIME_VIZ`; `resolve_viz_type()` is the other half of that rule —
what to seed when the dataset cannot carry a temporal column at all.

WHERE RULE 2 IS ENFORCED
------------------------
  * `create_missing_dashboards.py`, `create_grocery_ops_dashboard.py`,
    `create_data_quality_dashboard.py`, `create_support_ops_dashboard.py` and
    `create_pipeline_health_dashboard.py` — all five `create_*.py` seed writers
    call `resolve_viz_type()` with the dataset's `main_dttm_col` before they
    build a payload, and take `NON_TIME_VIZ` from here instead of a local copy. (`superset/setup.py`, the
    remaining chart writer, passes an explicit `time_col` — `transaction_date` —
    into `params_line()` / `params_timeseries_bar()`, so its time-series specs
    are never dateless.)

`e2e-testing/test-superset-provisioning.sh` asserts that enumeration: it loops
over those five writer names, requires each to call `resolve_viz_type(`, and
fails if any `create_*.py` keeps a `NON_TIME_VIZ = {` copy of its own. A new
writer is therefore not covered until it is added to that loop — add it with the
call.

A chart definition that names a time-series viz on a dateless dataset is NOT
fatal: substituting a renderable viz keeps a dashboard complete, and the
substitution is printed with the tile name so the operator can fix the
definition. What must never happen is the silent version of this — a seeded
chart the API accepts and the browser cannot draw.
"""

SINGULAR_METRIC_VIZ = ("pie", "big_number", "big_number_total")

# Viz types that apply no granularity/rolling window, so they are valid on a
# dataset with no temporal column. Keep this list in ONE place: the seed scripts
# each used to carry their own copy of the same 30-odd names.
NON_TIME_VIZ = frozenset({
    "dist_bar", "pie", "big_number", "big_number_total", "table",
    "word_cloud", "treemap", "sunburst", "sankey", "chord", "world_map",
    "histogram", "box_plot", "heatmap", "rose", "funnel", "gauge",
    "graph_chart", "mapbox", "deck_scatter", "deck_sandwich", "deck_path",
    "deck_arc", "deck_grid", "deck_hex", "deck_geojson", "deck_polygon",
    "paired_ttest", "rooted_ttest", "filter_box",
})

# What a time-series viz is seeded as when its dataset has no temporal column.
# `pie` is the family this stack has proven renderable on every dataset: it
# reads the singular `metric` (rule 1) and applies no granularity. `dist_bar` is
# the closer shape semantically but its postprocessing rejects an AVG over a
# dateless group in this stack (superset-seed-doctor, failure mode 3), and the
# loyalty dashboard's dateless groupings were moved to `pie` for the same reason.
DATELESS_VIZ_FALLBACK = "pie"


def normalise_metric_params(viz_type, params, slice_name="?"):
    """
    Normalise `params` for the viz types that read the singular `metric`.

    Returns `params` (mutated in place). Chart families the rule does not cover
    are returned untouched: dist_bar / echarts_* / table / heatmap read the
    plural `metrics`, and rewriting them would break them.

    Raises ValueError when the chart family has no metric at all to hoist.
    """
    if viz_type not in SINGULAR_METRIC_VIZ:
        return params

    plural = params.get("metrics")
    singular = params.get("metric")
    if singular is None and plural is not None:
        if isinstance(plural, list) and len(plural) > 0:
            singular = plural[0]
        elif isinstance(plural, dict):
            singular = plural
    if singular is None:
        # A definition error in CHARTS, not a data condition: seeding this would
        # produce a tile that can never render.
        raise ValueError(
            f"{slice_name}: {viz_type} chart has no metric — give it "
            "params['metrics'] (or params['metric']) so it can render"
        )

    if plural is not None:
        if params.get("metric") is not None:
            # Already singular: the plural key is the only thing to drop.
            rebuilt = [(key, value) for key, value in params.items() if key != "metrics"]
        else:
            # Hoist in place: the singular key takes the POSITION the plural key
            # had. The seed's dict order is immaterial to Superset, but the
            # bundled yaml is reviewed as a diff, and this keeps that diff to one
            # key instead of a block moved to the end of `params`.
            rebuilt = []
            for key, value in params.items():
                if key == "metrics":
                    rebuilt.append(("metric", singular))
                elif key == "metric":
                    continue  # the null placeholder the hoist replaces
                else:
                    rebuilt.append((key, value))
        params.clear()
        params.update(rebuilt)
    return params


def resolve_viz_type(viz_type, main_dttm_col, slice_name="?"):
    """
    The viz type a time-series chart may actually be seeded as.

    Returns `viz_type` unchanged when it is a non-time-series viz, or when the
    dataset declares a temporal column. Returns `DATELESS_VIZ_FALLBACK` — with a
    line naming the tile on stdout — when a time-series viz is pointed at a
    dataset whose `main_dttm_col` is NULL, because that chart 400s on the legacy
    endpoint the browser uses and renders "Unexpected error" forever.

    `main_dttm_col` is the dataset's own temporal column (the detail endpoint's
    `main_dttm_col`), or the granularity the caller declared in the chart params.
    """
    if viz_type in NON_TIME_VIZ or main_dttm_col:
        return viz_type
    print(
        f"  ⚠ '{slice_name}': viz_type '{viz_type}' is a TIME-SERIES viz and its "
        f"dataset declares no temporal column (main_dttm_col is NULL) — the browser "
        f"loads a tile through the legacy /superset/explore_json/ endpoint, which "
        f"answers 400 for that chart while /api/v1/chart/data answers 200. Seeding "
        f"'{DATELESS_VIZ_FALLBACK}' instead; set a date column on the dataset or "
        f"declare a non-time-series viz for this tile."
    )
    return DATELESS_VIZ_FALLBACK

