# MetricFlow shared-grain wiring — measurement and decisions

**Card:** t_305d5b36 · **Slot:** CT107 (`192.168.3.7`) · **Measured against:**
the live EDW, `/tmp` stage `/tmp/dbtstage_t_305d5b36`, `dbt-metricflow 0.15.0`
/ `dbt-core 1.11.12`. The single-writer `/opt/airflow/dbt` was never written to.

## The defect

28 of 28 semantic models named their primary entity after themselves
(`daily_revenue`, `department_shrinkage`, …) instead of the grain they share.
MetricFlow matches entity *names* and cannot infer a shared grain, so the join
graph was empty: every query was confined to one semantic model. Confirmed on
the baseline stage — all four queries the card names were rejected:

```
mf query --metrics total_revenue    --group-by shrink_analysis__category  -> ERROR
mf query --metrics gross_revenue    --group-by daily_revenue__city        -> ERROR
mf query --metrics total_revenue    --group-by daily_revenue__location     -> ERROR
mf query --metrics total_units_sold --group-by department_shrinkage__dept  -> ERROR
```

Nothing warned: the layer parsed cleanly and 49 of 70 metrics are
single-model pass-throughs that worked anyway.

## STEP 1 — the grain, measured before it was named

A shared grain is only safe when the **owner side is unique on the join key**.
MetricFlow 0.15 says so in its own error text — *"fan-out join support is
pending"* — so a cross-model join compiles to a plain `LEFT JOIN`. If the
primary side is not unique, every measure is multiplied by the other side's
rows-per-key and **no error is raised**.

| expr | models | rows / distinct per model | verdict |
|---|---|---|---|
| `location_id` | 17 | `location_performance` **3 / 3**; others 132/3 … 64362/3 | **SAFE — `location_performance` owns it** |
| `fulfillment_id` | 2 | 4377/4377 and 4377/4377 | **SAFE — `fulfillment_operations` owns it** |
| `order_id` | 2 | 4377/4377 and 4377/4377 | **SAFE — `order_fulfillment_funnel` owns it** |
| `employee_id` | 4 | 3824/120, 2136/99, 4582/120, 4415/120 | deferred — no unique side |
| `warehouse_location_id` | 5 | exactly **1** distinct value everywhere | deferred — degenerate grain |
| `department_id` | 2 | 1452/11 on both sides (132 per dept) | deferred — no unique side |
| `product_id` | 4 | 1485/495, 1485/495, 64362/495, 31298/225 | deferred — no unique side |

**`mart_location_performance` is the only location-keyed mart that is unique on
`location_id`** (3 rows, 3 locations). That is why it owns the grain and not
one of the other sixteen.

### The inflation counterfactual

Had the owner not been unique, the join would have silently inflated every
measure. Joining `mart_daily_revenue` to `mart_inventory_turnover` (495
rows/location, not unique) in the exact shape MetricFlow emits:

```
rows before join      132
rows after join     65340      ->  495x inflation, no error
```

The owner that *was* chosen changes nothing:

```
joined grand total    210418615.25
unjoined grand total  210418615.25
rows after join       132   (unchanged)
```

## STEP 2 — the wiring, and three corrections to the card's shape

The card prescribed asymmetric primary↔foreign with the self-named entity
demoted to `foreign` on the join side. Two of its four documented rejections
hold; one of its prescriptions does not parse, and one silently breaks the
owner's own dimensions. Both found by measurement, not by reading.

**1. The joiner cannot have its primary demoted.** Parse rc=2:

```
The semantic model daily_revenue contains dimensions, but it does not define a
primary entity. Either add an entity with type PRIMARY or set a value for the
primary_entity key.
```

So the sixteen joiners **keep** their self-named primary and **add** the
foreign edge. The asymmetry that matters is foreign → primary, which holds.

**2. An owner that demotes its own primary loses its own dimensions.** A model's
dimensions are addressed through its **primary** entity, so renaming that entity
renames the prefix. With `fulfillment_operations` demoted to foreign:

```
mf query --metrics avg_fulfillment_cycle_time --group-by fulfillment_operations__fulfillment_status
  -> ERROR (does not match any of the available group-by-items)
mf query --metrics avg_fulfillment_cycle_time --group-by fulfillment__fulfillment_status
  -> Success
```

This is inherent to "one primary entity per semantic model" — the owner must
name the grain, and naming the grain renames its own address space. The join is
worth more than the prefix. **Any query using the old `fulfillment_operations__*`
or `location_performance__*` spelling must be rewritten to `fulfillment__*` /
`location__*`.**

**3. Ten `location` entities were dead.** Ten models declared
`location: foreign` with **no `expr`**. An entity without `expr` resolves to a
column of the *same name* — and no mart has a column called `location`:

```
0 of 10 marts have a bare `location` column; all 10 have `location_id`
```

They parsed fine and were never traversed, so nothing ever reported them. The
`expr: location_id` was added to make the existing intent resolvable.

## What now resolves

Real cross-model joins, with the compiled SQL proving they are joins and not
single scans. `total_revenue` is defined on `mart_daily_revenue`; `city` comes
from `mart_location_performance`:

```sql
SELECT location_performance_src_10000.city AS location__city
     , SUM(daily_revenue_src_10000.total_revenue) AS total_revenue
FROM "grocery"."mart"."mart_daily_revenue" daily_revenue_src_10000
LEFT OUTER JOIN "grocery"."mart"."mart_location_performance" location_performance_src_10000
  ON daily_revenue_src_10000.location_id = location_performance_src_10000.location_id
GROUP BY location_performance_src_10000.city
```

```
South Davidfort   7.01928e+07
North Yeseniaville 7.00923e+07
East Jamesside    7.01335e+07
```

Two-grain join across three models, on the measured alias column:

```sql
SELECT order_fulfillment_funnel_src_10000.order_status AS order__order_status
     , AVG(fulfillment_operations_src_10000.hours_to_fulfill)
FROM "grocery"."mart"."mart_fulfillment_operations" fulfillment_operations_src_10000
LEFT OUTER JOIN "grocery"."mart"."mart_order_fulfillment_funnel" order_fulfillment_funnel_src_10000
  ON fulfillment_operations_src_10000.store_order_id = order_fulfillment_funnel_src_10000.order_id
GROUP BY order_fulfillment_funnel_src_10000.order_status
```

`store_order_id` and `order_id` are the same domain — 4377 distinct on both
sides, 4377 intersection — so this join is 1:1 and cannot fan out. Measured,
recorded in `ALIASES` in the guard.

Cumulative metrics work over a joined grain, and MetricFlow requires a time
grain alongside it (its own rule, not a defect of this change):

```
mf query --metrics ytd_revenue --group-by location__city
  -> "cumulative metric ... group-by items do not include 'metric_time'"
mf query --metrics ytd_revenue --group-by location__city --group-by metric_time__month
  -> Success
```

Regressions checked and unchanged: `daily_revenue__transaction_date__month`,
`daily_revenue__city`, and all **70** metrics still resolve.

## The architectural decision the card asked to be recorded

**One owner per shared grain, and the owner must be the unique model.**
`location` → `location_performance`; `fulfillment` → `fulfillment_operations`;
`order` → `order_fulfillment_funnel`. Where two models are both unique
(`fulfillment_id`, `order_id`), the owner is the one whose grain is the
business key, not the downstream view. Recorded in `sm_*.yml` headers and in
`OWNERS` in the guard, with the row/distinct counts that justify each.

## STEP 3 — the guard

`airflow/dags/tests/test_semantic_grain.py`. Needs no warehouse for its main
assertions (it reads YAML), so it runs in CI and pre-commit; `--verify-uniqueness`
re-measures the owners against the built marts and is the check that catches a
mart rebuilt at a different grain.

- Fixed tree: **97 passed, 0 failed**, and `--verify-uniqueness` → **3 passed**
  (`location` 3/3, `fulfillment` 4377/4377, `order` 4377/4377).
- **Pre-fix tree: rc=1, 6 failed.** The pre-fix `models/semantics/` was restored
  from `origin/main` and the guard run against it, so the guard demonstrably
  catches the shape that shipped:

```
FAIL grain 'location' is primary on its owner location_performance
     OWNERS says 'location' on location_id, the model says ('location_performance', 'location_id')
FAIL grain 'location' is foreign on all 16 other model(s) keyed on it
     no join edge from ['daily_attendance_stats', 'daily_revenue', ... ]
```

One correction to the card's framing: the guard is **not** "no self-named
primary". A self-named primary is required — sixteen models must keep one, since
only the owner may hold the grain as primary. The defect was that no model
declared the grain they shared; the guard asserts that declaration exists.

## Not done, and why

- **`dept`, `product`, `store`, `warehouse` are not wired.** Measured above: no
  unique side, so wiring them would inflate every measure with no error raised
  — strictly worse than a query that fails. Each is recorded in `DEFERRED` with
  its counts so the decision is a measurement, not an omission. `product` was
  the card's highest-risk candidate and the measurement confirms it: the four
  models sit at location×product vs location×day grains.
- **`warehouse` is degenerate on this slot**: exactly one distinct
  `warehouse_location_id` in all five models. It cannot distinguish anything
  here even as a dimension, which is a slot-data observation worth raising
  separately.
- **13 semantic models carry no metric at all** (`location_performance` and
  `fulfillment_pick_accuracy` among them), so a grain owned by one of them is
  correct but unreachable until a metric is defined on it. Measured, not
  assumed; this is a metrics-coverage gap, not a wiring defect.
- **No Superset consumer.** STEP 4 of the card asks for one. The compiled-SQL
  → `semantic` schema → dataset path is sound, and `mf query --explain` emits
  exactly the Postgres it needs, but binding a dataset and proving it from the
  UI was not attempted here and is not claimed.