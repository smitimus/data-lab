# `pos.products.name` is not a key — audit and verdict (t_0671339e)

**Verdict: option (1).** `pos.products.name` must NOT get a uniqueness
constraint. Two products sharing a name is a legitimate state of the source,
not a generator defect. The correct downstream rule — now enforced across the
whole model tree — is **never join, group, dedupe or filter on a product name**.
Key on `product_id`.

The consequence is that this card's second question ("or audit downstream
name-keyed consumers") is the part with real work in it, and the audit found
one live hole. It is written up at the bottom.

All figures measured read-only on CT107 (`.7`) and CT106 (`.6`) on
2026-10-04. Probes are reproducible from `git log` for this commit; every number
below is quoted with the query that produced it.

---

## 1. The collision is two genuinely different products

```
raw_pos.products: rows=495  distinct_names=494  dup_excess=1
```

| | `458cc056-…-7ae5facda596` | `ea152ded-…-b00b-a4e9db17bf9b` |
|---|---|---|
| sku | `MEA-GK1998` | `MEA-CI0902` |
| upc | `58624347547473` | `96384376910295` |
| unit_size | `6pk` | `2lb` |
| cost / price | `2.8342` / `4.12` | `9.0564` / `12.67` |
| reference_price | `3.93` | `13.25` |
| price_elasticity | `-0.454` | `-0.453` |
| is_local | `true` | `false` |

Different SKU, different UPC, different size, different price, different cost,
different elasticity, different locality flag. Their 30 `price_history` rows
partition cleanly **15 / 15** by `product_id`. These are two real products that
happen to share a display label — the textbook "two sizes of the same thing"
case the card posited.

## 2. `name` is a pure function of two low-cardinality attributes

This is the finding that settles the question. In `verisim`:

- `grocery/generator/models/pos.py:177` — `brand = fake.company().split()[0]`
- `grocery/generator/models/pos.py:178` — `name = f"{brand} {subcat}"[:190]`

Measured on the live catalogue:

```
rows_where_name_neq_brand_space_subcat = 0        (495 of 495 reconstruct exactly)
distinct brand+subcat buckets          = 494
distinct names                         = 494
```

So `name` carries **no identity information beyond `brand` + `subcategory`** —
both of which are attributes, not keys. The space is small (11 departments ×
9–16 subcategories) and brand is re-drawn per row from Faker.

Why only *one* collision when a uniform draw over 494 buckets would produce
~247:

```
expected collisions if uniform over buckets = 247.5
ACTUAL colliding names                      = 1
```

Because the pair `(brand, subcat)` is what gets sampled per row, not `name`.
Collisions require the *same brand* to land the *same subcategory* twice, which
is rare. A unique constraint on `name` would therefore reject one legitimate
row today and would reject a different, arbitrary row after every reseed —
`pos.products.name` cannot carry a uniqueness constraint while also being a
concatenation of two free attributes.

`generator/schema.sql:80` is right as written: `name VARCHAR(200) NOT NULL`,
with uniqueness only on `sku` (`:78`) and `upc` (`:79`).

## 3. What it costs a name-keyed consumer

`mart_promotion_effectiveness` is a clean place to measure the damage: at the
time of measurement it was the only product mart on the current generation
(see §6b for why that mattered, and for the fact that the other five have since
been rebuilt — the figures below are unchanged by that, and the merge is now
reproducible on `mart_product_performance` as well).

| grouping | rows for `Fisher, Ham` |
|---|---|
| by `product_id` | **2** |
| by `product_name` | **1** |

| grain | revenue | units | revenue rank |
|---|---|---|---|
| `458cc056` (6pk, local) | `3493.77` | 889 | 426 |
| `ea152ded` (2lb) | `11636.45` | 900 | 247 |
| merged as `Fisher, Ham` | `15130.22` | 1789 | **159** |

A name-keyed consumer sees one product worth $15,130.22 with an invisible
23.1% / 76.9% split, and it appears at rank 159 — a rank **no real product
holds**. Both true products are replaced by an entity that does not exist in the
catalogue. This is not cosmetic: revenue is attributed to the wrong SKU and one
product disappears from every top-N.

## 4. Audit of every surface a consumer can key on

| surface | name-keyed joins / groups | how it was measured |
|---|---|---|
| dbt model tree | **0** | `grep -rn "join products"` = 11 hits, all `on p.product_id` |
| compiled EDW views | **0** | `pg_get_viewdef` over all 41 views in `mart`/`intermediate`/`staging` |
| Superset charts | **0** | live metadata DB: 143 charts, 44 datasets, 13 dashboards; `slices.query_context` + `slices.params` scanned for name-keyed joins and `GROUP BY product_name` |
| staging | **0** | `stg_pos_products` carries the collision faithfully (495 ids / 494 names) — no dedupe, no rename |
| semantic layer | **5 models** | 5 `sm_*.yml` declare `product_name` as a `categorical` dimension |

On the live Superset metadata DB, the 18 charts sitting on product-level marts
group by `category`, `stock_aging_category`, `location_name`, `shrinkage_type`
and `ad_name` — and the one chart that drills to product grain groups by
`product_id` (chart 99, `Price Elasticity Explorer`). Across all 143 charts, the
only group-by that mentions "product" at all is `["product_id"]`. Those marts
do reach dashboards via `reporting/registry.yml`, so the semantic layer is the
only place the hazard is still armed.

Compiled-view check, stated precisely after one false positive was chased down:
a loose regex first reported 12 name-keyed joins; all 12 were `product_name`
*projections* in a SELECT list, and the single real name equality in the layer
is `stg_pos_products` joining `departments on d.dept_name = s.department` —
a department name, out of scope for this card. The defensible number is
`joins on product_name: 0`.

`stg_pos_price_history` is confirmed as a single-source projection
(`contains a JOIN = NO`), rows `7290`, `distinct price_history_id 7290`,
`null_product_id 0`.

## 5. THE HOLE: the semantic layer is name-keyed and cannot key on the id

This is the one place where the ambiguity is still live, and it is worth
stating precisely because it is an asymmetry, not just a hazard.

- **5** semantic models declare `product_name` as a grouping dimension:
  `sm_product_performance`, `sm_promotion_effectiveness`, `sm_inventory_summary`,
  `sm_inventory_turnover`, `sm_shrink_analysis`.
- **0** semantic models declare `product_id` as a dimension. `product_id`
  appears only as an `entities:` key (on 4 of the 5 — `sm_promotion_effectiveness`
  has a primary entity on `product_id` and no `product` foreign entity).

So MetricFlow offers the ambiguous label as a first-class group-by and does not
offer the true key as a dimension. Proven end to end on CT107 with MetricFlow
0.15.0, same metric, two grains:

```
mf query --metrics shrink_value --group-by shrink_analysis__product_name
  -> 21 name rows
mf query --metrics shrink_value --group-by product
  -> 22 entity rows
```

22 entities, 21 names: one product is invisible to a name-keyed consumer.

Verisim already reached the same conclusion upstream and wrote it down at
`base/api/main.py:1064` — "`pos.products.name` carries no uniqueness constraint
(only `sku`/`upc` do), so a consumer that joins the name back to an id re-points
a product's whole price history at whichever product holds that name after a
rename, and merges two products' histories outright if two names ever collide."
That collision has now actually happened, which makes the comment load-bearing
rather than hypothetical.

## 6. Two adjacent defects found while auditing (not fixed here)

**(a) Two phantom dimensions.** `sm_inventory_turnover.yml` declares
`product_name` and `category` as dimensions, but `mart_inventory_turnover`
projects neither:

```
select product_name from mart.mart_inventory_turnover limit 1
  -> ERROR: column "product_name" does not exist
```

`dbt parse` **passes** on CT106 (dbt 1.11.12) — a dimension pointing at a
column the model does not project is latent, and only fails when a query
resolves it. This is name-dimension rot of exactly the kind this card is about,
and it is the only such phantom: all 24 other declared dimensions across the 5
semantic models exist on their mart.

**(b) Stale marts — measured mid-audit, then REBUILT under me.** When first
measured, `mart_product_performance`, `mart_product_price_elasticity`,
`mart_inventory_summary`, `mart_inventory_turnover` and `mart_shrink_analysis`
all carried a *previous generation's* catalogue: **0** of their 495/495/495/495/225
product ids resolved to the current `raw_pos.products`, and only 2 of
`mart_product_performance`'s 495 names existed in the current catalogue (a
mart-only name was `Adams, Cereal`). Same class as
`assert_intermediate_layer_is_not_stale.sql` — `t_2f682d25` had truncated and
reloaded CT107's raw layer and the marts had not been rebuilt.

That is why §3 measures the collision on `mart_promotion_effectiveness`: it was
then the only one of the seven product marts that was current. Reporting on
`mart_product_performance` returned **0 rows** for `'Fisher, Ham'`, which reads
as "no collision" and was in fact "stale catalogue" — the exact trap that made
the right choice of mart non-obvious.

**By the final verification pass another card had rebuilt all five.** The same
query now returns `current_ids = 495` of 495 for every product mart, and
`mart_product_performance` has 39,009 rows where the stale build had 64,362.
The staleness finding was true when measured and is false now; recorded here
rather than deleted because the *class* of defect is still unfixed and the
section is the argument for it. Two things survive the rebuild:

- the rebuild did **not** dedupe — `raw_pos.products` still holds 495 rows and
  494 distinct names, and `mart_product_performance` still reports
  `distinct_product_id = 495` against `distinct_product_name = 494`;
- with the mart now current, the merge is demonstrable there too, independently
  of `mart_promotion_effectiveness`: grouping `Fisher, Ham` by `product_id`
  gives **2** rows (`3493.770` and `11636.450` net revenue, 889 and 900 units),
  by `product_name` gives **1**.

Whether a mart-layer staleness guard exists is still open —
`assert_intermediate_layer_is_not_stale.sql` covers the intermediate layer only,
and source freshness (`warn_after: 24h`) cannot see a mart that was never
rebuilt at all.

## 7. What this card deliberately does not do

Per the card's constraints, and restated because they were load-bearing:

- **No dedupe, rename, or proxy in `raw_pos`.** The source condition is
  represented faithfully: `stg_pos_products` is 495 rows with 494 distinct
  names, exactly as ingested. Fabricating a fifth column to hide the collision
  would move the defect somewhere less visible.
- **`stg_pos_price_history` was not re-opened.** It is correct as of `0ec73f2`
  and re-verified here.
- **No change to any mart or model.** The audit is read-only; the fixes that
  follow are separate cards, because each is a semantic-layer API change with
  its own verification.