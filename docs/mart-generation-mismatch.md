# A mart that was never rebuilt is invisible to every check we had (t_51d9bdb0)

## Verdict

Two of this card's three questions are answered by a change; the third is
answered by an argument, and the argument is the interesting part.

1. ~~Rebuild the five stale marts~~ — already done by another card before this
   one was picked up. Re-verified current on CT107.
2. **Done:** `tests/assert_mart_catalogue_is_not_stale.sql` asserts zero orphans
   per mart against the staging relation that drives it. Proven RED on a
   deliberate reproduction (12 breach rows, all six marts) and GREEN after the
   rebuild, plus GREEN read-only on the live EDW.
3. **The raw layer's freshness must NOT be what triggers this.** It cannot be,
   and the recorded history proves it — see §3. What catches it is a *build*
   check, and it already exists now; this card adds the mart layer to it.

All figures measured 2026-10-04. Slot figures read-only on CT107 (`.7`); the
RED/GREEN cycle was reproduced on a throwaway local PostgreSQL 18.6 + dbt
1.11.15, so no slot's data was mutated to produce them.

---

## 1. The defect, and why row counts could not see it

`raw_pos.products` was truncated and reloaded by `t_2f682d25`, which rebuilt
**staging**. The **marts** were never rebuilt, so five of the six product marts
carried the previous generation's catalogue:

```
mart_inventory_summary         ids=495  ids_in_current_catalogue=0   => STALE
mart_inventory_turnover        ids=495  ids_in_current_catalogue=0   => STALE
mart_product_performance       ids=495  ids_in_current_catalogue=0   => STALE
mart_product_price_elasticity  ids=495  ids_in_current_catalogue=0   => STALE
mart_promotion_effectiveness   ids=495  ids_in_current_catalogue=495 => current
mart_shrink_analysis           ids=225  ids_in_current_catalogue=0   => STALE
```

The load-bearing detail is that a stale mart and a correct mart have the *same
row count*. `mart_product_performance` held 64,362 rows with a sane per-product
spread; it was the same build, one generation old.

**Measured on the isolated reproduction, on 100%-orphaned data:**

```
total results: {'pass': 376, 'error': 13, 'fail': 1}
failures NOT caused by two models that never build: 1
  [FAIL] assert_mart_catalogue_is_not_stale  failures=12

row-count band tests: 41, statuses: {'pass': 41}

mart                             band status (count, failing rows)
mart_product_performance         pass(0 rows)
mart_inventory_summary           pass(0 rows)
mart_inventory_turnover          pass(0 rows)
mart_product_price_elasticity    pass(0 rows)
mart_promotion_effectiveness     pass(0 rows)
mart_shrink_analysis             pass(0 rows)
```

All 41 row-count bands passed on data where every product id in every mart was
orphaned. Widening a band would not have helped: there is no band width that
distinguishes "correct" from "one generation old". This is the same argument
`assert_intermediate_layer_is_not_stale.sql` makes one layer up, and the new
test is its sibling, not a replacement.

---

## 2. The one design decision that actually mattered: which relation is the driver

The test compares each mart's product ids against the staging relation that
**drives** that mart. Getting the driver right was the whole job, and the first
version got one of six wrong in a way that made the test quietly useless.

The natural driver for `mart_product_price_elasticity` is
`int_price_elasticity_panel` — the relation it actually reads. That driver is
**blind to this defect**, because in this incident the intermediate layer was
stale too (`assert_intermediate_layer_is_not_stale.sql` measured 384,440 of
384,440 orphans one layer up). A mart and its intermediate driver were stale
*together* and therefore agreed perfectly:

```
orphans vs int_price_elasticity_panel  =     0    <- test says fine
orphans vs stg_pos_products            =   140    <- the defect
```

So on the deliberate reproduction the mart was simply **absent from the RED
run**: 5 marts and 10 breach rows, not 6 and 12. A test that goes quiet when the
defect it exists for is present is worse than no test, because it gets trusted.

Its driver is `stg_pos_products` instead. Staging is a view over the raw table
and is rebuilt with it, so it is the layer that still disagrees — which makes
the check *cumulative down the stack* rather than pairwise. With that change the
same reproduction reports all six marts and 12 breach rows.

This is safe for this mart specifically because of its own SQL: it joins the
panel's rows to `stg_pos_products`, and the panel is built from
`stg_pos_transaction_items`, whose ids all resolve to the catalogue (verified: 0
orphans).

**There is one product key space, not two.** `raw_pos.products` and
`raw_inv.products` both hold 495 ids and all 495 overlap, and every
product-bearing staging feed resolves to `stg_pos_products` with 0 orphans:

```
stg_inv_stock_levels        1485 rows   0 orphans
stg_inv_shrinkage_events   11961 rows   0 orphans
stg_inv_receipt_items      25567 rows   0 orphans
stg_pos_transaction_items 422963 rows   0 orphans
stg_inv_sku_demand_daily   45100 rows   0 orphans
stg_inv_stockout_events   109808 rows   0 orphans
```

That is why anchoring on the staging catalogue is a valid check for a
sales-driven mart, and it is also why "does this id resolve to a product" is the
wrong question for the inventory-driven ones: `mart_shrink_analysis` is driven by
225 shrinkage-event products, not 495, and asserting it against the catalogue
would assert a number unrelated to the model. The per-mart driver table is in the
test's header.

### The uncovered direction is checked, but not pinned to zero

The test also checks the reverse — a driver product with no mart row. It is
asserted *equal to the driver's own count*, not at zero, because the two differ
legitimately: `mart_product_performance` INNER-joins `stg_pos_transactions`, so
items with no parent transaction are correctly absent (27 of 422,963 on the
live slot). Pinning the reverse check to a raw staging count would bake that
ingest gap in as correct and stop noticing a real one.

---

## 3. Why source freshness cannot be the trigger (item 3, answered)

The card asked whether the raw layer's freshness should be what triggers this.
It cannot, and the EDW's own history is the proof. On CT107, while the marts
were stale:

```
source_table    | status | n  | first_at                  | last_at
----------------+--------+----+---------------------------+---------------------------
products        | pass   | 14 | 2026-10-04 00:36:49-04    | 2026-10-04 08:02:18-04
transaction_items| pass  |  7 | 2026-10-04 00:36:49-04    | 2026-10-04 08:02:18-04
price_history   | pass   |  7 | 2026-10-04 00:36:49-04    | 2026-10-04 08:02:18-04
```

(`ops.source_freshness_history`, all 7 recorded runs, 0 non-passing.)

**The source was healthy.** That is the entire difficulty. A mart generation is
not behind by time; it is behind by *lineage*. `warn_after: 24h` measures the
age of `_sdc_extracted_at` and a freshly reloaded table is maximally fresh, so
freshness is not merely blind to this — it is at its most reassuring exactly
when the defect is worst. No threshold on any clock can distinguish "rebuilt"
from "not rebuilt"; only the ids can.

Nor can the intermediate-layer test, which was already there and already green
once the marts were rebuilt. It answers a different question at a different
layer.

So the trigger has to be the **build**, and it already is: `dbt_test_marts` runs
`dbt test --select marts tag:post_marts`, and this test carries that tag. The
defect was invisible because the mart layer had no member of that family, not
because the gating mechanism was wrong. Adding the check is the whole fix; no
new DAG, no new schedule, no new alerting path.

Worth stating plainly, because it is the uncomfortable part: a staleness check
can only fire if someone **runs** the build. On CT107 the marts sat stale
through 5 `grocery_dbt` runs that all `failed` (Airflow `dag_run`, 2026-10-03
02:01 → 2026-10-04 04:01) — and in the last of them `run_marts` hit its
30-minute `execution_timeout` at 02:41:45 → 03:11:46 with state `failed`, so
`dbt_test_marts` was `upstream_failed` and never ran. A red test that never
executes protects nothing. The detection is real; the residual gap is that a
timed-out mart build is not a state anything currently alerts on as "marts may
be unverified", and that is worth a follow-up card rather than a fix here.

---

## 4. Reproducing the RED, and a mistake worth recording

The RED state was produced deliberately on a throwaway local PostgreSQL 18.6
(port 54329) with dbt 1.11.15 — the slot's version — rather than by damaging a
shared slot. Sequence: load the generated raw fixture → build staging,
intermediate, snapshots, marts (GREEN, all six marts current) → reload every
product-bearing raw table with a new generation of ids → rebuild **staging
only** → the marts are now one generation behind.

The first attempt at that reproduction reloaded **only** `raw_pos.products`, and
the new test correctly stayed **green** on it. That was not a false negative; the
reproduction was wrong. With only the catalogue reloaded, every fact feed still
carried the old ids, so staging was internally consistent, the marts still
matched their own drivers, and there was no staleness to detect — only a broken
foreign key, which the staging contract already covers. A faithful reproduction
has to reload every product-bearing raw table, which is what a purge-and-reload
does and what `t_2f682d25` did.

Recording it because the instinct on seeing a green test where red was expected
is to blame the test, and here the test was right twice: once against the
half-reproduction, and once against its own first choice of driver.

---

## 5. Verification

| check | result |
|---|---|
| GREEN on a correct isolated build | PASS, 0 rows |
| RED on the deliberate reproduction | **FAIL, 12 rows — all 6 marts, both directions** |
| Row-count bands on that same stale state | 41/41 **pass**, 0 failing rows each |
| GREEN after rebuilding the marts | PASS, 0 rows |
| GREEN read-only on CT107's live EDW (495 products) | 0 rows, `ssh rc=0` |
| Green on a correct build, second independent run | PASS |

CT106 (`.6`) was not usable as a second slot: it currently holds 6 of 47 mart
tables and no `mart_product_performance`, i.e. it is mid-refresh, so a green
there would have been meaningless. Noted rather than claimed.

Reproduce with the harness described in §4; the committed artefacts are the
test and this document. The isolation setup (Postgres via mise, dbt pinned to
1.11, the raw fixture with two columns patched) lives under the card's scratch
directory and is deliberately **not** committed — see §6.

---

## 6. Two pre-existing defects found on the way, not fixed here

Both were found while building the isolated harness and both are real. Neither
is fixed by this card, and neither is in scope for it.

**a. `ci/raw_columns.py` is stale against the live EDW.** Two staging views
cannot build against the generated fixture because the column snapshot is
missing columns the live EDW has (verified on CT107):

```
raw_pos.combo_deals.is_active    -- read by stg_pos_combo_deals
raw_pos.price_history.product_id  -- read by stg_pos_price_history
```

The snapshot is stale; the staging models are right. This makes
`ci/dbt-build-ci.sh` unable to build the project as committed. The harness
patched the generated fixture rather than the repo snapshot, because "fix the
generator" is its own change with its own verification and it deserves its own
card.

**b. `mart_lost_sales_safety_stock` reads two columns that do not exist.** FIXED
(t_942182e2, commit 2cbc4de). The `products` CTE selected `name` and
`current_price` from `{{ ref('stg_pos_products') }}`, but that view renames both:
`s.name as product_name` and `s.current_price::numeric as unit_price`
(`stg_pos_products.sql:15,24`). Against any correctly built database the CTE is
`column "name" does not exist`; the fix is `product_name` / `unit_price`. Note
`unit_cost` in that same CTE was always correct — it is the one column the view
passes through under its own name.

Two details of the original diagnosis, both corrected by measurement:

  * **It was two columns, not one.** The original write-up named only `p.name`
    at line 131. `current_price` was wrong in the same select list, so a fix for
    `p.name` alone would still not have built.
  * **The "empty by construction" cover story was already false.** This section
    said the defect hid because the mart is 0 rows on CT107 with both inputs
    degrading to empty sets. Measured 2026-10-04 on CT107 after the slot was
    reseeded onto a post-`t_959cd040` image: `stg_inv_sku_demand_daily` 45,100
    rows, `stg_inv_stockout_events` 109,808 rows. The mart's own header
    ("EMPTY ON A SLOT THAT PREDATES t_959cd040") describes a state the slot has
    left. A dependency that empties is still a real hazard — it just was not the
    reason this survived two days.

The 0-row mart table that made the defect look harmless was itself stale: it
carried 37 columns including `product_name` and `current_price`, a shape this
CTE cannot emit (a failing build creates nothing). It had been built from a
different revision, so its emptiness said nothing about this SQL.

Red/green on the live slot: the pre-fix revision fails at build with
`column "name" does not exist` (LINE 84); the fixed revision builds 45,100 rows
and passes all 13 of its declared tests. The marts selection went from 15
ERRORs attributable to this one absent table to zero.

**c. The doc counts this card invalidated.** Adding a test moves
`custom_tests` 40 → 41, which `test_manifest_vs_docs.py` correctly flags in four
places. `airflow/README.md` was updated here. The three `AGENTS.md` claims
(`AGENTS.md` one-liner, the dbt project's one-liner, the tests tree comment) are
**in protected agent-instruction files and were not written** — the approval
prompt timed out with no user present, and they were not retried or routed
around. A human needs to change `40 custom tests` → `41` in those three lines
or `test_manifest_vs_docs.py` stays red.
