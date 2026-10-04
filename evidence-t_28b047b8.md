# t_28b047b8 — evidence bundle

Measured 2026-10-04. Slot CT106 (192.168.3.6), verisim `origin/main` = `cfa028a`,
data-lab `origin/main` at `6d25ca4` (pre-change). All raw output below is real
tool output, not reconstruction.

---

## 1. The card's premise is half wrong — blocker (b) is already fixed

**Claim under test** (t_b17da778 cross-agent comment on this card):
> "There is no writer for `inv.stockout_events` / `inv.sku_demand_daily` in the
> generator's tick loop, so they will be created empty and keep serving `total=0`
> indefinitely. Nothing in t_b17da778 adds a writer."

### 1a. The writers are on `origin/main`, in both tick paths

```
$ git grep -n "sku_demand_daily" origin/main -- grocery/generator/main.py
origin/main:grocery/generator/main.py:104:    # inv.sku_demand_daily, inv.stockout_events, pos.customers and
origin/main:grocery/generator/main.py:655:    # inv.stock_levels, and accumulates inv.sku_demand_daily. Without it,

$ git show origin/main:grocery/generator/main.py | grep -n "inventory.flush_sales("
659:    stock_allowance = inventory.StockAllowance.from_lines(conn, [
697:    stockouts = inventory.flush_sales(
921:            inventory.flush_sales(
```

Line 655, in the generator's own words:

> "Built before either channel runs, and flushed once both are done — that single
> flush is what writes inv.stockout_events (the lost sales), decrements
> inv.stock_levels, and accumulates inv.sku_demand_daily."

`models/inventory.py:275` — `flush_sales` writes both:

```python
def flush_sales(conn, allowance, sim_dt, scenario_tag=None, fulfilled_parents=None) -> int:
    """
    Persist a tick's resolved sales: decrement the shelf, write
    `inv.stockout_events` for every short line, and accumulate the
    requested/fulfilled split into `inv.sku_demand_daily`.
    """
```

```sql
INSERT INTO inv.sku_demand_daily
    (location_id, product_id, demand_date, requested_units, ...)
VALUES %s
ON CONFLICT (location_id, product_id, demand_date) DO UPDATE SET
    requested_units = inv.sku_demand_daily.requested_units + EXCLUDED.requested_units,
    ...
```

Both tables declared at `origin/main:grocery/generator/schema.sql:682,741`.

### 1b. And they serve rows on the live slot

```
$ docker exec airflow-worker python /root/probe_t28/invprobe_check.py
/grocery/inventory/sku-demand-daily	 status=200	total=832	rows=1
/grocery/inventory/stockout-events	 status=200	total=105	rows=1
```

### 1c. So the sensor no longer names them at all

```
$ docker exec airflow-worker python /opt/airflow/dags/verisim_readiness.py
[readiness] NOT READY — waiting for 6 of 41 source relation(s) this DAG ingests
that the source does not serve: inv.dsd_deliveries, inv.dsd_delivery_items,
inv.short_ship_events, inv.supplier_credit_memos, inv.supplier_delivery_schedules
(+1 more) → HTTP 404
```

`6 of 41`, all six 404s. The card said `6 of 40` 404 **plus** `2` zero-row.
The two zero-row relations are gone.

---

## 2. The six 404s are an unmerged Verisim branch, not a data-lab modelling error

The parent t_6543a6fe concluded these were "unrelated procurement tables in
data-lab's own dbt project, not verisim source relations". That was derived from
a regex over the DAG. Against verisim's actual refs:

```
$ git for-each-ref --format='%(refname)' --contains 22e2307
refs/remotes/origin/wt/t_57b1a1ab-rebased

$ git merge-base --is-ancestor 22e2307 origin/main ; echo $?
1                                  # not an ancestor of main

$ git rev-list --left-right --count origin/main...origin/wt/t_57b1a1ab-rebased
8	7

$ git log --oneline -1 origin/wt/t_57b1a1ab-rebased
7a2130d fix: resolve the rebase onto origin/main, and three real defects it exposed
```

All 8 commits of t_57b1a1ab, on one ref and nothing else:

```
4cfce60 feat(schema): first-class vendors, short-ships and credit memos
2c1f4f1 feat(generator): the vendor model — seed, lead-time variance, credits, DSD
b11f096 feat(generator): wire the vendor layer into both tick paths
22e2307 feat(api): expose the vendor layer, and degrade cleanly without it
5c5c6c7 test(generator): the vendor laws, the DDL and the shipped config
e3dd1cb feat(generator): 25 new cross-schema integrity assertions
347d63c docs: the vendor relationships and what the new assertions prove
7a2130d fix: resolve the rebase onto origin/main, and three real defects it exposed
```

The six routes, already written, on that branch:

```
$ git show origin/wt/t_57b1a1ab-rebased:base/api/main.py | grep -n "inventory/"
1627:@app.get("/{industry}/inventory/stockout-events", tags=["Inventory"])
1688:@app.get("/{industry}/inventory/suppliers", tags=["Inventory"])
1824:@app.get("/{industry}/inventory/short-ship-events", tags=["Inventory"])
1900:@app.get("/{industry}/inventory/supplier-credit-memos", tags=["Inventory"])
1968:@app.get("/{industry}/inventory/dsd-deliveries", tags=["Inventory"])
2023:@app.get("/{industry}/inventory/dsd-delivery-items", tags=["Inventory"])
2089:@app.get("/{industry}/inventory/supplier-delivery-schedules", tags=["Inventory"])
2138:@app.get("/{industry}/inventory/sku-demand-daily", tags=["Inventory"])

$ git show origin/main:base/api/main.py | grep -c "inventory/suppliers\|inventory/dsd-deliveries\|..."
0                                  # none of the six exist on main
```

And data-lab merged its half first, and says so in its own source:

```
$ git log --oneline --all | grep 3491efd
3491efd feat(data-lab): the vendor layer — 6 inv tables, supplier_id FKs, mart_vendor_performance

$ sed -n '886p' airflow/dags/grocery_ingest_api.py
    # ── Vendor tables (verisim t_57b1a1ab) ───────────────────────────────────
```

---

## 3. The merge is one conflict, and it is lossless

Resolved `origin/wt/t_57b1a1ab-rebased` + `origin/main` in `/tmp/vmerge-t28`.
One conflict, one file, one block — additive imports on both sides:

```
<<<<<<< HEAD
from models import shrinkage, promotions, scheduling, returns, online
from models import weather, customers, suppliers
=======
from models import shrinkage, promotions, scheduling, returns, online, weather, customers
import schema_reconcile as reconcile
>>>>>>> origin/main
```

Resolved to:

```python
from models import shrinkage, promotions, scheduling, returns, online, weather, customers
from models import suppliers
import schema_reconcile as reconcile
```

Post-merge verification of the resolved tree (`verify_merge_t28.py`):

```
[1] git conflict markers: 0
[2] python files that fail to compile: 0
[3] flush_sales call sites in main.py: 2
    schema_reconcile imported: True
    reconcile.run_reconcile called: True
[4] models/suppliers.py present: True
    suppliers imported in main.py: True
[5] schema.sql declares inv.suppliers: True
[5] schema.sql declares inv.supplier_delivery_schedules: True
[5] schema.sql declares inv.short_ship_events: True
[5] schema.sql declares inv.supplier_credit_memos: True
[5] schema.sql declares inv.dsd_deliveries: True
[5] schema.sql declares inv.dsd_delivery_items: True
[5] schema.sql declares inv.sku_demand_daily: True
[5] schema.sql declares inv.stockout_events: True
[6] api route inventory/suppliers: True
[6] api route inventory/supplier-delivery-schedules: True
[6] api route inventory/short-ship-events: True
[6] api route inventory/supplier-credit-memos: True
[6] api route inventory/dsd-deliveries: True
[6] api route inventory/dsd-delivery-items: True
RESULT: CLEAN
```

Two `flush_sales` call sites retained — `main`'s stockout/demand writer is not
lost by the merge. That was the one thing a botched import resolution could have
silently cost.

---

## 4. The shipped guard: a relation can be in every `schema.sql` and still 404

`check_source_contract.py` compared `SOURCE_RELATIONS` against `schema.sql`. That
proves a relation **exists**. It cannot prove a relation is **servable** — and
the six were in every `schema.sql` while answering 404. So the existing check
passed them, which is why the failure reached production as a stalled sensor.

`--api <base/api/main.py>` ast-parses every `@app.get` and reports registry
entries with no matching route. Same data-lab rev, only the verisim side differs:

```
############ A: verisim origin/main  (what CT106 runs today) ############
registry entries                    : 41
CREATE TABLE in source schema      : 40
registry entries with NO table     : 6 <- breaks a load if > 0
TABLE_CONFIGS w/o SOURCE_RELATIONS : 0
source tables NOT ingested (biz)   : 1 ['weather.daily']
control.* intentionally skipped    : 4 ['control.active_scenarios', 'control.generation_stats',
                                        'control.generator_state', 'control.scenario_schedules']
@app.get routes parsed in API     : 73
registry entries with NO route     : 6 <- 404s at the readiness sensor
    inv_dsd_deliveries               /grocery/inventory/dsd-deliveries  (inv.dsd_deliveries)
    inv_dsd_delivery_items           /grocery/inventory/dsd-delivery-items  (inv.dsd_delivery_items)
    inv_short_ship_events            /grocery/inventory/short-ship-events  (inv.short_ship_events)
    inv_supplier_credit_memos        /grocery/inventory/supplier-credit-memos  (inv.supplier_credit_memos)
    inv_supplier_delivery_schedules  /grocery/inventory/supplier-delivery-schedules  (inv.supplier_delivery_schedules)
    inv_suppliers                    /grocery/inventory/suppliers  (inv.suppliers)

############ B: origin/main + wt/t_57b1a1ab-rebased (merged) ############
registry entries                    : 41
CREATE TABLE in source schema      : 46
registry entries with NO table     : 0 (sound)
@app.get routes parsed in API     : 80
registry entries with NO route     : 0 (sound)

############ verdict ############
unrouted registry entries  origin/main only : 6
unrouted registry entries  after merge      : 0
phantom (no source table) origin/main only  : 6
phantom (no source table) after merge      : 0
RESULT: DISCRIMINATES — the six 404s are exactly what the merge fixes
```

The 6 it names on `origin/main` are the same 6 the live sensor reports as 404.
A check that cannot tell the stall from the fix is not a check, so both directions
are the proof.

### Two extraction traps, both hit before it was right

```
raw string comparison               -> 41 of 41 entries "absent"
normalise to /{industry}/... only   -> 28 of 41 entries "absent"
match the UNION of both spellings   ->  6 of 41 entries absent  (correct)
```

verisim declares industry-scoped routes under **two** conventions and both appear
on `main`: `@app.get("/{industry}/hr/locations")` and
`@app.get("/grocery/pos/departments")`, the literal form carrying the
grocery-only routes. Comparing either alone invents mass false positives.

---

## 5. No regression

### The pre-existing invocation is byte-identical (t_5efea4d5's contract is preserved)

```
=== 1. no --api: the t_5efea4d5 invocation, output must be unchanged ===
registry entries                    : 41
CREATE TABLE in source schema      : 40
registry entries with NO table     : 6 <- breaks a load if > 0
TABLE_CONFIGS w/o SOURCE_RELATIONS : 0
source tables NOT ingested (biz)   : 1 ['weather.daily']
control.* intentionally skipped    : 4 [...]

=== 2. no --api must report source_api_routes_parsed == 0 ===
OK: route check is opt-in and inert without --api

=== 3. with --api: every OTHER field identical to the no-api run ===
fields that differ: none
OK: --api is additive only

=== 4. the json is valid and names the six with their relations ===
OK: exactly the six live 404s, each schema-qualified

ALL REGRESSION CHECKS PASSED
```

### The readiness gate's semantics are untouched

The fix is upstream, so no gate behaviour may have moved. Exercised
`evaluate_readiness` directly in the live container (`gate_t28.py`):

```
[1] six 404s -> ready=False (must be False)
    named directly: 5 of 6 (cap=5, the rest summarised as True)
    count reported as the cap, not all 6: True
[2] empty + not loaded -> ready=False (must be False)
[3] empty + already loaded -> ready=True (must be True)
[4] all served -> ready=True (must be True)

PASS: the gate's semantics are unchanged — 404 blocks, empty-unloaded blocks,
      empty-loaded does not block, fully-served passes.
```

Case 1 asserts the cap rather than all six names, because
`REASON_LIST_LIMIT = 5` is deliberate: a fresh host can be missing every table at
once and the reason must stay readable in a task log.

### The existing suite still passes

```
$ docker exec airflow-worker python /opt/airflow/dags/tests/test_verisim_readiness.py
...
All readiness-gate cases passed.
```

---

## 6. What was NOT done, and why

| Not done | Why |
|---|---|
| Merged `t_57b1a1ab-rebased` into verisim `main` | Verisim's merge decision; a cross-repo push from the data-dev profile is the wrong provenance. Filed **t_5d727acb** to verisim-dev instead. |
| Deleted the six from `TABLE_CONFIGS` / staging (Option 2) | Would remove six *correct* models and `mart_vendor_performance` to work around an unmerged PR — trading a loud stalled sensor for a silently missing `raw_inv`. |
| Weakened or reconfigured the readiness gate | It was right. `verify_raw_vs_source` and the sensor are what turned this into a named, bounded wait instead of an hour-late `relation does not exist`. |
| Repinned the verisim image on CT106/CT107 | Not this card. Repinning is t_eb192cb9 step 4. |
| Ran `grocery_ingest_api` to prove `raw_pos`/`raw_online` | Cannot pass while the six 404. Acceptance clause 3 belongs to the repin, after the merge. |

## Commits (all on Gitea `main`)

```
dbb62b3 check(contract): the routes half — a relation can be in schema.sql and still 404 (t_28b047b8)
ca29287 docs(readme): the six vendor 404s are an unmerged verisim branch, not "404 by design" (t_28b047b8)
512fd27 docs(tools): document --api, and drop "404 by design" from the tools table too (t_28b047b8)
```