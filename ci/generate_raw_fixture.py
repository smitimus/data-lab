#!/usr/bin/env python3
"""Generate the raw landzone fixture that a CI `dbt build` runs against.

WHY A GENERATOR AND NOT A .sql DUMP
-----------------------------------
The card proposed stubbing "raw schemas from postgres/init/". That file holds
three `CREATE DATABASE` statements and no raw schema at all, so there is
nothing to stub from. The raw layer is built at runtime by the
`grocery_ingest_api` DAG from the Verisim API payload, which means the shape
CI needs is not a static artefact anywhere in the repo.

So the fixture is generated here, from the CONTRACT rather than from a dump:

  * the table/column set is read from `ci/raw_columns.py`, the snapshot of the
    live raw landzone (see that file's header: `models/sources.yml` documents
    only the columns that carry tests), so a source change that CI must catch
    shows up as a mismatch here rather than as a mysterious "relation does not
    exist" deep inside a dbt model;
  * every column lands as `text`, because that is what the landzone really
    holds (verified against the live EDW on 2026-10-01: all 401 columns of all
    32 raw tables are `text`). Casting is each staging model's job;
  * row counts clear the `expect_table_row_count_to_be_between` floors that
    carry the default `severity: error` — see ROW_SCALE below.

WHAT THE DATA HAS TO SATISFY (measured, not guessed)
-----------------------------------------------------
These are error-severity assertions, so a fixture that ignores them makes CI
red for the wrong reason and the gate stops meaning anything:

  * `assert_transaction_totals_balance` — total == subtotal + tax
    - coupon_savings - deal_savings, per transaction.
  * `assert_line_totals_balance`        — line_total == quantity *
    unit_price - discount, per item, where discount is the DOLLAR amount taken
    off that LINE (verisim d7f9942; it was a per-unit amount before) and
    `assert_promo_tag_carries_discount` — a line carrying coupon_id/deal_id has
    discount > 0. So the promo money is written on the tagged line, and the
    transaction's coupon_savings is exactly the sum of its line discounts
    (subtotal is the gross, so subtotal = sum(line_total) + coupon_savings).
  * `assert_online_orders_reconcile`    — total == subtotal + service_fee
    + tax; delivery carries a fee and pickup carries none; completed_dt is
    set iff status = 'completed'; a completed order has a picked_up/delivered
    event; and completed_dt is a CLOCK — it is never before placed_dt
    (completed orders are placed at 09:00 and completed at 12:00 here, so the
    `assert_online_orders_completion_ceiling` band is satisfied too).
  * `assert_returns_reconcile`          — a return references a real earlier
    transaction, refunds <= the transaction total, item refunds <= header, and
    returned qty <= sold qty.
  * `assert_timeclock_pairs`            — clock_in/clock_out and
    break_start/break_end counts match per employee-day, for days before
    today.
  * `assert_labor_net_hours_agree`      — int_hr_labor_enriched and
    mart_attendance_summary must agree on net hours to within 0.02h for rows
    where clock_out > clock_in. Both derive it as
    (clock_out - clock_in) - breaks, so a consistent pair of times satisfies
    both.
  * `assert_price_elasticity_is_measurable` / `assert_promo_lift_is_measurable`
    — the two statistical marts null an estimate unless it is identifiable
    (>= 5 obs days, price_variation_sxx >= 0.02; >= 3 off-ad days), and the
    tests then assert that every PUBLISHED estimate carries a standard error.
    A flat-price fixture publishes nothing and passes vacuously; a fixture with
    real within-month price variation publishes real estimates and exercises the
    assertions. PRICE_WALK/units_on below give every product its own
    within-month price series AND units that respond to it: an elasticity is
    identified by a price that moves and a quantity that moves with it, and it
    is only measured (not assumed) if the response carries independent noise.
  * `assert_coupon_dates_valid` / `assert_deal_dates_valid` — window ordering.
  * `assert_e2e_row_count_propagation`  — raw counts == staging counts, and
    sum(mart_daily_revenue.pos_transaction_count) == staging transaction
    count.

`assert_e2e_fk_integrity` is severity: warn because the LIVE slots carry real
orphan edges (dev/106 read 2 edges on 2026-12-04; the row set is in
ci/README.md). Some are ingest lag between `raw_pos` and the source, but 299 of
the 332 ledger orphans are opening `reason='bonus'` rows with a NULL
transaction_id, which the test's left join counts by construction — a stable
structural floor, not lag. This fixture generates none, so the test passes here
with 0 rows. `assert_loyalty_points_balance` is
severity: error since t_0410bc7a, so its chain is generated in the ledger's
canonical order below (a fixture that accumulates in generation order reads
6,637 breaks and fails CI — the point of the tier).

DETERMINISM
-----------
Seeded from a fixed constant and generating dates relative to a `--anchor-date`
(default: today, so `assert_timeclock_pairs`'s `event_date < current_date`
exclusion stays meaningful). Same inputs, same rows, every run.
"""

from __future__ import annotations

import argparse
import math
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from raw_columns import RAW_COLUMNS  # noqa: E402  (needs the sys.path above)

REPO_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = REPO_ROOT / "airflow" / "dbt" / "grocery" / "models"

SEED = 20260930

# ---------------------------------------------------------------------------
# Row scale.
#
# These are the MINIMUMS the error-severity row-count floors demand, chosen as
# the floor itself rather than something larger: the fixture exists to make the
# tests MEANINGFUL, not to make them slow. Every number below is a floor read
# off models/{staging,marts}/*.yml on 2026-10-01.
#
#   stg_pos_transactions        min 20,000
#   stg_pos_transaction_items   min 100,000
#   stg_pos_products            min 100
#   stg_employees               min 10
#   stg_locations               min 1
#   mart_product_performance    min 100
#   mart_inventory_summary      min 100
#   mart_daily_revenue          min 7
#   mart_product_price_elasticity min 50
#   mart_hourly_sales_pattern   min 24
#
# 5 items per transaction gives 20,000 x 5 = 100,000 exactly, and each product
# then clears mart_product_performance's floor of 100.
# ---------------------------------------------------------------------------
N_LOCATIONS = 5
N_DEPARTMENTS = 6
N_PRODUCTS = 140           # >= 100 (stg_pos_products)
N_EMPLOYEES = 24           # >= 10  (stg_employees)
N_MEMBERS = 90
N_TRUCKS = 8               # <= 50 and >= 1 (stg_transport_trucks)
ITEMS_PER_TXN = 5          # 20,000 x 5 = 100,000 line items
N_TRANSACTIONS = 20_000    # >= 20,000
N_DAYS = 30                # covers mart_hourly_sales_pattern's 24-day floor

# Within-month price movement per product. Elasticity only publishes when
# price_variation_sxx >= 0.02, so the walk has to be real. Distinct prices per
# product-day is what makes the regression identifiable.
#
# t_5b826685: this constant was DECLARED AND NEVER READ for as long as the file
# existed — `price_on()` returned the base price on every non-ad day, so a
# product's within-month price took at most two values (shelf, ad) and often
# one. The elasticity fixture therefore had no walk in it at all, which the
# panel estimator (t_75b61c1a) needs. It is now wired into price_on().
PRICE_WALK_PCT = 0.18      # +-18% across the month
PRICE_WALK_PERIOD_DAYS = 30   # one full walk cycle across the fixture window
BASE_PRICE_MIN, BASE_PRICE_MAX = 1.5, 24.0

# The demand side of the same experiment. `unit_price` alone is not enough to
# measure an elasticity: the estimator regresses ln(units) on ln(price) and
# publishes a slope only when the panel identifies one, so the fixture has to
# write units that MOVE WITH the price it charges — and with enough independent
# noise that the residual is not zero. A zero residual (units a deterministic
# function of price) makes the standard error 0/0 and the estimator refuses to
# publish it; that is exactly what went wrong before t_5b826685, where every
# product sold a CONSTANT quantity on every day it appeared (quantity was
# `1 + k % 3`, and `k` is fixed by the product's index), so
# units_variation_syy was 0 and 27 product-months published an elasticity of
# 0.0000 with no standard error.
DEMAND_ELASTICITY = -1.6   # the fixture's own demand law (ln units on ln price)
BASE_UNITS = 3             # units per line at the reference price
DEMAND_JITTER_PCT = 0.15   # +-15% multiplicative, deterministic per product-day
MAX_UNITS_PER_LINE = 9

# ---------------------------------------------------------------------------
# Enumerations.
#
# These are NOT free choices: `models/staging/staging.yml` pins them with
# `expect_column_values_to_be_in_set` at the default error severity, so a
# fixture that invents a plausible-but-unlisted value turns the gate red for a
# reason that has nothing to do with the change under test. Transcribed from
# staging.yml on 2026-10-01.
# ---------------------------------------------------------------------------
EMP_DEPARTMENTS = ["bakery", "deli", "management", "meat", "produce",
                   "store", "transport", "warehouse"]
POS_PAYMENT_METHODS = ["cash", "credit", "debit", "ebt", "loyalty_points", "mobile_pay"]
ONLINE_PAYMENT_METHODS = ["credit", "debit", "mobile_pay"]
RETURN_REASONS = ["defective", "wrong_item", "changed_mind", "damaged_in_transit",
                  "price_found_lower", "other"]
REFUND_METHODS = ["original_payment", "cash", "store_credit"]
ONLINE_STATUSES = ["placed", "confirmed", "picking", "ready", "out_for_delivery",
                   "completed", "no_show", "cancelled"]
# `hr.departments` is the CATEGORICAL dimension the POS catalogue joins onto by
# NAME (stg_pos_products does `left join departments d on d.dept_name =
# s.department`), so these must be drawn from the SAME list as
# EMP_DEPARTMENTS -- or every product silently loses its department_id and the
# department marts build empty.
DEPARTMENT_NAMES = EMP_DEPARTMENTS
LOCATION_TYPES = ["store", "warehouse"]

# Promotions: enough ad weeks, each covering enough products for
# mart_promotion_effectiveness to publish a lift (>= 3 off-ad days per product).
N_ADS = 6
ADS_PERIOD_DAYS = 7

SDC_NOW = "2026-09-30 12:00:00"

# Vendors (verisim t_57b1a1ab). `inv.products.supplier_id` is a real FK to
# `inv.suppliers` and `supplier_name` is that vendor's own name copied into the
# product row in the same write, so the fixture has to derive BOTH from here.
# `tests/assert_inv_product_supplier_name_matches.sql` compares the two after the
# join and fails on a product that names a vendor the supplier table does not
# have — inventing an id and a name independently (what this file did when the
# column first entered the contract) reds the gate on an artefact of the fixture.
#
# Every vendor is `warehouse`: `tests/assert_store_orders_exclude_dsd_vendor_skus`
# is error-severity and fails when a store order carries a SKU from an ACTIVE dsd
# vendor, and this fixture's order book legitimately covers the whole catalogue.
# The DSD tables are created empty by emit_missing(), so nothing here claims a
# direct-delivery channel the store orders would contradict.
#
# SEMA-30's vendor-assignment epoch (verisim t_6dde0c4a, data-lab t_8f8f69c1):
# the test now also reads `stg_inv_products.supplier_assigned_at` and
# `stg_ordering_store_orders.created_at`. `raw_inv.products.supplier_assigned_at`
# is in ci/raw_columns.py (the landzone snapshot) and is populated on every
# product row below at the fixture's own start (day 0 00:00), before any store
# order is written at day 0 07:00 — so no order line would be scoped OUT by the
# epoch if a vendor were ever made dsd. On this all-warehouse fixture the test
# stays vacuously green either way; the epoch exclusion class (an order written
# BEFORE the product's current assignment is excluded, one written AFTER is
# still flagged) is pinned by ci/tests/test_sema30_epoch_gate.py, not here.
# `raw_ordering.store_orders.created_at` has always been in the raw contract;
# the staging model now projects it.
#
# SEMA-16's channel rule and its originating-store-order epoch scope (verisim
# t_d51fc2ca, data-lab t_1841b946): `raw_inv.short_ship_events` is created
# EMPTY by emit_missing() (no fixture writes short-ship rows), so
# `assert_short_ship_channel_matches_vendor_model` is vacuously green here for
# the same reason the store-order mirror is vacuous on an all-warehouse fixture.
# Its arms — both wrong-channel channels flagged after the assignment, a
# pre-assignment receiving short excluded through its parent store order, the
# degraded epoch and the completed-day rule — are pinned by
# ci/tests/test_sema16_epoch_gate.py, not here.
VENDORS = [
    {"supplier_id": "SUP01", "supplier_name": "Acme", "supplier_code": "ACM",
     "lead_time_mean_days": "5.0", "lead_time_stddev_days": "1.0",
     "short_ship_rate": "0.05", "credit_eligible": "true",
     "credit_window_days": "45", "credit_settle_mean_days": "30",
     "credit_settle_stddev_days": "5"},
    {"supplier_id": "SUP02", "supplier_name": "Northwind", "supplier_code": "NWD",
     "lead_time_mean_days": "7.0", "lead_time_stddev_days": "2.0",
     "short_ship_rate": "0.08", "credit_eligible": "true",
     "credit_window_days": "30", "credit_settle_mean_days": "21",
     "credit_settle_stddev_days": "4"},
    {"supplier_id": "SUP03", "supplier_name": "Contoso", "supplier_code": "CTS",
     "lead_time_mean_days": "4.0", "lead_time_stddev_days": "0.5",
     "short_ship_rate": "0.02", "credit_eligible": "false",
     "credit_window_days": "14", "credit_settle_mean_days": "14",
     "credit_settle_stddev_days": "2"},
    {"supplier_id": "SUP04", "supplier_name": "Fabrikam", "supplier_code": "FBK",
     "lead_time_mean_days": "9.0", "lead_time_stddev_days": "3.0",
     "short_ship_rate": "0.10", "credit_eligible": "true",
     "credit_window_days": "60", "credit_settle_mean_days": "40",
     "credit_settle_stddev_days": "6"},
    {"supplier_id": "SUP05", "supplier_name": "Initech", "supplier_code": "INT",
     "lead_time_mean_days": "6.0", "lead_time_stddev_days": "1.5",
     "short_ship_rate": "0.04", "credit_eligible": "true",
     "credit_window_days": "30", "credit_settle_mean_days": "25",
     "credit_settle_stddev_days": "3"},
]


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--anchor-date", default=None,
                    help="ISO date the fixture's history hangs off (default: today)")
    ap.add_argument("--out", required=True, help="write the .sql fixture here")
    return ap.parse_args()


def source_tables() -> dict[str, dict[str, list[str]]]:
    """{schema: {table: [columns]}} straight from the raw contract.

    From ci/raw_columns.py, NOT from models/sources.yml. sources.yml documents
    only the columns carrying TESTS, which is roughly 40% of what the staging
    models actually read -- a fixture built from it fails with
    `column "_sdc_extracted_at" does not exist` in 23 of the 34 staging models.
    """
    doc = {}
    for qualified, cols in RAW_COLUMNS.items():
        schema, _, table = qualified.partition(".")
        column_list = list(cols)
        if qualified == "raw_pos.products":
            column_list += [c for c in POST_T08DEEDDF_PRODUCT_COLUMNS if c not in column_list]
        doc.setdefault(schema, {})[table] = column_list
    return doc


# The verisim t_08deeddf demand-curve columns. `_ensure_table` adds them only
# when the running image SERVES them, so they are absent from the live EDW on
# dev 106 (which runs the pre-t_08deeddf image sha256:39f53c44) and present on
# a redeployed slot. They are appended here so CI always exercises the
# post-t_08deeddf path -- that is the shape both slots are moving to, and
# macros/pos_elasticity_columns.sql resolves `reference_price` when it exists.
# CI asserting against the older shape would let a regression in the newer one
# through unnoticed.
POST_T08DEEDDF_PRODUCT_COLUMNS = ["reference_price", "price_elasticity"]

# The three SDC ingest columns every raw table carries.
SDC = ["_sdc_extracted_at", "_sdc_batched_at", "_sdc_deleted_at"]


def q(v) -> str:
    """A SQL literal. None -> NULL, numbers bare, everything else quoted."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("'", "''") + "'"


class Fixture:
    def __init__(self, anchor: str):
        self.rng = random.Random(SEED)
        import datetime as dt
        self.anchor = dt.date.fromisoformat(anchor)
        self.start = self.anchor - dt.timedelta(days=N_DAYS - 1)
        self.dates = [self.start + dt.timedelta(days=i) for i in range(N_DAYS)]
        self.out: list[str] = []
        self.tables = source_tables()
        # Every `schema.table` this run emitted a block for, and the subset it
        # put rows into. `emit_missing()` reads the difference.
        self.emitted: set[str] = set()
        self.populated: set[str] = set()

    # -- helpers ---------------------------------------------------------
    def day(self, i: int) -> str:
        return self.dates[i % N_DAYS].isoformat()

    def ts(self, i: int, hour: int, minute: int = 0) -> str:
        return f"{self.day(i)} {hour:02d}:{minute:02d}:00"

    def emit(self, schema: str, table: str, cols: list[str], rows) -> None:
        """Write one CREATE + INSERT block. Unknown columns are dropped."""
        keep = [c for c in cols if c in rows[0]] if rows else list(cols)
        self.out.append(f"\n-- {schema}.{table}")
        self.out.append(f"create schema if not exists {schema};")
        coldefs = []
        for c in keep:
            if c.endswith("_id") or c in ("id",):
                coldefs.append(f"{c} text")
            else:
                coldefs.append(f"{c} text")
        self.out.append(
            f"create table if not exists {schema}.{table} (\n  "
            + ",\n  ".join(coldefs) + "\n);"
        )
        self.out.append(f"truncate table {schema}.{table};")
        vals = []
        for r in rows:
            vals.append(
                "(" + ", ".join(q(r.get(c)) for c in keep) + ")"
            )
        self.out.append(
            f"insert into {schema}.{table} ({', '.join(keep)}) values\n"
            + ",\n".join(vals) + ";"
        )

    def pad(self, row: dict, schema: str, table: str) -> dict:
        """Fill SDC columns (and any NULL) so the row matches the table."""
        for c in SDC:
            row.setdefault(c, SDC_NOW)
        declared = self.tables[schema][table]
        return {c: row.get(c) for c in declared}

    def write(self, schema: str, table: str, rows: list[dict]) -> None:
        if not rows:
            return
        self.emit(schema, table, self.tables[schema][table],
                  [self.pad(r, schema, table) for r in rows])
        self.emitted.add(f"{schema}.{table}")
        self.populated.add(f"{schema}.{table}")

    def write_schema_only(self, schema: str, table: str) -> None:
        """CREATE the table with its full column list and no rows.

        This is how a table that exists in the raw contract but has no
        hand-written data generator here still reaches the build. It matters
        because a table that is MISSING from the fixture and a table that is
        PRESENT AND EMPTY are different to dbt: `raw_relation_exists()` is true
        for the second, so the staging model takes its real branch and compiles
        against the actual source columns instead of the typed-empty fallback.
        Omitting it silently exercises the fallback, which is how a whole
        staging model can stay untested by a CI run that otherwise looks green.
        """
        cols = self.tables[schema][table]
        self.out.append(f"\n-- {schema}.{table} (schema only: no rows generated)")
        self.out.append(f"create schema if not exists {schema};")
        coldefs = ",\n  ".join(f"{c} text" for c in cols)
        self.out.append(
            f"create table if not exists {schema}.{table} (\n  {coldefs}\n);"
        )

    def emit_missing(self) -> int:
        """CREATE every table in the contract that `build()` did not populate.

        Keeps ci/raw_columns.py the single source of truth for the fixture's
        shape. Without it, a source change that adds a table has to be noticed
        and hand-coded here too, and until someone does, the fixture is quietly
        short that table while the snapshot claims it exists.
        """
        missing = 0
        for schema in sorted(self.tables):
            for table in sorted(self.tables[schema]):
                key = f"{schema}.{table}"
                if key in self.emitted:
                    continue
                self.write_schema_only(schema, table)
                self.emitted.add(key)
                missing += 1
        if missing:
            print(f"note: {missing} table(s) created schema-only (declared in the "
                  f"raw contract, no hand-written row generator): "
                  f"{sorted(self.emitted - self.populated)}")
        return missing


def build(fx: Fixture) -> None:
    rng = fx.rng
    rng = fx.rng

    loc_ids = [f"LOC{i:03d}" for i in range(N_LOCATIONS)]
    # Categories come from the pinned enumeration, NOT a private list: the
    # catalogue joins `hr.departments` ON NAME, so inventing a sixth category
    # here silently drops every product's department_id.
    dep_names = DEPARTMENT_NAMES
    dep_ids = [f"DEP{i:03d}" for i in range(len(dep_names))]
    prod_ids = [f"PRD{i:04d}" for i in range(N_PRODUCTS)]
    emp_ids = [f"EMP{i:03d}" for i in range(N_EMPLOYEES)]
    mem_ids = [f"MEM{i:04d}" for i in range(N_MEMBERS)]
    trk_ids = [f"TRK{i:02d}" for i in range(N_TRUCKS)]

    # ---- hr.locations ---------------------------------------------------
    fx.write("raw_hr", "locations", [
        {"location_id": lid, "name": f"Store {i}", "address": f"{100 + i} Main St",
         "city": "Springfield", "state": "IL", "zip": f"6270{i:02d}",
         "phone": f"555-01{i:02d}", "opened_date": "2015-01-01",
         "location_type": LOCATION_TYPES[i % len(LOCATION_TYPES)],
         "store_sqft": 40000 + i * 1000,
         "num_aisles": 12 + i, "is_active": "true"}
        for i, lid in enumerate(loc_ids)
    ])

    # ---- hr.employees ---------------------------------------------------
    fx.write("raw_hr", "employees", [
        {"employee_id": eid, "location_id": loc_ids[i % N_LOCATIONS],
         "first_name": f"Emp{i:02d}", "last_name": "Smith",
         "email": f"{eid.lower()}@example.com", "hire_date": "2019-03-01",
         "termination_date": None, "department": dep_names[i % N_DEPARTMENTS],
         "job_title": "Associate", "hourly_rate": f"{15 + (i % 8)}.50",
         "status": "active"}
        for i, eid in enumerate(emp_ids)
    ])

    # ---- hr.schedules ---------------------------------------------------
    # Employee → location/department is the employee's own INDEX, not `hash(eid)`.
    # `hash()` on a str is salted per process (PYTHONHASHSEED), so the same
    # command produced different schedules and different timeclock locations on
    # every run — the file's "same inputs, same rows" promise was false, and a
    # fixture that moves under the build can turn a real regression into a
    # one-off red (t_5b826685 measured two consecutive runs disagreeing).
    schedules = []
    for di, d in enumerate(fx.dates):
        for i, eid in enumerate(emp_ids):
            lid = loc_ids[i % N_LOCATIONS]
            schedules.append({
                "schedule_id": f"SCH-{eid}-{d.isoformat()}",
                "location_id": lid, "employee_id": eid,
                "scheduled_date": d.isoformat(),
                "department": dep_names[i % N_DEPARTMENTS],
                "shift_start": "08:00:00", "shift_end": "16:00:00",
                "status": "completed", "created_at": f"{d.isoformat()} 06:00:00",
            })
    fx.write("raw_hr", "schedules", schedules)

    # ---- pos.departments ------------------------------------------------
    fx.write("raw_pos", "departments", [
        {"department_id": dep_ids[i], "name": dep_names[i], "code": f"D{i}",
         "is_active": "true"}
        for i in range(N_DEPARTMENTS)
    ])

    # ---- pos.products ---------------------------------------------------
    # reference_price / price_elasticity are the verisim t_08deeddf columns. The
    # compile-time probe macro resolves them when the raw relation HAS them, so
    # they are present here — CI exercises the post-t_08deeddf path, which is
    # what both slots now run.
    base_prices = {}
    products = []
    for i, pid in enumerate(prod_ids):
        bp = round(rng.uniform(BASE_PRICE_MIN, BASE_PRICE_MAX), 2)
        base_prices[pid] = bp
        dep = dep_names[i % N_DEPARTMENTS]
        products.append({
            "product_id": pid, "sku": f"SKU{i:05d}", "upc": f"{i:012d}",
            "name": f"Product {i:04d}", "brand": "Acme", "department": dep,
            "category": f"Cat{i % 8}", "subcategory": f"Sub{i % 4}",
            "unit_size": "1 lb", "unit_of_measure": "each",
            "cost": f"{round(bp * 0.6, 2)}", "current_price": f"{bp}",
            "is_organic": "false", "is_local": "false", "is_active": "true",
            "reference_price": f"{bp}", "price_elasticity": "-1.5",
        })
    # Per-product index and price-walk phase. The phase spreads each product's
    # walk around the window so the panel's price variation is product-specific
    # rather than one shock shared by the whole catalogue — a common shock is
    # exactly what the date fixed effect removes.
    prod_index = {pid: i for i, pid in enumerate(prod_ids)}
    product_phase = {pid: prod_index[pid] * 2.7 for pid in prod_ids}

    fx.write("raw_pos", "products", products)

    # ---- pos.price_history ---------------------------------------------
    # `product_id` arrived with the verisim price-history change; the staging
    # model selects it, so the fixture has to carry a value or the column is
    # NULL for every row and the marts that join price history to the catalogue
    # silently lose their anchor.
    ph = []
    for i, pid in enumerate(prod_ids):
        bp = base_prices[pid]
        ph.append({
            "price_history_id": f"PH{i:05d}", "product_id": pid,
            "product_name": f"Product {i:04d}",
            "category": f"Cat{i % 8}", "old_price": f"{round(bp * 0.95, 2)}",
            "new_price": f"{bp}", "changed_at": f"{fx.day(0)} 00:00:00",
        })
    fx.write("raw_pos", "price_history", ph)

    # ---- pos.coupons / combo_deals (window ordering) -------------------
    coupons, deals = [], []
    # ---- pos.coupons / combo_deals (window ordering) -------------------
    # assert_coupon_dates_valid (error severity) requires that a coupon applied
    # to an item was inside its window ON THE TRANSACTION'S CALENDAR DAY. The
    # transaction loop below stamps every 10th transaction with
    # `coupon_id = CPN{n % 20}`, so the window cannot be tied to a narrow range
    # without also threading the transaction date into the coupon choice --
    # every window here spans the whole fixture range instead, which is true of
    # the source's long-running promotional coupons and keeps the assertion
    # meaningful (it still fails for a coupon whose window is inverted or
    # short). assert_deal_dates_valid only checks window ordering, so the
    # deals below use a narrower window deliberately.
    for i in range(20):
        start = fx.day(0)
        end = fx.day(N_DAYS - 1)
        coupons.append({
            "coupon_id": f"CPN{i:03d}", "code": f"SAVE{i:02d}", "description": "d",
            # Valid source-domain values: verisim 03_grocery_schema.sql checks
            # pos.coupons.coupon_type IN ('percent_off','dollar_off','bogo','free_item')
            # and pos.combo_deals.deal_type IN ('x_for_price','bogo',
            # 'percent_off_second','mix_and_match'). The fixture used to write
            # 'percent' / 'combo', which are not in either domain — nothing tested
            # the column, so the drift sat unseen until staging's accepted_values
            # test for it landed (t_e4e8d1ef).
            "coupon_type": "percent_off", "discount_value": "5", "min_purchase": "10",
            "department": dep_names[i % len(dep_names)], "uses_count": str(i * 10),
            "max_uses": "1000", "valid_from": start, "valid_until": end,
            "is_active": "true",
        })
        d_start_i = 2 + (i % 5)
        # `is_active` is the SOURCE's retirement flag, which by contract is not
        # derivable from valid_until (stg_pos_combo_deals says so at length:
        # the source retires a deal on its own clock, and a model that recomputed
        # it would disagree at the boundary). So the fixture has to carry both
        # values, not one: a column that is `true` on every row makes
        # mart_promotion_redemption's `d.is_active` meaningless and hides a
        # regression that hardcodes it back to `true`. Deals whose window has
        # already passed are the retired ones — 8 of the 20 below, since
        # N_DAYS=30 and the last window ends on day 9.
        d_until_i = d_start_i + 6
        deals.append({
            "deal_id": f"DL{i:03d}", "name": f"Deal {i}", "description": "d",
            "deal_type": "x_for_price", "trigger_qty": "2",
            "trigger_department": dep_names[i % len(dep_names)],
            "deal_price": f"{round(rng.uniform(1, 10), 2)}",
            "valid_from": fx.day(d_start_i), "valid_until": fx.day(d_until_i),
            "is_active": "true" if d_until_i >= N_DAYS - 1 else "false",
        })
    fx.write("raw_pos", "coupons", coupons)
    fx.write("raw_pos", "combo_deals", deals)

    # ---- pos.loyalty ----------------------------------------------------
    fx.write("raw_pos", "loyalty_members", [
        {"member_id": m, "first_name": "Mem", "last_name": f"{i:03d}",
         "email": f"{m.lower()}@example.com", "signup_date": "2024-01-01",
         "points_balance": "500", "tier": "gold"}
        for i, m in enumerate(mem_ids)
    ])

    # ---- pricing.weekly_ads / ad_items ---------------------------------
    # 6 ad weeks of 7 days across the 30-day window, each promoting a fifth of
    # the catalogue. Enough distinct (product, ad-week) rows that a promoted
    # product still has >= 3 off-ad days, which is mart_promotion_effectiveness'
    # own gate for publishing a lift.
    ads, ad_items = [], []
    for a in range(N_ADS):
        s_i = a * (N_DAYS // N_ADS)
        e_i = min(s_i + ADS_PERIOD_DAYS - 1, N_DAYS - 1)
        ad_id = f"AD{a:02d}"
        ads.append({
            "ad_id": ad_id, "ad_name": f"Ad week {a}",
            "start_date": fx.day(s_i), "end_date": fx.day(e_i),
            "created_at": f"{fx.day(s_i)} 00:00:00",
        })
        for j, pid in enumerate(prod_ids):
            if j % 5 == a % 5:
                bp = base_prices[pid]
                ad_items.append({
                    "ad_item_id": f"ADI{a:02d}{j:05d}", "ad_id": ad_id, "product_id": pid,
                    "promoted_price": f"{round(bp * 0.8, 2)}",
                    "discount_pct": "20",
                    "created_at": f"{fx.day(s_i)} 00:00:00",
                })
    fx.write("raw_pricing", "weekly_ads", ads)
    fx.write("raw_pricing", "ad_items", ad_items)

    # ---- inv.suppliers + inv.products -----------------------------------
    # The vendor row is the source of BOTH sides of the product's vendor
    # reference, because the source itself writes id and display name in one
    # statement (verisim SEMA-27) and tests/assert_inv_product_supplier_name_matches
    # compares them after the staging join. Products are dealt round-robin across
    # VENDORS so mart_vendor_performance gets several vendors with different
    # promises rather than one vendor with the whole catalogue.
    product_vendor = [VENDORS[i % len(VENDORS)] for i in range(len(prod_ids))]
    per_vendor: dict[str, int] = {}
    for v in product_vendor:
        per_vendor[v["supplier_id"]] = per_vendor.get(v["supplier_id"], 0) + 1
    fx.write("raw_inv", "suppliers", [
        {**v,
         "fulfillment_model": "warehouse",
         "is_active": "true",
         # The route's request-time tally, NOT the mart's count (that one is
         # derived from stg_inv_products). Carried at its true value so the two
         # read the same on the fixture and a difference is a model defect.
         "product_count": str(per_vendor.get(v["supplier_id"], 0)),
         "short_ship_count": "0"}
        for v in VENDORS
    ])
    fx.write("raw_inv", "products", [
        {"inv_product_id": f"IP{i:04d}", "product_id": pid, "product_name": f"Product {i:04d}",
         "category": f"Cat{i % 8}", "sku": f"SKU{i:05d}", "reorder_point": "20",
         "reorder_qty": "50", "unit_of_measure": "each",
         "supplier_id": product_vendor[i]["supplier_id"],
         "supplier_name": product_vendor[i]["supplier_name"],
         "lead_time_days": str(int(float(product_vendor[i]["lead_time_mean_days"]))),
         "supplier_assigned_at": fx.ts(0, 0)}
        for i, pid in enumerate(prod_ids)
    ])

    # ---- the transactions + items --------------------------------------
    # Price walks within each calendar month so the two-way fixed-effect panel
    # has within-month variation to identify a slope. unit_price is the REALISED
    # price: the ad discount when the day falls in a promoted ad week, the
    # walked shelf price otherwise. That is the price of record the estimator
    # reads, and the units below respond to it — a price series with no demand
    # response identifies nothing.
    ad_weeks = []
    promoted_prices: dict[str, float] = {}
    for a in range(N_ADS):
        s_i = a * (N_DAYS // N_ADS)
        e_i = min(s_i + ADS_PERIOD_DAYS - 1, N_DAYS - 1)
        promoted = {ad_items[k]["product_id"] for k in range(len(ad_items))
                    if ad_items[k]["ad_id"] == f"AD{a:02d}"}
        ad_weeks.append((fx.day(s_i), fx.day(e_i), promoted))
    for ai in ad_items:
        # The price the AD publishes is the price the till must charge: it is
        # what `assert_ad_items_were_charged_at_promoted_price` compares the
        # rung line against, and taking it from the ad row (rather than
        # recomputing base*0.8 here) is the only way the two can agree by
        # construction.
        promoted_prices[ai["product_id"]] = float(ai["promoted_price"])

    def price_on(pid: str, d_i: int) -> float:
        """The price the till charged this product on this day.

        Two components, both deterministic: on a day the product is advertised
        it rings the ad's own `promoted_price`; otherwise it rings the walk —
        the product's base price moved by its own sinusoidal swing through the
        window (PRICE_WALK_PCT, which this file's header promised and, before
        t_5b826685, never applied). The walk's phase is offset per product so it
        is not one common price shock shared by the whole panel.
        """
        d = fx.day(d_i)
        for start, end, promoted in ad_weeks:
            if start <= d <= end and pid in promoted:
                return promoted_prices[pid]
        walk = PRICE_WALK_PCT * math.sin(
            2 * math.pi * (d_i + product_phase[pid]) / PRICE_WALK_PERIOD_DAYS
        )
        return round(base_prices[pid] * (1.0 + walk), 2)

    def units_on(pid: str, d_i: int) -> int:
        """Units bought of this product on this day — the demand law.

        ln(units) falls with ln(price) at DEMAND_ELASTICITY with a deterministic
        per-(product, day) multiplicative jitter on top. The jitter is not
        decoration: with units a noise-free function of price the residual sum
        of squares is 0, the standard error is 0/0, and the estimator publishes
        a slope with no uncertainty — the exact t_5b826685 failure.
        """
        ratio = price_on(pid, d_i) / base_prices[pid]
        jitter_bp = (prod_index[pid] * 7919 + d_i * 104729) % 997
        jitter = (1.0 - DEMAND_JITTER_PCT
                  + 2.0 * DEMAND_JITTER_PCT * jitter_bp / 996.0)
        units = BASE_UNITS * (ratio ** DEMAND_ELASTICITY) * jitter
        return max(1, min(MAX_UNITS_PER_LINE, int(round(units))))

    txns, items = [], []
    item_no = 0
    # Spread transactions across the window AND across hours: mart_hourly_sales_pattern
    # needs >= 24 distinct days, mart_daily_revenue >= 7.
    for n in range(N_TRANSACTIONS):
        d_i = n % N_DAYS
        hour = 8 + (n % 14)
        loc = loc_ids[n % N_LOCATIONS]
        emp = emp_ids[n % N_EMPLOYEES]
        member = mem_ids[n % N_MEMBERS] if n % 3 == 0 else None
        coupon_savings: str = "0"
        deal_savings: str = "0"
        subtotal = 0.0
        promo_line_discounts = 0.0
        line_rows = []
        for k in range(ITEMS_PER_TXN):
            item_no += 1
            pid = prod_ids[(n * ITEMS_PER_TXN + k) % N_PRODUCTS]
            up = price_on(pid, d_i)
            # Demand responds to the price charged: this is what makes the
            # elasticity panel identifiable, so it is read from the same
            # function the unit_price above comes from.
            qty = units_on(pid, d_i)
            # discount is LINE money, not a per-unit amount (verisim d7f9942), so
            # it is subtracted ONCE from the line: line_total = qty*up - discount,
            # and the quantity never multiplies it. The tagged line carries the
            # transaction's whole promo saving, which is what the header reports.
            # The tagged line is kept MULTI-UNIT: a discount on a single-unit line
            # cannot tell the per-unit formula from the line-level one, and this
            # fixture has to be able to.
            tagged = n % 10 == 0 and k == 1
            if tagged:
                qty = max(qty, 2)
            gross = round(up * qty, 2)
            discount = 0.0
            if tagged:
                discount = round(gross * 0.05, 2)
                promo_line_discounts += discount
            line_total = round(gross - discount, 2)
            subtotal += gross
            line_rows.append({
                "item_id": f"ITM{item_no:08d}", "transaction_id": f"TXN{n:06d}",
                "product_id": pid, "product_name": next(
                    p["name"] for p in products if p["product_id"] == pid),
                "category": f"Cat{prod_ids.index(pid) % 8}", "quantity": str(qty),
                "unit_price": f"{up}", "discount": f"{discount}",
                "line_total": f"{line_total}", "transaction_dt": fx.ts(d_i, hour),
                "location_id": loc,
                "coupon_id": f"CPN{n % 20:03d}" if n % 10 == 0 and k == 1 else None,
                "deal_id": None,
                "created_at": fx.ts(d_i, hour),
            })
        # subtotal is the GROSS (the year's contract: subtotal = sum(line_total)
        # + coupon_savings + deal_savings), and the header saving is the sum of
        # the line discounts, so the two identities reconcile by construction.
        coupon_savings_f: float = round(promo_line_discounts, 2)
        deal_savings_f: float = 0.0
        coupon_savings = str(coupon_savings_f)
        deal_savings = str(deal_savings_f)
        tax = round(subtotal * 0.07, 2)
        total = round(subtotal + tax - coupon_savings_f - deal_savings_f, 2)
        txns.append({
            "transaction_id": f"TXN{n:06d}", "location_id": loc, "employee_id": emp,
            "member_id": member, "transaction_dt": fx.ts(d_i, hour),
            "subtotal": f"{round(subtotal, 2)}", "coupon_savings": f"{coupon_savings}",
            "deal_savings": f"{deal_savings}", "tax": f"{tax}", "total": f"{total}",
            # Pinned by staging.yml's expect_column_values_to_be_in_set at the
            # default error severity; varied so the accepted-set test sees more
            # than one value instead of a single constant.
            "payment_method": POS_PAYMENT_METHODS[n % len(POS_PAYMENT_METHODS)],
            "scenario_tag": "normal" if hour % 2 else "rush_hour",
            "created_at": fx.ts(d_i, hour),
        })
        items.extend(line_rows)
    fx.write("raw_pos", "transactions", txns)
    fx.write("raw_pos", "transaction_items", items)

    # ---- pos.returns / return_items ------------------------------------
    # Every return references an EARLIER transaction, refunds <= that
    # transaction's total, and returns <= the quantity sold on the line. One
    # return per 50th transaction keeps the reconciliation test's work real
    # without inventing orphan edges.
    returns, return_items = [], []
    for idx in range(0, N_TRANSACTIONS, 50):
        t = txns[idx]
        first_item = items[idx * ITEMS_PER_TXN]
        qty = 1
        refund = round(float(first_item["line_total"]), 2)
        rid = f"RET{idx:06d}"
        # return_dt must be ON OR AFTER the transaction's day (assert_returns_reconcile
        # checks `return_dt < t.transaction_dt`), and reason / refund_method are
        # pinned accepted-value sets at error severity.
        r_day = min(idx % N_DAYS + 1, N_DAYS - 1)
        returns.append({
            "return_id": rid, "transaction_id": t["transaction_id"],
            "location_id": t["location_id"], "member_id": t["member_id"],
            "return_dt": f"{fx.day(r_day)} 18:00:00",
            "reason": RETURN_REASONS[idx % len(RETURN_REASONS)],
            "refund_method": REFUND_METHODS[idx % len(REFUND_METHODS)],
            "refund_amount": f"{refund}", "is_restocked": "true",
            "scenario_tag": "normal", "created_at": f"{fx.day(r_day)} 18:00:00",
        })
        return_items.append({
            "return_item_id": f"RIT{idx:06d}", "return_id": rid,
            "transaction_item_id": first_item["item_id"],
            "product_id": first_item["product_id"],
            "product_name": first_item["product_name"], "quantity": str(qty),
            "refund_amount": f"{refund}", "return_dt": f"{fx.day(r_day)} 18:00:00",
            "transaction_id": t["transaction_id"], "created_at": f"{fx.day(r_day)} 18:00:00",
        })
    fx.write("raw_pos", "returns", returns)
    fx.write("raw_pos", "return_items", return_items)

    # ---- loyalty_point_transactions (running balance) ------------------
    # The balance is a CHAIN, and the CHAIN'S ORDER IS (transaction_dt, pt_id)
    # — the order the source derives it in (verisim t_4df9f782), which is the
    # order the data-lab test asserted at `error` once t_0410bc7a promoted it.
    # This loop used to accumulate in GENERATION order, but a member's
    # transactions are spread by `n % N_DAYS` / `n % 14` hours, so generation
    # order is not chronological: every member's second row landed before its
    # first and the fixture read 6,637 chain breaks the moment the guard became
    # blocking. Sort each member's rows by the ledger's own key and walk that.
    lpt_rows, balance = [], {}
    for n in range(0, N_TRANSACTIONS, 3):
        t = txns[n]
        if not t["member_id"]:
            continue
        lpt_rows.append({
            "pt_id": f"PT{n:07d}", "member_id": t["member_id"],
            "transaction_id": t["transaction_id"],
            "points_earned": "10", "points_redeemed": "0", "reason": "purchase",
            "_instant": t["transaction_dt"], "created_at": t["created_at"],
        })
    lpt = []
    for row in sorted(lpt_rows, key=lambda r: (r["_instant"], r["pt_id"])):
        row.pop("_instant")
        member_id = row["member_id"]
        bal = balance.get(member_id, 0) + 10
        balance[member_id] = bal
        row["balance_after"] = str(bal)
        lpt.append(row)
    fx.write("raw_pos", "loyalty_point_transactions", lpt)

    # ---- online orders / items / events --------------------------------
    online_orders, online_items, online_events = [], [], []
    o = 0
    for d_i, d in enumerate(fx.dates):
        for j in range(12):
            o += 1
            oid = f"ORD{o:05d}"
            delivery = j % 2 == 0
            status = "completed" if j % 3 != 2 else "cancelled"
            subtotal = round(rng.uniform(10, 80), 2)
            fee = 4.99 if delivery else 0.0
            tax = round(subtotal * 0.07, 2)
            total = round(subtotal + fee + tax, 2)
            online_orders.append({
                "order_id": oid, "order_number": f"N{o:06d}",
                "location_id": loc_ids[o % N_LOCATIONS], "member_id": mem_ids[o % N_MEMBERS],
                "placed_dt": fx.ts(d_i, 9), "fulfillment_type": "delivery" if delivery else "pickup",
                "status": status, "subtotal": f"{subtotal}", "service_fee": f"{fee}",
                "tax": f"{tax}", "total": f"{total}",
                "payment_method": ONLINE_PAYMENT_METHODS[o % len(ONLINE_PAYMENT_METHODS)],
                "pickup_window_start": None, "pickup_window_end": None,
                "promised_delivery_dt": None,
                # completed_dt set iff completed
                "completed_dt": fx.ts(d_i, 12) if status == "completed" else None,
                "scenario_tag": "normal", "created_at": fx.ts(d_i, 9),
                "updated_at": fx.ts(d_i, 12),
            })
            online_items.append({
                "item_id": f"OIT{o:05d}", "order_id": oid,
                "product_id": prod_ids[o % N_PRODUCTS],
                "product_name": f"Product {o % N_PRODUCTS:04d}", "quantity": "2",
                "unit_price": f"{round(subtotal / 2, 2)}",
                "line_total": f"{round(subtotal, 2)}", "placed_dt": fx.ts(d_i, 9),
                "created_at": fx.ts(d_i, 9),
            })
            if status == "completed":
                # a completed order must have a final lifecycle event
                online_events.append({
                    "event_id": f"OEV{o:05d}", "order_id": oid,
                    "event_type": "delivered" if delivery else "picked_up",
                    "event_dt": fx.ts(d_i, 12), "note": None, "created_at": fx.ts(d_i, 12),
                })
    fx.write("raw_online", "orders", online_orders)
    fx.write("raw_online", "order_items", online_items)
    fx.write("raw_online", "order_events", online_events)

    # ---- timeclock.events ----------------------------------------------
    # clock_in/clock_out and break_start/break_end all PAIRED per employee-day,
    # on days strictly before the anchor, so assert_timeclock_pairs holds and
    # int_hr_labor_enriched and mart_attendance_summary derive the SAME net
    # hours (which is what assert_labor_net_hours_agree compares).
    tc = []
    ev = 0
    for d_i, d in enumerate(fx.dates):
        for i, eid in enumerate(emp_ids):
            lid = loc_ids[i % N_LOCATIONS]
            tc.append({"event_id": f"TCE{ev:07d}", "employee_id": eid,
                       "employee_name": "Emp", "location_id": lid, "location_name": "Store",
                       "event_type": "clock_in", "event_dt": f"{d} 08:00:00", "notes": None})
            ev += 1
            tc.append({"event_id": f"TCE{ev:07d}", "employee_id": eid,
                       "employee_name": "Emp", "location_id": lid, "location_name": "Store",
                       "event_type": "break_start", "event_dt": f"{d} 12:00:00", "notes": None})
            ev += 1
            tc.append({"event_id": f"TCE{ev:07d}", "employee_id": eid,
                       "employee_name": "Emp", "location_id": lid, "location_name": "Store",
                       "event_type": "break_end", "event_dt": f"{d} 12:30:00", "notes": None})
            ev += 1
            tc.append({"event_id": f"TCE{ev:07d}", "employee_id": eid,
                       "employee_name": "Emp", "location_id": lid, "location_name": "Store",
                       "event_type": "clock_out", "event_dt": f"{d} 16:00:00", "notes": None})
            ev += 1
    fx.write("raw_timeclock", "events", tc)

    # ---- ordering.store_orders / items ---------------------------------
    # ONE store order is written PAST approval and carries its fulfillment row
    # (t_489e478a): `SO{N_DAYS-1}03`, the newest day's last order. The three
    # `not_null(fulfillment_id)` tests in marts.yml carry an in-flight allowance
    # that EXCLUDES `approved`, and every other store order here is `approved`
    # — so without this one row the allowance would admit ZERO rows in the
    # default CI build and the assertion would be vacuous (the fixture-pass
    # class this file exists to avoid). `picking` is the first post-approval
    # state and stays IN scope: its fulfillment row is FO{N_DAYS-1:03d}03
    # (status 'packed' — pick finished, no truck), and no transport
    # load_item points at it. A later widening of the exclusion list that
    # swallows `picking` turns ci/dbt-build-ci.sh step 7b red; a fixture
    # change that leaves nothing admitted turns step 7a red.
    post_approval_oid = f"SO{N_DAYS - 1:03d}03"
    so, soi = [], []
    for d_i, d in enumerate(fx.dates):
        for j in range(4):
            oid = f"SO{d_i:03d}{j:02d}"
            so.append({
                "order_id": oid, "store_location_id": loc_ids[j % N_LOCATIONS],
                "warehouse_location_id": loc_ids[(j + 1) % N_LOCATIONS],
                "created_by": emp_ids[j], "order_dt": fx.ts(d_i, 7),
                "requested_delivery_dt": fx.ts(d_i + 1, 7), "approved_by": emp_ids[0],
                "approved_dt": fx.ts(d_i, 8),
                "status": "picking" if oid == post_approval_oid else "approved",
                "notes": None,
                "created_at": fx.ts(d_i, 7), "updated_at": fx.ts(d_i, 8),
                "store_name": "Store", "warehouse_name": "Warehouse",
                "line_items": "5",
            })
            for k in range(5):
                soi.append({
                    "item_id": f"SOI{oid}{k}", "order_id": oid,
                    "product_id": prod_ids[(j * 5 + k) % N_PRODUCTS],
                    "quantity_requested": "10", "quantity_approved": "10", "notes": None,
                })
    # ---- the IN-FLIGHT store order (t_489e478a) --------------------------
    # One store order that is still `approved`: the warehouse pick pass has not
    # run yet, so fulfillment.orders holds NO row for it. That is the source's
    # contract, not an ingest defect — fulfillment.process_pending_orders
    # creates the fulfillment row and moves the store order to `picking` in the
    # same pass — and it is the state an ingest cut lands in whenever it runs
    # inside the generator's ordering hour: on test/107 2026-12-31 the three
    # `not_null` tests on fulfillment_id failed 3 rows (6 -> 3 -> 3 across the
    # 00:24, 00:36 and 00:51 EST runs), each an `approved` order whose
    # fulfillment row the cut had not seen.
    # The three marts carry an in-flight allowance for `pending`/`approved`/
    # `cancelled`; every other order is still checked, so a post-pick order with
    # no fulfillment row still FAILS. This row is the control that keeps the
    # allowance honest — drop it and the allowance is never exercised; turn it
    # into a `picking` order and the test must fire.
    inflight_oid = "SOINFLIGHT"
    so.append({
        "order_id": inflight_oid, "store_location_id": loc_ids[0],
        "warehouse_location_id": loc_ids[1],
        "created_by": emp_ids[0], "order_dt": fx.ts(N_DAYS - 1, 7),
        "requested_delivery_dt": fx.ts(N_DAYS, 7), "approved_by": emp_ids[0],
        "approved_dt": fx.ts(N_DAYS - 1, 8), "status": "approved", "notes": None,
        "created_at": fx.ts(N_DAYS - 1, 7), "updated_at": fx.ts(N_DAYS - 1, 8),
        "store_name": "Store", "warehouse_name": "Warehouse",
        "line_items": "1",
    })
    soi.append({
        "item_id": f"SOI{inflight_oid}0", "order_id": inflight_oid,
        "product_id": prod_ids[0],
        "quantity_requested": "10", "quantity_approved": "10", "notes": None,
    })
    fx.write("raw_ordering", "store_orders", so)
    fx.write("raw_ordering", "store_order_items", soi)

    # ---- fulfillment.orders / items ------------------------------------
    # `status` is the SOURCE's lifecycle vocabulary, and 'completed' is not in
    # it and never was (t_c4ac3a3a; the source CHECK accepts pending / received /
    # picked / picking / packed / loaded / shipped / delivered / cancelled). This
    # fixture wrote 'completed' on every row for as long as the fixture existed,
    # which failed the accepted_values test in marts.yml and, worse, made the
    # marts' own status filters dead in CI: `fulfilled_count` (picked/packed/
    # loaded/shipped/delivered) counted 0 and the funnel's FULFILLED_PENDING_DELIVERY
    # branch could never fire.
    #
    # The value is now DERIVED from the fixture's own data rather than picked:
    # the transport section below puts fo[d_i*3 + j] on a load and every load is
    # 'delivered' (departed, arrived), so those fulfillments are 'delivered'; the
    # rest finished their pick but never got a truck, which is 'packed'. Both are
    # legal source states, and both funnel branches are exercised.
    on_load = {d_i * 3 + j for d_i in range(N_DAYS) for j in range(3)}
    fo, foi = [], []
    for d_i, d in enumerate(fx.dates):
        for j in range(4):
            fid = f"FO{d_i:03d}{j:02d}"
            # 'delivered' requires the load to have arrived, 'packed' is the
            # pick-finished, no-truck state the source writes for the rest.
            status = "delivered" if (d_i * 4 + j) in on_load else "packed"
            source_order = so[(d_i * 4 + j) % len(so)]["order_id"]
            fo.append({
                "fulfillment_id": fid, "store_order_id": source_order,
                "warehouse_location_id": loc_ids[(j + 1) % N_LOCATIONS],
                "assigned_to": emp_ids[(j + 2) % N_EMPLOYEES], "status": status,
                "started_at": fx.ts(d_i, 9), "completed_at": fx.ts(d_i, 11),
                "created_at": fx.ts(d_i, 8), "warehouse_name": "Warehouse",
                "assigned_to_name": "Emp", "lines_picked": "5",
            })
            for k in range(5):
                foi.append({
                    "item_id": f"FOI{fid}{k}", "fulfillment_id": fid,
                    "product_id": prod_ids[(j * 5 + k) % N_PRODUCTS],
                    "quantity_requested": "10", "quantity_picked": "10",
                    "pick_status": "picked",
                })
    fx.write("raw_fulfillment", "orders", fo)
    fx.write("raw_fulfillment", "items", foi)

    # ---- transport ------------------------------------------------------
    fx.write("raw_transport", "trucks", [
        {"truck_id": t, "license_plate": f"PL{i:02d}", "make": "Freightliner",
         "model": "M2", "year": "2020", "capacity_pallets": "20", "is_active": "true"}
        for i, t in enumerate(trk_ids)
    ])
    loads, load_items = [], []
    li = 0
    for d_i, d in enumerate(fx.dates):
        for j in range(3):
            lid = f"LD{d_i:03d}{j:02d}"
            loads.append({
                "load_id": lid, "truck_id": trk_ids[j % N_TRUCKS],
                "driver_id": emp_ids[(j + 4) % N_EMPLOYEES],
                "warehouse_location_id": loc_ids[(j + 1) % N_LOCATIONS],
                "destination_location_id": loc_ids[j % N_LOCATIONS],
                "status": "delivered", "departed_at": fx.ts(d_i, 6),
                "arrived_at": fx.ts(d_i, 10), "created_at": fx.ts(d_i, 5),
                "license_plate": f"PL{j:02d}", "driver": "Emp",
                "from_warehouse": "Warehouse", "to_store": "Store",
                "distance_miles": "42", "route_cost": "180",
            })
            # Exactly ONE load_item per load, pointing at a store order no other
            # load_item points at. mart_supply_chain_summary is "one row per
            # store order" and reaches its grain by LEFT JOINing this table, so
            # three load_items for one order_id fans the mart out to three rows
            # and fails its `unique(order_id)` test (measured: 90 offending rows
            # when each load carried three). Indices d_i*3+j run 0..89 with no
            # wrap against 120 store orders, so each order is referenced once.
            li += 1
            load_items.append({
                "item_id": f"LI{li:07d}", "load_id": lid,
                "fulfillment_id": fo[(d_i * 3 + j) % len(fo)]["fulfillment_id"],
                "store_order_id": so[(d_i * 3 + j) % len(so)]["order_id"],
            })
    fx.write("raw_transport", "loads", loads)
    fx.write("raw_transport", "load_items", load_items)

    # ---- inv.stock_levels / receipts / shrinkage -----------------------
    stock = []
    for i, pid in enumerate(prod_ids):
        for lid in loc_ids[:3]:
            stock.append({
                "stock_id": f"STK{pid}{lid}", "product_id": pid, "location_id": lid,
                "product_name": f"Product {i:04d}", "category": f"Cat{i % 8}",
                # never negative: assert_no_negative_stock
                "quantity_on_hand": str(50 + (i % 40)), "quantity_reserved": "0",
                "quantity_available": str(50 + (i % 40)), "reorder_point": "10",
                "reorder_qty": "30", "last_updated": f"{fx.day(0)} 00:00:00",
            })
    fx.write("raw_inv", "stock_levels", stock)

    receipts, receipt_items = [], []
    for d_i, d in enumerate(fx.dates):
        for j in range(2):
            rid = f"RC{d_i:03d}{j:02d}"
            receipts.append({
                "receipt_id": rid, "load_id": loads[(d_i * 3 + j) % len(loads)]["load_id"],
                "location_id": loc_ids[j % N_LOCATIONS], "received_dt": fx.ts(d_i, 8),
                "supplier_name": "Acme", "po_number": f"PO{d_i:03d}",
                "total_cost": "1200.00", "line_items": "4",
            })
            for k in range(4):
                pid = prod_ids[(j * 4 + k) % N_PRODUCTS]
                receipt_items.append({
                    "receipt_item_id": f"RCI{rid}{k}", "receipt_id": rid,
                    "product_id": pid, "product_name": f"Product {prod_ids.index(pid):04d}",
                    "category": f"Cat{prod_ids.index(pid) % 8}", "quantity": "20",
                    "unit_cost": f"{round(base_prices[pid] * 0.6, 2)}",
                    "line_total": f"{round(base_prices[pid] * 0.6 * 20, 2)}",
                    "received_dt": fx.ts(d_i, 8), "supplier_name": "Acme",
                    "location_id": loc_ids[j % N_LOCATIONS],
                })
    fx.write("raw_inv", "receipts", receipts)
    fx.write("raw_inv", "receipt_items", receipt_items)

    shrink = []
    for d_i, d in enumerate(fx.dates):
        for j in range(5):
            pid = prod_ids[(d_i * 5 + j) % N_PRODUCTS]
            shrink.append({
                "shrinkage_id": f"SHR{d_i:03d}{j:02d}", "product_id": pid,
                "location_id": loc_ids[j % N_LOCATIONS], "quantity": "1",
                "reason": "spoilage", "estimated_cost": "3.50",
                "recorded_at": fx.ts(d_i, 22), "recorded_by": emp_ids[j % N_EMPLOYEES],
            })
    fx.write("raw_inv", "shrinkage_events", shrink)


def main() -> int:
    args = parse_args()
    anchor = args.anchor_date
    if anchor is None:
        import datetime as dt
        anchor = dt.date.today().isoformat()
    fx = Fixture(anchor)

    header = [
        "-- GENERATED by ci/generate_raw_fixture.py -- do not edit.",
        "-- Throwaway raw landzone for the CI dbt build (t_08134a54).",
        f"-- anchor_date: {anchor}",
        "",
        "create schema if not exists staging;",
        "create schema if not exists mart;",
        "create schema if not exists intermediate;",
    ]
    build(fx)
    # Whatever the contract declares that build() had no rows for still gets a
    # table, so the fixture matches ci/raw_columns.py exactly.
    fx.emit_missing()
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text("\n".join(header + fx.out) + "\n")
    print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())