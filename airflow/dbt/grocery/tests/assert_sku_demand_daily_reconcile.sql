{{ config(severity='error') }}

-- The demand ledger splits to the request: requested = fulfilled + lost, per
-- store-SKU-day. The source enforces it (`sku_demand_quantities_balance` plus
-- `sku_demand_nonneg`), so this is the dbt-side mirror.
--
-- `requested_units >= fulfilled_units` is asserted separately even though the
-- subtraction implies it, because the two failures mean different things: a
-- ledger that over-reports fulfilment has a negative lost_units (the stockout
-- rows say the shelf was short and the ledger says it was not — a contradiction
-- BETWEEN the two new tables, which this pair of tests is what surfaces), while
-- a ledger that loses more than it was asked for is a corrupted total.
--
-- Tolerance 0.001, same scale as the source's NUMERIC(12,3) and the
-- generator's round(..., 3). The adds are commutative and each contribution is
-- rounded once, so the invariant holds exactly.
--
-- Empty model -> zero rows -> pass (see stg_inv_sku_demand_daily.sql).

select
    location_id,
    product_id,
    demand_date,
    requested_units,
    fulfilled_units,
    lost_units,
    lost_value,
    line_count,
    round((fulfilled_units + lost_units) - requested_units, 6) as split_residual
from {{ ref('stg_inv_sku_demand_daily') }}
where abs((fulfilled_units + lost_units) - requested_units) > 0.001
   or requested_units < 0
   or fulfilled_units < 0
   or lost_units < 0
   or fulfilled_units > requested_units
   or line_count < 0