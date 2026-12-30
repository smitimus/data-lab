{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs marts, so it must run AFTER run_marts. Untagged, eager
-- indirect selection pulls it into the staging test task and compares fresh
-- staging against the previous mart build (same note as
-- assert_vendor_performance_is_measurable.sql).

-- assert_returns_marts_reconcile (t_28a1142a)
--
-- Binds the two returns marts back to the staging feeds they aggregate:
--
--   1. mart_returns_analysis totals (refund_amount, returned_units,
--      return_line_count) equal stg_pos_return_items' totals — the FULL OUTER
--      JOIN with sales must not drop a return cell or a return line, and the
--      inner join to stg_pos_products must not silently lose an unresolved
--      product (the staging `relationships` tests assert every product
--      resolves; this catches a mart that stopped agreeing).
--   2. mart_returns_analysis' row-level refund_rate_pct is the documented
--      formula on every row, and NULL exactly where the denominator is 0.
--   3. mart_department_returns totals equal the staging totals on BOTH sides —
--      refunds AND net_sales_revenue/units_sold — so a department left off the
--      spine or a fan-out join cannot hide.
--   4. the two marts agree per department on refund_amount, returned_units and
--      restocked_units (same staging rows, two grains).
--   5. mart_department_returns' rate columns are the documented formulas, and
--      restocked_units never exceeds returned_units.
--   6. no measure is negative.
--
-- Returns offending rows; a passing test returns 0 rows.

with analysis as (

    select * from {{ ref('mart_returns_analysis') }}

),

by_department as (

    select * from {{ ref('mart_department_returns') }}

),

stg_items as (

    select
        count(*)                                    as return_line_count,
        sum(quantity)                               as returned_units,
        sum(refund_amount)                          as refund_amount,
        sum(case when r.is_restocked then ri.quantity else 0 end)
                                                    as restocked_units
    from {{ ref('stg_pos_return_items') }} ri
    join {{ ref('stg_pos_returns') }} r on r.return_id = ri.return_id

),

stg_sales as (

    select
        sum(ti.quantity)                            as units_sold,
        sum(ti.line_total)                          as net_sales_revenue
    from {{ ref('stg_pos_transaction_items') }} ti
    join {{ ref('stg_pos_transactions') }} t on t.transaction_id = ti.transaction_id

),

analysis_totals as (

    select
        sum(refund_amount)                          as refund_amount,
        sum(returned_units)                         as returned_units,
        sum(return_line_count)                      as return_line_count,
        sum(restocked_units)                        as restocked_units,
        sum(net_sales_revenue)                      as net_sales_revenue,
        sum(units_sold)                             as units_sold
    from analysis

),

dept_totals as (

    select
        sum(refund_amount)                          as refund_amount,
        sum(returned_units)                         as returned_units,
        sum(restocked_units)                        as restocked_units,
        sum(net_sales_revenue)                      as net_sales_revenue,
        sum(units_sold)                             as units_sold
    from by_department

)

-- 1. mart_returns_analysis vs staging returns.
select
    'analysis_vs_staging'                                  as failure_kind,
    'returns'                                              as context_a,
    abs(a.refund_amount - s.refund_amount)::text           as context_b,
    'mart_returns_analysis refund_amount must equal stg_pos_return_items refund_amount'
                                                           as detail
from analysis_totals a, stg_items s
where abs(a.refund_amount - s.refund_amount) > 0.01

union all

select
    'analysis_vs_staging',
    'returned_units',
    abs(a.returned_units - s.returned_units)::text,
    'mart_returns_analysis returned_units must equal stg_pos_return_items quantity'
from analysis_totals a, stg_items s
where abs(a.returned_units - s.returned_units) > 0.01

union all

select
    'analysis_vs_staging',
    'return_line_count',
    abs(a.return_line_count - s.return_line_count)::text,
    'mart_returns_analysis return_line_count must equal the staged return line count'
from analysis_totals a, stg_items s
where a.return_line_count <> s.return_line_count

-- 2. Row-level rate identity on the daily mart.
union all

select
    'analysis_rate_mismatch',
    return_date::text || '|' || coalesce(location_id, '') || '|' || coalesce(department_id, ''),
    coalesce(refund_rate_pct::text, 'NULL'),
    'refund_rate_pct must equal round(refund_amount / net_sales_revenue * 100, 2) when net_sales_revenue > 0'
from analysis
where net_sales_revenue > 0
  and (refund_rate_pct is null
       or abs(refund_rate_pct - round(refund_amount / net_sales_revenue * 100, 2)) > 0.01)

union all

select
    'analysis_rate_not_null_on_zero_sales',
    return_date::text || '|' || coalesce(location_id, '') || '|' || coalesce(department_id, ''),
    refund_rate_pct::text,
    'refund_rate_pct must be NULL when the cell has no net sales (never a 0/0 value)'
from analysis
where net_sales_revenue = 0
  and refund_rate_pct is not null

-- 3. mart_department_returns vs staging, both sides.
union all

select
    'department_vs_staging',
    'refunds',
    abs(d.refund_amount - s.refund_amount)::text,
    'mart_department_returns refund_amount must equal stg_pos_return_items refund_amount'
from dept_totals d, stg_items s
where abs(d.refund_amount - s.refund_amount) > 0.01

union all

select
    'department_vs_staging',
    'net_sales_revenue',
    abs(d.net_sales_revenue - s.net_sales_revenue)::text,
    'mart_department_returns net_sales_revenue must equal the staged net sales lines'
from dept_totals d, stg_sales s
where abs(d.net_sales_revenue - s.net_sales_revenue) > 0.5

union all

select
    'department_vs_staging',
    'units_sold',
    abs(d.units_sold - s.units_sold)::text,
    'mart_department_returns units_sold must equal the staged sales quantity'
from dept_totals d, stg_sales s
where abs(d.units_sold - s.units_sold) > 0.01

-- 4. Cross-mart agreement per department.
union all

select
    'marts_disagree_per_department',
    coalesce(a.department_id, d.department_id),
    abs(a.refund_amount - d.refund_amount)::text,
    'per-department refund_amount must agree between mart_returns_analysis and mart_department_returns'
from (
    select department_id,
           sum(refund_amount) as refund_amount,
           sum(returned_units) as returned_units,
           sum(restocked_units) as restocked_units
    from analysis
    group by 1
) a
full outer join (
    select department_id, refund_amount, returned_units, restocked_units
    from by_department
) d on d.department_id = a.department_id
where abs(coalesce(a.refund_amount, 0) - coalesce(d.refund_amount, 0)) > 0.01
   or abs(coalesce(a.returned_units, 0) - coalesce(d.returned_units, 0)) > 0.01
   or abs(coalesce(a.restocked_units, 0) - coalesce(d.restocked_units, 0)) > 0.01

-- 5. Department rate columns are the documented formulas.
union all

select
    'department_rate_mismatch',
    department_id,
    coalesce(refund_rate_pct::text, 'NULL'),
    'department refund_rate_pct must equal round(refund_amount / net_sales_revenue * 100, 2)'
from by_department
where net_sales_revenue > 0
  and (refund_rate_pct is null
       or abs(refund_rate_pct - round(refund_amount / net_sales_revenue * 100, 2)) > 0.01)

union all

select
    'department_rate_mismatch',
    department_id,
    coalesce(return_unit_rate_pct::text, 'NULL'),
    'department return_unit_rate_pct must equal round(returned_units / units_sold * 100, 2)'
from by_department
where units_sold > 0
  and (return_unit_rate_pct is null
       or abs(return_unit_rate_pct - round(returned_units / units_sold * 100, 2)) > 0.01)

union all

select
    'department_rate_mismatch',
    department_id,
    coalesce(restock_rate_pct::text, 'NULL'),
    'department restock_rate_pct must equal round(restocked_units / returned_units * 100, 1)'
from by_department
where returned_units > 0
  and (restock_rate_pct is null
       or abs(restock_rate_pct - round(restocked_units / returned_units * 100, 1)) > 0.05)

union all

select
    'restocked_exceeds_returned',
    department_id,
    (restocked_units - returned_units)::text,
    'restocked_units cannot exceed returned_units'
from by_department
where restocked_units > returned_units + 0.01

-- 6. Negative measures on either mart.
union all

select
    'negative_measure_daily',
    return_date::text || '|' || coalesce(location_id, '') || '|' || coalesce(department_id, ''),
    'daily',
    'no measure on mart_returns_analysis may be negative'
from analysis
where return_count < 0 or return_line_count < 0 or returned_units < 0
   or restocked_units < 0 or refund_amount < 0 or transaction_count < 0
   or units_sold < 0 or net_sales_revenue < 0

union all

select
    'negative_measure_department',
    department_id,
    'department',
    'no measure on mart_department_returns may be negative'
from by_department
where return_count < 0 or return_line_count < 0 or returned_units < 0
   or restocked_units < 0 or refund_amount < 0 or transaction_count < 0
   or units_sold < 0 or net_sales_revenue < 0
