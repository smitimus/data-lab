-- All-time return rate per department (t_28a1142a).
--
-- One row per department_id. This is the COHORT-LEVEL return read: every
-- refunded item ever recorded against the department over every net sales line
-- ever recorded for it, so `refund_rate_pct` is the true weighted share — the
-- ratio a per-row AVG over mart_returns_analysis can never reproduce because a
-- daily cell carries no sales weight.
--
-- `refund_amount` is the item-level refund (stg_pos_return_items), which
-- reconciles to the header refund (stg_pos_returns) — see
-- tests/assert_returns_reconcile.sql at staging and
-- tests/assert_returns_marts_reconcile.sql at the mart.
-- `net_sales_revenue` is sum(transaction_items.line_total) — NET of the line
-- discount, so the denominator is what the customer paid, not shelf price.
--
-- Departments are the spine (stg_pos_departments) so a department with no
-- returns or no sales still appears with a 0 numerator and a NULL rate
-- (nullif, never a 0/0-to-zero fabrication).
--
-- Measures are left UNROUNDED so their sums reconcile exactly to the staging
-- feeds and to mart_returns_analysis; only the angle-style rates are rounded.

with returns as (
    select
        p.department_id,
        count(distinct r.return_id)                               as return_count,
        count(*)                                                  as return_line_count,
        sum(ri.quantity)                                          as returned_units,
        sum(case when r.is_restocked then ri.quantity else 0 end) as restocked_units,
        sum(ri.refund_amount)                                     as refund_amount
    from {{ ref('stg_pos_returns') }} r
    join {{ ref('stg_pos_return_items') }} ri
      on ri.return_id = r.return_id
    join {{ ref('stg_pos_products') }} p
      on p.product_id = ri.product_id
    group by 1
),

sales as (
    select
        ti.department_id,
        count(distinct t.transaction_id) as transaction_count,
        sum(ti.quantity)                 as units_sold,
        sum(ti.line_total)               as net_sales_revenue
    from {{ ref('stg_pos_transaction_items') }} ti
    join {{ ref('stg_pos_transactions') }} t
      on t.transaction_id = ti.transaction_id
    group by 1
),

joined as (
    select
        d.department_id,
        d.department_name,
        coalesce(s.transaction_count, 0)   as transaction_count,
        coalesce(s.units_sold, 0)          as units_sold,
        coalesce(s.net_sales_revenue, 0)   as net_sales_revenue,
        coalesce(r.return_count, 0)        as return_count,
        coalesce(r.return_line_count, 0)   as return_line_count,
        coalesce(r.returned_units, 0)      as returned_units,
        coalesce(r.restocked_units, 0)     as restocked_units,
        coalesce(r.refund_amount, 0)       as refund_amount
    from {{ ref('stg_pos_departments') }} d
    left join returns r on r.department_id = d.department_id
    left join sales s   on s.department_id = d.department_id
)

select
    j.department_id,
    j.department_name,
    j.transaction_count,
    j.units_sold,
    j.net_sales_revenue,
    j.return_count,
    j.return_line_count,
    j.returned_units,
    j.restocked_units,
    j.refund_amount,
    -- Rates of one row's own values, so the published row satisfies each
    -- identity exactly (assert_returns_marts_reconcile.sql).
    round(
        j.refund_amount::numeric
        / nullif(j.net_sales_revenue, 0) * 100,
        2
    )                                                   as refund_rate_pct,
    round(
        j.returned_units::numeric
        / nullif(j.units_sold, 0) * 100,
        2
    )                                                   as return_unit_rate_pct,
    round(
        j.restocked_units::numeric
        / nullif(j.returned_units, 0) * 100,
        1
    )                                                   as restock_rate_pct
from joined j
