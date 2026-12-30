-- Returns vs sales by day, store, department and category (t_28a1142a).
--
-- One row per (return_date, location_id, department_id, category).
--
-- The returns side is attributed on the return's OWN date: the header carries
-- return_dt / location_id / refund_amount, the item lines carry quantity and
-- the item-level refund, and the product gives department + category. The
-- item-level refunds reconcile to the header refunds (sum(return_items.
-- refund_amount) == sum(returns.refund_amount); asserted by
-- tests/assert_returns_reconcile.sql at staging and
-- tests/assert_returns_marts_reconcile.sql at the mart).
--
-- The sales side is the SAME store / department / category on the SAME calendar
-- day, so `refund_rate_pct` reads "value refunded that day as a share of that
-- day's net sales". Returns are credited 2-14 days after the original sale
-- (measured on test/107, 2026-12-30), so this is a same-day ACTIVITY ratio, not
-- a cohort return rate: a day's refunds come from sales of the preceding two
-- weeks. The all-time cohort ratio per department lives in
-- mart_department_returns.
--
-- FULL OUTER JOIN on the four grain keys: a day a store/department/category
-- refunded with no sale in the same cell, and a sale cell with no returns, are
-- both real rows. Dropping either would make a zero-refund cell
-- indistinguishable from missing data and hide the sales denominator.
--
-- Measures are left UNROUNDED so their sums reconcile exactly to the staging
-- feeds (assert_returns_marts_reconcile.sql); only the ratio is rounded.
-- `restocked_units` is the returned quantity on returns the store put back on
-- the shelf (is_restocked); `return_count` is DISTINCT returns touching the
-- cell, so it can repeat one return across cells when that return's items span
-- departments. `return_line_count` is the additive line count.

with returns as (
    select
        r.return_date,
        r.location_id,
        p.department_id,
        p.category,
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
    group by 1, 2, 3, 4
),

sales as (
    select
        t.transaction_date,
        t.location_id,
        ti.department_id,
        ti.category,
        count(distinct t.transaction_id) as transaction_count,
        sum(ti.quantity)                 as units_sold,
        sum(ti.line_total)               as net_sales_revenue
    from {{ ref('stg_pos_transaction_items') }} ti
    join {{ ref('stg_pos_transactions') }} t
      on t.transaction_id = ti.transaction_id
    group by 1, 2, 3, 4
),

joined as (
    select
        coalesce(r.return_date, s.transaction_date) as return_date,
        coalesce(r.location_id, s.location_id)      as location_id,
        coalesce(r.department_id, s.department_id)  as department_id,
        coalesce(r.category, s.category)            as category,
        coalesce(r.return_count, 0)                 as return_count,
        coalesce(r.return_line_count, 0)            as return_line_count,
        coalesce(r.returned_units, 0)               as returned_units,
        coalesce(r.restocked_units, 0)              as restocked_units,
        coalesce(r.refund_amount, 0)                as refund_amount,
        coalesce(s.transaction_count, 0)            as transaction_count,
        coalesce(s.units_sold, 0)                   as units_sold,
        coalesce(s.net_sales_revenue, 0)            as net_sales_revenue
    from returns r
    full outer join sales s
      on s.transaction_date = r.return_date
     and s.location_id      = r.location_id
     and s.department_id    = r.department_id
     and s.category         = r.category
)

select
    j.return_date,
    j.location_id,
    l.location_name,
    j.department_id,
    d.department_name,
    j.category,
    j.return_count,
    j.return_line_count,
    j.returned_units,
    j.restocked_units,
    j.refund_amount,
    j.transaction_count,
    j.units_sold,
    j.net_sales_revenue,
    -- The day-cell ratio: value refunded that day / that day's net sales. NULL
    -- (never 0) when the cell has no sales. A ratio of one row's own values, so
    -- the published row satisfies the identity exactly
    -- (assert_returns_marts_reconcile.sql).
    round(
        j.refund_amount::numeric
        / nullif(j.net_sales_revenue, 0) * 100,
        2
    )                                           as refund_rate_pct
from joined j
left join {{ ref('stg_locations') }} l
  on l.location_id = j.location_id
left join {{ ref('stg_pos_departments') }} d
  on d.department_id = j.department_id
