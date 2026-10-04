{{ config(severity='error', tags=['post_marts']) }}

-- The two online marts must share ONE grain (t_93880d32).
--
-- `mart_online_channel_daily` and `mart_online_fulfillment` are both
-- (order_date, location_id, fulfillment_type) and both are built from the same
-- order set with the same channel filter. They are separate tables because
-- volume/money and duration/SLA are different questions — but a consumer is
-- entitled to join them row for row, and that only holds if the grain really is
-- identical.
--
-- The failure this catches is specific rather than generic: `mart_online_fulfillment`
-- resolves a channel-specific promise and COULD drift out of alignment with the
-- daily mart (a channel added to one and not the other would double or drop
-- rows), and nothing else in the project compares the two. Comparing row counts
-- is the cheapest check that proves the join will not fan out — a fan-out would
-- make `orders_placed` disagree with `orders_attempted` on the same joined row.
--
-- Compared as (grain key → row count) rather than as bare counts, so a total
-- that happens to match while the KEYS differ still fails.
--
-- Returns rows on failure. A passing test returns 0 rows.

with daily as (
    select order_date, location_id, fulfillment_type, count(*) as n
    from {{ ref('mart_online_channel_daily') }}
    group by 1, 2, 3
),

fulfilment as (
    select order_date, location_id, fulfillment_type, count(*) as n
    from {{ ref('mart_online_fulfillment') }}
    group by 1, 2, 3
)

select
    coalesce(d.order_date, f.order_date)      as order_date,
    coalesce(d.location_id, f.location_id)    as location_id,
    coalesce(d.fulfillment_type, f.fulfillment_type) as fulfillment_type,
    d.n                                      as daily_rows,
    f.n                                      as fulfilment_rows,
    'grain_mismatch'                         as failure_mode
from daily d
full outer join fulfilment f
    on  f.order_date       = d.order_date
    and f.location_id      = d.location_id
    and f.fulfillment_type = d.fulfillment_type
where d.order_date is null
   or f.order_date is null
   or d.n <> f.n