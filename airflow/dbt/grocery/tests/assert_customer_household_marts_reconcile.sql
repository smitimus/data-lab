{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs marts, so it must run AFTER run_marts. Untagged, eager
-- indirect selection pulls it into the staging test task and compares fresh
-- staging against the previous mart build (same note as
-- assert_returns_marts_reconcile.sql).

-- assert_customer_household_marts_reconcile (t_6dbe206b)
--
-- Binds the two household marts back to the intermediate they aggregate:
--
--   1. KEY SETS both ways — the segments in mart_customer_segment_penetration
--      are exactly the segments with households in int_customer_household, and
--      the household_size bands in mart_customer_household_size_profile are
--      exactly the bands the intermediate holds. A dropped group or a fabricated
--      one (the six-zero-rows failure the intermediate is built to avoid) is
--      reported per key.
--   2. TOTALS — per segment and per size, every unrounded measure published
--      (household_count, active_household_count, transaction_count,
--      lifetime_spend, and unprogrammed_people on the size mart) equals the
--      intermediate's own aggregate for that key. Catches a fan-out join, a
--      dropped household, or a spend that stopped reconciling.
--   3. RATIOS — every published ratio is the documented formula on the
--      intermediate's values (household_share_pct, active_household_pct,
--      spend_share_pct, avg_household_spend, avg_basket_value,
--      avg_transactions_per_household, avg_household_size, avg_loyalty_cards),
--      and active_household_count never exceeds household_count.
--   4. CROSS-MART — the two marts agree on the universe totals (households,
--      active households, transactions, spend): the same intermediate viewed at
--      two grains must not disagree.
--   5. DEGRADED SLOT — an EMPTY int_customer_household (source predates verisim
--      t_2ffb43a0) means both marts hold ZERO rows, never a row of zeroes.
--   6. NULL CONTRACT — avg_basket_value is NULL exactly where transaction_count
--      is 0 (nullif denominator), never a 0/0-to-zero fabrication.
--
-- Returns offending rows; a passing test returns 0 rows.

with households as (

    select
        segment,
        household_size,
        loyalty_member_count,
        transaction_count,
        lifetime_spend,
        has_attributed_activity
    from {{ ref('int_customer_household') }}

),

by_segment as (

    select * from {{ ref('mart_customer_segment_penetration') }}

),

by_size as (

    select * from {{ ref('mart_customer_household_size_profile') }}

),

int_by_segment as (

    select
        segment,
        count(*)                                        as household_count,
        count(*) filter (where has_attributed_activity) as active_household_count,
        sum(transaction_count)                          as transaction_count,
        sum(household_size)                             as people_count,
        sum(loyalty_member_count)                       as loyalty_cards,
        coalesce(sum(lifetime_spend), 0)                as lifetime_spend
    from households
    group by segment

),

int_by_size as (

    select
        household_size,
        count(*)                                        as household_count,
        count(*) filter (where has_attributed_activity) as active_household_count,
        sum(transaction_count)                          as transaction_count,
        sum(loyalty_member_count)                       as loyalty_cards,
        sum(household_size - loyalty_member_count)      as unprogrammed_people,
        coalesce(sum(lifetime_spend), 0)                as lifetime_spend
    from households
    group by household_size

),

segment_universe as (

    -- One row: the denominators the two share percentages divide by, read once
    -- (a window function in a WHERE clause is not allowed in Postgres).
    select
        sum(household_count) as total_households,
        sum(lifetime_spend)  as total_spend
    from int_by_segment

),

size_universe as (

    select
        sum(household_count) as total_households
    from int_by_size

)

-- 1. Key sets, both directions.
select
    'segment_in_mart_without_households'                    as failure_kind,
    b.segment                                               as offending_id,
    cast(b.household_count as text)                         as context_a,
    'mart_customer_segment_penetration holds a segment int_customer_household has no households for'
                                                            as detail
from by_segment b
left join int_by_segment i on i.segment = b.segment
where i.segment is null

union all

select
    'segment_households_without_mart_row',
    i.segment,
    cast(i.household_count as text),
    'int_customer_household has households for a segment the penetration mart dropped'
from int_by_segment i
left join by_segment b on b.segment = i.segment
where b.segment is null

union all

select
    'size_in_mart_without_households',
    cast(b.household_size as text),
    cast(b.household_count as text),
    'mart_customer_household_size_profile holds a size band int_customer_household has no households for'
from by_size b
left join int_by_size i on i.household_size = b.household_size
where i.household_size is null

union all

select
    'size_households_without_mart_row',
    cast(i.household_size as text),
    cast(i.household_count as text),
    'int_customer_household has households for a size band the profile mart dropped'
from int_by_size i
left join by_size b on b.household_size = i.household_size
where b.household_size is null

-- 2. Per-segment totals vs the intermediate.
union all

select
    'segment_measure_mismatch',
    b.segment,
    concat_ws('; ',
        case when b.household_count <> i.household_count then 'household_count' end,
        case when b.active_household_count <> i.active_household_count then 'active_household_count' end,
        case when b.transaction_count <> i.transaction_count then 'transaction_count' end,
        case when abs(b.lifetime_spend - i.lifetime_spend) > 0.01 then 'lifetime_spend' end
    ),
    'mart_customer_segment_penetration totals must equal int_customer_household for the segment'
from by_segment b
join int_by_segment i on i.segment = b.segment
where b.household_count <> i.household_count
   or b.active_household_count <> i.active_household_count
   or b.transaction_count <> i.transaction_count
   or abs(b.lifetime_spend - i.lifetime_spend) > 0.01

-- 3. Per-segment ratio identities (computed from the intermediate's own values).
union all

select
    'segment_ratio_identity',
    b.segment,
    concat_ws('; ',
        case when b.active_household_count > b.household_count then 'active_household_count>household_count' end,
        case when b.active_household_pct is distinct from
            round(i.active_household_count * 100.0 / nullif(i.household_count, 0), 1)
            then 'active_household_pct' end,
        case when b.household_share_pct is distinct from
            round(i.household_count * 100.0 / nullif(u.total_households, 0), 1)
            then 'household_share_pct' end,
        case when b.spend_share_pct is distinct from
            round(i.lifetime_spend * 100.0 / nullif(u.total_spend, 0), 1)
            then 'spend_share_pct' end,
        case when b.avg_household_spend is distinct from
            round(i.lifetime_spend / nullif(i.household_count, 0), 2)
            then 'avg_household_spend' end,
        case when b.avg_basket_value is distinct from
            round(i.lifetime_spend / nullif(i.transaction_count, 0), 2)
            then 'avg_basket_value' end,
        case when b.avg_transactions_per_household is distinct from
            round(i.transaction_count * 1.0 / nullif(i.household_count, 0), 2)
            then 'avg_transactions_per_household' end,
        case when b.avg_household_size is distinct from
            round(i.people_count * 1.0 / nullif(i.household_count, 0), 2)
            then 'avg_household_size' end,
        case when b.avg_loyalty_cards is distinct from
            round(i.loyalty_cards * 1.0 / nullif(i.household_count, 0), 2)
            then 'avg_loyalty_cards' end
    ),
    'mart_customer_segment_penetration ratios must equal their documented formulas'
from by_segment b
join int_by_segment i on i.segment = b.segment
cross join segment_universe u
where b.active_household_count > b.household_count
   or b.active_household_pct is distinct from
        round(i.active_household_count * 100.0 / nullif(i.household_count, 0), 1)
   or b.household_share_pct is distinct from
        round(i.household_count * 100.0 / nullif(u.total_households, 0), 1)
   or b.spend_share_pct is distinct from
        round(i.lifetime_spend * 100.0 / nullif(u.total_spend, 0), 1)
   or b.avg_household_spend is distinct from
        round(i.lifetime_spend / nullif(i.household_count, 0), 2)
   or b.avg_basket_value is distinct from
        round(i.lifetime_spend / nullif(i.transaction_count, 0), 2)
   or b.avg_transactions_per_household is distinct from
        round(i.transaction_count * 1.0 / nullif(i.household_count, 0), 2)
   or b.avg_household_size is distinct from
        round(i.people_count * 1.0 / nullif(i.household_count, 0), 2)
   or b.avg_loyalty_cards is distinct from
        round(i.loyalty_cards * 1.0 / nullif(i.household_count, 0), 2)

-- 2b. Per-size totals vs the intermediate.
union all

select
    'size_measure_mismatch',
    cast(b.household_size as text),
    concat_ws('; ',
        case when b.household_count <> i.household_count then 'household_count' end,
        case when b.active_household_count <> i.active_household_count then 'active_household_count' end,
        case when b.transaction_count <> i.transaction_count then 'transaction_count' end,
        case when abs(b.lifetime_spend - i.lifetime_spend) > 0.01 then 'lifetime_spend' end,
        case when b.unprogrammed_people <> i.unprogrammed_people then 'unprogrammed_people' end
    ),
    'mart_customer_household_size_profile totals must equal int_customer_household for the size band'
from by_size b
join int_by_size i on i.household_size = b.household_size
where b.household_count <> i.household_count
   or b.active_household_count <> i.active_household_count
   or b.transaction_count <> i.transaction_count
   or abs(b.lifetime_spend - i.lifetime_spend) > 0.01
   or b.unprogrammed_people <> i.unprogrammed_people

-- 3b. Per-size ratio identities.
union all

select
    'size_ratio_identity',
    cast(b.household_size as text),
    concat_ws('; ',
        case when b.active_household_count > b.household_count then 'active_household_count>household_count' end,
        case when b.household_share_pct is distinct from
            round(i.household_count * 100.0 / nullif(u.total_households, 0), 1)
            then 'household_share_pct' end,
        case when b.active_household_pct is distinct from
            round(i.active_household_count * 100.0 / nullif(i.household_count, 0), 1)
            then 'active_household_pct' end,
        case when b.avg_household_spend is distinct from
            round(i.lifetime_spend / nullif(i.household_count, 0), 2)
            then 'avg_household_spend' end,
        case when b.avg_basket_value is distinct from
            round(i.lifetime_spend / nullif(i.transaction_count, 0), 2)
            then 'avg_basket_value' end,
        case when b.avg_transactions_per_household is distinct from
            round(i.transaction_count * 1.0 / nullif(i.household_count, 0), 2)
            then 'avg_transactions_per_household' end,
        case when b.avg_loyalty_cards is distinct from
            round(i.loyalty_cards * 1.0 / nullif(i.household_count, 0), 2)
            then 'avg_loyalty_cards' end
    ),
    'mart_customer_household_size_profile ratios must equal their documented formulas'
from by_size b
join int_by_size i on i.household_size = b.household_size
cross join size_universe u
where b.active_household_count > b.household_count
   or b.household_share_pct is distinct from
        round(i.household_count * 100.0 / nullif(u.total_households, 0), 1)
   or b.active_household_pct is distinct from
        round(i.active_household_count * 100.0 / nullif(i.household_count, 0), 1)
   or b.avg_household_spend is distinct from
        round(i.lifetime_spend / nullif(i.household_count, 0), 2)
   or b.avg_basket_value is distinct from
        round(i.lifetime_spend / nullif(i.transaction_count, 0), 2)
   or b.avg_transactions_per_household is distinct from
        round(i.transaction_count * 1.0 / nullif(i.household_count, 0), 2)
   or b.avg_loyalty_cards is distinct from
        round(i.loyalty_cards * 1.0 / nullif(i.household_count, 0), 2)

-- 4. The two marts agree on the universe totals.
union all

select
    'cross_mart_total_mismatch',
    'totals',
    concat_ws('; ',
        case when s.households <> z.households then 'household_count' end,
        case when s.active_households <> z.active_households then 'active_household_count' end,
        case when s.transactions <> z.transactions then 'transaction_count' end,
        case when abs(s.spend - z.spend) > 0.01 then 'lifetime_spend' end
    ),
    'the two household marts must agree on the totals of the same intermediate'
from (
    select
        coalesce(sum(household_count), 0) as households,
        coalesce(sum(active_household_count), 0) as active_households,
        coalesce(sum(transaction_count), 0) as transactions,
        coalesce(sum(lifetime_spend), 0) as spend
    from by_segment
) s
cross join (
    select
        coalesce(sum(household_count), 0) as households,
        coalesce(sum(active_household_count), 0) as active_households,
        coalesce(sum(transaction_count), 0) as transactions,
        coalesce(sum(lifetime_spend), 0) as spend
    from by_size
) z
where s.households <> z.households
   or s.active_households <> z.active_households
   or s.transactions <> z.transactions
   or abs(s.spend - z.spend) > 0.01

-- 5. Degraded slot: an empty intermediate means both marts are empty.
union all

select
    'empty_dimension_fabricated_rows',
    'marts',
    cast((select count(*) from by_segment) + (select count(*) from by_size) as text),
    'int_customer_household is empty (pre-t_2ffb43a0 source) so both household marts must hold ZERO rows'
where (select count(*) from households) = 0
  and ((select count(*) from by_segment) <> 0 or (select count(*) from by_size) <> 0)

-- 6. NULL contract: avg_basket_value is NULL exactly where transaction_count = 0.
union all

select
    'null_contract_violation',
    b.segment,
    concat_ws('; ', cast(b.avg_basket_value as text), cast(b.transaction_count as text)),
    'segment mart: avg_basket_value must be NULL exactly when transaction_count is 0'
from by_segment b
where (b.avg_basket_value is null) <> (b.transaction_count = 0)

union all

select
    'null_contract_violation',
    cast(b.household_size as text),
    concat_ws('; ', cast(b.avg_basket_value as text), cast(b.transaction_count as text)),
    'size mart: avg_basket_value must be NULL exactly when transaction_count is 0'
from by_size b
where (b.avg_basket_value is null) <> (b.transaction_count = 0)
