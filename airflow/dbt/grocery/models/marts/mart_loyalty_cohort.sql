-- Loyalty program: member tier distribution, point accumulation, tier upgrade activity
-- Grain: one row per member_id (PK). Source: stg_pos_loyalty_members,
-- stg_pos_loyalty_point_transactions, stg_pos_transactions.
--
-- WHY EACH INPUT IS AGGREGATED TO MEMBER GRAIN BEFORE IT IS JOINED (t_fd20999f)
-- This used to LEFT JOIN both joined inputs into ONE group by: the point-event
-- ledger (stg_pos_loyalty_point_transactions, one row per POINT EVENT) beside the
-- POS transactions (one row per TRANSACTION). Those are two independent
-- populations, so the join is a cartesian product within each member: a member
-- with T transactions and P point events produced T*P rows, and every aggregate in
-- that group by that is not duplicate-invariant was multiplied by P.
--
-- Measured on current staging (CT107, 2026-10-04, 5,499 members, avg 30.5 point
-- events per member, max 69), this model published:
--
--     total_spend             84,801,379.99  vs     2,467,318.73 real   34.4x
--     lifetime_points_earned  97,468,265     vs     2,772,430   real   35.2x
--     tier_upgrades           45,779         vs     1,441       real   31.8x
--
-- The proof that this is the join and not a stale layer: count(distinct ...), avg,
-- min and max are all invariant under row duplication, and the invariant columns
-- were BIT-IDENTICAL between the two formulations (sum of total_transactions 34,444
-- both ways, sum of avg_transaction_value 80,969.10 both ways). Only the
-- non-invariant columns moved. mart_loyalty_rfm is the independent control -- it
-- pre-aggregated to member grain and therefore could not fan out -- and the fixed
-- model reconciles to rfm.monetary per member with zero disagreements.
--
-- So this is a RECONCILIATION to the transaction-derived truth, not a redefinition
-- of what lifetime spend means: total_spend was always meant to be the member's POS
-- spend, which is exactly what mart_loyalty_rfm.monetary computes from the same
-- transactions alone. The point ledger is a separate population -- it carries the
-- tier history, not the money -- and the two are deliberately not netted.
--
-- The same shape is asserted in tests/assert_loyalty_cohort_spend_reconciles.sql.
with members as (
    select * from {{ ref('stg_pos_loyalty_members') }}
),

point_txns as (
    select * from {{ ref('stg_pos_loyalty_point_transactions') }}
),

transactions as (
    select
        transaction_id,
        member_id,
        transaction_date    as sale_date,
        total
    from {{ ref('stg_pos_transactions') }}
    where member_id is not null
),

-- One row per member_id. Aggregating HERE, not after the join, is what makes the
-- fan-out impossible rather than merely absent today.
member_txns as (
    select
        member_id,
        count(distinct transaction_id)    as total_transactions,
        sum(total)                        as total_spend,
        min(sale_date)                    as first_purchase_date,
        max(sale_date)                    as last_purchase_date
    from transactions
    group by member_id
),

member_points as (
    select
        member_id,
        sum(points_earned)                             as lifetime_points_earned,
        count(*) filter (where tier_changed)           as tier_upgrades
    from point_txns
    group by member_id
),

-- Member lifetime stats
member_stats as (
    select
        m.member_id,
        m.first_name,
        m.last_name,
        m.email,
        m.tier                                              as loyalty_tier,
        m.points_balance,
        m.signup_date,
        -- coalesce(..., 0), not the raw LEFT JOIN miss: a count aggregate can
        -- never be NULL, so the pre-fix model reported 0 for a member with no
        -- transaction and these columns must keep saying 0 rather than flipping
        -- to NULL. Same convention as mart_loyalty_rfm's coalesce(frequency, 0).
        coalesce(t.total_transactions, 0)                 as total_transactions,
        t.total_spend::numeric(14,2)                      as total_spend,
        -- Derived from the two figures above instead of avg(t.total): the mean is
        -- over the member's OWN transactions, which is what the pre-fix avg
        -- computed too (duplication within a member is uniform, so it survived
        -- the fan-out unchanged -- verified 0 per-member differences). Deriving
        -- it here means it can never again be read off a duplicated set.
        (t.total_spend / nullif(t.total_transactions, 0))::numeric(10,2)
                                                        as avg_transaction_value,
        t.first_purchase_date,
        t.last_purchase_date,
        -- NO coalesce here, and that is deliberate (t_b3f95161). The pre-fix model
        -- published NULL for lifetime_points_earned on a member with no point
        -- events -- sum(pt.points_earned) over a single all-NULL joined row is NULL
        -- -- and that is the DEPLOYED, PUBLISHED contract. Measured on CT107 before
        -- this fix: 4,362 of 5,499 members read NULL here and 0 read 0. A coalesce
        -- would flip all 4,362 to 0 as a SIDE EFFECT of fixing a fan-out: a second
        -- semantic change, to a second column, which this fix is not for. Note the
        -- asymmetry with the two coalesces above: those read 0 before and stay 0;
        -- this one read NULL and stays NULL.
        --
        -- Why NULL is right rather than merely convenient: the 4,362 members with
        -- no transaction have zero point events too -- the transaction-bearing and
        -- point-event-bearing populations are the SAME 1,137 members, with no
        -- partial overlap. So no member lost points to the join, and NULL says
        -- "the ledger has nothing to say about this member" where 0 would assert a
        -- measured zero.
        p.lifetime_points_earned                          as lifetime_points_earned,
        coalesce(p.tier_upgrades, 0)                      as tier_upgrades
    from members m
    left join member_txns   t on t.member_id = m.member_id
    left join member_points p on p.member_id = m.member_id
),

-- Tier distribution summary
tier_summary as (
    select
        loyalty_tier,
        count(*)                                as member_count,
        avg(points_balance)::numeric(10,1)      as avg_points_balance,
        avg(total_spend)::numeric(12,2)         as avg_lifetime_spend,
        avg(total_transactions)::numeric(8,1)   as avg_transactions
    from member_stats
    group by loyalty_tier
)

select
    ms.*,
    ts.member_count                             as tier_total_members,
    ts.avg_lifetime_spend                       as tier_avg_spend
from member_stats ms
left join tier_summary ts on ts.loyalty_tier = ms.loyalty_tier
order by ms.points_balance desc
