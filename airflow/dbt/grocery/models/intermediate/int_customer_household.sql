-- The customer-grain model the marts hang off (verisim t_2ffb43a0).
-- Grain: ONE ROW PER HOUSEHOLD (`customer_id`).
--
-- Before this card there was no customer grain at all: `stg_pos_transactions`
-- carries `member_id`, which is a loyalty CARD, and a household holds several of
-- them. Every "customer" number in the warehouse was therefore a per-CARD number,
-- and a two-adult household counted twice — which is the wrong denominator for
-- every question the household attributes exist to answer (segment penetration,
-- household size vs basket size, an RFM cohort resolved to a person rather than
-- to a card). This model is the conformed grain those questions need.
--
-- WHY IT IS AN INTERMEDIATE AND NOT A MART. It is a join chain with no business
-- aggregation of its own: three hops, zero novel measures. Marts
-- (mart_customer_segment_penetration and friends) aggregate it; RFM cohorts and
-- basket affinity read it. Putting it in intermediate/ keeps the layer contract
-- honest — a mart is an aggregate a consumer can read, and this is the thing they
-- aggregate.
--
-- Named `int_customer_household`, not the card's `int_customer__household`: every
-- other model in this layer is `int_<subject>_<role>` with ONE underscore
-- (int_loyalty_enriched, int_hr_labor_enriched), and dbt treats a double
-- underscore as the staging source-system separator, so the two-word spelling
-- would read as a model belonging to a `customer` source system that does not
-- exist.
--
-- THE THREE-HOP JOIN, AND WHY IT IS NOT ONE HOP.
--
--   pos.transactions.member_id
--     -> pos.loyalty_members.member_id
--     -> pos.loyalty_members.customer_id   (nullable, not unique)
--     -> pos.customers.customer_id         (the household dimension)
--
-- There is deliberately NO `pos.transactions.customer_id`. Denormalising the
-- snowflake into the fact table would re-attribute every anonymous shopper — a
-- behavioural change far beyond adding a dimension — and would make the dimension
-- the same size as the fact table it was supposed to describe. Verisim's own
-- rationale is `grocery/generator/docs/cross_schema_relationship_map.md` §3a.
--
-- BOTH HOPS ARE LEFT JOINS, and that is the load-bearing decision here.
--
--   * transactions -> loyalty_members: a transaction with a member_id that is not
--     in the card table is an orphan, not a household. A POS transaction may also
--     have NO member_id at all (an anonymous shopper), which is the majority of
--     them and is not a defect.
--   * loyalty_members -> customers: a card with a NULL customer_id belongs to no
--     household — a walk-in who never signed up, or a card whose backfill has not
--     landed yet.
--
-- So the model is "households, with the transactions of the cards they hold",
-- and everything an anonymous shopper spends is OUT OF SCOPE BY CONSTRUCTION and
-- not by accident. A household grain that silently absorbed unattributed
-- transactions would be a different dimension with a different denominator, and
-- the number it produced would be defensible-looking and wrong.
--
-- WHAT AN EMPTY RESULT MUST NOT BE READ AS. On a slot whose source predates
-- t_2ffb43a0 this model holds ZERO rows, and that is load-bearing rather than
-- incidental: stg_pos_customers degrades to an empty set (its raw relation does
-- not exist) and stg_pos_loyalty_members.customer_id is a typed NULL for every
-- card, so there is no household to publish. A mart that coalesced this to one row
-- per NULL customer_id would report every anonymous shopper as ONE enormous
-- household — the single most confident wrong number a customer model can
-- produce. So the model holds zero rows, and
-- tests/assert_customer_dimension_is_not_silently_empty.sql fails the build if a
-- populated stg_pos_loyalty_members finds no households to attribute it to, which
-- is the shape a stale slot would otherwise wear as a clean one.
--
-- `dimension_present` carries the same fact onto every row: it is FALSE on a slot
-- with no customer dimension, so a mart built here can label its own output as
-- provisional rather than publishing it as a measurement. It is a constant per
-- build, not per row — that is the point.
--
-- PROSE RULE — mechanical, not stylistic. tools/check_inlist_comment_hazards.py
-- reports a `--` comment that carries an apostrophe while it sits inside a REAL
-- parenthesised SQL region, because dbt emits those comments and a quote there
-- can leak into the compiled statement. Since t_f515ef1f it counts brackets in
-- comment prose and in quoted literals as what they are — text, not nesting —
-- and its controls pin both the hazard and that silence. So header prose like
-- this block, at depth 0, is never emitted into a select list and needs no
-- bracket discipline; keep apostrophes out of comments that sit between
-- selected columns.

{{ config(materialized='table') }}

with transactions as (
    select
        transaction_id,
        member_id,
        transaction_date,
        total
    from {{ ref('stg_pos_transactions') }}
    where member_id is not null
),

cards as (
    -- The card bridge. Filtered to cards that actually reach a household, so the
    -- household LEFT JOIN below can never produce a household-less group — a
    -- group on a NULL customer_id would be the anonymous-shopper bucket this
    -- model exists to NOT be.
    select
        member_id,
        customer_id
    from {{ ref('stg_pos_loyalty_members') }}
    where customer_id is not null
),

-- The dimension, and the flag that says whether it was real. Taken from the
-- staging model rather than re-probed: it already decided this at compile time,
-- and asking twice invites the two to disagree.
households as (
    select
        customer_id,
        age_band,
        household_size,
        segment,
        loyalty_member_count,
        first_signup_date,
        source_relation_available
    from {{ ref('stg_pos_customers') }}
),

-- Transactions resolved to a household. The two-hop walk is explicit rather than
-- chained in one join so the intermediate step is legible: transactions and
-- loyalty_members both key on member_id, and the second hop is the one that can
-- lose rows (a card with no household).
card_activity as (
    select
        k.customer_id,
        t.transaction_id,
        t.transaction_date,
        t.total
    from transactions t
    join cards k on k.member_id = t.member_id
),

-- Roll the cards' transactions up to the household. Every measure here is a
-- COUNT or a SUM over real rows, so a household with no attributed transaction
-- is absent from this CTE rather than present with zeroes — and the LEFT JOIN
-- below keeps it, with NULL measures. That is the honest shape: "this household
-- exists and has spent nothing we can attribute" is different from "this
-- household does not exist", and collapsing the two would make a segment's
-- penetration look smaller than it is.
household_activity as (
    select
        customer_id,
        count(distinct transaction_id)                  as transaction_count,
        count(distinct transaction_date)               as active_days,
        min(transaction_date)                          as first_purchase_date,
        max(transaction_date)                          as last_purchase_date,
        sum(total)::numeric(14, 2)                     as lifetime_spend,
        avg(total)::numeric(14, 2)                     as avg_transaction_value
    from card_activity
    group by customer_id
),

-- The cluster's single instant, read ONCE. A scalar subquery in the select list
-- below would re-evaluate per output row; this is a single-row CTE the final
-- select CROSS JOINs, so the answer is computed once and every household is
-- measured against the same date. Same trick as mart_loyalty_rfm's `reference`
-- CTE, and for the same reason: two models each computing "now" from their own
-- fact stream disagree, and a recency figure is only comparable if both took the
-- same clock. Both clocks are BUSINESS clocks as of t_7b8b7610 — this model's is
-- max last_purchase_date from the POS transactions it already joins, while
-- mart_loyalty_rfm's is the newest parented transaction_date in the point
-- ledger — so the two recency figures stay comparable without either reading
-- wall-clock now.
snapshot as (
    select max(last_purchase_date) as snapshot_date
    from household_activity
)

select
    h.customer_id,
    h.age_band,
    h.household_size,
    h.segment,
    -- The card rollup, carried from the dimension so a consumer does not have to
    -- re-derive it (and so it can be reconciled against the dimension).
    h.loyalty_member_count,
    h.first_signup_date,
    -- Household entry into the LOYALTY PROGRAMME vs entry into BUYING. Two
    -- different dates and the gap between them is real: a household's first card
    -- can predate its first attributed purchase by months, and a cohort built on
    -- the wrong one of the two is measuring acquisition of cards rather than of
    -- shoppers.
    a.first_purchase_date,
    a.last_purchase_date,
    coalesce(a.transaction_count, 0)::bigint          as transaction_count,
    coalesce(a.active_days, 0)::bigint                as active_days,
    -- Deliberately NULL, not zero, when there is no attributed transaction: a
    -- household that exists but has spent nothing measurable must not report a
    -- lifetime value of 0, which is a claim about a household that shopped and
    -- spent nothing. `has_attributed_activity` tells the two apart.
    a.lifetime_spend,
    a.avg_transaction_value,
    (a.transaction_count is not null)                 as has_attributed_activity,
    -- Days since the household last shopped, against the same KINDS of clock the
    -- loyalty RFM mart uses — the newest BUSINESS day in the model's own fact
    -- stream — so the two models' recency figures are comparable rather than each
    -- computed against its own idea of "now". See t_7b8b7610.
    (s.snapshot_date - a.last_purchase_date)          as recency_days,
    -- FALSE on a slot whose source predates t_2ffb43a0. Carried onto every row
    -- because a mart that publishes these numbers without saying the dimension
    -- was absent is the failure this card exists to prevent.
    h.source_relation_available                       as dimension_present
from households h
left join household_activity a on a.customer_id = h.customer_id
cross join snapshot s