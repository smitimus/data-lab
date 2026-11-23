{{ config(severity='error') }}

-- The stockout feed's fulfil count vs the sale line that explains it — AT LINE
-- GRAIN, which is the only grain at which the question is decidable.
--
-- WHY THE PREVIOUS VERSION COULD NOT ANSWER IT (t_ceea76bc 2026-10-25, rewritten
-- here by t_e368c05f). It compared a basket TOTAL against a basket total: per
-- (parent, product), `sum(fulfilled_quantity)` against
-- `sum(stg_*_items.quantity)`. `(transaction_id, product_id)` is NOT a key —
-- `elasticity.choose_products` draws WITH replacement, so a basket legitimately
-- repeats a product — and the test then had to classify each disagreement by
-- shape:
--
--     'sale line exceeds the request'          -> occurrence identity
--     'sale matches the request but fulfil disagrees' -> "source contradiction"
--
-- The second shape is NOT a contradiction. When one occurrence of a product is
-- granted and another is short, the pair holds one sale line and one stockout row
-- that belong to DIFFERENT occurrences, so the row correctly reports fulfilled = 0
-- while the line correctly carries the other occurrence's units. No basket-grain
-- join can tell that apart from a real disagreement, and the shape was measured at
-- warn tier on every slot (dev/106 2026-11-23: 71 pairs = 16 occurrence identity +
-- 55 "contradiction"). Re-measured at line grain on the same snapshot: 0 real
-- contradictions (see t_e368c05f's evidence; the only direction a basket CAN
-- falsify — the feed claiming more than the till rang up — is the error-tier arm of
-- assert_stockout_events_parent_matches_sale_line.sql, measured 0).
--
-- WHAT IS ASSERTED HERE. A rung-up line is a primary key, so at line grain two
-- statements are exact and neither needs a shape classification:
--   1. no rung-up line is claimed by more than one stockout row
--      (`count(*) FILTER (WHERE line_parent_id IS NOT NULL)` =
--       `count(DISTINCT line_parent_id)` per basket + product);
--   2. the units the basket claims are exactly the units its named lines carry
--      (`sum(fulfilled over naming rows)` = `sum(quantity of the distinct named
--       lines)`), which is the arithmetic twin of 1 and catches a double-claim
--      even if 1 were somehow satisfied by two rows naming one line.
-- Arm 2 is not implied by the row-level equality in the sibling test: two rows
-- naming the SAME line with that line's quantity each pass the row test, and only
-- the pair-grain sum (or the distinct count) sees it.
--
-- DEGRADES TO ZERO ROWS WHERE THE LINE PARENT IS ABSENT, and that is honest rather
-- than convenient: at basket grain the exact question cannot be posed, and the
-- answer "the totals disagree" is the artefact this rewrite removes. The gate is a
-- COMPILE-time probe of the relations this test reads, so a slot whose staging view
-- predates the columns passes here instead of dying on a missing column; the
-- teeth on such a slot are the basket-grain arm of the sibling test.
--
-- THIS TEST IS ONLY EVIDENCE WHERE THE SOURCE SERVES THE LINE PARENTS. The
-- substitution has ended: verisim 76aae63 carries the two columns AND the
-- migration (007) that reaches an EXISTING data dir, and dev/106 was reseeded
-- onto it on 2026-11-23. That population had 1,485 POS + 660 online rows naming
-- a line and 0 fulfilled rows without one, so the arms below examined 2,145
-- rows instead of a typed-empty set — a real green, not a vacuous one. On a slot
-- whose image predates 76aae63 the arms still degrade to zero rows by design
-- (see the probes above); there the evidence is the sibling test's basket arm
-- plus t_e368c05f's overlay measurement, never a green run here.
--
-- (Note for the next editor: a Jinja delimiter inside a `--` SQL comment is STILL
-- parsed. Keep delimiters out of comments.)

{% set line_parents = relation_exists('staging', 'stg_inv_stockout_events',
                                      'pos_transaction_item_id') %}
{% set pos_items = relation_exists('staging', 'stg_pos_transaction_items', 'item_id') %}
{% set online_items = relation_exists('staging', 'stg_online_order_items', 'item_id') %}

with
{% if line_parents and pos_items %}
pos_pairs as (

    select
        'pos'                                       as channel,
        s.pos_transaction_id                        as parent_id,
        s.product_id,
        count(*)                                    as stockout_rows,
        count(*) filter (where s.pos_transaction_item_id is not null)
                                                    as naming_rows,
        count(distinct s.pos_transaction_item_id)   as distinct_named_lines,
        coalesce(sum(s.fulfilled_quantity) filter (where s.pos_transaction_item_id is not null), 0)
                                                    as claimed_fulfilled,
        coalesce(n.named_quantity, 0)               as named_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        -- The units carried by the lines this basket NAMES, summed once per line.
        select i.transaction_id, i.product_id,
               sum(i.quantity::numeric) as named_quantity
        from {{ ref('stg_pos_transaction_items') }} i
        join (
            select distinct pos_transaction_item_id as item_id
            from {{ ref('stg_inv_stockout_events') }}
            where pos_transaction_item_id is not null
        ) c on c.item_id = i.item_id
        group by i.transaction_id, i.product_id
    ) n
      on n.transaction_id = s.pos_transaction_id
     and n.product_id     = s.product_id
    where s.channel = 'pos'
      and s.pos_transaction_id is not null
    group by 1, 2, 3, n.named_quantity

),
{% else %}
-- Degraded: no POS line parent / no POS item lines on this slot.
pos_pairs as (

    select null::text    as channel,
           null::text    as parent_id,
           null::text    as product_id,
           null::bigint  as stockout_rows,
           null::bigint  as naming_rows,
           null::bigint  as distinct_named_lines,
           null::numeric as claimed_fulfilled,
           null::numeric as named_quantity
    where false

),
{% endif %}

{% if line_parents and online_items %}
online_pairs as (

    select
        'online'                                    as channel,
        s.online_order_id                           as parent_id,
        s.product_id,
        count(*)                                    as stockout_rows,
        count(*) filter (where s.online_order_item_id is not null)
                                                    as naming_rows,
        count(distinct s.online_order_item_id)      as distinct_named_lines,
        coalesce(sum(s.fulfilled_quantity) filter (where s.online_order_item_id is not null), 0)
                                                    as claimed_fulfilled,
        coalesce(n.named_quantity, 0)               as named_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        select i.order_id, i.product_id,
               sum(i.quantity::numeric) as named_quantity
        from {{ ref('stg_online_order_items') }} i
        join (
            select distinct online_order_item_id as item_id
            from {{ ref('stg_inv_stockout_events') }}
            where online_order_item_id is not null
        ) c on c.item_id = i.item_id
        group by i.order_id, i.product_id
    ) n
      on n.order_id   = s.online_order_id
     and n.product_id = s.product_id
    where s.channel = 'online'
      and s.online_order_id is not null
    group by 1, 2, 3, n.named_quantity

),
{% else %}
-- Degraded: no online line parent / no online item lines on this slot.
online_pairs as (

    select null::text    as channel,
           null::text    as parent_id,
           null::text    as product_id,
           null::bigint  as stockout_rows,
           null::bigint  as naming_rows,
           null::bigint  as distinct_named_lines,
           null::numeric as claimed_fulfilled,
           null::numeric as named_quantity
    where false

),
{% endif %}

pairs as (

    select * from pos_pairs
    union all
    select * from online_pairs

)

select
    channel,
    parent_id,
    product_id,
    stockout_rows,
    naming_rows,
    distinct_named_lines,
    claimed_fulfilled,
    named_quantity,
    case
        when naming_rows <> distinct_named_lines
            then 'a rung-up line is claimed by more than one stockout row'
        else 'the fulfilled units this basket claims are not the units its named lines carry'
    end as violation
from pairs
where naming_rows <> distinct_named_lines
   or abs(claimed_fulfilled - named_quantity) > 0.001
