{{ config(severity='error') }}

-- A parented stockout's loss must be visible on the exact LINE it rode.
--
-- TWO GRAINS, TWO ARMS, ONE FILE. The feed carries a parent at BASKET grain
-- (pos_transaction_id / online_order_id) and, once the source serves them, a
-- parent at LINE grain (pos_transaction_item_id / online_order_item_id).
-- (transaction_id, product_id) is NOT a key — `elasticity.choose_products` draws
-- WITH replacement, so a basket legitimately repeats a product: measured on
-- CT106 (2026-10-04) 27,142 excess POS lines and 52,636 excess online lines over
-- their distinct (parent, product) pairs — so a join on that pair fans out and a
-- `sum()` over it compares a BASKET TOTAL against a single LINE.
--
-- ARM A — BASKET GRAIN, active on every slot. A basket can never ring up FEWER
--   units than the stockout feed says it fulfilled; that would mean the till sold
--   stock the shelf had refused. Expressed as `sum(fulfilled) <= sum(rung_up)`
--   per (parent, product). It fires when the ingest drops, duplicates or
--   mis-joins item lines, and it is the arm that has teeth on a slot whose source
--   predates the line-parent columns. Measured 0 violations across 138,966 POS
--   pairs (CT107 2026-10-25, t_ceea76bc) and 0 across 39,171 online pairs
--   (dev/106 2026-11-23, t_e368c05f).
--
-- ARM B — LINE GRAIN, active only where the line parent is readable. For a row
--   that NAMES a line, the transaction_items / order_items row with that item_id
--   must resolve, must belong to the basket the row names, must be the product
--   the row names, and must carry exactly fulfilled_quantity units. That equality
--   is by construction: the generator caps the sale line at what the shelf could
--   cover and writes BOTH rows from the same `capped_lines`
--   (models/inventory.py `flush_sales`). Arm B also catches a line parent
--   pointing into a DIFFERENT basket, which no (parent, product) join can see.
--
-- WHY ARM B IS GATED, AND ON WHAT. A NULL line parent means one of two things:
-- the line was dropped from the basket (a PARTIAL BASKET — legitimate, 0 units
-- rung up, no row to name) or this slot's feed cannot carry the column at all.
-- Asserting arm B over the first is right and over the second is a false alarm.
-- So the gate probes the relation this test actually reads
-- (`staging.stg_inv_stockout_events`) and each item relation, at COMPILE time —
-- not the raw landzone, because a slot can hold `raw_pos.transaction_items` and
-- still have no `staging.stg_pos_transaction_items` (the staging layer is built
-- by the DAG, not by the raw load) and a raw probe would say "present" while the
-- test dies on a missing relation. Gating per relation means a slot missing one
-- channel's item lines still asserts the other.
--
-- Both arms ALWAYS render — the degraded arm is a typed EMPTY set with the same
-- column list, never an absent CTE — because a conditional last CTE leaves the
-- trailing comma load-bearing and there is no version of that which is readable.
-- Measured, both ways, on CT107 (both real: `syntax error at or near "select"`)
-- and CT106 (both degraded).
--
-- ARM B IS VACUOUS WHERE THE COLUMNS ARE ABSENT. That was every slot until
-- verisim 76aae63 (2026-11-23), which ships both columns and migration 007 so an
-- EXISTING data dir gains them on boot. dev/106 was reseeded onto that image and
-- the arm then examined 2,145 rows that name a line (1,485 POS + 660 online) with
-- 0 violations — the green run t_e368c05f's substituted-execution measurement had
-- to stand in for. On a slot whose image predates 76aae63 a green run is still
-- ARM A's green; do not read it as ARM B's.
--
-- (Note for the next editor: a Jinja delimiter inside a `--` SQL comment is STILL
-- parsed — dbt fails with `Expected an expression, got 'end of statement block'`
-- at the comment, not at the tag. Measured. Keep delimiters out of comments.)

{% set line_parents = relation_exists('staging', 'stg_inv_stockout_events',
                                      'pos_transaction_item_id') %}
{% set pos_items = relation_exists('staging', 'stg_pos_transaction_items', 'item_id') %}
{% set online_items = relation_exists('staging', 'stg_online_order_items', 'item_id') %}

with pos_pairs as (

    -- ARM A, POS half. One row per (basket, product). A pair with no line at all
    -- and fulfilled > 0 is exactly the ingest-lost-the-item-row case this arm
    -- exists for, so the join is LEFT and the sum is coalesced to 0.
    select
        'pos'                                      as channel,
        s.pos_transaction_id                       as parent_id,
        s.product_id,
        sum(s.fulfilled_quantity)                  as stockout_fulfilled,
        coalesce(sum(i.rung_up_quantity), 0)       as rung_up_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        select transaction_id, product_id,
               sum(quantity::numeric) as rung_up_quantity
        from {{ ref('stg_pos_transaction_items') }}
        group by transaction_id, product_id
    ) i
      on i.transaction_id = s.pos_transaction_id
     and i.product_id     = s.product_id
    where s.channel = 'pos'
      and s.pos_transaction_id is not null
    group by 1, 2, 3

),

online_pairs as (

    -- ARM A, online half.
    select
        'online'                                   as channel,
        s.online_order_id                          as parent_id,
        s.product_id,
        sum(s.fulfilled_quantity)                  as stockout_fulfilled,
        coalesce(sum(i.rung_up_quantity), 0)       as rung_up_quantity
    from {{ ref('stg_inv_stockout_events') }} s
    left join (
        select order_id, product_id,
               sum(quantity::numeric) as rung_up_quantity
        from {{ ref('stg_online_order_items') }}
        group by order_id, product_id
    ) i
      on i.order_id   = s.online_order_id
     and i.product_id = s.product_id
    where s.channel = 'online'
      and s.online_order_id is not null
    group by 1, 2, 3

),

basket_arm as (

    select
        channel,
        parent_id,
        product_id,
        null::text                                 as stockout_id,
        null::text                                 as line_parent_id,
        stockout_fulfilled,
        rung_up_quantity,
        'the feed claims more fulfilled units than the basket rang up — an item line is missing, duplicated or mis-joined'
                                                   as violation
    from (
        select * from pos_pairs
        union all
        select * from online_pairs
    ) p
    where stockout_fulfilled > rung_up_quantity + 0.001

),

{% if line_parents and pos_items %}
pos_line_arm as (

    select
        s.channel,
        s.pos_transaction_id                       as parent_id,
        s.product_id,
        s.stockout_id,
        s.pos_transaction_item_id                  as line_parent_id,
        s.fulfilled_quantity                       as stockout_fulfilled,
        i.quantity                                 as rung_up_quantity,
        case
            when i.item_id is null
                then 'line parent does not resolve to a rung-up line'
            when i.transaction_id is distinct from s.pos_transaction_id
                then 'line parent resolves, but into a DIFFERENT transaction than the basket parent names'
            when i.product_id is distinct from s.product_id
                then 'line parent resolves to a line for a DIFFERENT product than this stockout records'
            when abs(i.quantity - s.fulfilled_quantity) > 0.001
                then 'rung-up quantity does not equal the stockout fulfilled quantity'
        end                                        as violation
    from {{ ref('stg_inv_stockout_events') }} s
    left join {{ ref('stg_pos_transaction_items') }} i
        on i.item_id = s.pos_transaction_item_id
    where s.pos_transaction_item_id is not null
      and (i.item_id is null
        or i.transaction_id is distinct from s.pos_transaction_id
        or i.product_id     is distinct from s.product_id
        or abs(i.quantity - s.fulfilled_quantity) > 0.001)

),
{% else %}
-- Degraded: no POS line parent on this slot's staging layer (or no POS item
-- lines). Typed empty set, same column list, so the union still type-checks.
pos_line_arm as (

    select null::text    as channel,
           null::text    as parent_id,
           null::text    as product_id,
           null::text    as stockout_id,
           null::text    as line_parent_id,
           null::numeric as stockout_fulfilled,
           null::numeric as rung_up_quantity,
           null::text    as violation
    where false

),
{% endif %}

{% if line_parents and online_items %}
online_line_arm as (

    select
        s.channel,
        s.online_order_id                          as parent_id,
        s.product_id,
        s.stockout_id,
        s.online_order_item_id                     as line_parent_id,
        s.fulfilled_quantity                       as stockout_fulfilled,
        i.quantity                                 as rung_up_quantity,
        case
            when i.item_id is null
                then 'line parent does not resolve to a rung-up line'
            when i.order_id is distinct from s.online_order_id
                then 'line parent resolves, but into a DIFFERENT order than the basket parent names'
            when i.product_id is distinct from s.product_id
                then 'line parent resolves to a line for a DIFFERENT product than this stockout records'
            when abs(i.quantity - s.fulfilled_quantity) > 0.001
                then 'rung-up quantity does not equal the stockout fulfilled quantity'
        end                                        as violation
    from {{ ref('stg_inv_stockout_events') }} s
    left join {{ ref('stg_online_order_items') }} i
        on i.item_id = s.online_order_item_id
    where s.online_order_item_id is not null
      and (i.item_id is null
        or i.order_id    is distinct from s.online_order_id
        or i.product_id  is distinct from s.product_id
        or abs(i.quantity - s.fulfilled_quantity) > 0.001)

),
{% else %}
-- Degraded: no online line parent / no online item lines on this slot.
online_line_arm as (

    select null::text    as channel,
           null::text    as parent_id,
           null::text    as product_id,
           null::text    as stockout_id,
           null::text    as line_parent_id,
           null::numeric as stockout_fulfilled,
           null::numeric as rung_up_quantity,
           null::text    as violation
    where false

),
{% endif %}

all_arms as (

    select * from basket_arm
    union all
    select * from pos_line_arm
    union all
    select * from online_line_arm

)

select *
from all_arms
order by channel, parent_id, product_id, stockout_id
