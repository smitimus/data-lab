-- Loyalty CARDS: one row per pos.loyalty_members.member_id.
--
-- t_2ffb43a0 adds `customer_id` — the HOUSEHOLD this card belongs to. Nullable and
-- NOT unique on purpose, and both states are legitimate:
--   * NULL for a walk-in who never signed up, and for a card predating the
--     dimension until its backfill lands;
--   * not unique because a household holds several cards (two adults, a card
--     each). A UNIQUE here would make household_size > loyalty_member_count
--     unrepresentable, which is the normal case.
--
-- WHY THE COLUMN IS PROBED RATHER THAN SELECTED. The API is data-lab's only
-- ingest path, and `/grocery/pos/loyalty-members` serves `lm.customer_id` only
-- when the data dir carries the dimension — verisim `_has_customers_table`
-- probes the catalog and returns a narrower SELECT when the table or the column
-- is absent. The raw table is built by `_ensure_table` from the API payload keys,
-- so on a slot whose source predates the card the RAW RELATION DOES NOT HAVE THE
-- COLUMN AT ALL, and a plain `s.customer_id` would fail at PARSE time with
-- `column "customer_id" does not exist` while compiling — before any coalesce
-- could see a NULL. That takes `dbt run --select staging` down, which is one
-- invocation covering the whole layer.
--
-- Measured 2026-10-04 on dev 106 and test 107, both on images predating
-- t_2ffb43a0: test 107's raw_pos.loyalty_members has exactly the pre-card columns
-- (member_id … tier, plus the _sdc metadata columns) and no customer_id, over
-- 68,576 rows.
--
-- So this uses the same compile-time probe stg_inv_products.sql uses for
-- supplier_id: ask the database which columns the raw relation actually has, and
-- emit a typed NULL when it does not. A NULL customer_id is therefore a LEGITIMATE
-- state and not a gap — do NOT add a not_null test, and do not read it as an
-- orphan. `customer_id_available` says which branch produced the row so a
-- populated mart can tell "no household" from "this slot's source predates the
-- dimension".
--
-- A NULL is not the same as the dimension being absent, and the two are told
-- apart by `customer_id_available`, not by the NULL itself: on a pre-card slot
-- EVERY row is NULL (available = false), and on a post-card slot only cards with
-- no household are (available = true, customer_id null).
{% set has_customer_id = 'customer_id' in _relation_column_names('raw_pos', 'loyalty_members') %}

with source as (
    select * from {{ source('raw_pos', 'loyalty_members') }}
),

renamed as (
    select
        s.member_id,
        s.first_name,
        s.last_name,
        s.first_name || ' ' || s.last_name          as full_name,
        s.email,
        s.signup_date::date                       as signup_date,
        s.points_balance::int                     as points_balance,
        s.tier,
        {% if has_customer_id %}
        -- New (t_2ffb43a0): the household this card belongs to. The join key to
        -- stg_pos_customers, and the third hop of the chain that reaches the
        -- customer dimension from a transaction:
        --   transactions.member_id -> loyalty_members.member_id
        --                             -> loyalty_members.customer_id
        --                             -> customers.customer_id
        -- There is deliberately no transactions.customer_id; see the source doc.
        s.customer_id::text                       as customer_id,
        {% else %}
        -- Source predates t_2ffb43a0: the column does not exist on the raw
        -- relation, so the probe said so and we emit a typed NULL rather than a
        -- name the downstream join would have to parse. Every row on such a slot
        -- takes this branch — see `customer_id_available` below.
        null::text                               as customer_id,
        {% endif %}
        -- Which branch produced this row: the source, or the degradation. NOT business
        -- data and nothing should filter on it. It exists because a NULL
        -- customer_id means two opposite things — no household for this card, and
        -- no customer dimension on this slot at all — and nothing else in the row
        -- tells them apart.
        {{ 'true' if has_customer_id else 'false' }} as customer_id_available,
        _sdc_extracted_at                         as _extracted_at
    from source s
)

select * from renamed