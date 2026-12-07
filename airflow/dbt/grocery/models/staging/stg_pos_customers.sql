-- The customer / household master dimension (verisim t_2ffb43a0). Grain: one row
-- per household (`pos.customers.customer_id`).
--
-- WHY THIS TABLE IS THE POINT OF THE CARD. `pos.loyalty_members` is a *card*.
-- Before t_2ffb43a0 nothing on either side of it carried a demographic or a
-- household attribute — no age, no household size, no segment — so the marts a
-- grocery warehouse actually asks for had no conformed dimension to join to:
--   * segment penetration ("what share of spend is value_seeker?"),
--   * household size vs basket size ("do 6-person households shop bigger?"),
--   * RFM cohorts resolved to a household rather than to a card,
--   * basket affinity per segment.
-- Every one of those was unanswerable, not merely inconvenient: the attributes
-- did not exist anywhere in the feed.
--
-- `household_size` is the household's SIZE, not its card count, so it is
-- legitimately larger — the children and students in a household never signed up.
-- Neither direction of that relationship is a FK or a CHECK (both are
-- cross-table), so it is asserted by
-- tests/assert_customer_household_size_is_not_card_count.sql instead. Read
-- household_size as people and loyalty_member_count as cards; the difference is
-- the point, not a defect.
--
-- `loyalty_member_count` / `first_signup_date` are NOT COLUMNS of pos.customers.
-- Both are a LEFT JOIN from pos.loyalty_members and the source computes them in
-- the query, because a stored copy goes stale the moment a second card joins the
-- household. They are mirrored HERE the same way — a LEFT JOIN and a COUNT — and
-- not read from the API's convenience rollup. That is a deliberate difference from
-- `stg_inv_suppliers`, which does carry the route's `product_count` /
-- `short_ship_count` through: those are display counts a BI consumer may want and
-- nothing in the warehouse computes them, whereas here the join is one line away
-- from the model that owns the cards (stg_pos_loyalty_members) and would go stale
-- against it the moment either side moved.
--
-- DEGRADES TO AN EMPTY SET ON A SLOT WHOSE SOURCE PREDATES t_2ffb43a0.
--
-- Measured 2026-10-04 on dev 106 AND test 107, both pinned to images predating
-- the card. Neither has `pos.customers` nor `pos.loyalty_members.customer_id`:
-- test 107 holds 1,139,473 raw_pos transactions and 68,576 loyalty members and
-- the raw loyalty_members table has no customer_id column at all. A staging model
-- that `source()`s the relation unconditionally therefore fails to PARSE, and
-- `dbt run --select staging` is ONE invocation — so a single unbuilt relation
-- takes the entire staging layer down.
--
-- The absence here is QUIETER than the six vendor tables of t_57b1a1ab, and that
-- difference matters. Those routes are not registered at all and answer HTTP 404,
-- so the ingest cannot reach them and the failure is loud. This one IS registered
-- and answers HTTP 200 with
-- `{"data": [], "total": 0, "customers_dimension_present": false}` — verisim
-- `_has_customers_table` probes the catalog and degrades rather than 500ing, so
-- that a rolling deploy keeps serving the other tables. An empty payload is
-- therefore a PAYLOAD, not a failure, and `grocery_ingest_api` reads that flag
-- rather than loading the empty body as zero customers. See the ingest task for
-- what it does with it.
--
-- So the reference is chosen at compile time via `raw_relation_exists()`, exactly
-- as `stg_inv_stockout_events.sql` does for t_959cd040 and `stg_inv_suppliers.sql`
-- for t_57b1a1ab: ask the database whether the relation exists, and emit a typed
-- empty set when it does not.
--
-- WHAT AN EMPTY SET MUST NOT BE READ AS. Empty means "this slot's source has never
-- been regenerated since t_2ffb43a0", NOT "no shopper belongs to a household".
-- `schema.sql` only ever runs on an empty database, so a slot reaches the customer
-- dimension only via a wipe+reseed or a fresh deploy. The most confident wrong
-- answer this layer can give is a segment-penetration report built off an empty
-- dimension: six segments, all at zero penetration, every reconciliation green.
-- `int_customer__household` therefore publishes no cohort rows when this model is
-- empty rather than a row of zeroes, and
-- tests/assert_customer_dimension_is_not_silently_empty.sql fails the build if a
-- populated stg_pos_loyalty_members finds no households to attribute it to.
--
-- Once a slot is redeployed onto a post-t_2ffb43a0 image and reseeded, this model
-- needs no change: the probe finds the relation and the real branch compiles.
--
-- WHY THE JOIN IS HERE AND NOT ON THE STAGING MODEL ALONE. Nothing forces the
-- rollup into this model — the dimension is complete without it. It is computed
-- here so that the grain a consumer joins to (one row per household, with how many
-- cards it holds) is established once, at the dimension, rather than recomputed
-- slightly differently by every cohort, RFM and penetration query built on it.

{% set relation_exists = raw_relation_exists('raw_pos', 'customers', 'customer_id') %}

with source as (

    {% if relation_exists %}

    select * from {{ source('raw_pos', 'customers') }}

    {% else %}

    -- Typed empty set: every column the real branch selects, with the cast it
    -- would apply, so a downstream model or test referencing this one still
    -- compiles and type-checks on a slot with no customer dimension yet.
    -- `where 1 = 0` is a real predicate on no rows rather than a literal, so
    -- dbt/Postgres keep the column list under the same plan shape.
    --
    -- Named `_sdc_extracted_at`, NOT aliased to `_extracted_at`: this CTE stands
    -- in for the raw relation, so it has to carry the raw column names. The
    -- `renamed` CTE below selects `_sdc_extracted_at` from here and re-aliases it
    -- itself, exactly as on the real branch.
    select null::text   as customer_id,
           null::text   as age_band,
           null::integer as household_size,
           null::text   as segment,
           null::text   as created_at,
           -- Computed by the join below, so the degraded branch spells it the same
           -- way rather than inventing a value. `source_relation_available` and
           -- `_extract_source` are NOT here even though `renamed` selects them:
           -- those two are derived as Jinja literals inside `renamed` (they name
           -- the branch, and only the degraded branch can be "absent"), so they
           -- are not forwards from this CTE and there is nothing to spell. That is
           -- the same shape as stg_inv_suppliers, whose provenance columns are
           -- likewise Jinja expressions rather than typed NULLs.
           --
           -- Spelling them here as well WOULD compile on a pre-card slot and
           -- nothing else — the real branch is `select *` and would not carry them
           -- — which is precisely how a column that exists on one branch and not
           -- the other slips through. See `renamed` below and
           -- tools/check_customer_branch_shape.py section 3.
           null::bigint as loyalty_member_count,
           null::date   as first_signup_date,
           null::text   as _sdc_extracted_at
    where 1 = 0

    {% endif %}

),

-- The household's cards. This is the LEFT JOIN that makes loyalty_member_count a
-- measurement instead of a stored copy, and the reason it is computed here rather
-- than trusted from the API: the route's rollup is computed by the same join at
-- request time, so recomputing it in the EDW costs nothing and can be reconciled
-- against the source row-for-row.
--
-- `member_id IS NOT NULL` is not a filter that changes the count (a LEFT JOIN
-- produces one NULL row for an unmatched household and COUNT(col) already ignores
-- it) — it is spelled so the COUNT below is unambiguously "cards this household
-- holds" rather than "rows in a join result".
--
-- `min(signup_date)` is the household's FIRST appearance in the programme, which
-- is a property of the household and not of any one card: a household whose second
-- card signed up a year later still entered the programme when its first card did.
cards as (

    select
        lm.customer_id,
        count(*)                        as loyalty_member_count,
        min(lm.signup_date)             as first_signup_date
    from {{ ref('stg_pos_loyalty_members') }} lm
    where lm.customer_id is not null
    group by lm.customer_id

),

-- ids stay TEXT: every other pos staging model does the same
-- (stg_pos_loyalty_members, stg_pos_transaction_items), and the raw landzone holds
-- TEXT because grocery_ingest_api._ensure_table builds each raw table from the
-- API JSON payload. `customer_id` is a UUID at the source and stays text here, so
-- the join to stg_pos_loyalty_members.customer_id is text-to-text rather than a
-- uuid cast that would fail on a null.
--
-- `created_at` IS SELECTED (t_8307c108) and it is the one column here that exists
-- to answer a question about READ ORDER rather than about the household. The
-- ingest reads the cards route (`pos_loyalty_members`) BEFORE this one
-- (`REFERENCING_ROUTES`, child-then-parent), so a household created between the
-- two reads is legitimately absent from the card snapshot: the dimension holds it,
-- no card names it, and `assert_customer_households_resolve.sql` arm 2 would
-- otherwise report a healthy generator tick as a partial load. The household's
-- INSERT clock is the only column that can tell those apart — the raw landzone's
-- `_sdc_extracted_at` cannot, because this route is a FULL load, so every row
-- carries the CURRENT read instant (measured dev/106 2026-12-07: created_at
-- spans 2026-11-23 .. 2026-12-07 07:16 while `_sdc_extracted_at` is one instant,
-- 07:32:26 -05, for all 7,599 rows). The arm keeps a household only when its
-- `created_at` is STRICTLY BEFORE the cards route's read instant.
--
-- Cast to `timestamptz`, not carried as text: the landzone stores TEXT and the
-- two relations do not format their clocks the same way — `created_at` lands as
-- `...-05:00` while the cards' `_sdc_extracted_at` lands as `...+00:00` — so a
-- lexicographic text comparison would be comparing different offsets. Measured
-- 2026-12-07 on dev/106: all 7,599 values cast cleanly.
--
-- `updated_at` stays out: nothing reads it, and the ingest freshness contract is
-- still the raw landzone's own `_sdc_extracted_at` exactly as for every other
-- source — the ingest clock, which records when data-lab last read the source
-- rather than when the generator wrote the row.
--
-- The dimension is joined to its cards here, NOT in the final select, so that a
-- household with no card loaded yet still appears. `stg_pos_customers` must never
-- be the place that drops a dimension row: the source guarantees
-- loyalty_member_count >= 1 (a household is FORMED from cards, so the source's own
-- LEFT JOIN is defensive rather than expected to drop rows), and a household that
-- loses its card row before the next ingest would otherwise vanish from the
-- dimension entirely and take its segment with it.
--
-- ON THE TWO PROVENANCE COLUMNS BELOW, which are Jinja LITERALS in `renamed`
-- rather than forwards from the `source` CTE. This is load-bearing and it is the
-- defect a post-card slot finds and a pre-card slot cannot: the real branch is
-- `select * from raw_pos.customers`, and that relation has NO
-- `source_relation_available` column — the flag exists only on the degraded
-- branch, which is a typed empty set standing in for a relation that is not
-- there. So a bare forward of either column compiles perfectly on a pre-card
-- slot (the degraded branch defines it) and fails on a post-card one with
-- `column "source_relation_available" does not exist` — measured on CT107
-- 2026-10-04 the moment the source gained the dimension, i.e. the FIRST run that
-- could ever exercise the real branch. A value one branch has and the other does
-- not cannot be forwarded; it can only be derived. Same reason the vendor models
-- spell their provenance columns inside `renamed` (see the note on
-- stg_inv_suppliers in check_project_yaml.py).
--
-- WHERE PROSE COMMENTS MAY GO IN THIS MODEL, and this is a real constraint rather
-- than a style preference. dbt renders a `--` comment inside a SELECT list into
-- the compiled SQL, and when such a comment contains BOTH a backtick-quoted
-- phrase and an apostrophe, the apostrophe is rendered as a quote character: the
-- backtick string closes early and the rest of the comment leaks into the SQL.
-- Measured verbatim from the compiled file on CT107:
--
--     -- (see check_project_yaml.py's note on stg_inv_suppliers): a value one
--     # branch has and the other does not cannot be forwarded, only derived.
--
-- The `#` on the second line is the giveaway: dbt rendered that `)` and the
-- apostrophe as SQL, so the line became a fragment and the surrounding select
-- list failed with `syntax error at or near "and"`.
--
-- So: every prose note in this model sits ABOVE a CTE, where the whole comment
-- is a leading `--` line and never enters a select list. In-list comments are
-- kept short and free of both apostrophes and backticks. The committed text of
-- this block is the checked form; tools/check_customer_branch_shape.py reads the
-- two provenance columns from the Jinja expressions below, not from prose.
renamed as (
    select
        c.customer_id,
        c.age_band,
        -- SMALLINT 1..12 at the source, with the CHECK on it. Kept as int and NOT
        -- coerced: the cap is a business rule and rounding it away here would hide
        -- a source that outgrew its own constraint.
        c.household_size::int                     as household_size,
        c.segment,
        c.created_at::timestamptz                 as created_at,
        -- The two computed rollups, coalesced so a household whose card row has
        -- not landed yet reads 0 rather than NULL. 0 is the honest count for "no
        -- card in the EDW", and it is what
        -- assert_customer_household_size_is_not_card_count.sql compares the size
        -- against — a NULL there would make that comparison vacuous.
        coalesce(k.loyalty_member_count, 0)::bigint as loyalty_member_count,
        k.first_signup_date::date                as first_signup_date,
        {{ 'true' if relation_exists else 'false' }} as source_relation_available,
        {{ "'pos.customers'" if relation_exists else "'absent'" }} as _extract_source,
        _sdc_extracted_at                       as _extracted_at
    from source c
    left join cards k on k.customer_id = c.customer_id
)

select * from renamed