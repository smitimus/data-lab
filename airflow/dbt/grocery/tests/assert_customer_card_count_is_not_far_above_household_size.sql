{{ config(severity='warn') }}

-- SEMA-14's soft companion, dbt side: a household's loyalty-card count is not
-- more than 4x its `household_size`.
--
-- SEVERITY: `warn`, and that is the whole reason this file exists separately.
-- The load-bearing direction of SEMA-14 — a household cannot hold MORE cards
-- than people — lives in tests/assert_customer_household_size_is_not_card_count.sql
-- at `error` and must fail the build. THIS bound is the opposite shape: it is an
-- ANOMALY DETECTOR, not a business rule.
--
-- Reported, not failed on severity, because a legitimate multi-generational
-- household is possible and this project has no business rule that forbids it.
-- The source CHECKs `household_size` to 1..12 and does NOT cap a household's card
-- count at all, so the upper bound here is unknowable from this side — the 4x
-- threshold is deliberately loose: a household of 4 legitimately holds 4 cards,
-- and the shape being hunted is a card assigned to the WRONG household (two
-- households have had their cards collapsed onto a single key), not a large
-- family.
--
-- What a warn means in practice: dbt reports `WARN <n>` and exits 0, so this
-- bound never blocks the pipeline, and it prints the COUNT only — never the
-- offending keys. When it reports a non-zero count, run the query below by hand
-- (`failure_kind = 'card_count_far_above_household_size'`, keyed by
-- `offending_id = customer_id`) to name the households; the compiled SQL is in
-- `target/compiled/grocery/tests/`.
--
-- WHY IT IS NOT A SECOND BRANCH OF THE SEMA-14 TEST. `config()` is per file, so
-- adding `severity='warn'` there would have demoted SEMA-14 with it. The two arms
-- disagree on tier by design, so they cannot share a file.
--
-- It carries no `post_marts` tag on purpose: it reads `stg_pos_customers` only,
-- so it belongs to the staging test tier (`dbt_test_staging` selects it through
-- indirect selection), not to `dbt_test_marts`.

with households as (
    select
        customer_id,
        household_size,
        segment,
        loyalty_member_count
    from {{ ref('stg_pos_customers') }}
)

select
    'card_count_far_above_household_size'          as failure_kind,
    customer_id                                    as offending_id,
    cast(loyalty_member_count as text)             as context_a,
    segment                                        as context_b,
    'household holds ' || cast(loyalty_member_count as text) || ' cards for '
        || cast(household_size as text) || ' people — cards may have been '
        || 'assigned to the wrong household'       as detail
from households
where loyalty_member_count > household_size * 4
