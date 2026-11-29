{{ config(severity='error', tags=['post_marts']) }}

-- assert_ad_windows_predate_ad_pricing_are_not_read_as_a_discount
--
-- THE DEFECT THIS GUARDS (data-lab t_50b80fd1, from t_ceea76bc)
-- `mart_promotion_effectiveness` publishes ad weeks that CLOSED before verisim
-- shipped `price_of_record` (commit 62d16c6 / t_08deeddf, 2026-09-30 23:16Z).
-- Before that commit the generator priced every line at the live shelf price,
-- so the advertised price lived in `pricing.ad_items` and nowhere else: the
-- discount `discount_pct` advertises was never rung at the till. The mart still
-- reports those windows as measured ad response, and `is_reliable` — the flag a
-- consumer filters on — is computed ONLY from off-ad sample size and a t
-- statistic. It says nothing about whether the advertised price reached the
-- till, so it reads as "the discount was applied" when it means "the sample was
-- big enough".
--
-- WHAT THIS FILE IS NOW, AND WHY IT IS NOT WHAT IT WAS
-- The original version of this guard (t_4de1aba8, 8 KB of reasoning) asserted
-- that NO pre-deploy window may be `is_reliable`. That is the wrong repair:
-- the sales in those windows are real, the history is real, and hiding it would
-- delete a true measurement rather than label it. It also could not be landed:
-- it lived only on CT107 as an untracked file (`??` in `git status`) and in a
-- branch that never merged (t_4de1aba8-ad-era, c1dd887), so no clone ever ran
-- it — and the e2e WIPE phase clears `_conf/` only, not untracked repo files,
-- which is why it kept failing every acceptance run on 107 while existing in no
-- commit that main could see.
--
-- The repair is MART-SIDE and ADDITIVE: `mart_promotion_effectiveness` now
-- carries `ad_pricing_era` ('pre_deploy' / 'straddles_deploy' / 'post_deploy'),
-- and `is_reliable` is deliberately left alone. Measured before choosing that
-- (2026-10-25):
--   * NO dashboard, chart, dataset or filter anywhere in this repo references
--     `is_reliable` — the card's warning that a published chart filters on it
--     does not hold on this tree, so that was NOT the deciding factor.
--   * `assert_promo_lift_is_measurable` (main, tracked) pins `is_reliable` from
--     the published lift and the t statistic — never from the era, in every
--     tracked version of the guard. What is newer is the lift condition in the
--     arm: it arrived with t_af72c6c5 (2026-11-29), before which the arm was
--     `is_reliable <> (abs(promo_lift_t) >= 2)` alone. As it stands after that
--     card, on every row carrying a `promo_lift_t` it asserts the flag the mart
--     publishes:
--     `is_reliable = (promo_lift_vs_baseline_pct is not null
--                     and abs(promo_lift_t) >= promotion_reliability_t)`.
--     "Lift present" is the guard's view of the flag's other precondition — the
--     lift is NULL below `min_off_ad_days` (3) off-ad days — and the threshold
--     is the `promotion_reliability_t` dbt var (dbt_project.yml, 2.0), not a
--     literal. It is an UNADJUSTED PER-ROW cut over a per-product t: what the
--     rate is, and what the flag does not claim, are published in the mart's
--     header and in `marts.yml` (t_af72c6c5). Note that an arm written only as
--     `abs(promo_lift_t) >= 2` is the OLD, wrong shape: it would report a
--     correctly-false row (t present, lift suppressed) as a model failure.
--     Gating the flag on the era would still have required rewriting a tracked
--     guard for an already-published column, and would silently change what an
--     existing boolean means to every consumer of the mart.
--   * The two facts are independent. "The sample was big enough" is arithmetic
--     on this row; "the discount was applied" is a property of the source's
--     history. Folding them into one boolean makes the column unable to say
--     either thing precisely.
--
-- MEASURED CT107 2026-10-25 (tree 80c5d59, mart 3,960 rows, 171 ad rows) —
-- HISTORICAL, and left stamped with its own date on purpose: it is the
-- measurement that chose three values over a boolean, taken on a regenerated
-- 8-ad-week history. It is NOT the current mart and cannot be reproduced from a
-- freshly seeded slot (see the re-measurement below).
--     ad weeks in the mart                                       8
--       pre_deploy   (closed before 2026-09-30)                  4   76 ad rows,  7 is_reliable
--       straddles    (2026-09-28..10-04 contains the deploy)     1   24 ad rows,  7 is_reliable
--       post_deploy  (opened after 2026-09-30)                   3   71 ad rows, 30 is_reliable
-- The 76/7 reproduce t_ceea76bc's count exactly.
--
-- RE-MEASURED 2026-11-29 (both slots, after the 2026-11-16 reseed; read-only on
-- `mart.mart_promotion_effectiveness`). Today's mart is 1,980 rows on both slots
-- and every ad week it holds is post_deploy, so it exercises one era, not three:
--     slot      mart rows  ad weeks  ad rows  is_reliable  eras present
--     dev/106     1980        4        82         8        post_deploy only (2026-11-02..11-29)
--     test/107    1980        4        89         4        post_deploy only (2026-11-02..11-29)
-- On both slots 0 of the 288 dev / 316 test rows carrying a `promo_lift_t` have
-- fewer than 3 off-ad days, and 0 disagree with either predicate shape — the
-- published `(lift is not null and |t| >= promotion_reliability_t)` or the older
-- `|t| >= 2` alone — so folding the precondition into that arm changed no
-- published flag. It only removes a false red that would appear the first time a
-- product has a t with its lift suppressed.
--
-- WHY THREE VALUES AND NOT A BOOLEAN
-- The deploy is not on an ad-week boundary. Ad weeks are Mon..Sun and 2026-09-30
-- is a Wednesday, so window 2026-09-28..2026-10-04 STRADDLES it: 3 of its 7 days
-- were priced by pre-deploy code. `ad_week_end >= '2026-09-30'` would report that
-- week as fully live while more than a third of it was not — the same mis-report
-- in the opposite direction, and it would cover 7 `is_reliable` rows. Three
-- values make the straddle sayable instead of rounding it to whichever side is
-- convenient. The two comparisons are therefore STRICT: 'post_deploy' means the
-- window STARTS after the boundary, 'pre_deploy' means it ENDS before it.
--
-- WHAT IS ASSERTED — the published contract, on every row
--   1. every row carries one of the three eras (no NULL, no unknown value);
--   2. the era on every row is exactly a function of that row's own
--      (ad_week_start, ad_week_end) and the shared boundary var — recomputed
--      here independently of the model. This is what catches a flipped
--      comparison, an edited boundary, a boolean simplification that folds the
--      straddle, or a derivation switched to a row-level date such as the sale
--      date;
--   3. one era per (ad_week_start, ad_week_end): an era that varies inside a
--      window means it is being derived per row, not per window;
--   4. the mart actually publishes ad rows to check. A slot with no
--      `pricing.ad_items` has no window to date and passes vacuously (there is
--      nothing to mislabel); a slot WITH ad items and no ad row in the mart has
--      a broken mart, and this guard must not go green on it.
--
-- WHAT IS EXPLICITLY NOT ASSERTED, AND WHY
-- Not a coverage threshold on `promoted_price`. It was measured and it cannot
-- separate the eras on this slot: pre-deploy windows read 86% coverage against
-- 100% post-deploy, and the 86% is day-0 coverage (the same day-0 gap
-- assert_ad_items_were_charged_at_promoted_price documents, verisim t_3902120b)
-- rather than the price never being applied. A threshold tuned to fire on CT107's
-- regenerated history would go silent on a slot whose history was not
-- regenerated — the expiring-constant trap the row-count bands hit (t_05fa0b73,
-- t_a1870757). The era is a fact about a COMMIT, and a commit's date is stable;
-- a coverage ratio is a measurement of whatever dataset is deployed, and is not.
--
-- WHY `post_marts`: it refs a mart, so it must run after run_marts
-- (dbt_test_staging excludes the tag). Same contract as the sibling asserts.
--
-- Returns rows on failure (dbt fails if any rows are returned).

{% set ad_pricing_live_from = var('ad_pricing_live_from', '2026-09-30') %}

with mart as (
    select
        ad_week_start,
        ad_week_end,
        product_id,
        ad_name,
        discount_pct,
        is_reliable,
        promo_lift_vs_baseline_pct,
        ad_pricing_era
    from {{ ref('mart_promotion_effectiveness') }}
),

ad_items_exist as (
    -- Drives invariant 4. Counted rather than sampled: a mart that publishes no
    -- ad row while the source has ad items is not a vacuous pass, it is a bug.
    select count(*) > 0 as has_ad_items
    from {{ ref('stg_pricing_ad_items') }}
),

recomputed as (
    -- Invariant 2. Deliberately re-derives the era here rather than trusting the
    -- column, from the row's own window and the SAME var the model reads.
    select
        m.*,
        case
            when m.ad_week_end   <  date '{{ ad_pricing_live_from }}' then 'pre_deploy'
            when m.ad_week_start >  date '{{ ad_pricing_live_from }}' then 'post_deploy'
            else 'straddles_deploy'
        end as expected_era
    from mart m
),

unlabeled as (
    select
        ad_week_start,
        ad_week_end,
        product_id,
        'row carries no ad_pricing_era' as failure,
        coalesce(ad_pricing_era, 'null') as detail
    from recomputed
    where ad_pricing_era is null
       or ad_pricing_era not in ('pre_deploy', 'straddles_deploy', 'post_deploy')
),

mislabeled as (
    select
        ad_week_start,
        ad_week_end,
        product_id,
        'ad_pricing_era disagrees with the ad window and the deploy boundary' as failure,
        'published ' || coalesce(ad_pricing_era, 'null')
          || ', window ' || ad_week_start::text || '..' || ad_week_end::text
          || ' requires ' || expected_era as detail
    from recomputed
    where ad_pricing_era is distinct from expected_era
),

window_era_spread as (
    -- Invariant 3. An era is a property of the WINDOW; if two rows of one window
    -- disagree, the derivation is looking at something row-level.
    select
        ad_week_start,
        ad_week_end,
        min(product_id) as product_id,
        'one ad window carries more than one ad_pricing_era' as failure,
        string_agg(distinct ad_pricing_era, ', ') as detail
    from mart
    group by ad_week_start, ad_week_end
    having count(distinct ad_pricing_era) > 1
),

no_ad_rows as (
    -- Invariant 4. The floor under the other three: they are all "for every row",
    -- so on a mart with no ad row they would all pass having checked nothing —
    -- a missing test wearing a green light (t_3d758391's lesson).
    select
        null::date as ad_week_start,
        null::date as ad_week_end,
        null::text as product_id,
        'mart publishes no ad row while the source has ad items' as failure,
        'stg_pricing_ad_items is non-empty and no mart row carries discount_pct' as detail
    from ad_items_exist
    where has_ad_items
      and not exists (
          select 1 from mart where mart.discount_pct is not null
      )
)

select * from unlabeled
union all
select * from mislabeled
union all
select * from window_era_spread
union all
select * from no_ad_rows
