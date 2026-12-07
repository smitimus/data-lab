{{ config(tags=['post_marts']) }}
-- Tag: reads mart_support_voice_service_level, so this must run AFTER run_marts.
-- Both pre-mart test steps exclude the tag (t_d6241414).
--
-- The two voice resolution rates are a NAIVE/STRICT PAIR over one denominator.
--
-- `disposition` is a single enum (staging.yml `accepted_values`: resolved,
-- follow_up_ticket, transferred, voicemail, abandoned_customer,
-- abandoned_timeout), so a call is in exactly one bucket. The mart must therefore
-- publish:
--
--     resolution_pct        = 100 * (calls_resolved + calls_follow_up_ticket) / answered
--     strict_resolution_pct = 100 *  calls_resolved                          / answered
--
-- and nothing else. The failure this test exists to catch is the one that shipped
-- first: a "strict" rate computed as (resolved - follow_up) / answered, which
-- excludes follow_up_ticket TWICE and can go negative — while still looking like a
-- percentage. That defect is invisible to the [0,100] bounds test whenever
-- resolved >= follow_up, which is most days.
--
-- Every row must satisfy, within rounding (both published columns are rounded to 2dp):
--   * strict <= resolution                      (the pair is ordered)
--   * strict = 100 * resolved / answered        (strict's own definition)
--   * resolution - strict = 100 * follow_up/answered  (the gap is the follow-up rate)
--
-- A NULL rate (no answered calls that day/queue) makes the row's comparisons NULL
-- and is skipped, which is correct: nothing is asserted about a rate that does not
-- exist.

with rates as (
    select
        offered_date,
        queue_id,
        calls_answered,
        calls_resolved,
        calls_follow_up_ticket,
        resolution_pct,
        strict_resolution_pct,
        round(100.0 * calls_resolved
              / nullif(calls_answered, 0), 2)                    as expected_strict,
        round(100.0 * calls_follow_up_ticket
              / nullif(calls_answered, 0), 2)                    as expected_gap
    from {{ ref('mart_support_voice_service_level') }}
)

select
    offered_date,
    queue_id,
    calls_answered,
    calls_resolved,
    calls_follow_up_ticket,
    resolution_pct,
    strict_resolution_pct,
    expected_strict,
    expected_gap,
    case
        when strict_resolution_pct > resolution_pct + 0.01
            then 'strict_resolution_pct exceeds resolution_pct'
        when abs(strict_resolution_pct - expected_strict) > 0.02
            then 'strict_resolution_pct is not 100 * calls_resolved / calls_answered'
        when abs((resolution_pct - strict_resolution_pct) - expected_gap) > 0.02
            then 'resolution_pct - strict_resolution_pct is not the follow_up_ticket rate'
    end                                                            as violation
from rates
where resolution_pct is not null
  and strict_resolution_pct is not null
  and (
        strict_resolution_pct > resolution_pct + 0.01
     or abs(strict_resolution_pct - expected_strict) > 0.02
     or abs((resolution_pct - strict_resolution_pct) - expected_gap) > 0.02
  )
