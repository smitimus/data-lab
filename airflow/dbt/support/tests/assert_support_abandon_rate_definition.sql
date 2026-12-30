{{ config(tags=['post_marts']) }}
-- Tag: reads mart_support_agent_scorecard, so this must run AFTER run_marts. Both
-- pre-mart test steps exclude the tag (t_d6241414).
--
-- abandon_rate_pct has ONE definition, and this test pins the published column to it:
--
--     abandon_rate_pct = round(100 * interactions_abandoned / interactions_handled, 2)
--
-- WHY THE DENOMINATOR IS HANDLED, NOT ANSWERED. The scorecard's population is
-- interactions attributed to an agent (`where i.agent_id is not null`), so every row
-- already counts only agent-attributed contacts. An abandonment reaches the numerator
-- only if it carries an agent — true for chat (991 of 2,805 abandoned sessions: the
-- customer left after connecting), never for voice (0 of 3,789: nobody answered it).
-- Over HANDLED the numerator is a subset of the denominator BY CONSTRUCTION, whatever
-- the source later decides to attribute.
--
-- WHAT THIS TEST CAN AND CANNOT CATCH TODAY — stated so a green run is not over-read.
-- On the 4,858 scorecard rows measured on dev 2026-11-21, interactions_answered
-- equalled interactions_handled on EVERY row: int_support_interactions defines
-- was_answered as `response_seconds is not null`, and every agent-attributed
-- interaction carried a response timestamp THEN. Since verisim t_d7b54aac (1.3.18)
-- that NO LONGER HOLDS FOR VOICE: an outbound callback always carries an agent_id
-- and an UNANSWERED callback has connect_dt NULL, so response_seconds (and
-- was_answered) is FALSE while the row is still agent-attributed/handled. On today's
-- data interactions_answered is therefore BELOW interactions_handled on any scorecard
-- row carrying one (see the header of mart_support_agent_scorecard.sql for the
-- measured counts), and the HANDLED denominator is what makes the numerator a subset
-- by construction rather than by the old coincidence. Restoring `…/ answered` would
-- still pass this test on the rows it checks today only where no unanswered callback
-- landed; it is preventive, not discriminating. What it does catch is any change
-- that breaks the relation while staying a plausible percentage — a denominator swap
-- that no longer coincides, a numerator taken from a different population, or a
-- change to what `interactions_handled` means — none of which the [0,100] bounds test
-- can see (measured: the bounds test passes unchanged on the old denominator).
--
-- ROUNDING: the published column is 2dp and so is the expectation here, so the
-- comparison allows 0.011. A NULL rate (nothing handled in the row's population) is
-- skipped — nothing is asserted about a rate that does not exist.

with rates as (
    select
        interaction_date,
        agent_id,
        interactions_handled,
        interactions_abandoned,
        abandon_rate_pct,
        round(100.0 * interactions_abandoned
              / nullif(interactions_handled, 0), 2)          as expected_abandon_rate_pct
    from {{ ref('mart_support_agent_scorecard') }}
)

select
    interaction_date,
    agent_id,
    interactions_handled,
    interactions_abandoned,
    abandon_rate_pct,
    expected_abandon_rate_pct
from rates
where abandon_rate_pct is not null
  and abs(abandon_rate_pct - expected_abandon_rate_pct) > 0.011
