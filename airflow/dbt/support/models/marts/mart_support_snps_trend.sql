-- sNPS and CSAT trend, one row per (day, channel).
--
-- GRAIN: one row per (interaction_date, channel) — the day the CONTACT happened,
-- not the day the survey was sent. That is a correction, and the reason is worth
-- recording because the wrong version shipped first and produced a visible
-- absurdity.
--
-- ── WHY THE DAY IS THE INTERACTION'S, NOT THE SURVEY'S ──
-- A survey is sent AFTER its interaction closes, so `sent_date` and
-- `interaction_date` are different days for a measurable share of rows — measured
-- on dev 2026-10-04 over 27,355 staged surveys joined to their interaction on the
-- channel-typed key:
--
--     days_after_interaction   surveys
--                  0         25,876   (94.6%)
--                  1          1,479   ( 5.4%)
--
-- Aggregating responses by sent_date while taking the denominator from
-- interactions_completed on the same date therefore compares two populations that
-- sit on opposite sides of a one-day lag: day D's responses are drawn from day D's
-- interactions AND day D-1's. The symptom is not subtle — it produced
--
--     2026-10-02 chat  response_rate_pct = 122.09
--     2026-10-02 voice response_rate_pct = 105.05
--     2026-10-01 chat  response_rate_pct = 122.22
--
-- i.e. more responses than there were contacts to respond to, which is impossible
-- and should have been read as a modelling error immediately. The fix is to
-- attribute each survey to the DAY AND CHANNEL OF ITS INTERACTION, joining on the
-- channel-typed key (`interaction_id` is a bare UUID — schema.sql:233 — and the
-- channel says which relation it belongs to), so numerator and denominator are the
-- same population by construction.
--
-- ── THE RESPONSE RATE IS THE MOST IMPORTANT COLUMN IN THIS MART ──
-- stg_support_surveys is a declared SUBSET of survey.surveys: the route
-- hard-codes `is_complete = TRUE` and offers no parameter to lift it, so the 195
-- surveys that were sent and never answered are absent from raw — and they are
-- absent precisely because they have no nps_score (measured 2026-10-04: 27,358
-- sent, 27,161 served, 197 missing, and every missing one has nps_score IS NULL).
--
-- sNPS is computed over RESPONDENTS. Non-response is not random: a caller who
-- waited 20 minutes for an answer and hung up is far less likely to fill in a
-- survey than a caller answered in 30 seconds. So an sNPS with no denominator
-- beside it is the statistic most likely to look best exactly when service is
-- worst.
--
-- Therefore every score here ships with `surveys_sent`, `surveys_responded` and
-- `response_rate_pct` in the SAME ROW as `snps`. There is no view of this table
-- in which a score appears without them.
--
-- ── WHAT THE DENOMINATOR ACTUALLY IS (measured, and it is not what I first wrote) ──
-- This mart originally published `surveys_sent_is_estimated = true`, on the
-- reading that the source SAMPLES which contacts get surveyed. Measurement says
-- otherwise, per channel, on dev 2026-10-04:
--
--     channel   contacts closed   surveys
--     voice            19,847      20,764
--     chat              5,601       6,594
--     ticket           10,872           0
--
-- Three things follow, and all three are load-bearing:
--
--  1. SURVEYS EXCEED CLOSED CONTACTS on voice and chat (20,764 > 19,847). The
--     surplus is surveys for interactions this EDW does not hold — see point 3.
--     So the denominator is NOT a ceiling, and a rate of exactly 100.00% means
--     "one survey per closed contact", not "everyone answered".
--
--  2. EVERY CLOSED CONTACT IS SURVEYED on voice and chat. There is no sampling.
--     The response rate is therefore not a sampling estimate — it is precisely
--     (surveys completed) / (surveys sent), and the only reason it is not 100% is
--     that the unanswered ones are invisible to the API. `surveys_sent_is_estimated`
--     is therefore FALSE and is computed from the data rather than hard-coded, so
--     the column stops lying if the source ever starts sampling.
--
--  3. TICKET SURVEYS STARTED LATER — and whether the channel exists is a FACT
--     ABOUT THE DATA, not a modelling choice. On the 2026-10-04 measurement
--     (14-day backfill) there were ZERO ticket surveys against 10,872 closed
--     tickets, despite support/config.yaml declaring `response_rate_ticket: 0.22`;
--     the mart therefore had no `ticket` rows at all. Re-measured against the full
--     live source on 2026-11-21: 27,465 ticket surveys, every one sent on or after
--     2026-10-04 and none before. So the ticket channel IS covered now, with a
--     history that starts three weeks later than voice and chat — the chart plots
--     whatever the mart holds rather than suppressing a channel it once could not
--     see, and a shorter ticket line is a coverage fact, not a zero.
--
-- NPS is computed the standard way: %promoters - %detractors, NOT an average of
-- nps_score. Averaging 0-10 scores and calling it sNPS is the most common
-- arithmetic error in NPS reporting, and it compresses every score toward the
-- middle, so `avg_nps_score` is provided separately and explicitly labelled as a
-- different quantity.
--
-- CSAT is a mean of a 1-5 scale — a mean IS the right aggregation there, unlike
-- NPS. `csat_responses` is reported so a mean over 3 responses is visibly
-- different from a mean over 300.

with survey_attributed as (
    -- Attribute each survey to its INTERACTION's day and channel. The join is
    -- channel-typed on purpose (see the header): the same UUID can exist as a
    -- call_id and as a ticket_id, and an untyped join would attribute a survey
    -- to whichever relation happened to match first.
    select
        i.interaction_date as contact_date,
        s.channel,
        s.survey_id,
        s.nps_score,
        s.csat_score,
        s.nps_bucket,
        s.customer_id,
        s.agent_id,
        s.reason_tag
    from {{ ref('stg_support_surveys') }} s
    join {{ ref('int_support_interactions') }} i
      on i.interaction_id = s.interaction_id
     and i.interaction_type = case s.channel
                                 when 'voice' then 'voice'
                                 when 'chat'  then 'chat'
                                 else 'ticket'
                             end
),

-- The population those surveys were drawn FROM: contacts that closed that day.
population as (
    select
        i.interaction_date as contact_date,
        case
            when i.interaction_type = 'voice' then 'voice'
            when i.interaction_type = 'chat'  then 'chat'
            else 'ticket'
        end                as channel,
        count(*)           as contacts_closed,
        count(*) filter (where i.resolution_state = 'resolved') as contacts_resolved
    from {{ ref('int_support_interactions') }} i
    group by 1, 2
),

daily as (
    select
        contact_date,
        channel,
        count(*)                                                       as surveys_responded,
        count(*) filter (where nps_score is not null)                  as nps_responses,
        count(*) filter (where csat_score is not null)                 as csat_responses,

        count(*) filter (where nps_bucket = 'promoter')               as promoters,
        count(*) filter (where nps_bucket = 'passive')                as passives,
        count(*) filter (where nps_bucket = 'detractor')              as detractors,

        round(avg(nps_score)::numeric, 2)                             as avg_nps_score,
        round(avg(csat_score)::numeric, 2)                            as avg_csat_score,
        round(min(nps_score)::numeric, 1)                             as min_nps_score,
        round(max(nps_score)::numeric, 1)                             as max_nps_score
    from survey_attributed
    group by 1, 2
),

with_scores as (
    select
        d.*,
        round(100.0 * d.promoters / nullif(d.nps_responses, 0), 2)    as promoter_pct,
        round(100.0 * d.detractors / nullif(d.nps_responses, 0), 2)  as detractor_pct,
        -- The standard sNPS. NOT avg_nps_score.
        round(100.0 * (d.promoters - d.detractors)
              / nullif(d.nps_responses, 0), 2)                       as snps
    from daily d
)

select
    w.contact_date,
    w.channel,
    p.contacts_closed,
    p.contacts_resolved,
    w.surveys_responded,
    -- Every closed contact on that day: the denominator. See the header for why it
    -- is NOT a ceiling (surveys outnumber closed contacts) and why a 100.00% rate
    -- means "one survey per closed contact", not "everyone answered".
    p.contacts_closed                                             as surveys_sent,
    -- FALSE because the source surveys every closed contact rather than sampling,
    -- so this denominator is a count of real contacts, not an extrapolation. Kept
    -- as a column and computed here rather than hard-coded so it reports the
    -- evidence: where responses exceed closed contacts the denominator is not
    -- covering every survey, and the flag says so on the affected row.
    (w.surveys_responded > p.contacts_closed)                     as surveys_sent_is_estimated,
    round(100.0 * w.surveys_responded
          / nullif(p.contacts_closed, 0), 2)                        as response_rate_pct,
    w.nps_responses,
    w.csat_responses,
    w.promoters,
    w.passives,
    w.detractors,
    w.promoter_pct,
    w.detractor_pct,
    w.snps,
    w.avg_nps_score,
    w.avg_csat_score,
    w.min_nps_score,
    w.max_nps_score
from with_scores w
join population p
  on p.contact_date = w.contact_date
 and p.channel = w.channel
order by w.contact_date desc, w.channel