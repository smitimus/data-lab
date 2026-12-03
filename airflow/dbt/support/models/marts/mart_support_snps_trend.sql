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
--
-- i.e. more responses than there were contacts to respond to, which is impossible
-- and should have been read as a modelling error immediately. The fix is to
-- attribute each survey to the DAY AND CHANNEL OF ITS INTERACTION, joining on the
-- channel-typed key (`interaction_id` is a bare UUID — schema.sql:233 — and the
-- channel says which relation it belongs to), so numerator and denominator are the
-- same population by construction.
--
-- ── THE DENOMINATOR IS THE SEND, AND IT ONLY BECAME MEASURABLE ON 2026-11-22 ──
-- Until verisim t_d2f7dae5, stg_support_surveys held RESPONDED surveys only:
-- /support/surveys hard-coded `is_complete = TRUE` with no parameter to lift it,
-- so the sent-and-never-answered rows were absent from the warehouse entirely
-- (27,161 of 27,356 served, every missing row unanswered). The rate this mart
-- published was therefore answered / contacts_closed — two different populations,
-- and it read ~100% for a second reason too: the generator re-drew the answer
-- decision on every tick (~2,880 draws a day), so an unanswered survey was
-- effectively always answered. Measured pre-fix: 100,406 of 100,407 surveys
-- complete on the long-running dev dir; 3-day backfill chat 0.838 / voice 0.670
-- against configured rates of 0.45 / 0.30.
--
-- The route now takes `is_complete`, the ingest reads BOTH halves, and the
-- generator makes ONE answer decision per row from `md5(survey_id)`. So the rate
-- is computed the way a response rate is defined:
--
--     response_rate_pct = answered / sent, both counted from THIS model's rows
--
-- `surveys_sent` is a count of SURVEYS, not of contacts. `contacts_closed` stays
-- beside it because the two numbers answer different questions, and their ratio
-- (surveys per contact) is how a change in the source's sampling would show up.
--
-- sNPS is computed over RESPONDENTS and nothing else (`has_nps`): an unanswered
-- survey has no score, so it belongs in the denominator and never in the
-- numerator. Non-response is not random — a caller who waited 20 minutes for an
-- answer and hung up is far less likely to fill in a survey than one answered in
-- 30 seconds — so an sNPS with no denominator beside it is the statistic most
-- likely to look best exactly when service is worst. There is no view of this
-- table in which `snps` appears without `surveys_sent`, `surveys_responded` and
-- `response_rate_pct` in the same row.
--
-- ── TICKET SURVEYS EXIST NOW ──
-- The ticket channel published ZERO surveys for two independent source-side
-- reasons, both fixed in t_d2f7dae5:
--   * the survey selector asks for tickets resolved 1-2 days before the simulated
--     instant, and `models/tickets.py` stamped `resolved_dt = NOW()` — the wall
--     clock of a backfill — instead of the simulated instant, so on any backfilled
--     window the selector matched nothing. It now stamps `sim_dt`;
--   * the per-tick answer draw above.
-- Measured after the fix on a 3-day backfill: 634 ticket surveys where the old
-- code produced none. A ticket series that starts later than voice/chat is a
-- coverage fact about the source's history, not a zero.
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
        s.has_nps,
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
-- Kept beside the survey counts because "surveys per contact" is how sampling — or
-- a coverage gap — becomes visible, not because it is the response denominator.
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
        -- Every survey SENT to a contact that day: the denominator. Includes the
        -- ones nobody answered — that is what reading both is_complete halves is
        -- for, and it is the whole point of the 2026-11-22 change.
        count(*)                                                       as surveys_sent,
        count(*) filter (where has_nps)                                as surveys_responded,
        count(*) filter (where csat_score is not null)                 as csat_responses,

        count(*) filter (where nps_bucket = 'promoter')               as promoters,
        count(*) filter (where nps_bucket = 'passive')                 as passives,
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
        -- NPS's own denominator: respondents. NOT surveys_sent — a non-respondent
        -- has no score to be a promoter or a detractor, and mixing the two is how
        -- a "sNPS" ends up near zero on a healthy queue.
        d.surveys_responded                                          as nps_responses,
        round(100.0 * d.promoters / nullif(d.surveys_responded, 0), 2)   as promoter_pct,
        round(100.0 * d.detractors / nullif(d.surveys_responded, 0), 2)  as detractor_pct,
        -- The standard sNPS. NOT avg_nps_score.
        round(100.0 * (d.promoters - d.detractors)
              / nullif(d.surveys_responded, 0), 2)                   as snps
    from daily d
)

select
    w.contact_date,
    w.channel,
    p.contacts_closed,
    p.contacts_resolved,
    w.surveys_responded,
    w.surveys_sent,
    -- TRUE when more surveys were sent that day than contacts the warehouse holds
    -- for it: the survey population then includes interactions this EDW does not
    -- attribute to that day (surveys for contacts before the ingested history), so
    -- `surveys_sent` is a LOWER bound on the true denominator. False on a complete
    -- history. Computed from the data rather than hard-coded, so it reports the
    -- evidence instead of asserting it.
    (w.surveys_sent > p.contacts_closed)                          as surveys_sent_is_estimated,
    round(100.0 * w.surveys_responded
          / nullif(w.surveys_sent, 0), 2)                          as response_rate_pct,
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
