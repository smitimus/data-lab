-- Agent scorecard, one row per (day, agent).
--
-- GRAIN: one row per (interaction_date, agent_id).
--
-- WHO IS IN THE DENOMINATOR
-- Agents only, and only agents attributed work. `department in
-- ('agent','team_lead')` matches the source's own agent-performance endpoint
-- (base/api/main.py:3265), so this mart and the API agree on who an agent is.
-- Note that team leads are counted as agents: they take contacts, and excluding
-- them would quietly move their volume onto the agents they helped.
--
-- Since verisim t_4b597c40 (1.3.19) the source ROUTES to them too: a ticket's
-- assigned_agent_id, a voice call's agent_id and a chat session's agent_id can
-- name an active `team_lead` employee — routing is on the two contact
-- departments plus the queue skill — so team-lead rows are generated rather
-- than hypothetical. Measured on test/107 2026-12-30 after the delta re-ingest:
-- 27 `team_lead` rows of 2,930 (11 distinct team-lead agents on the newest day)
-- and 0 `qa`/`training`/`management` rows on tickets, voice or chat.
--
-- SHARE CAVEAT before ranking on a fresh slot: team leads are seeded with all
-- six queue codes in `skill_groups` while agents hold 1-3, so queue-skill
-- routing sends team leads a large share of contacts. In verisim-dev's fresh
-- 30-day probe of 11 team leads in 57 contact-department employees that was
-- tickets 6,465/13,348, voice 11,760/24,017 and chat 3,579/7,615 — 47-49%. On
-- test/107 it is lower — 11 team leads in 91 active contact-department
-- employees — and lower again on a delta-fed slot, because the created_at delta
-- ingest leaves historical days agent-only until the source is reseeded.
-- `handle_seconds_vs_typical` compares each agent to the per-day peer MEDIAN,
-- which a high-volume team-lead population moves too — a fact about the
-- staffing seed, not about performance.
--
-- WORK ATTRIBUTION — THE PART THAT IS EASY TO GET WRONG
-- `assigned_agent_id` / `agent_id` holds only the LAST assignee. An agent who
-- handled a ticket and then handed it to a colleague still shows the colleague as
-- the owner, so "tickets handled" taken from the ticket is an undercount for
-- exactly the agents who share work — and a scorecard that undercounts sharers
-- will rank them below agents who kept everything.
--
-- So the mart reports BOTH and labels them:
--   tickets_owned      from the interaction's current agent  (the ticket table's view)
--   ticket_actions_taken from the audit trail               (the work actually done)
-- A gap between them is not an inconsistency to reconcile away — it is the
-- measure of how much of each agent's work was handed on, and it is exposed as
-- `handoff_ratio` rather than folded into a single number.
--
-- aht_factor and skill_groups ARE NOT CARRIED. Both exist on hr.employees
-- (schema.sql:54-55) but neither is projected by the /support/hr/employees route
-- (verified against the live route's key list on dev 2026-10-04), so neither
-- reaches this mart. That removes the two things a scorecard would normally use to
-- normalise handle time — a per-agent target, and a routing-skill check — so this
-- mart compares each agent to the per-day MEDIAN across agents instead, which is
-- a factual peer comparison and not a target the agent was measured against.
-- Consequence, stated rather than papered over: "was this agent qualified for
-- this queue?" is not answerable from this source.
--
-- THERE IS NO PER-AGENT ABANDON RATE FOR VOICE, and there cannot be one.
-- An abandoned VOICE call is one nobody answered, so the source leaves `agent_id`
-- NULL on it (stg_support_voice_calls: "NULL for an abandoned call"). Measured on
-- dev 2026-11-21 over the full source: 3,789 abandoned calls, 0 with an agent.
-- Voice abandonment is therefore a QUEUE fact and is measured over OFFERED calls
-- in mart_support_voice_service_level (`abandonment_pct`), which is the only place
-- it has an honest denominator.
--
-- CHAT IS DIFFERENT, and the column below exists because the data says so.
-- Measured on the same run: of 2,805 abandoned chat sessions, 991 DO carry an
-- agent — a customer who left after being connected is attributable to the agent
-- they were talking to — while 1,814 (abandoned while waiting) carry none. So the
-- measure is computable for part of the population, and it is defined over
-- HANDLED contacts, not answered ones:
--
--   abandon_rate_pct = 100 * interactions_abandoned / interactions_handled
--
-- The denominator is every interaction attributed to this agent (the same
-- population as the rest of the row), so the numerator is a subset of it by
-- construction. The version this replaces divided by interactions_answered, and that
-- is NOT a repair of a column that read about zero: was_answered is
-- `response_seconds is not null` (int_support_interactions) and — as measured on dev
-- 2026-11-21, BEFORE verisim t_d7b54aac — every agent-attributed interaction in this
-- source carried a response timestamp, so answered and handled coincided on all 4,858
-- scorecard rows then (the old column published identical values: 828 non-zero rows,
-- 1.021% overall, max 50.00, 0 of 4,858 rows different). HANDLED is chosen because the
-- subset relation should hold by construction rather than by coincidence of the
-- data: an agent-attributed row with no response yet shrinks `answered` under the
-- numerator, and a denominator that can fall below its own numerator is how an
-- "abandon rate" ends up above 100%.
--
-- SINCE verisim t_d7b54aac (1.3.18) that hazard is LIVE, not hypothetical: an
-- outbound callback always carries `agent_id`, and an UNANSWERED callback has
-- connect_dt NULL → response_seconds NULL → was_answered FALSE while the row is still
-- handled and agent-attributed. So `interactions_answered` is now strictly below
-- `interactions_handled` on any scorecard row carrying an unanswered callback, and a
-- denominator of `answered` would let the numerator exceed it on a row whose only
-- abandoned interaction is a chat one. The HANDLED denominator is the reason
-- `assert_support_abandon_rate_definition` still holds.
--
-- OUTBOUND CALLBACKS ENTER THIS MART TOO (documented in the voice mart header and
-- README): calls through int_support_interactions are `where i.agent_id is not null`,
-- so every outbound callback is counted in `calls_handled` / `interactions_handled`;
-- `interactions_resolved` counts every outbound row, answered OR NOT (voice
-- `is_resolved` is `resolution_state = 'resolved'`, and voice `resolution_state` is
-- 'abandoned' only when `abandoned` — always false on outbound — the same treatment an
-- inbound voicemail already gets; `is_first_contact_resolution` is still
-- `interaction_status = 'resolved'`, so a voicemail callback is not counted there);
-- `avg_response_seconds` gains answered callbacks' short dialer+ring response;
-- answered callbacks' handle_seconds enters `avg_handle_seconds` / `handle_minutes`
-- while unanswered ones have handle_seconds NULL.
--
-- Read it as "share of this agent's contacts that ended abandoned"; it is a CHAT
-- signal in practice, because voice contributes no numerator. The queue-level
-- `abandonment_pct` (over offered) remains the ACD number and the two are not
-- interchangeable.
-- `assert_support_abandon_rate_definition` pins the formula row by row.
-- `assert_support_voice_abandonment_has_no_agent` guards the structural half: if
-- voice ever starts attributing abandonment to an agent, this mart's meaning
-- widens and the header must be revisited.

with agents as (
    select
        e.employee_id,
        e.full_name,
        e.department,
        e.job_title,
        e.location_id,
        e.hourly_rate,
        e.status,
        l.location_name,
        l.location_type
    from {{ ref('stg_support_hr_employees') }} e
    left join {{ ref('stg_support_hr_locations') }} l on l.location_id = e.location_id
    where e.department in ('agent', 'team_lead')
),

-- Effort actually performed, from the audit trail. Every action type counts as
-- work — a status change is work — so this is a genuine effort proxy rather than
-- a reassignment count.
actions_taken as (
    select
        a.performed_by                           as agent_id,
        a.created_dt::date                       as interaction_date,
        count(*)                                 as ticket_actions_taken,
        count(*) filter (where is_handoff)       as handoffs_made,
        count(*) filter (where is_sla_breach)    as sla_breaches_recorded
    from {{ ref('stg_support_ticket_actions') }} a
    where a.performed_by is not null
    group by 1, 2
),

comments_written as (
    select
        c.author_id                              as agent_id,
        c.created_dt::date                       as interaction_date,
        count(*)                                 as comments_written,
        count(*) filter (where c.is_internal)    as internal_notes_written,
        -- Customer-visible replies: the effort a customer actually receives. An
        -- internal note is work but it is not correspondence, so mixing them
        -- overstates responsiveness.
        count(*) filter (where not c.is_internal) as customer_replies_written
    from {{ ref('stg_support_ticket_comments') }} c
    where c.author_id is not null
    group by 1, 2
),

interactions as (
    select
        i.agent_id,
        i.interaction_date,
        count(*)                                                             as interactions_handled,
        count(*) filter (where i.was_answered)                                as interactions_answered,
        -- Abandoned interactions attributed to this agent. Non-zero for chat
        -- (customer left after connecting); always 0 for voice, which carries no
        -- agent on an abandoned call. See the header.
        count(*) filter (where i.was_abandoned)                               as interactions_abandoned,
        count(*) filter (where i.is_resolved)                                 as interactions_resolved,
        count(*) filter (where i.is_first_contact_resolution)                 as first_contact_resolutions,
        count(*) filter (where i.interaction_type = 'ticket')                 as tickets_owned,
        count(*) filter (where i.interaction_type = 'voice')                  as calls_handled,
        count(*) filter (where i.interaction_type = 'chat')                   as chats_handled,
        count(*) filter (where i.handoff_count > 0)                           as interactions_handed_off,
        round(avg(i.response_seconds)
              filter (where i.response_seconds is not null)::numeric, 1)      as avg_response_seconds,
        round(avg(i.handle_seconds)
              filter (where i.handle_seconds is not null)::numeric, 1)        as avg_handle_seconds,
        round(sum(i.handle_seconds)::numeric / 60, 1)                        as handle_minutes
    from {{ ref('int_support_interactions') }} i
    where i.agent_id is not null
    group by 1, 2
),

survey_response as (
    select
        s.agent_id,
        s.sent_date                        as interaction_date,
        count(*)                           as survey_responses,
        count(*) filter (where s.nps_bucket = 'promoter')  as promoters,
        count(*) filter (where s.nps_bucket = 'detractor') as detractors,
        round(avg(s.csat_score)::numeric, 2) as avg_csat_score
    from {{ ref('stg_support_surveys') }} s
    where s.agent_id is not null
    group by 1, 2
),

-- Median handle time across agents for the same day: a factual peer comparison,
-- independent of anyone's aht_factor.
peer as (
    select
        interaction_date,
        percentile_cont(0.5) within group (order by avg_handle_seconds) as median_agent_handle_seconds
    from interactions
    where avg_handle_seconds is not null
    group by 1
),

combined as (
    select
        a.employee_id                                          as agent_id,
        a.full_name,
        a.department,
        a.job_title,
        a.location_id,
        a.location_name,
        a.hourly_rate,
        i.interaction_date,
        coalesce(i.interactions_handled, 0)                    as interactions_handled,
        coalesce(i.interactions_answered, 0)                   as interactions_answered,
        coalesce(i.interactions_abandoned, 0)                  as interactions_abandoned,
        coalesce(i.interactions_resolved, 0)                   as interactions_resolved,
        coalesce(i.first_contact_resolutions, 0)               as first_contact_resolutions,
        coalesce(i.tickets_owned, 0)                           as tickets_owned,
        coalesce(i.calls_handled, 0)                           as calls_handled,
        coalesce(i.chats_handled, 0)                           as chats_handled,
        coalesce(i.interactions_handed_off, 0)                 as interactions_handed_off,
        i.avg_response_seconds,
        i.avg_handle_seconds,
        coalesce(i.handle_minutes, 0)                          as handle_minutes,
        coalesce(at.ticket_actions_taken, 0)                   as ticket_actions_taken,
        coalesce(at.handoffs_made, 0)                          as handoffs_made,
        coalesce(at.sla_breaches_recorded, 0)                  as sla_breaches_recorded,
        coalesce(cw.comments_written, 0)                       as comments_written,
        coalesce(cw.internal_notes_written, 0)                 as internal_notes_written,
        coalesce(cw.customer_replies_written, 0)               as customer_replies_written,
        coalesce(sr.survey_responses, 0)                       as survey_responses,
        coalesce(sr.promoters, 0)                              as promoters,
        coalesce(sr.detractors, 0)                             as detractors,
        sr.avg_csat_score,
        p.median_agent_handle_seconds
    from agents a
    join interactions i on i.agent_id = a.employee_id
    left join actions_taken at
           on at.agent_id = a.employee_id and at.interaction_date = i.interaction_date
    left join comments_written cw
           on cw.agent_id = a.employee_id and cw.interaction_date = i.interaction_date
    left join survey_response sr
           on sr.agent_id = a.employee_id and sr.interaction_date = i.interaction_date
    left join peer p on p.interaction_date = i.interaction_date
)

select
    c.agent_id,
    c.full_name,
    c.department,
    c.job_title,
    c.location_id,
    c.location_name,
    c.hourly_rate,
    c.interaction_date,
    c.interactions_handled,
    c.interactions_answered,
    c.interactions_resolved,
    c.tickets_owned,
    c.calls_handled,
    c.chats_handled,
    c.interactions_abandoned,
    c.ticket_actions_taken,
    c.handoffs_made,
    c.comments_written,
    c.internal_notes_written,
    c.customer_replies_written,
    c.handle_minutes,
    c.avg_response_seconds,
    c.avg_handle_seconds,
    c.median_agent_handle_seconds,
    -- Factual peer comparison, NOT a per-agent target. aht_factor — the column
    -- that would supply one — is not projected by the source route, so this is the
    -- strongest handle-time normalisation the data supports. See the header note.
    --
    -- ::numeric on the difference: both operands are double precision (avg() of an
    -- extract(epoch) is a double), and Postgres has no `round(double precision,
    -- integer)` — it raised exactly that. Casting first is the fix.
    round((c.avg_handle_seconds - c.median_agent_handle_seconds)::numeric, 1)
                                                                 as handle_seconds_vs_typical,
    -- The measure of shared work, not an inconsistency to hide.
    round(100.0 * c.interactions_handed_off
          / nullif(c.interactions_handled, 0), 2)             as handoff_ratio,
    round(100.0 * c.first_contact_resolutions
          / nullif(c.interactions_handled, 0), 2)             as first_contact_resolution_pct,
    -- Abandoned over HANDLED, not over answered: over HANDLED the numerator is a
    -- subset of its denominator by construction. The two denominators coincided on
    -- the 2026-11-21 data (every agent-attributed interaction carried a response
    -- timestamp then), so this is a definitional choice, not a numeric repair — and
    -- since verisim t_d7b54aac (1.3.18) the hazard a row with agent attribution but
    -- no response is real: an unanswered outbound callback has was_answered false.
    -- See the header. Non-zero for chat only (voice abandonment has no agent).
    round(100.0 * c.interactions_abandoned
          / nullif(c.interactions_handled, 0), 2)             as abandon_rate_pct,
    c.survey_responses,
    c.promoters,
    c.detractors,
    round(100.0 * (c.promoters - c.detractors)
          / nullif(c.survey_responses, 0), 2)                  as agent_snps,
    c.avg_csat_score,
    c.sla_breaches_recorded
from combined c
order by c.interaction_date desc, c.interactions_handled desc