-- One interaction row per contact, whatever channel it arrived on.
--
-- WHY THIS EXISTS
-- The three channels share a vocabulary but not a schema:
--   tickets  created_dt / first_response_dt / resolved_dt / channel
--   calls    offered_dt / connect_dt         / end_dt  / direction (no channel col)
--   chat     started_dt / first_response_dt / ended_dt (no channel col)
-- A contact-centre question like "how fast do we answer, by channel" or "what is
-- FCR" has no single source table, and the three ways of answering it disagree
-- with each other:
--
--   * "time to first response" means different things. A call has no customer
--     message, so a call's answer time is speed_of_answer_seconds
--     (offered_dt -> connect_dt). Chat's must come from the message interleaving
--     (int_support_chat_first_response) rather than sessions.first_response_dt,
--     which the source asserts but does not always populate for a session
--     abandoned while waiting.
--   * "was it resolved without a second contact" is first_contact_resolution.
--     Only chat has an unambiguous in-session resolution (status='completed'), and
--     only voice has a source-stated disposition. Tickets need a definition, and
--     it has to be stated rather than implied — see `is_first_contact_resolution`.
--
-- The uniform facts this exposes — response_seconds, handle_seconds, resolution
-- state, customer, agent, queue, business date — are what the marts join on, so
-- they are computed ONCE here instead of three slightly different ways in three
-- mart queries. That is the difference between a service-level number a manager
-- can compare across channels and three numbers that only resemble each other.
--
-- GRAIN: one row per interaction_id, and interaction_id is unique ACROSS channels
-- only because the source's UUIDs are generated independently per table. Nothing
-- depends on that here: every column below is derived from the channel's own
-- tables, and `interaction_type` records which. The uniqueness that does matter is
-- enforced by int_support_interactions' own test (one row per channel +
-- interaction_id), which is the real key.
--
-- `is_first_contact_resolution` — the definition, stated once so it cannot drift:
--   voice  true  when disposition = 'resolved'
--          false when the call was transferred (a second queue had to take it) or
--                abandoned
--   chat   true  when status = 'completed' and the session did NOT transfer to a
--                ticket (the ticket is the second contact)
--   ticket true  when the ticket resolved on its own first pass: no reopen, and
--                no 'escalated' or 'reassigned' action in its audit trail
--                (`handoff_count = 0`).
--                A resolved-without-response ticket (silent close, no agent
--                reply — verisim t_529c17bb) meets that predicate unless it
--                was reopened or handed off on the way: it resolved without a
--                reply, but 13 of the 263 unanswered tickets on test/107
--                (2026-12-30) carried an escalated/reassigned action and 1 was
--                reopened, so 14 read FALSE and 249 read TRUE. The mart's
--                blended convention (mart_support_ticket_sla header) counts it
--                as an FCR under the same qualifier.
-- Anything else (an open interaction, a voicemail, a pending ticket) is false —
-- "not yet resolved" is not "resolved", and FCR computed as "everything not
-- currently open" would report a mature contact centre's backlog as its
-- achievement.
--
-- `response_seconds` is NULL — never 0 — when nobody responded. Coalescing an
-- unanswered contact to zero would put it at the front of every percentile and
-- make every average look better than reality, which is the same failure as
-- dropping abandoned calls from an ASA denominator.

with tickets as (
    select
        t.ticket_id                                as interaction_id,
        'ticket'                                  as interaction_type,
        t.created_dt                               as interaction_dt,
        t.created_date                             as interaction_date,
        t.customer_id,
        t.queue_id,
        t.queue_code,
        t.assigned_agent_id                        as agent_id,
        t.first_response_seconds                   as response_seconds,
        null::double precision                     as hold_seconds,
        t.touch_count                              as touch_count,
        t.reopen_count                             as reopen_count,
        t.channel                                  as channel_detail,
        t.priority,
        t.status                                   as interaction_status,
        t.sentiment,
        -- Available since verisim t_d2f7dae5: /support/tickets now projects
        -- category_id. No other channel has a category, so the union keeps a
        -- typed NULL for voice and chat — that asymmetry is the source's, and it
        -- is why a category cut is a TICKET cut.
        t.category_id,
        t.scenario_tag,
        t.is_resolved,
        t.is_closed,
        t.was_reopened,
        -- A ticket's HANDLE TIME is its whole resolve cycle: the source has no
        -- "agent picked this up" stamp and no end-of-work stamp, so
        -- created_dt -> resolved_dt is the only span that means anything. It is
        -- carried in the uniform fact list below as handle_seconds for exactly
        -- that reason, which is why it is projected HERE rather than added
        -- downstream — the build caught the omission as
        -- `column t.resolve_seconds does not exist` in tickets_enriched.
        t.resolve_seconds                          as handle_seconds,
        case
            when t.status = 'cancelled' then 'cancelled'
            when t.is_resolved then 'resolved'
            else 'open'
        end                                        as resolution_state
    from {{ ref('stg_support_tickets') }} t
),

-- Escalation/reassignment evidence for FCR. Counted per ticket in its own CTE
-- so the ticket CTE above stays a straight projection of staging.
ticket_handoffs as (
    select
        ticket_id,
        count(*) filter (where is_handoff)         as handoff_count,
        count(*) filter (where is_sla_breach)      as sla_breach_count,
        count(*) filter (where is_reopen)          as reopen_action_count
    from {{ ref('stg_support_ticket_actions') }}
    group by 1
),

tickets_enriched as (
    select
        t.*,
        coalesce(h.handoff_count, 0)               as handoff_count,
        coalesce(h.sla_breach_count, 0)            as sla_breach_count
    from tickets t
    left join ticket_handoffs h on h.ticket_id = t.interaction_id
),

calls as (
    select
        c.call_id                                  as interaction_id,
        'voice'                                   as interaction_type,
        c.offered_dt                               as interaction_dt,
        c.offered_date                             as interaction_date,
        c.customer_id,
        c.queue_id,
        c.queue_code,
        c.agent_id,
        c.speed_of_answer_seconds                 as response_seconds,
        c.hold_seconds::double precision          as hold_seconds,
        null::int                                  as touch_count,
        null::int                                  as reopen_count,
        c.direction                                as channel_detail,
        null::varchar(20)                          as priority,
        c.disposition                              as interaction_status,
        null::varchar(20)                          as sentiment,
        null::uuid                                 as category_id,
        c.scenario_tag,
        -- A call is never "resolved but open": disposition is terminal.
        case
            when c.abandoned then 'abandoned'
            else 'resolved'
        end                                        as resolution_state,
        c.has_ticket,
        c.was_transferred,
        c.handle_seconds
    from {{ ref('stg_support_voice_calls') }} c
),

-- Chat's first response, derived from the transcripts. NOT from
-- sessions.first_response_dt: that column is the source's assertion, it is NULL
-- for every session abandoned while waiting, and for an answered session the
-- message stream is the ground truth for WHEN the agent replied.
chat_first_response as (
    select
        session_id,
        min(sent_dt) filter (where is_from_agent)  as derived_first_response_dt
    from {{ ref('stg_support_chat_messages') }}
    where is_conversation_message
    group by 1
),

chat as (
    select
        s.session_id                               as interaction_id,
        'chat'                                     as interaction_type,
        s.started_dt                               as interaction_dt,
        s.started_date                             as interaction_date,
        s.customer_id,
        s.queue_id,
        s.queue_code,
        s.agent_id,
        case
            when fr.derived_first_response_dt is null then null
            else greatest(0, extract(epoch from (fr.derived_first_response_dt
                                                 - s.started_dt)))
        end                                        as response_seconds,
        null::double precision                     as hold_seconds,
        null::int                                  as touch_count,
        null::int                                  as reopen_count,
        s.platform                                 as channel_detail,
        null::varchar(20)                          as priority,
        s.status                                   as interaction_status,
        null::varchar(20)                          as sentiment,
        null::uuid                                 as category_id,
        s.scenario_tag,
        case
            when s.status = 'abandoned' then 'abandoned'
            when s.status = 'completed' then 'resolved'
            else 'open'
        end                                        as resolution_state,
        s.transferred_to_ticket,
        s.session_seconds                          as handle_seconds,
        -- The source's own claim, kept beside the derived value so a mart can
        -- report the difference rather than pick a winner silently.
        s.first_response_seconds                   as source_first_response_seconds
    from {{ ref('stg_support_chat_sessions') }} s
    left join chat_first_response fr on fr.session_id = s.session_id
),

unioned as (
    select
        interaction_id, interaction_type, interaction_dt, interaction_date,
        customer_id, queue_id, queue_code, agent_id,
        response_seconds, handle_seconds, hold_seconds,
        touch_count, reopen_count, handoff_count, sla_breach_count,
        channel_detail, priority, interaction_status, resolution_state,
        sentiment, category_id, scenario_tag
    from tickets_enriched

    union all

    select
        interaction_id, interaction_type, interaction_dt, interaction_date,
        customer_id, queue_id, queue_code, agent_id,
        response_seconds, handle_seconds, hold_seconds,
        touch_count, reopen_count,
        -- A transferred call IS a handoff: the second queue had to take it.
        case when was_transferred then 1 else 0 end as handoff_count,
        0::int as sla_breach_count,
        channel_detail, priority, interaction_status, resolution_state,
        sentiment, category_id, scenario_tag
    from calls

    union all

    select
        interaction_id, interaction_type, interaction_dt, interaction_date,
        customer_id, queue_id, queue_code, agent_id,
        response_seconds, handle_seconds, hold_seconds,
        touch_count, reopen_count,
        -- A chat that became a ticket handed off, by definition.
        case when transferred_to_ticket then 1 else 0 end as handoff_count,
        0::int as sla_breach_count,
        channel_detail, priority, interaction_status, resolution_state,
        sentiment, category_id, scenario_tag
    from chat
)

select
    u.interaction_id,
    u.interaction_type,
    u.interaction_dt,
    u.interaction_date,
    u.customer_id,
    u.queue_id,
    u.queue_code,
    u.agent_id,
    u.response_seconds,
    u.handle_seconds,
    u.hold_seconds,
    u.touch_count,
    u.reopen_count,
    u.handoff_count,
    u.sla_breach_count,
    u.channel_detail,
    u.priority,
    u.interaction_status,
    u.resolution_state,
    u.sentiment,
    u.category_id,
    u.scenario_tag,
    (u.response_seconds is not null)               as was_answered,
    (u.resolution_state = 'resolved')              as is_resolved,
    (u.resolution_state = 'abandoned')             as was_abandoned,
    -- The single definition of FCR for this pipeline, stated once in the header
    -- comment and applied once here — so "FCR" means one thing in every mart and
    -- dashboard that reports it. Note each branch is a POSITIVE claim of
    -- resolution on the first pass; an open or cancelled interaction falls
    -- through to false rather than to "not yet", which is what keeps a backlog
    -- out of the numerator.
    case u.interaction_type
        when 'voice' then u.interaction_status = 'resolved'
        when 'chat' then (
            u.interaction_status = 'completed'
            and u.handoff_count = 0
        )
        when 'ticket' then (
            -- resolution_state = 'resolved', NOT the projected is_resolved: the
            -- final select below already defines `is_resolved` from
            -- resolution_state, and inside this same SELECT list that alias is not
            -- yet in scope — Postgres resolves expressions against the FROM, so
            -- `u.is_resolved` (which the `unioned` CTE does not project either)
            -- raises `column u.is_resolved does not exist`. Referencing the same
            -- underlying expression is the fix, and there is now exactly one
            -- definition of "is this resolved" rather than two.
            u.resolution_state = 'resolved'
            and coalesce(u.reopen_count, 0) = 0
            and u.handoff_count = 0
        )
        else false
    end                                             as is_first_contact_resolution
from unioned u