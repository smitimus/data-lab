{{ config(tags=['post_intermediate']) }}
-- Tag: reads int_support_interactions, so this must run AFTER run_intermediate.
-- The staging test step excludes the tag — eager indirect selection would pull it
-- in on the strength of any staging ref, and here it has none, so the tag is what
-- keeps the rule uniform rather than incidental (t_d6241414).
--
-- Voice abandonment is never attributed to an agent — and this test is the guard on
-- that structural fact, because mart_support_agent_scorecard's abandon_rate_pct
-- depends on it.
--
-- An abandoned VOICE call is one nobody answered, so the source leaves `agent_id`
-- NULL on it. Measured on dev 2026-11-21 over the full source: 3,789 abandoned calls,
-- 0 with an agent. CHAT is the exception the scorecard's column actually measures:
-- of 2,805 abandoned chat sessions, 991 carry an agent (the customer left after
-- connecting) and 1,814 do not (left while waiting). That asymmetry is documented
-- in the mart header and in marts.yml.
--
-- If this returns rows, voice has started attributing abandonment to an agent. The
-- scorecard's abandon_rate_pct would then include voice, its documented meaning
-- ("a chat signal in practice") would be wrong, and the header + description must be
-- revised deliberately rather than the test deleted.

select
    interaction_id,
    interaction_date,
    agent_id,
    interaction_status
from {{ ref('int_support_interactions') }}
where was_abandoned
  and interaction_type = 'voice'
  and agent_id is not null
