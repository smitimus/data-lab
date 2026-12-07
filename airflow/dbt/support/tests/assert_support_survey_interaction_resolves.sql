{{ config(tags=['post_intermediate']) }}
-- Tag: reads int_support_interactions, so this must run AFTER run_intermediate.
-- The staging test step excludes the tag: dbt's eager indirect selection would
-- otherwise pull it in on the strength of its staging ref and run it against a
-- relation that step has not built (t_d6241414). The marts step selects
-- `path:tests`, so it still runs there too, tagged or not.
--
-- A survey's interaction_id must resolve to a real contact OF THE SURVEY'S OWN CHANNEL.
--
-- `interaction_id` is a bare UUID with NO foreign key (schema.sql:233 says so
-- explicitly): it is a call_id, a session_id or a ticket_id depending on
-- `channel`. Nothing at the database level stops a voice survey carrying a ticket's
-- id, and nothing stops it carrying an id that matches nothing at all.
--
-- The untyped version of this check is useless — a UUID will match whichever
-- relation happens to contain it — so the join is channel-typed on both sides. A
-- row here is one of exactly two things: a source defect writing the wrong kind of
-- id, or a contact our EDW does not hold because it predates the ingest window.
-- Both are worth a row; neither should be silently averaged into an NPS.
--
-- Held at `severity: warn` rather than error because the second cause is a data
-- WINDOW condition, not a corruption: an interaction from before the first
-- ingested day will legitimately fail to resolve, and failing the build for that
-- would make the mart unbuildable on a partial history.

select
    s.survey_id,
    s.channel,
    s.interaction_id,
    s.sent_dt
from {{ ref('stg_support_surveys') }} s
left join {{ ref('int_support_interactions') }} i
       on i.interaction_id = s.interaction_id
      and i.interaction_type = case s.channel
                                  when 'voice' then 'voice'
                                  when 'chat'  then 'chat'
                                  else 'ticket'
                              end
where i.interaction_id is null