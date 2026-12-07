{{ config(severity='warn', tags=['post_intermediate']) }}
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
-- id, or a contact our EDW does not hold because no load ever read it (see the
-- severity note below).
-- Both are worth a row; neither should be silently averaged into an NPS.
--
-- Held at `severity: warn` rather than error, because the second cause is a data
-- WINDOW condition, not a corruption. Measured 2026-12-07 on test/107 (the slot
-- that runs this project) and on dev/106: this test returns 0 rows over 37,663
-- staged surveys on 107, and the source agrees — 0 unresolved of 37,667
-- `support.surveys` on 107, 0 of 36,298 on 106 (whose EDW has no surveys yet, so
-- it is vacuously green there). The strict reading therefore has no false
-- positive on a fully ingested slot. It is still not a build gate, because the
-- window condition is one an OPERATOR can create with no corruption anywhere:
--
--   * the interaction parents are INCREMENTAL, and a params-windowed load —
--     `conf {"start_dt": ..., "end_dt": ...}` — takes the `not delta` branch in
--     support_ingest_api.ingest_table, which DELETES the whole raw table before
--     reading only that window. A bounded heal on tickets/calls/sessions
--     therefore leaves raw holding that window alone while the full survey
--     history is still there, and every survey of a contact outside the window
--     is unresolved through no fault of the data.
--   * the mart does not break on that state: mart_support_snps_trend INNER
--     JOINs the interaction, so an unresolved survey drops out of the day's
--     counts — that loss is exactly what this test reports — and the model
--     already publishes `surveys_sent_is_estimated` for a survey population
--     reaching contacts the warehouse does not hold.
--
-- Failing the build for that would make the marts unbuildable on a partial
-- history — the permanently-red gate this repo has ruled out. Grocery's
-- `assert_e2e_fk_integrity` is `warn` for the same class (ingest lag, not
-- corruption). `warn` is not silent: dbt logs `WARN <n>` with this test's name
-- and the path to its compiled SQL and exits 0 (measured on the probe project:
-- `Done. PASS=0 WARN=1 ERROR=0`, exit 0, against `ERROR=1`/exit 1 at `error`), so
-- the survey_ids behind a warning are one run of that query away — `warn`
-- reports the count, not the rows. Promote this to `error` once the source
-- guarantees resolvability AND no ingest path can leave an interaction table
-- windowed.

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