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
-- WINDOW condition, not a corruption. Measured 2026-12-07 07:53 EST on both slots
-- with this file's own channel-typed predicate: 0 rows over 37,663 staged surveys
-- on test/107 and 0 over 36,298 on dev/106, and `support_dbt` ran green over that
-- stage on both slots — 107 at `manual__2026-12-07T12:56:15Z` (07:56 EST), 106 at
-- `manual_t_e2095aa8_dbt` (03:33 EST), `PASS=27 WARN=0 ERROR=0` in marts each.
-- The source agrees: join `survey.surveys` in the source database `support`
-- (service/host `verisim-support`, schema `survey`) to `support.tickets` /
-- `voice.calls` / `chat.sessions` on that same channel-typed key and it gives 0
-- unresolved of 37,702 on 107 and 0 of 36,332 on 106. That source relation is LIVE
-- — the generator keeps writing to it — so those two counts grow by tens per hour;
-- the staged counts are what each slot's last ingest read. The strict reading
-- therefore has no false positive on a fully ingested slot. It is still not a build
-- gate, because the window condition is one an OPERATOR can create with no
-- corruption anywhere:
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
-- `assert_e2e_fk_integrity` is `warn` for a mixed class rather than a single one:
-- a structural NULL-key floor (`reason='bonus'` opening loyalty rows with a NULL
-- transaction_id, which no ingest ever clears) plus a smaller ingest-lag class
-- that the six-hourly ingest heals — reported either way, corruption in neither.
-- Its own header says to re-measure the per-edge counts before quoting them, so
-- this one quotes the class and not the totals. `warn`
-- is not silent: dbt logs `WARN <n>` with this test's name and the path to its
-- compiled SQL, and exits 0 (measured on the probe project:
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