-- sNPS survey responses: one row per survey.
--
-- ── The row set is a DECLARED SUBSET of survey.surveys, and that is a source gap ──
-- /support/surveys hard-codes `is_complete = TRUE` into its WHERE clause and
-- exposes no parameter to lift it (t_f42c1bd4, measured on dev 2026-10-04:
-- `is_complete`, `complete` and `include_incomplete` were each tried; the
-- advertised total stayed pinned at 27,161 against a source table holding
-- 27,356). The 195 rows that are missing are exactly the 195 whose nps_score IS
-- NULL — the surveys that were sent and never answered.
--
-- So this table carries RESPONDED surveys only, and the exclusion is invisible in
-- the data: every row here looks answered. That is the dangerous part. An sNPS
-- computed over responses alone is exactly the statistic that flatters a contact
-- centre whose detractors do not reply, because non-response is itself
-- informative. mart_support_snps_trend therefore computes and reports a response
-- rate beside every score rather than presenting the sNPS as complete. When the
-- route grows the parameter, this becomes a full mirror and the response rate
-- becomes a real denominator instead of a bound on the missing rows.
--
-- ── interaction_id has NO foreign key, and the join must be channel-typed ──
-- interaction_id is a bare UUID — schema.sql:233 says so explicitly ("no FK",
-- call_id / session_id / ticket_id depending on channel). Joining it to the wrong
-- relation matches nothing; joining it to all three and taking any hit is wrong,
-- because the same UUID value can exist independently as a call_id and as a
-- ticket_id. Every join therefore carries `and <alias>.channel = '<relation>'`.
-- This model exposes interaction_id untyped on purpose: the channel IS the type,
-- and pretending otherwise in staging would push the mistake downstream where it
-- cannot be seen.

with source as (
    select * from {{ source('raw_survey', 'surveys') }}
),

renamed as (
    select
        survey_id::uuid                         as survey_id,
        channel,
        interaction_id::uuid                    as interaction_id,
        customer_id::uuid                       as customer_id,
        agent_id::uuid                          as agent_id,
        sent_dt::timestamp                      as sent_dt,
        responded_dt::timestamp                 as responded_dt,
        nps_score::int                          as nps_score,
        csat_score::int                         as csat_score,
        reason_tag,
        verbatim,
        (nps_score is not null)                 as has_nps,
        (csat_score is not null)                as has_csat,
        -- The cast is on the COMPARISON, not only the projection. `nps_score` is
        -- TEXT in the raw layer (every raw column is, by design), so a bare
        -- `nps_score >= 9` raises
        --   ERROR: operator does not exist: text >= integer
        -- even though the SELECT list above already casts it to int — Postgres
        -- resolves the CASE against the source column's type, not the alias.
        -- Comparing as text would also be WRONG, not merely failing: '10' < '9'
        -- lexicographically, so a 10 would classify as a detractor.
        case
            when nps_score is null then null
            when nps_score::int >= 9 then 'promoter'
            when nps_score::int >= 7 then 'passive'
            else 'detractor'
        end                                     as nps_bucket,
        case
            when responded_dt is null then null
            else greatest(0, extract(epoch from (responded_dt::timestamp
                                                 - sent_dt::timestamp)))
        end                                     as response_seconds,
        sent_dt::date                           as sent_date,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed