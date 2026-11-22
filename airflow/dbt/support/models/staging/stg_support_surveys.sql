-- sNPS surveys: one row per survey, the WHOLE relation.
--
-- ── The row set is a full mirror now, and that changed what the marts can say ──
-- Until verisim t_d2f7dae5 this model was a DECLARED SUBSET: /support/surveys
-- hard-coded `is_complete = TRUE` with no parameter to lift it, so raw_survey
-- held the answered surveys only (measured 2026-10-04: 27,161 served against
-- 27,356 in the relation, every missing row an unanswered survey). The exclusion
-- was invisible in the data — every row looked answered — which made an sNPS
-- computed here over respondents alone, exactly the statistic that flatters a
-- contact centre whose detractors do not reply.
--
-- The route now takes `is_complete` (default true, so existing callers are
-- unchanged) and `support_ingest_api` reads BOTH halves, so this model carries
-- the sent-and-never-answered rows too. Their `nps_score` and `responded_dt` are
-- NULL by construction, `has_nps` is false, and `nps_bucket` is NULL. Everything
-- downstream must therefore FILTER on `has_nps` where it means "a respondent" —
-- `mart_support_snps_trend` does, and takes `surveys_sent` from this model's own
-- row count rather than from an external denominator.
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
--
-- `created_at` / `updated_at` are the source's two clocks, exposed unchanged.
-- Neither is business time (`sent_dt` is): they are what the ingest windows on,
-- and they are here so a watermark can be audited from the warehouse instead of
-- only from the loader's log. A survey is inserted unanswered and ANSWERED IN
-- PLACE, so `updated_at` is the only column that says when its answer landed.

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
        -- TRUE for a survey that was answered. The source flips it in place, in
        -- the same UPDATE that stamps responded_dt and the score, so it agrees
        -- with `has_nps` on every row today (measured 2026-11-22: 0 rows differ)
        -- — kept as its own column because it is the SOURCE's claim, and a reader
        -- comparing the two is how a future disagreement would be noticed.
        coalesce(is_complete::boolean, false)   as is_complete,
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
        created_at::timestamptz                 as created_at,
        updated_at::timestamptz                 as updated_at,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed
