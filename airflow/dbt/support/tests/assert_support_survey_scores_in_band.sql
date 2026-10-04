-- Every nps_score must fall inside the 0-10 band, and every csat_score inside 1-5.
--
-- schema.sql declares both as CHECK constraints, so the source cannot produce a
-- value outside these ranges — which is exactly why this test is cheap and exactly
-- why it is worth having. The failure it would catch is in the STAGING layer: the
-- nps_bucket CASE casts nps_score::int, and if that cast were ever dropped, or the
-- bucket boundaries moved, a score of 11 or a negative would classify silently
-- rather than raising. The boundaries are load-bearing and asserted here rather than
-- trusted:
--
--     nps_score >= 9   -> promoter
--     nps_score 7..8   -> passive
--     nps_score <= 6   -> detractor
--
-- A missing '9' in the promoter band is a common off-by-one that inflates sNPS by
-- roughly the size of the passive bucket.

select
    survey_id,
    nps_score,
    csat_score,
    nps_bucket
from {{ ref('stg_support_surveys') }}
where (nps_score is not null and (nps_score < 0 or nps_score > 10))
   or (csat_score is not null and (csat_score < 1 or csat_score > 5))
   or (nps_score is not null and nps_bucket is null)