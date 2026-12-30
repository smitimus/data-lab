{{ config(tags=['post_marts']) }}
-- Tag: reads every mart_support_* model, so this must run AFTER run_marts. Both
-- pre-mart test steps exclude the tag (t_d6241414).
--
-- Every percentage in the support marts must land inside [0, 100].
--
-- These are not decorative assertions. Each of these columns is a rate whose
-- numerator and denominator come from different places, and each has a specific
-- way of going wrong that produces a number which still *looks* like a rate:
--
--   * response_rate_pct exceeded 100% on the first build of
--     mart_support_snps_trend (measured 122.09% and 105.05%), because responses
--     were attributed to the survey's sent_date while the denominator counted the
--     contact's interaction_date — two populations either side of a 1-day lag.
--   * A coalesce of an unanswered contact's NULL response to 0 would pull every
--     average toward zero while leaving the row count unchanged.
--   * A denominator that switched to a population the numerator is not a subset of
--     produces a ratio above 1 with no error at all.
--
-- The build does not fail on any of these; they are the failures that look like
-- data. So the bound is asserted here, per mart, and a row means a number on a
-- dashboard is wrong.

-- Every mart's percentage columns, unioned so one failing column is named rather
-- than hidden behind a model's own test list.

select 'ticket_sla.sla_compliance_pct' as column_name, ticket_date as grain_date,
       sla_compliance_pct as value
from {{ ref('mart_support_ticket_sla') }}
where sla_compliance_pct > 100 or sla_compliance_pct < 0

union all
select 'ticket_sla.sla_breach_pct', ticket_date, sla_breach_pct
from {{ ref('mart_support_ticket_sla') }}
where sla_breach_pct > 100 or sla_breach_pct < 0

union all
select 'ticket_sla.first_contact_resolution_pct', ticket_date,
       first_contact_resolution_pct
from {{ ref('mart_support_ticket_sla') }}
where first_contact_resolution_pct > 100 or first_contact_resolution_pct < 0

union all
select 'ticket_sla.reopen_pct', ticket_date, reopen_pct
from {{ ref('mart_support_ticket_sla') }}
where reopen_pct > 100 or reopen_pct < 0

union all
select 'voice_service_level.abandonment_pct', offered_date, abandonment_pct
from {{ ref('mart_support_voice_service_level') }}
where abandonment_pct > 100 or abandonment_pct < 0

union all
select 'voice_service_level.resolution_pct', offered_date, resolution_pct
from {{ ref('mart_support_voice_service_level') }}
where resolution_pct > 100 or resolution_pct < 0

union all
select 'voice_service_level.strict_resolution_pct', offered_date,
       strict_resolution_pct
from {{ ref('mart_support_voice_service_level') }}
where strict_resolution_pct > 100 or strict_resolution_pct < 0

union all
select 'snps_trend.response_rate_pct', contact_date, response_rate_pct
from {{ ref('mart_support_snps_trend') }}
where response_rate_pct > 100 or response_rate_pct < 0

union all
select 'snps_trend.snps', contact_date, snps
from {{ ref('mart_support_snps_trend') }}
where snps > 100 or snps < -100

union all
select 'snps_trend.promoter_pct', contact_date, promoter_pct
from {{ ref('mart_support_snps_trend') }}
where promoter_pct > 100 or promoter_pct < 0

union all
select 'snps_trend.detractor_pct', contact_date, detractor_pct
from {{ ref('mart_support_snps_trend') }}
where detractor_pct > 100 or detractor_pct < 0

union all
select 'snps_trend.surveys_gt_sent', contact_date,
       surveys_responded::double precision
from {{ ref('mart_support_snps_trend') }}
where surveys_responded > surveys_sent

union all
select 'agent_scorecard.handoff_ratio', interaction_date, handoff_ratio
from {{ ref('mart_support_agent_scorecard') }}
where handoff_ratio > 100 or handoff_ratio < 0

union all
select 'agent_scorecard.first_contact_resolution_pct', interaction_date,
       first_contact_resolution_pct
from {{ ref('mart_support_agent_scorecard') }}
where first_contact_resolution_pct > 100 or first_contact_resolution_pct < 0

union all
-- Abandoned over HANDLED. A value above 100 means the numerator escaped its own
-- denominator (the defect this column shipped with: abandoned/answered, where an
-- abandoned contact can never be answered).
select 'agent_scorecard.abandon_rate_pct', interaction_date, abandon_rate_pct
from {{ ref('mart_support_agent_scorecard') }}
where abandon_rate_pct > 100 or abandon_rate_pct < 0

union all
select 'agent_scorecard.agent_snps', interaction_date, agent_snps
from {{ ref('mart_support_agent_scorecard') }}
where agent_snps > 100 or agent_snps < -100

-- mart_support_category_mix (t_474c3b27): shares and rates over the ticket
-- category. Dateless per-category snapshot, so grain_date is NULL.
union all
select 'category_mix.ticket_share_pct', null::date, ticket_share_pct
from {{ ref('mart_support_category_mix') }}
where ticket_share_pct > 100 or ticket_share_pct < 0

union all
select 'category_mix.first_contact_resolution_pct', null::date,
       first_contact_resolution_pct
from {{ ref('mart_support_category_mix') }}
where first_contact_resolution_pct > 100 or first_contact_resolution_pct < 0

union all
select 'category_mix.reopen_pct', null::date, reopen_pct
from {{ ref('mart_support_category_mix') }}
where reopen_pct > 100 or reopen_pct < 0

-- mart_support_customer_value (t_474c3b27): shares and rates over the customer
-- value band. Dateless per-tier snapshot, so grain_date is NULL.
union all
select 'customer_value.customer_share_pct', null::date, customer_share_pct
from {{ ref('mart_support_customer_value') }}
where customer_share_pct > 100 or customer_share_pct < 0

union all
select 'customer_value.contact_rate_pct', null::date, contact_rate_pct
from {{ ref('mart_support_customer_value') }}
where contact_rate_pct > 100 or contact_rate_pct < 0

union all
select 'customer_value.contacts_share_pct', null::date, contacts_share_pct
from {{ ref('mart_support_customer_value') }}
where contacts_share_pct > 100 or contacts_share_pct < 0

union all
select 'customer_value.repeat_contact_pct', null::date, repeat_contact_pct
from {{ ref('mart_support_customer_value') }}
where repeat_contact_pct > 100 or repeat_contact_pct < 0

union all
select 'customer_value.resolution_pct', null::date, resolution_pct
from {{ ref('mart_support_customer_value') }}
where resolution_pct > 100 or resolution_pct < 0

union all
select 'customer_value.first_contact_resolution_pct', null::date,
       first_contact_resolution_pct
from {{ ref('mart_support_customer_value') }}
where first_contact_resolution_pct > 100 or first_contact_resolution_pct < 0