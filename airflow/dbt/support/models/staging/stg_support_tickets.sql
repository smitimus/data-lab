-- The ticketing fact: one row per ticket.
--
-- The four lifecycle stamps are the whole of the SLA story and the reason this
-- table is the spine of the pipeline:
--   created_dt          when it arrived
--   first_response_dt   when an agent first replied  -> response SLA
--   resolved_dt         when it was fixed             -> resolution SLA
--   closed_dt           when the customer let it go   -> reopen detection
--
-- Ordering is not guaranteed by the source, so every interval below is derived
-- here rather than assumed. Two shapes matter for the marts:
--
--   * `is_resolved` needs resolved_dt IS NOT NULL, NOT status. The generator
--     reopens a resolved ticket by setting status='open' AND resolved_dt=NULL
--     (models/tickets.py:397), but it also auto-closes resolved tickets to
--     'closed' while KEEPING resolved_dt (`:362`). Filtering on status therefore
--     counts a reopened ticket as never-resolved and inflates the backlog.
--
--   * `was_reopened` needs reopen_count > 0, and its supporting evidence is the
--     'reopened' rows in stg_support_ticket_actions. A ticket's
--     assigned_agent_id holds only the LAST assignee, so reassignment counts come
--     from the audit trail — never from this table.
--
-- `category_id` and `description` ARE NOT STAGED. `support.tickets` has both
-- columns (schema.sql:107, 110) but the /support/tickets route projects neither,
-- verified against the live route's key list on dev 2026-10-04 — so a ticket's
-- category is not obtainable through this API, and `queue_code` is the only
-- classification a ticket carries. That is a source gap, filed for verisim; it is
-- not filled in by guessing a category from the subject text. The consequence for
-- reporting is stated plainly: category-level ticket analysis is unavailable from
-- this source, and the marts are therefore built on queue and channel, which the
-- route does serve.

with source as (
    select * from {{ source('raw_support', 'tickets') }}
),

renamed as (
    select
        ticket_id::uuid                         as ticket_id,
        ticket_number::bigint                   as ticket_number,
        customer_id::uuid                       as customer_id,
        queue_id::uuid                          as queue_id,
        queue_code,
        assigned_agent_id::uuid                 as assigned_agent_id,
        subject,
        channel,
        priority,
        status,
        sentiment,
        created_dt::timestamp                   as created_dt,
        first_response_dt::timestamp            as first_response_dt,
        resolved_dt::timestamp                  as resolved_dt,
        closed_dt::timestamp                    as closed_dt,
        reopen_count::int                       as reopen_count,
        touch_count::int                        as touch_count,
        scenario_tag,
        (first_response_dt is not null)         as has_first_response,
        (resolved_dt is not null)               as is_resolved,
        (closed_dt is not null)                 as is_closed,
        (reopen_count::int > 0)                 as was_reopened,
        -- A first response BEFORE creation would make every SLA below negative.
        -- The source stamps first_response_dt as created_dt + random()*2h
        -- (models/tickets.py:342), so it should never be — which is exactly why
        -- the interval is floored at 0 here and asserted by a singular test,
        -- rather than left to produce a negative SLA in a mart.
        --
        -- The ::timestamp casts are on the OPERANDS, not on the projection
        -- aliases. Postgres resolves an expression in the SELECT list against the
        -- SOURCE column, never against an alias defined in the same list, and
        -- every raw column is TEXT — so `resolved_dt - created_dt` is text minus
        -- text. This is the same trap as nps_bucket in stg_support_surveys, and
        -- it fails at BUILD time rather than silently, which is the one mercy.
        case
            when first_response_dt is null then null
            else greatest(0, extract(epoch from (first_response_dt::timestamp
                                                 - created_dt::timestamp)))
        end                                     as first_response_seconds,
        case
            when resolved_dt is null then null
            else greatest(0, extract(epoch from (resolved_dt::timestamp
                                                 - created_dt::timestamp)))
        end                                     as resolve_seconds,
        case
            when closed_dt is null then null
            else greatest(0, extract(epoch from (closed_dt::timestamp
                                                 - created_dt::timestamp)))
        end                                     as close_seconds,
        created_dt::date                        as created_date,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed