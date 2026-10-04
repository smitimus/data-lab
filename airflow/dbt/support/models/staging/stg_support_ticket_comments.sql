-- Agent and customer comments on a ticket: one row per comment.
--
-- `is_internal` separates an agent-only note from a customer-visible reply, so
-- counting comments to measure customer-visible correspondence (and therefore
-- touch time) requires the filter; counting all of them measures agent effort.
--
-- author_id is NULL for author_type='customer' — a customer is not an employee,
-- and this column points at hr.employees. A non-null author_id on a customer
-- comment would be a data condition worth failing on (there is a singular test)
-- rather than joining through.

with source as (
    select * from {{ source('raw_support', 'ticket_comments') }}
),

renamed as (
    select
        comment_id::uuid                        as comment_id,
        ticket_id::uuid                         as ticket_id,
        author_type,
        author_id::uuid                         as author_id,
        body,
        is_internal::bool                       as is_internal,
        created_dt::timestamp                   as created_dt,
        (author_type = 'agent')                 as is_from_agent,
        (author_type = 'customer')              as is_from_customer,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed