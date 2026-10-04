-- Support customers: one row per customer.
--
-- `email` is the business key. It arrives WITHOUT an @domain on the live source
-- (measured on dev 2026-10-04: "sherry.harrison", not an address) — a generator
-- defect rather than an ingest or dbt one, filed for verisim and deliberately NOT
-- repaired here. Repairing it would fabricate data the source does not have, and a
-- plausible-looking address is worse than an obviously odd one.
--
-- lifetime_value is the customer's total spend with the business, maintained by
-- the source as a customer attribute. It is NOT a figure derivable from support
-- interactions: do not sum ticket/call activity and call the two a
-- reconciliation.

with source as (
    select * from {{ source('raw_support', 'customers') }}
),

renamed as (
    select
        customer_id::uuid                       as customer_id,
        first_name,
        last_name,
        first_name || ' ' || last_name          as full_name,
        email,
        phone,
        tier,
        signup_date::date                       as signup_date,
        lifetime_value::numeric(10,2)           as lifetime_value,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed