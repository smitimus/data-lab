-- Support customers: one row per customer.
--
-- `email` is the business key. It carries an @domain on every row since verisim
-- t_d2f7dae5: `seed_customers` used to start at "{first}.{last}" and append
-- "@example.com" only on a collision, so 2,456 of 40,454 addresses on the dev dir
-- had no domain (measured 2026-10-04). The seed now always appends it and repairs
-- pre-existing rows in place at boot under a UNIQUE-safe guard.
--
-- Nothing was fabricated here in the meantime, and that stands as the principle:
-- repairing a source defect in dbt would invent data the source does not hold.
-- Measured after the fix on a 30-day backfill: 0 of 2,782 addresses without a
-- domain.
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