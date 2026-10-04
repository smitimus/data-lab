-- Contact-centre sites (support's own HR master).
--
-- Sourced from /support/hr/locations — the industry-generic route, NOT a
-- /support/hr/* one, because this package has no such route (verisim t_b63e7b21
-- generalised grocery's HR routes to /{industry}).
--
-- This is NOT grocery's raw_hr.locations. Same table name, same PK name,
-- disjoint entity: location_type here is contact_center|satellite and the columns
-- are seat_capacity/timezone, against grocery's store|warehouse and
-- store_sqft/num_aisles. Sharing one raw table would mean the two industries'
-- full loads truncating each other's rows. See support_ingest_api.py's docstring.

with source as (
    select * from {{ source('raw_support', 'hr_locations') }}
),

renamed as (
    select
        location_id::uuid                        as location_id,
        name                                     as location_name,
        address,
        city,
        state,
        zip,
        phone,
        opened_date::date                        as opened_date,
        location_type,
        seat_capacity::int                       as seat_capacity,
        timezone,
        is_active::bool                          as is_active,
        _sdc_extracted_at::timestamp             as _extracted_at
    from source
)

select * from renamed