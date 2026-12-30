with source as (
    select * from {{ source('raw_ordering', 'store_orders') }}
),

renamed as (
    select
        order_id,
        store_location_id,
        warehouse_location_id,
        created_by,
        order_dt::timestamptz                   as order_dt,
        order_dt::date                          as order_date,
        requested_delivery_dt::date             as requested_delivery_dt,
        approved_by,
        approved_dt::timestamptz                as approved_dt,
        -- The row's WRITE clock (verisim ordering.store_orders.created_at,
        -- projected by the `/grocery/ordering/orders` route). NOT the simulated
        -- business time: a backfilled order row is written NOW for a historical
        -- `order_dt`, so an epoch comparison (SEMA-30, t_8f8f69c1) must use this
        -- clock and not `order_dt` or it would exclude the whole backfill.
        created_at::timestamptz                 as created_at,
        status,
        notes,
        _sdc_extracted_at                       as _extracted_at
    from source
)

select * from renamed
