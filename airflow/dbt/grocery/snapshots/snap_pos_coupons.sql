-- Coupon SCD2 history (t_0c0e5528).
--
-- WHY THIS EXISTS: `mart_promotion_effectiveness` and
-- `mart_promotion_redemption` read coupons as they are RIGHT NOW. Because the
-- ingest loads pos.coupons with strategy "full" (TRUNCATE + reload), a coupon's
-- window, discount or is_active flag is only ever visible in its final state:
-- ask in November what SAVE5OFF50 was worth in September and the only answer in
-- the EDW is the November value. That is the whole attribution question a
-- promotion analysis asks, and this snapshot is what makes it answerable.
--
-- THE LIMIT OF THIS SNAPSHOT, STATED PLAINLY (t_0c0e5528, measured 2026-10-03):
-- this records changes the EDW OBSERVES, and the EDW cannot observe a change it
-- never loaded. `pos_coupons` is still in `SOURCE_PARTIAL`
-- (grocery_ingest_api.py:849): the `/grocery/pos/coupons` route defaults to
-- `active_only=true`, so a coupon that retires drops out of the response and out
-- of this snapshot entirely — no version, no invalidation, nothing. As of this
-- commit every coupon's window runs to 2027-09-21, so all 8 rows are active and
-- nothing has retired yet; the history will start clean, but the first real
-- retirement will be INVISIBLE here rather than recorded. The fix is the
-- deferred one the ingest comment describes (drop the route's default, then drop
-- the name from SOURCE_PARTIAL), tracked as its own card; until then, treat a
-- missing coupon here as "not served", never as "never existed".
--
-- `check` not `updated_at`, same reason as snap_employees: the raw table is
-- TRUNCATE + reloaded so `_sdc_extracted_at` moves for all rows on every load.
{% snapshot snap_pos_coupons %}

{{
    config(
        unique_key='coupon_id',
        strategy='check',
        check_cols=[
            'code',
            'description',
            'coupon_type',
            'discount_value',
            'min_purchase',
            'department_name',
            'max_uses',
            'uses_count',
            'valid_from',
            'valid_until',
            'is_active',
        ],
        hard_deletes='invalidate',
        pre_hook="{{ scd2_guard_source_rows('snapshot.snap_pos_coupons', 'staging.stg_pos_coupons') }}",
    )
}}

select
    coupon_id,
    code,
    description,
    coupon_type,
    discount_value,
    min_purchase,
    department_name,
    max_uses,
    uses_count,
    valid_from,
    valid_until,
    is_active
from {{ ref('stg_pos_coupons') }}

{% endsnapshot %}