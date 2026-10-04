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
-- THE LIMIT THAT WAS HERE, NOW CLOSED (t_8f7268ae). This records changes the EDW
-- OBSERVES, and the EDW cannot observe a change it never loaded. Until
-- t_8f7268ae `pos_coupons` was still in `SOURCE_PARTIAL`
-- (grocery_ingest_api.py): the `/grocery/pos/coupons` route defaults to
-- `active_only=true`, so a coupon that retires dropped out of the response and
-- out of this snapshot entirely — no version, no invalidation, nothing. Every
-- coupon's window ran to 2027-09-21, so nothing had retired yet and the history
-- started clean; the first real retirement would have been INVISIBLE here rather
-- than recorded, leaving a missing key that reads as "never existed".
--
-- That gap is closed. The ingest now calls the route with `active_only=false`,
-- so raw_pos.coupons holds every coupon the source has and a retirement arrives
-- as an ordinary in-place change: `is_active` flips to false, the snapshot's
-- `check` strategy sees it, and the coupon gets a NEW VERSION with abutting
-- windows (dbt_valid_to = the next version's dbt_valid_from) rather than
-- disappearing. `hard_deletes='invalidate'` was never the mechanism and was not
-- what was needed — there was no row to invalidate, only a row that stopped
-- being served.
--
-- What is still true, and worth keeping: this snapshot can only ever record
-- what the EDW loaded. A future narrowing of the route's parameters would
-- reopen the same hole silently, since the load would succeed and simply serve
-- less. The assertion that would catch it is the `coupon_id` relationships test
-- on stg_pos_transaction_items (`severity: error` since t_8f7268ae) — a coupon
-- whose redemptions are on disk but whose row stopped being loaded fails there.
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