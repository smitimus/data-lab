-- SEMA-26: a DSD delivery lands on a weekday its own schedule actually visits.
--     deliveries.delivery_weekday_iso IN (schedules for that vendor+store)
--
-- =====================================================================
-- THE WEEKDAY CONVENTION IS THE WHOLE CONTENT OF THIS TEST.
-- =====================================================================
-- Both sides are in Python's `datetime.weekday()` convention: 0 = Monday ..
-- 6 = Sunday. That is what `inv.supplier_delivery_schedules.delivery_weekday` means
-- and it is what stg_inv_dsd_deliveries.delivery_weekday_iso computes
-- (`extract(isodow ...) - 1`).
--
-- It is NOT Postgres's `extract(dow from ...)`, which is 0 = Sunday .. 6 = Saturday.
-- Mixing the two shifts every weekday by one, so every delivery matches a schedule
-- one day off and the resulting on-time rate is ZERO ACROSS THE WHOLE ESTATE — a
-- number that reads as total vendor failure when the truth is an off-by-one in the
-- query. That failure is silent in the worst way: it is plausible, it is dramatic,
-- and it would be believed.
--
-- So this test asserts against `delivery_weekday_iso` specifically, and computes
-- nothing from `dow`. If someone later "simplifies" that column to `extract(dow)`
-- this test goes red rather than quietly reporting a catastrophe.
--
-- WHY IT IS WORTH HAVING. A DSD delivery's on-time rate is measured against its
-- schedule, not against a wall clock. If the delivery's weekday is not one the
-- schedule visits, then either the schedule or the delivery is wrong, and there is
-- no on-time rate to report for that vendor-store pair at all — a division that
-- would otherwise be computed against a schedule that does not apply.
--
-- VACUOUS on a slot predating t_57b1a1ab (both models degrade to zero rows).
--
-- NO `delivery_on_inactive_schedule` ARM (removed t_e296edbc, verisim t_92b4e8b9).
-- This file carried a fourth arm that returned every delivery joined to an
-- `is_active = false` schedule row. Until verisim 9670b5f no generated supplier was
-- ever retired, so the arm was vacuous there; its own comment said it was "not a
-- data error at the source". The vendor-retirement change makes that state
-- intentional: FreshFields Produce's 12 schedule rows close on day 20 of the window,
-- DSD deliveries keep landing against them for a 7-day wind-down, and the supplier
-- flips inactive the day after. A schedule row carries no history, so every one of
-- that vendor's deliveries joins the now-closed schedule (measured pr-1/140
-- 2026-12-14 on the fresh 9670b5f dir: 45 of 45 dsd_deliveries on inactive
-- schedules, 14 of them inside the wind-down). No predicate can tell the wind-down
-- apart from the anomaly, so the arm could only fire on by-design data; the measure
-- it wanted surfaced is `mart_vendor_performance.dsd_deliveries_on_inactive_schedule`.
-- The three arms above assert the real data errors and stay error-severity.

with deliveries as (
    select * from {{ ref('stg_inv_dsd_deliveries') }}
),

schedules as (
    select * from {{ ref('stg_inv_supplier_delivery_schedules') }}
),

-- The set of weekdays this vendor actually visits this store.
visits as (
    select
        supplier_id,
        location_id,
        array_agg(distinct delivery_weekday) as scheduled_weekdays,
        count(*)                             as schedule_rows
    from schedules
    group by supplier_id, location_id
),

paired as (
    select
        d.dsd_delivery_id,
        d.supplier_id,
        d.location_id,
        d.schedule_id,
        d.delivery_date,
        d.delivery_weekday_iso,
        v.scheduled_weekdays,
        v.schedule_rows
    from deliveries d
    left join visits v
      on  v.supplier_id = d.supplier_id
      and v.location_id = d.location_id
)

-- The SEMA-26 assertion proper: a delivery on a weekday this vendor-store pair
-- does not visit.
select
    'delivery_off_schedule_weekday'      as failure_kind,
    p.dsd_delivery_id                    as offending_id,
    p.supplier_id                        as context_a,
    p.delivery_date::text                as context_b,
    'delivery landed on weekday ' || p.delivery_weekday_iso
        || ' but the schedule visits ' || coalesce(p.scheduled_weekdays::text, 'nothing')
        as detail
from paired p
where p.schedule_rows is not null
  and not (p.delivery_weekday_iso = any (p.scheduled_weekdays))

union all

-- The delivery's own schedule_id does not belong to this vendor-store pair. This
-- is the other way the same inconsistency shows up: the header points at a
-- schedule row for a different vendor or a different store, so joining the
-- delivery to its schedule for an on-time window would attribute one vendor's
-- delivery to another's commitment.
select
    'delivery_schedule_mismatch',
    d.dsd_delivery_id,
    d.supplier_id,
    d.schedule_id,
    'the named schedule belongs to a different supplier/store'
from deliveries d
join {{ ref('stg_inv_supplier_delivery_schedules') }} s
  on s.schedule_id = d.schedule_id
where s.supplier_id is distinct from d.supplier_id
   or s.location_id is distinct from d.location_id

union all

-- A delivery for a vendor-store pair with NO schedule at all. There is nothing to
-- be on time against, so an on-time rate for it would be invented.
select
    'delivery_without_schedule',
    p.dsd_delivery_id,
    p.supplier_id,
    p.delivery_date::text,
    'no delivery schedule exists for this vendor/store pair'
from paired p
where p.schedule_rows is null
