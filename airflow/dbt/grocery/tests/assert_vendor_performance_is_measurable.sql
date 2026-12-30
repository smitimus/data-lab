{{ config(severity='error', tags=['post_marts']) }}
-- post_marts: refs a mart, so it must run AFTER run_marts (dbt_test_staging
-- excludes the tag; dbt_test_marts selects it). Untagged, the ones that also
-- ref a staging model were pulled into the staging test task by indirect
-- selection and compared fresh staging against the previous mart build;
-- the rest were in no DAG selection at all. Found by t_bd653ceb.

-- The vendor-performance mart must never grade a vendor it has no evidence for.
--
-- The failure this catches is specific and was designed against rather than
-- discovered: a mart driven from a LEFT JOIN over an empty short-ship feed
-- naturally produces one row per vendor with `fill_rate = 1 - 0/0`, and a
-- `coalesce` around the division makes that a confident 1.0. On a slot predating
-- verisim t_57b1a1ab — where the vendor tables have never been generated — that
-- reports a PERFECT vendor for every vendor in the estate. It is the most
-- confident wrong answer a vendor mart can give, and it is silent.
--
-- mart_vendor_performance is built from stg_inv_suppliers and its measures are
-- NULL when their feed is absent, so this test is vacuous there (zero rows). On a
-- slot where the vendor tables ARE present it is load-bearing, and it is the only
-- thing standing between a NULL fill rate and a fabricated one.
--
-- Three rules, each of which is a separate way the same wrong number gets in:
--   1. fill_rate is in [0, 1]. A fill rate above 1 means more was picked than was
--      requested, which the source CHECKs against; a negative one is nonsense.
--   2. performance_grade is 'NO_DATA' whenever fill_rate IS NULL. A grade is a
--      verdict, and a vendor with no short-ships must never receive one of A/B/C/D
--      — otherwise a consumer sorting by grade floats an unmeasured vendor to the
--      top of a league table.
--   3. No row may claim a fill rate of exactly 1 while ALSO having no short-ship
--      lines. That is the specific 0/0 -> 1 shape, asserted directly rather than
--      inferred from rules 1 and 2.

with mart as (

    select * from {{ ref('mart_vendor_performance') }}

)

-- fill_rate outside its possible range.
select
    'fill_rate_out_of_range'                as failure_kind,
    supplier_id                             as offending_id,
    supplier_name                           as context_a,
    fill_rate::text                         as context_b,
    'fill_rate must be between 0 and 1'
    as detail
from mart
where fill_rate is not null
  and (fill_rate < 0 or fill_rate > 1)

union all

-- A verdict on no evidence.
select
    'graded_without_evidence',
    supplier_id,
    supplier_name,
    performance_grade,
    'performance_grade is a verdict but fill_rate is NULL'
from mart
where fill_rate is null
  and performance_grade <> 'NO_DATA'

union all

-- The 0/0 shape, asserted directly.
select
    'perfect_fill_with_no_shortships',
    supplier_id,
    supplier_name,
    coalesce(short_line_count, 0)::text,
    'fill_rate = 1 with zero short-ship lines is the coalesce(0/0) artefact'
from mart
where fill_rate = 1.0
  and coalesce(short_line_count, 0) = 0

union all

-- Recovery rate must not exceed 1: we cannot recover more than was claimable.
select
    'recovery_rate_out_of_range',
    supplier_id,
    supplier_name,
    recovery_rate::text,
    'recovery_rate must be between 0 and 1'
from mart
where recovery_rate is not null
  and (recovery_rate < 0 or recovery_rate > 1)

union all

-- Paid money must not exceed what was claimable.
select
    'paid_exceeds_recoverable',
    supplier_id,
    supplier_name,
    paid_amount::text,
    'paid_amount exceeds recoverable_value_from_shorts'
from mart
where paid_amount > recoverable_value_from_shorts + 0.005

union all

-- A DSD on-schedule rate outside [0, 1].
select
    'dsd_on_schedule_rate_out_of_range',
    supplier_id,
    supplier_name,
    dsd_on_schedule_rate::text,
    'dsd_on_schedule_rate must be between 0 and 1'
from mart
where dsd_on_schedule_rate is not null
  and (dsd_on_schedule_rate < 0 or dsd_on_schedule_rate > 1)

union all

-- ── The folded DSD line feed (stg_inv_dsd_delivery_items), t_3927c122 ──────
-- The line measures are rolled up per vendor in dsd_line_rollup and LEFT
-- JOINed. These rules keep the fold honest: the flag must agree with the
-- measures, the product breadth cannot exceed the line count, the line totals
-- must reconcile with the delivery-header totals where SEMA-24 holds, and the
-- average unit cost must be the ratio it claims to be.
--
-- A vendor with no item rows must carry NULL line measures, never a zero.
select
    'dsd_line_feed_flag_contradiction',
    supplier_id,
    supplier_name,
    coalesce(dsd_line_count::text, 'NULL'),
    'dsd_line_feed_present disagrees with the line measures'
from mart
where (not dsd_line_feed_present
       and (dsd_line_count is not null
            or dsd_line_product_count is not null
            or dsd_line_units is not null
            or dsd_line_value is not null
            or dsd_avg_unit_cost is not null))
   or (dsd_line_feed_present
       and (dsd_line_count is null or dsd_line_product_count is null))

union all

-- Product breadth cannot exceed the number of lines delivered.
select
    'dsd_line_products_exceed_lines',
    supplier_id,
    supplier_name,
    dsd_line_product_count::text,
    'dsd_line_product_count exceeds dsd_line_count '
        || coalesce(dsd_line_count::text, 'NULL')
from mart
where dsd_line_feed_present
  and (dsd_line_product_count > dsd_line_count
       or dsd_line_product_count < 1)

union all

-- A vendor with item rows but no delivery header is an orphaned line load.
select
    'dsd_lines_without_deliveries',
    supplier_id,
    supplier_name,
    dsd_line_count::text,
    'line feed present but dsd_delivery_count is 0'
from mart
where dsd_line_feed_present
  and dsd_delivery_count = 0

union all

-- Line units/value must agree with the delivery-header sums they reconcile
-- with per delivery (SEMA-24). The per-delivery tolerance is multiplied by
-- the delivery count so a correct multi-delivery vendor cannot trip it by
-- accumulating half-cent rounding.
select
    'dsd_line_units_disagree_with_header',
    supplier_id,
    supplier_name,
    dsd_line_units::text,
    'dsd_line_units ' || dsd_line_units
        || ' != dsd_units_delivered ' || dsd_units_delivered
from mart
where dsd_line_feed_present
  and abs(dsd_line_units - dsd_units_delivered)
      > 0.0005 * greatest(dsd_delivery_count, 1)

union all

select
    'dsd_line_value_disagrees_with_header',
    supplier_id,
    supplier_name,
    dsd_line_value::text,
    'dsd_line_value ' || dsd_line_value
        || ' != dsd_value_delivered ' || dsd_value_delivered
from mart
where dsd_line_feed_present
  and abs(dsd_line_value - dsd_value_delivered)
      > 0.005 * greatest(dsd_delivery_count, 1)

union all

-- dsd_avg_unit_cost is defined as dsd_line_value / dsd_line_units, rounded to
-- 4 decimals, and must be positive where there are delivered units.
select
    'dsd_avg_unit_cost_mismatch',
    supplier_id,
    supplier_name,
    coalesce(dsd_avg_unit_cost::text, 'NULL'),
    'dsd_avg_unit_cost is not dsd_line_value / dsd_line_units'
from mart
where dsd_line_feed_present
  and dsd_line_units > 0
  and (dsd_avg_unit_cost is null
       or dsd_avg_unit_cost <= 0
       or abs(dsd_avg_unit_cost
              - round(dsd_line_value / dsd_line_units, 4)) > 0.0001)
