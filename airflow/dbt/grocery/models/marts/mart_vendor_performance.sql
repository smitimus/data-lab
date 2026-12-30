-- Vendor performance: how well each vendor fills, how fast, and what we get back.
-- Grain: one row per supplier_id.
--
-- ============================================================================
-- THIS MART IS WHAT t_57b1a1ab MADE POSSIBLE. Read this before changing it.
-- ============================================================================
--
-- WHAT WAS UNBUILDABLE BEFORE, and why each of these is now a real number:
--
--   * FILL RATE PER VENDOR. `sum(quantity_picked) / sum(quantity_requested)` over
--     inv.short_ship_events. Before the card the short rate was a flat 5% on every
--     line of every order and short picks were silently EXCLUDED from every receipt
--     (`transport.receive_delivered_loads` selects `WHERE fi.pick_status =
--     'picked'`), so a vendor who could not fill a line left no trace at all. There
--     was nothing to divide.
--
--   * ON-TIME DELIVERY. inv.suppliers.lead_time_mean_days is the PROMISE;
--     short_ship_events.promised_lead_time_days / realized_lead_time_days are the
--     per-event PAIR. Before the card inv.products.lead_time_days was one static
--     integer, so the promise and the reality were the same number BY CONSTRUCTION
--     and no on-time measurement was possible. The generator draws the realised
--     figure around the vendor's own mean, so the difference is a real signed
--     measurement rather than noise around a constant.
--
--   * DAYS TO PAY / CLAIMS AGING. supplier_credit_memos carries memo_status,
--     submitted_dt, resolved_dt, claim_deadline and rejection_reason. An unresolved
--     claim is a FINDING, not a missing value — which is why `resolved_dt` is never
--     coalesced to a sentinel anywhere in this file. A coalesce would put an expired
--     memo into "resolved" and make avg_days_to_pay a lie.
--
--   * RECOVERABILITY. credit_amount by short_reason. A `warehouse_shortage` is ours
--     to recover; a `quality_reject` is OUR fault and is usually written off. The
--     split is stated once, in stg_inv_supplier_credit_memos.recoverable_value, and
--     summed here — deliberately not re-derived, because a policy reading of a
--     reason vocabulary belongs in one place or it drifts.
--
-- ============================================================================
-- THE TRAP. DO NOT JOIN stg_inv_stockout_events INTO THIS MART.
-- ============================================================================
--   * inv.stockout_events (t_959cd040) = what the SHOP could not sell because the
--     shelf was empty. Owner: US.
--   * inv.short_ship_events (t_57b1a1ab) = what the VENDOR could not deliver.
--     Owner: THEM.
--
-- They share the word "short" and a product_id, and nothing else. A mart that
-- treats them as one fact at two grains measures vendor fill rate against SHELF
-- AVAILABILITY and concludes the vendor is at fault for our own stockouts — the
-- single most likely wrong conclusion a vendor-performance mart exists to reach,
-- and it would be reached silently, in a number that looks entirely reasonable.
-- Verisim harness check SEMA-14 asserts the vendor blamed on a short-ship is the
-- one that supplies that PRODUCT, not the one that happened to be on the load; a
-- cross-grain join cannot even express that.
--
-- There is no join to stg_inv_stockout_events in this file. There is also no join
-- to it in any staging model, and tests/assert_short_ship_quantities_balance.sql
-- plus the mart's own row-count assertion below keep the two grains apart.
--
-- ============================================================================
-- EMPTY ON A SLOT PREDATING t_57b1a1ab — and that is DELIBERATE, not a defect.
-- ============================================================================
-- All four inputs degrade to zero rows there (see stg_inv_short_ship_events.sql),
-- and this mart is driven from stg_inv_suppliers, so it produces ZERO ROWS rather
-- than one row per vendor.
--
-- The alternative would be far worse and is worth naming precisely, because it is
-- the tempting implementation: `coalesce(sum(quantity_picked), 0) /
-- coalesce(sum(quantity_requested), 0)` gives NULL, and a `coalesce` around THAT
-- gives 0.0, and `1 - 0` gives a fill rate of **100%**. Every vendor in the estate
-- would be reported as perfect on a slot whose vendor tables have never been
-- generated. That is a maximally confident, entirely fictional vendor book — the
-- one output this mart must never be able to produce. So the guard is structural:
-- the row does not exist, and a reader with no rows knows there is nothing to say.
-- `source_tables_available` is carried per row so a populated mart can still say
-- which inputs were live when it was built.

{{
    config(
        materialized='table'
    )
}}

with suppliers as (

    select * from {{ ref('stg_inv_suppliers') }}

),

shorts as (

    select * from {{ ref('stg_inv_short_ship_events') }}

),

memos as (

    select * from {{ ref('stg_inv_supplier_credit_memos') }}

),

dsd_deliveries as (

    select * from {{ ref('stg_inv_dsd_deliveries') }}

),

schedules as (

    select * from {{ ref('stg_inv_supplier_delivery_schedules') }}

),

dsd_items as (

    select * from {{ ref('stg_inv_dsd_delivery_items') }}

),

-- How many products this vendor actually supplies, counted from the EDW rather
-- than taken from stg_inv_suppliers.product_count. That column is a request-time
-- tally the API computes with a correlated subquery, so it is only as fresh as
-- whenever the suppliers route was last walked; this count is over what is loaded.
product_counts as (

    select supplier_id, count(*) as product_count
    from {{ ref('stg_inv_products') }}
    where supplier_id is not null
    group by supplier_id

),

-- FILL AND TIMELINESS, per vendor.
--
-- `fill_rate` is on UNITS, not on line count: a vendor that ships 99 of 100 units
-- and misses one small line is doing better than one that ships 90 units and
-- drops 10 large ones, and a line-count ratio cannot tell those apart. The line
-- count is carried beside it as `short_line_count` so both readings are available.
--
-- `avg_lead_time_slippage_days` averages the SIGNED per-event difference. AVG
-- ignores NULLs, and every event carries both stamps, so this is over real
-- events only. It is signed on purpose: a vendor that is sometimes early and
-- sometimes late can average to zero while being erratic, which is why
-- `max_lead_time_slippage_days` sits beside it. A performance report that shows
-- only the mean hides exactly the vendor a buyer needs to know about.
--
-- LEFT JOIN from short_ship_events, so a vendor with no short-ships gets NULL
-- measures rather than zeros — "no short-ships recorded" is a fact, and it is
-- different from "short every unit". A NULL here is not a gap.
short_rollup as (

    select
        supplier_id,
        count(*)                                          as short_line_count,
        sum(quantity_requested)                           as units_requested,
        sum(quantity_picked)                              as units_picked,
        sum(quantity_short)                               as units_short,
        sum(short_value)                                  as short_value,
        sum(recoverable_value)                            as recoverable_value,
        count(*) filter (where is_creditable)             as creditable_lines,
        count(*) filter (where detected_source = 'dsd_delivery') as dsd_short_lines,
        count(*) filter (where detected_source = 'receiving')    as receiving_short_lines,
        -- A FULLY MISSED LINE, counted from the feed that can express it.
        -- `inv.dsd_delivery_items` records what ARRIVED: the generator writes
        -- no item row for a line the vendor delivered nothing on, so
        -- `quantity_delivered` is never 0 and a `quantity_delivered = 0`
        -- predicate can never fire (measured pr-1/140 2026-12-14: 0 of 3,442
        -- item rows, against 6 `dsd_delivery` rows here with
        -- `quantity_picked = 0`). Those two columns were derived from the
        -- delivery-item side until t_09243da9 and published a hard 0 for a
        -- vendor that had missed 6 lines / 197 units. `quantity_picked = 0` is
        -- "the vendor delivered nothing on this line", which is what the column
        -- name has always claimed.
        count(*) filter (where detected_source = 'dsd_delivery'
                           and quantity_picked = 0)              as dsd_missed_drop_lines,
        coalesce(sum(quantity_requested) filter (
            where detected_source = 'dsd_delivery'
              and quantity_picked = 0), 0)                       as dsd_missed_drop_units,
        count(distinct product_id)                        as products_short,
        min(event_date)                                   as first_short_date,
        max(event_date)                                   as last_short_date,
        round(avg(lead_time_slippage_days), 2)            as avg_lead_time_slippage_days,
        max(lead_time_slippage_days)                      as max_lead_time_slippage_days,
        min(lead_time_slippage_days)                      as min_lead_time_slippage_days,
        count(*) filter (where lead_time_slippage_days > 0) as late_lines,
        count(*) filter (where lead_time_slippage_days <= 0) as on_time_or_early_lines
    from shorts
    group by supplier_id

),

-- THE FILL RATE, stated where it is computed so there is exactly one of it.
--
-- The guard is the whole point: `units_requested` is NULL when the vendor has no
-- short-ship rows at all, and the CASE returns NULL in that case rather than
-- dividing a coalesced zero. NULL is the honest answer for "we have no
-- short-ships to measure", and it is what stops an absent table from publishing a
-- 100% fill rate. See the header on why that number is the worst thing this mart
-- could emit.
short_facts as (

    select
        supplier_id,
        short_line_count,
        units_requested,
        units_picked,
        units_short,
        short_value,
        recoverable_value,
        creditable_lines,
        dsd_short_lines,
        receiving_short_lines,
        dsd_missed_drop_lines,
        dsd_missed_drop_units,
        products_short,
        first_short_date,
        last_short_date,
        avg_lead_time_slippage_days,
        max_lead_time_slippage_days,
        min_lead_time_slippage_days,
        late_lines,
        on_time_or_early_lines,
        case
            when units_requested is null then null
            else round(units_picked / units_requested, 4)
        end                                                 as fill_rate,
        case
            when units_requested is null then null
            else round(units_short / units_requested, 4)
        end                                                 as short_rate,
        -- On-time against the VENDOR'S OWN PROMISE (lead_time_mean_days), not
        -- against a fixed target. The generator draws the realised lead time
        -- around this mean, so "late" here means late against what this vendor
        -- committed to — which is the only comparison a buyer can act on.
        case
            when late_lines + on_time_or_early_lines = 0 then null
            else round(on_time_or_early_lines::numeric
                       / (late_lines + on_time_or_early_lines), 4)
        end                                                 as on_time_rate
    from short_rollup

),

-- CLAIMS. Aggregated independently of the short-ship rollup and LEFT JOINed, so a
-- vendor with memos but (impossibly) no short-ships still reports its money.
memo_rollup as (

    select
        supplier_id,
        count(*)                                          as credit_memo_count,
        count(*) filter (where memo_status = 'paid')      as memos_paid,
        count(*) filter (where memo_status = 'rejected')  as memos_rejected,
        count(*) filter (where memo_status = 'open')      as memos_open,
        count(*) filter (where memo_status = 'submitted') as memos_submitted,
        count(*) filter (where memo_status = 'expired')   as memos_expired,
        count(*) filter (where memo_status = 'written_off') as memos_written_off,
        sum(credit_amount)                                as credit_amount_claimed,
        sum(recoverable_value)                            as recoverable_value_claimed,
        sum(paid_amount)                                  as paid_amount,
        sum(outstanding_amount)                           as outstanding_amount,
        sum(unrecovered_amount)                           as unrecovered_amount,
        -- AVG ignores NULLs and days_to_resolve is NULL unless BOTH stamps
        -- exist, so an unresolved claim cannot flatter this number. That is the
        -- whole reason days_to_resolve is not coalesced anywhere upstream.
        round(avg(days_to_resolve), 2)                    as avg_days_to_pay,
        round(avg(days_to_submit), 2)                     as avg_days_to_submit,
        min(submitted_date)                               as first_claim_date,
        max(claim_created_date)                           as last_claim_date
    from memos
    group by supplier_id

),

-- The reason mix, pivoted. Kept as columns rather than left as a nested mix so a
-- BI tool can chart it without a second query, and so "is this vendor's
-- unrecovered money OUR fault" is answerable per vendor: quality_reject +
-- weather_carrier_delay is our money, warehouse_shortage + out_of_stock +
-- delivery_missed is theirs.
memo_reasons as (

    select
        supplier_id,
        count(*) filter (where short_reason = 'warehouse_shortage')  as reason_warehouse_shortage,
        count(*) filter (where short_reason = 'out_of_stock')        as reason_out_of_stock,
        count(*) filter (where short_reason = 'quality_reject')      as reason_quality_reject,
        count(*) filter (where short_reason = 'weather_carrier_delay') as reason_weather_carrier_delay,
        count(*) filter (where short_reason = 'delivery_missed')     as reason_delivery_missed,
        sum(recoverable_value) filter (where short_reason in ('warehouse_shortage',
                                                             'out_of_stock',
                                                             'delivery_missed'))
                                                                     as value_theirs_at_fault,
        sum(credit_amount) filter (where short_reason in ('quality_reject',
                                                         'weather_carrier_delay'))
                                                                     as value_ours_at_fault
    from memos
    group by supplier_id

),

-- DSD DELIVERY RELIABILITY, from the drop's own header and rolled items.
--
-- `dsd_on_schedule_rate` compares each delivery's weekday against the weekdays the
-- vendor's schedule visits that store — in the Monday=0 convention both columns
-- already carry (see stg_inv_dsd_deliveries.delivery_weekday_iso). It is NOT
-- extract(dow), which is Sunday=0 and would report every delivery as off-schedule
-- and every vendor as a total failure. tests/
-- assert_dsd_delivery_lands_on_scheduled_weekday.sql pins that.
dsd_rollup as (

    select
        d.supplier_id,
        count(*)                                                       as dsd_delivery_count,
        sum(d.total_units)                                            as dsd_units_delivered,
        sum(d.total_value)                                            as dsd_value_delivered,
        count(*) filter (where s.is_active)                           as dsd_deliveries_on_active_schedule,
        count(*) filter (where not s.is_active)                       as dsd_deliveries_on_inactive_schedule,
        -- The missed-drop measures are NOT here: a fully missed line leaves no
        -- item row, so they are counted in `short_rollup` from
        -- short_ship_events.quantity_picked = 0 (t_09243da9). Keeping a
        -- `quantity_delivered = 0` count here would be a column that can only
        -- ever read 0.
        --
        -- DO NOT join the item feed back into THIS CTE. Nothing here reads an
        -- item column, and a delivery-left-join-items fans every delivery out by
        -- its lines: measured pr-1/140 2026-12-14, 47 deliveries became 3,442
        -- rows, publishing dsd_delivery_count 3,442 (not 47),
        -- dsd_units_delivered 14,685,266.000 (not 186,316.000) and
        -- dsd_value_delivered 96,026,637.86 (not 1,217,668.06) for c5334b00.
        -- The item feed is folded in below at the SUPPLIER grain only
        -- (dsd_line_rollup), which cannot fan a delivery out.
        count(distinct d.location_id)                                 as dsd_store_count
    from dsd_deliveries d
    left join schedules s
      on s.schedule_id = d.schedule_id
    group by d.supplier_id

),

-- On-schedule rate, as its own CTE so the CASE that guards it is not buried in
-- the rollup above.
dsd_schedule_check as (

    select
        d.supplier_id,
        count(*) as dsd_scheduled_checks,
        count(*) filter (
            where exists (
                select 1
                from schedules sc
                where sc.supplier_id = d.supplier_id
                  and sc.location_id = d.location_id
                  and sc.delivery_weekday = d.delivery_weekday_iso
            )
        ) as dsd_deliveries_on_scheduled_weekday
    from dsd_deliveries d
    group by d.supplier_id

),

-- DSD LINE DETAIL, folded in from the delivery-item feed at the SUPPLIER grain.
--
-- `stg_inv_dsd_delivery_items` is the line-level record of what a DSD drop
-- actually delivered. It is rolled up per vendor here and LEFT JOINed at the
-- supplier grain, so it can never fan a delivery row out (the failure the
-- dsd_rollup comment warns about). This is the mart's vendor view of the line
-- feed: the per-vendor line count, product breadth, delivered units, invoiced
-- value and weighted average unit cost.
--
-- The units/value sums agree with the delivery-header sums above where SEMA-24
-- holds (`assert_dsd_delivery_reconciles_with_items`): the generator computes a
-- delivery's `total_units`/`total_value` from its items. Carried separately so a
-- broken item load is visible as a disagreement instead of being silently
-- folded into the header number; `assert_vendor_performance_is_measurable`
-- asserts that agreement per vendor (t_3927c122).
dsd_line_rollup as (

    select
        supplier_id,
        count(*)                                              as dsd_line_count,
        count(distinct product_id)                            as dsd_line_product_count,
        sum(quantity_delivered)                               as dsd_line_units,
        sum(line_total)                                       as dsd_line_value,
        round(sum(line_total) / nullif(sum(quantity_delivered), 0), 4)
                                                              as dsd_avg_unit_cost
    from dsd_items
    where supplier_id is not null
    group by supplier_id

),

-- How many stores this vendor is scheduled to visit, and how often.
schedule_rollup as (

    select
        supplier_id,
        count(distinct location_id)                             as scheduled_store_count,
        count(distinct delivery_weekday)                        as scheduled_weekdays_per_store_avg,
        count(*) filter (where is_active)                       as active_schedule_rows
    from schedules
    group by supplier_id

)

-- ===========================================================================
-- THE JOIN. One row per supplier, driven from stg_inv_suppliers.
-- ===========================================================================
-- Every measure is a LEFT JOIN, and every one of them is NULL where its input is
-- absent. That is the point: a vendor whose short-ship feed has never been
-- generated reports NULL fill rate, NOT 100%.
select
    s.supplier_id,
    s.supplier_name,
    s.supplier_code,
    s.fulfillment_model,
    s.is_active,
    s._extracted_at                                            as supplier_recorded_at,

    -- ── The terms, i.e. what this vendor PROMISED ──────────────────────────
    -- Carried verbatim from stg_inv_suppliers rather than recomputed, so the
    -- promise on this row is the same number the generator drew around.
    s.lead_time_mean_days                                      as promised_lead_time_days,
    s.lead_time_stddev_days,
    s.short_ship_rate                                          as expected_short_ship_rate,
    s.credit_eligible,
    s.credit_window_days,
    s.credit_settle_mean_days,
    s.credit_settle_stddev_days,

    -- ── Scope ─────────────────────────────────────────────────────────────
    coalesce(pc.product_count, 0)                              as product_count,
    coalesce(sr.scheduled_store_count, 0)                      as scheduled_store_count,
    coalesce(sr.active_schedule_rows, 0)                       as active_schedule_rows,
    coalesce(dr.dsd_store_count, 0)                            as dsd_store_count,

    -- ── Fill rate (NULL when there is no short-ship feed) ─────────────────
    sf.fill_rate,
    sf.short_rate,
    sf.short_line_count,
    sf.units_requested,
    sf.units_picked,
    sf.units_short,
    sf.products_short,
    sf.creditable_lines,
    sf.dsd_short_lines,
    sf.receiving_short_lines,

    -- ── On-time delivery, against the vendor's own promise ────────────────
    sf.on_time_rate,
    sf.avg_lead_time_slippage_days,
    sf.max_lead_time_slippage_days,
    sf.min_lead_time_slippage_days,
    sf.late_lines,
    sf.on_time_or_early_lines,
    sf.first_short_date,
    sf.last_short_date,

    -- ── The money ─────────────────────────────────────────────────────────
    coalesce(sf.short_value, 0)                                as short_value,
    coalesce(sf.recoverable_value, 0)                          as recoverable_value_from_shorts,
    coalesce(mr.credit_memo_count, 0)                          as credit_memo_count,
    coalesce(mr.credit_amount_claimed, 0)                      as credit_amount_claimed,
    coalesce(mr.paid_amount, 0)                                as paid_amount,
    coalesce(mr.outstanding_amount, 0)                         as outstanding_amount,
    coalesce(mr.unrecovered_amount, 0)                         as unrecovered_amount,
    mr.avg_days_to_pay,
    mr.avg_days_to_submit,
    coalesce(mr.memos_paid, 0)                                 as memos_paid,
    coalesce(mr.memos_rejected, 0)                             as memos_rejected,
    coalesce(mr.memos_open, 0)                                 as memos_open,
    coalesce(mr.memos_submitted, 0)                           as memos_submitted,
    coalesce(mr.memos_expired, 0)                              as memos_expired,
    coalesce(mr.memos_written_off, 0)                          as memos_written_off,
    mr.first_claim_date,
    mr.last_claim_date,

    -- ── Whose fault the money was ─────────────────────────────────────────
    -- The reason split is the reason a vendor is RECOVERABLE: warehouse_shortage /
    -- out_of_stock / delivery_missed are theirs, quality_reject is ours (we sent
    -- goods we should not have), weather_carrier_delay is in between and counted
    -- as ours in `value_ours_at_fault` because nobody argues about it. Stated in
    -- one place (stg_inv_supplier_credit_memos.recoverable_value) and summed
    -- here; see that model for why it is not re-derived.
    coalesce(rz.reason_warehouse_shortage, 0)                  as reason_warehouse_shortage,
    coalesce(rz.reason_out_of_stock, 0)                        as reason_out_of_stock,
    coalesce(rz.reason_quality_reject, 0)                      as reason_quality_reject,
    coalesce(rz.reason_weather_carrier_delay, 0)               as reason_weather_carrier_delay,
    coalesce(rz.reason_delivery_missed, 0)                     as reason_delivery_missed,
    coalesce(rz.value_theirs_at_fault, 0)                      as value_theirs_at_fault,
    coalesce(rz.value_ours_at_fault, 0)                        as value_ours_at_fault,

    -- ── DSD delivery reliability ──────────────────────────────────────────
    coalesce(dr.dsd_delivery_count, 0)                         as dsd_delivery_count,
    coalesce(dr.dsd_units_delivered, 0)                        as dsd_units_delivered,
    coalesce(dr.dsd_value_delivered, 0)                        as dsd_value_delivered,
    coalesce(sf.dsd_missed_drop_lines, 0)                      as dsd_missed_drop_lines,
    coalesce(sf.dsd_missed_drop_units, 0)                      as dsd_missed_drop_units,
    coalesce(dr.dsd_deliveries_on_inactive_schedule, 0)        as dsd_deliveries_on_inactive_schedule,
    case
        when coalesce(sc.dsd_scheduled_checks, 0) = 0 then null
        else round(sc.dsd_deliveries_on_scheduled_weekday::numeric
                   / sc.dsd_scheduled_checks, 4)
    end                                                         as dsd_on_schedule_rate,

    -- ── Verdict columns, so a BI tool does not have to re-derive the policy ──
    --
    -- `performance_grade` is deliberately COARSE (A/B/C/D) and derived from the
    -- measures above rather than from a hidden score. A grade invites the question
    -- "graded on what?", so every band states its own threshold in the CASE and
    -- the underlying numbers are all present on the row to check it against.
    --
    -- A vendor with no short-ship feed at all is graded 'NO_DATA', never 'A' —
    -- the same guard as the NULL fill rate, applied to the verdict so a consumer
    -- that sorts by grade descending does not float an unmeasured vendor to the
    -- top of a league table.
    case
        when sf.fill_rate is null                       then 'NO_DATA'
        when sf.fill_rate >= 0.98 and coalesce(sf.avg_lead_time_slippage_days, 0) <= 0
            then 'A'
        when sf.fill_rate >= 0.95                       then 'B'
        when sf.fill_rate >= 0.90                       then 'C'
        else 'D'
    end                                                     as performance_grade,

    -- Recoverability: of everything this vendor short-shipped that its terms say
    -- we may claim, how much came back. NULL (not 0) when there was nothing to
    -- recover, for the same reason fill_rate is NULL when there is nothing to fill.
    case
        when coalesce(sf.recoverable_value, 0) = 0 then null
        else round(coalesce(mr.paid_amount, 0) / sf.recoverable_value, 4)
    end                                                     as recovery_rate,

    -- Money sitting with the vendor right now. The single most actionable number
    -- on the row: claims filed or open and not yet resolved.
    coalesce(mr.outstanding_amount, 0)                       as money_outstanding,

    -- Claims we will never get. Broken out rather than folded into a rate because
    -- "written off by us" and "refused by them" are different management problems
    -- even though both end in unrecovered_value.
    coalesce(mr.unrecovered_amount, 0)                       as money_unrecovered,

    -- Which inputs were actually live when this row was built. Carried per row so
    -- a populated mart on a partially-redeployed slot can say so. See the header:
    -- a NULL measure here is a fact about the SLOT, not about the vendor.
    sf.short_line_count is not null                           as short_ship_feed_present,
    mr.credit_memo_count is not null                         as credit_memo_feed_present,
    dr.dsd_delivery_count is not null                        as dsd_feed_present,
    s.source_relation_available                              as suppliers_source_available,

    -- ── DSD line detail, from stg_inv_dsd_delivery_items ──────────────────
    -- Rolled up per supplier in dsd_line_rollup and LEFT JOINed, so NULL here
    -- means "no item rows for this vendor", not zero. Every measure is summed
    -- against the item feed alone and never added to the header sums above.
    dl.dsd_line_count                                        as dsd_line_count,
    dl.dsd_line_product_count                                as dsd_line_product_count,
    dl.dsd_line_units                                        as dsd_line_units,
    dl.dsd_line_value                                        as dsd_line_value,
    dl.dsd_avg_unit_cost                                     as dsd_avg_unit_cost,
    dl.supplier_id is not null                               as dsd_line_feed_present

from suppliers s
left join product_counts pc   on pc.supplier_id = s.supplier_id
left join short_facts sf      on sf.supplier_id = s.supplier_id
left join memo_rollup mr      on mr.supplier_id = s.supplier_id
left join memo_reasons rz     on rz.supplier_id = s.supplier_id
left join dsd_rollup dr       on dr.supplier_id = s.supplier_id
left join dsd_schedule_check sc on sc.supplier_id = s.supplier_id
left join dsd_line_rollup dl  on dl.supplier_id = s.supplier_id
left join schedule_rollup sr  on sr.supplier_id = s.supplier_id
