# Data Dictionary — Cross-Domain Reporting

Maps each reporting domain to the dbt marts that power it and the business
questions those marts answer. All marts live in the `mart` schema of the
`grocery` Postgres DB and are refreshed daily by the `grocery_dbt` Airflow DAG.

## POS & Sales + Promotions (`store_pos_promotions`)
| Mart | Answers |
|---|---|
| `mart_daily_revenue` | Daily revenue, transactions, units by store/location |
| `mart_category_sales_performance` | Revenue, units, basket size by category/store/day |
| `mart_promotion_effectiveness` | Weekly-ad promo lift vs baseline |
| `mart_promotion_redemption` | Coupon/combo redemption volume & savings (type-level) |
| `mart_product_price_elasticity` | Units vs price over time (data-starved; see Verisim#15) |
| `mart_returns_analysis` | Refunds vs net sales by day/store/department/category (same-day activity ratio) |
| `mart_department_returns` | All-time weighted return rate, units and restock rate per department |
| `mart_category_price_changes` | Shelf-price change activity per category: SKUs re-priced, up/down events, mean step size and mean net drift (from the recorded `new_price` series in `stg_pos_price_history`, never its `old_price` — sign-inverted on history seeded by verisim < 1.3.24, fixed at the source in verisim 1.3.24, t_111f0462) |

## Inventory & Shrinkage (`store_inventory_shrinkage`)
| Mart | Answers |
|---|---|
| `mart_inventory_valuation` | On-hand value at cost by store/department |
| `mart_shrinkage_analysis` | Shrink $ and % by dept/category/cause |
| `mart_inventory_turnover` | Turnover + margin context per product |
| `mart_lost_sales_safety_stock` | Lost sales ($/units) and demand-based days of cover per store-SKU-day |

## HR & Labor (`store_hr_labor`)
| Mart | Answers |
|---|---|
| `mart_labor_cost_by_department` | Scheduled/actual labor cost vs revenue by dept |
| `mart_attendance_compliance` | Late-arrival, no-show, overtime, break compliance |
| `mart_department_labor` | Attendance & hours utilization by dept |
| `mart_employee_cost` | Per-employee cost & labor % of revenue |

## Fulfillment / Supply Chain (`store_supply_chain`)
| Mart | Answers |
|---|---|
| `mart_supply_chain_kpis` | Fill rate, short rate, on-time rate |
| `mart_order_cycle_time` | Order→fulfillment→delivery durations |
| `mart_order_fulfillment_funnel` | Pipeline stage + SLA breaches |
| `mart_fulfillment_pick_accuracy` | Pick accuracy / fill rate |
| `mart_vendor_performance` | Per-vendor fill rate, on-time rate vs the vendor's promise, DSD delivery-line units/value, supplier claims outstanding |

## Transport & Logistics (`store_transport_fleet`)
| Mart | Answers |
|---|---|
| `mart_route_efficiency` | On-time %, est. labor cost, transit hours by route |
| `mart_fleet_cost` | Estimated labor cost by truck/driver |
| `mart_fleet_utilization` | Utilization status & on-time by truck |
| `mart_transport_daily_metrics` | Daily load volume, completion, cost |

> Cost note: transport carries no distance/fuel source data (Verisim#13). Cost
> figures are **driver labor only** (`driver_hourly_rate × hours_in_transit`).
> A true `cost_per_mile` lands after Verisim#13 + data-lab#33.

## Online / E-Commerce Channel (`store_online_channel`)
| Mart | Answers |
|---|---|
| `mart_online_channel_daily` | Online orders, earned revenue, cancellation/no-show rate and lifecycle funnel by day/store/channel |
| `mart_online_fulfillment` | Fulfillment duration and promise adherence by day/store/channel |

### Reconciliation note — online revenue is NOT in `mart_daily_revenue`

This is a **deliberate separation, not a gap**, and the numbers below were
measured on test CT107 on 2026-10-04 (t_93880d32).

**`mart_daily_revenue` is POS-only, by construction.** It aggregates
`stg_pos_transactions` and its model selects `p.pos_revenue as total_revenue` —
so `total_revenue` and `pos_revenue` are the same column. Measured: 132 rows,
`sum(pos_revenue) = sum(total_revenue) = $210,418,615.25`, delta **$0.00**.
Online orders arrive through a different source schema (`raw_online`), so folding
them into that mart would silently redefine what every revenue chart on the POS
dashboard means, with no gate able to see it. They are separate marts instead.

**Online earned revenue is larger than all POS revenue, which is why this
matters.** Over the same 43 days:

| Stream | Measure | Amount |
|---|---|---|
| POS (`mart_daily_revenue`) | all POS revenue | $210,418,615.25 |
| Online (`mart_online_channel_daily`) | **completed** revenue | **$360,080,310.09** |
| Online | booked (placed) value | $383,288,813.48 |
| Online | cancelled + no-show value | $23,208,503.39 |

Treating `mart_daily_revenue.total_revenue` as *company* revenue understates it
by ~63%. A company-level revenue figure has to sum both marts explicitly.

**Booked ≠ earned, and the difference is material.** A cancelled or no-show
online order still carries a fully formed `total` (16,496 cancelled delivery
orders hold $12.7M; 723 no-shows hold $296K). `total` is what the order was
placed at, not money earned, so `mart_online_channel_daily` carries
`placed_order_value`, `completed_revenue` and the cancelled/no-show remainder as
three separate columns that sum back to the booked value (asserted by
`tests/assert_online_channel_daily_money_partition.sql`). **Use
`completed_revenue` for "online revenue"** — `placed_order_value` is demand.

### What CANNOT be reconciled yet (and why it is not worked around)

- **Online returns / chargebacks.** `pos.returns` keys on `transaction_id`, and
  measured against `online.orders` it matches **0 of 116,276** rows;
  `pos.return_items.transaction_item_id` matches **0 of 170,845** online lines.
  The ids are the same shape (36-char, both sides — so this is a genuine
  disjoint namespace, not a format mismatch), and the online generator emits no
  refund event. **Online revenue is therefore gross with no return offset.** This
  is a Verisim-side source gap: until the generator models online refunds, no
  mart here can subtract them. Filed as a Verisim ticket rather than proxied.
- **Online shrinkage attribution.** `inv.shrinkage_events` carries
  (`shrinkage_id`, `product_id`, `location_id`, `quantity`, `reason`,
  `estimated_cost`, `recorded_at`, `recorded_by`) and **no order reference at
  all** — the reasons are only `spoilage` / `damaged` / `theft` / `expired`, with
  0 of 384,440 rows mentioning an order or the online channel. Online orders
  cannot be blamed for or credited with shrink on this schema. A per-channel
  shrink rate is not derivable; do not approximate one.
- **Online cost.** Neither online mart carries labor or delivery cost: there is
  no per-order picker/driver attribution on an online order and
  `mart_employee_cost` is built on schedules, not on online fulfillment. Online
  contribution margin is not derivable here (same limitation transport carries —
  see the cost note above).

## Loyalty & CRM (`store_loyalty_crm`)
| Mart | Answers |
|---|---|
| `mart_loyalty_rfm` | Recency/frequency/monetary member segments |
| `mart_loyalty_engagement` | Active rate, redemption rate, points liability, tier upgrades |
| `mart_loyalty_cohort` | Tier distribution & member lifetime stats |
| `mart_customer_segment_penetration` | Household & spend share, active-household penetration, avg spend/basket per household segment |
| `mart_customer_household_size_profile` | Avg spend, basket value, visit frequency and cards held by household size (people) |

The two household marts (t_6dbe206b) read the customer dimension, not the card:
their denominators are households in `int_customer_household` — anonymous shoppers
and cards with no `customer_id` are out of scope by construction. On a slot whose
source predates verisim `t_2ffb43a0` (no household dimension) both are empty rather
than publishing zero-penetration segments.

Both activity-based marts measure on the **business clock**, not the ingest clock
(t_7b8b7610): a member's activity date is the date of their POS transaction, and
`mart_loyalty_rfm.snapshot_date` — the as-of that `recency_days` counts back from
— is the newest business day the point ledger can attest, not wall-clock today.
Read `snapshot_date` before reading a recency figure: on a slot whose data ended
a week ago it lags `current_date`, and `mart_loyalty_engagement.active_rate_pct`
(90-day window) on a dir shorter than 90 business days equals the ever-active
rate by construction.

## Executive Overview (`store_performance_exec`)
Pulls the headline KPI from each domain's primary mart:
`mart_daily_revenue`, `mart_inventory_valuation`, `mart_shrinkage_analysis`,
`mart_labor_cost_by_department`, `mart_supply_chain_kpis`,
`mart_route_efficiency`, `mart_loyalty_engagement`.
