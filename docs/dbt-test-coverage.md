# dbt test coverage — grocery project

Generated from `airflow/dbt/grocery/coverage/column_inventory.json` + `airflow/dbt/grocery/coverage/exemptions.json` and the project's YAML/singular tests by `airflow/dags/tests/test_dbt_test_coverage.py --write-report`.

Measured: 2026-12-30 against test/107 (192.168.3.7) EDW (slot tree `9141934`; slot tree at 9141934 (t_6dbe206b's docs/coverage tip; the previous refresh was measured at 30ada01); the t_94abe5ec mart over stg_pos_price_history (mart_category_price_changes, 14 columns) and its singular test assert_category_price_change_mart_reconciles.sql were built on test/107 from an uncommitted worktree (landed on Gitea main in f7a46dd) and every relation re-measured 2026-12-30 16:54 EST).

## Totals

| metric | value |
|---|---|
| relations (models + snapshots) | 106 |
| columns | 1721 |
| tested | 1129 (65.6%) |
| untested, with recorded reason | 592 (34.4%) |
| &nbsp;&nbsp;reason `derived_no_invariant` | 257 |
| &nbsp;&nbsp;reason `free_text_dimension` | 235 |
| &nbsp;&nbsp;reason `nullable_by_design` | 59 |
| &nbsp;&nbsp;reason `provenance_audit` | 41 |

Policy: a column is tested when a generic test targets it (column-level, or model-level with `column_name`), or a singular test refs its model and names the column. A compound uniqueness test covers the relation grain. Every untested column has an entry in `coverage/exemptions.json`; `test_dbt_test_coverage.py` fails when one is missing, has an unknown class, lacks its measured basis, or is stale.

## Reason classes

- `nullable_by_design` — measured NULL rows carry meaning (optional attribute / absent parent / open state); validated against inventory nulls > 0
- `free_text_dimension` — open text dimension (names, codes, free text) with no key or enum contract; validated: text-typed column
- `derived_no_invariant` — derived/computed value with no bounded domain (ratio/score/span/as-of date); validated: numeric/date/boolean column
- `provenance_audit` — loader provenance/branch-flavour column written by the ingest or the model's degraded branch, not a business attribute; validated: known column name

## Coverage per relation

| relation | columns | tested | covered by tests |
|---|---|---|---|
| `intermediate.int_customer_household` | 15 | 10 | 67% |
| `intermediate.int_fulfillment_enriched` | 35 | 20 | 57% |
| `intermediate.int_hr_labor_enriched` | 29 | 18 | 62% |
| `intermediate.int_inventory_daily_snapshot` | 11 | 6 | 55% |
| `intermediate.int_loyalty_enriched` | 15 | 14 | 93% |
| `intermediate.int_pos_sales_enriched` | 27 | 15 | 56% |
| `intermediate.int_price_elasticity_panel` | 8 | 8 | 100% |
| `intermediate.int_shrinkage_attributed` | 17 | 10 | 59% |
| `intermediate.int_transport_enriched` | 25 | 13 | 52% |
| `mart.mart_attendance_compliance` | 13 | 8 | 62% |
| `mart.mart_attendance_summary` | 15 | 14 | 93% |
| `mart.mart_category_price_changes` | 14 | 14 | 100% |
| `mart.mart_category_sales_performance` | 7 | 6 | 86% |
| `mart.mart_customer_household_size_profile` | 12 | 12 | 100% |
| `mart.mart_customer_segment_penetration` | 13 | 13 | 100% |
| `mart.mart_daily_attendance_stats` | 15 | 8 | 53% |
| `mart.mart_daily_fulfillment_summary` | 17 | 12 | 71% |
| `mart.mart_daily_revenue` | 14 | 6 | 43% |
| `mart.mart_delivery_performance` | 14 | 8 | 57% |
| `mart.mart_department_labor` | 18 | 10 | 56% |
| `mart.mart_department_performance` | 11 | 7 | 64% |
| `mart.mart_department_returns` | 13 | 13 | 100% |
| `mart.mart_department_shrinkage` | 15 | 7 | 47% |
| `mart.mart_employee_cost` | 22 | 10 | 45% |
| `mart.mart_employee_hours_vs_schedule` | 21 | 13 | 62% |
| `mart.mart_employee_productivity` | 18 | 10 | 56% |
| `mart.mart_fleet_cost` | 17 | 8 | 47% |
| `mart.mart_fleet_utilization` | 19 | 8 | 42% |
| `mart.mart_fulfillment_operations` | 20 | 13 | 65% |
| `mart.mart_fulfillment_pick_accuracy` | 14 | 11 | 79% |
| `mart.mart_hourly_sales_pattern` | 15 | 8 | 53% |
| `mart.mart_inventory_summary` | 20 | 11 | 55% |
| `mart.mart_inventory_turnover` | 26 | 13 | 50% |
| `mart.mart_inventory_valuation` | 10 | 8 | 80% |
| `mart.mart_labor_cost_as_of` | 26 | 15 | 58% |
| `mart.mart_labor_cost_by_department` | 12 | 9 | 75% |
| `mart.mart_labor_efficiency` | 13 | 6 | 46% |
| `mart.mart_location_performance` | 16 | 8 | 50% |
| `mart.mart_lost_sales_safety_stock` | 37 | 25 | 68% |
| `mart.mart_loyalty_cohort` | 16 | 9 | 56% |
| `mart.mart_loyalty_engagement` | 7 | 6 | 86% |
| `mart.mart_loyalty_rfm` | 16 | 9 | 56% |
| `mart.mart_online_channel_daily` | 35 | 31 | 89% |
| `mart.mart_online_fulfillment` | 22 | 12 | 55% |
| `mart.mart_order_cycle_time` | 20 | 9 | 45% |
| `mart.mart_order_fulfillment_funnel` | 33 | 17 | 52% |
| `mart.mart_product_performance` | 16 | 8 | 50% |
| `mart.mart_product_price_elasticity` | 18 | 14 | 78% |
| `mart.mart_promotion_effectiveness` | 27 | 21 | 78% |
| `mart.mart_promotion_redemption` | 19 | 10 | 53% |
| `mart.mart_returns_analysis` | 15 | 15 | 100% |
| `mart.mart_route_efficiency` | 19 | 12 | 63% |
| `mart.mart_shrink_analysis` | 13 | 8 | 62% |
| `mart.mart_shrinkage_analysis` | 13 | 9 | 69% |
| `mart.mart_source_freshness` | 15 | 15 | 100% |
| `mart.mart_store_weekly_summary` | 21 | 12 | 57% |
| `mart.mart_supply_chain_kpis` | 13 | 12 | 92% |
| `mart.mart_supply_chain_summary` | 17 | 11 | 65% |
| `mart.mart_transport_daily_metrics` | 16 | 8 | 50% |
| `mart.mart_transport_load_summary` | 21 | 15 | 71% |
| `mart.mart_vendor_performance` | 80 | 44 | 55% |
| `mart.metricflow_time_spine` | 1 | 1 | 100% |
| `snapshot.snap_employees` | 14 | 11 | 79% |
| `snapshot.snap_pos_coupons` | 16 | 8 | 50% |
| `snapshot.snap_pos_loyalty_members` | 9 | 7 | 78% |
| `staging.stg_employees` | 14 | 6 | 43% |
| `staging.stg_fulfillment_items` | 7 | 7 | 100% |
| `staging.stg_fulfillment_orders` | 10 | 5 | 50% |
| `staging.stg_hr_schedules` | 12 | 11 | 92% |
| `staging.stg_inv_dsd_deliveries` | 18 | 13 | 72% |
| `staging.stg_inv_dsd_delivery_items` | 19 | 11 | 58% |
| `staging.stg_inv_products` | 14 | 9 | 64% |
| `staging.stg_inv_receipt_items` | 8 | 6 | 75% |
| `staging.stg_inv_receipts` | 10 | 5 | 50% |
| `staging.stg_inv_short_ship_events` | 29 | 21 | 72% |
| `staging.stg_inv_shrinkage_events` | 9 | 7 | 78% |
| `staging.stg_inv_sku_demand_daily` | 15 | 8 | 53% |
| `staging.stg_inv_stock_levels` | 15 | 9 | 60% |
| `staging.stg_inv_stockout_events` | 24 | 20 | 83% |
| `staging.stg_inv_supplier_credit_memos` | 41 | 26 | 63% |
| `staging.stg_inv_supplier_delivery_schedules` | 14 | 8 | 57% |
| `staging.stg_inv_suppliers` | 17 | 12 | 71% |
| `staging.stg_locations` | 13 | 5 | 38% |
| `staging.stg_online_order_events` | 6 | 4 | 67% |
| `staging.stg_online_order_items` | 7 | 6 | 86% |
| `staging.stg_online_orders` | 22 | 17 | 77% |
| `staging.stg_ordering_store_order_items` | 6 | 5 | 83% |
| `staging.stg_ordering_store_orders` | 13 | 8 | 62% |
| `staging.stg_pos_combo_deals` | 10 | 7 | 70% |
| `staging.stg_pos_coupons` | 12 | 6 | 50% |
| `staging.stg_pos_customers` | 10 | 9 | 90% |
| `staging.stg_pos_departments` | 4 | 2 | 50% |
| `staging.stg_pos_loyalty_members` | 11 | 7 | 64% |
| `staging.stg_pos_loyalty_point_transactions` | 10 | 8 | 80% |
| `staging.stg_pos_price_history` | 7 | 6 | 86% |
| `staging.stg_pos_products` | 21 | 14 | 67% |
| `staging.stg_pos_return_items` | 7 | 6 | 86% |
| `staging.stg_pos_returns` | 12 | 11 | 92% |
| `staging.stg_pos_transaction_items` | 14 | 12 | 86% |
| `staging.stg_pos_transactions` | 20 | 17 | 85% |
| `staging.stg_pricing_ad_items` | 7 | 5 | 71% |
| `staging.stg_pricing_weekly_ads` | 6 | 5 | 83% |
| `staging.stg_timeclock_events` | 9 | 7 | 78% |
| `staging.stg_transport_load_items` | 4 | 4 | 100% |
| `staging.stg_transport_loads` | 16 | 10 | 62% |
| `staging.stg_transport_trucks` | 7 | 2 | 29% |

## Untested columns and their reasons

| relation | column | type | class | reason |
|---|---|---|---|---|
| `intermediate.int_customer_household` | `first_signup_date` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `intermediate.int_customer_household` | `first_purchase_date` | date | nullable_by_design | nullable date/time attribute: 1526 of 8701 rows NULL (17.5%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_customer_household` | `last_purchase_date` | date | nullable_by_design | nullable date/time attribute: 1526 of 8701 rows NULL (17.5%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_customer_household` | `active_days` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_customer_household` | `recency_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_fulfillment_enriched` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_fulfillment_enriched` | `store_city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_fulfillment_enriched` | `store_state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_fulfillment_enriched` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_fulfillment_enriched` | `requested_delivery_dt` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `intermediate.int_fulfillment_enriched` | `approved_by` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_fulfillment_enriched` | `order_line_items` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_fulfillment_enriched` | `fulfillment_completed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_fulfillment_enriched` | `picker_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_fulfillment_enriched` | `departed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_fulfillment_enriched` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 353 of 5523 rows NULL (6.4%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_fulfillment_enriched` | `driver_name` | text | nullable_by_design | optional text attribute: 19 of 5523 rows NULL (0.3%) on test/107 — null carries 'not set' |
| `intermediate.int_fulfillment_enriched` | `load_date` | date | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_fulfillment_enriched` | `days_order_to_delivery` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_fulfillment_enriched` | `days_late` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_hr_labor_enriched` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_hr_labor_enriched` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_hr_labor_enriched` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_hr_labor_enriched` | `shift_start` | time without time zone | nullable_by_design | nullable date/time attribute: 1318 of 3659 rows NULL (36.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_hr_labor_enriched` | `shift_end` | time without time zone | nullable_by_design | nullable date/time attribute: 1318 of 3659 rows NULL (36.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `intermediate.int_hr_labor_enriched` | `has_complete_pair` | boolean | nullable_by_design | boolean flag NULL where its governing event is absent: 1097 of 3659 rows NULL (30.0%) on test/107 |
| `intermediate.int_hr_labor_enriched` | `has_unpaired_events` | boolean | nullable_by_design | boolean flag NULL where its governing event is absent: 1097 of 3659 rows NULL (30.0%) on test/107 |
| `intermediate.int_hr_labor_enriched` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_hr_labor_enriched` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_hr_labor_enriched` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_hr_labor_enriched` | `hours_attainment_pct` | numeric | derived_no_invariant | derived percentage outside 0..100 by construction/outlier on test/107 (min=87.7, max=133.3); no fixed bound to assert |
| `intermediate.int_inventory_daily_snapshot` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_inventory_daily_snapshot` | `receipts` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_inventory_daily_snapshot` | `shrinkage_units` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_inventory_daily_snapshot` | `shrinkage_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_inventory_daily_snapshot` | `unexplained_variance` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_loyalty_enriched` | `current_points_balance` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_pos_sales_enriched` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_pos_sales_enriched` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_pos_sales_enriched` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_pos_sales_enriched` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_pos_sales_enriched` | `subcategory` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_pos_sales_enriched` | `member_points_balance` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `coupon_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `deal_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `discount` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `line_margin_proxy` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_pos_sales_enriched` | `allocated_promo_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_shrinkage_attributed` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_shrinkage_attributed` | `category` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_shrinkage_attributed` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_shrinkage_attributed` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_shrinkage_attributed` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_shrinkage_attributed` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_shrinkage_attributed` | `estimated_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_transport_enriched` | `license_plate` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `make` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `model` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_transport_enriched` | `capacity_pallets` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `truck_is_active` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `driver_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `intermediate.int_transport_enriched` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `store_city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `intermediate.int_transport_enriched` | `store_state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `intermediate.int_transport_enriched` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 308 of 5167 rows NULL (6.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_attendance_compliance` | `no_show_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_attendance_compliance` | `late_arrival_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_attendance_compliance` | `overtime_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_attendance_compliance` | `worked_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_attendance_compliance` | `break_compliant_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_attendance_summary` | `completed_break_pairs` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_category_sales_performance` | `avg_basket_size` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_daily_attendance_stats` | `employees_with_complete_pair` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `employees_with_unpaired_events` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `employees_with_dept` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `avg_hours_per_employee` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `avg_break_hours_per_employee` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_attendance_stats` | `break_pct_of_clocked` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_fulfillment_summary` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_daily_fulfillment_summary` | `pickers_active` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_fulfillment_summary` | `fully_picked_lines` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_fulfillment_summary` | `shorted_lines` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_fulfillment_summary` | `avg_hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_revenue` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_daily_revenue` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_daily_revenue` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_daily_revenue` | `pos_avg_transaction` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_revenue` | `loyalty_transactions` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_revenue` | `coupon_savings_total` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_revenue` | `deal_savings_total` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_daily_revenue` | `total_discount_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_delivery_performance` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_delivery_performance` | `fulfilled_within_24h` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_delivery_performance` | `avg_hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_delivery_performance` | `avg_hours_in_transit` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_delivery_performance` | `stores_served` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_delivery_performance` | `store_names` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_labor` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_labor` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_labor` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_department_labor` | `employees_scheduled` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_labor` | `completed_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_labor` | `called_out_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_labor` | `no_show_shifts` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_labor` | `cost_variance` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_performance` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_performance` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_performance` | `total_discounts` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_performance` | `avg_basket_size` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_shrinkage` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_department_shrinkage` | `net_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `expired_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `spoilage_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `damaged_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `theft_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_department_shrinkage` | `shrink_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_cost` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_cost` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_cost` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_cost` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_employee_cost` | `shifts_scheduled` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `shifts_completed` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `shifts_called_out` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `shifts_no_show` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `cost_variance` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_cost` | `labor_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_hours_vs_schedule` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_hours_vs_schedule` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_hours_vs_schedule` | `net_hours_worked` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_hours_vs_schedule` | `clock_in_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 1097 of 3659 rows NULL (30.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_employee_hours_vs_schedule` | `clock_out_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 1159 of 3659 rows NULL (31.7%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_employee_hours_vs_schedule` | `has_complete_pair` | boolean | nullable_by_design | boolean flag NULL where its governing event is absent: 1097 of 3659 rows NULL (30.0%) on test/107 |
| `mart.mart_employee_hours_vs_schedule` | `has_unpaired_events` | boolean | nullable_by_design | boolean flag NULL where its governing event is absent: 1097 of 3659 rows NULL (30.0%) on test/107 |
| `mart.mart_employee_hours_vs_schedule` | `hours_attainment_pct` | numeric | derived_no_invariant | derived percentage outside 0..100 by construction/outlier on test/107 (min=87.8, max=133.3); no fixed bound to assert |
| `mart.mart_employee_productivity` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_productivity` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_productivity` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_productivity` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_productivity` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_employee_productivity` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_employee_productivity` | `transactions_per_hour` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_employee_productivity` | `labor_cost_pct_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_cost` | `license_plate` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_cost` | `make` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_cost` | `model` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_fleet_cost` | `capacity_pallets` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_cost` | `truck_is_active` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_cost` | `driver_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_cost` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_cost` | `delivered_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_cost` | `avg_hours_per_load` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_utilization` | `make` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_utilization` | `model` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_fleet_utilization` | `year` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_utilization` | `capacity_pallets` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_utilization` | `is_active` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fleet_utilization` | `completed_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_utilization` | `cancelled_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_utilization` | `avg_hours_per_load` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fleet_utilization` | `first_load_date` | date | nullable_by_design | nullable date/time attribute: 1 of 4 rows NULL (25.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_fleet_utilization` | `last_load_date` | date | nullable_by_design | nullable date/time attribute: 1 of 4 rows NULL (25.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_fleet_utilization` | `avg_driver_hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fulfillment_operations` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fulfillment_operations` | `assigned_to` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fulfillment_operations` | `picker_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fulfillment_operations` | `started_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 17 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_fulfillment_operations` | `completed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_fulfillment_operations` | `shorted_items` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fulfillment_operations` | `fully_picked_items` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fulfillment_pick_accuracy` | `picker_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_fulfillment_pick_accuracy` | `fully_picked_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_fulfillment_pick_accuracy` | `shorted_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_hourly_sales_pattern` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_hourly_sales_pattern` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_hourly_sales_pattern` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_hourly_sales_pattern` | `days_active` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_hourly_sales_pattern` | `avg_transaction_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_hourly_sales_pattern` | `avg_daily_revenue_at_hour` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_hourly_sales_pattern` | `pct_of_store_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_summary` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_summary` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_summary` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_summary` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_summary` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_inventory_summary` | `reorder_point` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_summary` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_summary` | `last_receipt_dt` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 270 of 1485 rows NULL (18.2%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_inventory_summary` | `last_updated` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_inventory_turnover` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_turnover` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_inventory_turnover` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_turnover` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_turnover` | `reorder_point` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `last_receipt_dt` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 270 of 1485 rows NULL (18.2%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_inventory_turnover` | `days_since_last_receipt` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `days_with_sales_30d` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `gross_margin_proxy` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `daily_sell_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `days_of_supply` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `estimated_annual_turnover` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_inventory_turnover` | `last_updated` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_inventory_valuation` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_inventory_valuation` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_labor_cost_as_of` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_labor_cost_as_of` | `current_hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_as_of` | `asof_hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_as_of` | `asof_job_title` | text | nullable_by_design | optional text attribute: 747 of 1515 rows NULL (49.3%) on test/107 — null carries 'not set' |
| `mart.mart_labor_cost_as_of` | `restatement_delta` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_as_of` | `current_to_asof_cost_ratio` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_as_of` | `asof_labor_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_as_of` | `asof_hire_date` | date | nullable_by_design | nullable date/time attribute: 747 of 1515 rows NULL (49.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_labor_cost_as_of` | `asof_termination_date` | date | nullable_by_design | nullable date/time attribute: 1485 of 1515 rows NULL (98.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_labor_cost_as_of` | `asof_valid_from` | timestamp without time zone | nullable_by_design | nullable date/time attribute: 747 of 1515 rows NULL (49.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_labor_cost_as_of` | `asof_valid_to` | timestamp without time zone | nullable_by_design | nullable date/time attribute: 1491 of 1515 rows NULL (98.4%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_labor_cost_by_department` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_labor_cost_by_department` | `cost_variance` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_cost_by_department` | `labor_cost_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_efficiency` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_labor_efficiency` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_labor_efficiency` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_labor_efficiency` | `shifts_completed` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_efficiency` | `shifts_called_out` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_efficiency` | `shifts_no_show` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_labor_efficiency` | `shifts_pending` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_location_performance` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_location_performance` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_location_performance` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_location_performance` | `first_sale_date` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_location_performance` | `last_sale_date` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_location_performance` | `avg_daily_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_location_performance` | `total_coupon_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_location_performance` | `total_deal_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_lost_sales_safety_stock` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_lost_sales_safety_stock` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_lost_sales_safety_stock` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_lost_sales_safety_stock` | `lost_unit_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `pos_short_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `online_short_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `event_lost_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `reorder_point` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `fill_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `days_of_demand_cover` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_lost_sales_safety_stock` | `lost_margin_estimate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_cohort` | `first_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_loyalty_cohort` | `last_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_loyalty_cohort` | `email` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_loyalty_cohort` | `avg_transaction_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_cohort` | `first_purchase_date` | date | nullable_by_design | nullable date/time attribute: 1772 of 10499 rows NULL (16.9%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_loyalty_cohort` | `last_purchase_date` | date | nullable_by_design | nullable date/time attribute: 1772 of 10499 rows NULL (16.9%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_loyalty_cohort` | `tier_avg_spend` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_engagement` | `tier_upgrades` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `points_balance` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `active_days` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `frequency` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `lifetime_points_redeemed` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `recency_score` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `frequency_score` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_loyalty_rfm` | `monetary_score` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_channel_daily` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_online_channel_daily` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_online_channel_daily` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_online_channel_daily` | `avg_completed_order_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_online_fulfillment` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_online_fulfillment` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_online_fulfillment` | `p50_hours_to_fulfil` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `p95_hours_to_fulfil` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `max_hours_to_fulfil` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `p95_minutes_late` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `max_minutes_late` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `avg_promise_window_min` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_online_fulfillment` | `avg_promise_lead_min` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_cycle_time` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_cycle_time` | `days_order_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `days_order_to_delivery` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `hours_to_approve` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `order_to_fulfill_hours` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `fulfill_to_delivery_hours` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `total_order_to_delivery_hours` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `days_late` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_cycle_time` | `requested_delivery_dt` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_order_fulfillment_funnel` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_fulfillment_funnel` | `store_city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_fulfillment_funnel` | `store_state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_order_fulfillment_funnel` | `requested_delivery_dt` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_order_fulfillment_funnel` | `approved_by` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_fulfillment_funnel` | `order_line_items` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_fulfillment_funnel` | `hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_fulfillment_funnel` | `fulfillment_completed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_order_fulfillment_funnel` | `picker_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_order_fulfillment_funnel` | `departed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_order_fulfillment_funnel` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 353 of 5523 rows NULL (6.4%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_order_fulfillment_funnel` | `driver_name` | text | nullable_by_design | optional text attribute: 19 of 5523 rows NULL (0.3%) on test/107 — null carries 'not set' |
| `mart.mart_order_fulfillment_funnel` | `load_date` | date | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_order_fulfillment_funnel` | `on_time` | boolean | nullable_by_design | boolean flag NULL where its governing event is absent: 353 of 5523 rows NULL (6.4%) on test/107 |
| `mart.mart_order_fulfillment_funnel` | `days_late` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_order_fulfillment_funnel` | `days_order_to_delivery` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_product_performance` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_performance` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_performance` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_performance` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_performance` | `subcategory` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_performance` | `total_discounts` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_product_performance` | `gross_profit` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_product_performance` | `margin_pct` | numeric | derived_no_invariant | derived percentage outside 0..100 by construction/outlier on test/107 (min=-94537.0, max=57.45); no fixed bound to assert |
| `mart.mart_product_price_elasticity` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_price_elasticity` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_product_price_elasticity` | `source_price_elasticity` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_product_price_elasticity` | `avg_price_ratio` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_effectiveness` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_promotion_effectiveness` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_promotion_effectiveness` | `days_active` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_effectiveness` | `avg_unit_price` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_effectiveness` | `avg_shelf_vs_charged` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_effectiveness` | `promo_lift_naive_pct` | numeric | derived_no_invariant | derived percentage outside 0..100 by construction/outlier on test/107 (min=-99.31, max=232.11); no fixed bound to assert |
| `mart.mart_promotion_redemption` | `promotion_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_promotion_redemption` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_promotion_redemption` | `promotion_detail` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_promotion_redemption` | `department_name` | text | nullable_by_design | optional text attribute: 4 of 20 rows NULL (20.0%) on test/107 — null carries 'not set' |
| `mart.mart_promotion_redemption` | `max_uses` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_redemption` | `valid_from` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_promotion_redemption` | `valid_until` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_promotion_redemption` | `coupon_total_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_promotion_redemption` | `combo_total_savings` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_route_efficiency` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_route_efficiency` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_route_efficiency` | `store_city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_route_efficiency` | `store_state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_route_efficiency` | `delivered_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_route_efficiency` | `cancelled_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_route_efficiency` | `avg_transit_hours` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_shrink_analysis` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_shrink_analysis` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_shrink_analysis` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_shrink_analysis` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_shrink_analysis` | `category` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_shrinkage_analysis` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_shrinkage_analysis` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_shrinkage_analysis` | `dept_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_shrinkage_analysis` | `pct_of_dept_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_store_weekly_summary` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_store_weekly_summary` | `avg_transaction_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `days_with_sales` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `shrink_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `orders_placed` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `orders_delivered` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `labor_cost_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_store_weekly_summary` | `shrink_pct_of_revenue` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_supply_chain_kpis` | `on_time_count` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_supply_chain_summary` | `store_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_supply_chain_summary` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_supply_chain_summary` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_supply_chain_summary` | `hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_supply_chain_summary` | `departed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_supply_chain_summary` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 353 of 5523 rows NULL (6.4%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_transport_daily_metrics` | `warehouse_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_transport_daily_metrics` | `cancelled_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_transport_daily_metrics` | `pending_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_transport_daily_metrics` | `on_time_loads` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_transport_daily_metrics` | `avg_transit_hours` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_transport_daily_metrics` | `first_departure` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_transport_daily_metrics` | `last_arrival` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `mart.mart_transport_daily_metrics` | `active_trucks` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_transport_load_summary` | `license_plate` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_transport_load_summary` | `truck_model` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `mart.mart_transport_load_summary` | `truck_year` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_transport_load_summary` | `capacity_pallets` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_transport_load_summary` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 308 of 5167 rows NULL (6.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_transport_load_summary` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `mart.mart_vendor_performance` | `supplier_code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_vendor_performance` | `supplier_recorded_at` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_vendor_performance` | `lead_time_stddev_days` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `credit_window_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `credit_settle_mean_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `credit_settle_stddev_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `active_schedule_rows` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `short_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `products_short` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `creditable_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `dsd_short_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `receiving_short_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `on_time_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `avg_lead_time_slippage_days` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `max_lead_time_slippage_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `min_lead_time_slippage_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `late_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `on_time_or_early_lines` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `first_short_date` | date | nullable_by_design | nullable date/time attribute: 2 of 7 rows NULL (28.6%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_vendor_performance` | `last_short_date` | date | nullable_by_design | nullable date/time attribute: 2 of 7 rows NULL (28.6%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_vendor_performance` | `avg_days_to_pay` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `avg_days_to_submit` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_paid` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_rejected` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_open` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_submitted` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_expired` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `memos_written_off` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `first_claim_date` | date | nullable_by_design | nullable date/time attribute: 4 of 7 rows NULL (57.1%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_vendor_performance` | `last_claim_date` | date | nullable_by_design | nullable date/time attribute: 4 of 7 rows NULL (57.1%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `mart.mart_vendor_performance` | `reason_warehouse_shortage` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `reason_quality_reject` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `reason_weather_carrier_delay` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `reason_delivery_missed` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `dsd_deliveries_on_inactive_schedule` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `mart.mart_vendor_performance` | `money_unrecovered` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `snapshot.snap_employees` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `snapshot.snap_employees` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `snapshot.snap_employees` | `termination_date` | date | nullable_by_design | nullable date/time attribute: 150 of 158 rows NULL (94.9%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `snapshot.snap_pos_coupons` | `code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `snapshot.snap_pos_coupons` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `snapshot.snap_pos_coupons` | `discount_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `snapshot.snap_pos_coupons` | `min_purchase` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `snapshot.snap_pos_coupons` | `department_name` | text | nullable_by_design | optional text attribute: 226 of 347 rows NULL (65.1%) on test/107 — null carries 'not set' |
| `snapshot.snap_pos_coupons` | `max_uses` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `snapshot.snap_pos_coupons` | `valid_from` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `snapshot.snap_pos_coupons` | `valid_until` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `snapshot.snap_pos_loyalty_members` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `snapshot.snap_pos_loyalty_members` | `points_at_change` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_employees` | `first_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_employees` | `last_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_employees` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_employees` | `email` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_employees` | `termination_date` | date | nullable_by_design | nullable date/time attribute: 142 of 150 rows NULL (94.7%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_employees` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_employees` | `hourly_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_employees` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_fulfillment_orders` | `assigned_to` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_fulfillment_orders` | `assigned_to_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_fulfillment_orders` | `started_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 17 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_fulfillment_orders` | `completed_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 19 of 5523 rows NULL (0.3%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_fulfillment_orders` | `hours_to_fulfill` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_hr_schedules` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_deliveries` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_dsd_deliveries` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_dsd_deliveries` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_deliveries` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_deliveries` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_delivery_items` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_dsd_delivery_items` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_dsd_delivery_items` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_dsd_delivery_items` | `category` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `staging.stg_inv_dsd_delivery_items` | `line_total_gap` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_dsd_delivery_items` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_delivery_items` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_dsd_delivery_items` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_products` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_products` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_products` | `reorder_point` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_products` | `reorder_qty` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_products` | `lead_time_days` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_receipt_items` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_receipt_items` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_receipts` | `supplier_name` | text | nullable_by_design | typed NULL by design: the verisim inv.receipts payload carries no supplier_name key (stg_inv_receipts.sql header; 0 of 4826 non-null on test/107) |
| `staging.stg_inv_receipts` | `supplier_id` | text | nullable_by_design | typed NULL by design: the verisim inv.receipts payload carries no supplier_id key (stg_inv_receipts.sql header; retired source probe t_8fd2e8ae) — vendor resolves via receipt_items -> stg_inv_products.supplier_id |
| `staging.stg_inv_receipts` | `po_number` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_receipts` | `line_items` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_receipts` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_short_ship_events` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_short_ship_events` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_short_ship_events` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_short_ship_events` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_short_ship_events` | `recoverable_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_short_ship_events` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_short_ship_events` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_short_ship_events` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_shrinkage_events` | `estimated_value_lost` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_shrinkage_events` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_sku_demand_daily` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_sku_demand_daily` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_sku_demand_daily` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_sku_demand_daily` | `lost_unit_rate` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_sku_demand_daily` | `lost_value_per_requested_unit` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_sku_demand_daily` | `last_updated` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `staging.stg_inv_sku_demand_daily` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_stock_levels` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stock_levels` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stock_levels` | `reorder_point` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_stock_levels` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stock_levels` | `last_updated` | timestamp with time zone | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `staging.stg_inv_stock_levels` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_stockout_events` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stockout_events` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stockout_events` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_stockout_events` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_credit_memos` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_credit_memos` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_credit_memos` | `category` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `staging.stg_inv_supplier_credit_memos` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_credit_memos` | `resolved_by` | text | nullable_by_design | optional text attribute: 5648 of 5996 rows NULL (94.2%) on test/107 — null carries 'not set' |
| `staging.stg_inv_supplier_credit_memos` | `days_to_claim_deadline` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `submitted_date` | date | nullable_by_design | nullable date/time attribute: 6 of 6167 rows NULL (0.1%) on test/107 — absent by design on expired/written_off memos (settled without payment), per source CHECK credit_terminal_has_no_vendor_resolution; the pair / status relation is asserted by assert_credit_memo_timeline_is_coherent.sql |
| `staging.stg_inv_supplier_credit_memos` | `days_to_resolve` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `days_to_submit` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `credit_window_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `recoverable_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `unrecovered_amount` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_supplier_credit_memos` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_credit_memos` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_credit_memos` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_delivery_schedules` | `supplier_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_delivery_schedules` | `supplier_code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_delivery_schedules` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_inv_supplier_delivery_schedules` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_delivery_schedules` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_supplier_delivery_schedules` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_suppliers` | `credit_settle_mean_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_suppliers` | `credit_settle_stddev_days` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_inv_suppliers` | `source_relation_available` | boolean | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_suppliers` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_inv_suppliers` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_locations` | `address` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_locations` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_locations` | `state` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `staging.stg_locations` | `zip` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_locations` | `phone` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_locations` | `store_sqft` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_locations` | `num_aisles` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_locations` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_online_order_events` | `note` | text | nullable_by_design | optional text attribute: 14273 of 43449 rows NULL (32.9%) on test/107 — null carries 'not set' |
| `staging.stg_online_order_events` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_online_order_items` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_online_orders` | `order_number` | bigint | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_online_orders` | `pickup_window_start` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 4472 of 8060 rows NULL (55.5%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_online_orders` | `pickup_window_end` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 4472 of 8060 rows NULL (55.5%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_online_orders` | `promised_delivery_dt` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 3588 of 8060 rows NULL (44.5%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_online_orders` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_ordering_store_order_items` | `quantity_approved` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_ordering_store_orders` | `created_by` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_ordering_store_orders` | `requested_delivery_dt` | date | derived_no_invariant | derived/summary date (first/last/as-of/validity window) whose absence is a real state when no underlying event exists |
| `staging.stg_ordering_store_orders` | `approved_by` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_ordering_store_orders` | `notes` | text | free_text_dimension | optional free-text notes (source allows NULL; 100% NULL on test/107) — no domain or key invariant |
| `staging.stg_ordering_store_orders` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_combo_deals` | `deal_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_combo_deals` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_combo_deals` | `trigger_department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_coupons` | `code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_coupons` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_coupons` | `discount_value` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_coupons` | `min_purchase` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_coupons` | `department_name` | text | nullable_by_design | optional text attribute: 4 of 8 rows NULL (50.0%) on test/107 — null carries 'not set' |
| `staging.stg_pos_coupons` | `max_uses` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_customers` | `_extract_source` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_departments` | `code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_departments` | `is_active` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_loyalty_members` | `first_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_loyalty_members` | `last_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_loyalty_members` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_loyalty_members` | `points_balance` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_loyalty_point_transactions` | `reason` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_loyalty_point_transactions` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_price_history` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_products` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_products` | `brand` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_products` | `department_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_products` | `subcategory` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_products` | `unit_size` | text | nullable_by_design | optional text attribute: 43 of 495 rows NULL (8.7%) on test/107 — null carries 'not set' |
| `staging.stg_pos_products` | `unit_margin` | numeric | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_products` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_return_items` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_returns` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pos_transaction_items` | `product_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_transaction_items` | `category` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pos_transactions` | `day_of_week` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_transactions` | `hour_of_day` | integer | derived_no_invariant | computed numeric value with no bounded domain (ratios/scores/deltas can change sign or have no floor); column_profile tracks degeneracy |
| `staging.stg_pos_transactions` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pricing_ad_items` | `created_at` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_pricing_ad_items` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_pricing_weekly_ads` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_timeclock_events` | `notes` | text | free_text_dimension | optional free-text notes (source allows NULL; 100% NULL on test/107) — no domain or key invariant |
| `staging.stg_timeclock_events` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_transport_loads` | `arrived_at` | timestamp with time zone | nullable_by_design | nullable date/time attribute: 308 of 5167 rows NULL (6.0%) on test/107 — absence is a real state (open/uncompleted/optional) |
| `staging.stg_transport_loads` | `license_plate` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_loads` | `driver` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_loads` | `from_warehouse` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_loads` | `to_store` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_loads` | `_extracted_at` | text | provenance_audit | loader provenance / branch-flavour column written by the ingest or the model's degraded-branch switch, not a business attribute |
| `staging.stg_transport_trucks` | `make` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_trucks` | `model` | text | free_text_dimension | open text dimension/enum without a closed source contract (measured distinct values are a dimension, not a domain) |
| `staging.stg_transport_trucks` | `year` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_trucks` | `capacity_pallets` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_transport_trucks` | `is_active` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |

## Reproduce / refresh

```
python3 airflow/dags/tests/test_dbt_test_coverage.py            # the gate (every project)
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/grocery
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/grocery --write-report docs/dbt-test-coverage.md
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/grocery --refresh --host 192.168.3.7   # re-measure the inventory (needs the EDW)
```

