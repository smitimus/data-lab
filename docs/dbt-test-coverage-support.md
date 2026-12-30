# dbt test coverage — support project

Generated from `airflow/dbt/support/coverage/column_inventory.json` + `airflow/dbt/support/coverage/exemptions.json` and the project's YAML/singular tests by `airflow/dags/tests/test_dbt_test_coverage.py --write-report`.

Measured: 2026-12-30 against test/107 (192.168.3.7) EDW (slot tree `0ba1049`; 0ba1049 is Gitea main at measurement time (t_7838aae3 added the inbound-only voice columns); the other 19 relations are carried from the 2026-12-29 measurement (slot_tree 9999f2e) and were not touched by this card).

## Totals

| metric | value |
|---|---|
| relations (models + snapshots) | 20 |
| columns | 402 |
| tested | 318 (79.1%) |
| untested, with recorded reason | 84 (20.9%) |
| &nbsp;&nbsp;reason `free_text_dimension` | 36 |
| &nbsp;&nbsp;reason `nullable_by_design` | 32 |
| &nbsp;&nbsp;reason `provenance_audit` | 14 |
| &nbsp;&nbsp;reason `derived_no_invariant` | 2 |

Policy: a column is tested when a generic test targets it (column-level, or model-level with `column_name`), or a singular test refs its model and names the column. A compound uniqueness test covers the relation grain. Every untested column has an entry in `coverage/exemptions.json`; `test_dbt_test_coverage.py` fails when one is missing, has an unknown class, lacks its measured basis, or is stale.

## Reason classes

- `nullable_by_design` — measured NULL rows carry meaning (optional attribute / absent parent / open state); validated against inventory nulls > 0
- `free_text_dimension` — open text dimension (names, codes, free text) with no key or enum contract; validated: text-typed column
- `derived_no_invariant` — derived/computed value with no bounded domain (ratio/score/span/as-of date); validated: numeric/date/boolean column
- `provenance_audit` — loader provenance/branch-flavour column written by the ingest or the model's degraded branch, not a business attribute; validated: known column name

## Coverage per relation

| relation | columns | tested | covered by tests |
|---|---|---|---|
| `intermediate.int_support_interactions` | 26 | 19 | 73% |
| `mart.mart_support_agent_scorecard` | 34 | 30 | 88% |
| `mart.mart_support_snps_trend` | 20 | 20 | 100% |
| `mart.mart_support_ticket_sla` | 31 | 31 | 100% |
| `mart.mart_support_training_compliance` | 30 | 19 | 63% |
| `mart.mart_support_voice_service_level` | 37 | 36 | 97% |
| `staging.stg_support_categories` | 7 | 5 | 71% |
| `staging.stg_support_chat_messages` | 11 | 9 | 82% |
| `staging.stg_support_chat_sessions` | 22 | 18 | 82% |
| `staging.stg_support_customers` | 10 | 5 | 50% |
| `staging.stg_support_hr_employees` | 18 | 10 | 56% |
| `staging.stg_support_hr_locations` | 13 | 7 | 54% |
| `staging.stg_support_queues` | 8 | 5 | 62% |
| `staging.stg_support_surveys` | 20 | 13 | 65% |
| `staging.stg_support_ticket_actions` | 11 | 8 | 73% |
| `staging.stg_support_ticket_comments` | 10 | 8 | 80% |
| `staging.stg_support_tickets` | 31 | 25 | 81% |
| `staging.stg_support_training_assignments` | 23 | 20 | 87% |
| `staging.stg_support_training_courses` | 10 | 7 | 70% |
| `staging.stg_support_voice_calls` | 30 | 23 | 77% |

## Untested columns and their reasons

| relation | column | type | class | reason |
|---|---|---|---|---|
| `intermediate.int_support_interactions` | `customer_id` | uuid | nullable_by_design | nullable uuid attribute: 9469 of 68849 rows NULL (13.8%) on test/107 — NULL for an unidentified contact (voice/chat without a known customer) |
| `intermediate.int_support_interactions` | `response_seconds` | numeric | nullable_by_design | nullable numeric attribute: 3801 of 68849 rows NULL (5.5%) on test/107 — NULL when nobody responded (never coalesced to 0) |
| `intermediate.int_support_interactions` | `handle_seconds` | numeric | nullable_by_design | nullable numeric attribute: 2740 of 68849 rows NULL (4.0%) on test/107 — NULL for an open interaction not yet resolved/closed |
| `intermediate.int_support_interactions` | `hold_seconds` | double precision | nullable_by_design | nullable double attribute: 31003 of 68849 rows NULL (45.0%) on test/107 — NULL for ticket and chat interactions (voice-only field, typed NULL in the union) |
| `intermediate.int_support_interactions` | `touch_count` | integer | nullable_by_design | nullable integer attribute: 49838 of 68849 rows NULL (72.4%) on test/107 — NULL for voice and chat interactions (ticket-only column) |
| `intermediate.int_support_interactions` | `reopen_count` | integer | nullable_by_design | nullable integer attribute: 49838 of 68849 rows NULL (72.4%) on test/107 — NULL for voice and chat interactions (ticket-only column) |
| `intermediate.int_support_interactions` | `scenario_tag` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_agent_scorecard` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_agent_scorecard` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_agent_scorecard` | `location_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_agent_scorecard` | `handle_seconds_vs_typical` | numeric | derived_no_invariant | computed numeric value with no bounded domain: avg minus median handle seconds; a peer delta can be negative and has no floor; column_profile tracks degeneracy |
| `mart.mart_support_training_compliance` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_training_compliance` | `course_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_training_compliance` | `target_departments` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `mart.mart_support_training_compliance` | `assignment_id` | uuid | nullable_by_design | nullable uuid attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when the agent has no assignment row (not_assigned) |
| `mart.mart_support_training_compliance` | `assigned_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when has_assignment is false |
| `mart.mart_support_training_compliance` | `due_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when has_assignment is false |
| `mart.mart_support_training_compliance` | `started_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when the assignment was never started |
| `mart.mart_support_training_compliance` | `completed_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when the assignment is not completed |
| `mart.mart_support_training_compliance` | `passed` | boolean | nullable_by_design | nullable boolean attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when has_assignment is false (no score to judge) |
| `mart.mart_support_training_compliance` | `completed_late` | boolean | nullable_by_design | nullable boolean attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when has_assignment is false |
| `mart.mart_support_training_compliance` | `is_compliant` | boolean | nullable_by_design | nullable boolean attribute: 37 of 349 rows NULL (10.6%) on test/107 — NULL when has_assignment is false; true/false otherwise |
| `mart.mart_support_voice_service_level` | `avg_answer_minus_queue_wait_seconds` | numeric | derived_no_invariant | computed numeric value with no bounded domain: avg answer time minus source queue-wait; a measurement delta with no bounded domain; column_profile tracks degeneracy |
| `staging.stg_support_categories` | `category_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_categories` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_chat_messages` | `body` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_chat_messages` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_chat_sessions` | `first_response_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 1219 of 12011 rows NULL (10.1%) on test/107 — NULL when the session was abandoned while waiting or never answered |
| `staging.stg_support_chat_sessions` | `scenario_tag` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_chat_sessions` | `first_response_seconds` | numeric | nullable_by_design | nullable numeric attribute: 1219 of 12011 rows NULL (10.1%) on test/107 — NULL when first_response_dt is NULL (session never answered) |
| `staging.stg_support_chat_sessions` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_customers` | `first_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_customers` | `last_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_customers` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_customers` | `phone` | text | nullable_by_design | nullable text attribute: 4774 of 16681 rows NULL (28.6%) on test/107 — optional contact number, absent on the rows that have none |
| `staging.stg_support_customers` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_hr_employees` | `first_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_employees` | `last_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_employees` | `full_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_employees` | `termination_date` | date | nullable_by_design | nullable date attribute: 137 of 145 rows NULL (94.5%) on test/107 — NULL while the employee is active (only terminated staff carry a date) |
| `staging.stg_support_hr_employees` | `job_title` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_employees` | `skill_groups` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_employees` | `skill_groups_clean` | text | nullable_by_design | nullable text attribute: 14 of 145 rows NULL (9.7%) on test/107 — NULL where skill_groups is blank (agent has no qualified queue) |
| `staging.stg_support_hr_employees` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_hr_locations` | `address` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_locations` | `city` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_locations` | `state` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_locations` | `zip` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_locations` | `phone` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_hr_locations` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_queues` | `queue_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_queues` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_queues` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_surveys` | `customer_id` | uuid | nullable_by_design | nullable uuid attribute: 8525 of 61526 rows NULL (13.9%) on test/107 — NULL for survey rows with no attributed customer |
| `staging.stg_support_surveys` | `agent_id` | uuid | nullable_by_design | nullable uuid attribute: 3444 of 61526 rows NULL (5.6%) on test/107 — NULL for survey rows with no attributed agent |
| `staging.stg_support_surveys` | `responded_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 42687 of 61526 rows NULL (69.4%) on test/107 — NULL for a sent-and-never-answered survey (is_complete false) |
| `staging.stg_support_surveys` | `reason_tag` | text | nullable_by_design | nullable text attribute: 42687 of 61526 rows NULL (69.4%) on test/107 — NULL for an unanswered survey |
| `staging.stg_support_surveys` | `verbatim` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_surveys` | `response_seconds` | numeric | nullable_by_design | nullable numeric attribute: 42687 of 61526 rows NULL (69.4%) on test/107 — NULL while responded_dt is NULL (unanswered survey) |
| `staging.stg_support_surveys` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_ticket_actions` | `from_value` | text | nullable_by_design | nullable text attribute: 43150 of 3330370 rows NULL (1.3%) on test/107 — NULL when the action has no previous value (e.g. created) |
| `staging.stg_support_ticket_actions` | `to_value` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_ticket_actions` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_ticket_comments` | `body` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_ticket_comments` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_tickets` | `subject` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_tickets` | `description` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_tickets` | `resolved_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 116 of 19042 rows NULL (0.6%) on test/107 — NULL while the ticket is open/unresolved |
| `staging.stg_support_tickets` | `closed_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 3380 of 19042 rows NULL (17.8%) on test/107 — NULL until the ticket is closed |
| `staging.stg_support_tickets` | `scenario_tag` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_tickets` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_training_assignments` | `course_code` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_training_assignments` | `course_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_training_assignments` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_training_courses` | `course_name` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_training_courses` | `target_departments` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_training_courses` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |
| `staging.stg_support_voice_calls` | `customer_id` | uuid | nullable_by_design | nullable uuid attribute: 9491 of 37922 rows NULL (25.0%) on test/107 — NULL when the caller was not identified as a known customer |
| `staging.stg_support_voice_calls` | `transferred_to_queue_id` | uuid | nullable_by_design | nullable uuid attribute: 32914 of 37922 rows NULL (86.8%) on test/107 — NULL when the call was never transferred |
| `staging.stg_support_voice_calls` | `ring_dt` | timestamp without time zone | nullable_by_design | nullable timestamp attribute: 2587 of 37922 rows NULL (6.8%) on test/107 — NULL when the call never rang (abandoned before connect) |
| `staging.stg_support_voice_calls` | `recording_url` | text | nullable_by_design | nullable text attribute: 17605 of 37922 rows NULL (46.4%) on test/107 — NULL when no recording exists for the call |
| `staging.stg_support_voice_calls` | `scenario_tag` | text | free_text_dimension | free-text / dimension attribute with an open domain and no key or enum contract; no single-column invariant to assert |
| `staging.stg_support_voice_calls` | `handle_seconds` | numeric | nullable_by_design | nullable numeric attribute: 2587 of 37922 rows NULL (6.8%) on test/107 — NULL when the call was never connected (abandoned) |
| `staging.stg_support_voice_calls` | `_extracted_at` | timestamp without time zone | provenance_audit | loader provenance column written by the ingest (_sdc_extracted_at), not a business attribute |

## Reproduce / refresh

```
python3 airflow/dags/tests/test_dbt_test_coverage.py            # the gate (every project)
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/support
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/support --write-report docs/dbt-test-coverage-support.md
python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/support --refresh --host 192.168.3.7   # re-measure the inventory (needs the EDW)
```

