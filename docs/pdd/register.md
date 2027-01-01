# PDD register — data-lab

Updated: 2026-12-30 | Owner: data-dev | Doctrine: prime-development-directives v0.2

Audit basis: read-only audit of Gitea `admin/data-lab` main `77c8d5b` (worktree `~/mirror/wt/t_6f6ca900`), with live
checks on slot `test/107` (192.168.3.7, tree `23e93abe` — one docs-only commit behind main, `global.env` dirty as
carried). `--verify` ran 2026-12-29 12:18–12:29 EST on 107 under a 2 h slot lease (taken 12:17, released 12:34).
No stack was restarted, wiped or reseeded; no live data was written. All dates are America/New_York.

**Update 2026-12-29 14:15 EST — DEF-05 landed (`3522ad7`).** 107 tree refreshed `ba691bd2 → 3522ad7`
(`refresh-slot-tree.sh`, `global.env` unchanged), `--verify` re-run 14:07:34–14:15:24 EST under a
slot lease (taken 14:07, released 14:20): `OVERALL: PASS — e2e full cycle clean` (32 PASS, 0 FAIL),
8d 9/9 controls PASS. No stack was restarted, wiped or reseeded; no live data was written.

**Update 2026-12-29 14:45 EST — DEF-06 landed (`9999f2e`).** 107 tree refreshed `3522ad7 → 9999f2e`
(`refresh-slot-tree.sh`, `global.env` sha256 unchanged `ab53e06f…`), `--verify` re-run 14:34:17–14:42:52
EST (host log 19:34:17–19:42:52 UTC) under a slot lease (taken 14:33, released 14:46):
`OVERALL: PASS — e2e full cycle clean` (39 PASS, 0 FAIL), phase 8c 12 PASS lines — all ten surfaces
(`homepage (200)`, `cloudbeaver (200)`, `dockhand (200)`, `objectstore (200)`, `marmot (200)` plus the
original five), `PASS  supported web surfaces (10/10 endpoints answered)`, `PASS  marmot catalog ready
(health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)` — and 8d 9/9
controls PASS. No stack was restarted, wiped or reseeded; no live data was written.

**Update 2026-12-29 14:50 EST — DEF-07 landed (`bfc2ae9`).** `docs/RETENTION.md:18` mart row corrected
from `47 tables` to 53 tables: 48 grocery (47 `mart_*` models + `metricflow_time_spine`) plus 5
`mart_support_*`. Re-measured: `ls airflow/dbt/grocery/models/marts/*.sql | wc -l` = 48 (47
`mart_*.sql` + `metricflow_time_spine.sql`), `ls airflow/dbt/support/models/marts/*.sql | wc -l` = 5,
test/107 `information_schema.tables` schema `mart` = 53 (48 grocery + 5 `mart_support_*`); no other
`docs/RETENTION.md` line carried the stale 47 (`:1342` `48/48` is an unrelated dev/106 test count).
Guards: `test-docs-gate.sh` 27 passed, 0 failed; `test_manifest_vs_docs.py --project airflow/dbt/grocery`
22 passed, 0 failed. Docs-only; no slot change, no restart, wipe or reseed.

**Update 2026-12-29 16:48 EST — t_e4e8d1ef landed (`64501c8`).** dbt column test coverage for grocery:
101 relations (98 models + 3 snapshots) / 1,645 columns — **1,052 tested (64.0%)**, up from 665; **448
new tests** (not_null 130, range/expression 193, accepted_values 55, documented-grain compound-unique 37,
relationships 27, unique 6); the 593 columns left untested each carry a recorded reason validated by the
new static gate `airflow/dags/tests/test_dbt_test_coverage.py` (1,746 checks, wired into `run_all.py`
static tier = 14 static / 39 registered, blocks CI) — report in `docs/dbt-test-coverage.md`, policy in
`airflow/dbt/grocery/coverage/exemptions.json` + `column_inventory.json`. Validation: live `dbt test`
over a worker copy of the tree against the grocery EDW — `Done. PASS=1405 WARN=6 ERROR=0 SKIP=0 NO-OP=0
TOTAL=1411` (the 6 warns are pre-existing warn-tier tests); CI fixture build `bash ci/dbt-build-ci.sh` in
airflow-worker against scratch DB `grocery_ci` — `Done. PASS=1511 WARN=1 ERROR=0 SKIP=0 NO-OP=7
TOTAL=1519`, `== dbt build PASSED` rc 0; removal probe deleting the added `accepted_values` on
`stg_pos_coupons.coupon_type` in a copy makes the gate exit 1 naming that column. DEF-08 fixed: stale
YAML column name `mart_vendor_performance.source_relation_available` → `suppliers_source_available`. No
slot tree change, no restart/wipe/reseed; the CI-fixture validation created scratch database `grocery_ci`
on 107's postgres and left it in place (drop with `psql drop database grocery_ci`).

**Update 2026-12-29 17:05 EST — t_43ea9c1b landed (`1997588`).** dbt column test coverage extended to
the support project (`airflow/dbt/support/`, 20 relations — 14 staging views + 1 intermediate + 5 marts;
395 columns inventoried from the support EDW relations on test/107, slot tree `9999f2e`, via the
meta-check's `--refresh --host 192.168.3.7` → `{'relations': 20, 'columns': 395}`): **311 tested
(78.7%)**, up from 120 (30.4%); **192 new tests** (not_null 73, range 105 — 101 numeric + 4 date,
accepted_values 11, relationships 2, unique 1); **84 untested-with-reason** (free_text_dimension 36,
nullable_by_design 32, provenance_audit 14, derived_no_invariant 2). Policy `airflow/dbt/support/coverage/exemptions.json`,
inventory `airflow/dbt/support/coverage/column_inventory.json`, report `docs/dbt-test-coverage-support.md`.
The same gate `airflow/dags/tests/test_dbt_test_coverage.py` now checks BOTH projects by default
(`--project` / `DBT_PROJECT` pins one project, `run_all.py` exports `DBT_ROOT`): **`2161 passed, 0 failed`**
(grocery 1,746 + support 415); `run_all.py` static tier **`TOTAL: 14 passed, 0 failed, 0 skipped`**,
**`checks: 2925 passed, 0 failed (from 12 suite(s) that print a tally)`**, `--hermetic` same, registry
still **14 static + 20 worker + 5 live = 39 registered**. Validation live on test/107: support tree copy
in `airflow-worker:/tmp/probe_support_t43/support`, `dbt test --profiles-dir /opt/airflow/dbt
--no-use-colors` → **`Done. PASS=389 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=389`** (2026-12-29 17:02 EST;
the first pass failed 4 date-range tests on `timestamp >= 2000-01-01` unquoted — repaired with
`"'2000-01-01'::timestamp"`); `test_dbt_layer_test_order.py` against the candidate tree 8 passed,
0 failed. Removal probe: deleting the added `accepted_values` on `stg_support_tickets.sentiment` in a
copy → gate rc 1, `FAIL testable column has no test and no recorded reason:
staging.stg_support_tickets.sentiment (text)` (`414 passed, 1 failed`). Also fixed the `psql()` ssh
transport quoting so the documented `--refresh --host` path runs (`-F|` was re-parsed by the remote
shell → `-v: command not found`). No slot tree change, no restart/wipe/reseed; the probe tree is left at
`/tmp/probe_support_t43` in 107's airflow-worker.

**Update 2026-12-29 17:33 EST — t_985605c8 landed (`26f884d`).** Fast verification suite: one
user-facing command, `bash scripts/verify-all.sh` (documented in `README.md` §"Verify a Checkout
(fast, non-destructive)", `e2e-testing/README.md`, `data-tests/README.md`, `ci/README.md`), runs
52 quick, non-destructive, offline checks from a checkout — data-rules contract, dbt column-test
coverage (both projects, in the `dags/tests` static battery), docs gates, contract/structural
checks, credential/pin/seed guards and the 32 offline `e2e-testing/test-*.sh` tree guards — and
prints one `PASS`/`FAIL`/`SKIP` line per check plus a final verdict; exit 0 = PASS, 1 = any
failure, 2 = bad invocation/missing prerequisite. Needs only bash + python3 + PyYAML + git (no
docker, dbt, EDW or slot). Measured on the brain host 17:20:16–17:25:43 EST: **52 checks, 51
PASS / 0 FAIL / 1 SKIP (`column-profile-rules-guard` — no postgres server binaries and no
docker), 5 m 27 s** vs the ~90 min full cycle. Seeded-failure probe: a detached worktree of
`26f884d` with one `why` removed from `data-tests/rules.json` (`allow[0]` `*._sdc_deleted_at`),
run via `bash scripts/verify-all.sh --root <probe>` 17:27:26–17:32:39 EST → exit **1**,
`VERIFY-ALL: FAIL (50 passed, 1 failed, 1 skipped) in 5m 13s`, the failing line `FAIL
data-rules-contract … allow entry without a why: '*._sdc_deleted_at' (rc=1)`; direct
`column_profile.py --validate-rules --rules <mutant>` also rc 1 (`DATA RULES CONTRACT: FAIL (1
problem(s) …)`). New offline data-rules contract: `data-tests/column_profile.py --validate-rules`
(also enforced at load time in a live profile; shipped file: `DATA RULES CONTRACT: PASS (49
allow, 8 must_not_regress entries …)` rc 0) — wired as a new blocking CI step. New CI wiring:
`dbt docs-count guard (blocking)` (`test_manifest_vs_docs.py --project airflow/dbt/grocery`,
previously only run on a slot by `full-cycle.sh --verify` 8a-vi) and `shellcheck -S warning
scripts/verify-all.sh`. Every other verify-all check IS a blocking step of the CI static job
already; conversely, three static-job blocking steps are NOT in verify-all —
`ci/check_manifest_vs_dag_docs.py` and `airflow/dags/tools/check_manifest_matches_files.py`
(need a parsed manifest: `dbt-core` on PATH, no warehouse) and the `shellcheck` step (needs
the `shellcheck` binary) — enumerated in `README.md` §Verify a Checkout. No slot tree change,
no restart, no wipe/reseed, no EDW read or write.

**Update 2026-12-29 18:10 EST — t_985605c8 round 2 (`f82318e`).** Review corrections (docs +
one exit-code fix; no new checks, still 52):
- `data-tests/column_profile.py`: `load_json` now dies exit **2** on `OSError` /
  `JSONDecodeError`, so a malformed `rules.json` honours the documented exit 2 for
  `--validate-rules` (was a traceback, rc 1); probed `--validate-rules --rules <malformed
  JSON>` → `column_profile: cannot read JSON file …: Expecting value` rc **2**, missing file
  rc 2, shipped file still PASS 49 allow / 8 must_not_regress. Knob wording aligned
  everywhere: the three sampling/cap knobs (`sample_above_rows`, `sample_percent`,
  `constant_min_rows`) positive, `future_tolerance_ratio` non-negative (code docstring,
  `README.md`, `ci/README.md`).
- `README.md` §Verify a Checkout + `scripts/verify-all.sh` header: coverage claim qualified
  to the static-job checks needing only `bash`/`python3`+PyYAML/`git`; the not-covered list
  now names both manifest guards (`dbt-core`) and the shellcheck step alongside the
  slot/warehouse set (`ci/check_semantic_columns.py` needs the built marts, not just a
  parsed manifest); "Nothing is written to the tree" replaced by "no tracked file is
  modified; gitignored `__pycache__/` dirs and `e2e-testing/{logs,logs-reset,stub,stub-reset}/`
  outputs are left" (measured: 9 gitignored dirs, `git status --porcelain` empty).
- `e2e-testing/README.md`: repo-root command is `bash scripts/verify-all.sh` (the
  `../scripts/…` form is for cwd `e2e-testing/`). `I-27` line/doc counts refreshed.
- Re-measured on a fresh detached worktree of `f82318e`: clean run exit **0**, 52 check
  lines, **51 PASS / 0 FAIL / 1 SKIP in 5 m 25 s** (`VERIFY-ALL: PASS (51 passed, 0 failed,
  1 skipped) in 5m 25s`); seeded-failure probe (detached worktree, `allow[0].why` removed,
  `--root <probe>`) exit **1**, 52 check lines, **50 passed / 1 failed / 1 skipped in
  5 m 3 s**, `FAIL data-rules-contract … allow entry without a why: '*._sdc_deleted_at'
  (rc=1)`. `bash -n` + `shellcheck -S warning scripts/verify-all.sh` rc 0;
  `test-docs-gate.sh` 27/0; `test_manifest_vs_docs.py --project airflow/dbt/grocery` 22/0;
  `--packages-only` 4/0.

**Update 2026-12-30 — t_c92cbb06 landed (`d60204d`, base `8acb058`).** PDD D2 end-to-end reach map:
`docs/pdd/reach.md` (rendered) ← `docs/pdd/reach-map.yml` (canonical), built by
`scripts/check_reach_map.py`, wired as a blocking CI static step and a `scripts/verify-all.sh`
`reach-map` check (now **54 checks**). It traces every ingested dbt source table (41 grocery +
14 support = 55) → staging → marts / MetricFlow semantic models → Superset dataset →
chart / dashboard tile, plus every dbt mart (52: 47 grocery + 5 support) and served semantic
table (24), validating against the dbt tree (`sources.yml`, SQL `ref()`/`source()` graph,
semantic YAML and `semantic_serve.py` SERVINGS; `--manifest` cross-checks a real dbt
`manifest.json`) and the Superset seed definitions (76 datasets / 137 charts, extracted
offline with `requests` stubbed; measured identical to test/107's live Superset meta DB
2026-12-30 — same 76 datasets, 137 charts, 0 per-dataset count differences). Measured:
**41 of 55 source tables reach a visual, 14 are gaps**; **51 of 76 model rows reach, 25 are
gaps**; **8 gap cards** (`t_3927c122`, `t_7154d311`, `t_28a1142a`, `t_6dbe206b`, `t_94abe5ec`,
`t_474c3b27`, `t_7ace43a5`, `t_4b92c809`) — every gap row names its card id. Check:
`python3 scripts/check_reach_map.py` → `PASS reach-map: 55 sources (41 reach visual, 14 gap);
76 models (25 gap); 76 datasets, 137 charts; 8 gap cards` rc 0; probes (chart link removed
from the map, phantom chart added, a chart renamed in the Superset seed, a gap row stripped
of its card, stale `reach.md`) each fail rc 1 naming the stale reference; `--manifest`
against test/107's grocery + support manifests PASS. `bash scripts/verify-all.sh` at
`d60204d` (base `8acb058`): **54 checks, 53 PASS / 0 FAIL / 1 SKIP in 6m 54s**, `reach-map`
PASS 0.5 s, `docs-counts` 22/0 (after `8acb058` fixed `AGENTS.md` to 59 custom tests,
`t_3eb43232`). No slot change, no restart, no wipe/reseed.

**Update 2026-12-30 — t_3927c122 landed (`c675389`, base `2cd0ec4`), PDD D2 gap closed (1 of 8).** Decision desk
option 1 (chart `mart_vendor_performance` on Supply Chain and fold the DSD line feed into it). `mart_vendor_performance`
now reads `stg_inv_dsd_delivery_items` in a supplier-grain CTE (`dsd_line_rollup`) and publishes `dsd_line_count`,
`dsd_line_product_count`, `dsd_line_units`, `dsd_line_value`, `dsd_avg_unit_cost`, `dsd_line_feed_present`;
`assert_vendor_performance_is_measurable` gains six line-feed branches — `dsd_line_feed_flag_contradiction`,
`dsd_line_products_exceed_lines`, `dsd_lines_without_deliveries`, `dsd_line_units_disagree_with_header`,
`dsd_line_value_disagrees_with_header`, `dsd_avg_unit_cost_mismatch` (header reconciliation where SEMA-24 holds is the
two `*_disagree_with_header` arms) — so all six columns are covered without a new
singular test (custom tests stay 59) and the `dsd_value_delivered` exemption was removed (coverage 1,062/1,654 columns,
`1755 passed, 0 failed`; `docs/dbt-test-coverage.md` regenerated). Superset seed `create_missing_dashboards.py` registers
dataset `mart.mart_vendor_performance` and four dateless `pie` charts on `store_supply_chain` — "Vendor Fill Rate
(Average)", "Vendor On-Time Delivery Rate", "DSD Line Value by Vendor", "Vendor Outstanding Claims"; registry
`fulfillment_supply_chain` and the `superset_store_supply_chain` exposure add `mart_vendor_performance` (27 registry
pairs). Seed inventory **76→77 datasets / 137→141 charts**. Live test/107: mart rebuilt (`dbt run --select
mart_vendor_performance` → `SELECT 7`), singular test PASS, re-seed `superset-setup` exit 0 / 0 `✗`, `verify_seed.sh`
chart-data gate **141/141 charts return rows** (4 new charts 7 rows each), docs floor OK, seeding contract OK, registry
coverage OK (7 dashboards / 27 pairs), dataset metadata OK (50 mart datasets match the EDW column-for-column; 3
EDW-only marts noted). Reach map re-rendered: `PASS reach-map: 55 sources (47 reach visual, 8 gap); 76 models (24 gap);
77 datasets, 141 charts; 7 gap cards` rc 0; `t_3927c122` removed from `gap_cards`. No wipe; support stack untouched.

**Update 2026-12-30 — t_7154d311 landed (`e008a71`, base `8ad3b50`), PDD D2 gap closed (2 of 8).** Decision desk
option 1 (register one dataset and chart the mart with two inventory tiles). `create_missing_dashboards.py` registers
dataset `mart.mart_lost_sales_safety_stock` (`main_dttm_col` `demand_date` — grain is
`(location_id, product_id, demand_date)`) and builds two `bar` tiles on `store_inventory_shrinkage`: "Lost Sales Value
by Location" (`SUM lost_value` by `location_name`) and "Days of Demand Cover by Category" (`AVG days_of_demand_cover`
by `category`). Registry `inventory_shrinkage` (now 28 pairs), the `superset_store_inventory_shrinkage` exposure and
`reporting/DATA_DICTIONARY.md` add the mart; no dbt model or test changed (custom tests stay 59). Seed inventory
**77→78 datasets / 141→143 charts**. Reach map re-rendered: `PASS reach-map: 55 sources (49 reach visual, 6 gap);
76 models (23 gap); 78 datasets, 143 charts; 6 gap cards` rc 0; `t_7154d311` removed from `gap_cards`. Live test/107
(tree refreshed `8ad3b50`→`e008a71`, `global.env` sha256 unchanged `ab53e06f…`; `init.sh --seed-only` resynced the 2
stale `_conf` files; `dbt parse` refreshed the manifest): mart holds 48,999 rows (3 locations, 26 categories,
2026-11-28→2026-12-30); `verify_seed.sh` exit 0 — `superset-setup` exit 0 / 0 `✗` lines, chart-data gate **143/143
charts return rows** (new tiles 3 and 15 rows), docs floor OK (exposures match registry — after the parse; before it
the stale manifest still showed the old exposure), seeding contract OK, registry coverage OK (7 dashboards / 28
pairs), dataset metadata OK (51 mart datasets match the EDW column-for-column; 2 EDW-only marts noted);
`dom-scan.sh 192.168.3.7 store_inventory_shrinkage` → DOM SCAN PASS (8 comps, 0 error tiles). No wipe; support stack
untouched.

**Update 2026-12-30 — t_28a1142a landed (`0316343`, base `e008a71`), PDD D2 gap closed (3 of 8).** Decision desk
option 1 (build the returns mart and chart it with two tiles). Two new dbt marts over the previously unmarted
returns feeds: `mart_returns_analysis` (grain `(return_date, location_id, department_id, category)`; FULL OUTER JOIN of
the day's item-level refunds and the same day/location/department/category's net sales; `refund_rate_pct` is a
same-day activity ratio, NULL without sales — 3,154 rows, 2026-11-15→2026-12-30: 2,443 refund cells + 711 sales-only
cells; returns themselves start 2026-11-28) and `mart_department_returns` (one
row per department, 11 rows; the all-time weighted `refund_rate_pct` + `return_unit_rate_pct` + `restock_rate_pct`
the per-cell ratio cannot give). New singular test `assert_returns_marts_reconcile.sql` (15 SELECT branches: mart totals vs
`stg_pos_return_items` / `stg_pos_transaction_items`, per-department cross-mart agreement, rate identities, no negative
measures; custom tests 59→60, split 24/35→25/35). Column coverage 1,062/1,654 → **1,090/1,682 (64.8%) over 103
relations**; `test_dbt_test_coverage.py --project airflow/dbt/grocery` **1785 passed, 0 failed**; `docs/dbt-test-coverage.md`
regenerated. Superset seed `create_missing_dashboards.py` registers datasets `mart.mart_returns_analysis`
(`main_dttm_col` `return_date`) and `mart.mart_department_returns` (dateless) and builds two tiles on
`store_pos_promotions`: **"Refund Value by Location"** (`bar`, `SUM refund_amount` by `location_name`) and
**"Return Rate by Department"** (`table`, `AVG refund_rate_pct` + `SUM refund_amount` + `SUM net_sales_revenue` by
`department_name` — one row per department makes the AVG the department's own weighted rate). Registry
`pos_promotions` (now 30 pairs), the `superset_store_pos_promotions` exposure and `reporting/DATA_DICTIONARY.md` add
both marts. Seed inventory **78→80 datasets / 143→145 charts**. Reach map re-rendered: `PASS reach-map: 55 sources
(51 reach visual, 4 gap); 78 models (23 gap); 80 datasets, 145 charts; 5 gap cards` rc 0; `t_28a1142a` removed from
`gap_cards`. Live test/107 (tree refreshed `e008a71`→`0316343`, `global.env` sha256 unchanged `ab53e06f…`; `_conf`
resynced; marts built `dbt run --select mart_returns_analysis mart_department_returns` → SELECT 3154 / 11 rows;
`dbt test --select` both marts + the singular test **PASS=51 WARN=0 ERROR=0**; `dbt parse`): `verify_seed.sh` exit 0 —
`superset-setup` exit 0 / 0 `✗` lines, chart-data gate **145/145 charts return rows** (new tiles 3 and 11 rows), docs
floor OK (100 models described; exposures match registry), seeding contract OK, registry coverage OK (7 dashboards /
30 pairs), dataset metadata OK (53 mart datasets match the EDW column-for-column; 2 EDW-only marts noted);
`dom-scan.sh 192.168.3.7 store_pos_promotions` → DOM SCAN PASS (10 comps, 0 error tiles). No wipe; support stack
untouched.

**Update 2026-12-30 — t_6dbe206b landed (`30ada01`, base `36ec0ab`), PDD D2 gap closed (4 of 8).** Decision desk
option 1 (build a household mart and two Loyalty & Retention tiles). The `raw_pos.customers` chain
(`stg_pos_customers` → `int_customer_household`) had no consumer; two marts now aggregate it at disjoint grains — a
ratio averaged over a (segment, household_size) cross-tab would weight each cell equally — so both household
attributes reach a tile: `mart_customer_segment_penetration` (grain one row per `segment`; 6 rows on test/107:
`household_share_pct` 9.6–21.9%, `active_household_pct` 81.0–83.6% (penetration), `spend_share_pct` 11.0–22.7%,
`avg_household_spend`, `avg_basket_value`, `avg_transactions_per_household`, `avg_household_size`,
`avg_loyalty_cards`) and `mart_customer_household_size_profile` (grain one row per `household_size`; 6 rows:
`avg_household_spend` 249.38→510.36 and `avg_transactions_per_household` 3.83→7.88 from size 1→6 while
`avg_basket_value` stays ~64, plus `unprogrammed_people` = sum(household_size − loyalty_member_count), non-negative by
SEMA-14). New singular test `assert_customer_household_marts_reconcile.sql` (`post_marts`; key sets both ways, per-key
totals vs `int_customer_household`, ratio identities, cross-mart totals, empty-dimension-must-be-empty,
`avg_basket_value` NULL iff `transaction_count` = 0; custom tests 60→61, split 25/35→26/35). Column coverage
1,090/1,682 over 103 → **1,115/1,707 over 105 relations (65.3%)**, both new marts 100% covered (13/13, 12/12);
`test_dbt_test_coverage.py --project airflow/dbt/grocery` **1812 passed, 0 failed**; inventory refreshed with
`--refresh --host 192.168.3.7` and its header hand-corrected (the refresh writes placeholder metadata),
`docs/dbt-test-coverage.md` regenerated. Superset seed `create_missing_dashboards.py` registers both datasets
(dateless snapshots — no `main_dttm_col`) and builds two `table` tiles on `store_loyalty_crm`: **"Household
Penetration by Segment"** (`SUM household_count`, `AVG household_share_pct` / `active_household_pct` /
`spend_share_pct` / `avg_household_spend`, `SUM lifetime_spend` by `segment`) and **"Household Value by Household
Size"** (`SUM household_count`, `AVG avg_household_spend` / `avg_basket_value` / `avg_transactions_per_household` /
`avg_loyalty_cards`, `SUM unprogrammed_people` by `household_size`). Registry `loyalty_crm` (now 32 pairs), the
`superset_store_loyalty_crm` exposure and `reporting/DATA_DICTIONARY.md` add both marts. Seed inventory **80→82
datasets / 145→147 charts**. Reach map re-rendered: `PASS reach-map: 55 sources (52 reach visual, 3 gap); 80 models
(23 gap); 82 datasets, 147 charts; 4 gap cards` rc 0; `t_6dbe206b` removed from `gap_cards`. Live test/107 (tree
refreshed `36ec0ab`→`6c7b795`→`30ada01`, `global.env` sha256 unchanged `ab53e06f…`; `init.sh --seed-only` resynced
the 2 stale `_conf` files — `superset_config.py` untouched so no restart; `dbt run --select` both marts → SELECT 6 /
6 rows; `dbt test --select` both marts + the singular test **PASS=48 WARN=0 ERROR=0**): `verify_seed.sh` exit 0 —
`superset-setup` exit 0 / 0 `✗` lines, chart-data gate **147/147 charts return rows** (new tiles 6 and 6 rows), docs
floor OK (102 models described; exposures match registry), seeding contract OK, registry coverage OK (7 dashboards /
32 pairs), dataset metadata OK (55 mart datasets match the EDW column-for-column; 2 EDW-only marts noted);
`dom-scan.sh 192.168.3.7 store_loyalty_crm` → DOM SCAN PASS (10 comps, 0 error tiles). Teeth proof on a scratch
`probe_t6dbe` schema (dropped afterwards): compiled reconciliation SQL returns 0 rows on clean copies, names
`segment_ratio_identity` for a doctored `avg_household_spend`, `size_measure_mismatch` for a doctored
`unprogrammed_people`, and `empty_dimension_fabricated_rows` + both `*_in_mart_without_households` arms for an
emptied intermediate with the marts retained. No wipe; support stack untouched.
**Protected-docs handoff:** the six count claims in the protected `AGENTS.md` + `airflow/dbt/grocery/AGENTS.md` now
stand at **marts 48→52, custom tests 59→61, split 24/35→26/35** (t_28a1142a's 50/60/25/35 plus this card's two
marts and one singular test); `airflow/README.md` updated in the commit. `agents-counts-t_6dbe206b.patch` (sha256
`470ce10c…`, 2 files, 7 lines incl. the unguarded narrative line 471, `git apply --check` clean against `60de4c4`)
is attached to this card and supersedes the counts in `t_bed28cf1`'s patch when that card lands. The gate run with
the two AGENTS.md reads substituted in memory (the protected-file guard blocks writing AGENTS.md even in a scratch
copy) reads **22 passed, 0 failed**; on the landed tip `test_manifest_vs_docs.py` reads **16 passed, 6 failed** until
the patch lands.

**Update 2026-12-30 — t_94abe5ec landed (`f7a46dd` + `d43438b`, base `9141934`), PDD D2 gap closed (5 of 8).**
Decision desk option 1 (build a price-change mart and one Sales, Promotions & Pricing tile).
`raw_pos.price_history` → `stg_pos_price_history` had no consumer since `mart_product_price_elasticity`
was rebuilt on the realised price (`t_75b61c1a` — the old lookup agreed with the till on 0.52% of
product-days). `mart_category_price_changes` (grain one row per product `category`; **26 rows** on
test/107 2026-12-30 from 3,101 staging rows / 495 SKUs: 2,515 change events — 1,193 up, 1,322 down —
plus 91 unchanged records and 495 opening levels; sums reconcile exactly: `sku_count` 495 =
3,101 − 2,515 − 91; mean per-category `avg_abs_change_pct` 1.72, mean `avg_net_change_pct` −0.49).
**The price series is `new_price` ordered by `(changed_at, price_history_id)`, never `old_price`** —
measured at the source `pos.price_history` (verisim) and in staging: the generator's two historical
seeded batches (the midnight-stamped `seed_price_history` points of 2026-11-30 and 2026-12-07, 495
rows each) carry `old_price` = the FOLLOWING, newer point's price (`old_price = lead(new_price)` on
all 495 rows of each batch), so `(new_price − old_price)` is sign-inverted there; the seed walk's
newest point (2026-12-13, the seed day, `days_ago = 0`) carries its OWN `new_price` (`old_price =
new_price` on all 495 rows — `elasticity.py` sets the last point's `old_price` to its own price), so
`(new_price − old_price)` is 0 there, not inverted; realtime rows carry the previous one (`old_price
= lag(new_price)`, 1,623/1,623). No single `old_price` convention holds, so never read it. Filed as
a Verisim card with a linked data-lab follow-up; nothing in this mart depends on the fix. New singular test `assert_category_price_change_mart_reconciles.sql`
(`post_marts`: key sets both ways vs staging ⋈ `stg_pos_products`, every published measure vs an
independent recomputation, the identities `increase+decrease = change_count` and
`recorded_row_count = sku_count + change_count + unchanged_record_count`, the NULL contract on the
step measures, empty-staging-must-be-empty; custom tests 61→62, split 26/35→27/35). Column coverage
1,115/1,707 over 105 → **1,130/1,721 over 106 relations (65.7%)**, the new mart 14/14 covered; one
stale exemption dropped (`staging.stg_pos_products.category` is now named by the singular test);
`test_dbt_test_coverage.py --project airflow/dbt/grocery` **1827 passed, 0 failed**; inventory refreshed
with `--refresh --host 192.168.3.7` and its header hand-corrected, `docs/dbt-test-coverage.md`
regenerated. Superset seed `create_missing_dashboards.py` registers the dateless
`mart.mart_category_price_changes` dataset and builds one `table` tile on `store_pos_promotions`:
**"Price Change Activity by Category"** (`SUM sku_count` / `sku_changed_count` / `change_count` /
`price_increase_count` / `price_decrease_count`, `AVG avg_abs_change_pct` / `avg_net_change_pct` by
`category`). Registry `pos_promotions` (now 33 pairs), the `superset_store_pos_promotions` exposure and
`reporting/DATA_DICTIONARY.md` add the mart; `staging.yml` documents the `old_price` asymmetry. Seed
inventory **82→83 datasets / 147→148 charts**. Reach map re-rendered: `PASS reach-map: 55 sources
(53 reach visual, 2 gap); 81 models (23 gap); 83 datasets, 148 charts; 3 gap cards` rc 0;
`t_94abe5ec` removed from `gap_cards`. Live test/107 (tree refreshed `30ada01`→`9141934`, `global.env`
sha256 unchanged `ab53e06f…`; `_conf/superset/create_missing_dashboards.py` and
`_conf/reporting/registry.yml` resynced — conf-drift 27/27; `dbt run --select mart_category_price_changes`
→ SELECT 26 rows in 2.37 s; `dbt test --select mart_category_price_changes
assert_category_price_change_mart_reconciles` **PASS=22 WARN=0 ERROR=0**): `verify_seed.sh` exit 0 —
`superset-setup` exit 0 / 0 `✗` lines, chart-data gate **148/148 charts return rows** (new tile 26 rows),
docs floor OK (103 models described; exposures match registry), seeding contract OK, registry coverage
OK (7 dashboards / 33 pairs), dataset metadata OK; `verify_dashboard_charts.py --slug store_pos_promotions
--expect "Price Change Activity by Category"` → PASS 26 rows on slice 160 (dataset 88, placed in the
layout as CHART-160); `dom-scan.sh 192.168.3.7 store_pos_promotions` → DOM SCAN PASS (11 comps, 0 error
tiles). Teeth proof on a scratch `probe_t94abe5ec` schema (dropped afterwards): the compiled
reconciliation SQL returns 0 rows on clean copies and reports `change_count` + both identities for a
doctored `change_count`, `sku_changed_count` + `sku_changed_count > sku_count` for a doctored count,
`avg_abs_change_pct` + `step measures NULL…` for a doctored null, `category in staging missing from mart`
for a deleted category row, `category in mart without staging rows` for a fabricated row, and the
`(mart)` degraded row for an emptied staging table. No wipe; support stack untouched.
**Protected-docs handoff:** the six count claims in the protected `AGENTS.md` +
`airflow/dbt/grocery/AGENTS.md` now stand at **marts 48→53, custom tests 59→62, split 24/35→27/35**;
`airflow/README.md` updated in the commit. `agents-counts-t_94abe5ec.patch` (sha256 `af142774…`,
2 files, `git apply --check` clean against `d43438b`) is attached to this card and supersedes the
earlier count patches; the gate run with the two AGENTS.md reads substituted in memory reads
**22 passed, 0 failed**; on the landed tip `test_manifest_vs_docs.py` reads **16 passed, 6 failed**
until the patch lands.

**Update 2026-12-30 — t_474c3b27 landed (`88cf952` + `2dcbd25`, base `25ac3dd`), PDD D2 gap closed (6 of 8).**
Decision desk option 1 (chart category mix and customer value bands on Contact Center Operations).
`raw_support.categories` → `stg_support_categories` and `raw_support.customers` → `stg_support_customers`
had no consumer (reach map gap `t_474c3b27`). Two dateless snapshot marts, one tile set each:

* **`mart_support_category_mix`** — one row per ticket `category_id` with at least one ticket: **30
  rows** on test/107 2026-12-30 from 13,480 categorized tickets (share sums to 100.01 at 2-dp
  rounding, test tolerates 0.05). The ticket fact comes from `int_support_interactions`
  (`interaction_type='ticket'` — a category cut is a TICKET cut, voice/chat keep a typed NULL) and
  joins `stg_support_categories` on `category_id` ONLY: `category_queue_code` is the CATEGORY's home
  queue, measured 1,281 of 13,480 tickets routed to a different queue than their category's home
  queue, so nothing re-attributes a ticket's queue/SLA. `severity` is the category's kind of problem,
  never the ticket's `priority`. An uncategorised ticket is outside the mix, not an "unknown" bucket
  (`support.tickets.category_id` is NULLABLE; 0 of 13,480 NULL today). FCR and reopen use the
  ticket-SLA denominators (all tickets of the category).
* **`mart_support_customer_value`** — one row per source `tier` (4 rows: standard/plus/premium/vip;
  the source's own value segment — lifetime_value overlaps across tiers, standard max 899.23 vs plus
  min 100.05, so no threshold cut is invented). `customer_count` sums to the 18,070 staged
  customers (including the ones who never called — the point of `contact_rate_pct`), 16,105 ever
  contacted, 42,689 ATTRIBUTED contacts, 12,179 repeat customers (≥2 attributed contacts across
  ticket/voice/chat). A voice call with `customer_id` NULL (6,562 of 27,254 voice rows) cannot be
  assigned to any tier and is excluded from `contacts`, never forced into a bucket; the reconciliation
  test holds the identity attributed + unattributed = all staging contacts. Resolution / FCR use
  every attributed contact of the band as the denominator (matching `mart_support_ticket_sla`).

Two `post_marts` singular tests recompute every published column independently from staging +
`stg_support_ticket_actions` (`assert_support_category_mix_reconciles`,
`assert_support_customer_value_reconciles`: key sets both ways, row-level IS DISTINCT FROM,
share-sum and total identities, the unattributed-voice identity, empty-staging-must-be-empty; teeth
proved on a scratch `probe_t474c3b27` schema — dropped afterwards — where a doctored measure, a
deleted mart row and a doctored share each produced the named violation and clean copies 0 rows);
`assert_support_mart_percentages_within_bounds` extended to the 9 new percentage columns; support
custom tests 10→12. Superset seed `create_support_ops_dashboard.py` registers the two dateless
datasets (`mart.mart_support_category_mix` 17 cols, `mart.mart_support_customer_value` 19 cols,
datasets 89/90) and builds three tiles on `support-operations` (id 15): **"Ticket Mix by Category"**
(`table`, 30 rows), **"Support Contacts by Customer Value Band"** (`pie`, 4 rows) and **"Customer
Value Band Profile"** (`table`, 4 rows) — charts 161–163, dashboard 12→15 charts. Seed inventory
**83→85 datasets / 148→151 charts**. Reach map re-rendered: `PASS reach-map: 55 sources (55 reach
visual, 0 gap); 83 models (23 gap); 85 datasets, 151 charts; 2 gap cards` rc 0; `t_474c3b27`
removed from `gap_cards`.
Live test/107: slot tree refreshed `25ac3dd`→`88cf952`→`2dcbd25` (`global.env` sha256 unchanged
`ab53e06f…`, backup `refs/heads/pre-refresh-20261230T223529Z`); `init.sh --seed-only` → `_conf/` 27/27
in step; `dbt run --select path:models/intermediate path:models/marts` **PASS=8** (int 49,251 rows;
category mix 30; customer value 4; the other five marts rebuilt); `dbt test --select
mart_support_category_mix mart_support_customer_value assert_support_category_mix_reconciles
assert_support_customer_value_reconciles assert_support_mart_percentages_within_bounds` **PASS=43
ERROR=0** (3/3 singular pass); `create_support_ops_dashboard.py --require-dashboard` → charts
created **15/15**, dashboard updated (ID=15); `verify_dashboard_charts.py --slug support-operations`
→ **OK every chart on 1 dashboard(s) returns data (15 chart(s))** (new tiles 30 / 4 / 4 rows);
`superset/verify_seed.sh` exit 0 — **every chart on 14 dashboard(s) returns data (151 chart(s))**,
seeding contract OK, docs floor OK (103 models described), registry coverage OK (7 dashboards / 33
pairs); `dom-scan.sh 192.168.3.7 support-operations` → **DOM SCAN: PASS (15 comps, 0 error tiles)**.
Column coverage re-measured (`--refresh --host 192.168.3.7`): **22 relations / 438 columns, 361
tested (82.4%), 77 untested-with-reason** (`free_text_dimension` 35, `nullable_by_design` 26,
`provenance_audit` 14, `derived_no_invariant` 2); `test_dbt_test_coverage.py --project
airflow/dbt/support` **460 passed, 0 failed**; seven exemptions dropped — `staging.stg_support_categories.category_name`
and `staging.stg_support_voice_calls.customer_id` are named by the new singular tests (covered now),
and five `mart_support_training_compliance` assignment-derived columns (`assignment_id`,
`assigned_dt`, `due_dt`, `passed`, `is_compliant`) have **0 NULL rows** on the current population
(359 obligation rows, 0 not_assigned — the source now assigns every active employee each mandatory
course), so their `nullable_by_design` basis is gone; they get conditional not-null tests
`row_condition: "has_assignment"` (`dbt test --select mart_support_training_compliance` **PASS=26**),
which keep the surfaced not_assigned state representable. `docs/dbt-test-coverage-support.md`
regenerated. Docs updated: `airflow/dbt/support/README.md` (layout line 7 marts, 15 charts, the two
marts' load-bearing definitions, category-cut bullet), `airflow/README.md`, `support_complete_pipeline.py`
and `superset/README.md` (dated-mart wording, 15 charts), `e2e-testing/full-cycle.sh` phase 9b
literal 12→15 and `e2e-testing/README.md`, `docs/RETENTION.md` mart row 60 tables (53 grocery = 52
`mart_*` + `metricflow_time_spine` + 7 `mart_support_*`). The mart rebuild also
surfaced one column-profile finding (new vs baseline): `mart_support_ticket_sla.avg_closure_lag_seconds`
is constant 172800 s — every closed ticket carries close − resolve = exactly 48 h (measured 11,645 of
11,645; 186/186 mart rows), so it is accepted in `data-tests/rules.json` with a `why` (53 allow entries,
validate-rules PASS); `data-tests/column_profile.py --host 192.168.3.7 --baseline
data-tests/baseline/test.json` → **102 known, 0 new, 0 resolved** over 214 relations / 3,054 columns.
**Protected-docs handoff:** this card adds
no `AGENTS.md` count claim (support-side), and the grocery count drift already reported by
`t_94abe5ec` (marts 48→53, custom tests 59→62, split 24/35→27/35) is unchanged —
`agents-counts-t_94abe5ec.patch` stays the pending patch; `test_manifest_vs_docs.py --project
airflow/dbt/grocery` reads **16 passed / 6 failed** on the landed tip (support claims all PASS).
No wipe, no ingest re-run, no live table dropped; probe schema created and dropped.

**Update 2026-12-30 — t_7ace43a5 landed (`a1514bd`, base `1969678`), PDD D2 gap closed (7 of 8).**
Decision desk option 1 (chart all three marts as three tiles). The reach map had measured three
built-and-tested marts that reached no Superset chart — `mart_fulfillment_operations` and
`mart_inventory_summary` had a registered dataset with 0 charts, and `mart_labor_cost_as_of` had no
dataset at all. Three `pie` tiles now sit in Row 6 of `data-quality-ops` (id 12, 15→18 charts), no
dbt change:

* **`mart_fulfillment_operations`** (`mart.mart_fulfillment_operations`, dataset 66) →
  **"Fulfillment Status Breakdown"** (`pie`, `COUNT(fulfillment_id)` by `fulfillment_status`) —
  **4 rows** on test/107 (delivered 5,511 / shipped 326 / received 32 / picking 3).
* **`mart_inventory_summary`** (`mart.mart_inventory_summary`, dataset 5, current-state snapshot —
  one row per product per location, `main_dttm_col='last_receipt_dt'`, non-null on 1,215 of 1,485
  rows) →
  **"Stock Status Breakdown"** (`pie`, `COUNT(stock_id)` by `stock_status`) — **3 rows**
  (OK 1,082 / OUT_OF_STOCK 398 / REORDER 5).
* **`mart_labor_cost_as_of`** (`mart.mart_labor_cost_as_of`, **new dataset id 91**, 26 columns,
  `main_dttm_col='scheduled_date'`, registered in `NEW_MARTS`) → **"Labor Cost Rate Basis"**
  (`pie`, `COUNT(employee_id)` by `rate_source`) — **2 rows** (asof 822 / current_only 694). A
  cost/delta metric is NULL on a freshly repopulated slot (every row `current_only`, the snapshot
  holds no history before its first run); the basis mix is the honest read on both states and is
  the column the mart's own description says to filter on.

The stale `create_data_quality_dashboard.py` comment claiming `mart_fulfillment_operations`
"carries no chart on this dashboard but other dashboards plot it over time" is rewritten — no seed
charted it before this commit (the reach map measured 0 charts); the DTTM list also now gives
`mart_labor_cost_as_of` its `scheduled_date`. Seed inventory **85→86 datasets / 151→154 charts**.
Reach map re-rendered: `PASS reach-map: 55 sources (55 reach visual, 0 gap); 83 models (20 gap);
86 datasets, 154 charts; 1 gap cards` rc 0; `t_7ace43a5` removed from `gap_cards`.
Live test/107: slot tree refreshed `1969678`→`a1514bd` (`global.env` sha256 unchanged
`ab53e06f…`, backup `refs/heads/pre-refresh-20261230T225548Z`); `init.sh --seed-only` → `_conf/`
27/27 in step; `superset-setup` exit 0 / 0 `✗` lines → `✓ Registered 'mart.mart_labor_cost_as_of'
(id=91)`, charts 164–166 created, dashboard 12 15→18 charts; `superset/verify_seed.sh` →
**every chart on 14 dashboard(s) returns data (154 chart(s))**, dataset-metadata gate `all 59
dataset(s) in 'mart' match the EDW column-for-column`, seeding contract OK (0 duplicate / 0
unplaced / 0 dangling), registry coverage OK (33 pairs), docs floor OK (103 models described);
`verify_dashboard_charts.py --slug data-quality-ops` → **OK every chart on 1 dashboard(s) returns
data (18 chart(s))** (new tiles 4 / 3 / 2 rows); `dom-scan.sh 192.168.3.7 data-quality-ops` →
**DOM SCAN: PASS (18 comps, 0 error tiles)**. No dbt change, no wipe, no ingest re-run, no live
table dropped. Protected-docs handoff unchanged (`agents-counts-t_94abe5ec.patch` stays the
pending grocery patch; `test_manifest_vs_docs.py --project airflow/dbt/grocery` still 16 passed /
6 failed until it lands; this card adds no `AGENTS.md` count claim).

**Update 2027-01-01 — t_4b92c809 landed (`839a234` + `cb7bb33`, base `f6f054f`), PDD D2 gap closed (8 of 8).**
Decision desk option 1 (chart all 20 served metric tables on their domain dashboards). The reach map
had measured 20 of the 24 served `semantic.metric_*` tables as `gap` — dataset registered, 0 charts.
`superset/create_missing_dashboards.py` now resolves the semantic-schema datasets
(`list_mart_datasets(..., schema="semantic")`; the mart lookup filtered `schema='mart'`, so the
`setup.py` `SEMANTIC_TABLES` datasets were invisible to it) and binds 20 tiles on their domain
dashboards, no dbt change:

* **HR & Labor** (`store_hr_labor`, 16→21 charts): `metric_attendance_rate_month` → "Semantic
  Attendance Rate % (monthly)", `metric_no_show_rate_month` → "Semantic No-Show Rate % (monthly)",
  `metric_schedule_attainment_rate_month` → "Semantic Schedule Attainment Rate (monthly)",
  `metric_labor_cost_variance_month` → "Semantic Labor Cost Variance (monthly)" (all `table`,
  `metric_time__month`), and `metric_ytd_labor_cost_day` → "Semantic YTD Labor Cost (latest)"
  (`big_number_total`).
* **POS & Promotions** (`store_pos_promotions`, 11→18 charts): `metric_avg_transaction_value_month`
  → "Semantic Avg Transaction Value (monthly)", `metric_avg_transaction_value_location_month` →
  "Semantic Avg Transaction Value by Location (monthly)" (`table`, month × `location__city`),
  `metric_discount_rate_pct_month` → "Semantic Discount Rate % (monthly)",
  `metric_gross_margin_pct_location_month` → "Semantic Gross Margin % by Location (monthly)"
  (`table`, month × `location__city`), `metric_mtd_revenue_day` → "Semantic MTD Revenue (daily)"
  (`table`, `metric_time__day`, row_limit 120 — MTD resets monthly, never a MAX big number),
  `metric_revenue_dod_growth_day` → "Semantic Revenue DoD Growth (daily)" (`table`, day series with
  negative deltas), `metric_ytd_revenue_location_day` → "Semantic YTD Revenue by Location (latest)"
  (`table` by `location__city`, MAX per city = its latest YTD).
* **Supply Chain & Fulfillment** (`store_supply_chain`, 15→17 charts):
  `metric_fulfillment_completion_rate_month` → "Semantic Fulfillment Completion Rate % (monthly)"
  (`table`), `metric_ytd_fulfillment_volume_day` → "Semantic YTD Fulfillment Volume (latest)"
  (`big_number_total`).
* **Shrink & Promotions** (`shrink-promotions`, 6→7 charts): `metric_ytd_shrink_value_day` →
  "Semantic YTD Shrink Value (latest)" (`big_number_total`).
* **Loyalty & Retention** (`store_loyalty_crm`, 10→13 charts): `metric_avg_lifetime_value_month` →
  "Semantic Avg Lifetime Value (monthly)", `metric_avg_points_per_member_month` → "Semantic Avg
  Points per Member (monthly)", `metric_avg_loyalty_transaction_value_month` → "Semantic Avg Loyalty
  Transaction Value (monthly)" (all `table`, `metric_time__month`).
* **Transport & Fleet** (`store_transport_fleet`, 8→10 charts): `metric_on_time_delivery_pct_month`
  → "Semantic On-Time Delivery % (monthly)", `metric_transport_completion_rate_month` → "Semantic
  Transport Completion Rate % (monthly)" (both `table`, `metric_time__month`).

Shape rule: a served table is ONE ROW PER MetricFlow group-by (`semantic_serve.py` SERVINGS), so
MAX over a group's single row IS that group's value (and cannot multiply if a group-by column is
later dropped); `table` is a NON_TIME_VIZ, so no `granularity_sqla` is injected. The three YTD
day-grain cumulatives follow the Grocery Overview "Semantic YTD Revenue (latest)" shape — MAX of a
non-decreasing series is the latest value (measured on test/107: 0 drops through 12-31 across
`metric_ytd_labor_cost_day` 31 rows, `metric_ytd_fulfillment_volume_day` 401,
`metric_ytd_shrink_value_day` 397 and `metric_ytd_revenue_location_day` 863 across 3 cities; the
only 2027-01-01 drops are the new-year reset of a YTD cumulative). A semantic dataset that is not
materialised yet (a fresh slot before the serve DAG has run) is a printed `⏳ Skipping …` and not
the `_bind` hard failure, matching `setup.py`'s four Grocery Overview semantic tiles; mart
sections keep the fail-loud rule.

Seed inventory **86 datasets / 154→174 charts**. Reach map re-rendered: `PASS reach-map: 55 sources
(55 reach visual, 0 gap); 83 models (0 gap); 86 datasets, 174 charts; 0 gap cards` rc 0; `t_4b92c809`
removed from `gap_cards` (`gap_cards: {}`). Live test/107: slot tree refreshed
`34f0bdc`→`839a234`→`cb7bb33` (backups refs/heads/pre-refresh-20270101T102554Z and
`…103523Z`; `global.env` sha256 unchanged `ab53e06f…`); `cb7bb33` added the fresh-slot deferral
above and the second `verify_seed.sh` run on it was green again (seed exit 0 / 0 `✗` lines, all 24
semantic charts already present and re-asserted, chart-data gate 174/174).
`init.sh --seed-only` resynced `_conf/` (1 of 27 files differed: `_conf/superset/create_missing_dashboards.py`);
`superset-setup` exit 0 / 0 `✗` lines → charts 167–186 created, dashboards 21 / 18 / 17 / 7 / 13 / 10
charts; `superset/verify_seed.sh` → **every chart on 14 dashboard(s) returns data (174 chart(s))**,
the 20 new tiles 1–76 rows each (0 empty), dataset-metadata gate OK, seeding contract OK (0
duplicate / 0 unplaced / 0 dangling), registry
coverage OK (33 pairs), docs floor OK (103 models); `dom-scan.sh 192.168.3.7 store_hr_labor,store_pos_promotions,store_supply_chain,shrink-promotions,store_loyalty_crm,store_transport_fleet` →
**DOM SCAN: PASS — 6 clean, 0 error tiles** (21 / 18 / 17 / 7 / 13 / 10 comps, 0 errs). Live meta DB:
14 dashboards, 174 charts, 86 datasets, 0 `semantic` datasets without a chart. No wipe, no ingest
re-run, no dbt change, no live table dropped. Protected-docs handoff unchanged (`agents-counts-t_94abe5ec.patch`
stays the pending grocery patch; `test_manifest_vs_docs.py --project airflow/dbt/grocery` still 16 passed /
6 failed until it lands; this card adds no `AGENTS.md` count claim).

## 1. Inventory — what exists

| id | Component | Path | Entry point | State (measured 2026-12-29) |
|---|---|---|---|---|
| I-01 | PostgreSQL EDW (`grocery`) | `postgres/compose.yaml` | `bash start.sh`; container `postgres` | Up 17 h (healthy) on 107. EDW `grocery`: `mart` 60 tables, `staging` 55 views, `semantic` 24 tables, `snapshot` 3, `intermediate` 10, `ops` 6 tables + 1 view, 9 `raw_*` grocery schemas + 5 support-source raw schemas (`information_schema.tables`). Verify: raw 9,634,907 rows; 60/60 mart relations hold rows (measured after t_474c3b27 built mart_support_category_mix (30 rows) and mart_support_customer_value (4 rows) on test/107 2026-12-30). |
| I-02 | Airflow orchestration | `airflow/compose.yaml` | `bash start.sh`; containers `airflow-redis`, `-apiserver`, `-scheduler`, `-dag-processor`, `-worker`, `-triggerer` (+ one-shot `-init`, `-cli`) | Up 17 h (dag-processor 8 h), healthy. 21 DAG modules compile, 19 import clean, 12 unique dag_ids (`python3 ci/lint_dags.py`). Airflow metadata: 12 DAGs, 0 paused; last runs all `success` (`dag_run`, test/107). |
| I-03 | Verisim Grocery source | `verisim-grocery/compose.yaml` | container `verisim-grocery` (:5499 DB, :8010 API, :8501 UI) | Up 2 h (healthy), image 1.3.17 pinned; `health` 200, UI 200 (8c). Verify parity passed for 4 feeds (pos.transactions 104,620 ≤ 104,998; transaction_items 475,154 ≤ 476,831; timeclock.events 9,603 ≤ 9,754; hr.employees 147 ≤ 150). |
| I-04 | Verisim Support source | `verisim-support/compose.yaml` | container `verisim-support` (:5501 DB, :8013 API, :8503 UI) | Up 2 h (healthy), image 1.3.17 pinned; 14 source tables for the support pipeline. README added `61728e9` (DEF-04 fixed); non-destructive commands re-checked on 107 2026-12-29 13:54–13:58 EST. |
| I-05 | Superset BI | `superset/compose.yaml`, seed scripts `superset/*.py` | `superset-setup` one-shot; `bash superset/verify_seed.sh`; UI :8088 | Up 17 h (healthy). Superset DB: 14 dashboards, 174 charts (`slices`), 86 datasets (`tables`: 59 mart + 24 semantic + 3 ops) after the t_4b92c809 re-seed 2027-01-01 (20 new `semantic.metric_*` tiles on 6 domain dashboards; every chart returns rows). 8a checks: datasource_id / query_context all set; registry↔dashboard pairs 33. DOM gate 13/14 dashboards clean (`data-quality-ops` re-measured PASS 18 comps / 0 errs after t_7ace43a5; `support-operations` PASS 15 comps / 0 errs after t_474c3b27); `pipeline-health` 4/5 tiles error (DEF-01). |
| I-06 | CloudBeaver SQL IDE | `cloudbeaver/compose.yaml`, seed `cloudbeaver/seed/` | container `cloudbeaver` :8978 + `csp-cloudbeaver` | `cloudbeaver` Up 14 h; sidecar Up 5 h healthy. Offline seed guard `test-cloudbeaver-seed.sh` PASS. 8c `cloudbeaver :8978/` live check `PASS cloudbeaver (200)` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`). |
| I-07 | Homepage portal | `homepage/compose.yaml` | container `homepage` :80 + `csp-homepage` | Both Up 5 h (healthy). 8c `homepage :80/` live check `PASS homepage (200)` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`). |
| I-08 | dbt Docs | `dbt-docs/compose.yaml` | container `dbt-docs` :8082 + `csp-dbt-docs` | Up 17 h / Up 5 h healthy. README added `61728e9` (DEF-04 fixed); `dbt-docs` itself reports no health status (no healthcheck), `csp-dbt-docs` is the healthy signal. |
| I-09 | Dockhand | `dockhand/compose.yaml` | container `dockhand` :3000 (loopback only) | Up 5 h (healthy). Offline `test-dockhand-loopback.sh` PASS=7. 8c `dockhand :3000/` live check `PASS dockhand (200)` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`). |
| I-10 | Objectstore (RustFS) | `objectstore/compose.yaml`, `docs/rustfs.md` | container `objectstore` :9000 (console 9001), one-shot `objectstore-init` | Up 5 h (healthy). Holds `s3://reports/exec-report/<date>/`. Image pin check (online, host 107) PASS. Battery `test-rustfs-battery.sh` accepted-manual owner gate (DEF-05 fixed `3522ad7`: data-dev runs it on every objectstore pin bump; unblock scheduled docker+boto3 host). 8c `objectstore :9000/health` live check `PASS objectstore (200)` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`). |
| I-11 | Marmot catalog | `marmot/compose.yaml`, `marmot/bootstrap.py` | containers `marmot` :8980 + `marmot-db`; `start.sh` runs `bootstrap.py` | Both Up 17 h (healthy). 8c `marmot_catalog_gate()`: `PASS marmot (200)` + `PASS marmot catalog ready (health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`). |
| I-12 | CSP sidecar proxy | `csp-proxy.py` | `csp-homepage`, `csp-cloudbeaver`, `csp-dbt-docs` sidecars | Sidecars Up 5 h (healthy). CSP checks `test-csp-proxy.py` / `test-airflow-csp.py` run in `full-cycle.sh` phase 8d (DEF-05 fixed `3522ad7`; PASS on 107 2026-12-29 14:15 EST, both `ALL CHECKS PASSED`). Doc: `docs/content-security-policy.md`. |
| I-13 | dbt grocery project | `airflow/dbt/grocery/` (`AGENTS.md`, `dbt_project.yml`, `models/`, `snapshots/`, `tests/`, `macros/`) | Airflow DAG `grocery_dbt` (`schedule=None`, triggered by `grocery_complete_pipeline`) | 41 staging views, 9 intermediate, 47 `mart_*` + `metricflow_time_spine` = 48 mart relations, 3 snapshots, 59 custom tests, 34 semantic YAMLs (28 `sm_*` models + 6 metric files), 7 macros. Latest dbt log (07:06 EST): `Done. PASS=48 … TOTAL=48` and `Done. PASS=443 WARN=0 ERROR=0 … TOTAL=443`. **Column test coverage (t_e4e8d1ef, `64501c8`)**: 101 relations / 1,645 columns — 1,052 tested (64.0%), 593 untested-with-reason (`covered` vs `derived_no_invariant` 258, `free_text_dimension` 236, `nullable_by_design` 58, `provenance_audit` 41); 448 tests added (not_null 130, range 193, accepted_values 55, grain compound-unique 37, relationships 27, unique 6); meta-check `test_dbt_test_coverage.py` static tier; report `docs/dbt-test-coverage.md`, policy `airflow/dbt/grocery/coverage/`. |
| I-14 | dbt support project | `airflow/dbt/support/` (`README.md`, `models/`, `tests/`) | Airflow DAG `support_dbt` (`schedule=None`, triggered by `support_complete_pipeline`) | 14 staging views, 1 intermediate, 7 marts, 12 custom tests; README present. `mart_support_*` 7 relations hold rows; Contact Center Operations dashboard clean in DOM scan (15 comps, 0 errs). **Column test coverage (t_43ea9c1b `1997588`, re-measured by t_474c3b27 on 2026-12-30, then by t_9c85e1bf on 2026-12-30 23:50 EST)**: 22 relations / 438 columns — 361 tested (82.4%), 77 untested-with-reason (`free_text_dimension` 35, `nullable_by_design` 26, `provenance_audit` 14, `derived_no_invariant` 2); t_474c3b27 added the two reconcile singular tests, 5 conditional not-null tests on `mart_support_training_compliance` (`row_condition: has_assignment`, replacing the 5 `nullable_by_design` exemptions whose NULL basis expired), and re-measured `--refresh --host 192.168.3.7` (460 passed, 0 failed); t_9c85e1bf re-ran the full `--refresh --host 192.168.3.7` (460 passed, 0 failed) on slot tree `190e566` after the 23:01 EST support ingest+dbt run (verisim-support 1.3.21; 4 `not_assigned` training-compliance rows now exercise the conditional tests), re-derived all 53 exemption `measured` blocks that had drifted from the inventory (0/77 stale after), hand-corrected the inventory header and noted the `has_assignment` / `not_assigned` semantics in the mart header, README and `data-tests/rules.json`; shared meta-check `test_dbt_test_coverage.py` static tier; report `docs/dbt-test-coverage-support.md`, policy `airflow/dbt/support/coverage/`. |
| I-15 | MetricFlow semantic serve | `airflow/dags/semantic_serve.py`, `airflow/dags/grocery_semantic_serve.py`, `airflow/dags/tools/` | DAG `grocery_semantic_serve` (`schedule=None`; parent `serve` task after `transform`) | 24 `semantic.*` tables in EDW; last run success 07:06 EST. Guard `test_semantic_serve_spec.py` 384 passed, 0 failed. |
| I-16 | Retention | `airflow/dags/grocery_retention.py`, `airflow/dags/tools/apply_retention.py`, `docs/RETENTION.md` | DAG `grocery_retention` (`0 5 * * *`) | Last run success 00:00 EST (17 runs). Policy doc count drift fixed `bfc2ae9` (DEF-07); mart row now 60 tables = 53 grocery (52 `mart_*` + `metricflow_time_spine`) + 7 `mart_support_*` (t_474c3b27). |
| I-17 | Ops volume history | `airflow/dags/grocery_ops_volume.py`, `airflow/dags/tools/record_volume_history.py` | DAG `grocery_ops_volume` (`35 * * * *`) | Last run success 11:35 EST (379 runs). Writes 6 `ops` tables + 1 view. Worker suite `test_ops_volume.py` in 8a-vii PASS. |
| I-18 | Exec report S3 export | `airflow/dags/exec_report_s3_export_dag.py`, `airflow/dags/export_exec_report.py`, `reporting/schedule_exec_report.py` | DAG `exec_report_s3_export` (`0 6 * * *`) | Last run success 2026-12-29 01:00 EST (18 runs). Docs: `reporting/README.md`. |
| I-19 | Airflow metadata maintenance | `airflow/dags/airflow_metadata_maintenance.py`, `docs/metadata-db-retention.md` | DAG `airflow_metadata_maintenance` (`45 3 * * *`) | Last run success 2026-12-28 22:45 EST (17 runs). Live tier guard `test_metadata_version_retention.py` PASS. |
| I-20 | Freshness history | `airflow/dags/grocery_freshness.py` | DAG `grocery_freshness` (`30 */6 * * *`, half an hour off the pipeline tick — t_5cbddf8b) | Last run success 07:00 EST (64 runs). Produces `mart_source_freshness` / `ops.source_freshness_history`; dashboard `pipeline-health` fails in browser (DEF-01). |
| I-21 | Alerting / layer verdict | `airflow/dags/pipeline_alerts.py`, `airflow/dags/layer_verdict.py`, `airflow/dags/pipeline_dag.py` | `on_failure_callback` wired in `build_dag` | Not exercised live (no DAG failure in audit). Worker suites `test_pipeline_alerts.py` / `test_layer_verdict.py` in 8a-vii PASS. Doc: `airflow/README.md` §Failure alerting. |
| I-22 | e2e harness | `e2e-testing/full-cycle.sh` (1,739 lines), `e2e-testing/test-*.sh` / `test-*.py` / `test_*.py` (51), `e2e-testing/dom-scan.sh`, `dom-scan.js`, `lib/`, `fixtures/` | `bash e2e-testing/full-cycle.sh [--verify\|--no-wipe]`; `bash e2e-testing/dom-scan.sh <host>` | `--verify` PASS on 107; DOM gate FAIL exit 1 (DEF-01); 41/51 suites green on brain host, 10 need slot/docker/plugin (D1-14). |
| I-23 | Field-level data suite | `data-tests/column_profile.py`, `data-tests/rules.json` (53 allow, 8 must_not_regress), `data-tests/baseline/test.json`, `data-tests/evidence/` | `python3 data-tests/column_profile.py --host <host>`; e2e phase 8b-iii | Report-only gate: re-profiled 2026-12-30 on 107 after the 1.3.18/1.3.19 re-ingest + dbt (`t_a0a40bb5`) with triaged rules **207 relations / 2,934 columns / 124 findings** (all_null=10, all_zero=18, constant=90, future_dates=6); baseline re-recorded (124 findings, `--baseline` 0 new, 0 resolved); 25 of the audit's 30 findings outside rules.json remain open on 3 Verisim source-gap cards (t_9c9d0639, t_529c17bb, t_b5339905) — t_d7b54aac's 4 voice findings and t_4b597c40's `mart_support_agent_scorecard.department` constant resolved, plus 2 `mart_vendor_performance` all_zero columns cleared by data movement on unchanged grocery 1.3.17 (DEF-02). Rules guard `test-column-profile.sh` PASS 64 assertions on 107 (2026-12-30). **Re-profiled 2026-12-30 06:56–07:19 EST on 107 (`t_e439bddb`) after the delta support re-ingest + mart rebuild: 207 relations / 2,934 columns / 105 findings** (all_null=10, all_zero=16, constant=73, future_dates=6); baseline re-recorded to 105 (20 dropped vs 124, 1 added; `--baseline` 0 new, 0 resolved at the 07:19 snapshot) — the 18 are t_9c9d0639's training findings resolved live by the 1.3.20 source, 2 are `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` all_zero+constant cleared by grocery data movement, and the 1 addition is `mart_support_training_compliance.has_assignment` constant (357/357 true: every mandatory obligation now has an assignment), owned by `t_2d275635`; `mart_support_agent_scorecard.department` stays resolved (agent 2,903 / team_lead 27 of 2,930 rows); 7 of the audit's 30 findings remain open (t_529c17bb, t_b5339905). **Re-verified 2026-12-30 07:59–08:21 EST on 107 (`t_2d275635`)**: full support ingest (`manual_t_2d275635_ingest2_20261230T1300Z`, 15/15 tasks; a first run `manual_t_2d275635_ingest_20261230T1228Z` left 2 orphan `raw_support.ticket_actions` rows — `support_ingest_api` cut defect carded `t_b3f4b7b8`, healed by the second run, orphan count 0) + `support_dbt` (`manual_t_2d275635_dbt2_20261230T1321Z`, 8/8 tasks green after the two `attempts` bounds were relaxed to 0..3 = verisim `training.max_attempts` in the staging + marts YAML); rules.json now **50 allow / 8 must_not_regress** (adds `mart.mart_support_training_compliance.has_assignment` constant-true by construction, 357/357) and the `*.due_dt` why refreshed (onboarding 7 d, scheduled 21 d since verisim-support 1.3.20, qa_finding 5 d; max 2027-01-18 22:39, 445 of 1,783 future-dated assignments); baseline re-recorded to **104 findings** (all_null=10, all_zero=16, constant=72, future_dates=6) — `--baseline` 0 new / 0 resolved / rc=0; `test-column-profile.sh` PASS 64 assertions; the 18 training findings stay resolved live and 7 of the audit's 30 remain open (t_529c17bb, t_b5339905). **Re-verified 2026-12-30 09:35–10:05 EST on 107 (`t_dc83ebe5`, verisim-support 1.3.21 / verisim t_529c17bb)**: the 3 `first_response_dt` findings RESOLVED — `mart.mart_support_ticket_sla.tickets_unanswered` (all_zero + constant) and `staging.stg_support_tickets.has_first_response` (constant). The support source was reset (POST /support/generator/reset WIPE_AND_RESEED, then a generator restart so `seed_all()` re-seeded the training roster before the 30-day backfill; fresh 2026-11-30→2026-12-30, 13,330 tickets, 274 unanswered = 2.06%, 271 resolved-without-response, 0 unanswered with a customer-visible agent comment), the 14 raw_support/raw_voice/raw_chat/raw_survey/raw_training tables TRUNCATEd, and `support_ingest_api` (`manual_t_dc83ebe5_ingest_reset2_20261230T1458Z`, 15/15 tasks, 14 tables reconciled: 8 full + 6 incremental whole-table loads) + `support_dbt` (`manual_t_dc83ebe5_dbt2_20261230T1501Z`, 8/8 tasks) ran green; the 5 named guards PASS (`assert_support_ticket_intervals_not_negative`, `assert_support_answer_times_match_answered`, `assert_support_customer_comments_have_no_employee`, `assert_support_mart_percentages_within_bounds`, `assert_support_resolution_rates_ordered`); live mart `sum(tickets_unanswered)=274`, `count(distinct tickets_unanswered)=9` of 186 rows, `sum(tickets_created)=13,330`, `sum(tickets_resolved)=13,119`, `max(tickets_unanswered)=10`; staging `has_first_response` 13,056 true / 274 false; source `first_response_dt IS NULL` 274 of 13,330. rules.json 50→**52 allow** (adds `mart.mart_support_ticket_sla.reopen_count_mismatch` + `reopen_action_without_count`, 0-by-construction source-contract diagnostic counters — measured 401 reopened tickets, 600 `reopened` actions = sum(reopen_count) 600, 0 mismatches of 13,341 tickets), 8 must_not_regress; baseline re-recorded to **101 findings** (all_null=10, all_zero=15, constant=70, future_dates=6) — 3 dropped vs 104, 0 added; `--baseline` 101 known / 0 new / 0 resolved rc=0; profile 207 relations / 2,935 columns on 107; `test-column-profile.sh` PASS 64 assertions on 107; the 18 t_9c9d0639 training findings remain resolved on the fresh population (359 compliance rows: assignment_status 4 values, attempts 4, trigger_reason 2, completed_late 41, is_compliant 146, is_currently_overdue 8); 4 of the audit's 30 remain open on 1 card (`t_b5339905`). **Re-verified 2026-12-31 00:05–00:10 EST on 107 (`t_57ecfbee`, slot tree 190e566, after t_474c3b27's two new support marts and t_7838aae3's 7 inbound voice columns): `214 relations / 3,054 columns / 102 findings (all_null=10, all_zero=15, constant=71, future_dates=6)`; baseline re-recorded to 102 findings (same key set, 49 entries changed: 45 n + 11 detail values refreshed as data moved) → `--baseline` 102 known, 0 new, 0 resolved rc=0; rules.json 53 allow / 8 must_not_regress (`--validate-rules` PASS). The one finding the 16:58 EST run reported new — `mart.mart_support_ticket_sla.avg_closure_lag_seconds` constant 172800 s — was accepted by design in `1969678` (t_474c3b27) as a dated allow (the source auto-closes every resolved ticket at resolve_dt + 48 h, measured 11,645 of 11,645 closed tickets), so it is now suppressed rather than baselined; 0 new / 0 resolved confirms it. 4 of the audit's 30 remain open on 1 card (`t_b5339905`); gate-flip precondition still unmet.** **Re-verified 2026-12-31 00:30–05:22 EST on 107 (`t_61aead9b`, after the 1.3.22/1.3.23 DSD re-ingest + dbt: ingest 42/42 ×3, dbt marts 900/903 with the 3 not-null `fulfillment_id` failures carded as `t_489e478a`, staging 3 errors carded as `t_2fa53569` / `t_50c1d5ea`; all vendor/DSD guards PASS incl. `assert_dsd_delivery_reconciles_with_items`, `assert_dsd_delivery_items_parent_matches`, `assert_dsd_delivery_lands_on_scheduled_weekday`, `assert_inv_product_supplier_name_matches`, `assert_store_orders_exclude_dsd_vendor_skus` (SEMA-30 epoch scope), `assert_vendor_performance_is_measurable`): **`214 relations / 3,054 columns / 108 findings (all_null=10, all_zero=17, constant=75, future_dates=6)`** at the 05:17 EST profile (marts last rebuilt by the 01:02:41–01:06:07 EST scheduled `grocery_complete_pipeline`); baseline re-recorded **107 → 108** (`mart_vendor_performance.memos_open` all_zero restored, 0 removed; against the 102-finding pre-DSD baseline that is **4 resolved** — the 4 `dsd_delivery_items` supplier_id/supplier_name constants only — and **10 added**: `raw_inv.dsd_delivery_items` 5,131 FreshFields Produce + 84 KeHE Distributors, `staging.stg_inv_dsd_delivery_items` the same, source `inv.dsd_deliveries` FRFP 63 + KEHE 3 on 2026-12-31; the 10 added are **8 day-boundary attendance artifacts** — 7 constant (`int_hr_labor_enriched`, `mart_attendance_summary` and `mart_employee_hours_vs_schedule` `has_complete_pair` / `has_unpaired_events`, plus `mart_attendance_summary.clock_out_count`) and 1 all_zero (`mart_daily_attendance_stats.employees_with_unpaired_events`); the attendance mart window holds closed days only (`max(event_date) = 2026-12-30`, no in-progress day) and at the 00:38–00:53 EST rebuild instant `timeclock.events` held 0 rows for 12-31 (`plan_shift` early punches land 00–05) — source `timeclock.events` now has 11 rows for 12-31 from 01:41 EST and EDW `raw_timeclock.events` is still 0 for 12-31 at the 05:17 EST profile (next ingest 07:00 EST), so these clear/change shape once 12-31's punch stream is ingested — plus **2 for `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap`** (all_zero + constant `0.000`, n=47,545): the demand-ledger vs stockout-event-feed gap (`round(coalesce(event_lost_units, 0) - lost_units, 3)`, `mart_lost_sales_safety_stock.sql:178-179`), whose all-zero state is the healthy reconciled state the model header names; it moved with grocery data movement on 12-30 (`t_e439bddb`) and nothing in `timeclock.events` drives it — a data-movement flicker, not a Verisim gap; `mart_vendor_performance.memos_open` all_zero (n=7, sum 0) is a finding again — it was in the 102 baseline, dropped on the 00:38–00:53 snapshot when an `open` memo was visible in raw, and is back after the 01:06:07 mart rebuild with source `inv.supplier_credit_memos` holding 0 `open` (paid 4,624 / rejected 1,206 / submitted 1,053 / written_off 25) — carried in the 108 baseline; `--baseline` **108 known / 0 new / 0 resolved rc=0** (05:22 EST, no `grocery_complete_pipeline` in flight); `--validate-rules` PASS (53 allow / 8 must_not_regress); 0 of the audit's 30 findings remain open on `t_b5339905` (the 4 dsd findings resolved; SEMA-16 on source now 411 rows from pre-epoch Deli orders, verisim card `t_d51fc2ca`, SEMA-35 12 rows = pre-existing `t_f87dd254`); measured on **test/107**, and because FRFP is retired on both slots the two-vendor state ages out with source retention ~2027-01-28 on 107 / ~2027-01-27 on 109, after which the retained window is KEHE-only and these constants can legitimately reappear on a later 109 profile — t_92b4e8b9 retirement, not a regression of `t_b5339905`; gate-flip `t_fb454381` precondition still unmet (all 108 baseline findings lack a rules.json why; 8b-iii unchanged).** **Re-profiled 2026-12-31 15:15–15:25 EST on 107 (`t_7f6a7c8a`), after the 14:58:00–15:07:21 EST manual `grocery_complete_pipeline` (success; the scheduled 13:00 EST run failed 13:04:22–13:20:28) rebuilt the marts over 12-31's in-progress punch stream (raw_timeclock.events 10,730 rows, max event_dt 2026-12-31 14:53 EST, 248 rows for 12-31): `214 relations / 3,054 columns / 100 findings (all_null=10, all_zero=15, constant=69, future_dates=6)`; baseline re-recorded 108 → 100 (2 added, 10 resolved, 38 entries refreshed in n/detail) → `--baseline` 100 known / 0 new / 0 resolved rc=0 (two runs minutes apart); `--validate-rules` PASS (53 allow / 8 must_not_regress). The 2 added — `mart.mart_daily_attendance_stats.multi_clock_in_count` and `multi_clock_out_count`, `constant` '0' n=102 beside their baselined `all_zero` findings — are NOT an in-progress-day class: both columns were already all-zero across the whole window (sum 0 on all 102 rows; the settled days 11-28..12-30 are 0/0 too), and the added 12-31 day takes the mart from 3 locations x 33 days (n=99) to 3 x 34 (n=102), crossing `constant_min_rows=100` (`column_profile.py:283,321`), so the `constant` rule fires by row-count threshold, not by punch shape. The 10 resolved are in-progress-day transients of the partial 12-31 day, not settled data movement: 8 day-boundary attendance artifacts (`int_hr_labor_enriched` / `mart_attendance_summary` / `mart_employee_hours_vs_schedule` `has_complete_pair` true / `has_unpaired_events` false constants, `mart_attendance_summary.clock_out_count` constant 1, and `mart_daily_attendance_stats.employees_with_unpaired_events` all_zero) now read 2-valued / non-zero because 12-31 in `mart_attendance_summary` holds 92 employee-days with 20 complete pairs and 72 unpaired (clock_out_count 0..1; 12-30/29/28 are 96/96, 101/101, 95/95 paired); the 2 `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` findings (all_zero + constant 0.000, n 47,545→49,002) clear because 4 of 49,002 rows carry a non-zero gap, every one `demand_date = 2026-12-31` (gap -3 Mega Lo Mart #2 BAK-CE5709, -1 DAI-ZI2724, -1 DAI-EH0014, -1 Mega Lo Mart #1 BAK-UY6027), where the demand ledger (demand_last_updated 14:58:43) lags the event feed on the in-progress day — 0 gap on every settled day. All 10 revert when 12-31 closes and the next mart rebuild runs over closed days only (the 01:00–01:06 EST scheduled rebuild precedes the new day's first punch at ~01:41), so a closed-day profile will legitimately show them as 10 new against this mid-day baseline until it is re-recorded on the settled post-12-31 state; gate-flip `t_fb454381` precondition still unmet (100 baseline findings lack a rules.json why; 8b-iii unchanged).** |
| I-24 | CI gate | `.github/workflows/data-lab-ci.yml` (2 jobs), `ci/` (`lint_dags.py`, `check_models_documented.py`, `check_manifest_vs_dag_docs.py`, `dbt-build-ci.sh`, `tests/`) | GitHub Actions on mirror `smitimus/data-lab` | Header records live green at `f4eaf09` (run 46689678866); publish from Gitea is periodic/on demand, so new Gitea commits are not gated until the next sync. Locally ran: lint OK 21/21, models documented OK 98, manifest-vs-docs 22/0 (manifest-vs-DAG docs not runnable here — no dbt). |
| I-25 | Image pins + CVE records | `docs/image-pins.md` (635 lines), `docs/image-pins.lock`, `docs/cve-scan-*.md`, `e2e-testing/verify-image-pins.sh`, `e2e-testing/test-image-pins.sh` | daily pin-drift job (infra cron, 05:45 ET; docs/image-pins.md Cadence) + `bash e2e-testing/verify-image-pins.sh --online --host root@<slot>` | Offline `test-image-pins.sh` PASS 38 cases; online `--host` 107 PASS 62 assertions (12 running-container checks) and 109 PASS 61 assertions (11 running-container checks), all match pins, 1 `.env pin check ok` each. Measured 2026-12-29 19:57 EST at `a581ba6`. |
| I-26 | Install / lifecycle scripts | `install.sh`, `init.sh`, `start.sh`, `stop.sh`, `setup.sh`, `generate-secrets.sh`, `global-env-sync.py`, `scripts/*.sh` | `bash init.sh && bash start.sh`; `bash stop.sh`; `bash setup.sh -y` | Offline guards green in the suite sweep: `test-secret-bootstrap.sh` 137, `test-secret-defaults.sh` 276 (274 at the original sweep + 2 docker-isolation assertions, t_da0c28a0 2026-12-31), `test-start-postgres-gate.sh` 11, `test-init-sh-wipe-guard.sh` 10, `test-secret-rotation-edw-minio.sh` PASS. |
| I-27 | Documentation set | `docs/` (34 `*.md` + `image-pins.lock`), `README.md` (379 lines), `AGENTS.md` (584 lines), component READMEs (15) + `airflow/dbt/support/README.md`, `ci/README.md` | read; `e2e-testing/test-docs-gate.sh`; `python3 airflow/dags/tests/test_manifest_vs_docs.py` | Line/doc counts measured at `d60204d` (t_c92cbb06; were 26 `*.md` / 286 lines at baseline, 28 / 371 at `f82318e`): 34 `*.md` (incl. `docs/pdd/register.md` + `docs/pdd/reach.md`; `reach-map.yml` is YAML), README 379 lines. Docs guards PASS (27/0 and 22/0) and models documented 98/98. Confirmed stale/missing docs: DEF-03, DEF-04, DEF-07 — DEF-03 fixed `b9f0136`, DEF-04 fixed `61728e9`, DEF-07 fixed `bfc2ae9`. |
| I-28 | Fast verification suite | `scripts/verify-all.sh` (data-rules contract `data-tests/column_profile.py --validate-rules`; D2 reach map `scripts/check_reach_map.py`; docs `README.md` §Verify a Checkout, `e2e-testing/README.md`) | `bash scripts/verify-all.sh` (54 checks, ~6.5 min; exit 0 PASS / 1 FAIL / 2 bad invocation) | Measured 2026-12-29 at `26f884d`: exit 0 — 51 PASS / 0 FAIL / 1 SKIP in 5 m 27 s; seeded rules.json probe rc 1; re-measured at `f82318e`: 51 PASS / 0 FAIL / 1 SKIP in 5 m 25 s, probe rc 1 (D1-24). Re-measured at `d60204d` (t_c92cbb06 adds `reach-map`, 54 checks, base `8acb058`): 53 PASS / 0 FAIL / 1 SKIP in 6 m 54 s; `reach-map` PASS 0.5 s. Re-run on prod/109 as root 2026-12-31 (t_da0c28a0, staged clone at `c88828b`, pure-python yaml on PYTHONPATH): NOTE slot host detected, daemon access disabled; 52 PASS / 1 FAIL (`docs-counts`, pre-existing AGENTS.md drift on main) / 1 SKIP in 5 m 1 s, `VERIFY-ALL: FAIL`, exit 1; `e2e/test-full-cycle-guard` PASS 26 cases / 81 assertions, `e2e/test-secret-defaults` PASS 276; `docker inspect` name|Id|StartedAt identical before/after. |

## 2. D1 — test and verify state

| id | Surface | Check / command | Live-data impact | Last run (date) | Result | Notes |
|---|---|---|---|---|---|---|
| D1-01 | Full e2e verify gate | `ssh -i ~/.ssh/hermes_migration root@192.168.3.7 'cd /opt/data-lab && bash e2e-testing/full-cycle.sh --verify'` | read-only on slot | 2026-12-29 12:18–12:29 EST (tree 23e93abe, 30 PASS); 14:34–14:42 EST (tree 9999f2e, 39 PASS) | **pass** — `OVERALL: PASS — e2e full cycle clean` (39 PASS, 0 FAIL at `9999f2e`) | Phases 8a-0/8a/8a-i..vii/8b/8b-ii/8b-iii/8b-iv/8c/8d. 8a-vii `TOTAL: 31 passed, 0 failed, 2 skipped`; 8b-iv `5 passed, 0 failed, 0 skipped`; 8c now 12 PASS lines — all 10 surfaces (`airflow (404)` `superset (302)` `dbt-docs (200)` `verisim-api (200)` `verisim-ui (200)` `homepage (200)` `cloudbeaver (200)` `dockhand (200)` `objectstore (200)` `marmot (200)`), `PASS  supported web surfaces (10/10 endpoints answered)`, `PASS  marmot catalog ready (health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)` (DEF-06 fixed `9999f2e`); 8d 9/9 controls PASS. |
| D1-02 | Full wipe + reseed cycle | `cd /opt/data-lab && bash e2e-testing/full-cycle.sh` | destructive (wipes `_conf/`, reseeds) | not run (2026-12-29) | **not-run** | Forbidden by this card; needs an explicit window and lease. Not a cold-start pass. |
| D1-03 | No-wipe cycle | `cd /opt/data-lab && bash e2e-testing/full-cycle.sh --no-wipe` | mutating (backfill/pipeline/re-seed) | not run (2026-12-29) | **not-run** | Excluded by the read-only constraint; not needed for `--verify`. |
| D1-04 | Source reset cycle | `cd /opt/data-lab && bash e2e-testing/verisim-reset-cycle.sh` (and `--probe`) | destructive to source data (`--probe` is read-only) | not run (2026-12-29) | **not-run** | Destructive path excluded; `--probe` capability check also not run in this audit. Offline control-flow guard `test-verisim-reset-cycle.sh` PASS (5 cases). |
| D1-05 | Browser DOM gate (final gate) | `SUPERSET_PASSWORD=<slot global.env SUPERSET_ADMIN_PASSWORD> bash e2e-testing/dom-scan.sh 192.168.3.7` (from brain host, node 26.13.1, Chromium 159) | read-only HTTP against slot | 2026-12-29 12:30 EST | **fail** — `DOM SCAN: FAIL (exit 1) — 13 clean, 1 with error tiles, 0 wrong page (4 error tile(s) total)` | `pipeline-health`: comps 5, errs 4 (Source Health Now, Freshness Status Mix, Source Age Over Time, Oldest Source Tables); js_errors 500 + 400. DEF-01. Not invoked by `--verify` (`full-cycle.sh:1415-1425` prints the command only). |
| D1-06 | dags/tests battery — static tier (local) | `python3 airflow/dags/tests/run_all.py` and `--hermetic`; `--list` for classification | none (offline) | 2026-12-29 12:20 EST (tree 77c8d5b); re-measured 2026-12-29 16:47 EST (`64501c8`) | **pass** — at 12:20 EST: `TOTAL: 13 passed, 0 failed, 0 skipped`; `checks: 764 passed, 0 failed (from 11 suite(s) that print a tally)`; `--hermetic` same 13/0/0 764. At `64501c8` (t_e4e8d1ef adds `test_dbt_test_coverage.py`): **`TOTAL: 14 passed, 0 failed, 0 skipped`**; **`checks: 2510 passed, 0 failed (from 12 suite(s) that print a tally)`**; `--hermetic` same 14/0/0 2510 | Header: `airflow package: no \| psycopg2: no`; repo tree at `64501c8`. `--list`: **14 static + 20 worker + 5 live = 39 registered**, 0 unclassified, 0 missing. README tier table / checkout output / tier arithmetic updated to these counts (`b9f0136` DEF-03, then `64501c8` t_e4e8d1ef). Re-measured 2026-12-29 17:03 EST (`1997588`, t_43ea9c1b adds support coverage to the same suite): **`TOTAL: 14 passed, 0 failed, 0 skipped`**; **`checks: 2925 passed, 0 failed (from 12 suite(s) that print a tally)`** (`test_dbt_test_coverage.py` 2,161 = grocery 1,746 + support 415); `--hermetic` same 14/0/0 2925. README updated to the new check counts (`1997588`). `--list` unchanged: **14 static + 20 worker + 5 live = 39 registered**. |
| D1-07 | dags/tests battery — static + worker in cycle (8a-vii) | `docker exec -e PYTHONPATH=/opt/airflow/dags -e REQUIRE_SOURCE_CONTRACT=1 airflow-worker python /opt/airflow/dags/tests/run_all.py --tier static --tier worker --skip test_manifest_vs_docs.py --skip test_semantic_serve_spec.py` (run by `--verify` on 107) | read-only on slot (2 repo-tree suites skip in worker) | 2026-12-29 12:22 EST | **pass** — `TOTAL: 31 passed, 0 failed, 2 skipped` | The 2 skips are the repo-tree suites (`test_manifest_vs_docs.py`, `test_semantic_serve_spec.py`); they ran green on the host at D1-06 / D1-10. README 8a-vii example updated to `TOTAL: 31 passed, 0 failed, 2 skipped` (`b9f0136`, DEF-03). |
| D1-08 | dags/tests battery — live tier (8b-iv) | `docker exec -e PYTHONPATH=/opt/airflow/dags airflow-worker python /opt/airflow/dags/tests/run_all.py --tier live` (run by `--verify` on 107) | read-only/self-cleaning scratch schemas on slot | 2026-12-29 12:27 EST | **pass** — `TOTAL: 5 passed, 0 failed, 0 skipped` | Self-cleaning suite per `airflow/README.md`. |
| D1-09 | dbt build + tests (grocery) | Airflow `grocery_complete_pipeline` → `grocery_dbt`; read back `docker exec airflow-worker grep "Done. PASS=" /opt/airflow/dbt/grocery/logs/dbt.log \| tail -2` | mutating (writes EDW) — not re-run | last pipeline run 2026-12-29 07:06 EST | **pass** (observed from log, not re-run) | `Done. PASS=48 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=48` (07:06:07) and `Done. PASS=443 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=443` (07:06:28). Direct `dbt` is not on the brain host PATH; a fresh run would write tables. Docs guard separately 22/0 (D1-10). |
| D1-10 | dbt docs-count guard | `python3 airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery` | none (offline, tree + package lock) | 2026-12-29 12:19 EST | **pass** — `22 passed, 0 failed` | Also ran in `--verify` 8a-vi: `PASS dbt docs counts match the tree`. |
| D1-11 | Docs gate suite | `bash e2e-testing/test-docs-gate.sh` | none (offline) | 2026-12-29 12:26 EST | **pass** — `test-docs-gate.sh: 27 passed, 0 failed` | Part of D1-14 sweep. |
| D1-12 | Field-level column profile (8b-iii) | `python3 data-tests/column_profile.py --host 192.168.3.7` (run as phase 8b-iii by `--verify`) | read-only EDW | 2026-12-30 06:05–06:10 EST (direct profile on 107, `t_a0a40bb5`) | **report-only rc=0 vs re-recorded baseline** — `207 relations / 2934 columns / 124 findings (all_null=10,all_zero=18,constant=90,future_dates=6)` | Baseline compare against `data-tests/baseline/test.json` (key `(rule,table,column)`, `column_profile.py:354-356`): 124 known, **0 new**, 0 resolved after 49 rules.json allow entries and the baseline re-recorded 2026-12-30 (supersedes the 2026-12-29 `5c0cb7a` 131-finding baseline: 7 findings dropped, 0 added — 4 on t_d7b54aac's voice contract, `mart_support_agent_scorecard.department` on t_4b597c40 via the 1.3.19 pin now live on 107, and 2 `mart_vendor_performance` all_zero columns cleared by data movement on grocery 1.3.17). Of the audit-time 69 new findings, 39 are accepted by-design via allow whys and 25 of the 30 remain open on 3 Verisim source-gap cards (t_9c9d0639, t_529c17bb, t_b5339905). Report-only by design (`full-cycle.sh` 8b-iii, unchanged — gate-flip precondition "clean outside rules.json" still unmet); DEF-02. **Re-profiled 2026-12-30 06:56–07:19 EST (direct profile on 107, `t_e439bddb`, after the delta support re-ingest + support mart rebuild): `207 relations / 2934 columns / 105 findings (all_null=10,all_zero=16,constant=73,future_dates=6)`; baseline re-recorded 2026-12-30 to 105 findings → 105 known, 0 new, 0 resolved at the 07:19 snapshot; 20 dropped vs 124 (18 t_9c9d0639 training findings on the live 1.3.20 source + 2 `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` cleared by grocery data movement), 1 added (`mart_support_training_compliance.has_assignment` constant) → `t_2d275635`; `mart_support_agent_scorecard.department` stays resolved (agent 2,903 / team_lead 27 of 2,930; 11 team-lead agents on the newest day); 7 of the audit's 30 findings remain open (t_529c17bb, t_b5339905).** **Re-verified 2026-12-30 07:59–08:21 EST (`t_2d275635`, full support ingest + green `support_dbt` on tree 1111a0f): `207 relations / 2934 columns / 104 findings (all_null=10,all_zero=16,constant=72,future_dates=6)`; baseline re-recorded to 104 → 104 known, 0 new, 0 resolved rc=0; rules.json 50 allow / 8 must_not_regress; `test-column-profile.sh` PASS 64 assertions; 7 of 30 open (t_529c17bb, t_b5339905).** **Re-verified 2026-12-30 09:35–10:05 EST (`t_dc83ebe5`, verisim-support 1.3.21 live; support source reset to a fresh 30-day backfill + full re-ingest + support_dbt): `207 relations / 2935 columns / 101 findings (all_null=10,all_zero=15,constant=70,future_dates=6)`; baseline re-recorded to 101 → 101 known, 0 new, 0 resolved rc=0; rules.json 52 allow / 8 must_not_regress; `test-column-profile.sh` PASS 64 assertions on 107; 3 findings resolved (`mart_support_ticket_sla.tickets_unanswered` all_zero+constant, `stg_support_tickets.has_first_response` constant), 4 of 30 open (t_b5339905) → gate-flip precondition still unmet.** **Re-verified 2026-12-31 00:05–00:10 EST on 107 (`t_57ecfbee`): `column_profile.py --host 192.168.3.7 --baseline data-tests/baseline/test.json` → `102 known, 0 new, 0 resolved`, rc=0, over `214 relations / 3,054 columns`; 102 findings (all_null=10, all_zero=15, constant=71, future_dates=6); baseline re-recorded (49 entries changed: 45 n + 11 detail values refreshed, key set unchanged), `--validate-rules` PASS (53 allow / 8 must_not_regress); the `avg_closure_lag_seconds` constant 172800 s finding is allowed by design in `1969678` (48 h generator auto-close, 11,645/11,645 closed tickets) rather than baselined.** **Re-verified 2026-12-31 00:30–05:22 EST on 107 (`t_61aead9b`, direct profile after the 1.3.22/1.3.23 DSD re-ingest + dbt; final profile 05:17 EST after the 01:02:41–01:06:07 EST scheduled `grocery_complete_pipeline` rebuilt the marts): `214 relations / 3054 columns / 108 findings (all_null=10,all_zero=17,constant=75,future_dates=6)`; baseline re-recorded 107 → 108 → `--baseline` 108 known, 0 new, 0 resolved rc=0 (05:22 EST, no pipeline in flight, next scheduled 07:00 EST); the 4 `dsd_delivery_items` supplier_id/supplier_name constants RESOLVED (two DSD vendors live: raw_inv 5,131 FreshFields Produce + 84 KeHE Distributors, staging the same; source inv.dsd_deliveries FRFP 63 + KEHE 3 on 2026-12-31); of the 10 added vs the 102 baseline, 8 are day-boundary attendance artifacts (7 constant: `has_complete_pair`/`has_unpaired_events` on `int_hr_labor_enriched`/`mart_attendance_summary`/`mart_employee_hours_vs_schedule` plus `mart_attendance_summary.clock_out_count`; 1 all_zero: `mart_daily_attendance_stats.employees_with_unpaired_events` — the attendance mart window ends 2026-12-30, no in-progress day; at the 00:38–00:53 EST rebuild instant `timeclock.events` held 0 rows for 12-31) and 2 are `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` (all_zero + constant 0.000, n=47,545 — the demand-ledger vs stockout-event-feed gap `round(coalesce(event_lost_units,0) - lost_units, 3)` at `mart_lost_sales_safety_stock.sql:178-179`; all-zero is the healthy reconciled state per the model header, it flipped with grocery data movement on 12-30 per `t_e439bddb`, and nothing in `timeclock.events` drives it); `mart_vendor_performance.memos_open` all_zero (n=7) is back in the baseline after the 01:06 mart rebuild (source has 0 `open` memos: paid 4,624 / rejected 1,206 / submitted 1,053 / written_off 25) — a data-movement flicker; source `timeclock.events` now has 11 rows for 12-31 from 01:41 EST while EDW `raw_timeclock.events` is still 0 for 12-31 (next ingest 07:00 EST); measured on test/107, FRFP's rows age out ~2027-01-28 on 107 / ~2027-01-27 on 109 so a later 109 profile can legitimately show KEHE-only constants again — t_92b4e8b9 retirement, not a regression of `t_b5339905`; 0 of the audit's 30 findings remain open on `t_b5339905`; gate-flip `t_fb454381` precondition still unmet (all 108 baseline findings lack a rules.json why; 8b-iii unchanged).** **Re-profiled 2026-12-31 15:15–15:25 EST on 107 (`t_7f6a7c8a`, after the 14:58:00–15:07:21 EST manual `grocery_complete_pipeline` rebuilt the marts over 12-31's in-progress punch stream): `214 relations / 3054 columns / 100 findings (all_null=10,all_zero=15,constant=69,future_dates=6)`; baseline re-recorded 108 → 100 (2 added, 10 resolved, 38 entries refreshed) → `--baseline` 100 known, 0 new, 0 resolved rc=0; `--validate-rules` PASS (53 allow / 8 must_not_regress). The 2 added are `mart.mart_daily_attendance_stats.multi_clock_in_count` / `multi_clock_out_count` `constant` '0' at n=102 — a `constant_min_rows=100` threshold crossing on columns that were already all-zero at n=99 (3 locations x 33 → 34 days), not an in-progress-day class; the 10 resolved are the partial 12-31 day's in-progress-day transients (8 day-boundary attendance artifacts + 2 `ledger_vs_event_unit_gap` from 4 rows of demand_date 2026-12-31 with ledger lag -1/-1/-1/-3), which revert on the next closed-day rebuild (see I-23); gate-flip precondition still unmet.** |
| D1-13 | Column-profile rule guard | `bash e2e-testing/test-column-profile.sh` | needs postgres binaries or docker; self-contained cluster | 2026-12-29: on 107 PASS 64 assertions; brain host rc=2 | **pass on slot** / **not-run on brain host** | `COLUMN PROFILE TESTS: PASS (64 assertions)` from `--verify` 8d on 107; bare host says `REFUSED: no postgres server binaries … and no working docker`. |
| D1-14 | Offline e2e suite sweep | 51 suites: `bash e2e-testing/test-<name>.sh` / `python3 e2e-testing/test-<name>.py` / `python3 e2e-testing/test_<name>.py` run once each from the worktree (150 s cap) | mixed — see `### D1 suite sweep detail` below | 2026-12-29 12:22–12:26 EST (49 hyphen-suffixed suites); the 2 `test_*.py` suites re-run 2026-12-29 12:48 EST | **41 pass / 6 fail / 3 refused / 1 timeout on brain host; the 7 slot-battery ones passed on 107 in D1-01** | The 7 slot-only suites (column-profile, mart-probe, freshness-history-guard, staging-view-swap, loyalty-cohort-fanout, superset-csrf, rate-limits) are the 8d battery and all PASSED on 107 (`--verify`). The 3 others fail/refuse only for absent host prerequisites (CSP plugin, docker daemon, live ports); all three now have callers (CSP ×2 phase 8d, RustFS accepted-manual — `3522ad7`, DEF-05 fixed). Per-suite table below. |
| D1-15 | Image-pin negative guard | `bash e2e-testing/test-image-pins.sh` | none (offline) | 2026-12-29 19:57 EST | **pass** — `PIN NEGATIVE TESTS: PASS (38 cases)` (rc 0) | Restated from the 19:57 EST measurement at `a581ba6` (check G added cases 21–27, 7 cases: the suite was 31 cases at `fb26209`, matching the 12:25 EST D1-14 sweep figure, and is 38 at `a581ba6`). |
| D1-16 | Image pins vs running containers | `cd ~/deploy/data-lab && bash e2e-testing/verify-image-pins.sh --online --host root@192.168.3.7 --ssh-key ~/.ssh/hermes_migration` | read-only slot + registry probes | 2026-12-29 19:57 EST | **pass** — `IMAGE PIN CHECK: PASS (62 assertions)` | Restated from the 19:57 EST measurement at `a581ba6` (61 before check G added the site-local `.env` pin assertion). All 12 running containers on 107 match pinned digests (incl. slot-local hawser), 1 `.env pin check ok`; registry probes answered (no 429). prod/109 at the same time: `PASS (61 assertions)`, 11 running-container checks. |
| D1-17 | DAG lint | `python3 ci/lint_dags.py` | none (offline) | 2026-12-29 12:20 EST | **pass** — `OK: 21/21 compile, 19 import clean, 12 DAG modules declare 12 unique dag_ids` | One import-inconclusive (`support_ingest_api`), one not import-checked by design (`grocery_ingest_api`). |
| D1-18 | Model documentation contract | `python3 ci/check_models_documented.py` | none (offline) | 2026-12-29 12:48 EST | **pass** — `OK: all 98 models are documented and every documented model has a .sql` | |
| D1-19 | Manifest vs DAG docs inventory | `python3 ci/check_manifest_vs_dag_docs.py` | none (offline; needs dbt-core) | not run (2026-12-29) | **not-run** | Prints `CANNOT RUN: dbt parse did not produce a manifest (rc=127) … dbt is not on PATH`. CI-only surface. |
| D1-20 | dbt build on throwaway postgres (CI) | `bash ci/dbt-build-ci.sh` (GitHub Actions `dbt build (blocking)`) | none beyond a CI service container | not run (2026-12-29) | **not-run** | CI-only (needs dbt-core + postgres service); not executed on the brain host. |
| D1-21 | Cold-start end-to-end | full wipe cycle (D1-02) | destructive | not run (2026-12-29) | **not-run** | D1 exit criterion (a); last recorded repo baseline is a 2026-08-31 full-wipe PASS (`e2e-testing/README.md` Known-good baseline), not re-verified today. |
| D1-22 | dbt column test coverage (grocery) | `python3 airflow/dags/tests/test_dbt_test_coverage.py` (static tier, also via `run_all.py` / CI); live proof: `dbt test` over a worker copy of the `64501c8` tree (`/tmp/probe_final_g2`) against the grocery EDW; CI proof: `bash ci/dbt-build-ci.sh` inside airflow-worker against scratch DB `grocery_ci` | read-only EDW queries; CI scratch database `grocery_ci` (created by the CI script, left in place — drop with `psql -U postgres -d postgres -c 'drop database grocery_ci;'`); no `grocery` data write, no wipe/reseed | 2026-12-29 16:37–16:47 EST | **pass** — meta-check `1746 passed, 0 failed`; coverage **101 relations / 1,645 columns: 1,052 tested (64.0%)**, 593 untested-with-reason (derived_no_invariant 258, free_text_dimension 236, nullable_by_design 58, provenance_audit 41); baseline before card 665 tested; **448 new tests** (not_null 130, range 193, accepted_values 55, grain compound-unique 37, relationships 27, unique 6); live `Done. PASS=1405 WARN=6 ERROR=0 SKIP=0 NO-OP=0 TOTAL=1411` (6 warns are pre-existing warn-tier tests); CI fixture `Done. PASS=1511 WARN=1 ERROR=0 SKIP=0 NO-OP=7 TOTAL=1519`, `== dbt build PASSED` rc 0 | Report `docs/dbt-test-coverage.md` (per-relation + untested-with-reason table), policy `airflow/dbt/grocery/coverage/{column_inventory,exemptions}.json`. **Removal probe**: deleting the added `accepted_values` on `stg_pos_coupons.coupon_type` in a copy → gate rc 1, `FAIL testable column has no test and no recorded reason: staging.stg_pos_coupons.coupon_type (text)` (`1745 passed, 1 failed`). `run_all.py` registry now 14 static / 39 total, CI static tier runs it (any fast verification entrypoint that calls `run_all.py` inherits it; note for t_985605c8). CI fixture repaired to source-domain enum values `coupon_type='percent_off'`, `deal_type='x_for_price'` (it wrote `percent`/`combo`, neither in the verisim CHECK domains). |
| D1-23 | dbt column test coverage (support) | `python3 airflow/dags/tests/test_dbt_test_coverage.py --project airflow/dbt/support` (static tier; the same suite checks both projects by default via `run_all.py` / CI) | read-only EDW queries; no EDW data write, no wipe/reseed | 2026-12-29 16:54–17:02 EST | **pass** — meta-check `415 passed, 0 failed` (both projects `2161 passed, 0 failed`); coverage **20 relations / 395 columns: 311 tested (78.7%)**, up from 120 (30.4%), 84 untested-with-reason (`free_text_dimension` 36, `nullable_by_design` 32, `provenance_audit` 14, `derived_no_invariant` 2); **192 new tests** (not_null 73, range 105 — 101 numeric + 4 date, accepted_values 11, relationships 2, unique 1); live proof: candidate support tree in `airflow-worker:/tmp/probe_support_t43/support`, `dbt test --profiles-dir /opt/airflow/dbt --no-use-colors` → **`Done. PASS=389 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=389`** (17:02 EST); layer-order worker suite `test_dbt_layer_test_order.py` on the candidate tree `8 passed, 0 failed` | Report `docs/dbt-test-coverage-support.md` (per-relation + untested-with-reason table), policy `airflow/dbt/support/coverage/{column_inventory,exemptions}.json` (inventory refreshed from test/107 EDW, slot tree `9999f2e`). **Removal probe**: deleting the added `accepted_values` on `stg_support_tickets.sentiment` in a copy → gate rc 1, `FAIL testable column has no test and no recorded reason: staging.stg_support_tickets.sentiment (text)` (`414 passed, 1 failed`). Fixed the `psql()` ssh transport quoting so `--refresh --host` works. `run_all.py` static tier 14/0/0, `checks: 2925 passed, 0 failed`. |
| D1-24 | Fast checkout verification suite | `bash scripts/verify-all.sh` (`--list` names + commands; `--root <dir>` judges another checkout) | none — offline, read-only; per-check logs to a fresh `$TMPDIR/verify-all.*`; only gitignored `__pycache__/` dirs and `e2e-testing/{logs,logs-reset,stub,stub-reset}/` outputs appear (9 dirs measured; `git status --porcelain` clean afterwards) | 2026-12-29 17:20:16–17:25:43 EST (tree `26f884d`); round 2 re-run at `f82318e` (5 m 25 s) | **pass** — exit 0, **51 passed / 0 failed / 1 skipped in 5 m 27 s**; `VERIFY-ALL: PASS (51 passed, 0 failed, 1 skipped) in 5m 27s`; 52 per-check `PASS`/`SKIP` lines + totals line | 52 checks = 19 explicit contract/docs/guard checks + 32 offline e2e tree guards + `column-profile-rules-guard`. Skipped on the brain host: `column-profile-rules-guard` (needs postgres server binaries or working docker; runs in full on a slot, phase 8d). Seeded-failure probe (detached worktree of `26f884d`, `data-tests/rules.json` `allow[0]` `why` removed, `--root <probe>`): exit **1**, `VERIFY-ALL: FAIL (50 passed, 1 failed, 1 skipped) in 5m 13s`, `FAIL data-rules-contract … allow entry without a why: '*._sdc_deleted_at' (rc=1)`; direct `--validate-rules --rules <mutant>` rc 1. Does NOT cover the live slot gate (`full-cycle.sh --verify`), `dbt build` (`ci/dbt-build-ci.sh`), live `column_profile.py --host`, `verify-image-pins.sh --online` or any destructive cycle — enumerated in `README.md` §Verify a Checkout. CI (`.github/workflows/data-lab-ci.yml` static job): all 51 non-conditional checks also run there (two new steps this card: `Data rules contract` = `column_profile.py --validate-rules`, `dbt docs-count guard` = `test_manifest_vs_docs.py --project airflow/dbt/grocery`; `scripts/verify-all.sh` added to the shellcheck step); `column-profile-rules-guard` is slot-only. verify-all does NOT run three static-job steps — `ci/check_manifest_vs_dag_docs.py` and `airflow/dags/tools/check_manifest_matches_files.py --project airflow/dbt/grocery` (need a parsed manifest: `dbt-core`) and shellcheck (needs `shellcheck`) — enumerated in `README.md` §Verify a Checkout. Round 2 (`f82318e`): fresh worktree re-run exit 0, 51 passed / 0 failed / 1 skipped in 5 m 25 s (52 check lines); seeded `rules.json` probe again exit 1 (50 passed / 1 failed / 1 skipped in 5 m 3 s); `--validate-rules --rules <malformed JSON>` now rc 2 (was traceback/rc 1). **`d60204d` (t_c92cbb06 adds `reach-map` → 54 checks, base `8acb058`)**: full run 53 passed / 0 failed / 1 skipped in 6 m 54 s; `reach-map` PASS 0.5 s (`55 sources (41 reach visual, 14 gap); 76 models (25 gap); 76 datasets, 137 charts; 8 gap cards`); reach-map probes all rc 1 (chart link removed, phantom chart, seed chart renamed, gap row card removed, stale reach.md); `docs-counts` 22/0 after `8acb058` fixed `AGENTS.md` to 59 (`t_3eb43232`). |

Not run — why, in one place: the wiping cycle (D1-02), `--no-wipe` (D1-03), and the source reset cycle (D1-04) are
excluded by the card's read-only constraint; direct `dbt run/test` was not re-run because it writes EDW tables and
`dbt` is not on the brain host (last pipeline result read from the worker's `dbt.log`, D1-09); CI-only checks
`check_manifest_vs_dag_docs.py` and `dbt-build-ci.sh` need `dbt-core`/postgres and were not run locally; the 7
slot-only `test-*` suites were not re-run on the brain host after passing in `--verify` on 107.

### D1 suite sweep detail — `e2e-testing/test-*.sh`, `test-*.py` and `test_*.py` (51 suites, 2026-12-29)

Each row's command is the file itself under `e2e-testing/` (`bash e2e-testing/<name>.sh` or `python3
e2e-testing/<name>.py`), run from the repo root `~/mirror/wt/t_6f6ca900`.

| id | Suite | Command | Live-data impact | Last run (2026-12-29) | Result |
|---|---|---|---|---|---|
| D1-S01 | `test-accepted-sockets.sh` | `bash e2e-testing/test-accepted-sockets.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PASS — socket holders match docs/accepted-docker-sockets.md |
| D1-S02 | `test-airflow-csp.py` | `python3 e2e-testing/test-airflow-csp.py` | slot-only (`airflow-apiserver`, stdin) | 2026-12-29 | brain host rc=1 (needs plugin at `$CSP_PLUGIN` + airflow image); 8d gate since `3522ad7` (`full-cycle.sh:1066,1507-1508`): PASS on 107 2026-12-29 14:15 EST `ALL CHECKS PASSED`, 8.8 s (DEF-05 fixed) |
| D1-S03 | `test-armed-dags.sh` | `bash e2e-testing/test-armed-dags.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: ARMED-DAG TESTS: PASS (33 assertions) |
| D1-S04 | `test-cloudbeaver-seed.sh` | `bash e2e-testing/test-cloudbeaver-seed.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: CLOUDBEAVER SEED: PASS |
| D1-S05 | `test-column-profile.sh` | `bash e2e-testing/test-column-profile.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `COLUMN PROFILE TESTS: PASS (64 assertions)` |
| D1-S06 | `test-csp-proxy.py` | `python3 e2e-testing/test-csp-proxy.py` | slot-only (public ports + loopback) | 2026-12-29 | brain host rc=1 (needs live slot public ports); 8d gate since `3522ad7` (`full-cycle.sh:1505-1506`): PASS on 107 2026-12-29 14:15 EST `ALL CHECKS PASSED`, 0.37 s (DEF-05 fixed) |
| D1-S07 | `test-cve-scan.sh` | `bash e2e-testing/test-cve-scan.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-cve-scan.sh: PASS (69 assertions) |
| D1-S08 | `test-dataset-metadata-gate.sh` | `bash e2e-testing/test-dataset-metadata-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-dataset-metadata-gate.sh: 31 passed, 0 failed |
| D1-S09 | `test-dbt-deps-provisioning.sh` | `bash e2e-testing/test-dbt-deps-provisioning.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: === all 35 checks passed === |
| D1-S10 | `test-dbt-permissions.sh` | `bash e2e-testing/test-dbt-permissions.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PASS — the dbt tree is not world-writable and the stack can still write it |
| D1-S11 | `test-dockhand-loopback.sh` | `bash e2e-testing/test-dockhand-loopback.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: DOCKHAND LOOPBACK (tree): PASS=7 FAIL=0 |
| D1-S12 | `test-docs-gate.sh` | `bash e2e-testing/test-docs-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-docs-gate.sh: 27 passed, 0 failed |
| D1-S13 | `test-dom-scan-guard.sh` | `bash e2e-testing/test-dom-scan-guard.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: DOM SCAN GUARD TESTS: PASS (1 assertions) |
| D1-S14 | `test-edw-credential.sh` | `bash e2e-testing/test-edw-credential.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: EDW CREDENTIAL TESTS: PASS (39 assertions) |
| D1-S15 | `test-edw-python-credential.sh` | `bash e2e-testing/test-edw-python-credential.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: EDW PYTHON CREDENTIAL TESTS: PASS (56 assertions) |
| D1-S16 | `test-freshness-history-guard.sh` | `bash e2e-testing/test-freshness-history-guard.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `NEGATIVE CONTROL: 6 passed, 0 failed` |
| D1-S17 | `test-full-cycle-drain.sh` | `bash e2e-testing/test-full-cycle-drain.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: DRAIN TESTS: PASS (38 assertions) |
| D1-S18 | `test-full-cycle-guard.sh` | `bash e2e-testing/test-full-cycle-guard.sh` | none (offline on brain host) | 2026-12-29 (re-run after `9999f2e`) | pass — rc=0: GUARD TESTS: PASS (26 cases, 81 assertions), plain and `bash -e`; new DEF-06 8c endpoint/Marmot cases included |
| D1-S19 | `test-full-cycle-no-wipe.sh` | `bash e2e-testing/test-full-cycle-no-wipe.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: NO-WIPE TESTS: PASS (72 assertions) |
| D1-S20 | `test-harness-quoting.sh` | `bash e2e-testing/test-harness-quoting.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: HARNESS QUOTING GUARD: PASS (8 self-check cases) |
| D1-S21 | `test-health-probe-gate.sh` | `bash e2e-testing/test-health-probe-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PROBE-GATE TESTS: PASS (14 assertions) |
| D1-S22 | `test-image-pins.sh` | `bash e2e-testing/test-image-pins.sh` | none (offline on brain host) | 2026-12-29 19:57 EST | pass — rc=0: PIN NEGATIVE TESTS: PASS (38 cases) |
| D1-S23 | `test-init-sh-wipe-guard.sh` | `bash e2e-testing/test-init-sh-wipe-guard.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0:   PASS=10 FAIL=0 |
| D1-S24 | `test-loyalty-cohort-fanout.sh` | `bash e2e-testing/test-loyalty-cohort-fanout.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `LOYALTY FAN-OUT: PASS (37 assertions)` |
| D1-S25 | `test-mart-probe.sh` | `bash e2e-testing/test-mart-probe.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `MART PROBE TESTS: PASS (11 assertions)` |
| D1-S26 | `test-pg-tls.sh` | `bash e2e-testing/test-pg-tls.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: === Result: 0 failure(s) === |
| D1-S27 | `test-rate-limits.sh` | `bash e2e-testing/test-rate-limits.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `RESULT: PASS (5/5 checks)` |
| D1-S28 | `test-raw-contract-gate.sh` | `bash e2e-testing/test-raw-contract-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: 12 passed, 0 failed |
| D1-S29 | `test-repair-timeclock-break-pairs.sh` | `bash e2e-testing/test-repair-timeclock-break-pairs.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PASS (26 checks) |
| D1-S30 | `test-rustfs-battery.sh` | `bash e2e-testing/test-rustfs-battery.sh` | offline/live slot/manual-only | 2026-12-29 | brain host rc=2 (no docker daemon access); accepted-manual owner gate (DEF-05 fixed `3522ad7`: data-dev, every objectstore pin bump, both `--fault` controls exit 1; unblock scheduled docker+boto3 host) |
| D1-S31 | `test-secret-bootstrap.sh` | `bash e2e-testing/test-secret-bootstrap.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SECRET-BOOTSTRAP TESTS: PASS (137 assertions) |
| D1-S32 | `test-secret-defaults-slot-aware.sh` | `bash e2e-testing/test-secret-defaults-slot-aware.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-secret-defaults-slot-aware.sh: 41 passed, 0 failed |
| D1-S33 | `test-secret-defaults.sh` | `bash e2e-testing/test-secret-defaults.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SECRET-DEFAULT TESTS: PASS (274 assertions) |
| D1-S34 | `test-secret-rotation-edw-minio.sh` | `bash e2e-testing/test-secret-rotation-edw-minio.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SECRET-ROTATION TESTS: PASS |
| D1-S35 | `test-seed-chart-identity.sh` | `bash e2e-testing/test-seed-chart-identity.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-seed-chart-identity.sh: 26 passed, 0 failed |
| D1-S36 | `test-seed-concurrent-writers.sh` | `bash e2e-testing/test-seed-concurrent-writers.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-seed-concurrent-writers.sh: 37 passed, 0 failed |
| D1-S37 | `test-seed-lookup.sh` | `bash e2e-testing/test-seed-lookup.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-seed-lookup.sh: 31 passed, 0 failed |
| D1-S38 | `test-slot-policy.sh` | `bash e2e-testing/test-slot-policy.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PASS=18 FAIL=0 |
| D1-S39 | `test-source-pin.sh` | `bash e2e-testing/test-source-pin.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SOURCE PIN TESTS: PASS (7 assertions) |
| D1-S40 | `test-staging-view-swap.sh` | `bash e2e-testing/test-staging-view-swap.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `STAGING VIEW SWAP: PASS (20 assertions)` |
| D1-S41 | `test-start-postgres-gate.sh` | `bash e2e-testing/test-start-postgres-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: GATE TESTS: PASS (11 assertions) |
| D1-S42 | `test-start-registry-sentinel.sh` | `bash e2e-testing/test-start-registry-sentinel.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SENTINEL TESTS: PASS (22 checks) |
| D1-S43 | `test-start-support-step.sh` | `bash e2e-testing/test-start-support-step.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SUPPORT-STEP TESTS: PASS (30 checks) |
| D1-S44 | `test-superset-csrf.sh` | `bash e2e-testing/test-superset-csrf.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `PASS: the committed config enforces CSRF` |
| D1-S45 | `test-superset-login-credential.sh` | `bash e2e-testing/test-superset-login-credential.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SUPERSET LOGIN CREDENTIAL TESTS: PASS (48 assertions, 0 skipped) |
| D1-S46 | `test-superset-provisioning.sh` | `bash e2e-testing/test-superset-provisioning.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: test-superset-provisioning.sh: 85 passed, 0 failed |
| D1-S47 | `test-superset-secret-rotation.sh` | `bash e2e-testing/test-superset-secret-rotation.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: SUPERSET-SECRET-ROTATION TESTS: PASS (65 assertions) |
| D1-S48 | `test-verisim-reset-client.py` | `python3 e2e-testing/test-verisim-reset-client.py` | none (offline on brain host) | 2026-12-29 | pass — rc=0: WIPE-CHECK TESTS: PASS (30 assertions); CI caller `.github/workflows/data-lab-ci.yml:341-342` since `3522ad7` (DEF-05 fixed) |
| D1-S49 | `test-verisim-reset-cycle.sh` | `bash e2e-testing/test-verisim-reset-cycle.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: RESET-CYCLE TESTS: PASS (5 cases, 18 assertions) |
| D1-S50 | `test_pipeline_health_seed.py` | `python3 e2e-testing/test_pipeline_health_seed.py` | none (offline) | 2026-12-29 | pass — rc=0: `test_pipeline_health_seed.py: 27 passed, 0 failed` |
| D1-S51 | `test_support_ops_seed.py` | `python3 e2e-testing/test_support_ops_seed.py` | none (offline) | 2026-12-29 | pass — rc=0: `test_support_ops_seed.py: 7 passed, 0 failed` |

## 3. D2 — end-to-end coverage and docs

| id | Path (entry → transform → output) | Automated test | Doc | State |
|---|---|---|---|---|
| D2-01 | Grocery: `verisim-grocery` (API :8010) → `grocery_ingest_api` (41 tables) → `raw_*` → dbt `grocery` staging → intermediate → marts → Superset / dbt-docs / Marmot | `full-cycle.sh --verify` 8a/8b/8c (D1-01); `run_all.py` (D1-06/07/08); dbt tests (D1-09, D1-22 column coverage) | `README.md`, `AGENTS.md` §Pipeline Data Flow, `airflow/README.md`, `airflow/dbt/grocery/AGENTS.md`, `superset/README.md` | covered; live `--verify` PASS. Browser DOM exception: `pipeline-health` tiles (DEF-01). |
| D2-02 | Support: `verisim-support` → `support_ingest_api` (14 tables → 5 raw schemas) → dbt `support` → `mart_support_*` (7) → Contact Center Operations dashboard | `test_support_ingest_contract.py`, `test_support_ingest_transition.py`, `test_support_keyset_pager.py`, `test_support_load_order.py`, `test_support_complete_pipeline.py` (8a-vii PASS); `--verify` 8b: 60/60 mart relations hold rows; column test coverage `test_dbt_test_coverage.py` static tier (D1-23) | `airflow/dbt/support/README.md`, `AGENTS.md` §Support Source Tables Contract | covered; support dashboard clean in DOM scan (15 comps, 0 errs, 15/15 charts return rows). `verisim-support/README.md` added `61728e9` (DEF-04 fixed). |
| D2-03 | Freshness: source/EDW load clocks → `grocery_freshness` → `ops.source_freshness_history` → `mart_source_freshness` → `pipeline-health` dashboard | `test_freshness_history.py` (8a-vii), `test-freshness-history-guard.sh` (8d PASS `NEGATIVE CONTROL: 6 passed, 0 failed`), column profile | `airflow/README.md` §"Freshness is stored as history", `superset/create_pipeline_health_dashboard.py` header | **gap → failing**: `pipeline-health` 4/5 tiles error in browser (DEF-01); no doc section covering the dashboard itself beyond the seed docstring. |
| D2-04 | Alerting: Airflow DAG failure → `pipeline_alerts.on_failure_callback` + `layer_verdict` → webhook | `test_pipeline_alerts.py`, `test_layer_verdict.py` (8a-vii PASS) | `airflow/README.md` §Failure alerting, `docs/mart-unverified-alert.md` | covered by worker suites; live failure path not exercised in this audit. |
| D2-05 | Retention: raw layer (32 d) + verisim source (31 d) → `grocery_retention` → `ops.retention_runs`, refreshed raw; `refresh_rederived` mirror | `test_retention_registry.py` (static 71 checks), `test_retention_guard_live.py` (live tier PASS) | `docs/RETENTION.md`, `airflow/README.md` §6-hourly cadence | covered; doc count drift fixed `bfc2ae9` (DEF-07). |
| D2-06 | Semantic serve: `grocery_complete_pipeline` → `serve` → `semantic_serve` → 24 `semantic.*` tables → Grocery Overview tiles | `test_semantic_serve_spec.py` 384 checks, `test_semantic_grain.py` 97, `test_semantic_product_key.py` 31 (static, 8a-vii/CI); 8a-ii dataset metadata PASS | `superset/README.md` §Served MetricFlow metrics, `airflow/README.md` §Served MetricFlow metrics | covered. |
| D2-07 | Exec report: `exec_report_s3_export` (06:00) → EDW mart read + Superset chart map → `s3://reports/exec-report/<date>/` (8 CSV + manifest) | `test_exec_report_export.py` (static 21 checks); `reporting/schedule_exec_report.py` manual check; last scheduled run success 01:00 EST | `reporting/README.md` §Scheduled reports | covered (static) — no live assertion in `--verify`; recorded as partial. |
| D2-08 | Ops volume: hourly `grocery_ops_volume` → `ops.edw_volume_history` / `edw_volume_daily` / `generator_volume_*` | `test_ops_volume.py` (8a-vii PASS); `test_ops_volume` also in daily run (379 runs) | `airflow/README.md` §6-hourly cadence (paragraph); no dedicated doc | covered by worker suite; documentation is a single paragraph. |
| D2-09 | Metadata DB retention: `airflow_metadata_maintenance` → `dag_version` prune (14 d, newest per dag_id) | `test_metadata_version_retention.py` (live tier PASS); `test_dag_registry_guard.py` 20 checks | `docs/metadata-db-retention.md`, `airflow/README.md` | covered. |
| D2-10 | Source reset cycle: `POST /grocery/generator/reset` → backfill → drop raw → `grocery_complete_pipeline` → reconcile | `test-verisim-reset-cycle.sh` PASS (CI); `test-verisim-reset-client.py` wired as CI step `.github/workflows/data-lab-ci.yml:341-342` (`3522ad7`, DEF-05 fixed) | `e2e-testing/README.md` §"The reset cycle" | **gap**: destructive cycle not run in audit; client guard wired (`3522ad7`), PASS 30 assertions. |
| D2-11 | CSP: `csp-proxy.py` → homepage/cloudbeaver/dbt-docs; `airflow/plugins/csp_middleware.py` → Airflow API | `test-csp-proxy.py`, `test-airflow-csp.py` — 8d gates `e2e-testing/full-cycle.sh:1505-1508` + `airflow_csp_control()` `:1066-1072` (`3522ad7`, DEF-05 fixed); `test-dom-scan-guard.sh` PASS 1 | `docs/content-security-policy.md` | covered: both in 8d, PASS on 107 2026-12-29 14:15 EST (`ALL CHECKS PASSED`). |
| D2-12 | Objectstore (RustFS): `objectstore` container → `reports` bucket; `objectstore-init` | `test-rustfs-battery.sh` accepted-manual owner gate (`3522ad7`, DEF-05 fixed; data-dev, run on every objectstore pin bump, both `--fault` controls exit 1); image pin online PASS; brain host rc=2 (no docker daemon); 8c live `objectstore :9000/health` check (`9999f2e`, DEF-06 fixed) | `docs/rustfs.md`, `objectstore/README.md` | covered: accepted-manual with owner/trigger/unblock recorded; 8c PASS `objectstore (200)` on 107 2026-12-29 14:34 EST. |
| D2-13 | Marmot catalog: `start.sh` → `marmot/bootstrap.py` → EDW/dbt/airflow crawlers → catalog UI | 8c gate `marmot_catalog_gate()` `e2e-testing/full-cycle.sh:1126` called at `:1582`, `endpoint_sweep()` `:1104` called at `:1581` (`9999f2e`, DEF-06 fixed); offline `test-full-cycle-guard.sh` 26 cases/81 | `marmot/README.md` | **covered** — `PASS marmot catalog ready (health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)` on 107 2026-12-29 14:34 EST. |
| D2-14 | CloudBeaver: `init.sh` renders per-host `data-sources.json` → CloudBeaver console | `test-cloudbeaver-seed.sh` PASS (CI + sweep, offline); 8c `cloudbeaver :8978/` PASS (`9999f2e`, DEF-06 fixed) | `cloudbeaver/README.md` | covered (offline + live endpoint `cloudbeaver (200)` on 107 2026-12-29 14:34 EST). |
| D2-15 | Image pins/CVE: `docs/image-pins.lock` + compose digests → `verify-image-pins.sh --online --host` + daily cron | `test-image-pins.sh` PASS 38 cases; online `--host` 107 PASS 62 assertions, 109 PASS 61 (measured 2026-12-29 19:57 EST at `a581ba6`) | `docs/image-pins.md`, `docs/cve-decision-2026-12-28.md` | covered. |
| D2-16 | Docs counts: model/test counts in `AGENTS.md`/dbt docs ↔ dbt tree/manifest | `test_manifest_vs_docs.py` 22/0; `test-docs-gate.sh` 27/0; `check_models_documented.py` OK 98 | the docs themselves | gates pass; stale docs claims fixed: DEF-03 `b9f0136`, DEF-04 `61728e9`, DEF-07 `bfc2ae9` (`docs/RETENTION.md` mart row now 60 tables: 53 grocery = 52 `mart_*` + `metricflow_time_spine`, plus 7 `mart_support_*` after t_474c3b27). **t_bed28cf1 (2026-12-31) landed the protected `AGENTS.md` count patch on main (`5e7870c`, Chris option 1 on carrier `t_7e6b96e8`): counts re-derived on `51675e5` — 41 staging / 53 marts / 63 custom tests, split 27 mart/intermediate + 36 other — and re-measured on the landed tip `test_manifest_vs_docs.py --project airflow/dbt/grocery` 22 passed, 0 failed, `e2e-testing/test-docs-gate.sh` 27 passed / 0 failed, `scripts/verify-all.sh` VERIFY-ALL: PASS (53 passed, 0 failed, 1 skipped). The pending notes filed by `t_28a1142a`, `t_6dbe206b`, `t_94abe5ec` and `t_474c3b27` are superseded by that commit.** |
| D2-17 | dbt clean-room build: GitHub Actions `dbt build (blocking)` → throwaway postgres | `ci/dbt-build-ci.sh` (CI; not run locally) | `ci/README.md` | covered in CI only (publish lag to GitHub mirror); not run in this audit. |
| D2-18 | e2e harness itself: `full-cycle.sh` modes, phase guards, DOM scan guard | `test-full-cycle-guard.sh` 26 cases/81, `test-full-cycle-no-wipe.sh` 72, `test-full-cycle-drain.sh` 38, `test-harness-quoting.sh` 8, `test-dom-scan-guard.sh` 1 (sweep PASS) | `e2e-testing/README.md` | covered; DEF-03 fixed (`b9f0136`): `airflow/README.md` tier table and example outputs match the runner; DEF-06 fixed (`9999f2e`): 8c endpoint sweep + Marmot catalog gate cases in the guard. |

### 3b. Reach map — every ingested data point → staging → mart/semantic model → Superset dataset → chart

Map: **`docs/pdd/reach.md`** (human rendering) ← **`docs/pdd/reach-map.yml`** (canonical).
Gate: `scripts/check_reach_map.py` — blocking CI static step "D2 reach map" and
`scripts/verify-all.sh` check `reach-map` (t_c92cbb06, `d60204d`). It validates every row
against the dbt tree (both projects' `sources.yml`, the SQL `ref()`/`source()` graph, the
MetricFlow semantic-model / metric YAML and `semantic_serve.py` SERVINGS — the manifest
inputs; `--manifest` additionally cross-checks real dbt manifest(s)) and against the Superset
seed definitions (all 86 datasets / 174 charts, extracted offline with `requests` stubbed;
identical to test/107's live Superset meta DB on 2027-01-01 after the t_4b92c809 re-seed:
86 datasets — 59 mart + 24 semantic + 3 ops — and 174 charts, 0 per-dataset count
differences). A row marked `reaches` names its real charts; a `gap` row
must carry a gap card id; a missing/renamed seed chart, a stale map reference or a stale
`reach.md` fails the check.

| Reach state (measured 2027-01-01 at `cb7bb33`) | Count |
|---|---|
| Ingested dbt source tables (41 grocery + 14 support) | **55** |
| → `reaches visual` (names ≥1 Superset chart/tile) | **55** |
| → `gap` (no Superset dataset with a chart; each has a gap card) | **0** |
| dbt model rows (59 marts = 52 grocery + 7 support; 24 served `semantic.metric_*` tables) | **83** |
| → `reaches visual` | **83** |
| → `gap` (no served metric table left; no gap card) | **0** |
| Superset datasets / chart definitions in the seed inventory | **86 / 174** |
| Gap cards (all gap rows carry one; no gaps uncarded) | **0** |

| gap card | scope | rows it covers |
|---|---|---|
| ~~`t_3927c122`~~ **CLOSED** (`c675389`) | vendor & supplier-management: `mart_vendor_performance` now charted on `store_supply_chain`, `stg_inv_dsd_delivery_items` folded into the mart at the supplier grain | 6 sources + `mart.mart_vendor_performance` now `reaches` (no longer listed) |
| ~~`t_7154d311`~~ **CLOSED** (`e008a71`) | lost-sales / safety-stock: `mart_lost_sales_safety_stock` now charted on `store_inventory_shrinkage` (2 tiles, `bar`; dataset dated on `demand_date`) | `raw_inv.sku_demand_daily`, `raw_inv.stockout_events` + `mart.mart_lost_sales_safety_stock` now `reaches` (no longer listed) |
| ~~`t_28a1142a`~~ **CLOSED** (`0316343`) | returns: two marts (`mart_returns_analysis`, `mart_department_returns`) over `stg_pos_returns` / `stg_pos_return_items`, charted on `store_pos_promotions` (2 tiles: `bar` "Refund Value by Location", `table` "Return Rate by Department") | `raw_pos.returns`, `raw_pos.return_items` + both marts now `reaches` (no longer listed) |
| ~~`t_6dbe206b`~~ **CLOSED** (`30ada01`) | customer-household: two marts over `int_customer_household` (`mart_customer_segment_penetration`, `mart_customer_household_size_profile`), charted on `store_loyalty_crm` (2 `table` tiles: "Household Penetration by Segment", "Household Value by Household Size") | `raw_pos.customers` + both marts now `reaches` (no longer listed) |
| ~~`t_94abe5ec`~~ **CLOSED** (`f7a46dd`) | price history: `mart_category_price_changes` over `stg_pos_price_history` (one row per category), charted on `store_pos_promotions` (1 `table` tile: "Price Change Activity by Category") | `raw_pos.price_history` + the mart now `reaches` (no longer listed) |
| ~~`t_474c3b27`~~ **CLOSED** (`88cf952`) | support categories + customers: two dateless snapshot marts over `stg_support_categories` / `stg_support_customers` (`mart_support_category_mix`, one row per ticket category_id; `mart_support_customer_value`, one row per source tier), charted on Contact Center Operations (3 tiles: `table` "Ticket Mix by Category", `pie` "Support Contacts by Customer Value Band", `table` "Customer Value Band Profile") | `raw_support.categories`, `raw_support.customers` + both marts now `reaches` (no longer listed) |
| ~~`t_7ace43a5`~~ **CLOSED** (`a1514bd`) | three unvisualised marts: `mart_fulfillment_operations` (dataset 66) 0 charts, `mart_inventory_summary` (dataset 5) 0 charts and `mart_labor_cost_as_of` with no dataset, now registered (new dataset 91, `main_dttm_col='scheduled_date'`, `NEW_MARTS`) and charted on Data Quality & Operations (3 `pie` tiles: "Fulfillment Status Breakdown" `COUNT(fulfillment_id)` by `fulfillment_status`; "Stock Status Breakdown" `COUNT(stock_id)` by `stock_status`; "Labor Cost Rate Basis" `COUNT(employee_id)` by `rate_source`; dashboard 12 15→18 charts) | all three marts now `reaches` (no longer listed); no dbt source or model change |
| ~~`t_4b92c809`~~ **CLOSED** (`839a234`, `cb7bb33`) | 20 of 24 served MetricFlow metric tables had no chart: `create_missing_dashboards.py` resolves the semantic-schema datasets (`list_mart_datasets(schema="semantic")`, registered by `setup.py` `SEMANTIC_TABLES`) and binds 20 tiles on their domain dashboards — HR & Labor 5, POS & Promotions 7, Supply Chain & Fulfillment 2, Shrink & Promotions 1, Loyalty & Retention 3, Transport & Fleet 2; month-grain ratios are `table` tiles (MAX over the single served row per group), three YTD day-grain cumulatives are `big_number_total` (MAX of the non-decreasing series), YTD revenue by city is a per-city `table`, MTD revenue and DoD growth are day-series `table`s | all 20 `semantic.metric_*` rows now `reaches` (no longer listed); no dbt source or model change |

Reconciliation: no open card at filing time covered these scopes (register D2-03/DEF-01 was
the freshness dashboard, fixed `8418c38`); the eight cards were new, created `blocked` with
`parents=[t_c92cbb06]` because a dispatched worker cannot park `scheduled` — promote /
schedule them when Chris scopes them. `t_3927c122` closed at `c675389`, `t_7154d311` closed at `e008a71`,
`t_28a1142a` closed at `0316343`, `t_6dbe206b` closed at `30ada01`, `t_94abe5ec` closed at `f7a46dd`,
`t_474c3b27` closed at `88cf952`, `t_7ace43a5` closed at `a1514bd` and `t_4b92c809` closed at `839a234` + `cb7bb33`
(2027-01-01); no gap card remains and the map's `gap_cards` is `{}`.
`docs/pdd/reach.md` §1–§3 names every source
row's datasets and charts (174-chart dataset → chart index) and §4 lists the gap cards.

### Component docs

| id | Component | Doc | Tested from live? | State |
|---|---|---|---|---|
| DOC-01 | Airflow | `airflow/README.md` | read; `--verify` commands/gates executed on 107; not every README command run (mutating ones excluded) | tier table + example outputs match the runner — DEF-03 fixed (`b9f0136`) |
| DOC-02 | PostgreSQL | `postgres/README.md` | read; live queries through `docker exec postgres psql` on 107 | ok (not every README command run) |
| DOC-03 | Superset | `superset/README.md` | read; `--verify` 8a seed checks + DOM gate on 107 | ok (dashboard defect is DEF-01, not this doc) |
| DOC-04 | CloudBeaver | `cloudbeaver/README.md` | no live command run; offline seed guard PASS | ok (live README commands untested in audit) |
| DOC-05 | Homepage | `homepage/README.md` | no live command run | ok (untested) |
| DOC-06 | dbt Docs | `dbt-docs/README.md` (root README.md:216) | read; non-destructive commands run on 107 2026-12-29 13:54–13:58 EST: `:8082/` 200 through the sidecar + CSP header, loopback `:18082/` 200, `csp-dbt-docs` healthy, `/tmp/dbt-target` manifest/catalog (catalog 101 nodes / 41 sources), `compose config --images` resolves, `dbt-docs` has no healthcheck | ok — DEF-04 fixed (`61728e9`) |
| DOC-07 | Dockhand | `dockhand/README.md` | offline loopback guard PASS; no live command | ok (untested) |
| DOC-08 | Marmot | `marmot/README.md` | `:8980/health` 200 + admin login, plugins and schedules proven live by the 8c `marmot_catalog_gate()` on 107 2026-12-29 14:34 EST (DEF-06 fixed `9999f2e`); README now documents the gate | ok doc; covered |
| DOC-09 | Objectstore | `objectstore/README.md`, `docs/rustfs.md` | live image pin check PASS; battery not run (no docker) | ok (battery manual — DEF-05) |
| DOC-10 | Reporting | `reporting/README.md` | last export run observed success 01:00 EST in Airflow; no live command run | ok (untested) |
| DOC-11 | Verisim Grocery | `verisim-grocery/README.md` | health/UI 200 + parity checks on 107 | ok |
| DOC-12 | Verisim Support | `verisim-support/README.md` (root README.md:219) | read; non-destructive commands run on 107 2026-12-29 13:54–13:58 EST: health status `healthy` (image probe), `/health` 200 `{"status":"healthy","details":{"support":"healthy"}}`, UI `/_stcore/health` 200, `/support/status` `is_running=true`/`mode=realtime`, backfill-progress `{"in_progress":false}`, readiness CLI `READY` rc 0, psql on `support` shows 14 tables / 6 schemas, `compose config --images` → pinned digest | ok — DEF-04 fixed (`61728e9`) |
| DOC-13 | e2e testing | `e2e-testing/README.md` | exercised `--verify` and the suite sweep | ok (counts in this doc match today's 7-slot-battery story) |
| DOC-14 | data-tests | `data-tests/README.md` | ran column profile through `--verify` | ok (historical example labeled 2026-11-15) |
| DOC-15 | dbt grocery | `airflow/dbt/grocery/AGENTS.md` | docs guard 22/0 PASS | ok |
| DOC-16 | dbt support | `airflow/dbt/support/README.md` | docs guard package/layout checks PASS | ok |
| DOC-17 | CI | `ci/README.md` | read only; local subset of CI checks run | ok |
| DOC-18 | Root | `README.md`, `AGENTS.md` | docs guard 22/0 PASS; stack table re-checked 2026-12-29 | `README.md:205` true after `61728e9` — :216 and :219 link the READMEs, ingestion row names its DAG; DEF-04 fixed |

## 4. Open defects (D1 findings)

| id | Defect | Evidence | Severity | Card | State |
|---|---|---|---|---|---|
| DEF-01 | `pipeline-health` dashboard: 4 of 5 tiles error in the browser on test/107 while `--verify` is green | `bash e2e-testing/dom-scan.sh 192.168.3.7` → `DOM SCAN: FAIL (exit 1) — 13 clean, 1 with error tiles, 4 error tile(s)`; report: slug `pipeline-health` comps 5 errs 4 (Source Health Now, Freshness Status Mix, Source Age Over Time, Oldest Source Tables); Superset access log 12:32:07 EST: `explore_json slice_id=124` → 500, `slice_id=123` → 400; seed `superset/create_pipeline_health_dashboard.py:209,246,261,282`; `full-cycle.sh:1415-1425` prints the DOM command instead of running it. **FIXED in `8418c38`** (seed + `e2e-testing/test_pipeline_health_seed.py`): the latest-observation filter now carries both render-path shapes (`make_filter`, like the three other filtering dashboard seeds) and the line chart's `timeseries_limit_metric` is the metric object, not the bare string `age_hours`. Root cause measured on 107 before the fix: `table`/`pie` tiles (121/122) rendered "Unexpected error" with no HTTP request at all; `dist_bar` 124 → explore_json 500 `KeyError: 'expressionType'` in `merge_extra_filters` (the dashboard POST carries `extra_filters: []`); `line` 123 → 400 `Metric 'age_hours' does not exist`. Re-seeded on 107 from the commit (slot tree refreshed to `49f953b` 13:13 EST, `global.env` sha256 unchanged) and re-measured 2026-12-29 13:13–13:14 EST: `dom-scan.sh 192.168.3.7 pipeline-health` → comps 5/5, errs 0, exit 0; `dom-scan.sh 192.168.3.7` → `DOM SCAN: PASS — 14 clean, 0 with error tiles, 0 wrong page`, exit 0; `test_pipeline_health_seed.py` 33 passed / 0 failed (red control on the `259f8ab` seed: 29/0/4 fail, one per broken tile); `test-superset-provisioning.sh` 85 passed / 0 failed. `--verify` still prints the DOM command instead of running it (`full-cycle.sh:1415-1425`, unchanged — separate wiring gap) | High | `t_cdaf248c` | fixed (`8418c38`) |
| DEF-02 | Column profile has 69 findings not in the recorded baseline; baseline (2026-11-15) predates the 5 support marts | Audit 12:27 EST: `--verify` 8b-iii `column-profile: 207 relations / 2934 columns / 180 findings (all_null=12,all_zero=22,constant=128,future_dates=16,negative_measure=2) rc=1`; compare `(rule,table,column)` vs `data-tests/baseline/test.json` → 158 known / 69 new / 47 resolved; logic `data-tests/column_profile.py:354-356`. **TRIAGED in `5c0cb7a`**: 24 new `allow` entries with dated measurements (rules.json 25→49 allow) accept 39 of the 69 new findings (plus 10 older `_extracted_at` findings) as by-design — ops count_error/uncountable/detail/layer/target/datname, source-freshness status/thresholds, semantic metric_time/growth, support chat has_ended + `*.due_dt` + snps estimated + empty target list, loader `*._extracted_at`, transport fleet draw, fulfillment has_items, promo era coverage, snapshot coupon seed, pre-written_off memo dir state; the other 30 remain outside rules.json on 5 Verisim source-gap cards; baseline re-recorded 2026-12-29 13:38 EST (131 findings: all_null=10, all_zero=21, constant=94, future_dates=6) and the verify run at 13:41 EST reports `131 known, 0 new, 0 resolved` rc=0; `test-column-profile.sh` PASS 64 assertions on 107. **RE-RECORDED 2026-12-30 (t_a0a40bb5)** on 107 after the verisim-support 1.3.18/1.3.19 re-ingest + support dbt (tree `14718e2`): 207 relations / 2,934 columns / **124 findings (all_null=10, all_zero=18, constant=90, future_dates=6)**; baseline `data-tests/baseline/test.json` re-recorded 124 findings — 7 dropped vs 131, 0 added: the **4 t_d7b54aac voice findings** (`mart_support_voice_service_level.calls_outbound` all_zero + constant; `raw_voice.calls.direction` and `staging.stg_support_voice_calls.direction` constant — live now 39,918 rows / 2 directions, mart 292 rows with `calls_outbound` 0/1/2, 3 distinct values over 5 (day,queue) rows, sum 7 vs sum `calls_inbound` 39,911), `mart_support_agent_scorecard.department` constant (now agent + team_lead; verisim-support 1.3.19 pin live on 107, t_4b597c40/t_28c6ade8 — separate card), and 2 `mart_vendor_performance` all_zero columns (`dsd_deliveries_on_inactive_schedule` sum 65, `memos_written_off` sum 6) cleared by data movement on unchanged verisim-grocery 1.3.17 (01:00 EST pipeline); `--baseline` reports `124 known, 0 new, 0 resolved` rc=0; `test-column-profile.sh` PASS 64 assertions on 107; `full-cycle.sh` 8b-iii left unchanged. **RE-RECORDED 2026-12-30 06:56–07:19 EST (t_e439bddb)** on 107 after a delta support re-ingest (manual run 06:21–06:47 EST, 14/14 tables reconciled: 8 full, 6 incremental) + intermediate/marts rebuild (int_support_interactions 72,657 rows; 5 mart tables): **105 findings (all_null=10, all_zero=16, constant=73, future_dates=6)**, baseline re-recorded to 105 — 20 dropped vs 124, 1 added, `--baseline` 0 new / 0 resolved at the 07:19 snapshot. 18 of the drops are `t_9c9d0639`'s training findings resolved live by the 1.3.20 source (mart `assignment_status`/`attempts`/`completed_late`/`days_to_complete` all_zero+constant/`is_compliant`/`is_currently_overdue`/`passed`/`trigger_reason`, raw `attempts`/`status`, staging `attempts`/`has_completed`/`is_completed`/`is_open`/`is_overdue`/`status`/`was_overdue`), 2 more are `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` all_zero+constant cleared by grocery data movement between the 07:03 and 07:19 profiles (not a support surface), and the 1 addition is `mart_support_training_compliance.has_assignment` constant (357/357 true — every mandatory obligation now has an assignment); the training pair is `t_2d275635`'s scope. `mart_support_agent_scorecard.department` stays resolved: agent 2,903 / team_lead 27 of 2,930 rows, all three channels carry `team_lead` rows (raw tickets 47, voice 71, chat 21) with 0 `qa`/`training`/`management` rows; 25 → 7 of the audit's 30 findings open on 2 cards (`t_529c17bb`, `t_b5339905`); 1.3.21 `first_response_dt` is live on 107 but not yet ingested (`t_dc83ebe5`) **RE-RECORDED 2026-12-30 08:20–08:25 EST (t_2d275635)** on 107 after a full support ingest + green `support_dbt` (tree 1111a0f; the two `attempts` bounds relaxed to 0..3, rules.json 49→50 allow with `has_assignment` and the `*.due_dt` why refreshed): **104 findings (all_null=10, all_zero=16, constant=72, future_dates=6)** — 1 dropped vs 105 (`has_assignment` now accepted by-design, 357/357 true by construction); `--baseline` 0 new, 0 resolved rc=0; `test-column-profile.sh` PASS 64 assertions; the 18 t_9c9d0639 training findings stay resolved live (mart `assignment_status` 4 values, `attempts` 0/1/2, `passed` 322/35, `completed_late` 2/320/35 NULL, `is_compliant` 320/37, `is_currently_overdue` 21/336, `trigger_reason` onboarding 331 / scheduled 26; staging `status` 4 values, all 5 boolean flags both ways; raw `attempts` 0/1/2); 7 of the audit's 30 remain open on 2 cards (t_529c17bb, t_b5339905) → gate-flip `t_fb454381` precondition still unmet; the 1.3.21 `first_response_dt` source change is still not visible in the ingested data (source 20,119 tickets, 0 NULL `first_response_dt` — `t_dc83ebe5`'s). A transient 2-row `raw_support.ticket_actions` orphan blocked the first `support_dbt` run — `support_ingest_api` cut defect `t_b3f4b7b8` (t_53815d68 class);  **RE-RECORDED 2026-12-30 09:35–10:05 EST (t_dc83ebe5)** on 107 after the support source reset to a fresh verisim-support 1.3.21 30-day backfill (reset + generator restart; 7,560,061 + 275,439 rows cleared across the two resets, final population 13,330 tickets / 274 unanswered) + raw truncate + `support_ingest_api` 15/15 + `support_dbt` 8/8: **101 findings (all_null=10, all_zero=15, constant=70, future_dates=6)** — 3 dropped vs 104, 0 added: the 3 t_529c17bb `first_response_dt` findings resolved live (`mart_support_ticket_sla.tickets_unanswered` all_zero+constant with sum 274 / 9 distinct values, `staging.stg_support_tickets.has_first_response` constant now 13,056 true / 274 false; source 274 NULL of 13,330); rules.json 50→52 allow (two reopen-counter allow entries, 0-by-construction diagnostic counters, 401 reopened tickets / 600 reopened actions / 0 mismatches); `--baseline` 101 known / 0 new / 0 resolved rc=0; `test-column-profile.sh` PASS 64 assertions; the 18 t_9c9d0639 training findings stay resolved on the fresh population (359 rows: 4 statuses, attempts 0..3, onboarding/scheduled, completed_late 41, is_compliant 146, is_currently_overdue 8); 4 of the audit's 30 findings remain open on 1 card (`t_b5339905`: the 4 grocery DSD `supplier_id`/`supplier_name` constants) → gate-flip `t_fb454381` precondition still unmet. **RE-RECORDED 2026-12-31 00:05–00:10 EST (t_57ecfbee)** on 107 at slot tree 190e566 (t_474c3b27's two new support marts + t_7838aae3's 7 inbound voice columns live): **102 findings (all_null=10, all_zero=15, constant=71, future_dates=6)** over 214 relations / 3,054 columns; baseline re-recorded to 102 (same key set, 49 entries changed: 45 n + 11 detail values refreshed) → `--baseline` 102 known / 0 new / 0 resolved rc=0; rules.json 53 allow / 8 must_not_regress, `--validate-rules` PASS; `mart.mart_support_ticket_sla.avg_closure_lag_seconds` constant 172800 s is accepted by design in `1969678` (48 h auto-close, 11,645/11,645 closed tickets), so it is no longer a finding — 4 of the audit's 30 remain open on 1 card (`t_b5339905`), gate-flip `t_fb454381` precondition still unmet. | Medium | `t_21eeeb5f` | fixed (`5c0cb7a`) — baseline describes the data, 0 new; 30→25→7→4 findings open on 1 Verisim source-gap card (`t_b5339905`; `t_d7b54aac`'s 4 voice findings, `t_4b597c40`'s department finding, `t_9c9d0639`'s 18 training findings and `t_529c17bb`'s 3 `first_response_dt` findings resolved), so gate-flip `t_fb454381` precondition ("clean outside rules.json") is still unmet. **RESOLVED 2026-12-31 00:30–05:22 EST on test/107 (`t_61aead9b`)**: the 4 `dsd_delivery_items` supplier findings RESOLVED live after verisim-grocery 1.3.22/1.3.23 (Deli → KEHE) landed and KEHE's first DSD deliveries were generated at the 2026-12-31 00:00 EST vendor tick + ingested — `raw_inv.dsd_delivery_items` 5,131 FreshFields Produce + 84 KeHE Distributors, `staging.stg_inv_dsd_delivery_items` the same; source `inv.dsd_deliveries` FRFP 63 + KEHE 3 (2026-12-31), `inv.products` SKUs CSWG 90 / FRFP 45 / KEHE 45 / MCLN 45 / NASH 90 / SVAL 90 / UNFI 90, FRFP retired (0/21 active schedules) with KEHE 21/21. Baseline re-recorded 107 → **108 findings (all_null=10, all_zero=17, constant=75, future_dates=6)** (107 → 108: `memos_open` all_zero restored; against the 102-finding pre-DSD baseline: **4 resolved** — the 4 DSD supplier constants only — and **10 added**): **8 day-boundary attendance artifacts** (7 constant — `has_complete_pair`/`has_unpaired_events` on `int_hr_labor_enriched`/`mart_attendance_summary`/`mart_employee_hours_vs_schedule` plus `clock_out_count`; 1 all_zero — `mart_daily_attendance_stats.employees_with_unpaired_events`; marts rebuilt 00:38–00:53 EST after the 12-30 close with no in-progress 12-31 day, and at that rebuild instant `timeclock.events` held 0 rows for 12-31 — source now has 11 rows from 01:41 EST, EDW `raw_timeclock.events` still 0 at the 05:17 EST profile) and **2 for `mart_lost_sales_safety_stock.ledger_vs_event_unit_gap`** (all_zero + constant 0.000, n=47,545 — the demand-ledger vs stockout-event-feed gap `round(coalesce(event_lost_units,0) - lost_units, 3)` at `mart_lost_sales_safety_stock.sql:178-179`; all-zero is the healthy reconciled state per the model header, it flipped with grocery data movement on 12-30 per `t_e439bddb`, nothing in `timeclock.events` drives it); `--baseline` 108 known / 0 new / 0 resolved rc=0; `--validate-rules` PASS (53 allow / 8 must_not_regress); all vendor/DSD dbt guards PASS; **0 of the audit's 30 findings remain open** (none left on `t_b5339905`). Measured on **test/107**; note FRFP is retired on both slots, so the two-vendor state ages out with source retention (~2027-01-28 on 107 / ~2027-01-27 on 109) and a later profile on 109 can legitimately show KEHE-only `supplier_id`/`supplier_name` constants again — that is the deliberate t_92b4e8b9 retirement, not a regression of `t_b5339905`. New source red found during this verification: SEMA-16 411 rows (pre-epoch Deli warehouse orders received under KEHE after the repair → order-epoch scope needed, verisim card `t_d51fc2ca`); separate dbt reds carded as `t_2fa53569` (120 short_ship_events fulfillment relationships) and `t_489e478a` (3 in-flight fulfillment_id not-null). Gate-flip `t_fb454381` precondition still unmet (8b-iii unchanged).** **RE-RECORDED 2026-12-31 15:15–15:25 EST (t_7f6a7c8a)** on 107 after the 14:58:00–15:07:21 EST manual `grocery_complete_pipeline` (the scheduled 13:00 EST run failed 13:04:22–13:20:28) rebuilt the marts over 12-31's in-progress punch stream (raw_timeclock.events 10,730 rows, max event_dt 14:53 EST, 248 for 12-31): **100 findings (all_null=10, all_zero=15, constant=69, future_dates=6)** over 214 relations / 3,054 columns; baseline re-recorded 108 → 100 — 2 added, 10 resolved, 38 entries refreshed in n/detail; `--baseline` 100 known / 0 new / 0 resolved rc=0 (two runs minutes apart); `--validate-rules` PASS (53 allow / 8 must_not_regress). The 2 added are `mart.mart_daily_attendance_stats.multi_clock_in_count` and `multi_clock_out_count` `constant` '0' n=102 beside their baselined `all_zero` findings: not an in-progress-day class but a `constant_min_rows=100` threshold crossing (n 99 → 102, 3 locations x 33 → 34 days), the columns being all-zero over the whole window. The 10 resolved are in-progress-day transients of the partial 12-31 day, not settled data movement: 8 attendance artifacts (7 `constant` — `has_complete_pair`/`has_unpaired_events` on `int_hr_labor_enriched`, `mart_attendance_summary`, `mart_employee_hours_vs_schedule` plus `mart_attendance_summary.clock_out_count` — and 1 `all_zero`, `mart_daily_attendance_stats.employees_with_unpaired_events`; 12-31 has 92 employee-days with 20 complete pairs and 72 unpaired, settled days 12-30/29/28 fully paired) and 2 `mart.mart_lost_sales_safety_stock.ledger_vs_event_unit_gap` (all_zero + constant 0.000, n=49,002) from 4 rows of `demand_date = 2026-12-31` where the demand ledger lags the event feed by -3/-1/-1/-1 units, 0 on every settled day. They revert once 12-31 closes and a mart rebuild runs over closed days only (the 01:00–01:06 EST rebuild precedes the new day's first punch at ~01:41), so a closed-day profile shows them as 10 new until this baseline is re-recorded on the settled post-12-31 state; gate-flip `t_fb454381` precondition still unmet (100 baseline findings lack a rules.json why).** |
| DEF-03 | `airflow/README.md` tier counts are stale (claims 11 static / 19 worker / 5 live = 32 vs measured 13 / 20 / 5 = 38) | `python3 airflow/dags/tests/run_all.py` → `TOTAL: 13 passed, 0 failed, 0 skipped`, `checks: 764 passed, 0 failed`; `--list` → 13 static + 20 worker + 5 live (38 registered); 107 8a-vii → `TOTAL: 31 passed, 0 failed, 2 skipped`; stale lines `airflow/README.md:141` (`static \| 11`), `:142` (`worker \| 19`), `:153` (`9 + 19`), `:208` (`TOTAL: 11 passed`), `:213` (`11 passed … 725 checks`), `:271` (`9 static + 18 worker + 5 live = 32`, `1246 checks`). **FIXED in `b9f0136`** (`airflow/README.md` only, +47/-54): tier table 13/20/5, `:153` `13 + 20`, checkout block re-measured 2026-12-29 (`13 passed, 0 skipped`, `764 checks` from 11 tally suites), `--hermetic` same 13/0/0 764; cycle phases quote the 107 2026-12-29 run (`TOTAL: 31 passed, 0 failed, 2 skipped` static + worker, `5 passed, 0 failed, 0 skipped` live; `checks: 913` / `415`), worker tier 20/544 checks, arithmetic `11 static + 20 worker + 5 live = 36` + `369 + 544 + 415 = 1328`; `35th suite` → `39th`; re-ran `run_all.py` 13/0/0 764, `--hermetic` same, `--list` 38 registered, `test_manifest_vs_docs.py --project airflow/dbt/grocery` 22 passed, 0 failed, `test-docs-gate.sh` 27 passed, 0 failed | Medium | `t_6a0877d5` | fixed (`b9f0136`) |
| DEF-04 | `verisim-support/` and `dbt-docs/` have no README; root README claims "Each service has its own README" | `README.md:205` claim vs `:216` (`dbt Docs \| [dbt-docs/compose.yaml]`) and `:219` (`Verisim Support \| [verisim-support/compose.yaml]`); `ls verisim-support/` = compose.yaml + .env.example only; no `dbt-docs/README.md`; `ls */README.md` lists 13 dirs without those two. **FIXED in `61728e9`** (+263/-3, 3 files): added `verisim-support/README.md` (143 lines: access/ports 5501/8013/8503, pin location `compose.yaml` + `docs/image-pins.lock`, credential source `global.env`, start/stop, readiness checks, 14-relation contract pointers) and `dbt-docs/README.md` (117 lines: what it serves — grocery only, `/tmp/dbt-target` container-local artifacts, EDW + CA mounts, uid contract, CSP sidecar, verification); `README.md:205` reworded to "Each service has its own README … (the ingestion row links the DAG that implements that step)", `:216` → `dbt-docs/README.md`, `:219` → `verisim-support/README.md` (line numbers unchanged). Non-destructive commands from both READMEs run on test/107 2026-12-29 13:54–13:58 EST: support `docker inspect verisim-support` health `healthy` (image probe `/usr/local/bin/verisim-healthcheck`), `/health` 200 `{"status":"healthy","details":{"support":"healthy"}}`, UI `/_stcore/health` 200, `/support/status` `is_running=true` `mode=realtime`, backfill-progress `{"in_progress":false}`, `verisim_support_readiness.py --wait` `READY` rc 0, `psql -U verisim -d support` 14 tables in 6 schemas, `compose -f verisim-support/compose.yaml config --images` → `smiti/verisim-support@sha256:4d5e236f…`; `:8082/` 200 with `Content-Security-Policy` header (sidecar), loopback `:18082/` 200, `csp-dbt-docs` healthy, `/tmp/dbt-target` `manifest.json`/`catalog.json`/`index.html`, catalog 101 nodes / 41 sources, `dbt-docs` no healthcheck (`Config.Healthcheck` null), `compose -f dbt-docs/compose.yaml config --images` resolves. Guards on the tree: `test_manifest_vs_docs.py --project airflow/dbt/grocery` 22 passed / 0 failed, `ci/check_models_documented.py` OK 98, `test-docs-gate.sh` 27 passed / 0 failed, `test-secret-defaults.sh` PASS (274 assertions), `run_all.py` 13 passed / 0 failed / 0 skipped 764 checks | Medium | `t_aba20f26` | fixed (`61728e9`) |
| DEF-05 | Four e2e guards had no automated caller (CSP ×2, RustFS battery, reset-client guard) — **FIXED in `3522ad7`** (three now have callers; RustFS battery is an explicit accepted-manual owner gate) | Caller scan at `77c8d5b` found no reference in `full-cycle.sh`, `e2e-testing/lib/drive_phase8d.sh`, `.github/workflows/data-lab-ci.yml`. Landed: `test-verisim-reset-client.py` is a blocking CI static step — `.github/workflows/data-lab-ci.yml:341-342` "Reset-cycle wipe/reference guard (blocking)", `python3 e2e-testing/test-verisim-reset-client.py` (bare host 0.14 s, `WIPE-CHECK TESTS: PASS (30 assertions)`); `test-csp-proxy.py` and `test-airflow-csp.py` are `full-cycle.sh` phase 8d gates — `e2e-testing/full-cycle.sh:1505-1506` and `:1507-1508` (`control_run`, verdict `^ALL CHECKS PASSED$`; `airflow_csp_control()` at `:1066-1072` stages `airflow/plugins/csp_middleware.py` into `airflow-apiserver` and pipes the suite in; `drive_phase8d.sh:19-20,32` extracts and asserts the helper). `test-rustfs-battery.sh` is **accepted-manual**: owner data-dev, trigger = every `objectstore/` pin bump (run on the new bytes BEFORE the pin lands; both `--fault wrong-secret` and `--fault bad-bucket` must exit 1), unblock = a scheduled/CI host with a docker daemon + boto3; recorded in `docs/rustfs.md`, `objectstore/README.md`, `ci/README.md` (accepted-manual row) and the workflow's deliberately-not-wired comment `.github/workflows/data-lab-ci.yml:280`. Also corrected the false "`objectstore/` stack's own smoke test is the per-cycle caller" claim in `docs/rustfs.md`/`objectstore/README.md`/`e2e-testing/README.md` — no such test exists and objectstore is not in the 8c sweep (DEF-06). Measured on test/107 (`--verify`, tree `3522ad7`, lease 14:07–14:20 EST, released): `OVERALL: PASS — e2e full cycle clean` (32 PASS, 0 FAIL; run 14:07:34–14:15:24 EST), 8d **9/9 controls PASS** including `ALL CHECKS PASSED` for both CSP suites (0.37 s and 8.8 s) and `drive_phase8d.sh` `FAILED=[]` rc 0; offline `test-full-cycle-guard.sh` `GUARD TESTS: PASS (11 cases, 40 assertions)`, `test-harness-quoting.sh` PASS 8, `test-docs-gate.sh` 27 passed 0 failed, `test-secret-defaults.sh` PASS 274. Docs updated: `e2e-testing/README.md` (reset cycle, RustFS section, 8d nine-suite table/cost), `ci/README.md` (new row + accepted-manual row + counts), `docs/content-security-policy.md` | Medium | `t_37ce8964` | fixed (`3522ad7`) |
| DEF-06 | 8c endpoint sweep covers 5 of 10 supported web surfaces; homepage, cloudbeaver, dockhand, objectstore, marmot have no live health check; marmot has no live test at all — **FIXED in `9999f2e`** | `e2e-testing/full-cycle.sh`: `ENDPOINT_TARGETS` (`:1091`) now lists all ten surfaces — the original five keep tolerant 2xx/3xx/404 (`airflow`, `superset`, `dbt-docs`, `verisim-api`, `verisim-ui`), the five new ones are strict 2xx/3xx (`80/\|homepage`, `8978/\|cloudbeaver`, `3000/\|dockhand`, `9000/health\|objectstore`, `8980/health\|marmot`); `endpoint_sweep()` (`:1104`, called `:1581`) prints one `PASS  <name> (<code>)`/`FAIL` per surface plus `PASS  supported web surfaces (10/10 endpoints answered)`; `marmot_catalog_gate()` (`:1126`, called `:1582`) proves bootstrap.py's work read-only — `/health` healthy → admin login with `MARMOT_ADMIN_PASSWORD` from the slot's `global.env` (`requires_password_change` false) → `/api/v1/plugins` `loading=false` + {postgresql,dbt,airflow} → `/api/v1/ingestion/schedules` edw-postgres + airflow-dags (+ dbt-grocery when `airflow/dbt/grocery/target/manifest.json` exists); both are GATES (FAIL appends to `FAILED`). Offline guard `e2e-testing/test-full-cycle-guard.sh` 26 cases / 81 assertions, plain and `bash -e` rc 0: extracted shipped functions driven against a canned-HTTP `curl` stub — all ten healthy = 11 PASS rc 0, wrong-port mutant (objectstore 9000→9009) = `FAIL  objectstore (000)` rc 1, strict 404 red vs tolerant 404 green, every Marmot failure red (unhealthy 503, login 401, password still default, plugins missing/loading, schedule absent, dbt-grocery required with manifest, wrong port from `.env`, no credential). Live on test/107 tree `9999f2e` (`--verify` 2026-12-29 14:34:17–14:42:52 EST, host log 19:34–19:42 UTC, lease 14:33–14:46 released): `OVERALL: PASS — e2e full cycle clean` (39 PASS, 0 FAIL), 8c `PASS  airflow (404)` `superset (302)` `dbt-docs (200)` `verisim-api (200)` `verisim-ui (200)` `homepage (200)` `cloudbeaver (200)` `dockhand (200)` `objectstore (200)` `marmot (200)` + `PASS  supported web surfaces (10/10 endpoints answered)` + `PASS  marmot catalog ready (health, admin login, plugins loaded, schedules: airflow-dags dbt-grocery edw-postgres)`, 8d 9/9 controls PASS. Docs: `e2e-testing/README.md` §"Phase 8c — the supported web surfaces and the Marmot catalog gate" (`:1400`), `docs/rustfs.md`, `objectstore/README.md`, `ci/README.md` (guard counts 26/81), `marmot/README.md`. Guards: `test-harness-quoting.sh` PASS 8, `test-docs-gate.sh` 27 passed 0 failed, `test-secret-defaults.sh` PASS 274, `test-secret-defaults-slot-aware.sh` 41/0, `ci/check_models_documented.py` OK 98 | Medium | `t_15900a17` | fixed (`9999f2e`) |
| DEF-07 | `docs/RETENTION.md:18` says `mart` (47 tables); grocery has 48 mart relations (47 `mart_*.sql` + `metricflow_time_spine`), 53 in schema `mart` with support — **FIXED in `bfc2ae9`** | `docs/RETENTION.md:18` now reads `mart` (53 tables: 48 grocery — 47 `mart_*` models + `metricflow_time_spine` — plus 5 `mart_support_*`), the exclusion defined inline. Re-measured 2026-12-29: `ls airflow/dbt/grocery/models/marts/*.sql \| wc -l` = 48 (47 `mart_*.sql` + `metricflow_time_spine.sql`); `ls airflow/dbt/support/models/marts/*.sql \| wc -l` = 5; test/107 `docker exec postgres psql -U postgres -d grocery` `information_schema.tables` for schema `mart` = 53 (48 grocery + 5 `mart_support_*`, incl. `metricflow_time_spine`, `mart_source_freshness`); matches `AGENTS.md:486`/`airflow/dbt/grocery/AGENTS.md:3` and register I-13/I-14. No other `docs/RETENTION.md` line carried the stale 47 (`:1342` `48/48` is a dev/106 test count). Diff: `docs/RETENTION.md` only, 1 line +1/-1. Guards re-run on `bfc2ae9`: `test-docs-gate.sh` 27 passed, 0 failed; `test_manifest_vs_docs.py --project airflow/dbt/grocery` 22 passed, 0 failed | Low | `t_f36d3bfc` | fixed (`bfc2ae9`) |
| DEF-08 | `marts.yml` described a nonexistent column for `mart_vendor_performance` (`- name: source_relation_available`) while the model projects `suppliers_source_available` | Coverage meta-check YAML-vs-inventory check: `YAML declares column absent from inventory: mart.mart_vendor_performance.source_relation_available`; model SQL `mart_vendor_performance.sql:506` aliases `s.source_relation_available as suppliers_source_available`; the YAML column block is renamed to `suppliers_source_available` in `64501c8`; meta-check re-run green `1746 passed, 0 failed` | Low | `t_e4e8d1ef` | fixed (`64501c8`) |

No other defect was found in the measured surfaces. The non-green entries in the brain-host suite sweep (D1-14)
are prerequisite absences (no docker daemon/permission, no slot ports, no CSP plugin, no postgres binaries), not
platform defects; the seven slot-only suites they include all passed on 107 in `--verify` 8d, and the two CSP
checks they exclude are now 8d gates too (`3522ad7`, DEF-05); the RustFS battery is accepted-manual (DEF-05).

## 5. D3 — expansion candidates (parked until D1 + D2 exit)

Awaiting Chris's expansion list. Nothing is filed as runnable; no D3 card was created and D3 entry stays closed
(section 6).

## 6. Exit gates

- **D1 exit: NOT MET.**
  - (a) cold-start end-to-end check, run recorded — the wiping full cycle was not run in this audit (card
    constraint), so no cold-start evidence exists here; test/107's `--verify` PASS (D1-01) is a non-destructive
    gate, not a cold start. The repo's last recorded full-wipe PASS is 2026-08-31 (`e2e-testing/README.md`
    Known-good baseline), not re-verified today.
  - (b) zero unowned red — open reds are now owned but unfixed: DEF-01 (browser gate fails 4 tiles, `t_cdaf248c`),
    DEF-02 (69 unbaselined column findings, `t_21eeeb5f`). Every measured failure in this audit has a card or a
    documented prerequisite; none is cleared.
  - (c) flake measured over three runs — not met; each check ran once this audit (D1-01 single `--verify` run,
    D1-14 single sweep).
  - (d) each known operational failure has a detection check or runbook step — still partial, but DEF-05 is
    fixed (`3522ad7`): `test-csp-proxy.py` and `test-airflow-csp.py` are phase 8d gates, `test-verisim-reset-client.py`
    is a CI static step, and `test-rustfs-battery.sh` is an accepted-manual owner gate (data-dev, every objectstore
    pin bump); DEF-06 is fixed (`9999f2e`): all ten supported web surfaces and the Marmot catalog gate are
    phase 8c checks; remaining: the browser gate outside `--verify` (DEF-01).
- **D2 exit: NOT MET.**
  - (a) every coverage-matrix row has a live test link and a doc link — DEF-05 resolved (`3522ad7`): D2-10 client
    guard wired in CI, D2-11 CSP checks in phase 8d, D2-12 accepted-manual owner gate; DEF-06 resolved (`9999f2e`):
    D2-12 8c `objectstore :9000/health` check, D2-13 8c `marmot_catalog_gate()`, D2-14 8c `cloudbeaver :8978/`;
    gaps remain at D2-03 (failing dashboard), D2-17 (CI-only clean-room build not runnable locally).
  - (b) every component README tested against the live system — not met: the two missing READMEs are written and
    their non-destructive commands ran on 107 (`61728e9`, DEF-04 fixed), but the other READMEs were only
    read/cross-checked and their mutating commands not run in a read-only audit.
  - (c) operator runbook complete and verified — `e2e-testing/README.md` covers most modes, but the cycle and
    recovery paths were not executed here; the `docs/RETENTION.md` stale statement is fixed (`bfc2ae9`, DEF-07;
    DEF-03 fixed `b9f0136`).
  - (d) relevant docs gates pass — the automated gates pass (D1-10 `22 passed, 0 failed`; D1-11 `27 passed, 0
    failed`; D1-18 98/98); the confirmed stale claim DEF-07 is fixed (`bfc2ae9`) (DEF-03 fixed `b9f0136`, DEF-04
    fixed `61728e9`). `docs-counts` (`test_manifest_vs_docs.py`) was **4 failed** on `4f64521`
    (`AGENTS.md` 58 custom tests vs 59) and is fixed by `8acb058` (`t_3eb43232`): 22 passed, 0 failed.
  - (e) the reach map is complete — every data point reaches a semantic model, dataset, and a chart/graph —
    **MET** (`839a234` + `cb7bb33`, 2027-01-01): `docs/pdd/reach-map.yml` / `docs/pdd/reach.md` exist and `scripts/check_reach_map.py` passes
    (`55 sources (55 reach visual, 0 gap); 83 models (0 gap); 86 datasets, 174 charts; 0 gap cards`, register §3b);
    every one of the 55 ingested source tables reaches a visual (0 source gaps) and every one of the 83 model
    rows (59 marts + 24 served `semantic.metric_*` tables) reaches a chart (0 model gaps).
    `t_3927c122` closed at `c675389`, `t_7154d311` closed at `e008a71`, `t_28a1142a` closed at `0316343`,
    `t_6dbe206b` closed at `30ada01`, `t_94abe5ec` closed at `f7a46dd`, `t_474c3b27` closed at `88cf952`,
    `t_7ace43a5` closed at `a1514bd` and `t_4b92c809` closed at `839a234` + `cb7bb33` — no gap card remains.
    The D2 exit gate still reads NOT MET pending (a)–(d).
- **D3 entry: CLOSED** — D1 and D2 exit are not met and no override is recorded on this card.

Next step: DEF-01..DEF-07 are fixed/triaged (`8418c38`, `5c0cb7a`, `b9f0136`, `61728e9`, `3522ad7`, `9999f2e`, `bfc2ae9`) — then re-run the D1 gates
(including one cold-start cycle and a three-run flake measure) and update the rows they touch.
