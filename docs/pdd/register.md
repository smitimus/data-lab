# PDD register — data-lab

Updated: 2026-12-29 | Owner: data-dev | Doctrine: prime-development-directives v0.1

Audit basis: read-only audit of Gitea `admin/data-lab` main `77c8d5b` (worktree `~/mirror/wt/t_6f6ca900`), with live
checks on slot `test/107` (192.168.3.7, tree `23e93abe` — one docs-only commit behind main, `global.env` dirty as
carried). `--verify` ran 2026-12-29 12:18–12:29 EST on 107 under a 2 h slot lease (taken 12:17, released 12:34).
No stack was restarted, wiped or reseeded; no live data was written. All dates are America/New_York.

## 1. Inventory — what exists

| id | Component | Path | Entry point | State (measured 2026-12-29) |
|---|---|---|---|---|
| I-01 | PostgreSQL EDW (`grocery`) | `postgres/compose.yaml` | `bash start.sh`; container `postgres` | Up 17 h (healthy) on 107. EDW `grocery`: `mart` 53 tables, `staging` 55 views, `semantic` 24 tables, `snapshot` 3, `intermediate` 10, `ops` 6 tables + 1 view, 9 `raw_*` grocery schemas + 5 support-source raw schemas (`information_schema.tables`). Verify: raw 9,634,907 rows; 53/53 mart relations hold rows. |
| I-02 | Airflow orchestration | `airflow/compose.yaml` | `bash start.sh`; containers `airflow-redis`, `-apiserver`, `-scheduler`, `-dag-processor`, `-worker`, `-triggerer` (+ one-shot `-init`, `-cli`) | Up 17 h (dag-processor 8 h), healthy. 21 DAG modules compile, 19 import clean, 12 unique dag_ids (`python3 ci/lint_dags.py`). Airflow metadata: 12 DAGs, 0 paused; last runs all `success` (`dag_run`, test/107). |
| I-03 | Verisim Grocery source | `verisim-grocery/compose.yaml` | container `verisim-grocery` (:5499 DB, :8010 API, :8501 UI) | Up 2 h (healthy), image 1.3.17 pinned; `health` 200, UI 200 (8c). Verify parity passed for 4 feeds (pos.transactions 104,620 ≤ 104,998; transaction_items 475,154 ≤ 476,831; timeclock.events 9,603 ≤ 9,754; hr.employees 147 ≤ 150). |
| I-04 | Verisim Support source | `verisim-support/compose.yaml` | container `verisim-support` (:5501 DB, :8013 API, :8503 UI) | Up 2 h (healthy), image 1.3.17 pinned; 14 source tables for the support pipeline. No README (DEF-04). |
| I-05 | Superset BI | `superset/compose.yaml`, seed scripts `superset/*.py` | `superset-setup` one-shot; `bash superset/verify_seed.sh`; UI :8088 | Up 17 h (healthy). Superset DB: 14 dashboards, 137 charts (`slices`), 76 datasets (`tables`). 8a checks: datasource_id / query_context all set; registry↔dashboard pairs 26. DOM gate 13/14 dashboards clean; `pipeline-health` 4/5 tiles error (DEF-01). |
| I-06 | CloudBeaver SQL IDE | `cloudbeaver/compose.yaml`, seed `cloudbeaver/seed/` | container `cloudbeaver` :8978 + `csp-cloudbeaver` | `cloudbeaver` Up 14 h; sidecar Up 5 h healthy. Offline seed guard `test-cloudbeaver-seed.sh` PASS. Not in 8c endpoint sweep (DEF-06). |
| I-07 | Homepage portal | `homepage/compose.yaml` | container `homepage` :80 + `csp-homepage` | Both Up 5 h (healthy). No live health check in `--verify` (DEF-06). |
| I-08 | dbt Docs | `dbt-docs/compose.yaml` | container `dbt-docs` :8082 + `csp-dbt-docs` | Up 17 h / Up 5 h healthy. No README (DEF-04). |
| I-09 | Dockhand | `dockhand/compose.yaml` | container `dockhand` :3000 (loopback only) | Up 5 h (healthy). Offline `test-dockhand-loopback.sh` PASS=7. Not in 8c endpoint sweep (DEF-06). |
| I-10 | Objectstore (RustFS) | `objectstore/compose.yaml`, `docs/rustfs.md` | container `objectstore` :9000 (console 9001), one-shot `objectstore-init` | Up 5 h (healthy). Holds `s3://reports/exec-report/<date>/`. Image pin check (online, host 107) PASS. Battery `test-rustfs-battery.sh` has no automated caller (DEF-05). |
| I-11 | Marmot catalog | `marmot/compose.yaml`, `marmot/bootstrap.py` | containers `marmot` :8980 + `marmot-db`; `start.sh` runs `bootstrap.py` | Both Up 17 h (healthy). No live test (DEF-06). |
| I-12 | CSP sidecar proxy | `csp-proxy.py` | `csp-homepage`, `csp-cloudbeaver`, `csp-dbt-docs` sidecars | Sidecars Up 5 h (healthy). CSP checks `test-csp-proxy.py` / `test-airflow-csp.py` are manual-only (DEF-05). Doc: `docs/content-security-policy.md`. |
| I-13 | dbt grocery project | `airflow/dbt/grocery/` (`AGENTS.md`, `dbt_project.yml`, `models/`, `snapshots/`, `tests/`, `macros/`) | Airflow DAG `grocery_dbt` (`schedule=None`, triggered by `grocery_complete_pipeline`) | 41 staging views, 9 intermediate, 47 `mart_*` + `metricflow_time_spine` = 48 mart relations, 3 snapshots, 58 custom tests, 34 semantic YAMLs (28 `sm_*` models + 6 metric files), 7 macros. Latest dbt log (07:06 EST): `Done. PASS=48 … TOTAL=48` and `Done. PASS=443 WARN=0 ERROR=0 … TOTAL=443`. |
| I-14 | dbt support project | `airflow/dbt/support/` (`README.md`, `models/`, `tests/`) | Airflow DAG `support_dbt` (`schedule=None`, triggered by `support_complete_pipeline`) | 14 staging views, 1 intermediate, 5 marts, 9 custom tests; README present. `mart_support_*` 5 relations hold rows; Contact Center Operations dashboard clean in DOM scan (12 comps, 0 errs). |
| I-15 | MetricFlow semantic serve | `airflow/dags/semantic_serve.py`, `airflow/dags/grocery_semantic_serve.py`, `airflow/dags/tools/` | DAG `grocery_semantic_serve` (`schedule=None`; parent `serve` task after `transform`) | 24 `semantic.*` tables in EDW; last run success 07:06 EST. Guard `test_semantic_serve_spec.py` 384 passed, 0 failed. |
| I-16 | Retention | `airflow/dags/grocery_retention.py`, `airflow/dags/tools/apply_retention.py`, `docs/RETENTION.md` | DAG `grocery_retention` (`0 5 * * *`) | Last run success 00:00 EST (17 runs). Policy doc count drift DEF-07. |
| I-17 | Ops volume history | `airflow/dags/grocery_ops_volume.py`, `airflow/dags/tools/record_volume_history.py` | DAG `grocery_ops_volume` (`35 * * * *`) | Last run success 11:35 EST (379 runs). Writes 6 `ops` tables + 1 view. Worker suite `test_ops_volume.py` in 8a-vii PASS. |
| I-18 | Exec report S3 export | `airflow/dags/exec_report_s3_export_dag.py`, `airflow/dags/export_exec_report.py`, `reporting/schedule_exec_report.py` | DAG `exec_report_s3_export` (`0 6 * * *`) | Last run success 2026-12-29 01:00 EST (18 runs). Docs: `reporting/README.md`. |
| I-19 | Airflow metadata maintenance | `airflow/dags/airflow_metadata_maintenance.py`, `docs/metadata-db-retention.md` | DAG `airflow_metadata_maintenance` (`45 3 * * *`) | Last run success 2026-12-28 22:45 EST (17 runs). Live tier guard `test_metadata_version_retention.py` PASS. |
| I-20 | Freshness history | `airflow/dags/grocery_freshness.py` | DAG `grocery_freshness` (`0 */6 * * *`) | Last run success 07:00 EST (64 runs). Produces `mart_source_freshness` / `ops.source_freshness_history`; dashboard `pipeline-health` fails in browser (DEF-01). |
| I-21 | Alerting / layer verdict | `airflow/dags/pipeline_alerts.py`, `airflow/dags/layer_verdict.py`, `airflow/dags/pipeline_dag.py` | `on_failure_callback` wired in `build_dag` | Not exercised live (no DAG failure in audit). Worker suites `test_pipeline_alerts.py` / `test_layer_verdict.py` in 8a-vii PASS. Doc: `airflow/README.md` §Failure alerting. |
| I-22 | e2e harness | `e2e-testing/full-cycle.sh` (1,739 lines), `e2e-testing/test-*.sh` / `test-*.py` / `test_*.py` (51), `e2e-testing/dom-scan.sh`, `dom-scan.js`, `lib/`, `fixtures/` | `bash e2e-testing/full-cycle.sh [--verify\|--no-wipe]`; `bash e2e-testing/dom-scan.sh <host>` | `--verify` PASS on 107; DOM gate FAIL exit 1 (DEF-01); 41/51 suites green on brain host, 10 need slot/docker/plugin (D1-14). |
| I-23 | Field-level data suite | `data-tests/column_profile.py`, `data-tests/rules.json` (25 allow, 8 must_not_regress), `data-tests/baseline/test.json`, `data-tests/evidence/` | `python3 data-tests/column_profile.py --host <host>`; e2e phase 8b-iii | Report-only gate: 207 relations / 2,934 columns / 180 findings today; 69 findings not in baseline (DEF-02). Rules guard `test-column-profile.sh` PASS 64 assertions on 107. |
| I-24 | CI gate | `.github/workflows/data-lab-ci.yml` (2 jobs), `ci/` (`lint_dags.py`, `check_models_documented.py`, `check_manifest_vs_dag_docs.py`, `dbt-build-ci.sh`, `tests/`) | GitHub Actions on mirror `smitimus/data-lab` | Header records live green at `f4eaf09` (run 46689678866); publish from Gitea is periodic/on demand, so new Gitea commits are not gated until the next sync. Locally ran: lint OK 21/21, models documented OK 98, manifest-vs-docs 22/0 (manifest-vs-DAG docs not runnable here — no dbt). |
| I-25 | Image pins + CVE records | `docs/image-pins.md` (635 lines), `docs/image-pins.lock`, `docs/cve-scan-*.md`, `e2e-testing/verify-image-pins.sh`, `e2e-testing/test-image-pins.sh` | daily pin-drift job (infra cron, 05:45 ET; docs/image-pins.md Cadence) + `bash e2e-testing/verify-image-pins.sh --online --host root@<slot>` | Offline `test-image-pins.sh` PASS 31 cases; online `--host` 107 PASS 61 assertions, all 12 running containers match pins. |
| I-26 | Install / lifecycle scripts | `install.sh`, `init.sh`, `start.sh`, `stop.sh`, `setup.sh`, `generate-secrets.sh`, `global-env-sync.py`, `scripts/*.sh` | `bash init.sh && bash start.sh`; `bash stop.sh`; `bash setup.sh -y` | Offline guards green in the suite sweep: `test-secret-bootstrap.sh` 137, `test-secret-defaults.sh` 274, `test-start-postgres-gate.sh` 11, `test-init-sh-wipe-guard.sh` 10, `test-secret-rotation-edw-minio.sh` PASS. |
| I-27 | Documentation set | `docs/` (26 `*.md` + `image-pins.lock`), `README.md` (286 lines), `AGENTS.md` (584 lines), component READMEs (13) + `airflow/dbt/support/README.md`, `ci/README.md` | read; `e2e-testing/test-docs-gate.sh`; `python3 airflow/dags/tests/test_manifest_vs_docs.py` | Docs guards PASS (27/0 and 22/0) and models documented 98/98. Confirmed stale/missing docs: DEF-03, DEF-04, DEF-07. |

## 2. D1 — test and verify state

| id | Surface | Check / command | Live-data impact | Last run (date) | Result | Notes |
|---|---|---|---|---|---|---|
| D1-01 | Full e2e verify gate | `ssh -i ~/.ssh/hermes_migration root@192.168.3.7 'cd /opt/data-lab && bash e2e-testing/full-cycle.sh --verify'` | read-only on slot | 2026-12-29 12:18–12:29 EST (107) | **pass** — `OVERALL: PASS — e2e full cycle clean` (30 PASS, 0 FAIL) | Phases 8a-0/8a/8a-i..vii/8b/8b-ii/8b-iii/8b-iv/8c/8d. 8a-vii `TOTAL: 31 passed, 0 failed, 2 skipped`; 8b-iv `5 passed, 0 failed, 0 skipped`; 8d 7/7 controls PASS. Tree 23e93abe. |
| D1-02 | Full wipe + reseed cycle | `cd /opt/data-lab && bash e2e-testing/full-cycle.sh` | destructive (wipes `_conf/`, reseeds) | not run (2026-12-29) | **not-run** | Forbidden by this card; needs an explicit window and lease. Not a cold-start pass. |
| D1-03 | No-wipe cycle | `cd /opt/data-lab && bash e2e-testing/full-cycle.sh --no-wipe` | mutating (backfill/pipeline/re-seed) | not run (2026-12-29) | **not-run** | Excluded by the read-only constraint; not needed for `--verify`. |
| D1-04 | Source reset cycle | `cd /opt/data-lab && bash e2e-testing/verisim-reset-cycle.sh` (and `--probe`) | destructive to source data (`--probe` is read-only) | not run (2026-12-29) | **not-run** | Destructive path excluded; `--probe` capability check also not run in this audit. Offline control-flow guard `test-verisim-reset-cycle.sh` PASS (5 cases). |
| D1-05 | Browser DOM gate (final gate) | `SUPERSET_PASSWORD=<slot global.env SUPERSET_ADMIN_PASSWORD> bash e2e-testing/dom-scan.sh 192.168.3.7` (from brain host, node 26.13.1, Chromium 159) | read-only HTTP against slot | 2026-12-29 12:30 EST | **fail** — `DOM SCAN: FAIL (exit 1) — 13 clean, 1 with error tiles, 0 wrong page (4 error tile(s) total)` | `pipeline-health`: comps 5, errs 4 (Source Health Now, Freshness Status Mix, Source Age Over Time, Oldest Source Tables); js_errors 500 + 400. DEF-01. Not invoked by `--verify` (`full-cycle.sh:1415-1425` prints the command only). |
| D1-06 | dags/tests battery — static tier (local) | `python3 airflow/dags/tests/run_all.py` and `--hermetic`; `--list` for classification | none (offline) | 2026-12-29 12:20 EST | **pass** — `TOTAL: 13 passed, 0 failed, 0 skipped`; `checks: 764 passed, 0 failed (from 11 suite(s) that print a tally)`; `--hermetic` same 13/0/0 764 | Header: `airflow package: no \| psycopg2: no`; repo tree at 77c8d5b. `--list`: 13 static + 20 worker + 5 live = 38 registered, 0 unclassified, 0 missing. |
| D1-07 | dags/tests battery — static + worker in cycle (8a-vii) | `docker exec -e PYTHONPATH=/opt/airflow/dags -e REQUIRE_SOURCE_CONTRACT=1 airflow-worker python /opt/airflow/dags/tests/run_all.py --tier static --tier worker --skip test_manifest_vs_docs.py --skip test_semantic_serve_spec.py` (run by `--verify` on 107) | read-only on slot (2 repo-tree suites skip in worker) | 2026-12-29 12:22 EST | **pass** — `TOTAL: 31 passed, 0 failed, 2 skipped` | The 2 skips are the repo-tree suites (`test_manifest_vs_docs.py`, `test_semantic_serve_spec.py`); they ran green on the host at D1-06 / D1-10. |
| D1-08 | dags/tests battery — live tier (8b-iv) | `docker exec -e PYTHONPATH=/opt/airflow/dags airflow-worker python /opt/airflow/dags/tests/run_all.py --tier live` (run by `--verify` on 107) | read-only/self-cleaning scratch schemas on slot | 2026-12-29 12:27 EST | **pass** — `TOTAL: 5 passed, 0 failed, 0 skipped` | Self-cleaning suite per `airflow/README.md`. |
| D1-09 | dbt build + tests (grocery) | Airflow `grocery_complete_pipeline` → `grocery_dbt`; read back `docker exec airflow-worker grep "Done. PASS=" /opt/airflow/dbt/grocery/logs/dbt.log \| tail -2` | mutating (writes EDW) — not re-run | last pipeline run 2026-12-29 07:06 EST | **pass** (observed from log, not re-run) | `Done. PASS=48 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=48` (07:06:07) and `Done. PASS=443 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=443` (07:06:28). Direct `dbt` is not on the brain host PATH; a fresh run would write tables. Docs guard separately 22/0 (D1-10). |
| D1-10 | dbt docs-count guard | `python3 airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery` | none (offline, tree + package lock) | 2026-12-29 12:19 EST | **pass** — `22 passed, 0 failed` | Also ran in `--verify` 8a-vi: `PASS dbt docs counts match the tree`. |
| D1-11 | Docs gate suite | `bash e2e-testing/test-docs-gate.sh` | none (offline) | 2026-12-29 12:26 EST | **pass** — `test-docs-gate.sh: 27 passed, 0 failed` | Part of D1-14 sweep. |
| D1-12 | Field-level column profile (8b-iii) | `python3 data-tests/column_profile.py --host 192.168.3.7` (run as phase 8b-iii by `--verify`) | read-only EDW | 2026-12-29 12:27 EST | **report-only rc=1** — `207 relations / 2934 columns / 180 findings (all_null=12,all_zero=22,constant=128,future_dates=16,negative_measure=2)` | Baseline compare against `data-tests/baseline/test.json` (key `(rule,table,column)`, `column_profile.py:354-356`): 158 known, **69 new**, 47 resolved. Report-only by design (`full-cycle.sh` 8b-iii), not a pass/fail gate. DEF-02. |
| D1-13 | Column-profile rule guard | `bash e2e-testing/test-column-profile.sh` | needs postgres binaries or docker; self-contained cluster | 2026-12-29: on 107 PASS 64 assertions; brain host rc=2 | **pass on slot** / **not-run on brain host** | `COLUMN PROFILE TESTS: PASS (64 assertions)` from `--verify` 8d on 107; bare host says `REFUSED: no postgres server binaries … and no working docker`. |
| D1-14 | Offline e2e suite sweep | 51 suites: `bash e2e-testing/test-<name>.sh` / `python3 e2e-testing/test-<name>.py` / `python3 e2e-testing/test_<name>.py` run once each from the worktree (150 s cap) | mixed — see `### D1 suite sweep detail` below | 2026-12-29 12:22–12:26 EST (49 hyphen-suffixed suites); the 2 `test_*.py` suites re-run 2026-12-29 12:48 EST | **41 pass / 6 fail / 3 refused / 1 timeout on brain host; the 7 slot-battery ones passed on 107 in D1-01** | The 7 slot-only suites (column-profile, mart-probe, freshness-history-guard, staging-view-swap, loyalty-cohort-fanout, superset-csrf, rate-limits) are the 8d battery and all PASSED on 107 (`--verify`). The 3 others fail/refuse only for absent host prerequisites (CSP plugin, docker daemon, live ports). Per-suite table below. |
| D1-15 | Image-pin negative guard | `bash e2e-testing/test-image-pins.sh` | none (offline) | 2026-12-29 12:25 EST | **pass** — `PIN NEGATIVE TESTS: PASS (31 cases)` | Part of D1-14 sweep. |
| D1-16 | Image pins vs running containers | `cd ~/deploy/data-lab && bash e2e-testing/verify-image-pins.sh --online --host root@192.168.3.7 --ssh-key ~/.ssh/hermes_migration` | read-only slot + registry probes | 2026-12-29 12:48 EST | **pass** — `IMAGE PIN CHECK: PASS (61 assertions)` | All 12 running containers on 107 match pinned digests (incl. slot-local hawser); registry probes answered (no 429). |
| D1-17 | DAG lint | `python3 ci/lint_dags.py` | none (offline) | 2026-12-29 12:20 EST | **pass** — `OK: 21/21 compile, 19 import clean, 12 DAG modules declare 12 unique dag_ids` | One import-inconclusive (`support_ingest_api`), one not import-checked by design (`grocery_ingest_api`). |
| D1-18 | Model documentation contract | `python3 ci/check_models_documented.py` | none (offline) | 2026-12-29 12:48 EST | **pass** — `OK: all 98 models are documented and every documented model has a .sql` | |
| D1-19 | Manifest vs DAG docs inventory | `python3 ci/check_manifest_vs_dag_docs.py` | none (offline; needs dbt-core) | not run (2026-12-29) | **not-run** | Prints `CANNOT RUN: dbt parse did not produce a manifest (rc=127) … dbt is not on PATH`. CI-only surface. |
| D1-20 | dbt build on throwaway postgres (CI) | `bash ci/dbt-build-ci.sh` (GitHub Actions `dbt build (blocking)`) | none beyond a CI service container | not run (2026-12-29) | **not-run** | CI-only (needs dbt-core + postgres service); not executed on the brain host. |
| D1-21 | Cold-start end-to-end | full wipe cycle (D1-02) | destructive | not run (2026-12-29) | **not-run** | D1 exit criterion (a); last recorded repo baseline is a 2026-08-31 full-wipe PASS (`e2e-testing/README.md` Known-good baseline), not re-verified today. |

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
| D1-S02 | `test-airflow-csp.py` | `python3 e2e-testing/test-airflow-csp.py` | offline/live slot/manual-only | 2026-12-29 | brain host rc=1 (needs plugin at `$CSP_PLUGIN` + airflow image); manual-only, DEF-05 |
| D1-S03 | `test-armed-dags.sh` | `bash e2e-testing/test-armed-dags.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: ARMED-DAG TESTS: PASS (33 assertions) |
| D1-S04 | `test-cloudbeaver-seed.sh` | `bash e2e-testing/test-cloudbeaver-seed.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: CLOUDBEAVER SEED: PASS |
| D1-S05 | `test-column-profile.sh` | `bash e2e-testing/test-column-profile.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `COLUMN PROFILE TESTS: PASS (64 assertions)` |
| D1-S06 | `test-csp-proxy.py` | `python3 e2e-testing/test-csp-proxy.py` | offline/live slot/manual-only | 2026-12-29 | brain host rc=1 (needs live slot public ports); manual-only, DEF-05 |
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
| D1-S18 | `test-full-cycle-guard.sh` | `bash e2e-testing/test-full-cycle-guard.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: GUARD TESTS: PASS (11 cases, 40 assertions) |
| D1-S19 | `test-full-cycle-no-wipe.sh` | `bash e2e-testing/test-full-cycle-no-wipe.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: NO-WIPE TESTS: PASS (72 assertions) |
| D1-S20 | `test-harness-quoting.sh` | `bash e2e-testing/test-harness-quoting.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: HARNESS QUOTING GUARD: PASS (8 self-check cases) |
| D1-S21 | `test-health-probe-gate.sh` | `bash e2e-testing/test-health-probe-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PROBE-GATE TESTS: PASS (14 assertions) |
| D1-S22 | `test-image-pins.sh` | `bash e2e-testing/test-image-pins.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PIN NEGATIVE TESTS: PASS (31 cases) |
| D1-S23 | `test-init-sh-wipe-guard.sh` | `bash e2e-testing/test-init-sh-wipe-guard.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0:   PASS=10 FAIL=0 |
| D1-S24 | `test-loyalty-cohort-fanout.sh` | `bash e2e-testing/test-loyalty-cohort-fanout.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `LOYALTY FAN-OUT: PASS (37 assertions)` |
| D1-S25 | `test-mart-probe.sh` | `bash e2e-testing/test-mart-probe.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `MART PROBE TESTS: PASS (11 assertions)` |
| D1-S26 | `test-pg-tls.sh` | `bash e2e-testing/test-pg-tls.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: === Result: 0 failure(s) === |
| D1-S27 | `test-rate-limits.sh` | `bash e2e-testing/test-rate-limits.sh` | slot-only (read-only / scratch) | 2026-12-29 | slot-only; PASS on 107 in D1-01 8d: `RESULT: PASS (5/5 checks)` |
| D1-S28 | `test-raw-contract-gate.sh` | `bash e2e-testing/test-raw-contract-gate.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: 12 passed, 0 failed |
| D1-S29 | `test-repair-timeclock-break-pairs.sh` | `bash e2e-testing/test-repair-timeclock-break-pairs.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: PASS (26 checks) |
| D1-S30 | `test-rustfs-battery.sh` | `bash e2e-testing/test-rustfs-battery.sh` | offline/live slot/manual-only | 2026-12-29 | brain host rc=2 (no docker daemon access); manual-only, DEF-05 |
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
| D1-S48 | `test-verisim-reset-client.py` | `python3 e2e-testing/test-verisim-reset-client.py` | none (offline on brain host) | 2026-12-29 | pass — rc=0: WIPE-CHECK TESTS: PASS (30 assertions) |
| D1-S49 | `test-verisim-reset-cycle.sh` | `bash e2e-testing/test-verisim-reset-cycle.sh` | none (offline on brain host) | 2026-12-29 | pass — rc=0: RESET-CYCLE TESTS: PASS (5 cases, 18 assertions) |
| D1-S50 | `test_pipeline_health_seed.py` | `python3 e2e-testing/test_pipeline_health_seed.py` | none (offline) | 2026-12-29 | pass — rc=0: `test_pipeline_health_seed.py: 27 passed, 0 failed` |
| D1-S51 | `test_support_ops_seed.py` | `python3 e2e-testing/test_support_ops_seed.py` | none (offline) | 2026-12-29 | pass — rc=0: `test_support_ops_seed.py: 7 passed, 0 failed` |

## 3. D2 — end-to-end coverage and docs

| id | Path (entry → transform → output) | Automated test | Doc | State |
|---|---|---|---|---|
| D2-01 | Grocery: `verisim-grocery` (API :8010) → `grocery_ingest_api` (41 tables) → `raw_*` → dbt `grocery` staging → intermediate → marts → Superset / dbt-docs / Marmot | `full-cycle.sh --verify` 8a/8b/8c (D1-01); `run_all.py` (D1-06/07/08); dbt tests (D1-09) | `README.md`, `AGENTS.md` §Pipeline Data Flow, `airflow/README.md`, `airflow/dbt/grocery/AGENTS.md`, `superset/README.md` | covered; live `--verify` PASS. Browser DOM exception: `pipeline-health` tiles (DEF-01). |
| D2-02 | Support: `verisim-support` → `support_ingest_api` (14 tables → 5 raw schemas) → dbt `support` → `mart_support_*` (5) → Contact Center Operations dashboard | `test_support_ingest_contract.py`, `test_support_ingest_transition.py`, `test_support_keyset_pager.py`, `test_support_load_order.py`, `test_support_complete_pipeline.py` (8a-vii PASS); `--verify` 8b: 53/53 mart relations hold rows | `airflow/dbt/support/README.md`, `AGENTS.md` §Support Source Tables Contract | covered; support dashboard clean in DOM scan (12 comps, 0 errs). `verisim-support/` has no README (DEF-04). |
| D2-03 | Freshness: source/EDW load clocks → `grocery_freshness` → `ops.source_freshness_history` → `mart_source_freshness` → `pipeline-health` dashboard | `test_freshness_history.py` (8a-vii), `test-freshness-history-guard.sh` (8d PASS `NEGATIVE CONTROL: 6 passed, 0 failed`), column profile | `airflow/README.md` §"Freshness is stored as history", `superset/create_pipeline_health_dashboard.py` header | **gap → failing**: `pipeline-health` 4/5 tiles error in browser (DEF-01); no doc section covering the dashboard itself beyond the seed docstring. |
| D2-04 | Alerting: Airflow DAG failure → `pipeline_alerts.on_failure_callback` + `layer_verdict` → webhook | `test_pipeline_alerts.py`, `test_layer_verdict.py` (8a-vii PASS) | `airflow/README.md` §Failure alerting, `docs/mart-unverified-alert.md` | covered by worker suites; live failure path not exercised in this audit. |
| D2-05 | Retention: raw layer (32 d) + verisim source (31 d) → `grocery_retention` → `ops.retention_runs`, refreshed raw; `refresh_rederived` mirror | `test_retention_registry.py` (static 71 checks), `test_retention_guard_live.py` (live tier PASS) | `docs/RETENTION.md`, `airflow/README.md` §6-hourly cadence | covered; doc count drift DEF-07. |
| D2-06 | Semantic serve: `grocery_complete_pipeline` → `serve` → `semantic_serve` → 24 `semantic.*` tables → Grocery Overview tiles | `test_semantic_serve_spec.py` 384 checks, `test_semantic_grain.py` 97, `test_semantic_product_key.py` 31 (static, 8a-vii/CI); 8a-ii dataset metadata PASS | `superset/README.md` §Served MetricFlow metrics, `airflow/README.md` §Served MetricFlow metrics | covered. |
| D2-07 | Exec report: `exec_report_s3_export` (06:00) → EDW mart read + Superset chart map → `s3://reports/exec-report/<date>/` (8 CSV + manifest) | `test_exec_report_export.py` (static 21 checks); `reporting/schedule_exec_report.py` manual check; last scheduled run success 01:00 EST | `reporting/README.md` §Scheduled reports | covered (static) — no live assertion in `--verify`; recorded as partial. |
| D2-08 | Ops volume: hourly `grocery_ops_volume` → `ops.edw_volume_history` / `edw_volume_daily` / `generator_volume_*` | `test_ops_volume.py` (8a-vii PASS); `test_ops_volume` also in daily run (379 runs) | `airflow/README.md` §6-hourly cadence (paragraph); no dedicated doc | covered by worker suite; documentation is a single paragraph. |
| D2-09 | Metadata DB retention: `airflow_metadata_maintenance` → `dag_version` prune (14 d, newest per dag_id) | `test_metadata_version_retention.py` (live tier PASS); `test_dag_registry_guard.py` 20 checks | `docs/metadata-db-retention.md`, `airflow/README.md` | covered. |
| D2-10 | Source reset cycle: `POST /grocery/generator/reset` → backfill → drop raw → `grocery_complete_pipeline` → reconcile | `test-verisim-reset-cycle.sh` PASS (CI); `test-verisim-reset-client.py` PASS offline but no automated caller (DEF-05) | `e2e-testing/README.md` §"The reset cycle" | **gap**: destructive cycle not run in audit; client guard unwired. |
| D2-11 | CSP: `csp-proxy.py` → homepage/cloudbeaver/dbt-docs; `airflow/plugins/csp_middleware.py` → Airflow API | `test-csp-proxy.py`, `test-airflow-csp.py` — manual-only (DEF-05); `test-dom-scan-guard.sh` PASS 1 | `docs/content-security-policy.md` | **gap**: no automated caller; manual commands only. |
| D2-12 | Objectstore (RustFS): `objectstore` container → `reports` bucket; `objectstore-init` | `test-rustfs-battery.sh` manual-only (DEF-05); image pin online PASS; `test-rustfs-battery` rc=2 on brain host (no docker daemon) | `docs/rustfs.md`, `objectstore/README.md` | partial — admission gate documented, manual only. |
| D2-13 | Marmot catalog: `start.sh` → `marmot/bootstrap.py` → EDW/dbt/airflow crawlers → catalog UI | none live (only compose/socket/secret offline checks) | `marmot/README.md` | **gap** (DEF-06). |
| D2-14 | CloudBeaver: `init.sh` renders per-host `data-sources.json` → CloudBeaver console | `test-cloudbeaver-seed.sh` PASS (CI + sweep, offline) | `cloudbeaver/README.md` | covered (offline); endpoint not in 8c (DEF-06). |
| D2-15 | Image pins/CVE: `docs/image-pins.lock` + compose digests → `verify-image-pins.sh --online --host` + daily cron | `test-image-pins.sh` PASS 31; online `--host` 107 PASS 61 | `docs/image-pins.md`, `docs/cve-decision-2026-12-28.md` | covered. |
| D2-16 | Docs counts: model/test counts in `AGENTS.md`/dbt docs ↔ dbt tree/manifest | `test_manifest_vs_docs.py` 22/0; `test-docs-gate.sh` 27/0; `check_models_documented.py` OK 98 | the docs themselves | gates pass, but stale claims outside their coverage: DEF-03, DEF-04, DEF-07. |
| D2-17 | dbt clean-room build: GitHub Actions `dbt build (blocking)` → throwaway postgres | `ci/dbt-build-ci.sh` (CI; not run locally) | `ci/README.md` | covered in CI only (publish lag to GitHub mirror); not run in this audit. |
| D2-18 | e2e harness itself: `full-cycle.sh` modes, phase guards, DOM scan guard | `test-full-cycle-guard.sh` 11 cases/40, `test-full-cycle-no-wipe.sh` 72, `test-full-cycle-drain.sh` 38, `test-harness-quoting.sh` 8, `test-dom-scan-guard.sh` 1 (sweep PASS) | `e2e-testing/README.md` | covered; stale tier counts in `airflow/README.md` are DEF-03. |

### Component docs

| id | Component | Doc | Tested from live? | State |
|---|---|---|---|---|
| DOC-01 | Airflow | `airflow/README.md` | read; `--verify` commands/gates executed on 107; not every README command run (mutating ones excluded) | stale tier counts DEF-03 |
| DOC-02 | PostgreSQL | `postgres/README.md` | read; live queries through `docker exec postgres psql` on 107 | ok (not every README command run) |
| DOC-03 | Superset | `superset/README.md` | read; `--verify` 8a seed checks + DOM gate on 107 | ok (dashboard defect is DEF-01, not this doc) |
| DOC-04 | CloudBeaver | `cloudbeaver/README.md` | no live command run; offline seed guard PASS | ok (live README commands untested in audit) |
| DOC-05 | Homepage | `homepage/README.md` | no live command run | ok (untested) |
| DOC-06 | dbt Docs | — (README.md:216 links `dbt-docs/compose.yaml`) | no | **missing — DEF-04** |
| DOC-07 | Dockhand | `dockhand/README.md` | offline loopback guard PASS; no live command | ok (untested) |
| DOC-08 | Marmot | `marmot/README.md` | no live command run; no live test exists (DEF-06) | ok doc; coverage gap |
| DOC-09 | Objectstore | `objectstore/README.md`, `docs/rustfs.md` | live image pin check PASS; battery not run (no docker) | ok (battery manual — DEF-05) |
| DOC-10 | Reporting | `reporting/README.md` | last export run observed success 01:00 EST in Airflow; no live command run | ok (untested) |
| DOC-11 | Verisim Grocery | `verisim-grocery/README.md` | health/UI 200 + parity checks on 107 | ok |
| DOC-12 | Verisim Support | — (README.md:219 links `verisim-support/compose.yaml`) | no | **missing — DEF-04** |
| DOC-13 | e2e testing | `e2e-testing/README.md` | exercised `--verify` and the suite sweep | ok (counts in this doc match today's 7-slot-battery story) |
| DOC-14 | data-tests | `data-tests/README.md` | ran column profile through `--verify` | ok (historical example labeled 2026-11-15) |
| DOC-15 | dbt grocery | `airflow/dbt/grocery/AGENTS.md` | docs guard 22/0 PASS | ok |
| DOC-16 | dbt support | `airflow/dbt/support/README.md` | docs guard package/layout checks PASS | ok |
| DOC-17 | CI | `ci/README.md` | read only; local subset of CI checks run | ok |
| DOC-18 | Root | `README.md`, `AGENTS.md` | docs guard 22/0 PASS; service-README claim false | `README.md:205` false → DEF-04 |

## 4. Open defects (D1 findings)

| id | Defect | Evidence | Severity | Card | State |
|---|---|---|---|---|---|
| DEF-01 | `pipeline-health` dashboard: 4 of 5 tiles error in the browser on test/107 while `--verify` is green | `bash e2e-testing/dom-scan.sh 192.168.3.7` → `DOM SCAN: FAIL (exit 1) — 13 clean, 1 with error tiles, 4 error tile(s)`; report: slug `pipeline-health` comps 5 errs 4 (Source Health Now, Freshness Status Mix, Source Age Over Time, Oldest Source Tables); Superset access log 12:32:07 EST: `explore_json slice_id=124` → 500, `slice_id=123` → 400; seed `superset/create_pipeline_health_dashboard.py:209,246,261,282`; `full-cycle.sh:1415-1425` prints the DOM command instead of running it. **FIXED in `8418c38`** (seed + `e2e-testing/test_pipeline_health_seed.py`): the latest-observation filter now carries both render-path shapes (`make_filter`, like the three other filtering dashboard seeds) and the line chart's `timeseries_limit_metric` is the metric object, not the bare string `age_hours`. Root cause measured on 107 before the fix: `table`/`pie` tiles (121/122) rendered "Unexpected error" with no HTTP request at all; `dist_bar` 124 → explore_json 500 `KeyError: 'expressionType'` in `merge_extra_filters` (the dashboard POST carries `extra_filters: []`); `line` 123 → 400 `Metric 'age_hours' does not exist`. Re-seeded on 107 from the commit (slot tree refreshed to `49f953b` 13:13 EST, `global.env` sha256 unchanged) and re-measured 2026-12-29 13:13–13:14 EST: `dom-scan.sh 192.168.3.7 pipeline-health` → comps 5/5, errs 0, exit 0; `dom-scan.sh 192.168.3.7` → `DOM SCAN: PASS — 14 clean, 0 with error tiles, 0 wrong page`, exit 0; `test_pipeline_health_seed.py` 33 passed / 0 failed (red control on the `259f8ab` seed: 29/0/4 fail, one per broken tile); `test-superset-provisioning.sh` 85 passed / 0 failed. `--verify` still prints the DOM command instead of running it (`full-cycle.sh:1415-1425`, unchanged — separate wiring gap) | High | `t_cdaf248c` | fixed (`8418c38`) |
| DEF-02 | Column profile has 69 findings not in the recorded baseline; baseline (2026-11-15) predates the 5 support marts | `--verify` 8b-iii log: `column-profile: 207 relations / 2934 columns / 180 findings (all_null=12,all_zero=22,constant=128,future_dates=16,negative_measure=2) rc=1`; compare `(rule,table,column)` vs `data-tests/baseline/test.json` → 158 known / 69 new / 47 resolved (examples: `mart_support_ticket_sla.tickets_unanswered` all_zero; `ops.edw_volume_history.count_error` all_null; `mart_fulfillment_operations.has_items` constant); logic `data-tests/column_profile.py:354-356`; report-only gate, flip card `t_fb454381` precondition unmet | Medium | `t_21eeeb5f` | open |
| DEF-03 | `airflow/README.md` tier counts are stale (claims 11 static / 19 worker / 5 live = 32 vs measured 13 / 20 / 5 = 38) | `python3 airflow/dags/tests/run_all.py` → `TOTAL: 13 passed, 0 failed, 0 skipped`, `checks: 764 passed, 0 failed`; `--list` → 13 static + 20 worker + 5 live (38 registered); 107 8a-vii → `TOTAL: 31 passed, 0 failed, 2 skipped`; stale lines `airflow/README.md:141` (`static \| 11`), `:142` (`worker \| 19`), `:153` (`9 + 19`), `:208` (`TOTAL: 11 passed`), `:213` (`11 passed … 725 checks`), `:271` (`9 static + 18 worker + 5 live = 32`, `1246 checks`) | Medium | `t_6a0877d5` | open |
| DEF-04 | `verisim-support/` and `dbt-docs/` have no README; root README claims "Each service has its own README" | `README.md:205` claim vs `:216` (`dbt Docs \| [dbt-docs/compose.yaml]`) and `:219` (`Verisim Support \| [verisim-support/compose.yaml]`); `ls verisim-support/` = compose.yaml + .env.example only; no `dbt-docs/README.md`; `ls */README.md` lists 13 dirs without those two | Medium | `t_aba20f26` | open |
| DEF-05 | Four e2e guards have no automated caller (CSP ×2, RustFS battery, reset-client guard) | Caller scan of `full-cycle.sh`, `e2e-testing/lib/drive_phase8d.sh`, `.github/workflows/data-lab-ci.yml`: no reference to `test-airflow-csp.py`, `test-csp-proxy.py`, `test-rustfs-battery.sh`, `test-verisim-reset-client.py`; manual-only doc sites `docs/content-security-policy.md:320,324` (CSP ×2), `docs/rustfs.md:52-55` and `e2e-testing/README.md:1220-1231` (RustFS battery); the reset-client guard has no doc site — grep finds only its own usage line `e2e-testing/test-verisim-reset-client.py:19`, and `e2e-testing/README.md:83-119` documents `test-verisim-reset-cycle.sh` only; brain-host results rc=1/1/2/0 respectively | Medium | `t_37ce8964` | open |
| DEF-06 | 8c endpoint sweep covers 5 of 10 supported web surfaces; homepage, cloudbeaver, dockhand, objectstore, marmot have no live health check; marmot has no live test at all | `e2e-testing/full-cycle.sh:1409` checks only 8080/8088/8082/8010/8501; 107 `docker ps` shows homepage, cloudbeaver, dockhand, objectstore, marmot running; `grep -rn marmot e2e-testing .github/workflows` = compose/socket/secret checks only, no live test | Medium | `t_15900a17` | open |
| DEF-07 | `docs/RETENTION.md:18` says `mart` (47 tables); grocery has 48 mart relations (47 `mart_*.sql` + `metricflow_time_spine`), 53 in schema `mart` with support | `docs/RETENTION.md:18`; `ls airflow/dbt/grocery/models/marts/*.sql \| wc -l` = 48; `AGENTS.md:486`/`airflow/dbt/grocery/AGENTS.md:3` say 48; EDW `information_schema.tables` for schema `mart` = 53 (48 grocery + 5 `mart_support_*`) | Low | `t_f36d3bfc` | open |

No other defect was found in the measured surfaces. The non-green entries in the brain-host suite sweep (D1-14)
are prerequisite absences (no docker daemon/permission, no slot ports, no CSP plugin, no postgres binaries), not
platform defects; the seven slot-only suites they include all passed on 107 in `--verify` 8d.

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
  - (d) each known operational failure has a detection check or runbook step — partial: DEF-05 (manual-only CSP
    and RustFS/reset guards) and DEF-06 (unguarded web surfaces incl. Marmot, and the browser gate outside
    `--verify`).
- **D2 exit: NOT MET.**
  - (a) every coverage-matrix row has a live test link and a doc link — gaps at D2-03 (failing dashboard),
    D2-10 (unwired reset-client guard), D2-11 (manual-only CSP checks), D2-12 (manual-only RustFS battery), D2-13
    (no live Marmot test), D2-17 (CI-only clean-room build not runnable locally).
  - (b) every component README tested against the live system — not met: two components have no README (DEF-04),
    and most READMEs were read/cross-checked but not command-tested live in a read-only audit.
  - (c) operator runbook complete and verified — `e2e-testing/README.md` covers most modes, but the cycle and
    recovery paths were not executed here; `docs/RETENTION.md` and `airflow/README.md` carry stale statements
    (DEF-03, DEF-07).
  - (d) relevant docs gates pass — the automated gates pass (D1-10 `22 passed, 0 failed`; D1-11 `27 passed, 0
    failed`; D1-18 98/98), but they do not cover the confirmed stale claims DEF-03/DEF-07 or the missing READMEs
    DEF-04.
- **D3 entry: CLOSED** — D1 and D2 exit are not met and no override is recorded on this card.

Next step: land DEF-01..DEF-07 (`t_cdaf248c`, `t_21eeeb5f`, `t_6a0877d5`, `t_aba20f26`, `t_37ce8964`,
`t_15900a17`, `t_f36d3bfc`), then re-run the D1 gates (including one cold-start cycle and a three-run flake
measure) and update the rows they touch.
