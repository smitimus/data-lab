# Data Lab CI

PR-level gate for data-lab. Card: **t_08134a54** (scaffolding) and its child
**t_7561c4b8** (enforcement semantics). Authoritative source of truth is
**Gitea** (`admin/data-lab`); the workflow runs on the GitHub **mirror**.

## What is checked, and by what

| Check | Script | Blocking? | Catches |
|---|---|---|---|
| EDW credential guards — python consumers + tracked dbt profiles | `e2e-testing/test-edw-python-credential.sh`, `e2e-testing/test-edw-credential.sh` | yes — the static job's first step after checkout | a `*.py` consumer that carries or re-resolves the EDW password (`file:line`), a tracked `profiles.yml` whose `password:` is not exactly `env_var('POSTGRES_PASSWORD', '')`, a `global.env` line docker and compose read differently, and `start.sh` losing its credential call site — see "The EDW credential guards" below |
| Superset **admin** credential guard — every login consumer, python and JS | `e2e-testing/test-superset-login-credential.sh` | yes — the same blocking step as the EDW guards (t_3431ab85) | a `superset/*.py` that POSTs `/api/v1/security/login` while carrying a literal password default (`file:line`), a `SUPERSET_ADMIN_PASSWORD` read with a literal fallback (`get(KEY, '<literal>')`, the `default='<literal>'` keyword, or `or '<literal>'`), a login whose password resolves from nowhere (no env — `os.environ.get`/`os.getenv` or the `os.environ["KEY"]` subscript — no `--pw-stdin`, no owner helper, no parameter — and a module-local `admin_password()` that returns a literal is not a source), and `e2e-testing/dom-scan.js` regaining an `env.SUPERSET_PASSWORD \|\| '<literal>'` fallback — the three shapes that were LIVE on a fresh slot: `superset-setup` exit 1 with **0 of 10+ dashboards seeded**, a 401 chart-data gate that reddened `verify_seed.sh`, and a DOM gate that could not log in and reported a platform failure. Coverage is a count **and** a name list (the eight consumers this suite expects), so a new consumer cannot widen the green silently; `dom-scan.js`'s refusal is asserted behaviourally (exit 3 naming `SUPERSET_PASSWORD`) when node is present and skipped **loudly** in the verdict when it is not |
| Image pins + the `docs/image-pins.md` §Current-state table | `e2e-testing/test-image-pins.sh` | yes — static job, second blocking step (the job's fifth step: checkout, setup-python, the static-check deps, the EDW guards, then this; t_3b04b89a) | a floating tag or an unreviewed re-point the lock does not carry, **and** the doc↔lock drift that cost three releases of silence: the Current-state table and `docs/image-pins.lock` are compared in both directions, so a stale row, a row with no lock entry and a lock entry with no row each fail naming the image — see "The image-pin guard" below |
| The other offline `e2e-testing/test-*.sh` tree guards — thirty-three suites, one step | `test-accepted-sockets.sh`, `test-armed-dags.sh`, `test-cloudbeaver-seed.sh`, `test-cve-scan.sh`, `test-dataset-metadata-gate.sh`, `test-dbt-permissions.sh`, `test-dockhand-loopback.sh`, `test-docs-gate.sh`, `test-full-cycle-drain.sh`, `test-full-cycle-guard.sh`, `test-full-cycle-no-wipe.sh`, `test-harness-quoting.sh`, `test-health-probe-gate.sh`, `test-init-sh-wipe-guard.sh`, `test-install-trivy.sh`, `test-pg-tls.sh`, `test-raw-contract-gate.sh`, `test-repair-timeclock-break-pairs.sh`, `test-secret-bootstrap.sh`, `test-secret-defaults.sh`, `test-secret-defaults-slot-aware.sh`, `test-secret-rotation-edw-minio.sh`, `test-seed-chart-identity.sh`, `test-seed-concurrent-writers.sh`, `test-seed-lookup.sh`, `test-slot-policy.sh`, `test-source-pin.sh`, `test-start-postgres-gate.sh`, `test-start-registry-sentinel.sh`, `test-start-support-step.sh`, `test-superset-provisioning.sh`, `test-superset-secret-rotation.sh`, `test-verisim-reset-cycle.sh` | yes — static job, the third `e2e-testing/` step (the job's sixth step overall, right after the pin guard; t_f8f7056d, t_42bcb66b) | thirty guards that existed, passed when a human typed the command, and had **no automated caller**: the docker.sock accepted-set, the armed-DAG contract, the CloudBeaver seed carrying no DB password, `cve-scan.sh`'s own invariants, the Superset dataset-metadata gate, world-writable dbt files, the dbt docs gate, full-cycle's drain / guard / no-wipe control flow, the `bash -c` quoting hazard, the health-probe gate, `init.sh`'s non-interactive wipe, the Postgres TLS invariants, full-cycle's phase 8a-0 wiring, the timeclock-pair repair, `global.env`'s shipped secret defaults and their slot resolution, `POSTGRES_PASSWORD`/`S3_*` rotation, the Superset seed's chart identity and writer lock and lookup, full-cycle's slot-policy gate, verisim-grocery's image pin + data contract, the postgres readiness gate, the registry sentinel, the support boot step, the Superset provisioning path, the Superset secret-key rotation and the verisim reset cycle — plus `test-secret-bootstrap.sh` (t_96c6176d, the thirty-first), which pins the env-level secret bootstrap `init.sh` runs on a fresh or wiped `_conf/` — and `test-dockhand-loopback.sh` (t_ce4519d2, the thirty-second), which pins dockhand's loopback-only publish so the unauthenticated LAN admin API cannot silently regress — and `test-install-trivy.sh` (t_1a36c4c1, the thirty-third), which drives the pinned trivy installer (`install-trivy.sh`, 0.77.0 + sha256) against stub curl/uname and pins its refusals — a sha256 mismatch, a missing local tarball or an unsupported arch installs nothing, a different version is not "already installed", and a pinned binary is left alone with no download — see "The other offline `e2e-testing` tree guards" below |
| Reset-cycle wipe/reference guard — the assertions in `e2e-testing/lib/verisim_reset.py` that certify a reset | `e2e-testing/test-verisim-reset-client.py` | yes — static job, its own blocking step right after the offline tree guards (t_37ce8964, DEF-05) | the wipe check that decides whether the reset cycle may drop the raw layer: the reset route's own `tables_cleared` accounting (a skipped relation, a zero-delete, a missing maximum, no accounting at all), the seed-only `inv.stock_levels` shelf (must NOT be cleared), the reference rows (`hr.locations`/`employees`/`pos.products`/`inv.suppliers` must survive, `pos.loyalty_members` may only grow) and both API envelope shapes (bare array vs `{data,total}`). Pure stdlib (`requests` is stubbed when absent), ~0.14 s on a bare host, verdict `WIPE-CHECK TESTS: PASS (30 assertions)` |
| dbt package contract — tracked, committed `package-lock.yml`, ignored `dbt_packages/` | `airflow/dags/tests/test_manifest_vs_docs.py --packages-only` | yes — static job, before anything is installed | a project under `airflow/dbt/` that declares packages in `packages.yml` with no **tracked and committed** lock (a fresh clone resolves the latest), or a `dbt_packages/` that no **tracked, committed `.gitignore`** rule covers (every `dbt deps` dirties the tree; an untracked, local-only or non-`.gitignore` rule protects no clone) — see "The dbt package contract" below |
| dbt package **provisioning** — `start.sh` runs `dbt deps` for every project that declares packages | `e2e-testing/test-dbt-deps-provisioning.sh` | yes — static job, offline | a project under `airflow/dbt/` that nothing installs on a slot: `dbt-docs`' entrypoint is the only other `dbt deps` caller and it mounts grocery only, so a virgin slot's first `support_dbt` run died with `found 3 package(s) specified in packages.yml, but only 0 package(s) installed` (t_138e198c). Also the step's postcondition — `dbt deps` exiting 0 with an empty `dbt_packages/` is a **failure** — and that every project's `dbt_packages/` stays git-ignored, so provisioning leaves `git status` clean |
| `dags/tests` battery — the `static` tier | `airflow/dags/tests/run_all.py` | yes — static job, after PyYAML | two of the 34 suites in `airflow/dags/tests/` had a caller and there was no runner, so a suite that asserted nothing was indistinguishable from one that passed: `test_support_ingest_contract.py` was pytest-style with no `__main__`, exited 0 and printed nothing (t_bddc7add). The battery runs the 11 hermetic suites behind one entrypoint and prints `N passed, M failed`; it FAILS on a `test_*.py` its registry does not name (so a 35th suite cannot repeat the defect) and on any suite that exits 0 **without printing anything**. Its `worker`/`live` tiers need the airflow image / a live EDW, so they gate a slot cycle rather than a PR — see `airflow/README.md`, "Running the tests in `airflow/dags/tests`" |
| DAG compile + import + DAG-id uniqueness | `lint_dags.py` | yes | a DAG that compiles but stopped being discoverable; a renamed/removed repo-local import; two DAGs sharing a `dag_id` |
| Model documentation contract | `check_models_documented.py` | yes | a model `.sql` that shipped with no YAML entry (no description, no tests, no MetricFlow exposure) and the mirror case — a YAML entry whose `.sql` is gone |
| Data rules contract | `data-tests/column_profile.py --validate-rules` | yes — static job, after the model docs contract (t_985605c8) | `data-tests/rules.json` drifts from its own contract: an `allow`/`must_not_regress` entry that is not an object, has no `column` glob, or carries no non-empty `why` (the README's "a reasonless entry is a finding in itself"), or a numeric knob out of range (the three sampling/cap knobs must be positive, `future_tolerance_ratio` non-negative). Offline (no database, no network); the same command runs in `scripts/verify-all.sh` |
| D2 reach map | `scripts/check_reach_map.py` | yes — static job, after the data rules contract (t_c92cbb06) | `docs/pdd/reach-map.yml` (rendered `docs/pdd/reach.md`) drifting from the dbt tree or the Superset seed definitions: a dbt source, mart or served semantic table with no row; a staging/mart/semantic-model/dataset/chart name that no longer exists; a dataset↔chart binding or status that disagrees with the computed graph; a gap row with no kanban card id or a gap card naming rows that do not carry it; a stale `reach.md`. Builds the dbt graph from `sources.yml`, the SQL `ref()`/`source()` graph and the semantic YAML (the manifest inputs) and extracts Superset datasets/charts from the seed modules offline (`requests` stubbed); `--manifest` optionally cross-checks a real dbt `manifest.json`. Same command as `scripts/verify-all.sh`'s `reach-map` check |
| dbt docs counts (checkout) | `airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery` | yes — static job, after the package contract (t_985605c8) | the dbt/test counts quoted in `AGENTS.md` and the model docs disagreeing with the tree — the guard `full-cycle.sh --verify` 8a-vi runs on a slot. It was skipped by the static battery (`OWN_CI_STEP`) while the only CI caller ran `--packages-only`, so nothing in CI ran the docs-count half from a checkout; offline (tree + package lock) |
| Manifest vs DAG-docs inventory | `check_manifest_vs_dag_docs.py` | yes | a model added, removed or renamed without the DAG's documentation following; a docs table naming a model the project does not have; a frozen layer **count** or a frozen per-model **name list** reappearing in `grocery_dbt.py` |
| The guard's own suite | `ci/tests/test_check_manifest_vs_dag_docs.py` | yes | the guard itself going vacuous — a guard never seen failing is not a guard |
| Slot/main test-set parity | `check_slot_test_parity.py` | **not in CI — see below** | a dbt test committed on main that is **absent from the slot**, so `dbt test` on the slot never selects it |
| Slot tree freshness | `check_slot_tree_freshness.py` | **not in CI — runs from the deploy path** | a slot that staged main's files but is **not on main's commit** (ref never moved), and a **MODEL** main has that the slot lacks — the gap the test-set guard above cannot see |
| `dbt build` against a throwaway postgres | `dbt-build-ci.sh` | yes | any model error, and any **error-severity** test failure. Step 6/7 also proves the `stg_inv_products` **degraded** arm on a second database whose `raw_inv.products` is the pre-1.3.23 shape (no `supplier_assigned_at` COLUMN): `dbt run --select stg_inv_products` must succeed and publish a typed `timestamp with time zone` NULL with `supplier_assigned_at_available = false` while the main fixture build took the real arm (`t_8f8f69c1`). Step 7/7 proves the three `not_null(fulfillment_id)` in-flight allowances both ways (`t_489e478a`): the green build must ADMIT >= 1 row with 0 in-scope NULLs per relation (the fixture's `SO02903` is `picking` and carries its fulfillment row; every other store order is `approved`), flipping `SOINFLIGHT` from `approved` to `picking` must turn all three tests `ERROR=3` with 1 row each, and restoring it must PASS |
| Semantic layer column contract | `check_semantic_columns.py` | yes | a `dimension` / `measure` / `entity` naming a column the mart it binds to does not project — the failure that `dbt parse`, `dbt build` and `dbt docs` all report as healthy |
| The column guard's negative control | `break_a_semantic_dimension.py` | yes | the guard itself going vacuous — a guard never seen failing is not a guard |
| The elasticity gate's arms, against a FIXED fixture | `ci/tests/test_price_elasticity_gate.py` | yes | an elasticity gate whose ceiling was the current maximum in disguise: a real -20.8921 fit (t = -2.24) reddened `grocery_complete_pipeline` and, through `serve`, suppressed the whole `semantic.*` layer. It pins the ratio signature (|e| = 495) as a FAILURE, the one-day-share defect as a FAILURE, a substituted estimator as a FAILURE, and the -20.8921 row as a PASS at the chosen boundary. It also pins the `is_reliable` FLAG constant `elasticity_reliability_t` to (1.9999, 2.0000] from both sides and refuses to run if the test's inline default and `dbt_project.yml`'s var disagree, so the one constant the mart and its test share cannot move silently. It also pins "a statistic never outlives its estimate" — a suppressed row carrying t = 8.6e15 at df = 1 (aaaa0013) must FAIL while the same row with the statistic nulled (aaaa0010) stays quiet (t_948c53ff). The step carries two negative controls (ceiling raised to 500, and the flag constant moved to 1.5 / 2.0001 must each break it and name the boundary row) |
| `ruff` | workflow step | no (advisory) | style, dead imports — reported as a warning, never fails the run |
| The promotion mart's flag arms, against a FIXED fixture | `ci/tests/test_promotion_gate.py` | yes | `mart_promotion_effectiveness.is_reliable` is the same unadjusted `|t| >= 2` cut, over a PER-PRODUCT statistic repeated on each product's four ad-week rows. The harness pins the `promotion_reliability_t` var to (1.9999, 2.0000] from both sides (aaaa0021 / aaaa0022), refuses to run if the test's inline default and `dbt_project.yml`'s var disagree or if the mart stops reading the var, and requires each arm to FIRE: a lift published with <3 off-ad days, a lift with no standard error, a lift below -100%, a lift with no baseline, and a lying `is_reliable` in both directions. It also pins the shape the OLD arm got wrong — aaaa0025 carries a t with only 2 off-ad days and no published lift, so `is_reliable = false` is correct and the arm must stay quiet. Two negative controls move the constant to 1.5 / 2.0001 and require each to break the harness and name the boundary row (t_af72c6c5) |
| SEMA-30's vendor-assignment epoch arms, against a FIXED fixture | `ci/tests/test_sema30_epoch_gate.py` | yes | `assert_store_orders_exclude_dsd_vendor_skus` is 0 rows on live slots (a toothless predicate is also 0) and vacuous on the CI fixture (every vendor `warehouse`). The harness reads the test SQL from the repo and pins eight rows in a scratch schema: an order written AFTER the product's current assignment is FLAGGED (teeth); one written BEFORE it is EXCLUDED (the 15,795-line Deli history class); `supplier_assigned_at_available = false` (pre-1.3.23 ingest) falls back to the UNSCOPED check rather than letting `null >= null` read as green; a present-but-NULL epoch and a missing parent order stay in scope; warehouse and inactive-DSD vendors are out of scope; and the name-join arm still resolves. The step's negative control replaces `o.created_at >= pr.supplier_assigned_at` with `true` on a throwaway copy and requires the harness to go red naming I_BEFORE (t_8f8f69c1) |
| SEMA-16's channel rule + originating-store-order epoch arms, against a FIXED fixture | `ci/tests/test_sema16_epoch_gate.py` | yes | `assert_short_ship_channel_matches_vendor_model` is 0 rows on live slots (411 / 246 unscoped Deli `receiving` short-ships on test/107 / prod/109 are excluded by the epoch scope) and vacuous on the CI fixture (`raw_inv.short_ship_events` is empty). The harness reads the test SQL from the repo and pins ten rows in a scratch schema: a `receiving` short against an active-DSD vendor whose ORIGINATING store order was written AFTER the product's assignment is FLAGGED, and a parentless `dsd_delivery` short against a warehouse vendor written after it is FLAGGED on its own clock (both arms have teeth); the receiving case whose store order was written BEFORE the assignment is EXCLUDED even though the short-ship's own dock clock is after (the Deli history class — the one row an own-clock-only scope leaks), and a `dsd_delivery` short written before it is EXCLUDED on its own clock; `supplier_assigned_at_available = false` (pre-1.3.23 ingest) falls back to the UNSCOPED check; a present-but-NULL epoch and a missing store-order parent stay in scope; correct-channel rows (warehouse+receiving, dsd+dsd_delivery) are out of scope; and a wrong-channel row whose `event_dt` is TODAY is excluded by the source's completed-day rule. Two negative controls on throwaway copies — the epoch comparison replaced by `true`, and the coalesce reduced to the short-ship's own `created_at` — must each go red naming S_RECV_BEFORE (t_1841b946, verisim t_d51fc2ca) |
| Seeded-`_conf` drift report | `scripts/check-conf-drift.sh` | **not in CI — report-only, for a slot** | a repo change that is in the tree but not in the COPY the container executes (`_conf/superset/superset_config.py`, `_conf/homepage/*.yaml`, …) |
| Raw landzone contract freshness | `check_raw_columns_fresh.py` | **not in CI — runs from the slot release gate** (`e2e-testing/full-cycle.sh` phase 8a-0, blocking) | `ci/raw_columns.py` drifting from the EDW's raw schemas in either direction: a column the EDW has and the fixture lacks (`stg_pos_combo_deals` then cannot build), or one the fixture invents and the source stopped serving (which hides a real regression) |
| The seeded-`_conf` contract | `ci/tests/test_check_conf_drift.sh` | yes | the two mechanisms above going vacuous: `--seed-only` that wipes or seeds the wrong place, a drift report that stays green on a stale copy, and a destination path that no compose mount reads |
| `shellcheck -S warning` on `ci/dbt-build-ci.sh`, `init.sh`, `scripts/check-conf-drift.sh`, `scripts/verify-all.sh`, `ci/tests/test_check_conf_drift.sh` | workflow step | yes | quoting/word-splitting bugs in the gate itself and in the seed path. ONE severity for every file: anything reported at `warning` or above fails the step; `info`/`style` are filtered by policy, so an unqualified invocation (which runs at the tool's default, the strictest level) is never the accident that reddens a run (t_08ce036e) |

There is no `|| true`, no `continue-on-error` and no severity bypass anywhere in
the blocking path. `dbt_project.yml` sets `+severity: error` (t_03a3b9fd) and
this is what finally enforces it on every PR.

### The EDW credential guards — the static job's first step (t_6186329e)

`e2e-testing/test-edw-python-credential.sh` **and**
`e2e-testing/test-edw-credential.sh` both run in the static job, as one blocking
step immediately after `actions/checkout` + `setup-python` and before anything
is installed.

* **Why both, and not just the python one.** `test-edw-credential.sh` covers the
  layer the python scan cannot see — `global.env` read two ways (compose strips
  a trailing comment, docker's `--env-file` does not) and `start.sh` keeping its
  credential call site — and then **delegates its part 5 to the python suite**,
  so running both means the python scan runs twice. Measured 3.6 s + 3.8 s —
  ~8 s for the pair — against a class that has already shipped twice; that is
  the right trade. Keeping only the python guard would leave the `global.env`
  and `start.sh` assertions with no CI caller.
* **Why they can run on a hosted runner at all** (measured, not assumed). Both
  are offline by construction: every case that executes runs on a throwaway copy
  under `$TMPDIR` (parts 1 and 4 of `test-edw-credential.sh` assert the shipped
  `global.env` / `start.sh` read-only, in place), `docker` is a stub on `PATH`,
  the python engine imports only `argparse`/`ast`/`re`/`sys`/`pathlib`, and there
  is no database and no network. Nothing in either script needs a live stack, so
  nothing was dropped.
* **What a failure looks like.** The python engine names `file:line` and the
  rule — e.g. `airflow/dags/support_ingest_api.py:163: password-literal: …`
  (the real `a33a6ca` finding) — and the profile checker names
  `airflow/dbt/profiles.yml:59: profile-password-literal`. That output IS the
  guard's product; never wrap the step in `|| true` to make a red run quiet.

This step is the **CI enforcement of `AGENTS.md`'s "no python consumer carries
the EDW literal"** rule (t_000dfe2f folds in the pending sentence; this step is
what makes it true rather than a habit) and of the matching rule for the tracked
dbt profiles. It exists because neither rule had an enforcer in CI: the support
chain (`bba24bf`, `b036b18`, merged by `t_f0a61ea2`) reintroduced a literal
password in `support_ingest_api.EDW_CONN` and in `airflow/dbt/profiles.yml`.
`main` was red from `a33a6ca` (08:15:04) until `9684733` (08:25:57) — 10 min
53 s — and the `a33a6ca` run named `airflow/dags/support_ingest_api.py:163`.
It was caught only because a worker ran the suite by hand; nothing in CI would
have run it.

Measured both directions on a throwaway copy of `main` (2026-12-03), running the
step body as `bash -e` — which is what GitHub does with a `run:` block:

| tree | step result |
|---|---|
| unmodified `main` (the tree this commit ships) | **rc=0** — `PASS (53 assertions)`, then `PASS (39 assertions)` |
| a literal password re-added to `airflow/dags/support_ingest_api.py` | **rc=1** — `airflow/dags/support_ingest_api.py:121: password-literal` in the log |
| a literal `password:` value in `airflow/dbt/profiles.yml` | **rc=1** — `airflow/dbt/profiles.yml:59: profile-password-literal` in the log |

These were measured on the dev box against the committed tree, including an
`env -i` run in which the script's own `docker` stub is what resolves on
`PATH` (no daemon is contacted). The first real GitHub run needs the mirror
publish that `t_eb8e5750` tracks; that run is the evidence for the
hosted-runner claim.

### The image-pin guard — the doc↔lock assertion (t_3b04b89a)

`e2e-testing/test-image-pins.sh` runs as the static job's second blocking step,
immediately after the credential guards and before the job installs any
dependency. It is
the negative-case suite for `e2e-testing/verify-image-pins.sh` **plus** cases
15–17 (t_c5efef3b), which compare `docs/image-pins.md` §Current state to
`docs/image-pins.lock` in both directions.

* **Why it needed a CI step at all.** The assertion is what makes the pin record
  checkable — three releases of silence went by with the table naming
  `39f53c44…` for verisim-grocery while the lock and the running stack were on
  1.3.9 — but until this step it ran **nowhere automated**: no step in this
  workflow ran `test-image-pins.sh` (before this commit the static job ran three
  `e2e-testing/` guards — the two credential suites, and
  `test-dbt-deps-provisioning.sh` further down this job — and none of them is
  this suite), and `e2e-testing/full-cycle.sh` runs the `airflow/dags/tests`
  battery, not the `e2e-testing/test-*.sh` guards. A guard whose only caller is
  a human typing the command is a habit, not a gate.
* **Offline by construction, measured not assumed.** No docker, no database, no
  network: the `--online` cases replace the registry probe with a
  record-and-answer stub, and every executing case copies the tree into a
  throwaway `mktemp -d` so one case's edit cannot explain the next one's result.
  With the tree **and** the suite at `81d4da2`: `unshare -rn bash -e
  e2e-testing/test-image-pins.sh` (a network namespace with no interfaces) exits
  **0** with `PIN NEGATIVE TESTS: PASS (26 cases)`, and the mutated tree exits 1
  under the same namespace naming the row (matrix below). The same command with
  the suite **as shipped at `b5b3c5e`** exits 1 with 24 cases and no verdict —
  the `-e` defect next, not a network dependency. Timing: 8–10 s on a warm tree,
  18 s from a fresh clone carrying a copy of `.git` (the per-case
  `cp -r "$SRC/."` takes it along). Both are far inside the static job's
  10-minute timeout.
* **`-e`-safe, and that had to be fixed to wire it here.** GitHub runs every
  `run:` block as `bash -e {0}`, and as shipped (t_c5efef3b) cases 16 and 17 did
  `out="$(table_vs_lock "$d")"; code=$?` — an assignment from a function that
  deliberately returns 1, which aborts the shell before the case counts itself.
  Measured on a clean `b5b3c5e` tree with **that tree's own (pre-fix) suite**:
  24 of 26 cases printed, **no verdict line, rc=1**, i.e. a blocking step that
  could never pass. Both call sites now capture the expected non-zero rc in an
  `if`, and the suite is green under `bash -e`, `bash -euo pipefail` and plain
  `bash` alike.
* **What a failure looks like.** The suite prints every case, so a red run names
  the image and both sides — at `81d4da2` the grocery row still carried the
  registry-prefix indirection (since retired, t_18b938c5; today the row is
  `docker.io/smiti/verisim-grocery`), so the message read
  `TABLE-VS-LOCK: FAIL — MISMATCH for '<then-prefix>/verisim-grocery': table
  39f53c449f3b… vs lock 341c874bd6de…` — and a green run reports its own verdict
  line `PIN NEGATIVE TESTS: PASS (26 cases)`. That line IS the product; never wrap
  the step in `|| true`.
* **Measured both directions** (2026-12-07, `bash -e`, the shell GitHub uses for
  `run:`). Each row names the tree **and** the suite it ran, because the pre-fix
  suite fails on a *clean* tree and a row that omits its script reproduces
  neither way:

| tree | suite | step result |
|---|---|---|
| `main` @ `81d4da2`, unmodified | as shipped at `81d4da2` (carries the `-e` fix) | **rc=0** — `PIN NEGATIVE TESTS: PASS (26 cases)` |
| `b5b3c5e`, unmodified | as shipped at `81d4da2` (the fix applied to the older tree) | **rc=0** — `PIN NEGATIVE TESTS: PASS (26 cases)` |
| `main` @ `81d4da2`, grocery row of `docs/image-pins.md` mutated to `39f53c449f3b…` | as shipped at `81d4da2` | **rc=1** — `TABLE-VS-LOCK: FAIL — MISMATCH for '<then-prefix>/verisim-grocery': table 39f53c449f3b… vs lock 341c874bd6de…`; verdict `PIN NEGATIVE TESTS: FAIL (2 of 27 cases failed)` (the mutated positive case, plus `plant changed nothing` because the fixture is already the mutant) |
| `main` @ `81d4da2`, the same mutation, under `unshare -rn` | as shipped at `81d4da2` | **rc=1** — the same mismatch line: the comparison needs no network |
| `b5b3c5e`, unmodified | as shipped at `b5b3c5e` (pre-fix) | **rc=1** — 24 of 26 cases printed, **no verdict line**: the blocking step could never have passed, which is why the `if` capture is part of this commit |
| `b5b3c5e`, the same mutation | as shipped at `b5b3c5e` (pre-fix) | **rc=1** — 23 cases printed, **no verdict line** |

A commit merged on Gitea is gated by this workflow only once the mirror publish
carries it (up to a month on the cron, or the next manual
`sync-github.sh --repo data-lab`); see the workflow header's publish-lag note.

### The other offline `e2e-testing` tree guards — thirty-three suites, one step (t_f8f7056d, t_42bcb66b; + `test-secret-bootstrap.sh`, t_96c6176d; + `test-dockhand-loopback.sh`, t_ce4519d2; + `test-install-trivy.sh`, t_1a36c4c1)

`e2e-testing/` holds 47 `test-*.sh` guards (42 at `fe0a73b` when this step was
wired; t_3431ab85 measured 44 tracked / 35 wired — see the count basis below).
Before t_f8f7056d the static job ran
exactly four of them — the two credential suites, `test-dbt-deps-provisioning.sh`
and the pin guard above — so 38 of the 42 then in the tree ran only when a human or an agent typed
the command by hand. That is the same defect t_6186329e and t_3b04b89a fixed for
their own suites. The difference between a wireable guard and a slot-only one had
to be **measured**, because a suite that *mentions* docker is not a suite that
*needs* it — most stub it on `PATH`.

**What runs.** One blocking step (the job's sixth step, the third
`e2e-testing/` step, right after the pin guard), thirty-three suites in alphabetical
order, each a plain `bash e2e-testing/<suite>.sh` line — the same shape as the
pin step and never wrapped in `|| true`. One step rather than thirty-three: the failure
mode is the same for all of them (a tree invariant drifted) and each suite prints
its own verdict line. Wave 1 (nine suites, t_f8f7056d) costs 8.9 s; wave 2
(the twenty-one below, t_42bcb66b) costs ~196 s; the post-wave addition
`test-secret-bootstrap.sh` (t_96c6176d, described after the wave-2 table)
measured 4.7 s in a fresh clone on 2026-12-20; `test-install-trivy.sh` (t_1a36c4c1,
described after the post-wave note below) measured 0.12 s on 2026-12-30. The step is therefore ~210 s against
the job's `timeout-minutes: 10`.

| suite | wall | verdict line it prints |
|---|---|---|
| `test-accepted-sockets.sh` | 3.34 s | `PASS — socket holders match docs/accepted-docker-sockets.md` |
| `test-cloudbeaver-seed.sh` | 1.42 s | `CLOUDBEAVER SEED: PASS` |
| `test-dbt-permissions.sh` | 0.43 s | `PASS — the dbt tree is not world-writable and the stack can still write it` |
| `test-init-sh-wipe-guard.sh` | 0.45 s | `PASS=10 FAIL=0` |
| `test-install-trivy.sh` | 0.12 s | `PASS=*** FAIL=0` |
| `test-pg-tls.sh` | 1.97 s | `=== Result: 0 failure(s) ===` / `All Postgres TLS invariants hold.` |
| `test-raw-contract-gate.sh` | 0.21 s | `12 passed, 0 failed` |
| `test-secret-rotation-edw-minio.sh` | 0.73 s | `SECRET-ROTATION TESTS: PASS` |
| `test-slot-policy.sh` | 0.22 s | `PASS=18 FAIL=0` |
| `test-dockhand-loopback.sh` | 0.3 s | `DOCKHAND LOOPBACK (tree): PASS=7 FAIL=0` |
| `test-source-pin.sh` | 0.09 s | `SOURCE PIN TESTS: PASS (7 assertions)` |

Measured 2026-12-07 in a fresh clone of `fe0a73b`, each suite run **individually**
(there is no cross-suite state to thank) under `unshare -rn` **and** `bash -e`.
The whole step body — the nine `bash` lines exactly as the YAML carries them, run
as `bash -e` — exits 0 in 9.3 s and prints all nine verdicts. For scale: the
hosted static job at `56092a4` (run 47935886548) is green end-to-end in **82 s**
— the pin step 10 s, this step **11 s** (`22:37:00Z → 22:37:11Z`) — against the
job's `timeout-minutes: 10`, so the budget is almost untouched.

#### Wave 2 — the `-e`-safety fix, and the twenty-one suites it unlocked (t_42bcb66b)

Wave 1 measured all 42 suites and found 21 more that were **plain-green but
aborted under `bash -e`**: `out="$(some_command_expected_to_fail 2>&1)"; rc=$?`
adopts the substitution's status, so the shell exited at the first case that
EXPECTS a refusal — the suite printed part of its cases and **no verdict line**.
They were excluded as "needs a one-pass `-e`-safety fix". That fix is this wave:
every expected-non-zero capture is now

```bash
if out="$(cmd 2>&1)"; then rc=0; else rc=$?; fi
```

and the same treatment went to the shapes that are not a plain assignment: a bare
`run_case false; rc=$?`, `wait "$A"; RC_A=$?`, a `sed` over a file a case
deliberately leaves absent, `diff | … | tr` under `set -o pipefail` (differences
ARE the expected status), a `grep -q` at the head of a pipeline, a `[ … ]` used as
a verdict, and a fixture subshell that lost `install.sh`'s own `warn`/`err`
definitions (a 127 that a plain run silently tolerated, which made a warning path
dead — the fixture now stubs them, as `install.sh:55-57` defines them).
`test-dbt-deps-provisioning.sh` carried the same idiom; it works today only
because `-e` does not cross into a child `bash` (below), and it is fixed so an
inlined invocation survives too.

**No assertion was added, removed or weakened.** Each of the 22 suites was run in
plain mode on `6cf5ea6` (origin/main before the fix) and on the fixed tree: the
verdict lines and counts are identical, and a full-output diff differs only in
paths, ports and run tags. Measured at `c212b96` in a fresh clone, individually,
under `unshare -rn` **and** `bash -e`:

| suite | wall | verdict line it prints |
|---|---|---|
| `test-armed-dags.sh` | 70.28 s | `ARMED-DAG TESTS: PASS (33 assertions)` |
| `test-cve-scan.sh` | 2.1 s | `test-cve-scan.sh: PASS (64 assertions)` |
| `test-dataset-metadata-gate.sh` | 0.29 s | `test-dataset-metadata-gate.sh: 30 passed, 0 failed` |
| `test-docs-gate.sh` | 0.54 s | `test-docs-gate.sh: 27 passed, 0 failed` |
| `test-full-cycle-drain.sh` | 5.25 s | `DRAIN TESTS: PASS (38 assertions)` |
| `test-full-cycle-guard.sh` | 4.7 s | `GUARD TESTS: PASS (26 cases, 81 assertions)` |
| `test-full-cycle-no-wipe.sh` | 1.06 s | `NO-WIPE TESTS: PASS (72 assertions)` |
| `test-harness-quoting.sh` | 1.81 s | `HARNESS QUOTING GUARD: PASS (8 self-check cases)` |
| `test-health-probe-gate.sh` | 0.10 s | `PROBE-GATE TESTS: PASS (14 assertions)` |
| `test-repair-timeclock-break-pairs.sh` | 0.22 s | `PASS (26 checks)` |
| `test-secret-defaults.sh` | 4.55 s | `SECRET-DEFAULT TESTS: PASS (262 assertions)` |
| `test-secret-defaults-slot-aware.sh` | 40.34 s | `test-secret-defaults-slot-aware.sh: 41 passed, 0 failed` |
| `test-seed-chart-identity.sh` | 0.29 s | `test-seed-chart-identity.sh: 26 passed, 0 failed` |
| `test-seed-concurrent-writers.sh` | 4.97 s | `test-seed-concurrent-writers.sh: 35 passed, 0 failed` |
| `test-seed-lookup.sh` | 0.36 s | `test-seed-lookup.sh: 31 passed, 0 failed` |
| `test-start-postgres-gate.sh` | 55.19 s | `GATE TESTS: PASS (11 assertions)` |
| `test-start-registry-sentinel.sh` | 0.07 s | `SENTINEL TESTS: PASS (22 checks)` |
| `test-start-support-step.sh` | 0.19 s | `SUPPORT-STEP TESTS: PASS (30 checks)` |
| `test-superset-provisioning.sh` | 2.89 s | `test-superset-provisioning.sh: 76 passed, 0 failed` |
| `test-superset-secret-rotation.sh` | 2.95 s | `SUPERSET-SECRET-ROTATION TESTS: PASS (65 assertions)` |
| `test-verisim-reset-cycle.sh` | 0.11 s | `RESET-CYCLE TESTS: PASS (5 cases, 18 assertions)` |

`test-dbt-deps-provisioning.sh` (the 22nd) keeps its own step below; it is
`=== all 35 checks passed ===` in 0.15 s.

**Post-wave addition — `test-secret-bootstrap.sh` (t_96c6176d), not part of the
22.** The suite did not exist at `6cf5ea6` or `c212b96`; it is a new guard for
the env-level secret bootstrap `init.sh` runs on a fresh or wiped `_conf/`, so it
belongs to neither the wave-2 fix nor the wave-2 numbers. Measured on its own
2026-12-20 in a fresh clone of `5383fab` on this host (plain, under `bash -e` and
under `unshare -rn`): **4.7 s**, `SECRET-BOOTSTRAP TESTS: PASS (136 assertions)`,
rc 0 in all three modes. It sits alphabetically inside the same step, as its
thirty-first suite.

**Post-wave addition — `test-install-trivy.sh` (t_1a36c4c1), the thirty-third
suite.** A new offline guard for `e2e-testing/install-trivy.sh` (the pinned trivy
0.77.0 installer the deploy's app-layer step runs; see `docs/image-pins.md`,
"Cadence"). It drives the real installer against stub `curl`/`uname` and pins the
refusals: a sha256 mismatch, a missing local tarball or an unsupported arch installs
nothing; a different version is not "already installed"; a pinned binary is left
alone with no download. Measured on its own 2026-12-30 in a worktree of origin/main
on this host (plain, `bash -e`, `unshare -rn`, `unshare -rn bash -e`): **0.12 s**,
`PASS=22 FAIL=0`, rc 0 in all four modes; `TRIVY_TEST_LIVE=1` under `bash -e`
(real GitHub download, second run idempotent) prints `PASS=27 FAIL=0`, rc 0. Every
expected-non-zero capture is an `if out="$(…)"; then rc=0; else rc=$?; fi`, so the
suite is `-e`-safe — before that fix it aborted at case 2 under `bash -e` with no
verdict line.

**Two environment facts, measured rather than assumed.**
`test-seed-concurrent-writers.sh` binds a fake Superset API on `127.0.0.1`, so
its `unshare -rn` proof needs `ip link set lo up` inside the namespace — with
loopback DOWN it fails at the first case (33 assertions instead of 35, and the
two it self-SKIPs as root are printed as `SKIPPED (root ignores the directory
mode)`, not silently dropped). Every runner has loopback up.
`test-superset-provisioning.sh` prints **76** assertions with PyYAML and **67**
without it — it SKIPs the registry-gate block loudly — which is why
`pip install pyyaml ruff` moved **before** this step (it used to run after the
`e2e-testing/` steps); a skipped assertion is not a guard.

**Offline is proven, not inferred.** `unshare -rn` gives the suite a network
namespace whose only interface is loopback, DOWN (`ip addr` shows
`lo: <LOOPBACK> … state DOWN`), so an accidental HTTP/registry/psql call would
fail rather than silently pass on this host's LAN access — the trap
`test-rate-limits.sh` fell into (below). All thirty-three suites exit 0 and print the
verdicts above in that namespace; the one that needs `lo` up is named above.

**`bash -e` is stricter than a hosted `run:` block; both directions were
measured.** GitHub runs a `run:` block as `bash -e {0}`, where `{0}` is the
*wrapper* it writes. A step body of `bash e2e-testing/x.sh` therefore runs `x`
as a child `bash` — measured `wrapper_opts=ehB` / `child_opts=hBc`, i.e. **`-e`
does not cross into the child**. The `-e` bar is kept anyway because it is the
conservative superset: a suite that aborts under `-e` would fail the step on any
runner that inlines the suite (a single-script `shell: bash` body, a `source`, a
future merge into one step). After this wave the **21 suites that aborted are
green under `-e`** (measured individually, in a fresh clone), so the option is no
longer a reason to exclude a suite; the eight still excluded are excluded for a
dependency reason, not this one.

**Wave 1 red controls — one per newly wired guard.** Each mutation was applied to
a throwaway clone of `fe0a73b`, the suite run under `bash -e`, and the tree
restored (`git status --porcelain` empty afterwards):

| suite | mutation applied to the tree it guards | result |
|---|---|---|
| `test-source-pin.sh` | `verisim-grocery/compose.yaml` image → `smiti/verisim-grocery:latest` | **rc 1** — `BAD  the record pins verisim-grocery to a floating tag ('smiti/verisim-grocery:latest') — a tag is not a version`; `SOURCE PIN TESTS: FAIL (1 of 6 assertions)` |
| `test-pg-tls.sh` | delete **both** `sslmode: verify-full` lines from `airflow/dbt/profiles.yml` (the grocery and support targets; its documented control B) | **rc 1** — `✗ control A FAILED — the copied shipped tree is not green`; the suite's own tally `=== Result: 4 failure(s) ===` (its two real checks plus the two controls that cascade off the broken shipped tree). Deleting **one** line is not enough: the suite greps the file, so the remaining occurrence leaves it **rc 0, `=== Result: 0 failure(s) ===`** |
| `test-init-sh-wipe-guard.sh` | `init.sh`'s non-TTY branch: `return 1` → `return 0` (the pre-t_f4202b79 behaviour) | **rc 1** — `FAIL  postgres sentinel was DELETED — the wipe guard is not working` |
| `test-accepted-sockets.sh` | mount `/var/run/docker.sock` into `minio/compose.yaml` | **rc 1** — `BAD  resolved set == accepted set FAIL — see docs/accepted-docker-sockets.md` |
| `test-cloudbeaver-seed.sh` | add a `"password"` key to the CloudBeaver seed | **rc 1** — `FAIL the seed has no "password" key at all (got '1' want '0')`; `CLOUDBEAVER SEED: FAIL (1)` |
| `test-dbt-permissions.sh` | re-add a world-write grant on the dbt tree to the `airflow-init` command | **rc 1** — `BAD  resolved entrypoint still grants world-write on the dbt tree` |
| `test-raw-contract-gate.sh` | turn the phase's `fail` into `pass` (the unreachable-EDW arm) | **rc 1** — `FAIL the gate does not record a verdict — its exit code would not reach the cycle's FAILED list` |
| `test-slot-policy.sh` | make the `e2e: false` refusal unreachable (`if false`) | **rc 1** — `FAIL  exit 3, wanted 2`, `names the role (missing: role 'prod')` |
| `test-secret-rotation-edw-minio.sh` | `needs_rotation()` always returns 0 (a per-host value would be re-rotated) | **rc 1** — `FAIL S3_ACCESS_KEY: second run did not report skip` |

**Wave 2 red controls — one per suite the `-e` fix unlocked.** Same method, on a
throwaway clone of the fixed tree at `c212b96` (`git status --porcelain` empty
after each; the mutation was reverted with `git checkout -- <path>`), suite run
under `bash -e`:

| suite | mutation applied to the tree it guards | result |
|---|---|---|
| `test-armed-dags.sh` | drop `support_dbt` from `full-cycle.sh`'s `ARM_NO_SCHEDULE_DAGS` | **rc 1** — `BAD  ARMED_DAGS equals the recorded contract (missing:support_dbt …)` |
| `test-cve-scan.sh` | the shortfall invariant in `cve-scan.sh` exits 0 instead of 2 | **rc 1** — `BAD  the invariant turns the truncation into exit 2 — wanted [2], got [0]`; `FAIL (1 of 64 assertions)` |
| `test-dataset-metadata-gate.sh` | `superset/verify_dataset_metadata.sh` exits 0 before doing anything | **rc 1** — `FAIL  clean: missing 'OK: all 2 dataset(s) in 'mart' match the EDW column-for-column'` |
| `test-docs-gate.sh` | `e2e-testing/lib/docs_gate.py` exits 0 before doing anything | **rc 1** — `FAIL  clean: missing 'all 2 models described with a documented grain'` |
| `test-full-cycle-drain.sh` | `competing_dag_runs()` turns an unreadable metadata DB into `return 0` | **rc 1** — `BAD  competing runs: unreadable metadata db → rc 2 (unknown, not clean)`; `FAIL (1 of 38)` |
| `test-full-cycle-guard.sh` | `verify_at_rest()` returns 0 (the slot is always "at rest") | **rc 1** — `BAD  exit code = 3` (the in-flight refusals stop refusing) |
| `test-full-cycle-no-wipe.sh` | `--no-rotate` sets `NO_ROTATE=false` (it rotates) | **rc 1** — `FAIL sha256 of the three key lines unchanged …` |
| `test-harness-quoting.sh` | `audit_quoted_bodies.py` never returns a finding | **rc 1** — `BAD  a possessive inside the phase-6 body is named at its opener …` |
| `test-health-probe-gate.sh` | `scripts/check-health-probe.sh` exits 0 unconditionally | **rc 1** — `BAD    ...and says the probe is the image's own` |
| `test-repair-timeclock-break-pairs.sh` | the repair script exits 0 before doing anything | **rc 1** — `BAD  names the offenders (missing: E1 …)` |
| `test-secret-defaults.sh` | a concrete 64-byte `AIRFLOW_SECRET_KEY` committed into `global.env` (the `b18088e` shape) | **rc 1** — `BAD  global.env AIRFLOW_SECRET_KEY is the GENERATE_ME_SECRET sentinel …`; `FAIL (5 of 262 assertions)` |
| `test-secret-defaults-slot-aware.sh` | `test-secret-defaults.sh`'s `die()` exits 0 (usage errors stop exiting 2) | **rc 1** — `test-secret-defaults-slot-aware.sh: 37 passed, 4 failed` |
| `test-seed-chart-identity.sh` | `create_missing_dashboards.py` adopts a chart by name alone (`if False:`) | **rc 1** — `FAIL  the foreign row (id=18, ds=10) is not returned` |
| `test-seed-concurrent-writers.sh` | `_superset_reconcile.py` keeps the lowest id instead of the placed row | **rc 1** — `FAIL  the PLACED (higher-id) row is the one that survives: [9, 163]` |
| `test-seed-lookup.sh` | `_superset_lookup.py` stops re-matching client-side (`return list(rows)`) | **rc 1** — `FAIL  only the named row is returned, never the 230 others: [1, 2, 3, 4, 5]` |
| `test-start-postgres-gate.sh` | `wait_for_postgres()` returns 0 without asking | **rc 1** — `BAD  slow-ready: reports how long it waited`, `BAD  socket-only init server: FAILS rather than reporting ready` |
| `test-start-registry-sentinel.sh` | `sentinel_refs()` names no refs | **rc 1** — `BAD  sentinel: exit 1`; `FAIL (12 of 22 checks)` |
| `test-start-support-step.sh` | start.sh's support probe ignores the gate's refusal (`|| true`) | **rc 1** — `BAD  gate exits 1: the boot does NOT continue`; `FAIL (3 of 30)` |
| `test-superset-provisioning.sh` | `superset/verify_registry_coverage.py` exits 0 before doing anything | **rc 1** — `FAIL  registry-empty: exit 0 (want 1)`; `69 passed, 7 failed` |
| `test-superset-secret-rotation.sh` | `scripts/superset-secret-key.sh`'s guard returns 0 instead of refusing | **rc 1** — `BAD  generate-secrets.sh refuses (exit 3) (got '0', want '3')`; `FAIL (8 of 65)` |
| `test-verisim-reset-cycle.sh` | an incapable image exits 0 while still printing NOT CAPABLE | **rc 1** — `BAD  exit code = 3 (not capable)`; `RESET-CYCLE TESTS: FAIL (1 of 18)` |
| `test-dbt-deps-provisioning.sh` | `provision_dbt_packages()` returns 0 without provisioning | **rc 1** — `BAD  alpha/dbt_packages holds its 2 packages`; `=== 11 of 35 checks FAILED ===` |

#### The one-assertion flake in this step: `grep -q` under `pipefail` (t_3229d512)

The step was measured in one heavily-reused clone for the wave-2 review — eight
runs of the same step body — and two of the eight went red, each in a
**different** suite and each on a **single** assertion:
`test-full-cycle-drain.sh` → `BAD  catch-up run: reports clearing the slot after
the wait`, `DRAIN TESTS: FAIL (1 of 38 assertions)`; and, on that run's first
attempt, `test-repair-timeclock-break-pairs.sh` → `FAIL (5 of 26 checks)`.
Neither reproduced per suite (drain 0/12 and 0/10, repair 0/60 and 0/10) and both
were 5/5 in fresh clones — the shape of a host-load flake. A **third** suite,
`test-full-cycle-guard.sh`, produced the same red on the first step-body run taken
for *this* card (under `loadavg` ≈ 8): `BAD  output contains 'the mart probe
returned nothing'` over an `$out` that printed exactly that sentence. A **fourth**,
`test-secret-defaults.sh`, produced it on the second step-body run: part 10's red
control reported `got 'SUPERSET_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD ', want
'SUPERSET_ADMIN_PASSWORD '` — i.e. it named a key as undeclared on a compose block
that declares it. It is a real race, and it lives in the **pipeline idiom**, not
in the timing:

```bash
printf '%s' "$X" | grep -qF "needle"               # 20 of these in the drain suite
docker ps --format '{{.Names}}' | grep -qx "$c"    # the repair tool's container check
```

All of these scripts run `set -uo pipefail`. `grep -q` exits the moment it matches; the
writer is then killed by SIGPIPE on whatever it had left to write, and `pipefail`
reports the PIPELINE as failed (`PIPESTATUS=141 0`) for a string that plainly
contains the needle. Measured on this host, 1500 iterations per shape at
`/proc/loadavg` 25–32, and 3000 unloaded:

| pipeline shape | false negatives, loaded | unloaded |
|---|---|---|
| `printf '%s' "$X" \| grep -qF …` (≈400-byte blob, needle mid-string) | **3 / 1500** | 0 / 3000 |
| `docker ps --format '{{.Names}}' \| grep -qx postgres` | **348 / 1500**, **467 / 1500** | 0 / 3000 |
| the same question asked without a pipeline (here-string `has` / `case`) | **0 / 1500** | — |

The drain suite asks ~20 such questions per run, so a 0.2 % per-pipeline rate is a
~4 % per-run risk: rare enough to survive a per-suite repeat loop, common enough
to hit a 30-suite step on a busy box.

Reproduced in a loop rather than per suite, in one clone under deliberate load
(32 busy loops on 8 cores, `loadavg` ≈ 25), **pre-fix** tree:

| suite | runs | red | signature |
|---|---|---|---|
| `test-full-cycle-drain.sh` | 20 | **3** | `FAIL (1 of 38 assertions)` — and a DIFFERENT assertion each time (`the dbt run it triggers is reported too`, `names what it was still waiting on`, `says the slot never came to rest`), each with its neighbouring assertions on the SAME `$OUT` passing. Only the pipeline status can differ there. |
| `test-repair-timeclock-break-pairs.sh` | 20 | **18** | `FAIL (4 … 16 of 26 checks)`, every lost check inside a whole `run` block headed `container 'postgres' is not running — is this a slot?` — including two runs at exactly the card's `FAIL (5 of 26 checks)` |
| `test-full-cycle-guard.sh` | 30 | **3** | `FAIL (1 of 81 assertions)` — again a DIFFERENT `output contains '…'` each time (`42 marts populated (…)`, `raw empty-ish (0)`, `pipeline in flight — cannot verify`), each over an `$out` that printed the needle. Its blobs are multi-KB, so its per-run rate is higher than the drain suite's; the step-body red above is one of the four observations. |
| `test-secret-defaults.sh` | 12 | **1** | the step-body run's own `got 'SUPERSET_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD ', want 'SUPERSET_ADMIN_PASSWORD '` — `airflow_env_offenders()` reports a key as undeclared whenever the `printf "%s\n" "$block" \| grep -qF` pipeline returns 141 over a block that contains the declaration (2 KB of `environment:`). Observed twice: once in a step-body run and once in this loop. |

**The repair half is a defect in the shipped tool, not only in its test.** Under
load `repair-timeclock-break-pairs.sh` refused a healthy slot with a message that
names the wrong cause.

Fixed without touching an assertion:

* `test-full-cycle-drain.sh` reads each captured blob with a `has` helper — the
  same `grep -qF -- "$2" <<< "$1"` here-string the two credential guards already
  carry (infra pitfall 30) — instead of `printf | grep -q`.
* `repair-timeclock-break-pairs.sh` takes **one** `docker ps` into a variable and
  matches the container names in-shell (`case $'\n'"$PS_NAMES"$'\n' in
  *$'\n'"$c"$'\n'*)`). That is also a better check than three separate calls, and
  it separates "docker ps failed" from "the container is not up".
* `test-full-cycle-guard.sh` reads its two text verdicts the same way (`has`), and
  turns the `[ -n "$expect" ] && { … ; check $?; }` line into an `if` so a false
  result is COUNTED instead of aborting under an inherited `-e` — the one
  non-blocking caveat the wave-2 review recorded.
* `test-secret-defaults.sh` converts the three sites that print an OFFENDER on a
  non-match (they are the ones a false negative turns into a red verdict): the
  airflow `environment:` block probe, the `DOC_ALLOW` hit matcher, and the
  tracked-md coverage check. Its remaining `| grep -q` sites read a single short
  value, i.e. one write, which cannot lose the race.
* `test-repair-timeclock-break-pairs.sh`'s stub writes its four container names in
  **separate writes with a 20 ms gap**, so the forbidden pipeline fails there
  deterministically on every run instead of only on a loaded host: the pre-fix
  script against the new stub is `FAIL (16 of 26 checks)`, every block headed
  `container 'verisim-grocery' is not running`, while the fixed script is
  `PASS (26 checks)`. Its `psql` branch also matches `dag_run` with `case` rather
  than `printf | grep -q` for the same reason (a false negative there falls
  through to reading STDIN and answers the poll with the wrong fixture). The stub
  costs the suite ~0.23 s (0.22 s → 0.45 s).

Proof, all measured on `c999e95` plus this change:

* **verdict lines and counts unchanged**: `DRAIN TESTS: PASS (38 assertions)`,
  `PASS (26 checks)`. A plain-mode output differential against the pre-fix suites
  is **0 lines** for the drain suite and differs only in the
  `run_id: manual__repair_timeclock_<UTC second>` stamp for the repair suite
  (38 ok / 26 ok lines on both sides).
* **red controls still red**, one per rewritten shape, against a doctored copy of
  `full-cycle.sh` (and, for `test-secret-defaults.sh`, against the shipped files
  with the mutation reverted afterwards): `slot clear after` → `slot clear for`
  gives `BAD  catch-up run: reports clearing the slot after the wait`;
  `|| return 2` → `|| return 0` in `competing_dag_runs()` gives `BAD  competing
  runs: unreadable metadata db → rc 2 (unknown, not clean)`; the SQL's `run_type
  is distinct from 'operator_triggered'` → `is not null` gives `BAD  competing
  runs: the SQL filters on run_type (not after the fact)` — each `FAIL (1 of 38
  assertions)`; deleting `SUPERSET_ADMIN_PASSWORD:` from `airflow/compose.yaml`
  gives `BAD  x-airflow-common declares the console credentials the DAGs read …
  (got 'SUPERSET_ADMIN_PASSWORD ', want '')` plus 2 cascading BADs; and dropping
  `docs/` from the suite's own `md_files()` gives `BAD  the prose scan covers the
  docs this class touches (got 'docs/metadata-db-retention.md
  docs/edw-credential.md ', want '')`.
* **repeat runs under the reproducing load, after the fix**: 30/30 green for each
  of `test-full-cycle-drain.sh`, `test-full-cycle-guard.sh` and
  `test-repair-timeclock-break-pairs.sh`, and 12/12 for `test-secret-defaults.sh`
  (0 red in all four) — same harness and same load as the pre-fix table above.
  `test-secret-defaults.sh` is the 262-assertion suite; its count is unchanged by this fix.
* **the whole 30-suite step body**: rc 0 in 200 s in the now-reused clone, every
  verdict line present. It is **not** green under load yet, and that is the point
  of the next paragraph: each of the three step-body runs taken under `loadavg`
  ≈ 8 found the class in a *different, then-unfixed* suite — `test-full-cycle-guard.sh`
  and `test-secret-defaults.sh` (both fixed here) and then
  `test-superset-provisioning.sh`, `FAIL  nomart: missing 'deferred: seeding now
  would ship charts'` over a log that printed that line, `74 passed, 2 failed`.
  One new suite per loaded step run is why the rest is a card and not a footnote.

#### The sweep: every `| grep -q` site measured, the exposed ones converted (t_23009e4b)

The four suites above are the ones a loaded step run happened to catch. This
sweep classified **every** `| grep -q` line left in a `pipefail` script and
converted the ones its writer makes unsafe. The counting rule — a line whose
right-hand command is `grep` with a `-q` flag, in a file that sets `pipefail`,
in a file with at least one non-comment hit — measures **86 lines in 24 files**
on `6456183` (the `t_3229d512` headline says 83; that rule spells the flag
narrower, and three of these lines carry `-qi`/`-qE`/`-qiE`).

**The mechanism, measured rather than assumed.** bash flushes a builtin's output
to a pipe **once per line**, so a single-line payload is one `write(2)` at any
size while a multi-line one is one write per line. Replayed under the same load
(32 busy loops on 8 cores, `loadavg` 23–35):

| payload | `printf '%s' "$P" \| grep -qF` | here-string `grep -qF … <<< "$P"` |
|---|---|---|
| one line, 400 B / 8 KB / 60 KB | 0 / 600, 0 / 600, 0 / 600 | 0 / 600 |
| 2 lines (85 B) | 0 / 600 | 0 / 600 |
| 4 lines (171 B) | 4 / 600 | 0 / 600 |
| 40 lines (1.7 KB) | 5 / 600 | — |
| 200 lines (8.6 KB) | 23 / 600 | — |
| 1153 lines (49.5 KB) | **359 / 600** | 0 / 600 |
| a child that writes 4 lines 20 ms apart | **20 / 20** | — |

So the exposure test is *"does the writer emit more than one write, and is the
match before the last one"* — which in practice is **a multi-line payload, or a
child process** (`docker ps`, `sed`, `awk`, `grep file`, `cat`, `probe …`). A
single-line value — a credential, a mode, a ref — is safe even at 60 KB.

**Per site.** A probe injected before every site in a copy of `6456183` captured
the bytes that site's writer really emits (80 of the 83 non-comment lines; the
other 3 are the JSON string and the two loop writers, and three more sites need a
docker/slot branch that never ran offline); each site was then replayed 300×
through **its own** grep flags and needle, at `loadavg` 23–33. 67 sites had a
replayable payload and the pipe form produced **493 false negatives in 20,100
replays** (2.5 %), 32 of the 67 sites losing at least one —
`test-superset-provisioning.sh`'s 60 KB `absent` blob lost **221 of 300**,
`test-secret-defaults-slot-aware.sh`'s 29 KB block lost 153 of 300. The same 67
payloads through the here-string form: **0 misses in 20,100**, every site 300/300.
Line numbers are the site's line in the tree measured, except
`test-dbt-permissions.sh`, refreshed after `t_c867b3cd` inserted the git-root probe
above them (`:310` → `:343`, `:366` → `:399`; `:272` → `:271` from an earlier
commit).

| suite | line | writer | payload | pipe form lost/300 | here-string miss/300 | verdict |
|---|---|---|---|---|---|---|
| `e2e-test.sh` | 295 | `echo "$dbs"` | psql table list (multi-line) | - | - | FIXED |
| `e2e-test.sh` | 301 | `echo "$datasets"` | psql table list (multi-line) | - | - | FIXED |
| `full-cycle.sh` | 1620 | `printf '%s\n' "$seen"` | run-id list (multi-line) | - | - | FIXED |
| `test-accepted-sockets.sh` | 431 | `printf '%s\n' "$RC_ACTUAL"` | resolver output (multi-line) | - | - | FIXED |
| `test-cve-scan.sh` | 203 | `grep -F "dockhand@${C:0:12}…" "$REC"` | 100 B / 2 line(s) | 0 | 0 | FIXED |
| `test-dataset-metadata-gate.sh` | 28 | `printf '%s' "$2"` | 576 B / 10 line(s) | 0 | 0 | FIXED |
| `test-dbt-deps-provisioning.sh` | 295 | `docker inspect -f '{{.State.Running}}'` | child process | - | - | FIXED |
| `test-dbt-permissions.sh` | 138 | `printf '%s\n' "$RESOLVED_INIT"` | 2119 B / 37 line(s) | 2 | 0 | FIXED |
| `test-dbt-permissions.sh` | 146 | `printf '%s\n' "$RESOLVED_INIT"` | 2119 B / 37 line(s) | 1 | 0 | FIXED |
| `test-dbt-permissions.sh` | 271 | `probe "docker exec … echo WROTE"` | child, one line | - | - | FIXED |
| `test-dbt-permissions.sh` | 343 | `probe "docker exec … dbt parse"` | child, multi-line | - | - | FIXED |
| `test-dbt-permissions.sh` | 399 | `printf '%s' "$EM"` | stat mode, one line | - | - | SAFE |
| `test-docs-gate.sh` | 30 | `printf '%s' "$2"` | 459 B / 9 line(s) | 3 | 0 | FIXED |
| `test-docs-gate.sh` | 167 | `printf '%s' "$OUT" \| grep -qF "CANNOT"` | already a here-string (the `\|\|` before grep is what the counter sees) | - | - | NOT-A-PIPELINE |
| `test-edw-credential.sh` | 68 | `# A here-string, not `printf \| grep -q`: under pipefail grep` | - | - | - | SAFE — assertion untouched (single-write payload) |
| `test-edw-credential.sh` | 257 | `sed -n '/check-edw-credential\.sh" \|\| CRED_RC/,/^fi$/p' "$ST` | 823 B / 15 line(s) | 6 | 0 | FIXED |
| `test-health-probe-gate.sh` | 53 | `WEAK='{…"\| grep -qx 1"…}'` | a JSON healthcheck string, not a pipeline | - | - | NOT-A-PIPELINE |
| `test-health-probe-gate.sh` | 94 | `printf '%s' "$OUT"` | 113 B / 1 line(s) | 0 | 0 | FIXED |
| `test-health-probe-gate.sh` | 103 | `printf '%s' "$OUT"` | 539 B / 8 line(s) | 6 | 0 | FIXED |
| `test-health-probe-gate.sh` | 105 | `printf '%s' "$OUT"` | 539 B / 8 line(s) | 0 | 0 | FIXED |
| `test-health-probe-gate.sh` | 113 | `printf '%s' "$OUT"` | 650 B / 8 line(s) | 13 | 0 | FIXED |
| `test-health-probe-gate.sh` | 115 | `printf '%s' "$OUT"` | 650 B / 8 line(s) | 4 | 0 | FIXED |
| `test-health-probe-gate.sh` | 136 | `printf '%s' "$OUT"` | 375 B / 7 line(s) | 0 | 0 | FIXED |
| `test-image-pins.sh` | 561 | `printf '%s\n' "$out"` | 234 B / 3 line(s) | 2 | 0 | FIXED |
| `test-image-pins.sh` | 578 | `printf '%s\n' "$out"` | 241 B / 3 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 110 | `printf '%s\n' "$out"` | 309 B / 6 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 113 | `printf '%s\n' "$out"` | 309 B / 6 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 114 | `printf '%s\n' "$out"` | 309 B / 6 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 119 | `printf '%s\n' "$out"` | 351 B / 6 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 122 | `printf '%s\n' "$out"` | 351 B / 6 line(s) | 2 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 129 | `printf '%s\n' "$out"` | 425 B / 7 line(s) | 0 | 0 | FIXED |
| `test-raw-contract-gate.sh` | 137 | `printf '%s\n' "$out"` | 361 B / 4 line(s) | 0 | 0 | FIXED |
| `test-secret-defaults-slot-aware.sh` | 45 | `# here-strings, NOT `printf … \| grep -q`: grep -q exits at t` | - | - | - | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults-slot-aware.sh` | 92 | `printf '%s' "$2"` | 28651 B / 377 line(s) | 153 | 0 | FIXED |
| `test-secret-defaults.sh` | 182 | `# A here-string, not `printf … \| grep -q`: under `set -o pip` | - | - | - | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 355 | `env_value "$GLOBAL" CB_ADMIN_PASSWORD` | 19 B / 2 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 447 | `printf '%s' "$(env_value "$GLOBAL" "$k")"` | 28 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 484 | `printf '%s' "$v"` | 18 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 493 | `printf '%s' "$v"` | 22 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 607 | `printf '%s' "$CB_PASS"` | 24 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 609 | `printf '%s' "$CB_PASS"` | 24 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 626 | `printf '%s' "$(env_value "$WORK/global.env" "$k")"` | 32 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 725 | `for … done \| grep -q miss` | loop writer, rewritten to a here-string | - | - | FIXED |
| `test-secret-defaults.sh` | 732 | `for … done \| grep -q miss` | loop writer, rewritten to a here-string | - | - | FIXED |
| `test-secret-defaults.sh` | 1114 | `printf '%s' "$v"` | 32 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 1163 | `printf '%s' "$(env_value "$f" "$k")"` | 32 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-secret-defaults.sh` | 1535 | `printf '%s' "$text"` | 157 B / 1 line(s) | 0 | 0 | FIXED |
| `test-secret-rotation-edw-minio.sh` | 75 | `printf '%s\n' "$OUT1"` | 7787 B / 132 line(s) | 0 | 0 | FIXED |
| `test-secret-rotation-edw-minio.sh` | 76 | `printf '%s\n' "$OUT1"` | 7787 B / 132 line(s) | 2 | 0 | FIXED |
| `test-secret-rotation-edw-minio.sh` | 94 | `printf '%s\n' "$OUT2"` | 4178 B / 117 line(s) | 2 | 0 | FIXED |
| `test-secret-rotation-edw-minio.sh` | 106 | `printf '%s\n' "$OUT3"` | 6664 B / 117 line(s) | 4 | 0 | FIXED |
| `test-seed-chart-identity.sh` | 34 | `printf '%s' "$2"` | 5538 B / 64 line(s) | 3 | 0 | FIXED |
| `test-seed-chart-identity.sh` | 37 | `printf '%s' "$2"` | 5538 B / 64 line(s) | 4 | 0 | FIXED |
| `test-seed-concurrent-writers.sh` | 38 | `printf '%s' "$2"` | 2088 B / 39 line(s) | 10 | 0 | FIXED |
| `test-seed-concurrent-writers.sh` | 39 | `printf '%s' "$2"` | 2088 B / 39 line(s) | 0 | 0 | FIXED |
| `test-seed-concurrent-writers.sh` | 472 | `cat "$WORK/a.log" "$WORK/b.log"` | 621 B / 7 line(s) | 0 | 0 | FIXED |
| `test-seed-concurrent-writers.sh` | 535 | `printf '%s' "$LP"` | 157 B / 1 line(s) | 0 | 0 | FIXED |
| `test-seed-concurrent-writers.sh` | 540 | `printf '%s' "$LP"` | 157 B / 1 line(s) | 0 | 0 | FIXED |
| `test-seed-lookup.sh` | 35 | `printf '%s' "$2"` | 1420 B / 27 line(s) | 3 | 0 | FIXED |
| `test-seed-lookup.sh` | 36 | `printf '%s' "$2"` | 1420 B / 27 line(s) | 1 | 0 | FIXED |
| `test-start-postgres-gate.sh` | 101 | `printf '%s' "$OUT"` | 67 B / 1 line(s) | 0 | 0 | SAFE — assertion untouched (single-write payload) |
| `test-superset-provisioning.sh` | 55 | `printf '%s' "$2"` | 1288 B / 18 line(s) | 7 | 0 | FIXED |
| `test-superset-provisioning.sh` | 56 | `printf '%s' "$2"` | 60223 B / 1154 line(s) | 221 | 0 | FIXED |
| `test-superset-provisioning.sh` | 262 | `printf '%s' "$out"` | 868 B / 11 line(s) | 12 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 313 | `printf '%s' "$OUT"` | 373 B / 5 line(s) | 3 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 315 | `printf '%s' "$OUT"` | 373 B / 5 line(s) | 2 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 327 | `printf '%s' "$OUT3"` | 79 B / 2 line(s) | 1 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 416 | `awk '/^start_or_fail superset$/{f=1;next} f&&/superset-secre` | - | - | - | FIXED |
| `test-superset-secret-rotation.sh` | 469 | `printf '%s' "$OUT"` | 130 B / 2 line(s) | 7 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 471 | `printf '%s' "$OUT"` | 130 B / 2 line(s) | 0 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 478 | `printf '%s' "$OUT"` | 81 B / 1 line(s) | 0 | 0 | FIXED |
| `test-superset-secret-rotation.sh` | 484 | `printf '%s' "$OUT"` | 198 B / 3 line(s) | 0 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 98 | `printf '%s' "$out"` | 438 B / 7 line(s) | 0 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 100 | `printf '%s' "$out"` | 438 B / 7 line(s) | 1 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 116 | `printf '%s' "$out"` | 480 B / 7 line(s) | 2 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 135 | `printf '%s' "$out"` | 853 B / 13 line(s) | 4 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 136 | `printf '%s' "$out"` | 853 B / 13 line(s) | 7 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 165 | `printf '%s' "$out"` | 771 B / 13 line(s) | 2 | 0 | FIXED |
| `test-verisim-reset-cycle.sh` | 166 | `printf '%s' "$out"` | 771 B / 13 line(s) | 2 | 0 | FIXED |
| `verify-image-pins.sh` | 408 | `printf '%s' "$nref"` | one line (111 B) | - | - | SAFE |
| `verify-image-pins.sh` | 433 | `printf '%s' "$ref"` | one line (26 B) | - | - | SAFE |
| `verify-image-pins.sh` | 518 | `printf '%s\n' "$LOCK_KEYS"` | - | - | - | FIXED |
| `verify-image-pins.sh` | 520 | `printf '%s\n' "$LOCK_KEYS"` | 674 B / 8 line(s) | 1 | 0 | FIXED |
| `verify-image-pins.sh` | 707 | `run_on_host 'docker version'` | child, one line | - | - | FIXED |
| `verify-registry-recovery.sh` | 187 | `run_local image inspect` | child, one line | - | - | FIXED |
| `verify-registry-recovery.sh` | 231 | `run_host image inspect` | child, one line | - | - | FIXED |

**What is left, and why it is safe.** 17 lines in 5 files still match the
counter after the sweep, and none is an exposed site. (Where a site was rewritten
on the structural argument — a child writer, or a branch that never ran offline —
its measured columns carry the payload it emits but no loss figure.)

* **12 are single-write assertions, left alone on purpose** —
  `test-secret-defaults.sh` lines 355/447/484/493/607/609/626/1114/1163
  (`env_value … | grep -qx admin`, `printf '%s' "$v" | grep -qE "$PLACEHOLDER_RE"`,
  …), `test-start-postgres-gate.sh:101`, `verify-image-pins.sh:408/433`. Each
  payload is one line, so the writer makes one `write(2)`; each measured 0/300
  in the replay above.
* `test-secret-defaults.sh:725/732` are the two loop writers, rebuilt as
  `misses="$(for … )"; grep -q miss <<< "$misses"`. The counter still lists them
  only because the line also carries `|| echo miss … grep -q`.
* `test-docs-gate.sh:167` is already a here-string — the counter is matching the
  `||` in `[ "$RC" = "2" ] || grep -qF "CANNOT" <<< "$OUT"`.
* `test-health-probe-gate.sh:53` is the `WEAK` JSON healthcheck string — data
  the suite writes into a compose file, not a pipeline.

**No assertion was weakened, and no suite changed its answer.** Verdict line and
assertion count are identical pre/post for every suite that prints a tally
(`test-raw-contract-gate.sh` 12, `test-health-probe-gate.sh` 14,
`test-docs-gate.sh` 27, `test-dataset-metadata-gate.sh` 30,
`test-seed-chart-identity.sh` 26, `test-seed-concurrent-writers.sh` 35,
`test-seed-lookup.sh` 31, `test-superset-provisioning.sh` 76,
`test-superset-secret-rotation.sh` 65, `test-verisim-reset-cycle.sh` 5 cases/18,
`test-edw-credential.sh` 39, `test-dbt-permissions.sh` PASS,
`test-image-pins.sh` 26, `test-secret-defaults.sh` 262 …), and a plain-mode
**output differential over all 42 suites is 0 lines** after normalising the tree
path, run ids, temp paths, ports, random probe-schema/archive names and
durations — 42 files compared, 0 differing. (`test-accepted-sockets.sh` prints the
count of `e2e-testing/logs/` trees it pruned, so the comparison is only stable
when both trees are in the same state; re-running it alone in both gives identical
output.)

**Red controls, one per rewritten shape**, each on a throwaway copy of the tree:

| shape | control | result |
|---|---|---|
| helper `contains()` (here-string) | needle `…documented grain` → `…grain-X` | `26 passed, 1 failed` |
| helper `absent()` | `absent seed … "Should_Not_Be_Imported"` → `"seed"` | `75 passed, 1 failed`, `FAIL seed: should not say 'seed'` |
| `$(grep … <<< "$OUT" && echo 0 \|\| echo 1)` | health-probe needle `…health check` → `…check-X` | `PROBE-GATE TESTS: FAIL (1 of 14 assertions)` |
| `grep -qF … <<< "$out"; check … $?` | `"NOT CAPABLE"` → `"NOT CAPABLE-X"` | `RESET-CYCLE TESTS: FAIL (1 of 18 assertions)` |
| BRE regex `grep -q '^PASS …' <<< "$out"` | `^PASS` → `^XPASS` | `11 passed, 1 failed` |
| `grep -q pat file1 file2` (no pipe at all) | `seed lock acquired after` → `… X` | `34 passed, 1 failed` |
| `grep -qx -- "$dag" <<< "$seen"` (phase 9) | `"$dag"` → `"X$dag"` | `ARMED-DAG TESTS: FAIL (1 of 33 assertions)` |

**The step body is green under `loadavg` ≈ 8 — measured, not assumed.** The 30
`bash e2e-testing/test-*.sh` commands of the "Offline e2e-tree guards" step,
extracted verbatim and run as `bash -e` (what the runner does) in **one reused
clone**, four times, with 8 busy loops on 8 cores (`loadavg` 6.9–11.3):

| run | tree | rc | wall | `loadavg` at end | FAIL/BAD lines |
|---|---|---|---|---|---|
| 1 | `a08f54f` | **0** | 292 s | 9.53 / 6.89 / 7.02 | 0 |
| 2 | `a08f54f` | **0** | 307 s | 9.99 / 8.78 / 7.82 | 0 |
| 3 | final commit | **0** | 285 s | 11.29 / 9.32 / 6.97 | 0 |
| 4 | final commit | **0** | 262 s | 9.39 / 9.52 / 7.66 | 0 |

Every verdict line is accounted for: **all 30 print a final verdict/summary line and
exit 0**. Measured in one pass that ran each suite on its own and recorded its `rc`
and its last output line: 30 of 30 `rc 0`, 30 of 30 with a final line, and those 30
final lines are byte-identical between the two loaded runs and the unloaded pass.
Five were wrongly described as tally-less in an earlier draft of this paragraph —
they print `CLOUDBEAVER SEED: PASS`, `test-cve-scan.sh: PASS (64 assertions)`,
`HARNESS QUOTING GUARD: PASS (8 self-check cases)`, `PASS=10 FAIL=0` /
`init.sh will not wipe a populated _conf/ without a human or --wipe.` (init-sh-wipe
guard), and `=== Result: 0 failure(s) ===` / `All Postgres TLS invariants hold.`
(pg-tls). `test-dbt-permissions.sh` prints
`PASS — the dbt tree is not world-writable and the stack can still write it`, and
`test-accepted-sockets.sh` prints
`PASS — socket holders match docs/accepted-docker-sockets.md`. The other 23 were
each checked for a final line in the same pass, but not all in one of those two
shapes: 12 print `<SUITE> TESTS: PASS (n …)`, 8 print `n passed, 0 failed`, and 3
print a shorter line — `SECRET-ROTATION TESTS: PASS`
(`test-secret-rotation-edw-minio.sh`), `PASS (26 checks)`
(`test-repair-timeclock-break-pairs.sh`) and `PASS=18 FAIL=0`
(`test-slot-policy.sh`).

**Runtime-mode captures carry `|| true` — a different trap, same class.** Three
`x="$(…)"` captures added by the sweep sit in `--runtime` branches and adopted the
command substitution's non-zero status, so a suite run under `bash -e` (how the
step invokes them) exited *silently* before printing its BAD line — where the
`if ! … | grep -q` pipeline they replaced could not (`if` conditions never trip
errexit). `|| true` keeps the output, so the diagnostic and the verdict are
unchanged in plain mode, and stops errexit from eating them:
`test-dbt-deps-provisioning.sh:295` (`docker inspect … .State.Running`),
`test-dbt-permissions.sh:271` (`probe "docker exec … touch …"`) and
`test-dbt-permissions.sh:343` (`probe "docker exec … dbt parse …"`). Measured on
this host with docker denied, in throwaway copies whose local probe fails:
`test-dbt-deps-provisioning.sh --runtime` under `bash -e` stops after the
`--- 9. runtime:` header on `a08f54f` (45 non-blank lines — `grep -c .`; `wc -l`
gives 54 — no BAD, rc 1) and prints
`BAD: container airflow-worker is not running — runtime mode needs a live slot` on
the fixed tree (46 non-blank lines, `wc -l` 55, rc 1, byte-identical to plain
mode); the two permissions
captures likewise go from a silent abort at `:271` / `:343` to
`BAD … cannot write the dbt tree` ×3 and `BAD dbt parse fails against the tightened
tree` (`checks: 18 failures: 5`), plain vs `-e` diff 0, `checks`/`failures` equal in
both modes. Static mode is untouched: `checks: 9 failures: 0` /
`=== all 35 checks passed ===`, plain differential 0 lines.

The same runtime block had one **pre-existing** capture of that shape,
`test-dbt-permissions.sh:292` (the line as it stood at `6456183`/`c7d95f4`:
`MODE_CH="$(probe "git … | grep -c 'mode change'")"`:
`grep -c` exits 1 on a clean tree — the good case — so the assignment aborted
under `bash -e` before the git and dbt-parse halves could report). This sweep left
it alone (the original `6456183` tree stops at the same line) and it was filed as
`t_06b711cb`, which landed `|| true` on that capture. Measured on a throwaway copy
under `bash -e --runtime` with docker denied: 19 lines and no verdict before, 31
lines and `checks: 18 failures: 5` / `FAIL` after, now including
`ok git records NO mode change` and `BAD dbt parse fails against the tightened
tree`. What the capture *measures* is unchanged: ''/non-numeric still reads `skp`,
`0` ok and `n` as `BAD  git sees n mode change(s)`, a `chmod +x` red control still
reports that BAD line rather than `skp` (byte-identical pre/post fix), and plain
mode is a 0-line differential with and without `--runtime`.

**That capture still read `ok` when git could not answer ABOUT THIS TREE**
(`t_c867b3cd`). `probe` folds git's stderr into the pipe, so the count came from
`grep`, never from git: two shapes were measured on the `c7d95f4` file, docker
denied. (1) A deployed directory with **no `.git` of its own inside another
checkout** — `git -C <deploy> diff --summary -- airflow/dbt` exits **0** with an
unmatched pathspec, so the suite printed `ok git records NO mode change`
(`checks: 18 failures: 5`) about a tree git never looked at. (2) A `git` that
exits 128 **silently** — also `ok`. The capture now takes git's own status (an
`if out="$(probe …)"` per call, never the pipeline's), and requires
`git rev-parse --show-prefix` to be EMPTY before it trusts a count, i.e.
`/opt/data-lab` must BE the repository root; every non-answer goes to `skp` with
the first line of git's message (bounded, not the 7 KB usage block). Measured,
`bash -e --runtime`, old vs new: (1) `--   git mode probe inconclusive (repo root
is not … — prefix 'deploy/')` (`checks: 17 failures: 5`, verdict reached), (2) the
same line naming `exit 128`; a genuine non-repo keeps its `skp` but drops from 166
log lines to 32; the clean repo, the `chmod +x` red control and plain mode (with
and without `--runtime`) are **0-line differentials** (`checks: 18 failures: 5`
and `checks: 9 failures: 0` unchanged). `CONTENT` (`status --porcelain | wc -l`)
had the same hole one line down — `wc` counted git's error text as "changes" —
so it now reports nothing when the probe above did not answer. Not closed, on
purpose: a root that IS the repo but does not track `airflow/dbt` still counts 0;
no deploy produces that shape, and closing it needs a third probe.

The same body was measured red in sequence under load before
`t_3229d512` fixed the first four suites (`FAIL (9 of 26 checks)` in
`test-repair-timeclock-break-pairs.sh`, then `74 passed, 2 failed` in
`test-superset-provisioning.sh`); neither red reproduces now.


**What is deliberately NOT wired — the other 9 suites, measured on the same
tree.** None of them hangs (`timeout 180`, slowest 70 s). Every remaining
exclusion is a *dependency* reason, not an `-e` one — that row is gone because
every suite this table says can run offline is `-e`-green (42 when the row was
written; t_3431ab85 measured 44 tracked `test-*.sh` and 35 wired — see the count
basis below):

| reason | suites |
|---|---|
| **already wired** | `test-edw-python-credential.sh` + `test-edw-credential.sh` (first step), `test-superset-login-credential.sh` (same step, t_3431ab85), `test-image-pins.sh`, `test-dbt-deps-provisioning.sh` (its own step below) — plus the **33** in the step above = 38 of the 47 |
| **needs a live slot / daemon** (refuses, or talks to a real service) — **wired into the slot release gate as `full-cycle.sh` phase 8d** (t_bfa91143) | `test-rate-limits.sh` — **not offline**: it bursts HTTP at a live slot (its default host is the dev slot's LAN address, documented in `docs/rate-limiting.md`), and its `PASS (5/5 checks)` on the dev box was this host's LAN access; it now takes the Superset credential from the slot's `global.env` (`SUPERSET_USER`/`SUPERSET_PASS`) instead of hardcoding the published default pair; `test-freshness-history-guard.sh` (`docker cp … airflow-worker`, and it now stages its own fresh copy of the deployed dags tree); `test-column-profile.sh` (a throwaway cluster — postgres server binaries **or** a `postgres:18` container; with neither it refuses exit 2, so it no longer skips with exit 3); `test-loyalty-cohort-fanout.sh` and `test-staging-view-swap.sh` (a probe schema on the live EDW, real dbt); `test-mart-probe.sh` (the shipped mart probe against the real `mart` schema); `test-superset-csrf.sh` (a slot's `_conf/superset/pip-extra` plus a live postgres/superset) |
| **vacuous green** (exits 0 but proves almost nothing) | `test-dom-scan-guard.sh` — `DOM SCAN GUARD TESTS: PASS (1 assertions)`, and part 2 `SKIPPED (no host given; pass one or set DOM_SCAN_HOST)`. One assertion plus a skipped live half is not evidence |
| **accepted manual — owner gate** (t_37ce8964, register DEF-05) | `test-rustfs-battery.sh` — needs a docker daemon, `boto3` and a Docker Hub pull of the pinned `rustfs/rustfs@sha256:…` image on a disposable container, so neither a hosted runner nor a `full-cycle.sh` phase can carry it (a cycle runs on a slot whose job is the platform's data; `docs/rustfs.md`). **Owner: data-dev. Trigger:** every `objectstore/` image pin bump — the battery (both `--fault wrong-secret` and `--fault bad-bucket` controls must exit 1) runs on the new bytes BEFORE the pin lands (last: 1.1.0, prod/109 2026-12-28, 15/15 + SIGKILL/restart durability). **Unblock condition for automation:** a scheduled/CI host with a docker daemon and boto3 (e.g. the slot pin-drift job). It has no per-cycle caller for the deep battery — phase 8c's live `objectstore :9000/health` surface check (DEF-06 fixed, `t_15900a17`) proves only that the service is up, not the 15 protocol checks |

**The count basis (t_3431ab85; +1 suite and +1 workflow caller for `test-secret-bootstrap.sh`, t_96c6176d; +1 each for `test-dockhand-loopback.sh`, t_ce4519d2; +1 suite and +1 workflow caller for `test-install-trivy.sh`, t_1a36c4c1; measured on this tree).** `ls e2e-testing/test-*.sh`
→ **47** tracked suites; the workflow calls **38** of them
(`grep -oE '^[[:space:]]*(bash|run: *bash)[[:space:]]+e2e-testing/test-[a-z0-9-]*\.sh' .github/workflows/data-lab-ci.yml | grep -o 'test-[a-z0-9-]*\.sh' | sort -u`
— anchored to command position, so a comment that *names* a suite is not a caller;
the unanchored `grep -o 'test-[a-z0-9-]*\.sh'` yields **47** — the 9 names beyond
the 38 callers are comment-only: `test-column-profile.sh`, `test-dom-scan-guard.sh`,
`test-freshness-history-guard.sh`, `test-loyalty-cohort-fanout.sh`, `test-mart-probe.sh`,
`test-rate-limits.sh`, `test-rustfs-battery.sh`, `test-staging-view-swap.sh`,
`test-superset-csrf.sh`;
`test-rustfs-battery.sh` was already comment-only before `test-install-trivy.sh` was
added and was missing from this list until the 2026-12-30 recount — at `2170c65^`
the tree measured 46 tracked / 37 callers / 46 unanchored / 9 comment-only, so the
earlier "45 / 8" was one short; `test-dockhand-loopback.sh` adds a caller, not a
comment-only name).
The rows above account for **all 9 unwired `.sh` suites**: eight need a live slot/daemon or
are a vacuous green, and `test-rustfs-battery.sh` is accepted-manual (owner gate) with the
decision recorded above and in `docs/pdd/register.md` DEF-05 (`t_37ce8964`) — the table gap
is closed. The `.py` suites are outside this `test-*.sh` count: `test-verisim-reset-client.py`
is wired as its own CI step (`t_37ce8964`), and `test-csp-proxy.py` / `test-airflow-csp.py`
are phase-8d gates.

The `test-*.sh` suites that need the airflow image or the live EDW belong to the
slot release gate (`e2e-testing/full-cycle.sh` and the `airflow/dags/tests`
`worker`/`live` tiers), which is where the job boundary above says they run.
Since t_bfa91143 the seven `.sh` suites in the row above — extended to **nine** by
`t_37ce8964`, which adds `test-csp-proxy.py` and `test-airflow-csp.py` to the battery —
are called by `full-cycle.sh` **phase 8d** — inside the verify phase, so `--verify`
reaches them too — and each one is read by exit code *and* its own verdict line, with
exit 2/3 failing the phase (a refusal is not a pass). `CONTROL_BATTERY=0` disables the
battery and prints a NOTE saying so; it exists only for the offline control-flow test.

### The dbt package contract — tracked lock, ignored workspace (t_b4420e33)

`airflow/dbt/` holds more than one dbt project (`grocery`, `support`). Each
declares dependencies in `packages.yml`, and reproducibility has two halves that
dbt itself does not enforce:

* `package-lock.yml` pins the versions a fresh clone and CI install. `dbt deps`
  writes it; if it is not **tracked**, the next clone silently re-resolves.
* `dbt_packages/` is the installed tree. If no ignore rule covers it, `dbt deps`
  leaves ~450 untracked files in `git status` and in a slot's file harvest.

`support` shipped with neither half while `grocery` had both (t_60c236cc: the
lock was an uncommitted artefact, the ignore line was a memory). No check
looked, so a third project would repeat it. The check now walks **every**
directory under `airflow/dbt/` that holds a `dbt_project.yml`:

* `packages.yml` present → `package-lock.yml` must exist, be tracked
  (`git ls-files --error-unmatch`) **and be in `HEAD`** (`git cat-file -e
  HEAD:<path>`). A lock that is `git add`ed but never committed lives in this
  machine's index only; a fresh clone and CI check out no file and resolve the
  latest versions.
* `dbt_packages/` must match a rule from a tracked and committed
  **`.gitignore`** that a clone actually honours for that path. The guard
  probes `<project>/dbt_packages/dbt_utils/dbt_project.yml`, because a
  `dbt_packages/` pattern does not match the bare, not-yet-existing directory
  path on a fresh checkout. A `git check-ignore` hit is not evidence on its
  own: the rule's source must be a tracked `.gitignore` **inside this
  repository**, the exact pattern must be in that file's `HEAD` blob, and the
  rule must still resolve for the probe with the machine's `core.excludesFile`
  disabled — the view a clone has. An untracked `.gitignore`, an uncommitted
  edit to a tracked one, or a machine-local `.git/info/exclude` /
  `core.excludesFile` all resolve the probe locally, keep one working copy
  clean and no clone — the same "a human remembered the line" failure that
  shipped support's gap, one level over — so they FAIL naming the source.
  Tracked-ness, the `HEAD` proof and the `.gitignore` basename are still not
  enough on their own: `core.excludesFile` can name a file that **is** tracked
  and committed (t_03040086 — a tracked `ci/excludes.txt` holding
  `dbt_packages/`), and a decoy can even be named `.gitignore` while governing
  a different directory (`ci/.gitignore`), so no clone reads either rule for
  the probe path. The config-free re-resolution closes both;
* the PASS line carries the rule's `file:line` (`airflow/dbt/.gitignore:9`), so
  the evidence names the committed line that keeps the tree invisible.

It is a flag on the existing dbt-tree checker —
`python airflow/dags/tests/test_manifest_vs_docs.py --packages-only` — so a
`--dbt-parse` run covers it too. It reads the git index and `.gitignore` only:
no `dbt deps`, no manifest, no network, which is why the static job runs it
before anything is installed.

Measured on the dev box, 2026-12-03, against the committed tree (`1f63c2d`,
the code half of this change; the README commit after it alters no behaviour):

| tree | result |
|---|---|
| `origin/main` 1f63c2d | **rc=0** — 4 package-contract PASSes: both locks tracked, rules `airflow/dbt/.gitignore:7` and `:9` (HEAD lines) |
| `git archive 9684733` (pre-fix shape, no `.git`) | **rc=1** — fails closed and names `airflow/dbt/support/package-lock.yml`; every tracked/ignored question also fails, because a tree with no work tree cannot answer them |
| the same archive, `git init` + one commit | **rc=1** — grocery passes; support fails twice: `airflow/dbt/support/package-lock.yml exists` and no ignore rule for `airflow/dbt/support/dbt_packages/` |
| `origin/main` with the support lock deleted | **rc=1** — `airflow/dbt/support/package-lock.yml exists` |
| `origin/main` with `git rm --cached` on the lock (file on disk, untracked) | **rc=1** — `airflow/dbt/support/package-lock.yml is tracked and committed` |
| `origin/main` with `support/dbt_packages/` dropped from `airflow/dbt/.gitignore` | **rc=1** — `no ignore rule matches airflow/dbt/support/dbt_packages/dbt_utils/dbt_project.yml` |
| same dropped line, rule moved to an **untracked** `airflow/dbt/support/.gitignore` | **rc=1** — `lives in airflow/dbt/support/.gitignore, which is not a tracked file in this repository` |
| same dropped line, rule only in `.git/info/exclude` | **rc=1** — `lives in .git/info/exclude, which is not a tracked file in this repository` |
| same line deleted and committed, then re-added to the **working copy** only | **rc=1** — `only in the working copy — HEAD:airflow/dbt/.gitignore does not hold 'support/dbt_packages/'` |
| `--packages-only --project <9684733 tree>` from the green checkout | **rc=1** — judges the given tree (names support's missing lock), not the checkout |
| the green tree under `unshare -rn` (network namespace, no interfaces) | **rc=0** — the check needs no network |

The archive control is why the guard insists the git top level is the repository
whose `airflow/dbt` it is. Restored under a profile cache that sits inside
another git repo, `git rev-parse --show-toplevel` answered for the ANCESTOR and
two checks came back green against rules this tree does not own — the shape this
guard exists to reject, reported as a pass. A tree whose owner cannot be
established is a failure, not a skip.

When git itself cannot answer, the guard now names what failed instead of
collapsing every case to "not a git work tree" (t_5fda34e2): a `dubious
ownership` refusal reports that cause and the `safe.directory` config entry that
remedies it, a tree nested inside an ancestor repo names the top level it found
and the one it expected, and any other git failure carries git's own stderr. A
missing `git` binary is UNRUNNABLE — exit **2** with a clean message (the
`check_slot_tree_freshness.py` shape), never a traceback and never a pass.

### Two local-only shapes the guard used to pass (t_03040086)

Both need deliberate local git state, so a runner without it cannot reproduce
them — but each made the gate green on a tree a fresh clone does not protect,
which is the failure class this guard exists for. Measured on the dev box,
2026-12-03, against `0b9b847` (the code half of this change; the documentation
commit after it alters no behaviour). Each shape was built by mutating a fresh
`--depth 1` clone of `origin/main` and committing the mutation — no
hand-written fixtures:

| shape | result |
|---|---|
| support ignore line dropped and committed, tracked+committed `ci/excludes.txt` holding `dbt_packages/`, `git config core.excludesFile ci/excludes.txt` | **rc=1** — `the matching rule (ci/excludes.txt:1:dbt_packages/) lives in ci/excludes.txt, which is not a .gitignore — git reads committed exclude rules only from .gitignore files ...` |
| support ignore line dropped and committed, tracked+committed `ci/.gitignore` holding `dbt_packages/`, `git config core.excludesFile ci/.gitignore` (the basename is right, the directory is not) | **rc=1** — `the matching rule (ci/.gitignore:1:dbt_packages/) is only active with this machine's core.excludesFile — no clone reads it for this path`; the `fe07880` script gave this tree **rc=0** / 4 PASSes, so it is a genuine red control |
| the same tree, `git -c core.excludesFile= check-ignore -v -- airflow/dbt/support/dbt_packages/dbt_utils/dbt_project.yml` (the config-free control) | **rc=1** — no output, i.e. a clone reads no rule for the probe; on the green tree the same command reports `airflow/dbt/.gitignore:9:support/dbt_packages/` at **rc=0** |
| support lock `git rm`ed and committed, then recreated and `git add`ed — tracked but absent from `HEAD` (`git cat-file -e HEAD:...` rc=128) | **rc=1** — `airflow/dbt/support/package-lock.yml is tracked and committed — staged but not committed — HEAD does not hold ...` |
| the same dropped parent line, rule in a **tracked, committed** `airflow/dbt/support/.gitignore` | **rc=0** — 4 PASSes; a nested committed `.gitignore` IS clone-effective, so the clone-effectiveness requirement does not reject it |
| the landed tree, unmutated (green baseline) | **rc=0** — 4 PASSes, rules `airflow/dbt/.gitignore:7` and `:9` |
| the green tree under `unshare -rn` (network namespace, no interfaces) | **rc=0** — the check still needs no network |

Every shape the guard failed before still fails (untracked `.gitignore`,
`.git/info/exclude`, working-copy-only rule, outside-repo `core.excludesFile`,
untracked/deleted lock). The full checker reports 22 passed / 0 failed on the
current main and on the candidate, with byte-identical output — the four
`t_14410247` doc labels that were red at `06bda80` were fixed by later cards,
so no new red is hidden behind them.

### The manifest-vs-DAG-docs check, and why it reads three ways

`grocery_dbt.py` used to carry a `MART_MODELS` list that nothing read: 13 marts
were built every cycle and documented nowhere, so anyone reading the DAG
concluded they did not exist (t_5697f5b4). The DAG's documentation is now
generated from the dbt manifest by `airflow/dags/dbt_inventory.py`
(t_15daab4a), so there is no list left to rot — but *generation is not proof*,
and a generator that quietly drops a layer reproduces the original defect with
new code.

So the check compares **three independent readings** and requires all three to
agree:

| Reading | Where it comes from | Why it is not redundant |
|---|---|---|
| the manifest | `target/manifest.json` | the node graph dbt itself will execute |
| the model files | `models/{staging,intermediate,marts}/*.sql` | cannot move with the manifest |
| the published docs | what `grocery_dbt` renders into `description`/`doc_md` | what an operator actually sees in the Airflow UI |

The third reading alone would be `A == f(A)`, which is true for any `f` — and
that is not hypothetical. The first version of this check compared the manifest
with the docs and **passed** when a mart node was deleted from the manifest,
because the docs are rendered from that same manifest and both sides moved
together. A negative control caught it; the model-file reading is what makes
the check falsifiable.

There is deliberately **no pinned list of model names anywhere in the check** —
that would be the deleted `MART_MODELS` with the omissions filled in. The suite
asserts that too (`case 12`: no model name in any executable string, no
module-level collection of models), so a future allowlist fails the suite.

`target/` is gitignored, so on a fresh CI checkout there is no manifest — and
**the check then REFUSES rather than reporting a pass.** That is the third
vacuity trap this gate walked into, and the subtlest: with no manifest,
`dbt_inventory` renders the docs from the model *files*, so the docs and the
files are the same reading and comparing them is `A == f(A)` again. Measured:
with no manifest, adding a mart and deleting one both reported OK. The workflow
therefore parses a manifest in the static job (`dbt parse` needs no warehouse,
just dbt on PATH and a `dbt deps`, both of which the step now does), and
`--no-parse` is only for a checkout where a *current* manifest is already known
to exist.

### The semantic-column check, and why it needs the job that has a warehouse

`check_models_documented.py` enforces the model↔YAML contract one level up: a
`.sql` must be documented. `check_semantic_columns.py` is the COLUMN level of
the same idea, and it exists because of a defect nothing else in this file
would have caught (t_d6812b2a). `sm_inventory_turnover.yml` declared
`product_name` and `category` as categorical dimensions;
`mart_inventory_turnover` projected neither. On that tree:

* `dbt parse` — rc=0
* `dbt build` — PASS=703, ERROR=0
* the first query that touches either name —

```
mf query --metrics units_sold_30d --group-by inventory_turnover__product_name
  -> ERROR: Database Error
     column "product_name" does not exist
```

The same metric grouped by a dimension that does exist succeeds. So the whole
semantic layer looked healthy and the failure landed in a consumer's hands.

**Why it cannot be a static check.** It needs a BUILT relation, and there is no
static reading that substitutes:

* `dbt parse` writes **no** `compiled_code` into the manifest — measured, 0 of
  98 model nodes carry it — so there is nothing to read there.
* The model source is not a sound substitute either: `mart_attendance_summary`
  and `mart_daily_attendance_stats` both end in `select * from final`, and six
  more select `*` mid-CTE. A model's column set is not recoverable by reading
  its final projection.
* The mart's DOCUMENTED columns are not a substitute either. dbt documents a
  SUBSET — `mart_inventory_turnover` documents 11 of the 24 columns it actually
  projects — so a check against that subset reports 13 false phantoms on a clean
  tree, which is how a gate gets ignored.

Hence it runs in the `dbt` job after `dbt build`, which is the only place in
this workflow with a warehouse and freshly built marts.

**How it avoids being a false-positive machine.** Four `measure` entries carry an
`expr:` that is a SQL *expression* rather than a column
(`case when has_arrived then 1 else 0 end` and siblings). Those are accepted and
printed, so a skipped expression can never hide a typo. An `expr:` that is a bare
identifier is checked like any other column, which matters because 63 of the
452 references are entities whose column differs from the entity name
(`warehouse` → `warehouse_location_id`).

**It fails closed.** A relation it cannot read is reported and fails the run; it
does not skip it. A check that quietly ignores the relations it cannot see
passes whenever the warehouse is misconfigured, which is the same `A == f(A)`
trap documented above.

Measured on CT107 over the whole layer: **452 column references, 28 marts
read, 4 SQL expressions accepted, 3 unresolved** — the two the card named plus
one it did not (`sm_supply_chain_summary`'s `warehouse` entity, whose
`warehouse_location_id` the mart never projected; both marts now project it).

To reproduce the negative control, which needs a warehouse:

```bash
python3 ci/break_a_semantic_dimension.py --project . phantom-dimension
python3 ci/check_semantic_columns.py --project .   # expect exit 1
python3 ci/break_a_semantic_dimension.py --project . --restore
```

On a slot, pass the dbt project dir directly — the tool accepts either a repo
root or a dbt project, because a deployed tree is the project with no
`airflow/` above it.

## `check_slot_test_parity.py` — is this slot running main's TESTS?

**This is a slot guard, not a PR guard, so it is NOT wired into
`.github/workflows/data-lab-ci.yml`.** That is a deliberate placement decision
and the reason is in the design below, not an omission. `--repo` names the **deployed
tree on the slot** (CT107), which is where it runs — from that tree's root:

```bash
python3 ci/check_slot_test_parity.py --repo /opt/data-lab --expect-main <sha>
python3 ci/check_slot_test_parity.py --repo /opt/data-lab      # uses origin/main
```

Exit 0 = every singular test on main is on this slot's disk. Exit 1 = one or
more are missing, each named. Exit 2 = **refused**: the check could not
establish what main is, which is never reported as agreement.

### Why it exists

`airflow/dbt/grocery/tests/assert_loyalty_marts_reconcile.sql` was committed on
main (`a3d614b`, t_05fa0b73) and was **absent from the CT107 slot tree**, so
`dbt test` on the slot never selected it. The guard was real and inert: the mart
layer could hold a pre-purge generation (68,576 phantom members) with every
row-count band green, and nothing on the slot would have said so. Its six
invariants verified 0 breaches by SQL — which is exactly why this had to be a
finding and not a waiting row count.

The drift is structural. Deploys land individual **files** and never move HEAD,
so a slot falls behind main by a whole commit count per deploy while running a
mix of main's older tests, freshly-landed files, and other sessions' untracked
work. Two guards had already gone inactive this way.
`check_manifest_matches_files.py` is the sibling idea one level down — it asks
"does the manifest describe THIS tree?"; this asks "is THIS tree's test set
main's?". Note the manifest guard deliberately covers only `model` and
`snapshot` nodes (`SQL_RESOURCE_TYPES`) because a test's SQL is generated rather
than a file on disk — so the test set is genuinely outside what it can see.

### Why it REFUSES when a slot's own ref looks current

The obvious implementation is `git ls-tree origin/main`. On CT107 it returns the
wrong answer confidently:

```
HEAD        = 54a8520d
origin/main = 54a8520d          <- the slot's own HEAD
behind HEAD..origin/main  = 0
```

The slot cannot reach Gitea (no credentials for the push URL), so its remote
ref never moves, so the tree cannot distinguish "I am up to date" from "I am 43
commits behind". A ref-equal-to-HEAD comparison is not a weak check, it is a
**vacuous** one — and vacuous-green is precisely how this defect hid. So the
check exits 2 on that condition and says why, and `--expect-main <sha>` makes the
caller the authority.

**This is why it is not a DAG step.** The DAG cannot know the sha main is at
today, so a `run_marts` wiring would exit 2 on every run and be switched off
within a day — worse than no guard, because the switch-off would look like a
considered decision. The caller has to be whoever just deployed, which is the
slot refresh/land tooling (infra) or the operator running the e2e gate.

**The caller now exists — for the tree-freshness guard, not this one.**
`infra/scripts/deploy.sh` (infra main `0899151`) runs
`ci/check_slot_tree_freshness.py` after it stages, with `--deployed $TREE_SHA
--check-layer marts`, and prints PASS / FAIL / REFUSED. That guard sees
`models/`, which is the incident this card was about. `check_slot_test_parity.py`
itself is still invoked by hand: the refresh/land wiring that would call it
(`t_310ff4b7`) is not merged.

### What it deliberately does NOT fail on

A test present on the slot but absent from main is **reported and does not
fail**. A live slot routinely carries other sessions' untracked tests; failing
on them would cry wolf on the normal case and the guard would be disabled.
`--strict-extra` opts into failing on it for a checkout that should be clean.

### Proof status

`ci/tests/test_check_slot_test_parity.py` — 38 assertions, hermetic (no guest,
no Gitea, no network, no dbt, no warehouse): each builds a real two-commit git
repo in a tmpdir. Both directions are pinned, because a guard never seen
failing is not a guard (t_9d5620f9) and one that cries wolf is a guard that
gets disabled:

* it **fails** on a test missing from the slot, and **names** it (carried by the
  real filename from the real card, so the suite cannot stop covering its own
  reason);
* it stays **silent** on a healthy-but-behind slot — which is the shape that
  keeps a guard switched on;
* it **refuses** (rc=2) on the vacuous ref==HEAD state, on an unresolvable
  `--expect-main`, on a non-checkout, a missing project, and a project with no
  `tests/` dir at all;
* it holds **no test-name or model-name inventory** — tests are discovered by
  walking the directory, so a renamed or brand-new test cannot be missed;
* it is **read-only**: asserted in the AST and, on a real repo, by asserting
  HEAD, `git status` and the ref are byte-identical after a run. It runs against
  a shared working copy; a guard that writes would destroy whoever is mid-deploy.

## `check_slot_tree_freshness.py` — is this slot's TREE the one shipped?

`--repo` names the deployed tree on the slot (CT107); the guard reads it locally.

```
python3 ci/check_slot_tree_freshness.py --repo /opt/data-lab --deployed <sha> \
    --check-layer marts
```

Exit 0 = the tree is the shipped commit and its layer is complete.
Exit 1 = the tree disagrees — ref not moved, and/or a MODEL the shipped commit
has is absent (each named). Exit 2 = could not check, never a pass.

### Why this exists when `check_slot_test_parity.py` already does

That guard globs exactly one directory — `<project>/tests/` — and never looks
at `models/`. Its own docstring calls it a *test-set* guard, and it is one;
its name reads like tree parity, which is what let it be mistaken for a
freshness gate. **Measured, not argued:** on a tree where main has 3 marts and
the slot has 2, with the `tests/` dir byte-identical, it returns **rc=0 PASS**.
That is the state `mart_lost_sales_safety_stock` sat in from 987dd36
(2026-10-02) to 2026-10-04 — broken on main, never red on the slot, because the
model was not in the tree being built. Suite case 2 asserts the contrast
directly, so the blind spot cannot be quietly re-closed.

### Why it lives at the deploy path, and not on the DAG

Same reason as the parity guard, and it is load-bearing: a slot cannot reach
Gitea (no credential for the push URL), so it never learns main's sha, and
`git cat-file -t <gitea-main>` on CT107 is *"could not get object info"*. A DAG
step would exit 2 on every run and be switched off within a day. Whoever just
deployed knows the sha — `infra/scripts/deploy.sh` already resolved it as
`$TREE_SHA`, and asserts what it produced there (infra
`tests/slot-freshness/run.sh`).

### Which host runs it, and why that is not a compromise

The caller that exists — `infra/scripts/deploy.sh` — runs the guard **on the
guest**, over stdin, as:

```
python3 - --repo /opt/data-lab --deployed $TREE_SHA --check-layer marts
```

That works because the tar carried `.git`: the shipped commit's objects are on
the guest even when the guest's ref was never moved, which is exactly the
incident. `--deployed` resolves locally, `git rev-parse HEAD` resolves locally,
and `HEAD..$TREE_SHA` is computable with no network. The slot gains zero bytes
and needs no Gitea credential.

The two-host mode is the **fallback** for a guest that genuinely cannot resolve
the shipped sha (pruned object, partial tar): from the deploy host, pass
`--allow-unresolvable --manifest-from <repo holding main>` and the layer list is
read from the committed tree in that repo rather than from a name list typed
into this file. `--allow-unresolvable` is not a softer refusal: the layer
assertion still runs and is still exit 1; only the ref/behind arithmetic is
dropped, and the verdict prints `ref/behind : NOT CHECKED` so a caller can tell
"verified at X" from "X could not be checked here".

### What it caught on CT107, measured 2026-10-04

```
shipped     : f6bffa807c70        <- the tree's own packed-refs
tree HEAD   : 54a8520de959        <- a loose ref that survived the deploy
behind      : 0 commit(s)
```

The `behind: 0` is the point, not a defect: HEAD is **48 commits AHEAD** of that
stale packed ref, so the count against *that* sha is zero. The ref check is what
catches it (HEAD is not the commit that was shipped), and the count that matters
is against real main `6389fb11`: `54a8520d..6389fb1` = **51 commits behind**. The
count is `HEAD..shipped` — commits the shipped tree has and this tree lacks — so
it reads 51 against real main and 0 against a packed ref HEAD has already
overtaken. On this repo's own objects: `6389fb1..54a8520d` = 0 (ahead),
`54a8520d..6389fb1` = 51 (behind). Counting the first pair was the round-1
defect: it printed `behind: 0` for a slot 51 behind and made `--max-behind` a
licence to drift arbitrarily far.

git resolves a **loose** ref before `packed-refs`. A tree whose `main` is
packed-only, tarred onto a slot that already holds a loose `main`, leaves the
guest on its *old* commit with main's files on disk — staging reports success
and the slot is silently behind. Reproduced hermetically (infra
`tests/slot-freshness/run.sh`, and `evidence/probe-loose-ref.sh`). CT106 carries
the same fingerprint.

### Proof status

`ci/tests/test_check_slot_tree_freshness.py` — 32 assertions, hermetic. Each
negative case **isolates one finding** and asserts which finding fired, because
the first version let the ref check co-fire and a mutation that deleted the
missing-model check entirely still passed. `ci/tests/mutate_slot_tree_freshness.sh`
breaks the guard eight ways and requires each to turn the suite red; a mutation
whose target text no longer exists is a **failure**, not a skip, because
renaming a line silently disarms its mutation (that happened once, to M2). M8 is
the direction of the behind count: reintroduce `shipped..head` and case 4 (HEAD
an ancestor of the shipped commit) goes red.

## Where it runs, and why not Gitea Actions

Gitea is the source of truth but has **zero Actions runners** — verified
2026-10-01 across every scope the API exposes (`/repos/admin/data-lab/actions/runners`
→ `total_count: 0`; org, admin and user scopes 404). A `.gitea/workflows/` file
would sit in the repo forever and never run, which is worse than no CI.

Gitea publishes to `smitimus/data-lab` monthly and one-way (`infra/scripts/sync-github.sh`,
same commits, fast-forward — see `infra/mirrors.conf`), and GitHub Actions is the surface the
sibling verisim repo already proves works (`smitimus/verisim`, workflow "Verisim Grocery
CI/CD", state `active`).

## The gate is live, and the mirror publishes

`smitimus/data-lab` is a fast-forward copy of Gitea's `main` — the same commits, no mirror
commit, no rewritten history — published monthly by the `sync-github` cron job
(`infra/scripts/sync-github.sh`, row `data-lab smitimus/data-lab` in `infra/mirrors.conf`)
and on demand with `infra/scripts/sync-github.sh --repo data-lab` from the infra checkout
(there is no `scripts/sync-github.sh` in this repo). Its refusals are narrow: exit 2 when
GitHub holds a commit Gitea does not — nothing is outstanding, `git ls-remote` reads the
same sha on both remotes — and exit 4 when the public-mirror scan blocks the batch, or a
review finding arrives with no `--reason`.

The workflow's first green run on `main`:
[run 46689678866](https://github.com/smitimus/data-lab/actions/runs/46689678866) — `f4eaf09`,
push, both jobs `completed/success` (`DAG lint + mart contract` and `dbt build (blocking)`,
which logged `PASS=1045 WARN=1 ERROR=0 SKIP=0 NO-OP=7 TOTAL=1053`).

**The remaining caveat is publish lag, not inertness.** A commit merged on Gitea is not
gated here until the next publish puts it on GitHub — up to a month on the cron, or the next
manual `--repo data-lab` run. Until then that commit is gated only by
`e2e-testing/full-cycle.sh`, the heavyweight slot-side release gate, which is correct on its
own terms (t_7561c4b8). Neither replaces the other: `full-cycle.sh` gates a slot's live
pipeline end to end, this workflow gates a clean-room build of the committed tree.

See "Proof status" below for what was verified locally, and which of it has since been
reproduced in CI.

## The raw fixture

`dbt build` needs a raw landzone. There is no static copy in this repo to stub
from:

* `postgres/init/01_databases.sql` contains three `CREATE DATABASE` statements
  and no raw schema at all, and
* the real raw layer is built at runtime by the `grocery_ingest_api` DAG from
  the Verisim API payload.

So `generate_raw_fixture.py` **generates** it, from the contract:

* the table/column set comes from `ci/raw_columns.py`, dumped from
  `information_schema` on the live EDW (35 tables, 452 columns, every one `text`
  — the landzone really is all-text because `_ensure_table` builds each table
  from JSON). **Not** from `models/sources.yml`, which documents only the
  columns carrying tests; a fixture built from it fails with
  `column "_sdc_extracted_at" does not exist` in 23 of the 34 staging models.
* a table the contract declares but this generator has no row data for is still
  emitted as a **schema-only** table (`emit_missing()`), and the count is
  printed. Present-and-empty matters: `raw_relation_exists()` is then true, so
  the staging model takes its real branch and compiles against the actual source
  columns. Omitting the table silently exercises the typed-empty fallback
  instead, and a whole staging model goes untested inside an otherwise green
  run.
* row counts clear the `expect_table_row_count_to_be_between` floors that carry
  the default `severity: error` (20,000 transactions / 100,000 line items are
  the two that matter).
* the data satisfies the error-severity business assertions on purpose, so CI is
  green for the right reason: transaction and line-item totals balance, returns
  reconcile to an earlier sale, online orders reconcile, timeclock punches pair,
  and both labour models agree on net hours.
* prices walk within each calendar month (one full `PRICE_WALK_PCT` swing, phase
  offset per product) and **units respond to the price charged** (`units_on` —
  the fixture's own demand law) with independent per-(product, day) noise, so the
  two statistical marts publish estimates *with a standard error* instead of
  nulling them. Both halves are required: a flat-price fixture makes
  `assert_price_elasticity_is_measurable` pass vacuously, and a fixture whose
  units are a noise-free function of price publishes a slope with a zero residual
  — hence no standard error — which the same test refuses. Both halves were
  missing before t_5b826685 (`PRICE_WALK_PCT` was declared and never read;
  quantity was `1 + k % 3`, constant per product because `k` is fixed by the
  product's index), and CI was red on 27 product-months that published an
  elasticity of 0.0000 with no SE.
* the ad price IS the published price: on a day a product is advertised the till
  rings `pricing.ad_items.promoted_price`, the exact value
  `assert_ad_items_were_charged_at_promoted_price` compares against; the walk
  prices the non-ad days only.
* `fulfillment.orders.status` carries the source's own vocabulary and is DERIVED
  from the fixture's transport rows: `delivered` for the 90 fulfillments that are
  on a delivered load, `packed` for the 30 that finished their pick with no
  truck. `'completed'` is not a source value and never was (t_c4ac3a3a); writing
  it failed the `accepted_values` test in `marts.yml` and, worse, made the supply
  chain marts' own status filters dead in CI (`fulfilled_count` counted 0 and the
  funnel's FULFILLED_PENDING_DELIVERY branch could never fire).
* the IN-FLIGHT store order `SOINFLIGHT` (t_489e478a) is the control for the
  three `not_null(fulfillment_id)` tests' in-flight allowance: one
  `ordering.store_orders` row at `status='approved'` with NO
  `fulfillment.orders` row — the state an ingest cut lands in between a store
  order's approval and the warehouse pick pass that creates the fulfillment row
  and moves the order to `picking` in the same pass. The intermediate model
  `int_fulfillment_enriched` (schema `intermediate`) and the marts
  `mart_order_fulfillment_funnel` and `mart_supply_chain_summary` carry
  `config.where: order_status is null or order_status not in ('pending', 'approved', 'cancelled')`
  (error severity kept; a NULL status stays in scope, and `picking` onward still
  has to resolve). Without the allowance all three tests fail 1 row each on
  `SOINFLIGHT`; with the control's status switched to `picking` they must fail
  again.
* the POST-APPROVAL store order `SO{N_DAYS-1}03` — `SO02903` at the default
  anchor — is written at `status='picking'` and carries its `fulfillment.orders`
  row (`FO02903`, `packed`, no truck), so the allowance ADMITS rows in the
  default CI build: measured 1 admitted row and 0 in-scope NULLs in each of
  `intermediate.int_fulfillment_enriched`, `mart.mart_order_fulfillment_funnel`
  and `mart.mart_supply_chain_summary`. Every other store order in the fixture
  is `approved`, which the allowance excludes, so without this row the three
  tests would evaluate ZERO rows and the assertion would be vacuous.
* `ci/dbt-build-ci.sh` step 7 (`7a`/`7b`/`7c`) proves that boundary on every
  run: the green build must admit >= 1 row and find 0 in-scope NULLs per
  relation (`7a`); flipping `SOINFLIGHT` to `picking` (still no fulfillment
  row), rebuilding the three models and re-running the three tests must give
  `ERROR=3` with exactly 1 result each (`7b`); restoring `SOINFLIGHT` to
  `approved` must PASS again and leaves the throwaway database green for the
  steps that follow (`7c`).

Deterministic: seeded (`SEED = 20260930`), dates relative to `--anchor-date`
(default today). Same inputs, same rows, every run.

`assert_e2e_fk_integrity` stays `severity: warn` because the LIVE slots carry
real upstream orphan edges. Measured on dev/106, 2026-12-04 09:06 EST, it
returned 2 relationship rows:

| fk_name | orphan rows |
|---|---|
| `stg_pos_loyalty_point_transactions.transaction_id -> stg_pos_transactions.transaction_id` | 332 |
| `stg_pos_transaction_items.transaction_id -> stg_pos_transactions.transaction_id` | 371 |

Two classes, two causes. The written rows are ingest lag: the 371 item orphans
and the 33 written ledger orphans all have their parent transaction in the
source's `pos.transactions`, written after the last `raw_pos.transactions`
ingest (`stg_pos_transactions` max `transaction_dt` 06:57:46 that morning). The
pipeline ingests on `0 */6 * * *`, so raw trails the continuously-writing
source by up to six hours. The other 299 are structural, not lag: every one is
an opening `reason='bonus'` row whose `transaction_id` is NULL — the source's
whole `bonus` population (299 rows, newest `created_at` 2026-11-23 13:02:48,
fully ingested). The test's left join counts those NULL keys as orphans by
construction, so that floor does not move with ingest; whether to count them is
a predicate choice rather than an upstream-data fact, and it only falls if the
test excludes NULL keys. The third edge the old header named, `lpt -> members`,
is clean — hence 2 edges, not 3. The fixture itself generates no orphan edges,
so CI runs this test at 0 rows and it PASSes: nothing is "left to speak for
itself", and the counts are a dated measurement to re-take rather than a
constant (the edge SET is the stable part). `assert_loyalty_points_balance`
became `severity: error` in t_0410bc7a, and the fixture generates its chain in
the ledger's canonical `(transaction_dt, pt_id)` order as a result.

## Running it locally

The script is the same one CI runs — there is no second implementation that can
drift.

```bash
# with a postgres reachable at the PG* vars
PGHOST=localhost PGDATABASE=grocery_ci bash ci/dbt-build-ci.sh

# the two fast checks need nothing at all
python3 ci/lint_dags.py
python3 ci/check_models_documented.py
```

To regenerate `ci/raw_columns.py` after a verisim schema change:

```bash
psql -h <host> -U postgres -d grocery -tAF'|' -c "
  select table_schema, table_name, ordinal_position, column_name, data_type
  from information_schema.columns
  where table_schema like 'raw%' and table_schema <> 'raw_drift_control'
  order by 1,2,3" > raw_ddl.tsv
python3 ci/dump_raw_columns.py raw_ddl.tsv ci/raw_columns.py
```

`dump_raw_columns.py` keeps only the schemas `models/sources.yml` declares and
prints what it dropped, so the same command is safe on a slot that hosts more
than one domain's landzone (see the scope note below). `--all-schemas` keeps
everything, for inspecting a dump rather than committing one.


Verify it actually describes the EDW you just dumped:

```bash
python3 ci/check_raw_columns_fresh.py \
  --pgurl "host=<host> user=postgres dbname=grocery"

# on a slot — the form the e2e gate runs (phase 8a-0): no psycopg2, no PyYAML,
# no role password needed, because psql runs inside the postgres container
python3 ci/check_raw_columns_fresh.py \
  --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery' --require
```

Both forms run the same query against the same thing and reach the same exit
codes: 0 match, 1 drift (or, with `--require`, an unreachable EDW), 2 usage.

## Why `raw_columns.py` can go stale, and what stops it (t_a9e86db0)

The snapshot is a **hand-dumped picture of a schema decided at run time**.
`grocery_ingest_api._ensure_table` creates each raw table from the first page the
running Verisim image serves, and `ALTER TABLE`s in a new column when the image
starts serving one (`grocery_ingest_api.py` ~L1869). The landzone therefore
changes without any commit, and the snapshot only changes when someone remembers
to re-dump it.

It did drift, silently and far: by 2026-10-04 the committed snapshot was **51
columns and 3 whole tables** behind CT107's live EDW. `stg_pos_combo_deals`
(read `raw_pos.combo_deals.is_active`) and `stg_pos_price_history` (read
`raw_pos.price_history.product_id`) both read columns the fixture lacked, so
`ci/dbt-build-ci.sh` could not build the project's own staging layer.

Two independent reasons nothing caught it, and both had to be closed:

1. **The snapshot was only ever compared against itself.** The fixture is built
   from `raw_columns.py`, and `load_fixture.py` then asserted the fixture's
   table count against a literal. A self-consistent snapshot stays
   self-consistent forever, however far it drifts from the EDW — so the count
   check asserted a number nobody re-derived, and the drift showed up instead
   as a dbt `column ... does not exist`.
   * Now:* the count comes from the snapshot's own dict, the snapshot carries
   machine-readable `SNAPSHOT_TABLE_COUNT` / `SNAPSHOT_COLUMN_COUNT` that
   `dump_raw_columns.py` computes (rather than a header a human typed), and
   `ci/check_raw_columns_fresh.py` compares the committed snapshot against the
   EDW in **both** directions — a column the EDW lacks is also a defect, since
   the fixture would invent a column the source stopped serving and so hide a
   real regression.

2. **The gate was not on the path a source change takes.** The workflow runs on
   GitHub; Gitea is authoritative and the monthly one-way sync is what carries a
   commit there (and, at the time of writing, it refused data-lab entirely —
   **superseded 2026-12-01**: the mirror publishes, see "The gate is live, and
   the mirror publishes"). So the PR-level `dbt build` did not run on a commit
   to Gitea.
   * Now:* the freshness check is a **blocking step of the slot release gate** —
     `e2e-testing/full-cycle.sh` phase 8a-0 runs it on every cycle (full,
     `--no-wipe` and `--verify`), against the landzone that cycle's own ingest
     built. And `ci/dbt-build-ci.sh` prints the snapshot's counts so a mismatch
     is visible in the build log itself.
   * **Why it is not a CI step (t_0d0162a3).** It was one, in the static job, and
     that step could never pass: its `PGURL` was `host=localhost port=5432` — the
     RUNNER, which has nothing on 5432 — while `--require` turns an unreachable
     EDW into exit 1. Measured:
     `note: EDW unreachable (OperationalError: connection refused) -- cannot
     compare`, exit 1. Its first real execution only looked "still ahead of us"
     because the job had died one step earlier at shellcheck; fixing that
     (t_08ce036e) would have moved the red one step down, not turned the job green
     (run 46683889389). Seeding a `postgres` service from `ci/raw_columns.py` is
     not a fix either: that compares the snapshot with the fixture generated from
     it, i.e. the self-consistency this whole section is about. So the step is
     **gone** from `.github/workflows/data-lab-ci.yml` (with a comment there saying
     why), and the guard's hermetic self-test stays in CI.
   * **How the slot-side gate reaches the EDW.** `--psql-cmd 'docker exec -i
     postgres psql -U postgres -d grocery'`, not `--pgurl`: the guest host has no
     psycopg2, no PyYAML and no pip, and the harness holds no role password —
     every other phase reads the EDW through that same `docker exec`. Same query,
     same comparison, same exit codes (a `psql` that cannot connect raises, and
     `--require` makes it exit 1 exactly as a broken libpq connection does).
     `--psql-cmd` is pinned by `ci/tests/test_check_raw_columns_fresh.py`, and the
     phase wiring by `e2e-testing/test-raw-contract-gate.sh`.

What this does **not** do: make the snapshot keep itself current. Nothing can,
short of dumping an EDW on every commit. The guard converts a silent drift into
a named one that prints the offending columns.

**Known limit:** on a slot whose image predates a verisim change, the freshness
check reports the EDW's shape and the snapshot's shape as different in the
direction "EDW has a column the snapshot lacks" — which is what it is, and
re-dumping is the fix.

### Scope: the project's own schemas, not everything starting with `raw` (t_c5f1f8a3)

Both the dump and the guard are scoped to the schemas
`airflow/dbt/grocery/models/sources.yml` declares (nine), via
`ci/raw_schema_scope.py`. A slot can host another domain's landzone in the same
database: measured 2026-11-29, **dev 106**'s `grocery` database carried the nine
grocery schemas **plus 31 tables / 431 columns** in `raw_chat`, `raw_support`,
`raw_survey`, `raw_training` and `raw_voice` — the support stack's ingest and its
postgres-FDW verification artefacts (`*__verify_fdw`, `*_partial_ingest`) —
while **test 107** carried only the grocery schemas (41 tables / 570 columns on
both slots once the grocery schemas alone are counted).

A wholesale comparison reported all of that as drift on dev and could never go
green there; a wholesale dump would have built another project's tables into the
GROCERY fixture. Scoping is table-for-table *within* the declared schemas, so a
new table or column in a schema the project reads is still caught, and an
undeclared schema on the EDW is printed in a `note:` line rather than silently
ignored. If the snapshot itself ever holds an undeclared schema, the guard FAILS
— that is the signature of a dump taken on a shared slot.


## Known limits, stated rather than hidden

1. **`grocery_ingest_api.py` is not import-checked.** It builds a 32-entry route
   table at import time out of module-level objects, which a stub cannot satisfy.
   `lint_dags.py` reports it `skipped` with the reason, and still compile-checks
   it and checks its `dag_id`. Its live parse is covered by the e2e gate and by
   `airflow dags list` on a running slot. Pass `--strict-import` to make any
   other inconclusive module a failure.
2. **Stubs prove availability, not correctness.** A stubbed `BashOperator`
   accepts any keyword argument, so a typo'd one is not caught here. What the
   stub does prove is that each DAG module body runs to completion with every
   name resolved and every DAG constructed.
3. **The fixture is synthetic.** It proves the dbt project builds and its own
   tests hold against a contract-shaped landzone. It does not prove anything
   about Verisim's real generator, which is why the e2e gate stays the release
   gate.
4. **GitHub-hosted minutes.** The dbt job runs a `postgres:18` service container
   and `dbt deps` from hub.getdbt.com, so it needs network and costs minutes.
5. **The name-list refusal is a convention check, not an inventory check.** It
   flags model names carrying a `stg_`/`int_`/`mart_`/`metricflow_` prefix in a
   DAG's *executable* code. Docstrings and comments are exempt, so the notes
   explaining why the list was deleted can still name models — that prose is
   the invariant. A model whose name follows no convention would not be caught
   by *this* check; it is still fully covered by the manifest-vs-files
   comparison in the same gate, which needs no naming scheme. Suppressing this
   check would reopen the t_5697f5b4 defect, so treat a hit as a real finding.

## Proof status (2026-10-01)

Both directions were run on the **test** slot (CT107, 192.168.3.7) against a
throwaway `grocery_ci` database, using this exact `ci/dbt-build-ci.sh`:

| Proof | Result |
|---|---|
| `lint_dags.py` on `origin/main` | **green** — 9/9 compile, 8 import clean, 5 unique `dag_id`s, 1 declared skip |
| `check_models_documented.py` on `origin/main` | **green** — 82/82 models documented, no orphans |
| `dbt build`, clean tree | **green** — `PASS=703 ERROR=0`, exit 0, `run_results: {pass: 621, success: 82, warn: 1}` |
| `dbt build`, `nulls` break | **RED** — `Failure in test not_null_mart_daily_revenue_total_revenue`, `ERROR=1`, exit 1 |
| `dbt build`, `bad-sql` break | **RED** — `Failure in model mart_daily_revenue` (Database Error), `ERROR=1`, exit 1 |
| `break_a_model.py` leaves the tree clean | verified — it copies to `<repo>.broken` and deletes that |
| workflow executed on GitHub | **not yet** as of this table (2026-10-01) — **superseded 2026-12-01**: first green run [46689678866](https://github.com/smitimus/data-lab/actions/runs/46689678866) on `f4eaf09`, both jobs `completed/success` |

The `nulls` break is the one that matters. It makes the model emit a NULL
`total_revenue` while still compiling and building, so the model run succeeds
and the failure comes from an **error-severity test**. That is the proof that
`+severity: error` (t_03a3b9fd) is actually enforced on a PR, which a syntax
error cannot demonstrate — that only proves dbt can report a crash. My first
attempt at this break removed `location_id` from the GROUP BY, which made
Postgres reject the query and produced a model error instead; the test gate was
never reached. That is why the break is a NULL projection, and why
`break_a_model.py` says so in its docstring.

### Red-on-main baseline, and the t_5b826685 fixture repair

The table above was taken when the project had 703 nodes. By 2026-11-16 it had
1,037 and the gate was **RED on `origin/main`** — it had been red since the
elasticity mart was rebuilt on a daily panel (t_75b61c1a) without the fixture
being taught to generate the panel that estimator needs:

```
Done. PASS=1014 WARN=1 ERROR=2 SKIP=14 NO-OP=6 TOTAL=1037
  accepted_values_int_fulfillment_enriched_fulfillment_status__...  Got 1 result
  assert_price_elasticity_is_measurable                             Got 27 results
```

Both were **fixture drift, not model defects** (the model/test contracts are
documented and deliberate), and both are described in "The raw fixture" above.
After the fixture repair:

```
Done. PASS=1029 WARN=1 ERROR=0 SKIP=0 NO-OP=7 TOTAL=1037   # exit 0
dbt run_results: {'success': 100, 'pass': 929, 'warn': 1, 'no-op': 7}
  [WARN] test.grocery.assert_loyalty_points_balance (6637 failing rows)
```

The only warning was the documented `severity: warn` tier (73c3017).
t_0410bc7a promoted `assert_loyalty_points_balance` to `error` and taught the
fixture to generate its chain in the ledger's canonical `(transaction_dt, pt_id)`
order, so that warning is gone rather than tolerated: the same build now ends
`PASS=1046 WARN=0 ERROR=0` (measured 2026-12-04). `SKIP=0` where the red run had
`SKIP=14` is the build no longer halting mid-DAG.

Two things this changed beyond the two red tests, both visible in the fixture
database and neither asserted before: `mart_order_fulfillment_funnel` now
reports `FULFILLED_PENDING_DELIVERY` (its branch was unreachable while the
fixture wrote `'completed'`), and `mart_supply_chain_kpis.fulfilled_count` is
non-zero instead of 0 on every row.

### Reproducing

```bash
# on a slot, from the repo root
bash ci/dbt-build-ci.sh                       # expect exit 0
python3 ci/break_a_model.py . nulls          # writes ./t_08134a54-ci.broken
bash ci/dbt-build-ci.sh                       # from inside .broken — expect exit 1
```

## Not in scope

* **The mirror publish.** Publication belongs to `infra/scripts/sync-github.sh` (monthly cron,
  or `--repo data-lab` on demand); nothing here pushes to GitHub, so a commit merged in this
  repo is not gated by the workflow until the next publish. That lag is the caveat above, not
  a reason to disbelieve a green tick.
* **Gitea Actions runners.** If Gitea ever gets a runner registered, moving the
  workflow to `.gitea/workflows/` would put the gate on the authoritative
  remote instead of the mirror. That is an infra change (t_1b56500e's
  neighbourhood), not a data one.
* **The e2e harness pre-flight** (working-tree clean / HEAD pushed before an
  e2e pass counts) — that is `workspace-doctor.sh --pre-e2e`, card
  **t_1b56500e**, infra-dev's.
* **Wiring `check_slot_test_parity.py` into the slot deploy path.** The guard
  needs a caller that knows the sha main is at, and that is the refresh/land
  tooling in `admin/infra` — not this repo, and not a DAG task. That wiring
  (`t_310ff4b7`) is **not merged**, so the parity guard is still a documented,
  self-tested check invoked by hand. The **tree-freshness** half of the same
  question is now a real gate: `infra/scripts/deploy.sh` runs
  `ci/check_slot_tree_freshness.py` after staging (`--deployed $TREE_SHA
  --check-layer marts`) and reports PASS / FAIL / REFUSED; `FRESHNESS_FATAL=1`
  makes a non-zero result fail the deploy.