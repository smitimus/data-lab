```markdown
# E2E Testing — Grocery Data Pipeline

End-to-end validation for the grocery analytics stack. Verifies data correctness from Verisim generation → Airflow ingestion → dbt transformation → Superset BI.

## Prerequisites

- All services running: postgres, verisim-grocery, airflow, superset
- Python 3 with: requests, psycopg2-binary
- PostgreSQL client (psql)

## Setup

```bash
cp .env.example .env
# install.sh does this (mode 0600). The credential block — EDW_USER/EDW_PASS,
# AIRFLOW_USER/PASS, SUPERSET_USER/PASS, VERISIM_DB_USER/PASS — is then kept in
# step with /opt/data-lab/global.env by global-env-sync.py (explicit include
# list, no compose.yaml): change a credential in global.env and run the sync,
# never hand-edit it here. Hosts, ports, IP (deliberately 127.0.0.1), db names
# and the two dirs are this harness's own and the sync leaves them untouched.
```

## Usage

bash full-cycle.sh              # full wipe→reseed→start→pipeline→verify cycle (~90 min)
bash full-cycle.sh --no-wipe    # KEEP the live _conf/ and its credentials:
                                # generate-secrets.sh --no-rotate + init.sh, then
                                # start→backfill→pipeline→seed→verify
bash full-cycle.sh --verify     # verification gates only (non-destructive)

**`full-cycle.sh` is the primary entrypoint** — it orchestrates the whole
fresh-wipe test including this script's data checks. Run it only when
explicitly requested; see the Hermes skill `e2e-testing` for the run protocol
and pass-invalidation rules.

**No slot to hand?** For a quick, non-destructive proof of a checkout (no docker
daemon, no slot, no wipe) run `bash scripts/verify-all.sh` from the repo root (or
`bash ../scripts/verify-all.sh` from `e2e-testing/`) — it composes the offline
checks below and the `dags/tests` static battery in one command (~5.5 min) and is
documented in the root `README.md`, "Verify a Checkout". It also runs safely on a
**root slot host** (prod/109): it prints a `NOTE  slot host detected` line and
exports `DOCKER_HOST` to a non-existent socket for every check, so no fixture can
reach the real daemon (t_da0c28a0 — `test-secret-defaults.sh` part 9 once recreated
prod/109's `superset` through the `superset-secret-key.sh` seam). It needs
`python3` with PyYAML; prod/109 has neither PyYAML nor pip, so stage a
pure-python `yaml` package and set `PYTHONPATH` for that run.

### What `--no-wipe` may and may not touch

`--no-wipe` is the mode an operator picks *because the slot holds live data*, so
phase 3 must not reseed over a running platform (t_4a1a8fe2):

| | full cycle | `--no-wipe`, `_conf/` non-empty | `--no-wipe`, `_conf/` missing/empty |
|---|---|---|---|
| phase 2 WIPE | removes `_conf/` | skipped | skipped |
| phase 3 secrets | `generate-secrets.sh` — fills absent keys **and rotates** the three published defaults | `generate-secrets.sh --no-rotate` — fills absent keys, **keeps** a published default; a half-present MinIO pair is **refused** (exit 4) | `generate-secrets.sh` (nothing live to preserve: fresh secrets) |
| phase 3 `init.sh` | seeds `_conf/`, and **mints a fresh secret set** (`generate-secrets.sh --rotate-all`) because `_conf/` was just wiped | re-seeds the tree's copies, keeps the databases (`init.sh` refuses a non-interactive wipe) and **never rotates** | seeds `_conf/` and mints a fresh secret set |

On the two fresh paths (`_conf/` wiped or missing) `init.sh` runs
`generate-secrets.sh --rotate-all` before `seed_conf`: every secret class —
the at-rest keys included — is minted fresh at the environment-bootstrap step
itself (t_96c6176d), so no shipped default or pre-reset credential survives a
reset. On the `--no-wipe` live path the databases (and the ciphertext they hold)
still exist, so `init.sh` rotates nothing. The mode's own stored-state guard
refuses (exit 3) rather than orphan state; the full matrix is in
`test-secret-bootstrap.sh`.

Why the distinction: a published default (`POSTGRES_PASSWORD=postgres`,
`S3_ACCESS_KEY=admin` / `S3_SECRET_KEY=adminadmin`) in `global.env` is not merely
a file value once the stack has started — the Postgres **role** and MinIO's root
user were bootstrapped from it and do not follow the file. Rotating the file
alone leaves the role on the old password, so phase 4 fails its own gate:

```
EDW CREDENTIAL: FAIL — POSTGRES_PASSWORD does not open database "grocery" on postgres
```

`--no-rotate` is a `generate-secrets.sh` mode, so any caller that knows its host
is live can use it (`bash generate-secrets.sh --no-rotate`). The deploy path
(`infra/scripts/app-layer.sh` step 5) calls the script with no flag on every
deploy, so it still takes the rotating path on a live slot — tracked separately
for Infra Dev, not silently changed here.

`S3_ACCESS_KEY` / `S3_SECRET_KEY` are **one** MinIO root credential, so
`--no-rotate` handles them as a pair: both absent → both are generated (a
consistent fresh pair); both present → neither is touched, published defaults
included; **exactly one absent → the run refuses, exit 4, before any write**.
The missing half cannot be reconstructed from `global.env`, and inventing it
would write a pair no process holds — the same file/service divergence the mode
exists to stop. Recover the live pair instead:
`docker exec objectstore printenv RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY`.


## The reset cycle — fresh SOURCE data on an already-built slot (t_48de0c91)

`full-cycle.sh` proves a platform built from nothing. `verisim-reset-cycle.sh` proves
the other direction: an **already-populated** EDW (secrets, Superset, marts all in
place) whose *source data* was destroyed and regenerated underneath it.

```bash
bash verisim-reset-cycle.sh            # reset → backfill → drop raw → rebuild → reconcile
bash verisim-reset-cycle.sh --probe    # can this image do it at all? (changes nothing)
```

It drives Verisim's `POST /grocery/generator/reset?confirm=WIPE_AND_RESEED`, waits
for the backfill via the **same readiness gate the pipeline uses**
(`verisim_readiness.check`, not a second weaker wait), drops the raw layer, re-runs
`grocery_complete_pipeline`, and re-asserts the reconciliation tests on data that did
not exist before the cycle started.

**Why the raw layer is dropped, not merely re-ingested.** After a reset the source
regenerates 30 days of history under *fresh* primary keys. `full` ingest tables are
TRUNCATEd and reload fine; `incremental` ones upsert over `MAX(watermark)..now`, and
their watermark is the *pre-reset* maximum — at the end of the old history. So the
window is `[pre-reset max, now]`, it fetches almost nothing, and every row the reset
destroyed survives in the EDW. Nothing catches it: `verify_raw_vs_source` is
excess-only and compares counts, and a pre-reset EDW and a post-reset source are the
same magnitude. So the platform can hold the entire old dataset with every gate green.
The drop is the documented repair (`airflow/README.md`, "Recovering from an excess").

**Requires an image that serves the route.** These routes landed on verisim branch
`t_e1a82c0c-api-gaps` and are not on every published image. Phase 0 probes and
**refuses with exit 3 having changed nothing**, rather than silently skipping — a
"reset cycle" that quietly did not reset would certify a rebuild of the data that was
already there.

Exit codes: `0` clean · `1` a phase failed · `2` bad usage · `3` image not capable
(nothing changed) · `5` refused, a load was in flight (nothing changed).
`test-verisim-reset-cycle.sh` is the offline guard test for the control flow — it
stubs `docker` and asserts the destructive phases cannot run ungated.

`test-verisim-reset-client.py` is the offline guard for the wipe/reference checks in
`lib/verisim_reset.py` — the assertions that decide whether the cycle may drop the
raw layer: `assert_wipe_took` (against the reset route's own `tables_cleared`
accounting, and against a wipe that touched the seed-only `inv.stock_levels` shelf)
and `assert_reference_intact` (the four reference tables, the loyalty roster that may
only grow, and both API envelope shapes — bare array vs `{data,total}`). It stubs
`requests` when absent, runs in ~0.14 s, and is a blocking step in the CI static job
(`.github/workflows/data-lab-ci.yml`, "Reset-cycle wipe/reference guard
(blocking)", t_37ce8964 / DEF-05):

```bash
python3 e2e-testing/test-verisim-reset-client.py   # WIPE-CHECK TESTS: PASS (30 assertions)
```

bash test-full-cycle-guard.sh  # offline tests for the at-rest guard, the raw-layer
                                # recovery window, the mart verdict and (DEF-06,
                                # t_15900a17) the 8c endpoint sweep + Marmot catalog
                                # gate. `docker` is
                                # stubbed for EVERY call (no fall-through to the
                                # host daemon — an unfixtured call exits 2), for
                                # the guard's metadata reads AND for both EDW
                                # measurements in every case, and the slot
                                # identity is a fixture ($STUB/slot.json, with
                                # DATALAB pointed at a no-stack path) rather
                                # than the host's /var/lib/data-lab/slot.json, so
                                # the at-rest control states the platform it tests
                                # (loaded, every mart populated, last load
                                # succeeded) instead of reading whatever EDW or
                                # slot role the runner has (t_da0c28a0). Green on
                                # a host with no stack — where it used to refuse
                                # ("no load has succeeded yet") and go 4-red
                                # (t_fdab5032) — and on a root slot host.
                                # Measuring a REAL EDW is test-mart-probe.sh's job.
                                # The mart
                                # assertions derive the bar from full-cycle.sh's
                                # MART_RELS_MIN and the counts from the same stub, so
                                # adding a mart model needs no edit here (t_edf6010d).
                                # The 8c cases extract ENDPOINT_TARGETS,
                                # endpoint_sweep() and marmot_catalog_gate() from the
                                # shipped script and drive them against a canned-HTTP
                                # `curl` stub: all ten surfaces healthy -> 11 PASS lines
                                # rc 0, a throwaway copy with the objectstore port moved
                                # to :9009 -> FAIL rc 1, strict vs tolerant 404, and
                                # every Marmot bootstrap failure red (26 cases, 81
                                # assertions; no docker, no network, no slot)

bash test-raw-contract-gate.sh    # offline guard for phase 8a-0, the raw landzone
                                # contract (t_0d0162a3): the comparison cannot run in
                                # CI (a GitHub-hosted runner has no landzone, so the
                                # static-job step that carried it could never pass —
                                # run 46683889389), so its phase wiring is what has to
                                # be watched. raw_contract_gate() is EXTRACTED from the
                                # script and run against a stub guard: it must pass
                                # --require and the docker-exec psql transport, record
                                # a PASS on exit 0 and a FAIL on exit 1, treat "EDW
                                # unreachable" as a FAIL rather than a skip, and fail
                                # the phase when the guard is missing. Six static
                                # assertions pin the shipped bytes (no --pgurl /
                                # host=localhost may reappear). No docker, no EDW

bash test-full-cycle-drain.sh    # offline tests for phase 6's slot drain: the drain of
                                # a scheduler-created catch-up run, the confirmation
                                # window that stops it racing the run it drains, the
                                # never-at-rest timeout and the unreadable-metadata-db
                                # refusal (stub docker for the `dag_run` read; the
                                # drain functions are extracted from the script, so
                                # this measures the shipped bytes; no state touched)

bash test-armed-dags.sh          # offline guard for the cycle's ARMED DAG set (t_dee9a636):
                                # a wipe recreates every `dag` row PAUSED, and this
                                # harness used to unpause six of the nine DAGs infra's
                                # app-layer.sh calls ARMED_DAGS — so a cycle that passed
                                # its own gates handed back a slot `deploy.sh --inspect`
                                # calls `provisioned=no` (t_e8bf6977's symptom). Static:
                                # ARMED_DAGS == the recorded contract == infra's file when
                                # infra is on the host, every phase-6 unpause names a
                                # member, ARM_ONLY_DAGS is a disjoint subset, the two arm
                                # paths cover the list exactly, and ARM_NO_SCHEDULE_DAGS
                                # is exactly the ARM_ONLY DAGs whose source says
                                # `schedule=None` (four mutants prove each rule, in
                                # throwaway copies). Dynamic: phase_arm() extracted from
                                # full-cycle.sh against a stubbed `docker` — one unpause
                                # per ARMED_DAGS name in list order, then the read-back
                                # judged (paused / missing / unreadable) and the
                                # scheduled-only DAGs' catch-up runs judged by OUTCOME,
                                # with the wait proven not to include the schedule=None
                                # pair. Offline: no docker, no Airflow, no slot.

bash test-full-cycle-no-wipe.sh  # offline tests for `--no-wipe` phase 3 (t_4a1a8fe2):
                                # phase_reseed() is extracted from full-cycle.sh and
                                # driven with stubbed generate-secrets.sh / init.sh,
                                # asserting --no-rotate is passed exactly when a live
                                # _conf/ exists (and NOT on a wiped or empty one, so
                                # the fresh path never goes quiet); then the shipped
                                # generate-secrets.sh runs --no-rotate over the live
                                # shape (published defaults, S3 lines with their
                                # trailing comments) and the three key lines must stay
                                # byte-identical (sha256). The no-flag control on the
                                # same bytes must still rotate, so the flag has teeth.
                                # A half-present MinIO pair (one published default, one
                                # sentinel) must be REFUSED with exit 4 and no write in
                                # both directions, while the no-flag control on the same
                                # bytes still rotates the pair together. Offline: no
                                # docker, no database, no slot.

bash test-harness-quoting.sh    # the static guard for single-quoted `bash -c '…'`
                                # bodies (t_8ab9152f, the class behind t_f4bd4e9b): an
                                # apostrophe inside one ends the string early, and
                                # bash silently takes the rest of the program as
                                # argv — `bash -n` passes, the later commands never
                                # run. Scans EVERY *.sh in the tree and fails on a
                                # possessive inside the body or on prose after the
                                # closing quote, naming the opener's line; its
                                # self-check proves both directions on throwaway
                                # copies (including the err "… sh -c '…'" false
                                # positive and a body inside "$( … )"). Offline: no
                                # docker, no network, no slot.

bash test-edw-credential.sh     # the EDW credential, BOTH halves (t_f96d2f11 +
                                # part 5 of t_e80cce98): parts 1-4 pin the
                                # global.env LINE defect — a trailing comment that
                                # compose's ${VAR} strips and `docker run
                                # --env-file` does not, so one line meant a
                                # 59-byte password to the exporter and a working
                                # one to the stack; the shipped file must be a
                                # bare token, the pre-fix shape must FAIL naming
                                # the key, the online half must name the right key
                                # for each server answer, and start.sh must call
                                # the checker through fail_stack. Part 5 delegates
                                # to test-edw-python-credential.sh below, so one
                                # command answers "is the EDW credential right?"
                                # instead of a green line over the half nobody
                                # ran. Offline: stubbed docker, throwaway copies.

bash test-edw-python-credential.sh # the static guard for a python consumer that
                                # carries or re-resolves the EDW credential
                                # (t_e80cce98, the class behind t_f4bd4e9b): after
                                # t_521f96b2 rotated POSTGRES_PASSWORD off the
                                # published literal, four python consumers still
                                # resolved it their own way and a full cycle found
                                # each one at a different layer. The module
                                # airflow/dags/tools/edw.py is now the one owner;
                                # the engine `lib/audit_python_credentials.py`
                                # AST-scans EVERY *.py under airflow/ and superset/
                                # and fails on a hard-coded password key, a
                                # published-literal fallback, an EDW URL with a
                                # literal password, a PGPASSWORD= value (a string or
                                # written into os.environ), an unrendered env_var()
                                # template reaching a libpq connect (psycopg2.connect
                                # or a connect(...) imported by name), a literal
                                # assigned into a password slot
                                # (d["password"] = …, setdefault, a password
                                # attribute in a file that connects), dbt's own
                                # profiles.yml yaml-loaded in-file and
                                # handed to psycopg2.connect without the owner (the
                                # shape that actually shipped — the template never
                                # appears in the file), and (under airflow/) any
                                # direct POSTGRES_PASSWORD read outside the owner.
                                # It NAMES file:line, and --verbose prints every
                                # file it read. The self-check proves it both
                                # ways on throwaway copies — the clean tree passes,
                                # and the pre-fix shape re-introduced in a copy
                                # fails. Offline: no docker, no database.
                                # This suite also runs as PART 5 of
                                # test-edw-credential.sh above; run it directly
                                # for --verbose/--root or when debugging a finding.
                                # Its own part 5 covers the layer the python scan
                                # cannot see: lib/check_profile_credential.py
                                # requires every password: line in EVERY
                                # profiles.yml under the tree
                                # (airflow/dbt/profiles.yml and
                                # dbt-docs/profiles.yml) to be exactly the
                                # env_var('POSTGRES_PASSWORD', '') template,
                                # because that is what the owner renders and what
                                # dbt runs with — the support profile shipped a
                                # literal there (bba24bf) while every python file
                                # was clean, and dbt-docs shipped the `postgres`
                                # fallback while this checker hardcoded the airflow
                                # path (t_bca11a62).

bash test-superset-login-credential.sh # the same kind of rule for the SUPERSET
                                # ADMIN credential (t_3431ab85). generate-secrets.sh
                                # rotates SUPERSET_ADMIN_PASSWORD on every fresh
                                # install, and three families of consumer were still
                                # falling back to the published `admin` pair with
                                # NOTHING in the tree failing: the four
                                # create_*_dashboard.py seeds (superset-setup exit 1,
                                # 0 of 10+ dashboards seeded), verify_dashboard_charts
                                # (401 -> verify_seed.sh red) and dom-scan.js (could
                                # not log in, reported as a platform failure).
                                # lib/audit_superset_logins.py AST-scans every *.py
                                # under superset/, judges ONLY the files that POST
                                # /api/v1/security/login, and fails on a literal
                                # bound to a password-shaped name, a literal (or a
                                # literal-bound module constant) as the login
                                # password's DEFAULT, a SUPERSET_ADMIN_PASSWORD read
                                # with a literal fallback (positional or `or`), a
                                # module-local admin_password() that returns a
                                # literal, and a login whose password resolves
                                # from nowhere (not the environment, not
                                # --pw-stdin, not the owner helper
                                # setup.admin_password, not a parameter). Coverage
                                # is a count AND a name
                                # list — the seven consumers it expects are listed in
                                # the suite, so a new consumer reds instead of
                                # widening the green. Part 5 covers dom-scan.js: a
                                # static rule against `env.SUPERSET_PASSWORD || '<lit>'`
                                # (with its own red control) and the behavioural
                                # refusal (exit 3 naming SUPERSET_PASSWORD), skipped
                                # LOUDLY if node is absent. Offline: throwaway
                                # copies, no docker, no database, no network.
                                # test-edw-python-credential.sh part 4d names this
                                # suite as the owner of the Superset-login shape it
                                # deliberately stays silent about.

bash test-pg-tls.sh             # Postgres TLS invariants (audit H8, t_2cecee9b):
                                # every EDW connection names an explicit sslmode,
                                # every TCP auth rule in postgres/pg_hba.conf is
                                # hostssl (no cleartext fallback), and the cert
                                # generator is wired into init.sh, mode 0600 and
                                # idempotent. The URI scan is SHAPE-aware rather
                                # than a grep for the scheme (t_688e6931 — it was
                                # 4-red on main for shapes it never meant to
                                # cover). It skips, and PRINTS the reason for:
                                # an f-string builder whose sslmode lands on a
                                # later line; a URI literal used in
                                # `.startswith(…)` or `==` (an assertion about a
                                # string, never a connection); and a SOURCE-db DSN
                                # — `sslmode=verify-full` is an EDW invariant, the
                                # Verisim source has ssl=off in its own image, so
                                # the EDW is the host named `postgres` and any
                                # other host is out of scope here. Four controls
                                # run on throwaway copies: a verbatim copy passes
                                # (baseline); removing sslmode from
                                # airflow/dbt/profiles.yml fails and NAMES the
                                # file; a literal EDW URL without sslmode fails
                                # and is named; and the three skipped shapes under
                                # NEW filenames stay green — the rule is a shape,
                                # not a file:line list. Offline: no docker, no
                                # database.
                                #
                                # NOT part of full-cycle.sh, deliberately. The
                                # cycle has no offline-guard phase at all (it runs
                                # zero test-*.sh), and this guard is red before a
                                # phase ever starts when the TREE is wrong — so a
                                # red here is a defect in the commit, never a
                                # platform failure and never a reason to re-run a
                                # cycle.

bash test-start-postgres-gate.sh # offline tests for start.sh's postgres readiness gate
                                # (t_e348e37c): that it returns immediately when postgres
                                # is already up instead of sitting out a fixed sleep, and
                                # that it FAILS rather than reporting ready in the three
                                # states a socket-based pg_isready would wave through —
                                # the entrypoint's socket-only init temp server, a server
                                # up with the databases still absent, and a partial
                                # init. Also pins the shared failure policy, so a timed-out
                                # gate is counted under --continue-on-error like any other
                                # stack failure (stub docker; the gate functions are
                                # extracted from start.sh, so this measures the shipped
                                # bytes; nothing is started or stopped)

bash test-start-registry-sentinel.sh # offline tests for start.sh's registry-sentinel
                                # guard (t_4188a74d): a stack whose image refs render
                                # `${MINIO_REGISTRY:-registry.invalid}` renders the
                                # committed sentinel, and a slot that still carried it
                                # failed phase 4 with "failed to resolve reference
                                # registry.invalid/admin/minio@sha256:…" — which names
                                # neither the variable nor the file. Asserts a sentinel
                                # stack is refused BEFORE any pull/up, that the message
                                # names MINIO_REGISTRY + global.env + the sync step, that
                                # --continue-on-error counts it and moves on, and that a
                                # real host still pulls and starts exactly as before.
                                # Runs on its own FIXTURE stack (261209, t_2c9dfdd8): no
                                # live stack interpolates MINIO_REGISTRY any more, so the
                                # guard's coverage must not depend on the tree.
                                # (stub docker; start_or_fail is extracted from the
                                # shipped start.sh; nothing is pulled or started)

bash test-dbt-deps-provisioning.sh # offline tests for start.sh's dbt-package provisioning
                                # (t_138e198c): every project under airflow/dbt/ that
                                # declares packages.yml gets `dbt deps` inside
                                # airflow-worker, so a slot that never ran the support
                                # domain no longer dies in the first support_dbt run with
                                # "found 3 package(s) specified in packages.yml, but only
                                # 0 package(s) installed". Asserts the glob (not a name
                                # list), the container project paths, and the
                                # POSTCONDITION — 'dbt deps' exiting 0 with an empty
                                # dbt_packages/ is a failure, not a success — by running
                                # the shipped function bodies against a stub project tree
                                # and a stub docker. Also checks every project's
                                # dbt_packages/ is git-ignored, so provisioning leaves
                                # `git status` clean. Offline by default; `--runtime`
                                # deletes a project's dbt_packages on THIS slot and
                                # proves start.sh repopulates it, that `dbt source
                                # freshness` then exits 0, and that it survives a
                                # stop.sh/start.sh cycle.

bash test-mart-probe.sh         # the mart row probe against a real EDW: adds one empty
                                # mart relation and asserts the probe NAMES it instead of
                                # dying (t_0675c2ca). Needs the stack up; creates and drops
                                # mart.zz_probe_empty_tmp. Runs in full-cycle.sh phase 8d

bash test-column-profile.sh     # proves every rule in data-tests/column_profile.py FIRES,
                                # and that the harness cannot report a partial profile as
                                # clean (t_0845f224). Builds a throwaway postgres cluster
                                # (no docker, no slot, no network), one fixture per rule
                                # plus 51/67/120-column wide tables, a view and an empty
                                # table, and asserts the EXACT finding set. Then mutates the
                                # implementation — one detector disabled per mutant, plus
                                # the pre-fix wide-table (single jsonb_build_object) and
                                # view-sampling (TABLESAMPLE on a view) shapes, which must
                                # exit 3 rather than report a clean profile — and a stub
                                # that finds nothing. A mutation whose anchor line is gone
                                # FAILS instead of skipping. The throwaway cluster comes
                                # from postgres server binaries (initdb/pg_ctl) OR, on a
                                # host that has only docker (a slot), a `postgres:18`
                                # container; with neither it refuses (exit 2) because it
                                # could not produce a verdict. Nothing outside a scratch
                                # dir is touched. Runs in full-cycle.sh phase 8d as a GATE
                                # — the profiler's rules must keep firing even though its
                                # findings (8b-iii) stay report-only.

bash test-superset-provisioning.sh # offline tests for install.sh's Superset provisioning
                                # step: it WAITS for the marts and defers loudly without
                                # them, then runs the scripted seed (superset-setup) and
                                # the registry<->dashboard coverage gate. Asserts the single
                                # provisioning path end to end: no import call is ever made,
                                # a failing seed and a red gate both fail the run, and the
                                # repo ships no dashboard bundle left to drift from the seed
                                # (stub docker/curl, synthetic TRAP bundle, no state touched)

bash test-dataset-metadata-gate.sh # offline tests for superset/verify_dataset_metadata.sh —
                                # the stale-dataset gate (fixture lists through the gate's
                                # EDW_LIST/SUP_LIST/SUP_DS_LIST hooks; no state touched)

bash test-seed-chart-identity.sh # offline tests for the chart-identity rule in
                                # superset/create_missing_dashboards.py: the seed adopts an
                                # existing chart by NAME + DATASET, never by name alone —
                                # a same-named chart on another mart is refused with a
                                # warning, and the lookup pages past the 100-row page
                                # Superset actually serves. Drives the real module against
                                # a fake chart API; a red control runs the same driver
                                # against the pre-fix name-only lookup (t_0f87aab9).
                                # Also covers the `&`-in-the-name refusal: a chart called
                                # 'Cancellation & No-Show Rate by Channel' must be REUSED
                                # (the fake answers 400 "Not a valid rison/json argument"
                                # for that filter, as the live API does), including when
                                # its row sits past page 0 — with a red control for the
                                # pre-fix no-fallback lookup (t_3255e0c9)

bash test-seed-lookup.sh        # offline tests for superset/_superset_lookup.py, the ONE
                                # list-API lookup both dashboard seeds and setup.py use:
                                # the 100-row page clamp, the unfiltered fallback for a
                                # filter the API refuses ('&'), the client-side re-match
                                # that stops a filter-ignoring server from handing back a
                                # foreign chart, and the LOWEST-id rule in setup.py's
                                # existence maps over a changed_on-DESC listing. Three red
                                # controls (no fallback / no re-match / setdefault), plus
                                # wiring checks that init.sh seeds the module (t_3255e0c9)

bash test-secret-bootstrap.sh   # offline tests for the env-level secret bootstrap
                                # (t_96c6176d): generate-secrets.sh --rotate-all mints a
                                # fresh value for every secret class on a fresh tree and
                                # rotates again on a re-run; its live-host guard REFUSES
                                # (exit 3, nothing written) on an initialised Postgres
                                # cluster / Dockhand DB / Marmot cluster / CloudBeaver
                                # workspace, and KEEPS VERISIM_POSTGRES_PASSWORD when the
                                # source cluster survived the wipe (refusing a published
                                # default in that case); init.sh runs --rotate-all on a
                                # fresh _conf/ and on --wipe (before seed_conf, so the
                                # CloudBeaver datasource renderer and the env-level
                                # reads see the post-rotation global.env) and never
                                # rotates when it keeps a _conf/.

bash test-secret-defaults.sh    # offline tests for global.env's shipped secret defaults:
                                # the three session/JWT keys are the GENERATE_ME_SECRET
                                # sentinel and the two key-shaped ones (Fernet, Dockhand)
                                # decode to data-lab-shipped-default-key-00N; no
                                # .env.example carries a concrete value; and in a temp
                                # copy of the tree generate-secrets.sh replaces the
                                # sentinel, leaves nothing sentinel-shaped in any .env,
                                # does NOT touch the key-shaped defaults, and hands
                                # the SUPERSET_SECRET_KEY rotation to
                                # scripts/superset-secret-key.sh (it records the old
                                # key, refuses an unrecoverable rotation and
                                # re-encrypts — t_002d0cd4; its own suite is above).
                                # A red control reproduces the
                                # b18088e shape (a concrete value survives the generator)
                                # so the check is not vacuous (t_35b04ad9).
                                # Part 4b and part 7 assert the MODES: every service
                                # .env and global.env is 600 — after the sync on a
                                # SECOND run (a fill-time-only chmod is not enough),
                                # after generate-secrets.sh, and from install.sh's own
                                # fill, its already-exists branch and its global.env
                                # (t_bec3549f).
                                # Part 8 runs install.sh's own Generate-secrets +
                                # Patch blocks + the sync on a fresh-tree fixture,
                                # and part 8b runs init.sh's CloudBeaver renderer on
                                # it, so the generated user names reach the console's
                                # connections while NO generated password does
                                # (t_5377b572, t_e4d8ed68 Option B).
                                # Part 10 is the only part that needs docker: it
                                # resolves airflow/compose.yaml with `docker compose
                                # config` (the client-side resolver — no daemon) and
                                # requires every service on the shared
                                # x-airflow-common anchor to actually RECEIVE
                                # SUPERSET_ADMIN_PASSWORD / AIRFLOW_WWW_USER_PASSWORD
                                # (a key in .env is interpolation only — the round-1
                                # review of t_8bfb10c8 found both consumers falling
                                # back to the published `admin`). Without docker
                                # compose it reports a failure rather than a skip, so
                                # a wired-looking tree cannot pass on a host that
                                # cannot prove the merge. The fixtures that run
                                # generate-secrets.sh export DOCKER_CMD at a recording
                                # stub that answers nothing (scripts/superset-secret-key.sh
                                # reads it), so no fixture can reach a real daemon and
                                # part 13 asserts the stub log holds no compose /
                                # force-recreate call (t_da0c28a0: part 9's fixture once
                                # recreated prod/109's running `superset` container).
                                # Same part pins the Dockhand
                                # decision (setup.sh takes DOCKHAND_* from the
                                # environment; the banner no longer prints the pair).
                                # Slot-aware: run in place on a live slot it asserts the
                                # COMMITTED global.env and says so — see "The
                                # shipped-defaults guard on a slot" below.

bash test-cloudbeaver-seed.sh  # the seed CloudBeaver's console reads (t_5377b572,
                                # audit M4; t_e4d8ed68 Option B): the tracked
                                # data-sources.json carries NO password, points
                                # the Verisim source at verisim-grocery on
                                # datalab_shared, and init.sh renders this host's
                                # USER NAMES ONLY into the workspace copy — no
                                # password key at all — mode 600, chowned to the
                                # dbeaver uid 8978 so the server can read it, with
                                # a chown-call stub plus awkward/degraded/rotated
                                # values and a red control on the password detector.
                                # Why it matters: the JVM is uid 8978, not root, so
                                # a root-owned 0600 render blanked the console until
                                # a restart and stored plaintext credentials.

bash test-superset-secret-rotation.sh # offline tests for the SUPERSET_SECRET_KEY rotation
                                # guard (t_002d0cd4): a tree reset restores the
                                # GENERATE_ME_SECRET sentinel, the next
                                # generate-secrets.sh / install.sh writes a fresh
                                # key, and the metadata DB survives the reset
                                # holding ciphertext under the OLD key — which
                                # silently broke every stored connection on
                                # dev/106 (t_afa0c93e). scripts/superset-secret-key.sh
                                # must record the outgoing keys before anything is
                                # overwritten, REFUSE a rotation whose ciphertext
                                # cannot be re-encrypted, and re-encrypt + verify
                                # when it can. Runs in a temp copy of the tree with
                                # `docker` stubbed and backed by a real keyed cipher,
                                # so "still decrypts under the new key" is measured,
                                # not asserted from a log line; also covers the
                                # Superset-down deferral that start.sh drains and the
                                # red control (ciphertext, no key -> exit 3, no writes).

bash test-secret-defaults-slot-aware.sh # offline tests for that slot-awareness (t_5807e8f9):
                                # builds a slot-shaped tree (git index at the committed
                                # content, working global.env site-local) and asserts the
                                # in-place run PASSes every assertion and names the substitution,
                                # writes nothing into the tree; that forcing the working
                                # tree still fails loudly; that a committed concrete
                                # value is still caught; that no live value is ever
                                # printed; and that the clean-checkout / git-archive
                                # invocations and the exit-2 usage errors hold

bash verify-image-pins.sh       # the repo-wide image-pin check (audit H6, t_c7a88c03):
                                # asserts no `image:` line names a floating tag, that
                                # every digest pin is well-formed and carries
                                # `pull_policy: missing`, and that the record matches
                                # the reviewed digests in docs/image-pins.lock. That
                                # last check is the load-bearing one: re-pointing an
                                # `image:` line to a different VALID digest passes
                                # every other test and is exactly H6's "a pin that is
                                # never verified is a slower :latest". Add --online to
                                # resolve each pinned digest against its registry (an
                                # interpolated host is taken from the environment, and a
                                # pin whose host is still the .invalid sentinel is
                                # reported as NOT PROBED and counted, not failed), and
                                # --host <ssh-target> to compare the pins against the
                                # images a running slot actually has, and to require the
                                # slot's stack .env pin for an interpolated digest (a
                                # cleared pin is invisible while fallback == pin).
                                # Offline and
                                # fast by default; exit 1 on any failure.

bash test-image-pins.sh         # the NEGATIVE tests for the checker above: every
                                # case breaks the tree on purpose (floating tag,
                                # re-pointed valid digest, missing/stale lock entry,
                                # malformed digest, missing pull_policy, a digest
                                # re-pointed INSIDE a ${VAR:-…} group, a group with no
                                # default) and asserts the checker FAILS. The --online
                                # cases use a stub probe, so they need no network: the
                                # sentinel is skipped not failed, a supplied host is
                                # probed with the tree's digest, a wrong digest at that
                                # host still goes red, and a broken host is never
                                # mistaken for a sentinel. Cases 21-27 use a stub ssh
                                # slot: a cleared/empty/missing .env pin fails with
                                # "no .env pin", a disagreeing or malformed pin fails,
                                # and a matching (even quoted) pin passes. A pin
                                # checker that has only ever reported PASS is not a
                                # checker.
                                # Cases 15-17 are not about the checker at
                                # all: they compare docs/image-pins.md §"Current state"
                                # to docs/image-pins.lock in both directions, so the
                                # table cannot drift from the record the way it did for
                                # three releases (and by omission of a row) before
                                # t_c5efef3b. A stale digest, a row with no lock entry
                                # and a lock entry with no row each fail naming the row.
                                # CI CALLER: the static job of
                                # .github/workflows/data-lab-ci.yml runs this suite as
                                # a blocking step (t_3b04b89a), so the doc↔lock drift
                                # is caught on a push rather than when someone
                                # remembers to type the command.

bash test-rustfs-battery.sh     # the RustFS swap gate (t_ed910a6f): boots the
                                # digest-pinned rustfs/rustfs on a disposable
                                # container and measures what the S3 path needs —
                                # CRUD, credential rejection, 1,200-key pagination,
                                # 64 MB multipart with a checksum, 20 concurrent
                                # writers, presigned GET, presigned POST policy
                                # enforcement, versioning, then SIGKILL (exit 137)
                                # and restart on the same data dir with the
                                # snapshot's counts and checksums re-read. Exit 2
                                # (never a skip) when docker, boto3 or the pull is
                                # unavailable; --fault wrong-secret|bad-bucket is
                                # the non-vacuity control and must exit 1.
                                # Needs docker + boto3; touches no stack file.
                                # Numbers and the one S3 deviation: docs/rustfs.md

bash install-trivy.sh              # Install the PINNED Trivy (0.77.0) into /usr/local/bin,
                                # sha256-verified against the pin in the script (t_1a36c4c1).
                                # Idempotent: a binary already answering 0.77.0 exits 0 with
                                # no download; a wrong/missing version is fetched, checked and
                                # installed, and its `Version:` line read back. The deploy's
                                # app-layer step runs this on every provision/rebuild (the
                                # golden template is bare), so a fresh slot has trivy; on a
                                # slot that lost it this is the one-command repair:
                                #   bash /opt/data-lab/e2e-testing/install-trivy.sh

bash cve-scan.sh [--host <t>] [--ssh-key <k>]   # Trivy CVE scan of the pinned image set (t_c7a88c03).
                                # Reads docs/image-pins.lock — the reviewed set, not
                                # the compose files — and writes a dated record to
                                # docs/cve-scan-YYYY-MM-DD.md. Needs trivy where the
                                # images are: pass --host for a slot-only image, or for
                                # an image no host has pulled yet — a pin that is public
                                # (rustfs, aws-cli since 261209) can be pulled anywhere.
                                # --ssh-key is passed to every ssh
                                # (with IdentitiesOnly=yes) so the documented command
                                # works with no ambient agent. A missing trivy is exit
                                # 2, never a clean result; ssh that cannot reach the
                                # host is exit 2 naming the transport, never "trivy is
                                # not installed". The record holds ONE ROW PER LOCK
                                # ENTRY; a run that accounts for fewer entries than the
                                # lock has is exit 2 and moves its short record to
                                # <out>.partial, so nothing at the record path claims the
                                # set (t_aaee8d1d). It NEVER overwrites an existing
                                # record: a target that is already there is exit 2 naming
                                # the file and suggesting a UTC-hour name, because these
                                # records are committed evidence other files cite by name
                                # (t_389a518d) — see docs/image-pins.md step 3.
                                # See docs/image-pins.md.

bash test-install-trivy.sh       # offline guard for install-trivy.sh (t_1a36c4c1):
                                # a binary already at the pin exits 0 with no download, a
                                # wrong version is not "already installed", a failed or
                                # tampered download (stub curl / local tarball) refuses
                                # with sha256 MISMATCH and installs nothing, and an
                                # architecture with no pinned tarball refuses before
                                # downloading. TRIVY_TEST_LIVE=1 adds the real GitHub
                                # download into a temp dir (~50 MB, needs network).

bash test-cve-scan.sh           # offline guard for cve-scan.sh's image loop
                                # (t_aaee8d1d). Its ssh stub DRAINS STDIN exactly as
                                # the real one does when it was not given -n — which
                                # is what silently cut the --host scan to 1 of 7 rows
                                # — and it asserts one row per lock entry in lock
                                # order in BOTH modes, a skip that does not end the
                                # loop, the NOT SCANNED row, and exit 0/1/2. Cases 6-8
                                # keep the diagnostics apart: an unreachable host names
                                # ssh and never trivy (no record written), an absent
                                # trivy carries the install advice and never blames
                                # ssh, and --ssh-key reaches every ssh the script makes.
                                # A self-check re-plants the pre-fix loop and requires
                                # the guard to catch it — including that the short record
                                # does NOT stay at the record path (it lands on .partial).
                                # Cases 9-11 are the record-refusal guard (t_389a518d):
                                # a default name that already holds a record is refused
                                # with that file left byte-identical, the control (no
                                # record for today) still writes the dated name, and an
                                # explicit --out is refused the same way; a self-check
                                # disables just that condition and shows the planted
                                # record being destroyed. No trivy, no docker, no ssh,
                                # no network (~2 s).

bash e2e-test.sh                # data-correctness checks against a running stack

bash test-accepted-sockets.sh    # the accepted /var/run/docker.sock set (audit C3,
                                # t_e059c85d): resolves every compose.yaml through
                                # `docker compose config` — so YAML anchors and
                                # `<<:` merge keys are expanded exactly as the daemon
                                # sees them, which is how airflow's 6 inherited
                                # holders were ever missed — and asserts the set of
                                # socket/group_add holders equals the two documented
                                # in docs/accepted-docker-sockets.md. Needs the
                                # docker CLI but NOT a running daemon. Every stack in
                                # the list must resolve or the run refuses with
                                # exit 2 naming it (t_be4787ed: a stack dropped by a
                                # resolver error made the check run on 7 of 9 stacks
                                # and report ok); every `:?` variable the seven
                                # guarding stacks declare (eleven) is filled with
                                # interpolation-only placeholders when unset so
                                # a bare checkout with no rendered `_conf/` resolves
                                # all of them. A red control re-adds the socket to
                                # airflow-scheduler in a temp copy, proves the
                                # mutation landed (2 lines added, 0 removed), and
                                # asserts the check REJECTS it, so a pass is not
                                # vacuous (t_35b04ad9 shape). The stack list is the
                                # RECORD, not test output: the walk prunes `logs/` and
                                # a slot's `_backups/` credential-rotation copies from
                                # ONE OUTPUT_DIRS list and PRINTS every file it dropped,
                                # so a slot reading 10 against a recorded 9 answers
                                # itself (t_7b25545b, t_74d74b1f). The scope is asserted
                                # every run — every top-level */compose.yaml on disk must
                                # still be in the list — so an over-wide prune fails
                                # instead of quietly shrinking the audit.

bash test-superset-csrf.sh     # proves superset/superset_config.py really ENFORCES
                                # CSRF (audit C4, t_fe20cb78). Builds the real app from
                                # the real committed config in the real
                                # apache/superset image and asserts on behaviour: an
                                # AUTHENTICATED cookie session with no token is
                                # rejected 400 "The CSRF token is missing.", a wrong
                                # token is "invalid", the session's real signed token
                                # is accepted, and a Bearer JWT is exempt (the
                                # automation path). Reading the flag proves nothing on
                                # its own, and two easy ways to get a false pass are
                                # handled: an unauthenticated POST 401s at FAB's guard
                                # before CSRF runs, and the session holds the RAW token
                                # while the request needs the SIGNED one. `--negative`
                                # flips the flag off and REQUIRES the proof to fail.
                                # Runs against a throwaway postgres on a scratch
                                # network: the live metadata DB is never contacted.
                                # Runs in full-cycle.sh phase 8d, with the slot's own
                                # `_conf/superset/pip-extra` and the image the running
                                # superset container names.

bash repair-timeclock-break-pairs.sh [--apply] [--re-read] [--date YYYY-MM-DD]
                                # not a test: the recovery for a live slot whose
                                # timeclock history needs SOURCE-side repair (a
                                # break_start with no break_end, the pre-ca5bafa
                                # generator, t_a24cfbc6). Report-only by default;
                                # closes the pair in the SOURCE and re-reads the day
                                # into the EDW. Runs on the slot. See the section
                                # below — since t_64da90fb the ingest itself reaches
                                # back 365 days, so a plain run fetches a late write
                                # and this script is for row repair, not for reach.

Exit 0 = all tests pass, 1 = any test fails.

## Recovering an unpaired timeclock break (t_fa8cad04)

`assert_timeclock_pairs` is a hard (severity=error) invariant: per (employee, day)
the clock_in/clock_out and break_start/break_end counts must match, for every day
before today. The generator used to write a break as two events in two different
hourly ticks, and hour 18 — the last such hour — left every 18:xx break_start
open: 12 employee-days on test 107's seed day 2026-09-21, `break_start` 24 /
`break_end` 12, all at 18:00-18:53. The generator's fix (verisim `ca5bafa`) stops
new ones; it cannot repair the rows already on disk:

* the load is an upsert keyed on `event_id`, so re-reading that day from an
  unrepaired source re-ingests the defect verbatim rather than removing it — the
  SOURCE rows are what this script repairs;
* the EDW cursor for this table is `event_dt` (business time), so a row a repair
  back-dates to that day sits below `MAX(event_dt)`. Since t_64da90fb the ingest
  reaches back 365 days under that watermark (the `timeclock_events` entry in
  `INCREMENTAL_LOOKBACK_DAYS`, airflow/README.md → "The route still without an
  insert clock"), so an ordinary ingest run now fetches it too — before that change
  every later incremental run started past it and `--re-read` was the only way in.

Recovery is therefore two halves, and this script is both:

```bash
bash repair-timeclock-break-pairs.sh                   # report: source pairs vs EDW pairs, changes nothing
bash repair-timeclock-break-pairs.sh --apply           # close the open breaks in the SOURCE (idempotent)
bash repair-timeclock-break-pairs.sh --apply --re-read # ... and re-read the day(s) into the EDW through the DAG
bash repair-timeclock-break-pairs.sh --apply --re-read --date 2026-09-21
```

* The missing half is deterministic — a break is one 30-minute pair
  (`BREAK_LENGTH_MINUTES` in verisim `grocery/generator/models/timeclock.py`) — so
  the `break_end` is written at `break_start + 30 minutes` and each recovered row
  carries a note naming the recovery. An unpaired **clock** punch is *not*
  reconstructible; the script reports it and leaves it alone.
* `--re-read` uses the DAG's documented params
  (`{"start_dt": "...T00:00:00-04:00", "end_dt": "...T23:59:59-04:00"}`), built in
  the source's own timezone, and waits for the run — the window is the point, since
  a scheduled run's own window starts at the watermark and only reaches back as far
  as the reach (365 days for this table since t_64da90fb), while the params put an
  arbitrarily old day back in play.
* Both halves are idempotent, so re-running is safe. The default day predicate is
  the test's own (`event_date < current_date`): an open punch on the current day is
  legitimate.
* verisim t_ca6642e0 (the realtime-shape fix, after `ca5bafa`) made that exclusion
  matter routinely: the realtime path now writes a break's two halves in different
  ticks, 30 minutes apart, and re-derives the closing half from its plan — so an
  open break *today* is ordinary. Past days stay complete (the model never rewrites
  a day it did not write) and the 30-minute spacing this repair assumes is
  unchanged, so the `break_end` reconstruction above still holds.

Verify with the invariant, not with the row counts:

```bash
docker exec airflow-worker sh -c 'cd /opt/airflow/dbt/grocery && \
  dbt test --select assert_timeclock_pairs --profiles-dir /opt/airflow/dbt --no-use-colors'
```

Measured on 2026-09-30. Test 107: 12 rows closed in the source, then the windowed
re-read of 2026-09-21 (that day's window: 246 rows, `reconciliation ok — 246
distinct rows landed vs 246 advertised`) turned `assert_timeclock_pairs` from
`[FAIL 12]` to PASS, and the staging suite from ERROR 3 to ERROR 2 (the two left
are t_e8dd729a's online FK orphans — 19 events / 259 items, untouched by this).
A fresh seed before 18:00 local cannot reach the break defect either way; that
caveat lives on t_a24cfbc6.

Dev 106 needed no source repair — its seed day stopped before 18:00 local, so
2026-09-21 holds no breaks at all — **but it was red from the other side of the
same trap**: its raw held 96 of the source's 99 clock_outs for that day, a punch
the day's read had already passed, so `assert_timeclock_pairs` was failing there
too (`[FAIL 3]` in its 08:01 run) while the source was already correct. A windowed
re-read with no source repair closed it (198 rows landed vs 198 advertised; PASS).
That is the case the re-read half exists for on its own: the EDW can be the one
that is behind.

Note what `--re-read` costs: it triggers the whole ingest DAG, so the `full` tables
reload as they always do, the incremental ones take that day's window, and the run
holds `grocery_ingest_api`'s `max_active_runs=1` slot for its duration — a
scheduled pipeline run that arrives meanwhile queues behind it, and the per-table
advisory lock is what keeps the two from colliding. Expect minutes, not seconds;
on a slot whose seed day was regenerated more than once that day's item tables are
large (dev 106's 2026-09-21 ran to hundreds of thousands of `pos_transaction_items`
— the run is an ordinary ingest and is safe to leave to finish).

## The shipped-defaults guard on a slot (t_5807e8f9)

`global.env` is the one file in the tree that is legitimately host-local: a live
slot's working tree carries that host's rotated live secrets plus its own `IP` /
`HOMEPAGE_ALLOWED_HOSTNAMES`, while the committed file carries the shipped
defaults. The deploy-owned refresh names it `SITE_LOCAL`
(`infra/scripts/refresh-slot-tree.sh`) and preserves it byte-for-byte for exactly
that reason.

`test-secret-defaults.sh` guards the **committed** tree: part 1 asserts the five
shipped defaults, and parts 4 and 6 drive `generate-secrets.sh` and `install.sh`'s
patch against an offline copy of it. Asserting the working tree on a slot is
therefore a failure by construction — part 1 fails on the five site-local values
(5 assertions), part 4 follows because the generator correctly sees non-sentinel
values and generates nothing (4), and part 6 likewise (12): `FAIL (21 of 42)`,
measured on dev/106 and test/107 at 518523e. That verdict reads as "the refresh
broke the slot" and invites "repairing" the one file that must never be touched.

So the suite is slot-aware. When the working-tree `global.env` differs from the
committed one it prints one explicit note and asserts the committed copy (the git
index — what a commit right now would ship), which is what it guards. On a slot (CT107)
the run looks like this:

```
$ bash /opt/data-lab/e2e-testing/test-secret-defaults.sh
=== global.env shipped secret defaults
tree: /opt/data-lab
global.env: the COMMITTED copy (git index) — the working tree differs; see the note below

note: /opt/data-lab/global.env differs from the committed one. On a live slot that is the
      site-local copy: it carries the host's rotated live secrets (and the host's
      IP / HOMEPAGE_ALLOWED_HOSTNAMES) and must not be touched — a refresh
      preserves it byte-for-byte. …
        working tree  sha256 a9803041d1f2a592…
        committed     sha256 fd0c54405c366fe9…
      This is expected on a slot. To assert the working tree instead:
        SECRET_DEFAULTS_SOURCE=worktree bash …/test-secret-defaults.sh
…
SECRET-DEFAULT TESTS: PASS (88 assertions)
```

The note is expected on a slot, and the file must **not** be edited to silence it.
In a clean checkout the two copies are the same bytes, so the run is unchanged:
88 assertions, no note. `bash e2e-testing/test-secret-defaults-slot-aware.sh`
asserts all of the above offline (41 assertions) — including that the in-place run
writes nothing into the tree it asserts, and that no live value is ever printed.
Both red controls (the guard's part 5 and the slot-aware test's test 7) **build**
their concrete value at runtime instead of committing it (t_e91ab615): it is still
a 64-char `[A-Za-z0-9]` value with no sentinel in it — the b18088e shape, which is
what makes the control non-vacuous — but a literal of that shape in the tree is
exactly what the mirror's credential gate (`infra/scripts/mirror-scan.sh`, class
`secret-assignment`) blocks a publish for, and it cannot tell a fixture from a
key. Do not "restore" the literal.
Knobs:

| knob | effect |
|------|--------|
| *(default)* | assert the committed `global.env` whenever it differs from the working tree; one note names the substitution |
| `SECRET_DEFAULTS_SOURCE=worktree` | assert the working tree as-is — a dev checking an uncommitted edit. On a slot this is the old `FAIL (21 of 42)` |
| `SECRET_DEFAULTS_SOURCE=committed` | assert the committed copy unconditionally (exit 2 outside a git work tree) |
| `--root <tree>` | assert a tree other than the one the script lives in, so a slot can be guarded from outside its own `/opt/data-lab`, writing nothing into it |

The `git archive HEAD | tar -x` form still works: outside a git work tree there is
nothing to compare against, the working tree is asserted, and in an archive that
*is* the committed file.

Nothing in the suite writes to the tree it asserts (every part runs on copies in a
temp dir), and a mismatch in any of the five secret values is reported as
`len=<n> sha256=<16 hex>`, never as the value — on a slot those bytes are the
host's live keys, and the in-place run this suite used to force echoed a live
`SUPERSET_SECRET_KEY` into the log and from there into the card that quoted it.
Exit codes: `0` all assertions hold, `1` at least one does not, `2` bad
usage/environment (unknown argument or `SECRET_DEFAULTS_SOURCE`, `--root` that is
not a directory, `committed` with no committed `global.env` to read).

**What a refresh card's acceptance should say.** The constraint belongs in the
card, so the next refresh does not re-derive it (there is no card template — the
acceptance text is written per card):

> On the slot, `bash /opt/data-lab/e2e-testing/test-secret-defaults.sh` reports
> `PASS (88 assertions)` on both slots. On a slot it also prints the one
> "working-tree `global.env` differs from the committed one" note — expected,
> because the slot's `global.env` is site-local (preserved byte-for-byte by the
> refresh). Do **not** edit the slot's `global.env` to make the note go away: it
> carries the host's live rotated secrets and the running stack's
> `SUPERSET_SECRET_KEY`.

## The DOM gate — `dom-scan.js` (the final gate)

`full-cycle.sh` ends with the note that browser DOM verification of every
dashboard is the FINAL gate and is performed by the agent. That job is now a
script in this directory instead of an ad-hoc console snippet per worker.

**Why it exists:** an API 200 is not proof that a chart renders. Seeded charts
answer 200 while the browser shows `Columns missing in dataset` / `There is no
chart definition associated with this component…`; the parent gate found 39
broken tiles that every API and DB check reported green. The gate renders each
dashboard in a real headless Chromium over CDP and reads the DOM the user sees
(`.dashboard-component` text) — **not** a screenshot: ECharts canvases render
blank headless, while the error text is right there in the component.

It runs on the workstation, not on the slot (neither dev nor test has node or
Chromium); it drives the slot's Superset over HTTP.

```bash
bash e2e-testing/dom-scan.sh <test-slot>                 # every published dashboard
bash e2e-testing/dom-scan.sh <test-slot> data-quality-ops
bash e2e-testing/dom-scan.sh <test-slot> data-quality-ops,store_hr_labor,4
node e2e-testing/dom-scan.js <test-slot> --json /tmp/dom.json   # + machine-readable report
```

**Address dashboards by slug.** Ids drift between instances and reseeds
(`data-quality-ops` is dash 12 on test, dash 6 on dev), so the slug is the only
stable handle for a gate. With no dashboard argument the harness discovers every
published dashboard through the API and scans each by slug; a numeric id is
accepted and resolved through the API first. A dashboard whose slug is NULL
(dash 3 "Grocery Overview" on test) falls back to its id.

Exit codes:

| Code | Meaning |
|------|---------|
| 0 | every requested dashboard rendered with no error tile |
| 1 | error tiles found, or a dashboard that carries charts rendered none |
| 2 | **wrong page / unresolved target** — the false-pass guard |
| 3 | harness failure (host unreachable, no Chromium, CDP error, bad usage) |

Exit 2 or 3 is **not** a pass: nothing was certified. False-pass guards, each one
a failure mode seen on this stack:

- an absent/expired session lands on `/login/`, which has no `.dashboard-component`
  at all and therefore scans "clean" → failed loudly as exit 2;
- the SPA can settle on a *different* dashboard than the requested one, which also
  reports a clean count → the rendered `location.pathname` **and** `document.title`
  must both match the API-resolved target, or the scan retries and then exits 2;
- a dashboard the API says carries charts but whose page renders 0 components is
  the silent-skip symptom (9 charts skipped, exit 0) → reported as exit 1, not as
  a clean empty page;
- the error regex is the entire detection surface — a keyword missing from it is a
  false negative, not a pass. Current set: `Unexpected error`,
  `Columns missing in datas[oe]t`, `Columns missing in datasource`,
  `Datetime column not provided`, `Something went wrong`, `rolling window`,
  `chart definition`, `deleted`, `could it have been`, `Error:`. Add new frontend
  error strings here first (`test-dom-scan-guard.sh` asserts them, and asserts the
  regex does not fire on clean tile text).

The gate scans **every** published dashboard and never skips one: a dashboard the
product no longer stands behind has to be removed from the seeded source (and the
uuids retired recorded in `superset/dashboards/retired_dashboards.txt`), not hidden
from the gate — a quiet skip is exactly the false pass this script exists to
prevent.

Requirements: node >= 22 (global `WebSocket`) and a Chromium binary on the box
that runs it. Env knobs: `SUPERSET_PORT` (8088), `SUPERSET_USER` (defaults to the
stack's `admin`) and `SUPERSET_PASSWORD` — **required, with no default**: it is the
value `global.env` carries as `SUPERSET_ADMIN_PASSWORD`, and an absent one exits 3
naming the variable rather than trying the published pair (which 401s on every slot
that ran `generate-secrets.sh`, t_f1603425; `test-superset-login-credential.sh`
guards the shape). The session cookie is injected
with `Network.setCookie`, no credential is ever typed into a page,
`CHROMIUM_BIN`, `CDP_PORT` (auto: a free port is chosen, so parallel scans cannot
collide), `DOM_SCAN_OUT`, `DOM_SCAN_HOST`, `LOG_DIR`.

bash test-dom-scan-guard.sh <test-slot>   # proves the false-pass guard: an
                                          # unresolvable target and a wrong
                                          # dashboard id both exit 2

### `full-cycle.sh` exit codes

| Code | Meaning |
|------|---------|
| 0 | every gate passed on an untouched run |
| 1 | a gate failed (see the phase output / log) |
| 2 | bad usage |
| 3 | **REFUSED — no data verdict produced** |

Exit 3 means no data verdict was produced, because the platform was in no state
to be judged:

- a tracked pipeline DAG run (`grocery_complete_pipeline`, `grocery_dbt`,
  `grocery_ingest_api`) was still running/queued, or a Superset re-seed was still
  running;
- the Airflow metadata db was unreadable, so the run state was unknown;
- **the raw layer was empty and the last load did not succeed** — the recovery
  window. `drop schema raw_* cascade` (airflow/README.md, "Source Addressing")
  plus the rebuild that follows leaves the platform legitimately empty with *no
  run in flight*: the raw layer is gone and the marts are half-built until the
  rebuild finishes. An empty layer behind a *successful* load is a real data
  finding and still FAILs.

Marts legitimately do not exist until `transform` completes, so `--verify`
refuses rather than reporting the pipeline's own progress as a data failure
("only 0 populated marts", "N charts missing query_context"). Wait for the runs
to finish (or for the rebuild to succeed) and re-run `--verify`.

## Phase 6 drains the scheduler's catch-up run (t_67bb60ef)

Unpausing `grocery_complete_pipeline` on a freshly reseeded metadata db makes the
scheduler create its **catch-up run** for the most recent `0 */6 * * *` slot (the
slot is already in the past), and the DAG is `max_active_runs=1` — so the cycle's
own run queues behind it. That wait is not harmless: the catch-up run does the
same ingest+dbt work, and `grocery_dbt` carries `retries=1 / retry_delay=2m`, so
one of its failed dbt tasks **comes back** while the cycle's own run is in its
transform. Two `grocery_dbt` runs in flight drop/recreate staging relations under
each other: on 2026-09-21 20:58:13 UTC a cycle's `transform` died on
`relation "staging.stg_pos_transaction_items" does not exist`, 32 s after that
same cycle's staging task had created it — a verdict about the scheduler, not
about the code under test.

So phase 6 waits for the slot to come to rest **before** triggering its own run:

```
  DRAIN: no tracked run in flight (0s) — confirming a clear slot for 90s
  DRAIN: waiting on grocery_complete_pipeline scheduled__2026-09-21T18:00:00+00:00 running (95s)
  DRAIN: waiting on grocery_dbt manual__2026-09-21T21:22:29.507838+00:00 running (110s)
  DRAIN: slot clear after 425s — drained run_id(s): scheduled__2026-09-21T18:00:00+00:00 manual__2026-09-21T21:22:29.507838+00:00
  DRAIN: how the drained run(s) ended:
         grocery_complete_pipeline scheduled__2026-09-21T18:00:00+00:00 failed end=…
         grocery_dbt manual__2026-09-21T21:22:29.507838+00:00 failed end=…
```

- **Observable by design.** Every run it waited on is printed with the state it
  was seen in, and the summary names the `run_id`s and the state each of them
  *ended* in — a drained slot and a clean slot read differently (`… nothing was
  in flight (clean slot, no run drained)`), and a drained run is shown to have
  settled (`success`/`failed`), not to have vanished.
- **The clear verdict has to survive `DRAIN_SETTLE_S` (default 90s).** The
  scheduler creates the catch-up run seconds after the unpause, so a single empty
  reading would race exactly the run the drain exists to avoid.
- **Never at rest = FAIL**, not a queued cycle: after `DRAIN_MAX_MIN` (default 20,
  the catch-up run takes ~7 min) the phase fails with the runs it was still
  waiting on. An unreadable metadata db is not an empty slot either — the drain
  refuses (same contract as the at-rest guard).
- **While the cycle's run is in flight**, `wait_dag_run` keeps watching for a run
  the cycle did *not* start — a scheduler-created run (a schedule boundary
  crossing, or a catch-up run that reappeared despite the drain) or a hand
  trigger, printed as `RACE: <dag_id> <run_id> <state> (<run_type>) is in flight
  while …`, and summarised as a `WARN` at the end of phase 6. A boundary crossing
  is a scheduler event, not a data-lab defect, so it warns rather than failing —
  but the run_ids are in the log, so a later dbt failure is not left unexplained.
  The cycle's **own** children (the `grocery_ingest_api` / `grocery_dbt` runs its
  pipeline run starts) are excluded by `dag_run.run_type`: a run a pipeline task
  started is `operator_triggered`, a timetable or REST-triggered one is not. That
  filter is load-bearing — the first live run of this drain matched on `dag_run`
  rows alone and reported its own `grocery_dbt` child as a competing run
  (`22:41:14`), i.e. a `WARN` on every healthy cycle.
- Knobs: `DRAIN_POLL_S` (15), `DRAIN_SETTLE_S` (90 — must exceed unpause →
  catch-up-created latency), `DRAIN_MAX_MIN` (20).

`bash test-full-cycle-drain.sh` covers all of the above offline.

### Phase 9 — the arm (a cycle must leave the slot provisioned)

Phase 6 arms the six DAGs the pipeline needs. Phase 9 arms the rest of
`ARMED_DAGS` — `grocery_freshness`, `airflow_metadata_maintenance`,
`exec_report_s3_export` and `support_complete_pipeline` (the four with their own
schedules) plus `support_ingest_api` and `support_dbt` (the support stack,
`schedule=None`, so arm-only) — and reads the whole set back from Airflow's `dag`
table:

```
=== Phase 9: ARM (a cycle must leave the slot provisioned) ===
PASS  armed DAG set (12/12 unpaused — the reading deploy.sh --inspect makes)
  arm run: exec_report_s3_export scheduled__… success
  arm run: support_complete_pipeline scheduled__… success
PASS  arm catch-up run(s) green
```

Why it exists: `install.sh` leaves every DAG paused and a wiped metadata db
recreates them paused, so a cycle that armed six of nine left the slot with
`provisioned=no` on `deploy.sh <vmid> --inspect` (t_dee9a636, measured on
test/107: six `cli_dag_unpause` rows at 23:29, the other three still
`is_paused=t`). infra's list grew to eleven in t_49217083 — the support pair is
armed because the `provisioned` claim is about the deploy's health, not about
running the support pipeline — so a harness that arms nine hands back
`provisioned=no` on a slot that just passed a cycle, the same class one size
later. It grew to twelve in t_ba19a646: `support_complete_pipeline`, the support
umbrella (t_f0d87e47), is the pair's only schedule (daily 04:00 UTC) and is armed
like the other scheduled DAGs — which is what makes a provisioned slot refresh
`mart_support_*` by itself.

Why it is phase 9 and not part of the phase-6 unpause block: the four scheduled
ones have their catch-up run due immediately, so at the top of a wiped cycle that
run lands before the marts exist and before Superset is seeded
(`exec_report_s3_export` resolves the exec dashboard through Superset), i.e. the
red-run-at-birth class t_010b12d5 fixed for `grocery_retention`. Phase 9 waits
for those runs and asserts their outcome; absence is a `NOTE` (whether the
scheduler mints one is Airflow's business), and the arm is unaffected. The
support umbrella is self-sufficient at birth — its first task is the support
source readiness gate (`verisim_support_readiness.py`), and `support_dbt` reads
only the raw relations the ingest before it just created — so its catch-up run is
the cycle's proof that the support chain runs by itself.

The support pair is armed but NOT waited on: both are `schedule=None`, so
unpausing one mints no run at all — measured on dev/106, 2026-12-07: `support_dbt`
had 1 and `support_ingest_api` 5 `dag_run` rows, every one `manual`, while
`grocery_freshness` had 82 `scheduled`. `ARM_NO_SCHEDULE_DAGS` is that exception,
and `test-armed-dags.sh` derives it from the DAG sources (`schedule=None`) in both
directions rather than trusting the list: with the pair left in the wait set the
phase 9 loop cannot break until the grace window expires and then reports two
names as absent — measured, 31 polls against a 30 s window. The umbrella is the
converse case: it IS scheduled and sits in the wait set (a name parked there
while carrying `schedule=None` turns the same guard red).

The arm is gated on a successful pipeline run: a cycle that never built its data
layer leaves the slot unprovisioned on purpose (that is what `--inspect` should
say), rather than arming consumers over an empty EDW. Knobs: `ARM_POLL_S` (10),
`ARM_GRACE_S` (60 — must exceed unpause → catch-up-created latency) and
`ARM_MAX_MIN` (30 — raised from 10 when the support umbrella joined the wait set:
it runs a whole ingest + dbt chain, measured on prod/109 2026-12-19 as 7.0 min +
0.8 min, and a fresh slot's first run also has to wait out the source gate).

Phase 9b (`phase_support_dashboard`, t_e6470d88) runs right after the arm: the
support umbrella's catch-up run ends in its `seed_support_dashboard` task, which
creates the Contact Center Operations dashboard after `support_dbt` has built the
marts — the seed that `superset-setup` cannot do at stack start on a fresh slot.
9b copies `superset/verify_dashboard_charts.py` into the `superset` container and
runs it with `--slug support-operations --pw-stdin` (the slot's credential, piped
from `global.env`), requiring `OK every chart on 1 dashboard(s) returns data (15
chart(s))`. It runs only on the cycle path (the arm path), never in `--verify`.

The list itself is a cross-repo contract: `e2e-testing/test-armed-dags.sh`
asserts `ARMED_DAGS` against the recorded contract and against
`infra/scripts/app-layer.sh` when infra is on the host, asserts that the
phase-6 six plus `ARM_ONLY_DAGS` cover it exactly, and asserts the
`ARM_NO_SCHEDULE_DAGS` split against the DAG files. A DAG added to infra's list
turns that guard red until the harness arms it too.

## Phase 8 checks the raw landzone contract (t_0d0162a3)

Phase 8 begins, once the at-rest guard has agreed a verdict is possible, with
`raw_contract_gate` — **8a-0**. It runs

```
python3 $DATALAB/ci/check_raw_columns_fresh.py \
  --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery' --require
```

and compares the committed `ci/raw_columns.py` snapshot with the landzone **this
slot's own ingest built** (`information_schema` in the `grocery` database,
scoped to the nine schemas `models/sources.yml` declares). Drift in either
direction is a phase FAIL: a column the EDW has and the snapshot lacks means a
staging model cannot build; a column the snapshot has and the EDW lacks means the
fixture would invent one and hide a source regression.

**Why it is here and not in CI.** The static job of
`.github/workflows/data-lab-ci.yml` carried it with
`PGURL: host=localhost port=5432` — the runner itself, with nothing listening —
so the guard reported `note: EDW unreachable (OperationalError: connection
refused)` and `--require` turned that into exit 1. The step could never pass, and
it was invisible only because the job died one step earlier at shellcheck
(run 46683889389). A GitHub-hosted runner cannot reach a slot's EDW, and seeding
a postgres service from the snapshot would compare it with the fixture generated
from it — the self-consistency t_a9e86db0 exists to remove. So the comparison
runs where a live landzone is, on every cycle (full, `--no-wipe` and `--verify`
all reach phase 8).

`--require` is deliberate: without it an unreachable EDW is exit 0, and a skip on
a cycle is the silence the gate removes. The transport is `--psql-cmd` because
the guest host has no psycopg2, no PyYAML and no pip, and the harness holds no
role password. `e2e-testing/test-raw-contract-gate.sh` pins the wiring offline
(extracted function + stub guard); `ci/tests/test_check_raw_columns_fresh.py`
pins both transports and the drift directions.

## Which slot to run this on — the lease, and who may provision

`full-cycle.sh --verify` produces a verdict, so it belongs on a slot whose role says
`e2e: true` — the **canary** `test/107` for a verdict on a slot that is already built,
and a per-job **`pr` sandbox** (`pr-1`/140, `pr-2`/141, `ephemeral: true`,
`backup: none`) for anything mutable: a dbt change, a full wipe cycle, scheduled-DAG
behaviour, a source-contract experiment. There is no permanent dev slot (106 was retired
2026-12-13). The normative runbook is `infra/slots.md` → *The per-job sandbox*.

**The lease is the single-writer control** (`~/deploy/infra/scripts/slot-lease.sh`), one
namespace for every profile: `take`, `renew`, `release`, `status`, `check <slot>
--require-hold`. An expired lease is free; taking it says whose stale claim it replaced.

**Who may provision, and who may destroy** (Chris's decision 2026-12-28,
`idea-datadev-sandbox-lease`, option 1):

- **data-dev takes the lease and provisions a `pr` sandbox itself** — lease-guarded.
  `slot-lease.sh take 140` (default TTL 30 h from `roles.pr.ttl_hours`, sized for two
  05:00 ticks 24 h apart plus the run after the second; `--hours N` up to the 72 h cap),
  then `provision.sh 140` and `deploy.sh 140` (or `deploy.sh 140 --prove`).
  `provision.sh` refuses ANY provisioning of a leasable slot — fresh clone as much as
  `--force` — unless the caller holds the lease. No per-card handoff.
- **Destroy stays a Chris-approved step.** Capture the result first (`run_id` from
  `/var/lib/data-lab/deploy-state.json` plus this card's own Verify output — a sandbox
  has no backup), then ask Chris / infra-dev on the card. The approval is on the card;
  `destroy-slot.sh` gates on gate 2 — the caller must BE the lease holder (`check
  --require-hold`, exit 4 otherwise) — and it releases the lease LAST, so the lease is
  never free at destroy time. The recipe that actually runs: the approver runs it under
  the holder's identity
  (`SLOT_HOLDER=<holder-of-record> bash ~/deploy/infra/scripts/destroy-slot.sh <vmid>
  --reason "…"`, the gate-2 refusal names the holder), or the holder of record runs it
  citing the recorded approval. A data-dev card does not run the destroy verb without
  that approval.
- **Tie-ins.** `t_6809e77d` is the card that makes `full-cycle.sh` itself require the
  lease (today the harness refuses only a role with `e2e: false`; until it lands, take
  the lease before the cycle and quote the holder in the run header). The sandbox decay
  guard (`scripts/sandbox-guard.py`) already reads the shared lease namespace plus the
  pre-fix per-profile directories (`t_8d57f567`), so a lease held by data-dev reads as
  held to every profile.

- On the test slot it judges a revision that is already committed — confirm the
  checkout is at the revision you mean (`git -C /opt/data-lab log -1`), or the
  green verdict is for code nobody is shipping.
- A run on dev while an agent is editing, or while a loader is rebuilding the raw
  layer, is what produced the "raw empty-ish (0)" / "only 0 of 0 populated marts"
  verdict on 2026-09-21: a correct FAIL about a platform mid-rebuild, read as a
  data problem (t_657cebc3).
- The at-rest guard refuses for tracked DAG runs, and — since t_77ac6468 — for the
  recovery window too: an empty raw layer whose last load did not end in
  `success` is judged as "mid-rebuild", not as a data failure, so `drop schema
  raw_* cascade` in the gap between the drop and the rebuild no longer produces a
  verdict. (The guard reads the last ended `grocery_ingest_api` /
  `grocery_complete_pipeline` run from `dag_run`; a platform that is empty behind
  a *successful* load still FAILs — that is a data problem.)

## The RustFS swap gate — `test-rustfs-battery.sh` (t_ed910a6f)

MinIO's community edition is over (`minio/minio` archived 2026-04-25, no security
release since `RELEASE.2025-09-07`, and the two pinned images existed in no public
registry — hence `MINIO_REGISTRY`). The replacement is RustFS, and this gate was its
admission test: the stack did not move until the battery was green against the pinned
digest. **It moved on 2026-12-09 (t_2c9dfdd8)** — `objectstore/compose.yaml` runs that
exact digest, and the battery stays as the re-run gate whenever the pin is bumped.

```bash
bash e2e-testing/test-rustfs-battery.sh; echo "exit=$?"     # 0
bash e2e-testing/test-rustfs-battery.sh --fault wrong-secret; echo "exit=$?"  # 1
```

It is **not** a phase of `full-cycle.sh`, deliberately: a cycle runs on a slot
whose job is the platform's data, while this gate wants a disposable container, a
pull from Docker Hub and boto3 on the host. It is a pre-swap admission test and
the pin-bump gate — **accepted manual, no automated caller** (register DEF-05,
`t_37ce8964`): owner data-dev, run on the new bytes BEFORE every `objectstore/`
pin bump with both `--fault` controls exiting 1; unblock condition for automation
is a scheduled/CI host with a docker daemon and boto3. There is no per-cycle
caller for the deep battery; the per-cycle SURFACE check is phase 8c's live
`objectstore :9000/health` probe (register DEF-06 fixed, `t_15900a17` — see
"Phase 8c — the supported web surfaces and the Marmot catalog gate"), which
proves the service is up, not the 15 protocol checks. It stays a standalone
command any slot (or workstation) can run:
it writes nothing outside a temp dir and one container, and `--keep` leaves both
for diagnosis. The measured numbers, the `..`/`//`/control-character refusal, and
the SeaweedFS/VersityGW comparison live in `docs/rustfs.md`.

Requirements: `docker` (the daemon, not just the CLI), `curl`, and a `python3`
whose `boto3` imports — pass `--python` or `BATTERY_PYTHON` otherwise. Missing
boto3 is exit 2, never a skip.

## The dbt view swap — `test-staging-view-swap.sh` (t_b48af51f)

Phase 4/5 can fail on a defect that is entirely inside one dbt run, so it is worth
being able to reproduce without a cycle:

```bash
bash e2e-testing/test-staging-view-swap.sh
```

dbt-postgres rebuilds a view as `rename to x__dbt_backup` → `create view x` →
`drop view x__dbt_backup cascade`. A view that reads `x` follows the rename onto
the backup, so the CASCADE deletes it: rebuilding `stg_pos_products` after
`stg_pos_transaction_items` — which is what `grocery_dbt`'s old per-model parallel
staging tasks could do at any time, ~50/50 per cycle — leaves the dependent
MISSING with nothing left to rebuild it. `transform` then fails with
`relation "staging.stg_pos_transaction_items" does not exist`, on retries too (the
`grocery_dbt` retries=1 cannot recover a task that no longer has a builder).

The suite reproduces exactly that against a **scratch schema** in the local EDW
(`PROBE_SCHEMA`, unique per run, dropped at the end; the deployed `staging` schema
is never written to): separate invocations rebuild the dependency and the
dependent is gone, then one `dbt run --select staging` and a second one on the
swap path with every staging relation still resolving and dbt's own
`run_results.json` showing the dependency completed first. 20 assertions; run it
on either slot (`--project-src` points it at a candidate tree, `--keep` leaves the
schema behind). It needs a loaded raw layer, and it runs in `full-cycle.sh`
phase 8d.

## The freshness-history guard — `test-freshness-history-guard.sh` (t_c033bbf2)

```bash
bash e2e-testing/test-freshness-history-guard.sh
```

The pristine tree is staged by the suite itself — a FRESH copy of the deployed
`/opt/airflow/dags` inside the container, on every run (`DEPLOYED_DAGS` and
`BASE` override the two paths; a stale copy would patch code the slot no longer
runs, and its anchors would stop matching). It runs in `full-cycle.sh` phase 8d.

The **negative control** for `dags/tests/test_freshness_history.py`. The property
guard itself needs no database; what needs proving is that the guard can go red,
so this mutates a scratch copy of the tree — four ways, each the failure mode the
guard exists to catch:

| mutant | what it breaks | case that must fire |
|---|---|---|
| 1 | recorder left on the default `all_success` trigger rule | `2a` |
| 2 | recorder chained into the pipeline instead of left a leaf | `3a` |
| 3 | loader enumerates dbt's report instead of the manifest | `4b` |
| 4 | history keyed on dbt's `unique_id` | `4d` |
| 5 | exit code keyed on rows INSERTED instead of BUILT | `4e` |

Each mutant is **verified to have landed before the guard runs** (`assert_gone` /
`assert_present`), and a mutation that did not apply is reported as a broken
control rather than as a caught mutant. That check is not ceremony — the first
version of this script fed its patches to the container on stdin, and plain
`docker exec` does not forward stdin, so all four mutations were silent no-ops
while the script cheerfully reported "ALL MUTANTS CAUGHT" against a suite that
had stayed green throughout. Status as of 2026-10-04 on CT107: baseline 23/23,
and all five mutants drive their expected case red.

## The slot-only control battery — `full-cycle.sh` phase **8d** (t_bfa91143)

Nine suites are green on a slot and cannot run on a hosted runner: the seven
`test-*.sh` control suites plus the two CSP Python checks (`test-csp-proxy.py`,
`test-airflow-csp.py`, added by `t_37ce8964`). They burst HTTP at a live
Superset, `docker cp` into the deployed worker, run dbt against the real
landzone, build a throwaway cluster, or need the slot's
`_conf/superset/pip-extra`, the CSP sidecars, or the live `airflow-apiserver`. The
CI static job wires the offline half of the suite (t_f8f7056d); **8d is the
slot-side half**, and until it existed none of them had any automated caller —
this README named them, `full-cycle.sh` named them in prose, and nothing invoked
them.

```
  --- slot-only control battery: nine suites, every one a GATE ---
```

| suite | verdict line 8d quotes | why the slot |
|---|---|---|
| `test-column-profile.sh` | `COLUMN PROFILE TESTS: PASS (N assertions)` | throwaway cluster — host postgres binaries OR a `postgres:18` container (a slot host has only the latter) |
| `test-mart-probe.sh` | `MART PROBE TESTS: PASS (N assertions)` | extracts `marts_populated()` from the shipped cycle and runs it against the REAL `mart` schema |
| `test-freshness-history-guard.sh` | `NEGATIVE CONTROL: N passed, 0 failed` | mutates a copy of the DEPLOYED dags tree inside `airflow-worker` |
| `test-staging-view-swap.sh` | `STAGING VIEW SWAP: PASS (N assertions)` | real dbt, real Postgres, scratch schema, `raw_*` loaded |
| `test-loyalty-cohort-fanout.sh` | `LOYALTY FAN-OUT: PASS (N assertions)` | real dbt; the guard must fire on the pinned pre-fix model and pass on the fix |
| `test-superset-csrf.sh` | `  PASS: the committed config enforces CSRF …` | the slot's `_conf/superset/pip-extra` + its own Superset image |
| `test-rate-limits.sh` | `RESULT: PASS (5/5 checks)` | bursts real HTTP at the live Superset |
| `test-csp-proxy.py` | `ALL CHECKS PASSED` | on the slot: each public port (`:80`, `:8978`, `:8082`) carries the sidecar's CSP, its loopback upstream does not, body byte-identical, gzip-labelled, a real subresource survives |
| `test-airflow-csp.py` | `ALL CHECKS PASSED` | `airflow_csp_control()` copies this tree's `airflow/plugins/csp_middleware.py` into `airflow-apiserver` and pipes the suite in; it drives Airflow's own plugin manager and builds the real FastAPI app |

**Every one is a GATE.** None is report-only: the report-only caller in this
harness is 8b-iii's field-level column profile — its *findings* are open and
must not fail a cycle — while `test-column-profile.sh` proves the profiler's
*rule set* still fires, which has to go red when it breaks or 8b-iii's
"`column-profile: N relations / N findings`" line is a green line that verified
nothing.

**What makes a suite's result usable** (`control_run()`): the exit code **and**
the suite's own verdict line, echoed into the cycle log. Exit **2** (refused) and
exit **3** (cannot run here) both FAIL the phase — on a slot the prerequisite
exists, so "I did not run here" means the gate did not run, and a gate that did
not run is not a pass. There is no `|| true` in the phase.

`CONTROL_BATTERY=0` disables the battery and prints a loud NOTE saying the nine
did not run (that is not a pass). It exists for ONE caller: the offline
control-flow test `test-full-cycle-guard.sh`, which drives `full-cycle.sh
--verify` under a stubbed docker and must not reach for a live slot.

Cost, measured on CT106 2026-12-07 (warm images, live stack): **1 m 59 s for the seven
`test-*.sh` suites** — `column-profile` ~10 s, `freshness-history-guard` ~14 s,
`staging-view-swap` ~40 s, `loyalty-cohort-fanout` ~44 s, `superset-csrf` ~7 s,
`mart-probe` ~1 s, `rate-limits` ~2 s. The two CSP checks added by `t_37ce8964`
cost **9.2 s on test/107 2026-12-29** (warm `airflow-apiserver`): `test-csp-proxy.py`
0.37 s, `test-airflow-csp.py` 8.8 s, both `ALL CHECKS PASSED`.

To run only the battery on a slot (no wipe, no pipeline), drive the shipped
block verbatim:

```bash
DATALAB=/opt/data-lab bash e2e-testing/lib/drive_phase8d.sh
```

## Phase 8c — the supported web surfaces and the Marmot catalog gate (t_15900a17, DEF-06)

The endpoint sweep used to probe five of the ten supported web surfaces, so
homepage, cloudbeaver, dockhand, objectstore and marmot could all be down while
every phase stayed green — and Marmot had no live test at all. Phase 8c is now
`endpoint_sweep()` plus `marmot_catalog_gate()`, both GATES: a failed entry
prints `FAIL  …` and appends to `FAILED`, so the run ends `OVERALL: FAIL` (exit 1).

`endpoint_sweep()` reads `ENDPOINT_TARGETS` (one `<port>/<path>|<name>|<accept>`
line per published surface) and prints one `PASS  <name> (<code>)` (or `FAIL`)
line each:

| surface | target | accept |
|---|---|---|
| airflow | `:8080/health` | 2xx/3xx/404 (unchanged) |
| superset | `:8088/` | 2xx/3xx/404 (unchanged) |
| dbt-docs | `:8082/` | 2xx/3xx/404 (unchanged) |
| verisim-api | `:8010/health` | 2xx/3xx/404 (unchanged) |
| verisim-ui | `:8501/` | 2xx/3xx/404 (unchanged) |
| homepage | `:80/` (csp-homepage) | 2xx/3xx only — strict |
| cloudbeaver | `:8978/` (csp-cloudbeaver) | 2xx/3xx only — strict |
| dockhand | `:3000/` (loopback publish) | 2xx/3xx only — strict |
| objectstore | `:9000/health` (RustFS) | 2xx/3xx only — strict |
| marmot | `:8980/health` | 2xx/3xx only — strict |

A clean sweep prints the aggregate verdict
`PASS  supported web surfaces (10/10 endpoints answered)`. `404` stays tolerated
on the original five (their shipped semantics); a 404 on a new strict entry is a
wrong/broken path and FAILs.

`marmot_catalog_gate()` proves the work `start.sh` → `marmot/bootstrap.py` does,
not merely that the port is open:

1. `GET /health` → 200 with `"status":"healthy"`;
2. `POST /api/v1/users/login` as `admin` with `MARMOT_ADMIN_PASSWORD` from the
   slot's `global.env` → 200, `requires_password_change` false, a token (proof
   the shipped default admin password was exchanged);
3. `GET /api/v1/plugins` → 200, `loading` false and `{postgresql, dbt, airflow}`
   all loaded (bootstrap waits on this);
4. `GET /api/v1/ingestion/schedules` → 200 with `edw-postgres` and
   `airflow-dags`, plus `dbt-grocery` when
   `airflow/dbt/grocery/target/manifest.json` exists on the host (bootstrap.py
   skips that one until the first dbt run).

Its PASS line is `PASS  marmot catalog ready (health, admin login, plugins
loaded, schedules: …)`. Every call is read-only; the credential never appears
on a command line (the login body is built in-process and fed on stdin).

Offline guard: `bash e2e-testing/test-full-cycle-guard.sh` drives the shipped
`ENDPOINT_TARGETS`, `endpoint_sweep()` and `marmot_catalog_gate()` (extracted,
never retyped) against a canned-HTTP `curl` stub: all ten healthy gives 11 PASS
lines and rc 0; a throwaway copy with the objectstore port moved to `:9009`
gives `FAIL  objectstore (000)` and rc 1 (a wrong port is red); a 404 is red on
a strict entry and green on a tolerant one; and each catalog failure —
unhealthy `:8980`, login denied, password still default, plugins loading or
missing, a schedule absent, a wrong port from `.env`, no credential — is red.

## Test Phases

1. Pre-flight Checks — services healthy, APIs responsive
2. Generator Validation — source schemas exist, API returns data
3. Ingestion Validation — Airflow ingest DAG completes, 27 raw tables populated
4. dbt Staging — staging models run and pass tests
5. dbt Marts — mart models run and pass tests
6. Cross-Layer Consistency — row counts propagate, revenue matches
7. Superset Validation — dashboards have data
8. Report — per-phase PASS/FAIL summary

## Output

Each phase prints PASS/FAIL. Final line is OVERALL: PASS or FAIL.
Detailed logs written to LOG_DIR (default: /tmp/e2e-test-logs/).
```
