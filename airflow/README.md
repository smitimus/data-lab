# Airflow

## Access
| Item     | Value                              |
|----------|------------------------------------|
| URL      | http://YOUR_SERVER_IP:8080         |
| Username | admin                              |
| Password | admin                              |
| Port     | 8080                               |

## What It Does
Orchestrates the data pipeline in two phases: (1) `grocery_ingest_api` — paginated HTTP ingestion from the Verisim API into EDW raw_* schemas, (2) `grocery_dbt` — dbt staging → marts → tests.

Built from a custom Dockerfile (`airflow/Dockerfile`) on top of `apache/airflow:3.1.3` with dbt-core, dbt-postgres, and the Docker CLI added.

## Key Config Files
- `airflow/dags/grocery_ingest_api.py` — API ingestion DAG (HTTP → raw_* schemas)
- `airflow/dags/grocery_dbt.py` — dbt transformation DAG (raw → staging → marts → tests)
- `airflow/dags/pipeline_dag.py` — **every DAG is built here** (`build_dag`), so alerting/retry/serialisation rules cannot be forgotten per-DAG
- `airflow/dags/pipeline_alerts.py` — the `on_failure_callback` that POSTs a failed DAG run to a webhook
- `airflow/dbt/grocery/` — dbt project (41 staging models, 53 mart models, 63 custom tests)
- `airflow/dbt/profiles.yml` — dbt connection profiles (grocery + gasstation)

## Failure alerting (t_e5a0c41f)

**Nothing in this stack emails anybody.** There is no SMTP configuration, and
there never was — yet `grocery_freshness` carried `email_on_failure: True`
while the other DAGs set it `False`, so a stale source or a dead pipeline was
invisible until a human opened the UI. The 6-hourly cadence below makes that
a real risk: nothing but this stack watches this stack.

A failed DAG run now POSTs a webhook:

```
Airflow scheduler  ──►  airflow-dag-processor  ──►  DATA_LAB_ALERT_WEBHOOK_URL
        (marks the run failed)   (executes on_failure_callback)
```

### Configure a receiver

The URL is a **credential** — an ntfy topic is only private because its URL is
secret, and a Slack incoming-webhook URL is a bearer token. `global.env` ships
the variable **empty** and each host fills it in. Never commit a real one (it is
published to the GitHub mirror). Run these on the slot (CT107) that hosts the stack:

```bash
# 1. set it on the slot (CT107) only
sed -i "s|^DATA_LAB_ALERT_WEBHOOK_URL=.*|DATA_LAB_ALERT_WEBHOOK_URL=https://ntfy.sh/<your-topic>|" \
  /opt/data-lab/global.env

# 2. propagate to every service .env
cd /opt/data-lab && python3 global-env-sync.py

# 3. recreate the Airflow containers so they pick up the new env (on the slot).
#    (`stop.sh` takes no arguments — it stops every stack. For Airflow alone:
#    docker compose -f /opt/data-lab/airflow/compose.yaml up -d --force-recreate)
docker compose -f /opt/data-lab/airflow/compose.yaml up -d --force-recreate
```

Accepted formats, chosen by host:
- **ntfy** (`https://ntfy.sh/<topic>`) — high-priority message titled
  "data-lab: DAG run failed".
- **anything taking `{"text": "..."}`** — Slack incoming webhooks, most generic sinks.

### Verify it works

```bash
# send a synthetic alert (exit 0 = the receiver accepted it)
docker exec airflow-dag-processor python /opt/airflow/dags/pipeline_alerts.py --test

# prove it end to end without waiting for a real failure
docker exec airflow-dag-processor airflow dags test grocery_freshness   # 2026-09-29
# ...or break something on purpose: stop the verisim container and let a run fail
```

The regression suite (every DAG alerts, the payload shapes, the unconfigured-is-loud
rule, and that the URL is never logged):

```bash
docker exec airflow-dag-processor python /opt/airflow/dags/tests/test_pipeline_alerts.py
```

### What a message contains

`dag_id`, `run_id`, logical date, Airflow's own failure `reason`, the failing
task and attempt when the callback context carries one, the slot it came from,
and a deep link to the run in the UI. Never the webhook URL — only its host.

### Reading the noise

- **A failed umbrella run sends two messages** (e.g. `grocery_complete_pipeline`
  and the `grocery_ingest_api` run it triggered, which is `schedule=None`).
  That is deliberate: suppressing the child would make a hand-triggered child
  run fail silently. Every message names its `dag_id`.
- **No `DATA_LAB_ALERT_WEBHOOK_URL` is a loud state, not a silent one**: each
  process logs one `ERROR` saying a run failed and went unreported.
- **`email_on_failure` stays `False`** in every DAG. The flag is inert without
  SMTP and reads like "someone was told"; `pipeline_dag.HOUSE_DEFAULTS` pins it
  off so the dead configuration cannot come back.

## Usage Notes
- **First run:** Airflow runs DB migrations on startup (1–2 min). Wait for the webserver to show "healthy" before triggering DAGs.
- **Trigger manually:** Airflow UI → DAGs → `grocery_complete_pipeline` → ▶ Trigger — the only DAG you should ever trigger by hand (it fires the ingest, reconciles raw's orphaned children, then the transform; see "The 6-hourly cadence" below)
- **dbt commands** must run inside the Airflow worker container:
  ```bash
  docker exec airflow-worker bash -c \
    "cd /opt/airflow/dbt/grocery && dbt run --profiles-dir /opt/airflow/dbt --no-use-colors"
  ```
- **DAG logs:** Airflow UI → DAGs → `grocery_complete_pipeline` → click a run → click a task
- **No container in this stack mounts the docker socket.** As of 261001 airflow does
  not either — the `docker exec` examples above are run **from the host**, by a
  human or a script, not from inside a container. See `docs/accepted-docker-sockets.md`.

## Running the tests in `airflow/dags/tests` (t_bddc7add)

40 suites live in `dags/tests/`. They are plain-asserts scripts — no pytest
anywhere in this stack (`docker exec airflow-worker python -m pip list | grep -i
pytest` is empty, and the host checkout has none either) — and they now have ONE
entrypoint, which classifies each suite by what it needs:

```bash
python3 airflow/dags/tests/run_all.py                 # the static tier (CI blocks on it)
python3 airflow/dags/tests/run_all.py --list          # tier + reason for every suite
python3 airflow/dags/tests/run_all.py --hermetic      # prove the static tier needs nothing
python3 airflow/dags/tests/run_all.py --only test_support_ingest_contract.py

# the slot battery: everything that runs in the worker image, then the live half
docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --all
docker exec airflow-worker python /opt/airflow/dags/tests/run_all.py --tier live

# what e2e-testing/full-cycle.sh runs on a slot (phases 8a-vii and 8b-iv)
docker exec -e PYTHONPATH=/opt/airflow/dags -e REQUIRE_SOURCE_CONTRACT=1 airflow-worker \
  python /opt/airflow/dags/tests/run_all.py --tier static --tier worker \
  --skip test_manifest_vs_docs.py --skip test_semantic_serve_spec.py
docker exec -e PYTHONPATH=/opt/airflow/dags airflow-worker \
  python /opt/airflow/dags/tests/run_all.py --tier live
```

| tier | suites | needs | where it runs |
|---|---|---|---|
| `static` | 15 | stdlib + PyYAML only — no `airflow`, no `psycopg2`, no database, no network, no docker | **blocks CI** (the static job's "dags/tests battery (blocking)" step) and runs on any checkout; also runs in `full-cycle.sh` **phase 8a-vii** on a slot, where `REQUIRE_SOURCE_CONTRACT=1` makes the source-contract skip a failure. **Three of the 15 read the repo tree** (`AGENTS.md`/`docs/`, `superset/setup.py`, `airflow/README.md` + `docs/RETENTION.md`), which the worker does not mount: they are SKIPPED with the reason there, FAIL if a visible checkout has lost the file, and run from a complete checkout — see below; `test_dbt_test_coverage.py` (t_e4e8d1ef grocery, t_43ea9c1b support) reads only the mounted dbt tree (`grocery/` and `support/` `coverage/column_inventory.json` + YAML) and runs on a slot too |
| `worker` | 20 | the airflow image (`airflow`, `psycopg2`, the dbt tree, the `/opt/airflow/dags` layout) — still hermetic of any warehouse | `full-cycle.sh` **phase 8a-vii** in `airflow-worker` (the cycle's caller), and `--all` by hand; not GitHub CI (a hosted runner has none of it) |
| `live` | 5 | a live EDW / source API / Airflow metadata DB; two write to a scratch schema | `full-cycle.sh` **phase 8b-iv** in `airflow-worker`, once the raw layer and the source are populated; `--tier live` by hand on a slot |

**Where the tiers run now, and the phase that is the caller (t_9f0a2072).** The
`worker` and `live` tiers are the **slot battery**, not a PR gate: a hosted runner
has no airflow image and no EDW, and a blocking step that cannot pass is not a gate
(t_0d0162a3). Both now have an automatic caller — `e2e-testing/full-cycle.sh` — and
the tier is reached by every mode (`--verify` included):

| phase | what it runs | where in the cycle | harness grep |
|---|---|---|---|
| **8a-vii** | `--tier static --tier worker` (15 + 20 suites; the 3 repo-tree ones skipped) | with the structural checks, before the data gates | `^(TOTAL:\|FAILED \|UNCLASSIFIED\|REGISTRY\|  (FAIL\|SKIP))` |
| **8b-iv** | `--tier live` (5 suites) | after 8b/8b-ii/8b-iii — it needs the raw layer and the source populated | the same |

* **The static tier runs there too, not only the worker one.** Two of the three
  suites phase 8a-vii used to run by hand are `static`, and they are the pair CI
  cannot assert: `test_source_window_contract.py`'s published-contract section
  SKIPS without a source DB. Dropping them because "the battery covers them" would
  take the only live-source assertion of the generator contract out of every gate,
  so the phase passes `REQUIRE_SOURCE_CONTRACT=1` and treats a missing contract
  table as a finding (the source delete refuses on it).
* **The three repo-tree suites are SKIPPED only where the tree is not mounted** —
  `test_manifest_vs_docs.py` (reads `AGENTS.md`/`docs/`),
  `test_semantic_serve_spec.py` (reads `superset/setup.py`) and
  `test_schedule_zone_claims.py` (reads `airflow/README.md` +
  `docs/RETENTION.md`) need files a checkout
  has and the worker image does not: `airflow-worker` mounts only
  `<repo>/airflow/dags` and `<repo>/airflow/dbt` and has no `.git` above it.
  Containerised the runner prints them as `SKIP` with the reason and counts them;
  `--only` on one is still a failure. From a complete checkout all three run — and a
  checkout that has lost a marker file (`superset/setup.py`, or `AGENTS.md`, whose
  presence is part of the suite's own repo-root test) is a **FAILURE** naming the
  missing file, not a skip: a partial checkout is a defect, and running the docs
  suite there would print `SKIP no doc claims checked` and exit 0. This is new in
  **t_4e9ae68c** and it replaces two lies: `--all` in the worker used to print one
  permanent `FAIL` (the seed spec fell back to `/opt/data-lab/superset/setup.py`,
  which the container does not have: 4 checks, every slot, forever) and one
  vacuous green (`test_manifest_vs_docs.py` printed `SKIP no doc claims checked`
  and exited 0).
  The phase still passes `--skip` for the two CI-stepped suites, so their two lines
  quote the CI command rather than the mount reason — an explicit `--skip` wins;
  `test_schedule_zone_claims.py` is skipped by the mount reason.
* **The phase fails on a non-zero exit AND on a missing `TOTAL:` line.** A run that
  produced no tally reported no verdict; `TOTAL` is quoted into the phase log so the
  harness reader sees the number without opening `verify_seed.out` (t_c35090b5).
* **The live tier is a gate, not a ritual.** It is not read-only — the retention
  suite creates and drops `retention_selftest`-family scratch schemas, the
  serialization suite takes (and releases) advisory locks on the real EDW, and the
  metadata case is a dry run that asserts the row count is unchanged. If it is ever
  taken back out of the cycle, say so here and in the phase comment: an unrun tier
  must not read as a passing one.

**What it prints from a checkout** (measured 2027-01-01, Python 3.14.9, with
neither `airflow` nor `psycopg2` installed — what CI's static job gets):

```
── static tier ──────────────────────────────────────────────────────
  PASS  test_dag_registry_guard.py             20 passed, 0 failed    0.9s
  PASS  test_dbt_build_concurrency.py          13 passed, 0 failed    0.1s
  PASS  test_dbt_test_coverage.py            2287 passed, 0 failed    0.7s
  PASS  test_exec_report_export.py             21 passed, 0 failed    0.2s
  PASS  test_manifest_vs_docs.py               22 passed, 0 failed    0.1s
  PASS  test_retention_registry.py             82 passed, 0 failed    0.6s
  PASS  test_schedule_zone_claims.py           23 passed, 0 failed    0.2s
  PASS  test_semantic_grain.py                 97 passed, 0 failed    0.1s
  PASS  test_semantic_product_key.py           31 passed, 0 failed    0.1s
  PASS  test_semantic_serve_spec.py            384 passed, 0 failed   0.3s
  PASS  test_source_window_contract.py         68 passed, 0 failed    0.1s
  PASS  test_support_ingest_contract.py        10 passed, 0 failed    0.1s
  PASS  test_support_ingest_transition.py                             0.4s
  PASS  test_support_keyset_pager.py                                  0.2s
  PASS  test_verisim_support_readiness.py      27 passed, 0 failed    0.1s


TOTAL: 15 passed, 0 failed, 0 skipped
checks: 3085 passed, 0 failed (from 13 suite(s) that print a tally)
```

`--hermetic` re-runs that tier with `airflow`, `psycopg2`, `requests` and `boto3`
made unimportable — the same **15 passed, 0 failed, 3085 checks**, which is what
makes "these are the CI suites" a measurement rather than a claim. A suite that
needed one of them reddens here and gets `worker` instead.

**What `--all` prints in `airflow-worker`** (40 suites in the registry: 15
`static` + 20 `worker` + 5 `live`). The three repo-tree `static` suites SKIP with
their reason in the worker, so a slot run covers the other 37. `--hermetic` in the
worker skips the same three, leaving **12 passed, 0 failed, 3 skipped**: the other
twelve static suites need nothing.

**What the cycle's two phases print** (measured on test/107 2026-12-29, tree
`23e93abe` — `run_all.py` byte-identical to
`git show fe50656:airflow/dags/tests/run_all.py`, sha256 `72293206…`):

```
  --- dags/tests battery: static + worker tiers (run_all.py) ---
    SKIP  test_manifest_vs_docs.py               python airflow/dags/tests/test_manifest_vs_docs.py --packages-only
    SKIP  test_semantic_serve_spec.py            python airflow/dags/tests/test_semantic_serve_spec.py
  TOTAL: 31 passed, 0 failed, 2 skipped
PASS  dags/tests battery green (static + worker: 31 passed, 0 failed, 2 skipped)

  --- dags/tests battery: live tier (run_all.py) ---
  TOTAL: 5 passed, 0 failed, 0 skipped
PASS  dags/tests live tier green (5 passed, 0 failed, 0 skipped)
```

The static + worker run printed `checks: 913 passed, 0 failed (from 27 suite(s)
that print a tally)` in `verify_seed.out`; the live tier printed `checks: 415
passed, 0 failed (from 5 suite(s) that print a tally)`. The worker tier alone is
**TOTAL: 20 passed, 0 failed, 0 skipped** (544 checks); the static half's 369
checks include `test_source_window_contract.py`'s 79 (the phase sets
`REQUIRE_SOURCE_CONTRACT=1`, so its published-contract section does not skip),
against 68 from a bare checkout; the live tier is **5 passed, 0 failed** (415
checks; `test_incremental_watermarks.py` alone is 214). `--all` on the same tree
was **33 passed, 1 failed** (`checks: 1603 passed, 35 failed`) when this runner
landed, and the red one was that suite: its "unshifted window start" expectations
predated the retention fetch floor (`1c77828`, t_dcc91646: the loader now starts
at `max(watermark − reach, now − retention)`), so it failed on every slot whose
clock had passed 2026-10-23. Nothing ran it between those two commits, which is
the whole reason a battery exists. It was carded as **t_ef10217e** and is now
re-based on the floor — both arms, because only one is reachable per watermark: a
watermark older than the policy window must be read from the floor *and say so*, a
fresh one must go through untouched and silently.

Adding the two measured phases gives a full battery on that slot of **37 passed,
0 failed, 3 skipped** with this registry — `12 static + 20 worker + 5 live = 37`
(15 static − the 3 repo-tree skips) — and the static half gains
`test_dbt_test_coverage.py`'s 2,161 checks on top of the 369 recorded above; the
phase 8a-vii totals quoted above were measured at tree `23e93abe`, before that
suite existed, so they read `TOTAL: 32 passed, 0 failed, 2 skipped` on a tree that
carries it. The watermark suite is green, and the three repo-tree suites skip with
their reason instead of printing one permanent `FAIL` line and one vacuous green
(t_4e9ae68c). The three are the only skips.

**Two rules the runner enforces, because both are this defect's neighbours:**

* **A `test_*.py` on disk that the runner's registry does not name is a
  FAILURE**, named, and so is a registry entry whose file is gone. A 41st suite
  therefore cannot be added without someone deciding which tier it runs in.
* **`rc=0` with no output is a FAILURE.** A suite that prints nothing has
  reported no check — exactly how `test_support_ingest_contract.py` passed for
  months while asserting nothing. It is a plain-asserts script now (`main()` +
  `sys.exit(1)`, one line per check, `N passed, M failed`), like
  `test_support_load_order.py` and `test_support_ingest_transition.py`.

Each suite runs in its own subprocess on purpose: several stub `airflow`,
`psycopg2` and `requests` into `sys.modules` to load a DAG module, and in one
process the first suite's stubs would poison the next one's real import. The
runner also points every child at ITS OWN tree (`DAGS_DIR`, `GIA_DAG_PATH`, the
dbt paths, and `DAGS_DIR` on `PYTHONPATH` — the DAG modules import their
siblings by bare name), so `python <dir>/tests/x.py` on a suite that execs the
DAG no longer dies with `ModuleNotFoundError: No module named 'pipeline_dag'`.

## The 6-hourly cadence (who triggers the ingest)

`grocery_ingest_api` and `grocery_dbt` are `schedule=None` — **nothing schedules them.**
The only thing that ever runs them is `grocery_complete_pipeline`, which *is* scheduled:

| DAG | `schedule` | started by |
|-----|------------|------------|
| `grocery_complete_pipeline` | `0 */6 * * *` | the scheduler (timetable) |
| `grocery_ingest_api` | `None` | the parent's `ingest` task |
| `grocery_dbt` | `None` | the parent's `transform` task |
| `grocery_semantic_serve` | `None` | the parent's `serve` task, **after** `transform` — materialises the served MetricFlow metrics into `semantic.*` (see "Served MetricFlow metrics" below). **Must be UNPAUSED**: a paused DAG does not execute a triggered DagRun, so the parent's `serve` task would sit in `wait_for_completion` until its 20-minute `execution_timeout` and then fail the run — measured on CT107 2026-11-22 (a `queued` run 40 s after the trigger, `success` 90 s after `airflow dags unpause`). It is armed by `e2e-testing/full-cycle.sh` after a reseed **and** by the provisioning path (`infra/scripts/app-layer.sh` step 8, nine DAGs; `infra/restore.md` step 5 names the same nine) — the paused-child failure above is *why* it belongs in that list, not a reason it stays out — infra `2c6072f`, card **t_0a732573** |
| `grocery_freshness` | `30 */6 * * *` | the scheduler, independently of the chain — armed by provisioning like the rest (`is_paused=f` on dev/106 and test/107, measured 2026-11-15). **Half an hour AFTER the pipeline tick, not on it (t_5cbddf8b)**: sharing `0 */6 * * *` made the monitoring DAG read raw mid-reload (`ERROR STALE` on `raw_transport.load_items` at 19:00:05 ET 2026-12-31, between the ingest's truncate and its insert at 19:00:06.996) and made `record_source_freshness` parse a torn `target/sources.json` while `grocery_dbt` ran dbt in the same project (12-31 00:00Z run red; JSONDecodeError at the same char offset on both attempts two minutes apart). The offset is the first decoupling: the check also waits on `wait_for_loads_at_rest` (the umbrella's own metadata-DB ingest interlock) and both freshness tasks own `target/freshness/` instead of the transform's `target/` |
| `grocery_retention` | `0 5 * * *` | the scheduler — delete-by-date retention on the raw layer **and** the verisim source DB (EDW first, then source). Two Airflow Variables: `grocery_retention_raw_days` (default 32) and `grocery_retention_source_days` (default 31, the generator's published minimum — the tool refuses below it). The EDW's MUST stay above the source's (32 vs 31): the ingest can re-read anything the source still holds, so a tighter EDW window re-creates children whose parents it deleted, and the tool refuses an EDW `--apply`/`--verify` below `min_source_retention_days + 1`. The source connection needs no DSN: it reuses the ingest's `VERISIM_DB_*`. Its **last** task, `refresh_rederived`, MIRRORS what the source prune RE-DERIVED back into raw (`docs/RETENTION.md` §3g): the repair rewrites derived columns **in place**, so a route watermarked on `created_at` can never see the change — the mirror reloads every `SOURCE_REDERIVE` relation (`raw_pos.loyalty_point_transactions` today) through that relation's own ingest route with `strategy='full'`, then re-reads the routes it references in a topological, parents-last order. It is gated behind `verify_source`, writes `/opt/airflow/data/retention-refresh.json`, and carries a 60-minute `execution_timeout`. Policy: `docs/RETENTION.md` (t_bfeb43d3, t_6bd8199e, t_6159aa95, t_dcc91646, t_228c84fa, t_ede10b7c, t_7182a9d9) |
| `grocery_ops_volume` | `35 * * * *` | the scheduler, independently of the chain (t_5a0dbd70) |
| `airflow_metadata_maintenance` | `45 3 * * *` | the scheduler — bounded retention for Airflow's own version tables: `dag_version` rows older than 14 days, keeping the newest version per `dag_id` and skipping any version a `task_instance` still references (that version is run history). `serialized_dag`/`dag_code` cascade from it and are never deleted directly. Dry run by default; the DAG passes `--apply`. **Airflow 3 blocks the metastore from task code** (`supervisor.py:block_orm_access` rewrites `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` to `airflow-db-not-allowed:///`), so this task re-exports the DSN from `AIRFLOW_METADATA_DSN` — carried by `airflow/compose.yaml` from `global.env` under a name the scrub leaves alone — inside its own shell. Without that the run fails in ~1 s with `UNAVAILABLE: cannot reach the Airflow metadata DB` while a `docker exec … ` run of the same tool succeeds (t_77e29cbc). Root cause of the 1,122-row `serialized_dag`, the 3.3.0 de-dup behaviour, and the verification queries: `docs/metadata-db-retention.md` (t_7d7292c1) |
| `exec_report_s3_export` | `0 6 * * *` | the scheduler — daily CSV export of the exec dashboard's 8 KPI charts to MinIO `s3://reports/exec-report/<date>/`. Reads the mart tables **directly from the EDW** (`record_source_freshness.connect`, read-only session) and uses Superset only for the chart→dataset→table map, so it makes zero `/api/v1/sqllab` calls — the SQL Lab path could not work at all (8 charts vs a 5/minute cap, t_79c54bc0). **Armed by provisioning** from infra `9cc8f55` on — `app-layer.sh` step 8 and `restore.md` step 5 name it, so no slot leaves it paused and nothing arms it by hand (t_3f6e5dd3); measured `is_paused=f` on dev/106, test/107 arms at its next `deploy.sh`. Evidence, the export rewrite and the first successful runs: "Provisioning arms `exec_report_s3_export`" below (t_ab994210, t_79c54bc0) |
| `support_complete_pipeline` | `0 4 * * *` | the scheduler — the support industry's umbrella (`airflow/dags/support_complete_pipeline.py`, t_f0d87e47) and the support chain's ONLY schedule: daily at 04:00 UTC (= 23:00 ET in EST, UTC-5; 00:00 ET the next day in EDT, UTC-4 — measured on test/107 in EST, 2027-01-01: `next_dagrun_logical_date` `2027-01-02 04:00:00+00:00`, `scheduled__2027-01-01T04:00:00+00:00` → logical_date `2026-12-31 23:00:00-05`), clear of the grocery ticks (00/06/12/18), `airflow_metadata_maintenance` (03:45), `grocery_retention` (05:00), `grocery_freshness` (00:30/06:30/12:30/18:30 UTC — half an hour off the pipeline tick since t_5cbddf8b) and `exec_report_s3_export` (06:00 — besides the grocery tick, the only job still at 06:00 UTC; the old "06:00 pair" with `grocery_freshness` broke when that DAG moved to `30 */6 * * *`, t_5cbddf8b). Readiness gate (`verisim_support_readiness.py`, derived from `support_ingest_api.TABLE_CONFIGS`) → `support_ingest_api` → `support_dbt` → `seed_support_dashboard` (the Contact Center Operations seed, run from the read-only `${CONF}/superset` mount AFTER the transform, with `--require-dashboard` — superset-setup's stack-start seed DEFERs on a fresh slot, t_e6470d88). Armed by provisioning on every slot (infra `ARMED_DAGS` 11 → 12, t_ba19a646) and by `e2e-testing/full-cycle.sh` phase 9, which waits for its catch-up run and then asserts the seeded dashboard's charts return rows (phase 9b). Daily and not 6-hourly because eight of the 14 support tables are `full` reloads (`ticket_comments`/`ticket_actions`, ~3.34M / 3.29M rows at 2026-12-28 23:00 ET, 3,118,861 / 3,074,993 the night before — re-read whole every run) and every dated mart is daily-grained (the two dateless snapshot marts added by t_474c3b27 are whole-history aggregates) — measured ingest 7.0 min + dbt 0.8 min on prod/109, 2026-12-19. Pre-index both walks hit the 60-min task timeout nightly on test/107 (verisim t_1002fa38's order indexes landed there 2026-12-27 01:03 ET and on prod/109 06:44Z the same day). Post-index on test/107's scheduled nightlies (both tasks success on try 1): 1,377 s (`ticket_comments`) / 1,254 s (`ticket_actions`) on 12-27 23:00 ET and 2,943 s / 2,848 s on 12-28 23:00 ET (that pair ran after a CT107 reboot and inside the 4-walk NVMe window, test/107 still uncapped that night); with `max_active_tasks=1` (t_994774df) the same tables landed in 1,000 s / 952 s (12-28 23:52 ET manual run) — worst measured 2,943 s of the 3,600 s bound (t_cbf61112). Since verisim-support 1.3.16 (t_194a7be7) both routes also serve a keyset cursor, which `_Pager` (t_bd8b0c03) walks for the two ticket tasks: test/107 manual cursor run 2026-12-29 03:27 ET (`manual__2026-12-29T08:27:10.607704+00:00`, image `sha256:7511efd3…`) `ingest_raw_support.support_ticket_comments` 665 s (676 pages, 3,376,809 rows) and `support_ticket_actions` 547 s (667 pages, 3,330,370 rows), both `success` on try 1 with rows landed == page-1 advertised total — flat at any table size (an image older than 1.3.16 gets the OFFSET fallback) |
| `support_ingest_api` | `None` | the umbrella's `ingest` task. **Must be UNPAUSED** — a paused child stalls the parent's `wait_for_completion` until its timeout |
| `support_dbt` | `None` | the umbrella's `transform` task. **Must be UNPAUSED**, same reason — a separate dbt project, see `airflow/dbt/support/README.md` |

`grocery_ops_volume` is the volume recorder: hourly it appends the EDW's own size
(`ops.edw_database_size_history`), one exact row count + byte size per relation
(`ops.edw_volume_history`), and the source generator's tick ledger
(`ops.generator_volume_history`, rolled up per day into `ops.generator_volume_daily`).
All four are pruned on every run — 90 days of detail, 400 days of the day-grain rollup —
so the metric of growth does not become the leak. It reads *this* database and the
*source* database, not the marts, which is why it is a script
(`dags/tools/record_volume_history.py`) and not a dbt model: read that docstring before
changing it (exact-count rationale, the source-window regeneration trap, retention).
Note it is a MEASUREMENT, not a second retention mechanism: the raw layer's retention is
`grocery_retention`'s job (above) and the two must not be confused.

So on a running slot the ingest refills every raw table by itself, **four times a day,
forever**, with no human in the loop and no external scheduler anywhere — which is why
searching the guest for a cron entry, a `dags trigger` loop, or a cron/scheduler
container finds nothing at all (t_da3a9c44, 2026-09-30).

The **support** chain runs once a day by the same mechanism: `support_complete_pipeline`
is the schedule both support children (`schedule=None`) lacked until t_f0d87e47 — before
it, the pair was armed but never ran on any slot and `mart_support_*` went stale
(measured on prod/109, 2026-12-19: 0 support runs across six days of a live
`verisim-support`). Its `ingest` and `transform` tasks are `TriggerDagRunOperator`s with
`wait_for_completion=True` too, and it forwards a `start_dt`/`end_dt` window the same way
`grocery_complete_pipeline` does (see "Backfill through the umbrella DAG"). Its last
task, `seed_support_dashboard`, runs the Contact Center Operations seed after the
transform (t_e6470d88): `superset-setup` is a one-shot at stack start, before the
support chain's first run, so a fresh slot's support dashboard used to stay DEFERred
until the seed was re-run by hand.

- `ingest` and `transform` are `TriggerDagRunOperator`s with `wait_for_completion=True`,
  so the child DagRuns are created **in-process by the worker**, never over the REST API.
  There is no apiserver `POST …/dagRuns` line for the ingest to find either.
- Between them sits one non-trigger pair, `wait_for_loads_at_rest` →
  `prune_orphans` (t_60bb7df9): the sensor holds the repair while any other
  `grocery_ingest_api` run is in flight, and the repair runs
  `apply_retention.py --prune-orphans --apply` — the retention tool's own repair, same
  edge list and audit table as the nightly prune — because the ingest's mix of `full`
  and `incremental` raw relations leaves stale child rows behind every time the source
  drops a day (82 `raw_inv.short_ship_events` on test/107, 2026-11-16). It is between
  load and transform so staging, which is a view over raw, never sees them; and it is
  skipped unless the ingest run succeeded, so a partial load cannot be mistaken for a
  parent that is gone. Policy and the measured numbers: `docs/RETENTION.md` » "What
  the ingest's two load modes leave behind".
- The same sensor guards the **nightly retention DAG**, and its load list is not just
  the ingest: `LOAD_DAGS` is `grocery_ingest_api`, `grocery_complete_pipeline` **and
  `grocery_dbt`** (t_228c84fa). A dbt run blocks the whole `grocery_retention` run
  because its last task, `refresh_rederived`, TRUNCATEs the re-derived relation before
  re-reading it — a dbt run holding that relation is the one reader a truncate must not
  overlap (the umbrella triggers `grocery_dbt`, so this normally costs nothing; it is
  the manual run it protects). `docs/RETENTION.md` §3g and §5.
- **The cron is evaluated in UTC, not ET.** `AIRFLOW__CORE__DEFAULT_TIMEZONE` is unset,
  so `TZ=America/New_York` in `global.env` only moves the container clock. The four runs
  land at **00:00 / 06:00 / 12:00 / 18:00 UTC** — that is
  **19:00 / 01:00 / 07:00 / 13:00 ET in EST** (UTC-5) and
  **20:00 / 02:00 / 08:00 / 14:00 ET in EDT** (UTC-4). Quote the UTC schedule or name
  the zone: the 00:00 UTC run lands on the previous ET evening, so the ET clock reads an
  hour earlier in winter and the EDT-only table is wrong from November to March.
  Measured on test/107 in EST, 2027-01-01: `airflow dags next-execution
  grocery_complete_pipeline` → `2027-01-01T12:00:00+00:00` (= 07:00 EST), and the
  `dag_run` logical dates `scheduled__2027-01-01T06:00:00+00:00` → `2027-01-01
  01:00:00-05`, `scheduled__2027-01-01T00:00:00+00:00` → `2026-12-31 19:00:00-05`,
  `scheduled__2026-12-31T18:00:00+00:00` → `2026-12-31 13:00:00-05`. The 2026-09-30
  snapshot this line used to quote was taken in EDT and read as plain "ET". The
  `grocery_complete_pipeline` docstring claimed "ET" until this note (and carried the
  EDT-only numbers until t_bfa87fa7).
- It is **armed by provisioning, not by a human**: `infra/scripts/app-layer.sh` step 8
  (and `infra/restore.md` » "Step 5: Enable Airflow DAGs") unpause the same list on
  every slot they provision — the chain (`grocery_complete_pipeline` plus the three
  `schedule=None` children it triggers, `grocery_dbt`, `grocery_ingest_api` and
  `grocery_semantic_serve`) and the scheduled DAGs that are on no deploy's critical
  path (`grocery_freshness`, `grocery_ops_volume`, `grocery_retention`,
  `exec_report_s3_export`, `airflow_metadata_maintenance`). **Count that list, not this
  sentence — and read it as a composition, never as a constant.** As of infra `2c6072f`
  step 8 names **nine**, and the list grew one commit at a time: `16b1b7f` (t_9d364c98)
  took it from four to six by adding `grocery_ops_volume` and `grocery_retention`,
  `9cc8f55` (t_3f6e5dd3, 2026-11-16) added `exec_report_s3_export` as the seventh,
  `0862297` (t_fd3b0eec) added `airflow_metadata_maintenance` as the eighth, and
  `2c6072f` (t_0a732573, 2026-11-22) added `grocery_semantic_serve` as the ninth — so a
  slot whose `infra` checkout predates one of those commits arms exactly one fewer, and
  "8 or 9" is a question about merge order that the step 8 list in front of you already
  answers. That unpause is deliberate — "unpausing is what keeps an instance self-driving"
  — and it means the cadence runs on
  **every** slot, not only dev. When the list carried only four, a provisioned slot recorded
  no volume history and never pruned the raw layer: a DAG missing from that list still
  parses, still lists, and simply never runs, which is why the omission was invisible
  (t_ab994210).
- **Provisioning state is not running state.** Measured 2026-11-16 20:42Z
  (`select dag_id, is_paused from dag order by dag_id` on each slot): dev/106 has all
  eight `is_paused=f`, and test/107 has six of eight — `exec_report_s3_export` and
  `airflow_metadata_maintenance` are still `t` there because test has not run a
  `deploy.sh` since `9cc8f55`; both arm at its next deploy, which is the canonical path
  (a hand unpause fires the current interval's catch-up run, see the export section
  below). That count is the 2026-11-16 picture, before `2c6072f` added the ninth: a slot
  whose `infra` checkout predates that commit still arms eight, so ask the `dag` table
  about `grocery_semantic_serve` itself instead of counting rows.
  `grocery_retention` was deliberately re-paused at 2026-11-15 19:44Z after its
  unpause fired a catch-up run that deleted 579,073 rows (t_9d364c98) and reads `f` on
  both slots again today. So read the `dag` table before concluding a slot is unarmed —
  and read *why* it is paused before "fixing" it.

### Provisioning arms `exec_report_s3_export` (it was the one scheduled DAG left paused)

`exec_report_s3_export` (`0 6 * * *`, `catchup=False`) writes the exec dashboard's 8 KPI
charts as CSVs plus a `manifest.json` to MinIO (`s3://reports/exec-report/<date>/`). Until
2026-11-15 that was not a failed report, it was no report: the DAG sat paused on both slots
with **zero** `dag_run` rows, because `app-layer.sh` step 8 did not name it, and
`reporting/schedule_exec_report.py` only *checks* `is_paused` (it reports the state, it does
not change it). So a provisioned slot never delivered the daily exec export and looked
exactly as healthy as one that did (t_ab994210).

**It is armed by provisioning now (t_3f6e5dd3, infra `9cc8f55`).** Step 8 and `restore.md`
step 5 name it with the rest of the list, so every slot from that commit on arms it during
provisioning — no manual step, no per-slot difference. Measured on dev/106 after the change:
`select dag_id, is_paused from dag where dag_id='exec_report_s3_export'` → `f`, the
scheduler created and ran `scheduled__2026-11-16T06:00:00+00:00` to `success`, and
`reporting/schedule_exec_report.py` inside `airflow-worker` prints **OK/OK/OK** +
`PASS: executive S3 report pipeline is verified and delivering.` with `is_paused=False,
latest_run=success` and 8 CSVs + `manifest.json` for 2026-11-16. test/107 was still `t` at
that measurement with zero `dag_run` rows; it arms at its next `deploy.sh`, not by a hand
unpause — a manual unpause fires the current interval's catch-up run (see the
cannot-succeed section below, and `catchup=False` does not suppress it).

**Decision (t_ab994210): it runs on every slot.** Nothing about the export is
slot-specific — the object store (`objectstore`) is one of app-layer's required containers,
`objectstore-init` creates the `reports` bucket idempotently, and `global.env` carries the
`S3_*` keys the DAG defaults to, on both slots.

**It could not succeed as written; that is fixed (t_79c54bc0).** Measured on dev/106,
2026-11-15 21:05Z: unpausing it created the missed `06:00Z` interval (as `catchup=False`
still does — it suppresses history, not the current interval) and both attempts failed in
~2 s with

```
429 Client Error: TOO MANY REQUESTS for url: http://superset:8088/api/v1/sqllab/execute/
```

`superset/superset_config.py` caps any path starting `/api/v1/sqllab` at **5 per minute**
per source IP (`SUPERSET_RL_SQLLAB`, t_d41042aa), and `export_exec_report.export()` issued
one SQL Lab query per chart — 8 on this dashboard (chart ids 13/34/35/36/56/85/86/87 as
measured on dev/106 that day; 92–99 on the rebuilt 2026-11-16 tree). The access log for
that run shows five `200`s and then a `429` on the sixth, on both attempts: 8 > 5, so it
failed on any slot, not just there. The last export in MinIO before the fix was
`exec-report/2026-10-01/` on dev/106 (test/107's `reports` bucket is empty), i.e. from
before the rate limit landed.

The cap is a deliberate control on arbitrary-SQL execution, so the fix took the exporter
*off* that path rather than widening the limit. `export()` reduces every chart to
`select * from <schema>.<table> limit 10000` anyway — it never runs the chart's own query —
so it now reads the mart directly through the stack's shared EDW connector
(`record_source_freshness.connect`, the one place EDW credentials + the `verify-full` TLS
policy live: t_c033bbf2 / t_2cecee9b) in a **read-only** session, and uses Superset only
for the chart→dataset→table map. A run is 6 API calls on the default budget
(`security/login`, `dashboard/` list, `dashboard/<id>`, `chart/` list ×2 pages — the list
endpoint is capped at 100 rows per page regardless of `page_size` — and `dataset/` list)
and **zero** SQL Lab calls; measured on dev/106 2026-11-16 14:14Z, `docker logs superset`
for the run window holds no `sqllab/execute` line at all.

Both runs that unpause created that day were redone after the fix and reached `success`,
and `s3://reports/exec-report/2026-11-16/` holds 8 CSVs plus `manifest.json` (row counts
96/33/2962/419/84/3/3/3 — two charts, 98 and 99, share one dataset and correctly get
identical CSVs). A `429` on the metadata reads is now retried after `Retry-After` instead
of failing the daily report with a bare `raise_for_status()`, and
`dags/tests/test_exec_report_export.py` fails if a SQL Lab execute comes back as the
per-chart path (21 cases).

If you find it `t` on a slot, that slot has not run a `deploy.sh` since `9cc8f55` (or a
human paused it deliberately — there is no longer any provisioning reason for it to be
off): check the slot's `infra` checkout with `git log -1` before writing a docs fix, and do
not arm it by hand to make a sentence true.

### The run history is easy to mistake for a hand-run

Every automated ingest run is indistinguishable from a manual one by its run id:

| started by | `run_type` | `triggered_by` | `triggering_user_name` |
|---|---|---|---|
| the 6-hourly parent | `operator_triggered` | `OPERATOR` | NULL |
| `airflow dags trigger` (CLI) | `manual` | `CLI` | `default` |
| `POST /api/v2/dags/<dag_id>/dagRuns` | `manual` | `REST_API` | the authenticated user |

All three write a `manual__<iso>` run id. **`triggered_by` is the discriminator**, and
`OPERATOR` can only be written by a `TriggerDagRunOperator` running *inside this Airflow* —
it cannot come from another host, a cron job, or a container:

```bash
docker exec postgres psql -U postgres -d airflow -c \
  "select dag_id, run_type, triggered_by, count(*) from dag_run group by 1,2,3 order by 1,2"
```

### Reserving a window (single writer)

A deliberate multi-cycle test on a slot must assume the automated run will fire at the
four times above and TRUNCATE-and-refill every raw table. The per-table advisory lock in
`ingest_table` only makes the two loaders serialise (and the loser fail naming the
holder) — it does not exempt a test. To hold a slot quiet, pause the **parent**:

```bash
docker exec airflow-apiserver airflow dags pause   grocery_complete_pipeline
# ... reserved window ...
docker exec airflow-apiserver airflow dags unpause grocery_complete_pipeline
```

Pausing a *child* is the wrong lever: `grocery_ingest_api` paused leaves the parent
firing its `ingest` task, which then waits on a paused DAG until `execution_timeout`
(2 h) and fails the parent run.

## Served MetricFlow metrics (`semantic.*`)

`grocery_semantic_serve` exists so a metric that a plain Superset dataset cannot express —
a ratio (`fill_rate = picked / requested`), a cumulative (`ytd_revenue`) or an offset metric
(`revenue_wow_growth`) — is readable in the BI layer **without a second hand-written
definition of the same number**. It materialises the metric's own compiled SQL; it does not
re-implement it.

```
grocery_complete_pipeline
  … ingest → prune_orphans → transform (grocery_dbt) → serve (grocery_semantic_serve)
                                                          │
                                     semantic_serve.py: for each Serving in SERVINGS
                                       mf query --metrics M --group-by G --explain
                                       CREATE TABLE semantic.<t>__build AS <that SQL>
                                       DROP TABLE semantic.<t>; RENAME __build → <t>
```

**Why it is ordered after `transform`** — both inputs are produced there: the specs read
`mart.*` (rebuilt this run) and MetricFlow resolves metrics from the dbt project's
`target/manifest.json`, which a dbt invocation writes. Serving first — or re-running the
module by hand against a stale manifest — compiles last run's semantics and reports success.
That is why `serve` is a task in the chain rather than a second schedule.

**Reads and writes.** 24 specs (`airflow/dags/semantic_serve.py: SERVINGS`) covering the 21
non-`simple` metrics plus three extra grain variants. The 49 `simple` metrics are deliberately
not served: `total_revenue` is `sum(total_revenue)`, which Superset's aggregate dropdown
already does. `semantic` is **not** a dbt schema — never write into `mart`/`staging` from
here, because `dbt run` rebuilds those.

**Atomicity.** Each table is replaced inside one transaction (create-under-`__build`, drop,
rename, commit), so a failure leaves the previous table exactly as it was and never exposes a
window where the relation does not exist — Superset renders tiles concurrently. A spec that
compiles to 0 rows is reported (`! semantic.x: 0 rows`) and does not fail the run: an empty
domain is a data condition, not a serve defect.

**Prune — the one delete path (t_bf9db359).** Writing only what `SERVINGS` names left a hole:
when a spec's grain or shape changes, the old table is never written again and sits in
`semantic` **for ever, frozen at its last build**, with a registered dataset that answers with
the superseded series and no marker. That is not a stale cache, it is a table of wrong numbers
(the six month-grain cumulative tables left behind by t_629a4c7a: `metric_ytd_revenue_month`
reads 212.86 at `2026-10-01` where the true cumulative through Oct 31 is 4,138,280.37). So the
contract is restated deliberately, not quietly broken: this module owns the `semantic.metric_*`
namespace, and it prunes only relations that satisfy **all** of

1. schema `semantic` — `prune_orphans` raises on `mart`/`staging`;
2. name matches `metric_[a-z0-9_]+` — a `mart_*` name, a view, or any other relation is
   reported and never touched;
3. the COMMENT carries this module's stamp (`served by semantic_serve.py`), which only
   `serve_one` writes — a hand-made table in the schema is never a candidate;
4. no current spec names it (a spec's own table is never a candidate);
5. it is **superseded** (a spec still serves its metric at another grain → dropped) or
   **retired** (no spec serves that metric → kept unless `--force`, because that is the shape a
   spec from a *newer* commit takes and a checkout that is behind must not delete it); and
6. no Superset chart still reads it — the metadata DB (`dbname=superset`, same credentials) is
   queried, and a charted table is KEPT with its COMMENT rewritten to `SUPERSEDED …`, naming
   the chart. If that read fails, the prune is SKIPPED (loudly) rather than run blind.

The prune runs **after** every spec has been replaced and committed, in its own transaction, so
a compile failure leaves the orphan set untouched and a failed drop rolls the whole prune back.
It is not silent: every candidate prints its verdict and row count, and `--json` carries
`pruned`/`kept`. `grocery_semantic_serve` passes `--prune` and never `--force`. The dataset
half of the same cleanup (a stale dataset is deleted; one a chart still reads is marked) lives
in `superset/setup.py` — `superset/README.md` has it, along with the escape hatch from a kept
table: the chart that blocks it goes in `RETIRED_CHARTS` there, the seed deletes it, and the next
prune drops the table.

**Spec rules that bite** (each is guarded by `tests/test_semantic_serve_spec.py`):

| Rule | Why |
|---|---|
| a cumulative metric must group by `metric_time__<grain>` | MetricFlow refuses `ytd_revenue --group-by location__city` on its own |
| a cumulative metric must be served at **`metric_time__day`** | MetricFlow evaluates a cumulative at each bucket's **FIRST** available date, so a coarser grain is "as of the bucket start" values wearing period labels: `ytd_revenue` at month grain read 212.86 / 4.39M / 40.72M for the Oct/Nov/Dec buckets while the true running totals were 4.14M / 40.72M / 40.72M, and with a joined dimension each group used its own first date (Oct summed to 1,877.46 across 3 cities vs 212.86 ungrouped). At day grain the series is a correct non-decreasing running total. Guarded since t_629a4c7a — the earlier rule passed happily with month grain |
| a cumulative metric's day series runs past the last loaded day | MetricFlow fills the spine to the end of the accumulation window (`grain_to_date: year` → 2026-12-31) carrying the last value — 40 future-dated rows of 86 on CT107 2026-11-22. The served table is NOT clipped (it stays row-for-row equal to `mf query`); read the last **real** date, and never build a "latest row" tile on the tail |
| address a joined dimension through the **owning** entity (`location__city`) | t_305d5b36 renamed the owner's address space (`location_performance__city` → `location__city`) |
| the table name is `metric_<metric>_<grain>` and lives in `semantic` | collisions and mart writes become impossible to express |
| every table a spec **no longer** names is pruned — `--prune`, passed by the DAG on every run | a re-spec renames a table; without a delete path the predecessor sits in `semantic` for ever, frozen at its last build, and a dataset picker still offers the superseded series with no marker (t_bf9db359: six month-grain cumulative tables, one reading 212.86 where the true cumulative is 4,138,280.37). This is the ONE place the module deletes, and the module docstring restates the contract in full |
| the prune only drops `semantic.metric_*` relations stamped `served by semantic_serve.py` | an unstamped table in `semantic` is somebody else's; `mart`/`staging` belong to dbt (`prune_orphans` raises on any other schema) |
| a table whose metric **no** spec serves is dropped only with `--force`, and the DAG never passes it | that is the shape a spec from a NEWER commit takes. A checkout that is behind must not delete the tables a newer checkout created |
| a table any Superset chart still reads is KEPT and its COMMENT marked `SUPERSEDED` | dropping it breaks a chart a dashboard may still show. `prune_orphans` reads the Superset metadata DB (`dbname=superset`) for that; if it cannot, the prune is skipped loudly rather than run blind |
| a joined grain must be unique on its owner side | a non-unique side inflates every measure silently (measured: 495×) |
| every `datasets.get("…")` in the seed's chart specs must name a registered table | an unregistered name makes `datasets.get` return None and the seed print one "Skipping chart" line, so the tile is silently absent — that is how a re-spec can quietly drop a tile (t_629a4c7a) |

**Operating it**

```bash
# what would be served, compiled, without writing anything
docker exec airflow-worker python /opt/airflow/dags/semantic_serve.py \
  --project /opt/airflow/dbt/grocery --profiles-dir /opt/airflow/dbt --dry-run

# one table
docker exec airflow-worker python /opt/airflow/dags/semantic_serve.py \
  --only metric_fill_rate_month --project /opt/airflow/dbt/grocery

# the guard (no warehouse, no Airflow, no `mf` binary — also a blocking CI step)
python airflow/dags/tests/test_semantic_serve_spec.py

# reconcile a served table against the metric itself
docker exec postgres psql -U postgres -d grocery -c \
  "select * from semantic.metric_fill_rate_month order by 1"
docker exec -w /opt/airflow/dbt/grocery airflow-worker \
  mf query --metrics fill_rate --group-by metric_time__month
```

Both of those must print the same rows — measured on CT107 2026-11-22 for gross margin, fill
rate and YTD revenue by city.

> **For a cumulative metric the served table IS `mf query`'s output, forward-filled tail
> included.** Verified after the day-grain re-spec (t_629a4c7a): `semantic.metric_ytd_revenue_day`
> is 86/86 rows against `mf query --metrics ytd_revenue --group-by metric_time__day`, and
> `semantic.metric_ytd_revenue_location_day` is 256/256 against the by-city query — same keys,
> same values, including the 40 future-dated rows each carries (MetricFlow fills the spine to
> the end of the accumulation window). Every one of the 46 days that have data also equals an
> independent running `SUM(total_revenue)` over `mart.mart_daily_revenue` **to the cent**
> (2026-10-31 → 4,138,280.37; 2026-11-21 → 40,718,237.23), and so do all 136 location-days of
> the by-city variant.
>
> Two traps when scripting the reconcile: `mf` prints six significant digits, so a diff against
> its stdout needs a ~1e-5 relative tolerance or it reports 82 false mismatches
> (`4.07182e+07` vs `40718237.23`); and compare against the **real** dates — the served table's
> tail has no counterpart in a mart-side running sum.

> **`mf` needs a current manifest.** A stale `target/manifest.json` silently serves the old
> semantics, so `dbt parse` (with visible output) is the preflight when running this by hand
> outside the pipeline. `serve` inside the chain inherits a manifest the transform just wrote.

## Source Addressing (verisim → ingest)

The ingest DAG reaches the Verisim source **by Docker service name**, never through
the host's `IP`:

| Variable | Default |
|----------|---------|
| `VERISIM_API_URL` | `http://verisim-grocery:8000` |
| `VERISIM_DB_HOST` / `_PORT` / `_NAME` / `_USER` / `_PASSWORD` | `verisim-grocery` / `5432` / `grocery` / `verisim` / `verisim` |

Both resolve over the `datalab_shared` network: `verisim-grocery/compose.yaml` owns
it, this stack joins it as external (worker + scheduler). `start.sh` starts
verisim-grocery before airflow, so the network already exists.

Why this is a rule, not a preference: `IP` is a host-specific value baked into a
container's environment when the container is **created**. When it goes stale the
ingest does not error — it silently reads a *different instance's dataset* and
writes it into the EDW as if it were ours. That is t_05b48b69 (2026-09-21): a fresh
dev instance, whose worker still carried `IP=192.168.1.7` from the host being
replaced, ingested 1,136,360 foreign transactions against a 98,112-row local source
and then spent hours pulling that instance's 6.6M `transaction_items`. Service DNS
cannot drift: it resolves inside the stack or the task fails loudly.

## Ingest Invariant: `verify_raw_vs_source`

`grocery_ingest_api` ends with a `verify_raw_vs_source` task (trigger rule
`all_done`) that compares every raw table's row count against its source relation
and **fails the run when the EDW holds more rows than the source** — *inside the
window both layers are required to keep* (see "What the comparison is measured over"
below).

- **What the comparison is measured over (t_9c97de35).** Raw keeps 32 days and the
  source keeps 31 (`docs/RETENTION.md`), and the source half additionally holds a
  parent while an in-window child still names it — so the two layers never hold the
  same span, and a whole-table comparison reds a healthy slot. Measured
  2026-11-16T01:00Z on test/107 (Gitea `4b9d9bb`), 10 of 41 tables failed with "the
  raw layer is a different generation of the source" (143 keys on `pos.transactions`,
  761 on `inv.stockout_events`, 2,895 on `pos.transaction_items`, …), and **every one
  of those 5,644 keys was dated at or below the source's own 31-day cutoff** — not one
  was inside it. Both channels therefore compare inside that cutoff now:
  - a raw row whose business date is provably **below** it is reported in the count
    table's `aged` column and never failed: retention may have deleted it there;
  - a raw row **inside** it that the source does not have is still fatal — that is
    the real straddle, and the failure keeps saying "a different generation … the fix
    is a full reload";
  - the 13 relations with **no business date** (`UNDATED_RELATIONS`: the dimensions
    and masters) are never aged by either layer, so they keep the whole-table
    comparison. A route in neither the retention registry nor that set fails the DAG
    at parse time, so a new dated table cannot silently fall back;
  - the cutoff comes from policy, never from what the tables happen to hold: the
    `grocery_retention_source_days` Variable the retention DAG applies (default 31)
    and the bound the source publishes in `control.generator_contract`, whichever is
    **larger** (a larger window means a smaller benign band, i.e. a stricter guard).
  - `dags/tests/test_verify_raw_vs_source.py` sections 10–11 pin it: the measured case
    replayed numerically, a key inside the window still fatal, a NULL date never
    excused, and an end-to-end run on a dated relation against the live source.

- **It also fails when a sibling task failed** (t_17137bf4). Airflow derives a DAG
  run's terminal state from its **leaf** task instances only — measured on
  **3.3.0** (`airflow/models/dagrun.py` → `DagRun._tis_for_dagrun_state()` →
  `is_effective_leaf()` → `leaf_tis`). `verify_raw_vs_source` is this DAG's only
  leaf, and `all_done` is what makes a failed sibling leave it running, so
  without this channel the leaf's own state (and therefore the **run's** state)
  read `success` over a short table: measured CT107 2026-10-25,
  `manual__2026-10-25T21:01:59.854076+00:00` — 1 `failed`, 6 `upstream_failed`,
  35 `success` → `dag_run.state = success` with `raw_inv.dsd_deliveries` at 46 of
  52. The failure names the failed/`upstream_failed` tasks and the `raw` row
  counts they left behind, **alongside** any data finding, so neither channel
  hides the other. Do not "simplify" this by switching the task to
  `all_success`: that would skip the invariant exactly when a partial load most
  needs measuring. Pinned by `dags/tests/test_load_order.py` 7a–7d (one leaf,
  `all_done`, every route feeding it, the guarded callable) and
  `dags/tests/test_verify_raw_vs_source.py` section 9 (the behaviour, including
  fail-closed on an unreadable task-instance list).

- One-sided by design: the source only grows while a run is in flight, and the raw
  load is a primary-key upsert, so a faithful load can never exceed the source
  count. Any excess means a foreign instance, a reloaded source, or an append where
  an upsert was intended.
- Shortfalls are logged, not failed — a load interrupted by a live source is not an
  invariant violation. Partial loads are otherwise fatal in `_assert_complete`
  (rows written vs the API's own advertised total), but that check is inert for a
  route returning a bare list rather than a `{data, total}` envelope, which
  `/grocery/pos/combo-deals` still does — `/grocery/pos/coupons` stopped being one
  at verisim `2f38b64` (it advertises `total` and honours `offset`, so its loads
  reconcile like every other route's).
- `SOURCE_PARTIAL` is **empty**. Both promo routes are called with
  `active_only=false`, so the whole relation is mirrored and retired promotions
  are included:
  - `pos_combo_deals` left the set in t_27c2dcf7 — the active-only slice could not
    resolve the `transaction_items.deal_id` references pointing at it (56,036
    unresolvable), and `severity: warn` on that FK test is what let it read as a
    source gap instead of a mirror that was too narrow.
  - `pos_coupons` left it in t_8f7268ae, measured on coupons rather than assumed
    from the deals: 8 rows served either way, 308,543 coupon-tagged items, 0
    unresolvable. Nothing was broken yet (every window runs to 2027-09-21), but
    the retirement would have been invisible — to `raw_pos.coupons`, to the
    `coupon_id` FK test, and to `snap_pos_coupons`, where it would have read as a
    missing key rather than as a version with `is_active = false`.
- The raw→source mapping lives in `SOURCE_RELATIONS` in the DAG. Adding a table to
  `TABLE_CONFIGS` without adding it there **fails at DAG parse time**, so a new
  table cannot quietly go unreconciled.

#### The other direction: a source table nothing ingests (t_5efea4d5)

The parse-time invariant above only covers registry entries that point at a
missing relation. The opposite gap — a source relation the EDW never sees — is
invisible to it, and `airflow/dags/tools/check_source_contract.py` exists to
measure that direction. On `origin/main` today it reports one business relation
in it:

    weather.daily        source schema: yes   route: NONE (/grocery/weather/daily → 404)

This is deliberate, not an oversight. `base/api/main.py` declares no weather
route, and the ingest contract is HTTP — so there is nothing to read, and the
route is verisim's to add, not data-lab's. Nothing downstream references it and
`dbt build` is unaffected.

`weather.daily` is also the wrong shape for the additive fact layer: it is a
per-location daily observation to be joined onto POS trading days, not summed
over time. When verisim ships the route, model it as a **dimension with a date
spine** and land it with a fresh-load measurement, not on a model alone.

The same measurement is what proved the three *other* relations this card
suspected were un-ingested (`pos.customers`, `inv.stockout_events`,
`inv.sku_demand_daily`) are in fact fully ingested and registered — see the card
for the stale-checkout trap that made them look absent.

A relation registered here but not yet served by the source is the **opposite**
state. It is expected while a slot predates a card — but "expected" is not the
same as "correct", and the six vendor feeds of t_57b1a1ab
(`inv.suppliers` and friends) are the case that proves the difference.

**They are not "404 by design" — they are an unmerged Verisim branch, and the
EDW's half of the feature shipped first.** Measured 2026-10-04:

- data-lab's `grocery_ingest_api.py:886` names the provenance in its own header
  (`# ── Vendor tables (verisim t_57b1a1ab) ──`), and data-lab merged its side
  (`3491efd feat(data-lab): the vendor layer`).
- All 8 commits of verisim card t_57b1a1ab live on exactly one ref —
  `origin/wt/t_57b1a1ab-rebased` — and on nothing else. They include all six API
  routes (`base/api/main.py`), the generator model, and its wiring into **both**
  tick paths. The branch is 8 ahead / 7 behind `origin/main`.
- So the six relations are real source features that `origin/main` does not yet
  contain, and they answer 404 because the merge never happened.

This matters for how the failure is read. An earlier note here described them as
"unrelated procurement tables in data-lab's own dbt project, not verisim source
relations" — which would have justified deleting six correct staging models and
`mart_vendor_performance` to make the sensor green. They are neither invented nor
a source gap; they are correct data-lab work waiting on someone else's merge.

The fix is Verisim's: land `wt/t_57b1a1ab-rebased` (it merges onto `origin/main`
with **one** conflict — one `from models import` block in
`grocery/generator/main.py`, both sides additive), publish an image, then repin.

Until then those six relations are a **warning, not a block** (t_8a8b798e).
`verisim_readiness` used to hard-fail on any HTTP 404, and this paragraph used to
call that correct. It is no longer: the eight staging models behind those relations
(`stg_inv_suppliers` and friends) are written to degrade — `raw_relation_exists()`
selects a typed empty set at compile time — precisely so an absent relation cannot
break `dbt parse` for the whole staging layer. A gate with no tolerance contradicted
them, and the result was that six absent vendor routes wedged the *entire* pipeline
rather than costing six empty marts: `raw_inv` stayed empty, staging failed 30/40,
marts 39/47, and `create_data_quality_dashboard.py` aborted by design.

So a 404 is now classified against the degrade set: a relation whose staging model
degrades is named in the verdict and the pipeline proceeds (the dependent marts
emit **zero rows**, which is the safe direction — a vendor mart over an empty
short-ship feed must not report a 100% fill rate); a relation whose staging model
does *not* degrade still hard-fails the gate, because there the absence really does
break the layer. The set is derived at runtime from `models/staging/*.sql` plus
`grocery_ingest_api.DEGRADING_PAYLOAD_FLAGS`, never hand-listed, and it fails
closed — an unreadable dbt project restores the old hard-fail.

**What this does not fix:** the ingest itself still refuses a 404 route. Measured
on CT107, `ingest_inv.inv_dsd_delivery_items` and `ingest_inv.inv_supplier_credit_memos`
fail with `404 Client Error` from `_probe_window` → `raise_for_status`, and the
other four are `upstream_failed`. So on a slot pinned to a pre-t_57b1a1ab image the
gate now releases and the ingest then fails on those six tasks — the pipeline
proceeds *far enough to be red in the right place*, not to green. A green cycle
still needs the Verisim merge.

To see this statically rather than waiting two hours for a stalled sensor:

    python3 airflow/dags/tools/check_source_contract.py <repo> origin/main \
        <verisim>/grocery/generator/schema.sql \
        --api <verisim>/base/api/main.py

`--api` is the routes half of this contract. The `schema.sql` pass above proves a
relation *exists*; it cannot prove it is *servable*, because verisim exposes
relations under `@app.get` decorators and a relation can be in every `schema.sql`
while no route exists. That is exactly the six. Same data-lab rev, only the
verisim side differs: `origin/main` reports 6 unrouted, the merged branch reports
0. Like the rest of the tool it exits 0 — it reports, it does not gate.

Two traps in that comparison, both hit before it was right: verisim declares
industry routes under **two** conventions (`/{industry}/hr/locations` and
`/grocery/pos/departments`, both on `origin/main`), so the check must accept the
union — comparing raw strings reports all 41 entries absent, and normalising to
the parameterised form alone reports 28.

`e2e-testing/full-cycle.sh --verify` re-checks the load-bearing tables from the host
(raw must not exceed source) as part of the acceptance gate.

### Recovering from an excess (what to do when the invariant fires)

The invariant *detects*; it cannot repair. An excess means the raw layer was filled
from the wrong source (see "Source Addressing"), and unlike a shortfall it cannot be
fixed by loading more rows — the correct data and the foreign data are in the same
tables, and the incremental tables only fetch rows newer than their watermark, so the
foreign history would sit there forever.

The raw layer is derived data: drop it and let the ingest rebuild it from the source.

```bash
# 0. NOT while anything is loading. Dropping the raw layer is a write: it is
#    outside the per-table ingest lock, so it can only be safe when no load is
#    in flight. If this returns rows, wait for them (or stop them) first.
docker exec postgres psql -U postgres -d grocery -c \
  "select dag_id, run_id, state from dag_run where state in ('queued','running')"

# 1. read the state first — this is what you are about to throw away
docker exec postgres psql -U postgres -d grocery -c \
  "select schemaname, sum(n_live_tup) from pg_stat_user_tables group by 1 order by 1"

# 2. drop every raw schema (they are recreated lazily by _ensure_table)
docker exec postgres psql -U postgres -d grocery -tAc \
  "select format('drop schema %I cascade;', nspname) from pg_namespace where nspname like 'raw\\_%'" \
  | docker exec -i postgres psql -U postgres -d grocery

# 3. one fresh run rebuilds raw → staging → marts from scratch
docker exec airflow-apiserver airflow dags unpause grocery_complete_pipeline
```

Step 3 must be **run to completion** before anything reads the platform. Between
step 2 and the end of the rebuild the raw layer is legitimately empty and no run
is in flight. An at-rest guard that only looks at in-flight `dag_run` rows passes
in that window, and on 2026-09-21 a `full-cycle.sh --verify` landed exactly in it
and reported the platform as broken — "raw empty-ish (0)", "only 0 of 0 populated
marts" and four unreadable parities, 32s after the failed load ended and 40s
before the rebuild started (t_657cebc3, t_77ac6468).

`full-cycle.sh` now treats that state as a refusal, not a finding: when the raw
layer is empty (or the marts are) and the last *ended* `grocery_ingest_api` /
`grocery_complete_pipeline` run is not `success`, `--verify` exits 3 with "raw
layer mid-rebuild / last load did not succeed — cannot verify" and prints the
re-run commands above, instead of a FAIL list about rows that are missing because
the platform is mid-reload. The distinction is the run state, not the emptiness:
an empty layer behind a successful load is still a data failure (the raw layer
went missing after it was loaded), and so are empty marts behind a successful
load when the transform never ran.

## One writer on the raw layer

`grocery_ingest_api` TRUNCATEs (or drops) each raw table before it refills it, so
two loaders on one table destroy each other. Two guards, because either alone has
a hole:

- `max_active_runs=1` on `grocery_ingest_api` and on `grocery_complete_pipeline`
  (which triggers it) keeps two DagRuns of the same DAG on one scheduler apart.
  It cannot see a second Airflow, a hand-run loader, `airflow tasks test`, or an
  out-of-band DDL.
- A per-table, session-scoped advisory lock in `ingest_table`
  (`INGEST_LOCK_NAMESPACE`, wait bounded by `INGEST_LOCK_WAIT_S`, default 900 s)
  serialises every writer that goes through the database, from any host. A second
  loader waits and then fails naming the table and the holder; a killed task
  cannot leave a table locked. Different tables do not block each other.

So: never add a path that loads a raw table without going through `ingest_table`
(or taking the same lock), and never drop raw schemas while a load is in flight.
`dags/tests/test_ingest_serialization.py` enforces both the configuration and the
lock behaviour:

```bash
docker exec airflow-worker python /opt/airflow/dags/tests/test_ingest_serialization.py
```

Case `1d` of that suite pins the timeout the pipeline's blocking
`TriggerDagRunOperator` (`ingest`, `transform`, `serve`) polls the child run's
state with: `airflow-worker` carries
`AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT: "120"` in `airflow/compose.yaml`, where
Airflow's default is 5 s per attempt with 5 attempts and 1/3/7/15 s waits (~56 s
total). A task-level retry is **not** the fix: on Airflow 3.3 a retried
`TriggerDagRunOperator` builds a NEW child run id from `utcnow()` and would start
a second `grocery_ingest_api` run (deterministic `trigger_run_id` does not help —
the 409 fails or skips the task; `reset_dag_run` would clear a child that is still
in flight). Measured 2026-12-31 (t_4a327f5d): the 07:00 `ingest` state poll died on
`API_SERVER_ERROR ... ReadTimeout` during an 84.9 s postgres fsync stall while the
child ingest run went on to succeed, and `transform`/`serve` were skipped.

On 2026-09-21 this was the last step between the dev slot and a green run: the raw
layer held 1,136,360 foreign `transactions` (local source: 98,477) and 1,695,504
foreign `transaction_items` (local: 571,932), plus 49x `transport.loads` — the
invariant fired on 17 of 27 readable relations and the pipeline could not pass until
the layer was dropped (t_7c88f2f9).

The staging and `mart*` schemas are rebuilt by `grocery_dbt` too; if an excess was
ever *aggregated* into a mart, drop those schemas as well rather than trusting an
incremental re-run of the transform.

## The DAG bundle: only tracked files, attributed to the file that declares them (t_e6b60a6b)

`/opt/airflow/dags` is a bind mount of `airflow/dags`, and the DagBag parses every
`*.py` under it that `.airflowignore` does not prune. Two consequences, both silent,
both capable of making a green pipeline run the wrong code:

**1. A stale copy wins the parse.** A probe that leaves a copy of a DAG file behind —
the `_t_<task>` directories under `dags/` are that pattern — registers the same
`dag_id` from a second path, and Airflow hands the id to whichever file it parses
last, with no error. Measured CT107 2026-10-25: a fix was deployed to the tracked
`grocery_ingest_api.py` and the DAG triggered; the worker log said

```
"event":"Filling up the DagBag from /opt/airflow/dags/_t_b332c9f7/grocery_ingest_api.py"
```

a four-week-old, 164 KB copy. The run executed that code, reported success, and the
fix under test never ran. `git log`, `git status` on tracked files, dbt and the
ingest's own reconciliation are all blind to it: the copy is untracked and lives
under the DAG mount, so the only signal is that one log line.

**2. A parsed file that *loads* a DAG adopts it.** Airflow 3 attributes a DAG to the
file whose import **constructed** it, so a parsed test script that execs a DAG module
by path becomes that DAG's owner. Measured the same day, before the ignore list was
fixed:

```
dag_id=grocery_ingest_api   fileloc=/opt/airflow/dags/tests/test_schema_drift.py
```

The tasks were the right ones, but the parse path in every log line, the code view
and the `dag_code` snapshot all named a test file — the exact signal an operator
reads to answer "did my deploy take?".

Both shapes are gated — run from the repo root (the checkout, or the slot's deployed tree):

```bash
python3 airflow/dags/tools/check_dag_registry.py            # static, no Airflow
python3 airflow/dags/tools/check_dag_registry.py --airflow  # + dag.fileloc per dag_id
docker exec airflow-worker python /opt/airflow/dags/tests/test_dag_registry_guard.py   # 20 cases
```

`full-cycle.sh` phase_verify (8a-v) fails a cycle on either finding, and fails it when
the live DagBag cannot be read at all (exit 3 — that certifies nothing). Exit 1 names
the path, the `dag_id` and the tracked file it collides with; untracked files that name
a live `dag_id` without building a DAG are reported as `MENTION` and only promoted to a
defect by `--strict`.

Repair for a copy — `mv`, never `rm` (the copy is the evidence). On the slot (CT107), from
the deployed tree's root:

```bash
mv airflow/dags/_t_b332c9f7 /tmp/retired_dags_$(date +%s)/
docker exec airflow-scheduler airflow dags reserialize   # makes dag.fileloc current
```

`.airflowignore` holds the ignore list; Airflow 3 reads it as **glob** patterns
(`[core] dag_ignore_file_syntax` defaults to glob — a pattern with no separator matches
the basename at any depth, and naming a directory prunes the subtree). `tests/` and
`tools/` are pruned there because they are not DAG files and pruning them is what stops
a test script from adopting the DAG it loads.

Rule: keep probe copies **outside** `airflow/dags` (e.g. `/tmp/probe_dags/`), and if one
is found under it, retire it before believing any deploy. A deploy that "changed
nothing" is usually this.

## Read order: a referencing route is read before the route it references

`grocery_ingest_api` runs one task per route, four at a time, so **the order the
routes are read in is a property of the raw layer**, not an implementation
detail. Every read is a point-in-time snapshot of a live source, and a row can
only carry a foreign key whose parent was already committed when that route was
read. Read a child route *after* its parent and it can pick up a generator tick
the parent's window had already closed over: the events land, the orders never
do, and the staging `relationships` test fails the pipeline on a healthy ingest.

`REFERENCING_ROUTES` in `dags/grocery_ingest_api.py` declares that order as task
dependencies — the child finishes reading, then the route it references starts.
The list is exactly the cross-route FK edges the dbt suite asserts (master data
included): the `relationships` tests in
`dbt/grocery/models/staging/staging.yml`, plus one edge that has to be asserted by
a singular test instead — `pos_loyalty_members → pos_customers`, where a
`relationships` test is vacuous on a slot whose source predates the dimension, so
`tests/assert_customer_households_resolve.sql` carries it.
`dags/tests/test_load_order.py` fails when the list and the suite drift apart, so
a new FK test cannot pass without its read order being declared; the singular-test
edge is credited through that suite's `SINGULAR_TEST_EDGES` and its check 1g
holds the credit to the test that earns it. Airflow dependencies are
transitive: `pos_return_items → pos_transaction_items → pos_transactions` needs
only the two adjacent edges.

**The retention registry is the second source of truth for this list** (t_98eca7f2).
The raw layer has no constraints, so `apply_retention.RAW_FK_EDGES` (23 edges) is
the only statement of which child/parent pairs the nightly prune must respect — and
an edge the ingest leaves unordered is a source-valid child the prune then deletes.
So `grocery_ingest_api` now refuses to import unless every cross-route registry edge
has a path through `REFERENCING_ROUTES`, and `test_load_order.py` 2e/2f assert the
same against the built DAG. One edge is declared that no dbt test can cover:
`inv_receipts → transport_loads`. `stg_inv_receipts` drops `load_id` on purpose, so
the credit comes from the registry's own `EDGES_WITHOUT_DBT_TEST` reason (check 1h)
and is refused the moment dbt gains the test. Measured before the fix on test/107:
9 of 9 runs read the loads *before* the receipts — the wrong side — and one
generator tick was enough to leave 3 receipts naming loads raw did not hold.

Reading the child first is what makes the FK hold, and it holds in one direction
only: the parent's window then ends *after* everything the child could have
seen, and its start is either `MAX(watermark)` in raw — above which every row it
has not loaded necessarily sits — or, for a `full` reload, a fresh mirror of the
source. The opposite skew (a parent whose child has not arrived yet) is the
benign direction: the next run delivers the child, and nothing asserts on it.

### The read *cut*: the parent's window ends where its children's reads ended

Ending "after everything the child could have seen" is not enough on its own. It
leaves the parent's window bounded by its own task start, so the foreign key holds
by an accident of scheduling — the parent happened to start later — and nothing in
the DAG says it has to. It also reads *past* what its children saw, which is the
wrong side for the reverse invariant on the same pair:
`assert_online_orders_reconcile` asserts that a completed order has its final
lifecycle event.

So each route returns the instant its own read ended — its window end for an
incremental load (rows newer than that are filtered out even though they were
physically read), its last read for a whole-table one — and a referenced route
takes the **latest** of its referencing routes' reads as the end of its own window
(`cut_from` in `ingest_table`, wired from the same edge list). Latest, not
earliest: the earliest child's end leaves the events route — now a windowed load
but a `full` one until t_5a16129f, so the last to finish reading — reading past
the orders window, measured as 29 orphan events on the dev slot. With the latest,
a referenced route covers everything that referenced it, so every event's parent
is inside the parent's window and an order's state is read no later than the
events route read. A route nothing references keeps its own task start, unchanged,
and a `full` route ignores the cut — it reads the whole table, so it already
covers any cut its children can report.

Two exceptions, both needed by the same route:

* `online_orders` is an **as-of** route (`AS_OF_ROUTES`), because its rows mutate
  after insert — see the next section. It takes the cut of the one route that
  shares its clock when the row changes (`online_order_events`), not the latest of
  its children's cuts.
* `online_order_events` is **incremental** since t_5a16129f (it used to be the
  full reload in the table below), which is what makes the pair's shared instant
  an instant rather than "the last moment the events route happened to read".

Measured on the dev slot, 2026-09-21 (30 s generator ticks), before the order
existed:

| route | read window | note |
|-------|-------------|------|
| `online_orders` | 14:00:05.98 → 14:00:10.27 | incremental; window ends at its own task start |
| `online_order_events` | 14:00:09.72 → 14:00:28.90 | **full** reload; no window, pages past its own start |

The events route started 3.7 s after the orders route and reloaded 145k rows over
19 s, so it read the 14:00:13 and 14:00:27 ticks that the orders window — closed
at 14:00:05.98 — could no longer see. 8 staged events with no staged order (10 at
20:04:13.717 on the test slot's fresh seed, which is how t_7e427ee6 was filed).
A tick landing between two reads is not rare: the interval is 30 s and a full
reload of that route takes ~19 s.

To check the whole FK set by hand (staging vs staging, no source needed):

```sql
select count(*) as orphan_events from staging.stg_online_order_events e
 where not exists (select 1 from staging.stg_online_orders o where o.order_id = e.order_id);
```

### The as-of bound: a route whose rows mutate (t_5a16129f)

One pair needs a third thing on top of the read order and the cut, because its rows
**mutate after they are inserted**. An online order's `status` moves long after its
`created_at` (placed → confirmed → picking → ready → completed, each with an event),
so there are two clocks and the insert clock can carry only one of them:

* it cannot see a state change. A window anchored on `created_at` never re-reads a
  row the watermark has passed, so an order loaded as `placed` keeps that status in
  raw forever. Nothing asserted on it — the reconcile test looks for completed
  orders, not stale ones — and the events route being a FULL reload hid it, because
  the pair was as fresh as the last full read of it.
* it cannot be bounded safely. **This is the completion residual t_7e427ee6 filed
  and this card closes.** With the window ending at the events route's read instant
  but anchored on `created_at`, an order that completes *while the orders route is
  being read* is still inside the window (it was created long before it completed)
  and lands as `status='completed'` while its terminal event, inserted after that
  instant, is not read until the next run. `assert_online_orders_reconcile` catches
  exactly that. On the test slot's 2026-09-21T21:22:29Z fresh seed it failed with 5
  rows while the FK test passed; the next events read healed it, which is what made
  it look like a flake. The window grows with the read, so the residual does too:
  worst on a fresh seed (a 30-day window), invisible on a narrow delta.

**The fix.** All three routes of the cluster are windowed now and all three windows
end at the *same instant* — the instant `online_order_events` read to:

| route | window | end bound |
|-------|--------|-----------|
| `online_order_events` | `[MAX(created_at) in raw, its own task start]` | the `cut` it hands to the other two |
| `online_order_items` | `[MAX(created_at) in raw, that same instant]` | **snapshot-bound** (`SNAPSHOT_BOUND_ROUTES`): not its own task start |
| `online_orders` | `[MAX(updated_at) in raw, that same instant]` | **as-of** (`AS_OF_ROUTES`): not its own task start, and not the latest of its children's cuts |

The items row is not decoration. Bounding only the orders route closed the
completion residual but left the other edge of the same cluster accidental: the
items route ended at its own task start, seconds *later*, and an order inserted in
that gap — the same transaction inserts the item that references it — is inside the
items window and outside the orders window. The item loads, its order does not, and
no later run re-reads it (an insert clock does not look back). It held on the dev
slot by accident of task creation order, which is the "by accident of scheduling"
t_7e427ee6's own comment rejects. Declaring it makes the read order
`events → items → orders` and the instant shared by construction. Delaying an item
past the instant is safe where delaying a state change is not: `created_at` is
immutable and monotone, so the item is read by the next run — its insert clock is
above the next watermark.

`online_order_events` is incremental since t_5a16129f (it used to be the full
reload above): the source route gained `created_after`/`created_before` on
`online.order_events.created_at` and returns the column (verisim `e9bd295`, card
t_51bbc12e). That is what makes the pair's shared instant an instant — a `full`
route ignores the cut and reports its last read instead.

`online_orders` is declared in `AS_OF_ROUTES`: it is read as of the instant
`online_order_events` read to, on an end bound named for the clock that moves when
the row does (`updated_before`). The clock is the child's own for the same row —
the generator writes a status change and the event that explains it in **one
transaction**, so `updated_at == MAX(order_events.created_at)` per order (0
differing of 39243 on the dev slot 2026-09-21; verisim `80b3e0f` guards it
source-side). That equality is what makes the bound safe: no order is loaded ahead
of the event that explains it.

The lower bound has to move with the upper one. Excluding a row for having moved
after the bound while water-marking on `created_at` would make it *lost*, not
delayed: its `created_at` is below the next insert-clock watermark, so no later run
would reach it. On the state clock it is delayed by exactly one run.

**Measured on the dev slot, 2026-09-21** (source read-only probe, at the instant a
run's pair ended at — `manual_t_5a16129f_r2`, 22:32:04Z):

| reader | order-loads as `completed` whose terminal event is stamped after the instant |
|---|---|
| created-clock window (before) | **77** at that instant; **260475** summed over 155 sampled read ends (30-day window) |
| state-bounded window (after) | **0** at that instant; **0** over the same 155 |

and the same run's windows, from the task logs:

| run | `online_order_events` | `online_order_items` | `online_orders` |
|---|---|---|---|
| first run after the change (raw has no `created_at`/`updated_at` yet → the transition fallback, WARNING, column ALTERed in) | 188249 rows, window `now-365d → 22:30:40.726142Z` | — (that run predates the items bound) | 38740 rows, window `now-365d → 22:30:40.726142Z` (its end = the events route's instant) |
| next run (steady state) | **828 rows**, `18:30:10-04:00 → 22:32:04.405018Z` | — | **545 rows**, `18:30:10-04:00 → 22:32:04.405018Z` |
| with the items bound in place (`_r3`) | 10114 rows, `18:31:41-04:00 → 22:55:55.217477Z` | 44682 rows, `18:31:41-04:00 → 22:55:55.217477Z` | 4457 rows, `18:31:41-04:00 → 22:55:55.217477Z` |
| the run after that (`_r4`) | 361 rows, `18:55:51-04:00 → 22:56:40.620225Z` | 1723 rows, `18:55:51-04:00 → 22:56:40.620225Z` | 258 rows, `18:55:51-04:00 → 22:56:40.620225Z` |

Every run reconciled exactly (distinct keys landed == the source's advertised
total), all three windows of a run end at the same instant to the microsecond, and
afterwards `raw_online` had 0 completed orders without a final event, 0 items whose
order is missing and 0 events whose order is missing (staging agrees — that is the
`dbt` layer's FK and reconcile tests, by hand).

Two guards worth knowing about:

* an as-of route — and a snapshot-bound one — **refuses to load** when the route
  whose instant it ends at returned no read cut, instead of falling back to its own
  task start. The fallback is what the residual was, and what the orphan-item hole
  was; a run that cannot bound the rows it loads is a failed run, not a degraded one.
* `dags/tests/test_load_order.py` 5a–5f/6a–6d and
  `dags/tests/test_incremental_watermarks.py` 6a–6f fail if the declaration,
  `TABLE_CONFIGS`, the read order and the DAG wiring drift apart — including a
  provider that stops being windowed, which would silently end the cluster at two
  different instants again.

To check the residual by hand at any instant B (source, read-only):

```sql
-- orders that completed AFTER B, as the reader bounded at B sees them
select o.order_id from online.orders o
 where o.updated_at <= '2026-09-21T22:32:04.405018+00:00'::timestamptz
   and o.status = 'completed'
   and (select max(e.created_at) from online.order_events e
         where e.order_id = o.order_id
           and e.event_type in ('picked_up', 'delivered'))
       > '2026-09-21T22:32:04.405018+00:00'::timestamptz;
-- 0 rows: every completed order in the window has its terminal event inside it.
-- Swap `updated_at` for `created_at` above and the same query returns rows —
-- that is the residual, and it is what this pair used to load.
```

The other edge of the cluster, checked the same way — an item loaded against an
order the same instant's window did not carry:

```sql
-- raw items whose order is absent, after any run
select count(*) from raw_online.order_items i
 where not exists (select 1 from raw_online.orders o where o.order_id = i.order_id);
-- 0: the order the item references is inside the orders window, because the item
-- is inside the events window that both the orders window and this one end at.
```

### The tail the as-of bound EXCLUDES (t_e20c65d8)

An as-of bound is an exclusion on a clock that keeps moving, and that has a second
consequence the table above does not show: an order whose status ticks *after* the
shared instant is filtered out of the parent load, while the children already
written against it — its earlier events, its items, its stockout rows — were read
before that instant and are in raw. The FK then dangles in the EDW until the next
run re-reads the order, and the EDW is judged at rest, between the ingest and the
dbt suite.

Measured on CT107, 2026-10-25, first load of a fresh `raw_online` (DAG run
`manual__2026-10-25T19:18:49.878145+00:00`):

| | |
|---|---|
| shared instant (`online_order_events` read instant) | `2026-10-25T19:18:53.753696Z` |
| order 6380 `e653efce-4819-48f2-a000-0b8e33e5a038` `updated_at` | `2026-10-25T19:19:23.518891Z` (**+30s**) |
| that order's child rows in raw | 2 `order_events`, 2 `order_items`, 13 `inv.stockout_events` |
| that order's row in raw | **absent** |

The task reported success (its own window reconciled exactly: 6389 distinct rows
landed of 6389 advertised) and three staging `relationships` tests went red. It is
not a paging defect — the log shows the whole last window returned in one request —
and the row is placed 18 minutes before the fetch, so it is not a window edge
either. It is the state bound doing exactly what it says.

**The fix.** The bound stays (it is what keeps `assert_online_orders_reconcile`
green) and the excluded tail is loaded immediately after the load, by
`_repair_as_of_gap`, in this order:

1. the as-of route from the shared instant to **no upper bound at all** on its
   state clock (`[instant, ∞)`). Any finite end re-creates the same exclusion one
   instant later, so there is none: every order whose state has moved since the
   instant lands, which is exactly the set the loaded children can reference;
2. the child that shares the state clock (`online_order_events`) from the same
   instant to an instant captured **after** (1). Because a status change and its
   event are written in one transaction, an order (1) loaded as `completed` has its
   terminal event below that bound, so the reconcile invariant survives; the bound
   is on an insert clock, so a row above it is delayed to the next run, not lost.

Afterwards the run measures the claim instead of assuming it:
`_assert_as_of_children_resolve` walks `AS_OF_CHILD_KEYS` (the three FK edges into
`online_orders`, on the columns raw really holds — `online_order_id` for the
stockout feed) and **fails the task** when any child row still names a parent raw
does not hold. That is the check that would have caught the run above.

Trade this accepts, stated because it is a real one: after the repair raw holds a
few orders whose state is seconds NEWER than the shared instant. A foreign key that
resolves is worth one order's state being ahead of its neighbours'; the reverse —
an exact bound and a dangling child — is the red suite this card was.

Same check by hand, after any run:

```sql
-- child rows naming an order raw does not hold: 0 expected
select 'order_items' as child, count(*) from raw_online.order_items i
  where not exists (select 1 from raw_online.orders o where o.order_id = i.order_id)
union all
select 'order_events', count(*) from raw_online.order_events e
  where not exists (select 1 from raw_online.orders o where o.order_id = e.order_id)
union all
select 'stockout_events', count(*) from raw_inv.stockout_events s
  where s.online_order_id is not null
    and not exists (select 1 from raw_online.orders o where o.order_id = s.online_order_id);
```

The insert-clock routes do not need this: their bound is on an immutable column, and
the row it excludes has no children either — the item and its order are inserted by
the same transaction, so an excluded order is excluded together with everything that
references it.

### The support ingest cannot delta on a clock no loaded row carries (t_3c8e4bdd)

An `incremental` entry's lower bound is `MAX(<clock>)` in the raw table, and two
data states make that bound uncomputable — both of them transitions, not errors:

* the clock COLUMN is absent (the table was loaded before the source served it);
* the column is present and **every loaded row is NULL** — a table loaded by a
  build whose route did not serve the clock, then promoted to `incremental`, so
  `_detect_schema_drift` ALTERed the column in as a typed NULL and every
  pre-promotion row kept it.

Both take one branch: a WARNING naming the row count and the clock, then a
whole-table read (`DELETE` + full page — exactly what the `full` strategy does),
which fills the clock and makes the NEXT run a delta. The quiet alternative is
ruled out on purpose: an absent `created_after` is an unbounded read *reported as
a delta*, so the run would look clean while it re-read the world every time.

The all-NULL state raised a `RuntimeError` until t_3c8e4bdd, and that is
unhealable — the delta branch is the only branch an incremental entry takes, so
no incremental route could load and the run could not end green. Measured on dev
CT106 on 2026-12-07, the first run of this DAG on that slot
(`manual_t_e2095aa8_ingest`, 15 tasks) — read from its own `task_instance` rows,
because the shape matters:

| task | state | try_number |
|---|---|---|
| `ingest_raw_support.support_tickets` | failed | 2 |
| `ingest_raw_voice.voice_calls` | failed | 2 |
| `ingest_raw_chat.chat_messages` | failed | 2 |
| `ingest_raw_chat.chat_sessions` | upstream_failed | 0 (never ran — behind `chat_messages`) |
| `ingest_raw_survey.survey_surveys` | failed | 2 |
| `ingest_raw_training.training_assignments` | failed | 2 |
| `verify_raw_vs_source` | failed | 2 (it ran; it did not upstream-fail) |

Five of the incremental routes failed on both attempts, `chat_sessions` was
`upstream_failed` at try 0, and `verify_raw_vs_source` — the `all_done` leaf —
failed on its own results. All six incremental routes are affected; none is
green. The `full` routes read AFTER the incremental route they reference
(`child >> parent`), so 3 of the 8 succeeded and the 5 whose child failed were
`upstream_failed` as well. No operator window is needed to escape it now; the
`start_dt`/`end_dt` full-reload recipe above performs the same read.

`dags/tests/test_support_ingest_transition.py` pins the BRANCH, not the message:
delta off, the table deleted first, and the pager called with no
`created_after`/`updated_after`; then the next run deltas on the clock it just
filled. It stubs airflow/psycopg2, so it runs on the host as well as in the
worker:

```bash
python3 airflow/dags/tests/test_support_ingest_transition.py
docker exec airflow-worker python /opt/airflow/dags/tests/test_support_ingest_transition.py
```

### The support read cut is the route's read END, not its task start (t_b3f4b7b8)

`support_ingest_api`'s `cut_from` contract is the one the grocery DAG documents
above: a referenced route's delta window ENDS at the latest read cut of the routes
that reference it, so both sides of every foreign key are judged at one instant.
What each route REPORTED as its cut used to be `extracted_at` — the task-start
`datetime.now()` — which precedes the first page query: a `full` route's page 1
runs its `COUNT(*)` over the ~3.5M-row ticket table first (~20 s) and its keyset
walk then returns rows committed after that. `support_tickets` (incremental)
windowed to `max(cut_from children)` = the TASK START of
`support_ticket_comments` / `support_ticket_actions`, so a ticket created in that
~22 s gap was excluded from the parent while a child page carried its rows.

Measured on test/107, `manual_t_2d275635_ingest_20261230T1228Z` (2026-12-30
07:25–07:47 EST, verisim-support 1.3.21): `support_ticket_actions` task started
07:36:20.502 EST and reported cut `2026-12-30T12:36:20.814839+00:00`; ticket
`e2c651d2-…` and its two actions were inserted 22 s later (07:36:43.068 EST);
`support_tickets` ran `created_before=12:36:20.814839+00:00`; `raw_support.ticket_actions`
held 2 orphan rows, `dbt_test_staging` FAILED on
`relationships_stg_support_ticket_actions_ticket_id__ticket_id__ref_stg_support_tickets_`.

The cut is now captured after the route's LAST page response (`read_end` in
`ingest_table`), never at task start. The read END is the sound upper bound on
the rows a load landed — page 1 is not the newest page when the walk pages by a
backdated business clock (`created_dt`), so a row inserted while the walk runs
can be served on a later page with a later insert clock — and it is always after
the first-page query. The delta's own window bound (`window_end`, sent as
`created_before`/`updated_before`) is unchanged: a window bound is not a read
instant (t_53815d68). A `cut_from` route whose children returned no cut now warns
instead of silently falling back to its own task start.

Proved by `dags/tests/test_support_ingest_transition.py` (four checks, each
failing on the pre-fix module: a slow page reports a cut later than `window_end`
and at/after the page it landed; a two-page walk is covered to its LAST page; a
parent's clock passes carry the child's reported cut; the no-cut fallback warns)
and live on test/107, `manual_t_b3f4b7b8_ingest_20261230T1826Z` (2026-12-30 13:25
EST): 15/15 tasks success, `verify_raw_vs_source` 14 tables reconciled,
`support_tickets`' `created_before`/`updated_before` = `18:25:22.775047+00:00` =
the `support_ticket_actions` cut (the actions' task-start bound it used before was
`18:25:11.409158+00:00`), orphan `raw_support.ticket_actions` rows = 0 and
`raw_support.ticket_comments` orphans = 0.

### The support pipeline's list is guarded the same way (t_e2095aa8)

`support_ingest_api.REFERENCING_ROUTES` is the same declaration for the support
stack, and it carried a comment claiming this repository's guard —
`dags/tests/test_support_load_order.py` — had it. That file existed in no commit,
so the comment WAS the guard, and the list had already drifted: five
`relationships` edges asserted by
`dbt/support/models/staging/staging.yml` had no declaring entry
(`ticket_comments → hr_employees`, `ticket_actions → hr_employees`,
`chat_sessions → hr_employees`, `chat_messages → hr_employees`,
`hr_employees → hr_locations`), and one declared edge
(`survey_surveys → hr_employees`) had no test behind it. An undeclared edge is
ordered by task-creation luck: the child can be read after the employee it cites,
and the orphan surfaces later as a `relationships_*` staging failure that reads
like bad source data.

The list now declares all 19 edges and the guard exists:

```
docker exec airflow-worker python /opt/airflow/dags/tests/test_support_load_order.py
```

It is `dags/tests/test_load_order.py`'s shape, adapted to a project with one
staging yml and no as-of/snapshot cluster: **1a** every cross-model FK edge maps
onto two ingest routes (an unmapped edge is reported, not dropped from coverage);
**1b/1c** the yml and the declaration agree in BOTH directions; **1d–1f**
duplicates, unknown routes, self-references; **2a–2d** every route is a DAG task,
every declared pair is wired child-before-parent and never the reverse, and the
graph is acyclic; **3a–3c** every referenced route takes exactly its children's
read cut (`cut_from`), every cut provider is upstream of the route that uses it,
and a route nothing references carries no cut; **4a/4b** the DAG comment still
names this suite and the file it names is this one — the promise and the guard
checked as one object, which is the defect this card was filed for; **5a–5d** the
run-state shape (the grocery suite's 7a–7d): `verify_raw_vs_source` is the DAG's
only leaf, it keeps `trigger_rule="all_done"`, every ingest route feeds it, and the
leaf still runs the guarded callable — Airflow 3 derives a run's state from its
leaf task instances, so a failed load cannot leave the run green.

Two `survey.surveys` edges are credited from the SOURCE schema (check 1g)
instead of from a `relationships` test: `stg_support_surveys` projects
`customer_id` and `agent_id`, both real FKs at verisim
`support/generator/schema.sql:234-235`, but the model's yml documents neither
column and so tests neither. An entry is refused as soon as the yml gains the
test or the model stops aliasing the column, so the credit cannot become a
standing exemption (grocery's `SINGULAR_TEST_EDGES` is the same shape).

Unlike the grocery suite there is no retention-registry coverage (1h/2e/2f) —
`apply_retention.RAW_FK_EDGES` is grocery-only. The run-state checks are **not**
deferred to another file: they are 5a–5d right here. The file a reader might
expect to own them, `dags/tests/test_support_ingest_contract.py`, asserts registry
claims only — no test there touches the verify task — so 5a–5d are the only
place that shape is pinned.

Both suites add the dags root to `sys.path` themselves: Airflow's own processes
get the bundle, but `python /opt/airflow/dags/tests/<suite>.py` puts only the
`tests/` directory on the path and the DAG module's `from pipeline_dag import
build_dag` then fails with `ModuleNotFoundError` (measured on CT106, 2026-12-07,
including the documented invocation of `test_load_order.py`).

## Incremental loads, and forcing a full reload

`TABLE_CONFIGS` gives every table one of two strategies. `full` TRUNCATEs the raw
table and re-reads everything the source holds; `incremental` fetches the window
`[MAX(watermark_col) in raw, now]` — widened by a per-table lookback where that
window cannot be cut on the watermark's own clock (`INCREMENTAL_LOOKBACK_DAYS`: three
entries today, all of them the *backdating* shape the next section explains; the other
reason a window cannot reach a row — a route whose bound parameter filters another
clock — has no entry left, because the three vendor inventory feeds were cured at the
source instead, see below) — and upserts it.

The trade-off, stated because it is not free: **a full reload heals any past gap on
every run, an incremental load does not — a delta that was missed stays missed**
until someone forces the whole history back in. That is affordable only where the
watermark column is monotone in insert order and immutable afterwards, and each
switch is justified against the source's own write pattern in a comment on its
`TABLE_CONFIGS` entry (read the generator, don't assume).

### Backdated date columns need the insert clock (t_b474c79e, t_886f7d67)

Six tables used to watermark on a date column the source's generator **backdates**,
which is the one property a watermark column must not have: a batch is INSERTed at
tick time while most of its rows are dated in the past, so a `[MAX(<date column>),
now]` window can never see the rows a later batch backdates below the watermark.
The loss is permanent and silent — the run reconciliation only knows the *requested
window's* advertised total (a row that never entered a window was never advertised),
and `verify_raw_vs_source` fails on excess only.

| table | date column it used to watermark on | why that column is backdated |
|---|---|---|
| `pos_returns`, `pos_return_items` | `return_dt` | `return_dt = txn_dt + randint(2, 21)` days, clamped to the tick, for transactions aged 2-14 days |
| `pos_transactions`, `pos_transaction_items` | `transaction_dt` | the backfill replays a day hour by hour (`main.py` calls `pos.generate_pos_transactions(..., sim_dt=hour boundary)`), so a whole hour's batch is the hour it belongs to, not the moment it was written |
| `online_orders`, `online_order_items` | `placed_dt` | same replay: `online.generate_online_orders(..., sim_dt)` writes `placed_dt = sim_dt` |

All six took `created_after` / `created_before` on the source and watermark on
`created_at` — the insert clock, `DEFAULT NOW()`, written by the same statement as
the row, so it is monotone in insert order and immutable. The two item routes have
no timestamp of their own and join the header's clock (`pos.transactions.created_at`,
`online.orders.created_at`); `online.order_items` has no `created_at` column of its
own either, which is why the routes gained it in the payload rather than in the
table. `start_dt`/`end_dt` still filter the date columns on every one of these
routes, unchanged in meaning.

**One of the six has since moved again, for a different reason:** `online_orders`
is on the *state* clock (`updated_at`) since t_5a16129f, because its `status` moves
long after the row is written and a pair whose two sides are judged at one instant
cannot be bounded on the insert clock. That is a different defect from the
backdating one above; see "The as-of bound" earlier in this file. `online_order_items`
stays on the insert clock — a line has no state to be as-of.

Measured cases, both on the dev slot:

- the source's `2026-09-21T07:08:27Z` returns batch (80 returns / 109 lines, whose
  `return_dt` reached back to 2026-08-24): the old `[MAX(return_dt), now]` window
  reached **53/80 returns and 74/109 lines**; the `created_at` window **80/80 and
  109/109**, with `total` matching SQL exactly.
- a POS gap-fill (the backfill replaying the early hours of 2026-09-21): 10
  transactions — `transaction_dt` 00:00/01:00/02:00, `created_at` 03:19:17 and
  03:50:34 — sat at-or-below raw's own `MAX(transaction_dt)`
  (`2026-09-21T03:24:18.390145-04`) out of 95031 source rows against raw's 95009,
  with 129 of the 550069 transaction lines. Those rows were **already** below the
  watermark, i.e. beyond any `created_at` window that starts at raw's own
  `MAX(created_at)` as well — the insert clock prices the *delta*, it does not
  reach backwards. They were healed with a one-off `full` run on the two entries
  before the switch (`full` TRUNCATEs and re-reads the relation, so the result is
  an exact mirror), verified key-for-key: 95031 of 95031 transactions, md5 over
  the sorted key list identical on both sides, 0 missing / 0 stale. One of the 10
  (`837b2ab3-8ccd-4ebc-88ad-cf93dfed8ce2`) was the live dbt WARN
  `relationships_stg_pos_loyalty_point_transactions...` — the loyalty-point row is
  on the insert clock and had loaded fine; the transaction it references had not.

Three things to know before copying this shape onto another table:

- **`created_at` is the watermark, not the only window.** `start_dt`/`end_dt` still
  bound the date columns on these routes. A *params-driven* run (the full-reload
  recipe below) reads the hardcoded `params_conf["start_dt"]/["end_dt"]` keys and
  applies those values to `created_after`/`created_before` now — harmless for
  `2000-01-01 → 2100-01-01`, which covers every row that exists, but no longer a
  `return_dt`/`transaction_dt` window. A narrow historical window on the date
  column is a `full`-strategy load, not a params run of these entries.
- **Adopting a new watermark column takes two runs.** The column reaches the raw
  table only with the load that carries it (`_detect_schema_drift` auto-ALTERs a new
  payload column in as TEXT), so the *first* load has no watermark to read:
  `ingest_table` falls back to the last `INCREMENTAL_FALLBACK_DAYS` (365) days and
  logs a WARNING naming the column. That is complete only if the table's whole
  history sits inside the horizon — true for these six (every row of all of them is
  an insert of the current day on the dev dataset), and verified key-for-key against
  the source rather than by row count, because neither the run's reconciliation nor
  `verify_raw_vs_source` can see a row that never entered the window. A table whose
  history is older than the horizon owes the param-driven full reload below. The
  transition is per entry: `pos_return_items` took it in t_b474c79e, the online pair
  took it in t_886f7d67, and the POS pair did *not*, because the gap heal that
  preceded their switch was itself a load of the new payload and delivered the
  column.
- **A gap that is already below the watermark is not healed by the switch.** The
  insert clock makes the delta exact from the moment it is adopted; it cannot reach
  rows that landed under an older watermark. Measure key-for-key against the source
  before switching (the run may take longer than one ingest cycle), and heal with the
  recipe below or a one-off `full` run on that entry.

The bounded reach-back that `pos_returns` and `pos_return_items` used between
t_4788529f and t_b474c79e (21 days of `return_dt` — the generator's own maximum
offset) is still implemented and tested, and three tables are registered on it today:
`timeclock_events`, `inv_stockout_events` and `inv_sku_demand_daily`, the routes left
whose watermark is a backdating date column with no insert clock on the route (see the
next subsection). Register a table there rather than inventing a second mechanism if
another such route turns up.

`dags/tests/test_incremental_watermarks.py` pins all of it: all eight incremental
routes on the insert clock with the right bound names (the five POS/online ones, plus
the three vendor inventory feeds whose routes gained `created_after`/`created_before` in
verisim `13cf437`), the three reach-back registrations (`timeclock_events`,
`inv_stockout_events`, `inv_sku_demand_daily` — each with its source insert clock
declared, and the reach covering the source's own span of the watermark column), the
transition fallback (with its WARNING), the param window landing on the `created_at`
bounds with its start raised to the retention floor, the floor itself on both arms (a
stale watermark clamps to `now − grocery_retention_raw_days` and the load says so; a
fresh one goes through untouched and silently) and the reach-vs-retention relation
(every reach is longer than the retention window, so the floor — not the reach — sets
the fetch start; the reach is kept for the stranded-row band and the source's span),
the reach guard's decision table and its wiring, and — against the
running source — that all eight routes really declare `created_after`/`created_before`
*and* really filter on them (FastAPI ignores an unknown query parameter *silently*,
so a config naming a bound the route does not implement reads as a windowed fetch
while returning the whole table — the failure mode `online_order_items` spent a run
on, and the one the three vendor feeds had until `13cf437`; the filter check compares
the route's `total` for a one-batch window against the
source's own SQL count for it):

```bash
docker exec airflow-worker python /opt/airflow/dags/tests/test_incremental_watermarks.py
```

### The route still without an insert clock: `/grocery/timeclock/events` (t_64da90fb)

`timeclock.events.event_dt` is business time — the simulated instant a punch belongs
to — and the source writes rows *below* the newest row on it in two ways that are
both legitimate:

* realtime: `generate_events()` stamps each tick's rows with
  `simulation_dt.replace(minute=random.randint(0, 59))`, so a row written at 00:58
  can carry 00:05 — below a watermark another employee's 00:58 row has already set;
* any late write: a re-generated employee-day (the backfill's `generate_day_events`
  for a past day) or a pair completed after the fact is stamped with that day's
  timestamps, not with the moment it was written.

So this entry is the one that carries a reach-back: **365 days**, the DAG's own
history horizon (`INCREMENTAL_FALLBACK_DAYS`, and the width the documented full
reload uses). The deepest a row can be backdated is the oldest day the source can
re-write, which is bounded by how much history the source holds — a small static N
would rot as a deployment ages. It is cheap for this table specifically: the whole
history is ~11k rows and the window walk takes 2 requests (measured on dev 106: the
run before the change fetched 3 rows in 1 request, the run after fetched 11008 rows
in 2, ~1 s of the task).

Measured while the loss was live on dev 106 (2026-09-30):

```
source timeclock.events   11008 rows      (min(event_dt) 2026-08-22, span 39.0d)
raw_timeclock.events      11006 rows      -> assert_timeclock_pairs PASS on BOTH sides
2 source-only keys: one employee-day, 2026-09-27 — clock_in 00:25 / clock_out 01:04,
created_at 18:16:35 the same evening, ~17h below a watermark that had passed 16:13.
```

Note what that says about the gates that existed: the run reconciliation only knows
the *requested window's* advertised total, `verify_raw_vs_source` fails on excess
only, and the dbt invariant is a *pairing* test — a matched pair that never landed
is invisible to all three. That is why the guard below counts rows against the
source rather than pairing:

* `_assert_no_stranded_rows` runs after every load of a registered table and fails
  it when the source holds a row with `event_dt < window_start` (below the reach)
  written before this run's reads ended (`created_at < window_end`) that raw does
  not hold. The insert-clock bound is what keeps a live source from false-alarming:
  a row written *during* the load belongs to the next run, whose window starts one
  watermark further on and whose reach still covers it. The failure names the rows
  and their insert times, because the remedies are a human's: a wider reach, the
  route's insert clock, or the full reload below.
* the reach is a heal, not a guarantee, and that is exactly what the guard is for: a
  source older than a year, or a re-pin that lowers the reach, fails the load loudly
  instead of leaving a silent shortfall.

The durable fix is the same switch the six tables above took, and it is verisim's
half: `timeclock.events.created_at` exists in the source table (`DEFAULT NOW()`,
written by the same statement as the row) but `/grocery/timeclock/events` neither
filters on nor returns it. The route's owner has offered
`created_after`/`created_before` + the payload column (verisim t_a965bdb0's card);
when it lands, this entry moves onto the insert clock and the reach comes back out.
Until then the reach is what makes a late write land at all.

### A route whose window is cut on a different clock (t_bfe3692b → t_70051ceb)

**Status: cured at the source on 2026-10-25.** Kept on the record because the shape
recurs and because these numbers are what justified the source change; the registration
it describes no longer exists.

The backdated tables above were fixed by moving the *watermark* onto the insert clock.
That is not sufficient on its own, and the vendor inventory feeds were the counterexample:
`inv.dsd_deliveries`, `inv.dsd_delivery_items` and `inv.short_ship_events` already
watermarked on `created_at` — an exact, immutable insert clock — but their routes' bound
parameters filtered a **business** column (`d.delivery_date` for both DSD routes,
`se.event_dt` for shorts), so the number computed from the watermark was read as a
business date. Serving `created_at` in the payload looked like the same thing as
filtering on it; it is not.

The loss that produces is silent and permanent. Measured on CT107 on 2026-10-25, the
state every slot is in the moment a reseed's ingest finishes (watermark
`2026-10-25T16:29:43-04:00`, 30-day backfill still writing):

```
window today..today   dsd_delivery_items 0     dsd_deliveries 0     short_ship_events 88
window 365 days back  dsd_delivery_items 207   dsd_deliveries 52    short_ship_events 2022

every row is above its own business date: 52/52 deliveries, 207/207 items,
2022/2022 shorts have created_at::date > business date (max lag 30/30/27 days)
```

So the unreached window was not narrow, it was empty of history: the 25 items and 216
shorts a run-1 full reload missed (the generator was still writing) could never be
fetched again, `verify_raw_vs_source` logged `ok` (it is one-sided — a shortfall is not
its failure condition), and the damage only showed downstream as 24 `empty_delivery`
failures in `assert_dsd_delivery_reconciles_with_items` and 78 credit memos pointing at
a `short_ship_id` raw did not hold. `t_bfe3692b` registered all three in
`INCREMENTAL_LOOKBACK_DAYS` with a 365-day reach measured on the FILTER clock, as the
compensating control: 207 / 52 / 2022 rows, one request each.

**The cure (verisim `13cf437`, t_70051ceb)** is the durable one: `created_after` /
`created_before` on the row's own insert clock — `d.created_at`, the ITEM's
`i.created_at`, `se.created_at` — additive to the business windows and applied in both
the count and the page query. `TABLE_CONFIGS` names that pair for all three now, the DAG
sends them no business-date bound at all, and the reach came out of
`INCREMENTAL_LOOKBACK_DAYS` together with its `BACKDATING_SOURCE_CLOCKS` and
`REACH_WINDOW_CLOCKS` declarations (they are cross-checked at DAG parse time, so they
have to move as a set). `dags/tests/test_incremental_watermarks.py` pins the config and
the retirement (1h/1i), the live filter (4c — it is the second, empty window in that
check that the old routes fail, because they accepted the pair and ignored it) and that
nothing is subtracted from the watermark any more (7o).

`inv_supplier_credit_memos` was never registered: its route filters
`m.created_at::date`, the same clock the table watermarks on, so its window is already
exact (measured: the today-only window returns all 746 rows, the same as a 365-day one).
Its remaining defect is a different one — the STATUS mutates — and needs an
`updated_after`/`updated_before` window, carded separately.

Two things the retired registration left behind, deliberately:

- `_assert_no_stranded_rows` still takes the clock the reach was subtracted on
  (`REACH_WINDOW_CLOCKS`, a source expression plus the raw column that carries it) and
  the load still passes it. Every entry left is a backdating one, so the two clocks
  coincide today — but measuring the wrong clock is exactly what made the guard report
  `ok` over the rows the reach could not carry (t_bfe3692b), and the pair form is the
  tested implementation for the next route of that shape (7l/7m drive it directly).
  4f runs every registered expression against the live source: a bare column name where
  the relation has none is a hard `UndefinedColumn` that fails the task, which is how
  the first run of that registration found it.
- the reach log line names the clock, so a mismatched registration says which shape it
  is: `reaching 365 day(s) back of the created_at watermark — window 2025-10-25T… →
  2026-10-25T… (the window is cut on delivery_date)`.

Three guards stay meaningful on a partial raw table, and none of them makes the
paragraphs above untrue:

- the run's own reconciliation fails a task whose *requested window* advertised
  more rows than landed (it cannot see a row that never entered the window);
- `verify_raw_vs_source` is one-sided on purpose — it fails on excess, so a source
  reseeded under a populated raw table is still loud, while a partial raw passes by
  construction. Nothing asserts that `raw_online.order_items` is a full mirror:
  `stg_online_order_items` and its `relationships_*` test only check uniqueness,
  not-null and FK direction (`assert_e2e_row_count_propagation` does not list it).
- for the tables registered in `INCREMENTAL_LOOKBACK_DAYS` the load itself asserts
  against the source that nothing sits below the reach it just read
  (`_assert_no_stranded_rows`, above) — the one direction the other two cannot see,
  and the only one that can be short by a *matched pair* while every count,
  invariant and dashboard agrees.

Force the whole history back into every incremental table in one run — upsert, no
TRUNCATE, so it heals missing rows without dropping rows the source no longer has:

```bash
docker exec airflow-apiserver airflow dags trigger grocery_ingest_api \
  --conf '{"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}'
```

**The parameter window is floored at the raw layer's retention window (t_dcc91646).**
`2000-01-01` becomes `now - grocery_retention_raw_days` (32), so "the whole history"
means *everything the policy keeps*, not everything the source holds — and that is the
point: history below the window is what `grocery_retention` deleted, and re-reading it
puts back child rows whose parents it deleted (measured: 806 of them, and the next load
refused). A window that lies ENTIRELY below the floor is refused rather than served as
an empty one:

```
[online_orders] the requested window (2026-10-01 → 2026-10-05) lies entirely below the
retention floor: raw keeps 32 day(s), so this load may not read below
2026-10-14T23:57:24+00:00. Widening the window is not possible from here — raise
`grocery_retention_raw_days` on this slot if that history is really needed (t_dcc91646).
```

So a deeper rebuild is two steps, in this order: raise the Variable (both the retention
DAG and the loader follow it), run the window, then set it back — otherwise the next
retention run deletes what the rebuild just fetched.

The DAG params replace the watermark window for **every** incremental table in that
run (measured 2026-09-21, before the floor existed: all 11 showed `param window:
2000-01-01T00:00:00 → 2100-01-01T00:00:00`), so budget for it. A 100-year window is
bisected into pieces rather than paged, and the source is asked for the whole table:
that run took **117.7 s and 1691 HTTP requests** end to end (order-items alone 265
requests / 36.9 s for 210114 rows, against 1 request / 0.4 s for its delta — and 45 for
a paged full load). With the floor in place the same command now reads 32 days, so
expect roughly a quarter of that; the cost measurement stands as the shape of a deep
reload, not as the budget for the default window. It is a recovery, not a routine. To
rebuild a single table as a truncating full load instead — the only way to drop rows the
source no longer has — put `"full"` back on that entry, or drop just its raw table and
run with the params above (an emptied table alone is not enough: the incremental
fallback is the last 365 days, which the floor clamps).

**What a param window does not change is the read CUT.** The operator's `end_dt` is a
coverage bound — it says which rows the reload must reach back over — and nothing was
read at `2100-01-01`, so a param-window load hands on the instant its own reads ended
at instead (the `full` load's rule, for the same reason). The log line says which case
it is: `param window: 2000-01-01T00:00:00 → 2100-01-01T00:00:00 (end_dt is a coverage
bound — the read cut this task hands on is its own read instant)`. This matters for the
one pair judged at a single instant: `online_orders` takes `online_order_events`'s cut
as its as-of upper bound, so a `2100-01-01` "cut" would leave the parent with no bound
at all and land an order `completed` with its terminal event one run behind — measured
on CT107 2026-11-15 as 4 rows and a red `assert_online_orders_reconcile` after an
otherwise green 42/42 reload, healed only by the NEXT run (t_53815d68). A cut that is
not an instant is now refused outright (`_assert_cut_is_an_instant`), so a far-future
value on that log line means a real misconfiguration rather than a wide window — and a
wide window is a repair that leaves the EDW consistent in the run that performed it.

**A param window's bounds are read in the SOURCE's timezone, not in UTC (t_4fd1809a).**
The bounds an operator types are naive (`2026-11-16T01:16:47`), and the route applies
them in its own session timezone (America/New_York on the slots), so that window ends at
`06:16:47Z`, not `01:16:47Z`. The loader's split arithmetic reads a naive bound as UTC —
which is legitimate, the reading is only defined at the source — but it used to
re-format every sub-window's outer edge into UTC, so a window large enough to be split
covered five hours less than the request: on 2026-11-15 a 32-day `pos.price_history`
reload advertised 107,435 rows and could reach 107,425, and the 10 rows in the seam
between the two readings failed the load with `10 row(s) are unreachable through the
API's paging`. Every leaf now keeps the caller's own bound strings at its outer edges
(`_partition`), so the union of the leaves is exactly the request whatever footing the
route gives it. Two log lines make the footing visible: the loader prints
`window bound(s) end_dt carry no UTC offset — the source reads them in its own session
timezone`, and a shortfall now prints a verdict — `TRUNCATION` (a leaf came back short of
its own advertised total, and the leaf is named) vs `COVERAGE` (every leaf matched and
the loss is a part of the window no leaf asked for), plus the missing keys and the
minute buckets they fall into (`_explain_shortfall`). Nothing in the counts alone could
tell those two apart, and that is what made the first report of this defect unusable.

## Backfill through the umbrella DAG (t_0149de31)

The recipe above hand-triggers `grocery_ingest_api`, which runs the ingest alone —
no readiness gate, no dbt. Trigger the **umbrella** instead and the window is
forwarded to the child for you, so one API call backfills a range through the whole
pipeline (gate → ingest → dbt → marts):

```bash
# a range INSIDE the raw layer's window (32 days by default) — see the floor note above
docker exec airflow-apiserver airflow dags trigger grocery_complete_pipeline \
  --conf '{"start_dt": "2026-11-01T00:00:00-04:00", "end_dt": "2026-11-07T23:59:59-05:00"}'
```

`grocery_complete_pipeline` declares the same `start_dt`/`end_dt` params and passes
them on in its `ingest` task's `conf` (`BACKFILL_CONF_TEMPLATE` in that DAG), so the
window is a documented, validated trigger input — the UI renders both on the Trigger
form — rather than an undocumented conf key.

**Both bounds or neither.** The child acts only on the pair
(`if params_conf.get("start_dt") and params_conf.get("end_dt")` in `ingest_table`),
and the umbrella's template applies the same rule, so passing only one bound
forwards `{}` and the run reloads off the watermarks — a **no-op that still reports
success**, which is the worst kind of mistake to make on a backfill. It is not made
loud: a Jinja template has no way to raise a task error on purpose (the operator's
env exposes no `fail()`), so the discriminator is the child's log line — every
incremental table logs `param window: <start> → <end>` when it takes the params
branch and `watermark window: …` when it does not. Grep the ingest task's log for
`param window` before you believe a backfill landed. `grocery_complete_pipeline`'s run
history cannot tell you either: a forward and a no-op write the same
`triggered_by=OPERATOR` run id (see "The run history is easy to mistake for a
hand-run", above).

A run with **no** conf is unchanged: it reloads off the watermarks, which is the
6-hourly cadence's path. Everything above about cost and budget still applies — the
window reaches every incremental table in the run, in whichever DAG you trigger.

Implementation note worth keeping (it is a trap that fails *silently*): a forwarded
`conf` is a template field, so the naive
`conf={"start_dt": "{{ dag_run.conf.get('start_dt') }}"}` is wrong. Jinja `none` inside
a dict-valued template field stringifies to the **string** `'None'` — measured on
Airflow 3.3.0, and `render_template_as_native_obj` does not prevent it — so every
scheduled run would hand the child `start_dt="None"`, which is truthy, and all 11
incremental tables would die in `_parse_window("None")`. That is why the constant
emits one JSON object as *text* (`{}` when there is no window, which is falsy and so
skips `execute()`'s `json.loads`) instead. `airflow/dags/tests/test_backfill_conf.py`
pins all of this — 19 assertions, run it like the other suites in `dags/tests/`.

## One invocation per dbt layer: a view swap cascades (t_b48af51f)

dbt-postgres rebuilds a **view** in three statements:

```sql
alter view staging.stg_pos_products rename to stg_pos_products__dbt_backup;
create view staging.stg_pos_products as …;
drop view staging.stg_pos_products__dbt_backup cascade;   -- dependents die here
```

A view that reads `stg_pos_products` is not re-pointed by the rename — PostgreSQL
binds the dependency by OID, so the dependent **follows the rename onto the
backup** — and the trailing `CASCADE` then deletes it. `staging.
stg_pos_transaction_items` is a view over `stg_pos_products`
(`dbt/grocery/models/staging/stg_pos_transaction_items.sql`), so any run in which
`stg_pos_products` is rebuilt *after* its dependent, with nothing rebuilding the
dependent afterwards, leaves the dependent MISSING: its 14 tests and the two
intermediate models that read it fail on `relation "staging.
stg_pos_transaction_items" does not exist`, and the DAG's `retries=1` cannot
recover because no task re-creates the view (CT107, 2026-09-21, `transform`
failed on two consecutive cycles).

`grocery_dbt` used to build staging as **one Airflow task per model**, all in
parallel inside a single dag_run — an ordering no Airflow edge expressed and dbt
never got to enforce, so which of the two finished second was a coin flip per
cycle. It now runs the layer as **one** `dbt run --select staging`
(`airflow/dags/grocery_dbt.py`, `staging.run_staging`), which hands the ordering
back to dbt: the swap for a dependency always completes before its dependent is
rebuilt in the same run. The cost is per-model Airflow visibility/retries in that
layer; marts and intermediate tables are unaffected (a table's dependents do not
ride along on its swap, and nothing in this project reads `mart*` from a view).

Two guards:

* `dags/tests/test_dbt_staging_order.py` reads the staging SQL and the DAG (no
  database) and fails when a staging model `ref`s another and the build order is
  not established — either by the single layer invocation or, if the layer is ever
  split again, by an Airflow path from the dependency's task to the dependent's.
  It also fails when a *new* intra-staging `ref` appears, so the next author has to
  come and declare it rather than discovering the hazard in a failed cycle:

  ```bash
  docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_staging_order.py
  ```

* `e2e-testing/test-staging-view-swap.sh` runs the real project against a scratch
  schema and asserts the whole thing end to end: the defect (rebuild the
  dependency in a separate invocation and the dependent IS gone), then one layer
  invocation and a second one on the swap path with every staging relation still
  resolving and dbt's own `run_results.json` showing the dependency completed
  first. It drops its schema and never writes to the deployed `staging`:

  ```bash
  bash e2e-testing/test-staging-view-swap.sh                    # deployed project
  bash e2e-testing/test-staging-view-swap.sh --project-src /path/to/candidate/dbt/grocery
  ```

  Measured on the dev slot (CT106) 2026-09-21: PASS, 20 assertions; the layer runs
  32 view models in ~1.8 s, and step 1 reproduces the loss with dbt's own
  `Applying DROP to: …stg_pos_products__dbt_backup` in the log.

## A layer's test step cannot select another layer's tests (t_d6241414)

`support_dbt` failed its first run on a virgin slot (test/107, 2026-12-07) in
`dbt_test_staging`, and every error was `Database Error: relation … does not
exist`. The models were fine: dbt selects a generic (yaml) test by the FILE that
declares it — the test node's fqn starts with that yml's path — and support's
`models/staging/staging.yml` documented the intermediate model and all five marts
too. So `dbt test --select staging` selected the int and mart column tests, and
those cannot pass before `run_intermediate`/`run_marts`, which that very step
gates. The measured selection on the pre-fix tree: `--select path:models/staging`
selected 146 test nodes, 25 of them targeting a relation the staging layer had
not built.

Two changes, because neither is sufficient alone:

* **one layer per yml directory.** `models/staging/staging.yml` now holds only
  `stg_*`; the intermediate entry moved to `models/intermediate/intermediate.yml`
  and the marts to `models/marts/marts.yml`. Switching the selector to
  `path:models/staging` on the old layout would have changed nothing — measured,
  same 146 nodes.
* **a tag per layer for the singular tests.** dbt's eager indirect selection
  pulls a singular test in when ANY model it refs is selected, so the split alone
  still let `assert_support_survey_interaction_resolves` (staging AND intermediate)
  into the staging step. A singular test that reads a model above staging now
  carries `tags=['post_intermediate']` or `tags=['post_marts']`, and each pre-mart
  step excludes the tags above its own layer. Grocery uses one tag
  (`post_marts`) for the same reason; support needs one per layer because it tests
  three layers in sequence.

`support_dbt` also gained a `dbt_test_intermediate` step: with the int tests out
of `staging.yml`, nothing else selected them — `dbt_test_marts` selects the mart
path and `marts+` reaches descendants, never ancestors.

The guard is `dags/tests/test_dbt_layer_test_order.py`. It resolves every test
step's selectors against the yml files, the singular tests and the task graph
(no database, no manifest), and fails when a step could select a test whose
target model is not built yet, when a model is documented outside its own layer's
directory, when a layer yml is selected by no step or by two, or when a selector
shape it cannot resolve appears (so a graph operator cannot slip past it):

```bash
docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_layer_test_order.py
```

Reverting the tree to the pre-fix single-file layout makes it fail on the
documentation rule AND on the selection property, naming the int and mart
entries; removing the `post_intermediate` exclusion makes it fail naming
`assert_support_survey_interaction_resolves` and nothing else.

**Grocery has the same guard:** `dags/tests/test_dbt_grocery_test_order.py`
(t_3e6f304e). It covers the grocery DAG's own selector shapes
(`staging`/`marts`, `source:*`, `path:snapshots`, `tag:post_marts`,
`path:models/marts`), including the snapshot step. The same eager indirect
selection has two halves in grocery, both fixed on 2026-12-15 from a fresh
pr sandbox's first pipeline run (pr-2/141):

* a singular `post_marts` test that refs a snapshot —
  `assert_mart_labor_cost_as_of_no_fanout` refs `snap_employees` AND the two
  labor marts — was selected by `dbt test --select path:snapshots` and died on
  `relation "mart.mart_employee_cost" does not exist` 23 s before `run_marts`
  built it. `dbt_test_snapshots` now runs
  `test --select path:snapshots --exclude tag:post_marts`, like
  `dbt_test_sources` and `dbt_test_staging`; the post_marts tests still ride
  `dbt_test_marts`.
* a **generic** (yml) test is dragged in the same way when ANY parent it refs
  is selected — including a `relationships` test's `to: ref(...)`.
  `relationships_mart_online_channel_daily_location_id__...ref_stg_locations_`
  and its `mart_online_fulfillment` twin are declared in
  `models/marts/marts.yml` but point at `stg_locations`, so
  `dbt test --select staging` ran both before `run_marts` existed (attempt 1:
  `ERROR=2` on fresh marts; attempt 2 passed only because `run_marts` had
  finished in the retry window). Every pre-mart step now also excludes
  `path:models/marts path:models/intermediate`, so no test declared in a
  higher layer's yml can be selected there.

## A contended layer build fails fast instead of hanging (t_916f349c)

The CASCADE loss above is a correctness bug. This one is a liveness bug, and it
is the reason a `dbt build` could sit at 100% CPU with no error and no
attributable log line.

dbt-postgres rebuilds a view as three statements:

```sql
alter view staging.x rename to x__dbt_backup;   -- needs AccessExclusiveLock on x
create view staging.x as ...;                   -- the only one sql_header reaches
drop view staging.x__dbt_backup cascade;
```

The **rename** is what blocks, and against a concurrent reader holding
`AccessShareLock` — which a long-running mart CTAS holds for its whole duration —
Postgres' default `lock_timeout=0` means it waits **forever**:

```
pid 27436  create table mart_tmp as select ... from v
           wait_event=Timeout/PgSleep                  -- "running 18:09, no wait_event"
pid 27442  alter view v rename to v__dbt_backup
           wait_event_type=Lock, wait_event=relation   -- AccessExclusive NOT granted
```

Measured on CT107 2026-10-04. Every layer therefore carries
`+pre_hook: bound_lock_wait()`, which sets `lock_timeout` in the node's own
transaction — the transaction that then performs the rename. The same contended
rebuild goes from hanging to:

```
rc=1  Database Error ... canceling statement due to lock timeout
```

A `pre_hook` and **not** `sql_header`, because `sql_header` only reaches the
`create view`: verified, the contended rebuild with `sql_header` set still hung
to the harness timeout (`rc=124`, 20 s).

This does not make a contended build succeed, and it is not a substitute for one
dbt invocation per EDW at a time (`grocery_dbt` has `retries=1` with
`retry_delay=2m`, so a retry can overlap its predecessor — t_0f50c0ab). It turns
the residue from an unexplained hang into a named, retryable error.

```bash
docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_build_concurrency.py
```

`macros/bound_lock_wait.README.md` has the full measurements, including why the
macro's own comments are `--` and not `{#- -#}` (a Jinja marker inside a Jinja
comment terminates it early, leaking prose into the emitted SQL — and `dbt parse`
stays clean, so it only fails at run time).

Two things that report is worth getting right, because both were measured here:

* `dbt build --select staging mart` does **not** select any mart. `mart` is not a
  dbt path FQN — the directory is `marts` — so the selection is every staging
  model and no mart ("The selection criterion 'mart' does not match any
  enabled nodes"). The same trap applies to `snapshots` (t_0c0e5528).
* `stg_pos_price_history` is a **leaf**: nothing refs it. The elasticity mart's
  price axis moved onto the realised paid price in c412577 (t_75b61c1a).

## Freshness is stored as history, not log text (t_c033bbf2)

`dbt source freshness` results used to live only in the Airflow task log. Logs
are rotated and truncated, so "was `raw_pos.products` stale yesterday, and for
how long?" had no answer in the EDW — the DAG could only ever tell you that a
source was stale *now*.

Every check now appends one row per (check, source) to
**`ops.source_freshness_history`**, via
`dags/tools/record_source_freshness.py`:

```sql
select source_schema, source_table, status, max_loaded_at, age_seconds
from ops.source_freshness_history
where source_schema = 'raw_pos' and source_table = 'products'
order by snapshotted_at;
```

The schema/table are created by the loader with `create … if not exists`, so a
fresh slot gets the table on its first check with no manual step.

Four decisions in there that are load-bearing, and all four are the reason this
is a script rather than a dbt model:

* **dbt's own mechanism is gone.** The `store_failures:` key in `sources.yml`
  was removed in dbt 1.9 and the pinned **1.11.12 rejects it at parse time**
  (`Additional properties are not allowed ('store_failures' was unexpected)`);
  `dbt source freshness` also has no `--store-failures` flag. So there is no
  native path and the append is ours.
* **It cannot be a dbt model.** The check runs under `dbt source freshness`,
  which builds no models, so a model would sit unbuilt until an unrelated
  `dbt run` swept it up — the "history freezes" failure the snapshots layer
  (`mart_labor_cost_as_of`) had to solve the other way round.
* **`trigger_rule='all_done'` on the recorder.** A stale source makes
  `dbt source freshness` exit non-zero; on the default `all_success` the
  recorder is then SKIPPED and the history keeps only the runs where everything
  was healthy — precisely the periods with nothing to investigate. In
  `grocery_dbt` the recorder is a **leaf** (`check_source_freshness >> record`),
  so a loader failure can never block transforms and the pipeline still gates on
  the check exactly as before.
* **Sources come from the MANIFEST, not from dbt's report.** dbt writes **no
  row** for a source whose table is missing: it logs
  `ERROR freshness of raw_pos.<table> … relation does not exist` and exits
  non-zero, but omits the source from `target/sources.json` entirely (verified on
  CT107 against 1.11.12). So the loader reconciles against the manifest and
  synthesizes an `error` row for every declared source the report omits —
  a vanished raw table is the failure most worth having history of, and it is
  exactly the one that yields no report row.
* **The monitoring DAG is decoupled from the pipeline window (t_5cbddf8b).**
  `grocery_freshness` used to share `grocery_complete_pipeline`'s `0 */6 * * *`
  tick, and two races followed (measured on test/107): `check_source_freshness`
  read `raw_transport.load_items` inside the ingest's TRUNCATE/INSERT window and
  reported `ERROR STALE` on data that was landing at that instant (2027-01-01
  00:00Z run, attempt 2 green two minutes later), and `record_source_freshness`
  failed BOTH attempts two minutes apart with `JSONDecodeError` at the same char
  offset on `target/sources.json` while `grocery_dbt` ran dbt in the same
  project (12-31 00:00Z run, DAG red). Now: the schedule is `30 */6 * * *` (30
  min out of the pipeline tick), `check_source_freshness` waits on
  `wait_for_loads_at_rest` (the umbrella's own metadata-DB ingest interlock, so
  an overrunning or manual ingest holds it), both freshness tasks use their own
  `--target-path` (`dbt/grocery/target/freshness/`, still under the gitignored
  `target/`), and the recorder's `load_json` re-reads an artifact that fails to
  parse before raising. `dags/tests/test_freshness_history.py` cases 6a–6f pin
  all three.

Run the guards:

```bash
# the property guard (no database needed)
docker exec airflow-worker python /opt/airflow/dags/tests/test_freshness_history.py

# its negative control: mutates each property and requires the guard to go red
docker cp <tree>/airflow/dags airflow-worker:/tmp/t_c033bbf2_cand
bash e2e-testing/test-freshness-history-guard.sh
```

Both are green as of 2027-01-01 on test/107: 30/30 property cases (the 23
original ones plus the seven checks 6a–6f — 6e carries two assertions — for the
pipeline decoupling, t_5cbddf8b), and all five
mutants (default trigger rule, recorder chained into the pipeline, loader
trusting the report only, history keyed on `unique_id`, exit code keyed on rows
inserted) drive the expected case red. The 2026-10-04 snapshot of the same run
on CT107 was 23/23 cases and `NEGATIVE CONTROL: 6 passed, 0 failed`.

## The doc counts are checked, not maintained (t_5697f5b4)

Every layer size the docs quote — this file's one-liner, `AGENTS.md`, the dbt
project's own `AGENTS.md`, and `grocery_dbt.py`'s docstring and DAG description
— is a **snapshot**. Nothing re-derived them, so by 2026-10-01 four files each
claimed a *different* wrong number (27/14, 29/14, 27/14, 27/29 staging/marts)
while the project had 32 staging views and 42 mart tables. The numbers moved
again within days (34/43/19), which is the argument for checking them rather
than for another hand-maintained table.

`dags/tests/test_manifest_vs_docs.py` derives the truth from the dbt manifest
— what dbt itself would build — and asserts each doc claim against it:

```bash
# in the checkout, re-parsing first so the manifest matches the working tree
python airflow/dags/tests/test_manifest_vs_docs.py --dbt-parse

# already parsed (or running against a slot's project dir):
python airflow/dags/tests/test_manifest_vs_docs.py --project /path/to/grocery
```

Run it **from the checkout**, not from inside the container: the guard locates
the docs by walking up from its own path, so when the file is executed at
`/opt/airflow/dags/tests/` inside `airflow-worker` those docs are not reachable
and it reports `SKIP no doc claims checked` — a green line that checked nothing.
On a slot, run it from that tree's own root — a deployed tree is a checkout too, so both
paths are repo-relative:

```bash
python airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery
```

`e2e-testing/full-cycle.sh` runs exactly that command as **phase_verify 8a-vi**, on
every cycle, from the checkout — no `--dbt-parse`, because the pipeline phase has
just written `target/manifest.json` and that manifest is the thing being checked.
A doc count that drifts from the project therefore fails the cycle at 8a-vi with
the claim named, instead of waiting for someone to run this by hand.

It needs **no warehouse**: `dbt parse` resolves every node from the project
files alone (verified rc=0 with the profile pointed at `127.0.0.1:1`), so a
docs typo fails in a PR rather than on a deployed slot. Each wrong claim is
named with the real number. Run it after adding or removing a model, a test, a
source or a macro, and before pushing any change that touches one of those
counts — otherwise the next person reads a number that no longer describes the
project.

### The support project is covered too (t_3c8e36ba)

`airflow/dbt/support/` is a second dbt project with its own DAG, and it drifted
in the same way: `support_dbt.py`'s description claimed `8 singular tests … counts
derived from the manifest` while `tests/` held 9. The guard now derives that
project's counts from its **own** manifest (`package:support`, never the grocery
package) and additionally enforces the shape of the fix:

- `airflow/dbt/support/README.md`'s layout line is checked against the manifest;
- **no count in `support_dbt.py`'s `description=`** — neither a digit nor a word
  (`five marts`, `eight singular tests`), because the manifest is gitignored and
  a DAG cannot derive a number at import time. Count-free prose is the only form
  that cannot rot, and the numbers live in the README above;
- every `tests/*.sql` in the support project must be **named** in the comment
  above `dbt_test_marts`, so adding a test fails the guard until that layer map
  is updated.

The support project is found as the sibling of `--project`; point elsewhere with
`--support-project /path/to/support`. With no support project present (a
container carrying only grocery) the guard prints `SKIP support: no dbt project
at …` instead of passing silently.

`metricflow_time_spine` counts toward the marts total: it is a real model in
`models/marts/` and `dbt run --select marts` builds it. "mart tables" here means
"models in `models/marts/`", so the number stays checkable rather than editorial.

Two numbers are globbed from the project directory rather than the manifest,
deliberately: `custom_tests` (`tests/assert_*.sql` — the manifest rewrites each
node's `path` to the bare filename, so matching on `path` finds none) and
`macros` (a macro is a definition, not an executed node).

