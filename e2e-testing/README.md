```markdown
# E2E Testing — Grocery Data Pipeline

End-to-end validation for the grocery analytics stack. Verifies data correctness from Verisim generation → Airflow ingestion → dbt transformation → Superset BI.

## Prerequisites

- All services running: postgres, verisim-grocery, airflow, superset
- Python 3 with: requests, psycopg2-binary
- PostgreSQL client (psql)

## Setup

cp .env.example .env
# Edit .env with your environment values

## Usage

bash full-cycle.sh              # full wipe→reseed→start→pipeline→verify cycle (~90 min)
bash full-cycle.sh --no-wipe    # reuse existing _conf (start+pipeline+verify only)
bash full-cycle.sh --verify     # verification gates only (non-destructive)

**`full-cycle.sh` is the primary entrypoint** — it orchestrates the whole
fresh-wipe test including this script's data checks. Run it only when
explicitly requested; see the Hermes skill `e2e-testing` for the run protocol
and pass-invalidation rules.

bash test-full-cycle-guard.sh  # offline tests for the at-rest guard, the raw-layer
                                # recovery window and the mart verdict (stub docker for
                                # the guard + the EDW measurements; the control case
                                # measures the live instance)

bash test-mart-probe.sh         # the mart row probe against a real EDW: adds one empty
                                # mart relation and asserts the probe NAMES it instead of
                                # dying (t_0675c2ca). Needs the stack up; creates and drops
                                # mart.zz_probe_empty_tmp

bash test-install-dashboards.sh # offline tests for install.sh's bundled-dashboard import and
                                # the two converges that follow it: the link reconcile, and
                                # the prune of the chart generation the import displaced
                                # (stub docker/curl, synthetic bundle, no state touched)

bash test-dataset-metadata-gate.sh # offline tests for superset/verify_dataset_metadata.sh —
                                # the stale-dataset gate (fixture lists through the gate's
                                # EDW_LIST/SUP_LIST/SUP_DS_LIST hooks; no state touched)

bash test-bind-dashboard-layout.sh # offline tests for superset/dashboards/bind_dashboard_layout.py —
                                # the export's bind + prune-to-closure pass: a retired
                                # dashboard takes its charts, their datasets and an
                                # unreferenced database with it (an orphan is never
                                # imported, and install.sh's check_zip_landed reports
                                # it MISSING); synthetic bundle, no state touched.
                                # Needs PyYAML — this one runs on the workstation with
                                # the tool, not on the slot

bash e2e-test.sh                # data-correctness checks against a running stack

Exit 0 = all tests pass, 1 = any test fails.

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
bash e2e-testing/dom-scan.sh 192.168.1.7                 # every published dashboard
bash e2e-testing/dom-scan.sh 192.168.1.7 data-quality-ops
bash e2e-testing/dom-scan.sh 192.168.1.7 data-quality-ops,store_hr_labor,4
node e2e-testing/dom-scan.js 192.168.1.7 --json /tmp/dom.json   # + machine-readable report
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
product no longer stands behind has to be retired by `install.sh` (see
`superset/dashboards/retired_dashboards.txt`), not hidden from the gate — a quiet
skip is exactly the false pass this script exists to prevent.

Requirements: node >= 22 (global `WebSocket`) and a Chromium binary on the box
that runs it. Env knobs: `SUPERSET_PORT` (8088), `SUPERSET_USER`/`SUPERSET_PASSWORD`
(admin/admin, the seed chain's documented default — the session cookie is injected
with `Network.setCookie`, no credential is ever typed into a page),
`CHROMIUM_BIN`, `CDP_PORT` (auto: a free port is chosen, so parallel scans cannot
collide), `DOM_SCAN_OUT`, `DOM_SCAN_HOST`, `LOG_DIR`.

bash test-dom-scan-guard.sh 192.168.1.7   # proves the false-pass guard: an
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

## Which slot to run this on

`full-cycle.sh --verify` produces a verdict, so it belongs on the **test** slot
(CT107, 192.168.1.7): a verification loop must not share a host with the
development loop (dev, CT106 / 192.168.1.6).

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
