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

bash test-full-cycle-guard.sh  # offline tests for the at-rest guard (no state touched)

bash test-install-dashboards.sh # offline tests for install.sh's bundled-dashboard import
                                # (stub docker/curl, synthetic bundle, no state touched)

bash e2e-test.sh                # data-correctness checks against a running stack

Exit 0 = all tests pass, 1 = any test fails.

### `full-cycle.sh` exit codes

| Code | Meaning |
|------|---------|
| 0 | every gate passed on an untouched run |
| 1 | a gate failed (see the phase output / log) |
| 2 | bad usage |
| 3 | **REFUSED — no data verdict produced** |

Exit 3 means the platform was not at rest: a tracked pipeline DAG run
(`grocery_complete_pipeline`, `grocery_dbt`, `grocery_ingest_api`) was still
running/queued, a Superset re-seed was still running, or the Airflow metadata
db was unreadable so the run state was unknown. Marts legitimately do not exist
until `transform` completes, so `--verify` refuses rather than reporting the
pipeline's own progress as a data failure ("only 0 populated marts", "N charts
missing query_context"). Wait for the runs to finish and re-run `--verify`.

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
