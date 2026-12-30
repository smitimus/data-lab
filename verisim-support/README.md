# Verisim Support

Contact-centre source stack — the data-lab side of the verisim `support/` package.
One all-in-one container (`verisim-support`) runs PostgreSQL + FastAPI + Streamlit UI
+ the data generator under supervisord. It is the source for the support pipeline:
`support_complete_pipeline` → `support_ingest_api` (14 relations) → dbt `support` →
`mart_support_*` → the Contact Center Operations dashboard.

The data contract lives in `AGENTS.md` §Support Source Tables Contract and
`airflow/dbt/support/README.md` (the long-form reference).

## Access
| Item         | Value                                                                                                        |
|--------------|--------------------------------------------------------------------------------------------------------------|
| Streamlit UI | http://YOUR_SERVER_IP:8503 (no auth)                                                                         |
| API docs     | http://YOUR_SERVER_IP:8013/docs (no auth; health at `/health`)                                               |
| PostgreSQL   | `YOUR_SERVER_IP:5501`, database `support`, role `verisim`, password `VERISIM_POSTGRES_PASSWORD` from the slot's `global.env` |

Ports sit clear of the grocery stack (5499 / 8010 / 8501) so both industries run side
by side on one slot. The support package's own dev compose defaults to 5501 / 8012 /
8503, so only the API port differs (8013 here). Postgres 5501 and UI 8503 are shared
with that dev stack — do not run both on one host unless you override
`VERISIM_SUPPORT_POSTGRES_PORT` / `VERISIM_SUPPORT_UI_PORT`.

## What It Does
Generic contact-centre mock data generator (queues, tickets, calls, chats, surveys,
HR, training) whose 14 relations are served over `/support/*`. A fresh
`${CONF}/verisim-support` data directory backfills ~30 days on first start and then
switches itself to `realtime`; there is no seed step and no backfill flag to pass.

The stack **owns the `datalab_shared` network**. `airflow/compose.yaml` joins it as
external, and `support_ingest_api` / `verisim_support_readiness` address the source by
service name (`verisim-support:8000` API, `:5432` DB; env `SUPPORT_API_URL` defaults
to `http://verisim-support:8000`) — never by host IP. A stale IP does not fail the
ingest, it silently reads a *different* instance's dataset (t_05b48b69).

## Image pin
Pinned **by digest in `compose.yaml`** (tracked, not slot-local):

    smiti/verisim-support@sha256:b6c6d4895171f7afda5635d30c244be2e3058fbc190b294ac6d42e768224c0ce

That is release **1.3.18** (source commit `afe0c4d`), published to Docker Hub by
GitHub Actions run 52726951296. The reviewed record is `docs/image-pins.lock` (same
digest, plus CVE scans). Docker Hub only — no registry-prefix indirection.

A re-pin is **two files in one commit**: the `image:` line in
`verisim-support/compose.yaml` and its line in `docs/image-pins.lock`.
`e2e-testing/verify-image-pins.sh` fails check D when the two disagree. Do not replace
the digest with a tag: a tag can move with no edit and no diff. Unlike
`verisim-grocery`, the support pin is deliberately NOT a slot-local `.env` value —
the published bytes are what this stack exists to state, so the pin stays reviewable.

What a slot will actually run — ask compose, not the file:

    docker compose -f verisim-support/compose.yaml config --images

## Key Config Files
- `verisim-support/compose.yaml` — image pin, published ports, the
  `${CONF}/verisim-support:/var/lib/postgresql/data` volume, networks
  (`verisim-support_default` + `datalab_shared`) and homepage labels (UI/API no auth,
  DB role `verisim` with the per-host password). It deliberately declares **no
  `healthcheck:` block**: the image ships the generator-aware probe (postgres
  reachable, a `control.generation_stats` row inside `VERISIM_HEALTH_MAX_STALE_SECONDS`
  = 300 s, supervisord generator not FATAL/BACKOFF). A compose block would *replace*
  it with a weaker one — `pg_isready` only proves the socket answers, not that the
  generator is alive. `start.sh` step 4d checks the probe is the image's own
  (`scripts/check-health-probe.sh --container verisim-support`).
- `verisim-support/.env.example` — tracked template. A slot's `.env` is written from
  `global.env` by `global-env-sync.py` (the stack is discovered by its `compose.yaml`).
  Keys: `CONF`, `TZ`, `IP`, `HOMEPAGE_GROUP`, `VERISIM_SUPPORT_POSTGRES_PORT` (5501),
  `VERISIM_SUPPORT_API_PORT` (8013), `VERISIM_SUPPORT_UI_PORT` (8503),
  `VERISIM_POSTGRES_USER` (role name `verisim`, not a secret),
  `VERISIM_POSTGRES_PASSWORD`, `VERISIM_SUPPORT_DB` (`support`). There is no image
  pin in `.env` (see above).
- **Credential source:** `VERISIM_POSTGRES_PASSWORD` is generated per host by
  `generate-secrets.sh` / `install.sh` into the slot's `global.env` and rendered into
  `verisim-support/.env` by `global-env-sync.py`. Never committed. Read it on the
  slot:

      grep '^VERISIM_POSTGRES_PASSWORD=' /opt/data-lab/global.env

  If the value is `GENERATE_ME_SECRET`, the host has never run the generator:
  `bash generate-secrets.sh`.

## Usage Notes

### Start / stop
Whole stack from the repo root (recommended): `bash start.sh` — brings
`verisim-support` up at step 4c, before Airflow, then gates the health probe at 4d.

This stack alone (run from the deploy checkout, e.g. `/opt/data-lab`):

    docker compose -f verisim-support/compose.yaml up -d

Stop it (data in `${CONF}/verisim-support` is preserved):

    docker compose -f verisim-support/compose.yaml down

`bash stop.sh` stops every stack (support after airflow, before postgres). Removing
or emptying `${CONF}/verisim-support` forces a fresh ~30-day backfill on next start.

### Verify readiness (read-only)
All of these are safe to run while the generator is live:

    docker inspect verisim-support --format '{{.State.Health.Status}}'   # -> healthy
    curl -s http://localhost:8013/health                                  # -> {"status":"healthy","details":{"support":"healthy"}}
    curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8503/_stcore/health   # -> 200
    curl -s http://localhost:8013/support/status                        # -> "is_running":true, "mode":"realtime"
    curl -s http://localhost:8013/support/stats/backfill-progress       # -> {"in_progress":false}

The pipeline's own gate is `airflow/dags/verisim_support_readiness.py` (sensor in
`support_complete_pipeline`). It is ready only when `/health` says
`details.support == "healthy"`, `/support/status` reports `mode == "realtime"`
(backfill and stopped are not ready), `/support/stats/backfill-progress` has
`in_progress == false`, and every route `support_ingest_api.TABLE_CONFIGS` loads
answers 200 with at least one row for a table the EDW does not hold yet. Run the gate
by hand from inside the Airflow worker:

    docker exec airflow-worker python /opt/airflow/dags/verisim_support_readiness.py --wait

Prints `READY` and exits 0 when ready; exit 1 on not-ready/timeout (default wait
120 min, `VERISIM_SUPPORT_READINESS_TIMEOUT_MIN`).

### Query the source data
`psql` is inside the container, so no client install is needed:

    docker exec verisim-support psql -U verisim -d support -c "select count(*) from support.tickets;"

The 14 source relations live in six schemas — `hr` (locations, employees), `support`
(queues, categories, customers, tickets, ticket_comments, ticket_actions), `voice`
(calls), `chat` (sessions, messages), `survey` (surveys), `training` (courses,
assignments). The table-by-table contract, load strategies (six delta, eight full) and
the DAG layout are in `airflow/dbt/support/README.md` and `AGENTS.md` §Support Source
Tables Contract; the loader's registry (`TABLE_CONFIGS`) is the machine-read version.

### Notes
- The API has **no auth** on either the UI or `/docs`; this stack is LAN-only.
- The ingest addresses `verisim-support` over `datalab_shared`. If the stack is down,
  those tasks fail to resolve the name — that is the intended behaviour; do not
  repoint them at the host IP.
- `smiti/verisim-support` must carry the generator-aware HEALTHCHECK (verisim
  `100c2bd` onward). An older image leaves the container `Up` with no health status,
  which is silence, not health; `start.sh` 4d refuses a pin without the probe.
