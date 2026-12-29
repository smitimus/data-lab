# Marmot — data catalog

Lightweight, self-hosted catalog for the data-lab (MIT, [marmotdata/marmot](https://github.com/marmotdata/marmot)):
searchable assets, lineage across the EDW / dbt / Airflow, glossary and owners.
It supplements CloudBeaver (the SQL IDE) — it does not replace it.

## Access

| Item | Value |
|---|---|
| URL | `http://SERVER_IP:8980/` (published directly; Marmot serves its own strict hash-based CSP) |
| Username | `admin` |
| Password | **universal console password** — `CONSOLE_PASSWORD` in `global.env`, the same value as CloudBeaver, Superset and Airflow |
| Homepage tile | **Marmot** (from the container's `homepage.*` labels) |

On a fresh catalog Marmot ships `admin` / `admin` and forces a password change;
`bootstrap.py` (run by `start.sh`) logs in and sets it to `MARMOT_ADMIN_PASSWORD`,
which `generate-secrets.sh` keeps equal to `CONSOLE_PASSWORD`.

## What it contains

`start.sh` starts the stack (`start_or_fail marmot`) and then runs
`marmot/bootstrap.py`, which is idempotent:

| Pipeline | Plugin | What it crawls | Schedule |
|---|---|---|---|
| `edw-postgres` | postgresql | the shared EDW as read-only role `marmot_reader`, TLS `verify-full` | daily 04:00 |
| `dbt-grocery` | dbt | `airflow/dbt/grocery/target` manifest + run results | daily 04:30 |
| `airflow-dags` | airflow | DAGs via the Airflow web API | daily 05:00 |

The bootstrap script also creates/refreshes the EDW role `marmot_reader`
(CONNECT on `grocery` + `postgres`; USAGE, SELECT and default-privilege SELECT
on every non-system schema). The dbt pipeline is skipped until
`airflow/dbt/grocery/target/manifest.json` exists (first dbt run); a later
`start.sh` (or `python3 marmot/bootstrap.py` by hand) creates it.

## Stack notes

- `marmot-db` — its own Postgres 16 (digest pinned), data in `${CONF}/marmot/pgdata`.
- `marmot` — `ghcr.io/marmotdata/marmot` 0.16.3 (digest pinned). Joins the shared
  `postgres_postgres_network` to crawl the EDW at `postgres:5432`; the EDW CA is
  mounted at `/etc/pg/tls/ca.crt` and `SSL_CERT_FILE` points Go's x509 at it, so
  `verify-full` checks the certificate's SAN (`DNS:postgres`).
  Mounts `${STACKS}/airflow/dbt/grocery` read-only at `/dbt-target/grocery`.
- **CSP**: Marmot generates its own strict Content-Security-Policy (script-src
  `'self'` + inline-script hashes, no `'unsafe-inline'`) on every response, so it
  is deliberately **not** behind a `csp-proxy.py` sidecar — the sidecar's weaker
  policy replaced the stronger one (measured 2026-12-20). `test-csp-proxy.py`
  does not list it for that reason; `csp-proxy.py` still relays SSE/WebSockets
  for the other surfaces.
- Marmot's plugin autoinstaller downloads the core plugins from ghcr on a fresh
  container start; the first start takes a minute or two before `bootstrap.py`
  can create pipelines (the script waits for `/api/v1/plugins` to finish loading).
- Telemetry is disabled (`MARMOT_TELEMETRY_ENABLED=false`). Usage analytics is a
  different switch (UI-side); `marmot/.env` carries no maintainer opt-in.

## Credentials and rotation

`global.env` owns the secrets (all written by `generate-secrets.sh` on existing
clones and by `install.sh` on fresh installs; sentinels in the tracked template):

| Key | Role |
|---|---|
| `CONSOLE_PASSWORD` | the one hand-typed password across CloudBeaver, Superset, Airflow, Marmot |
| `MARMOT_ADMIN_PASSWORD` | alias of `CONSOLE_PASSWORD` (the catalog's `admin`) |
| `MARMOT_DB_PASSWORD` | internal `marmot-db` role password |
| `MARMOT_ENCRYPTION_KEY` | encrypts stored pipeline credentials in the catalog DB |
| `MARMOT_READER_PASSWORD` | the read-only `marmot_reader` role on the EDW |

- **`MARMOT_ADMIN_PASSWORD`** — applied by `bootstrap.py` on every start where the
  live credential is still `admin`/default; to rotate a live catalog, change
  `CONSOLE_PASSWORD` (and its aliases), re-run `global-env-sync.py`, then
  restart the stack: `bootstrap.py` updates nothing when the existing password
  no longer logs in — see Troubleshooting.
- **`MARMOT_ENCRYPTION_KEY`** — changing it makes stored pipeline credentials
  unreadable. Rotate by backing up, resetting pipelines, and letting
  `bootstrap.py` recreate them (it re-writes the EDW reader and Airflow creds).
- **`MARMOT_DB_PASSWORD`** — bootstrap credential of the internal Postgres; a
  rotation is the usual Postgres sequence (`ALTER USER marmot WITH PASSWORD …`),
  then recreate `marmot` and `marmot-db`.
- **`MARMOT_READER_PASSWORD`** — `bootstrap.py` re-runs the `ALTER ROLE`/grants
  and PUTs the new password into the `edw-postgres` pipeline on every start, so
  writing the key in `global.env` plus `global-env-sync.py` and restarting the
  stack is the whole rotation (the EDW itself is not restarted).

Do not commit real values: tracked files carry `GENERATE_ME_SECRET` sentinels and
the public mirror scan rejects credential shapes.

## Status / verification

```bash
docker compose -f /opt/data-lab/marmot/compose.yaml ps
docker logs marmot --tail=50
python3 /opt/data-lab/marmot/bootstrap.py      # safe to re-run after any restart
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8980/health
```

`full-cycle.sh --verify` gates the catalog live in phase 8c
(`marmot_catalog_gate()`): `/health` healthy, admin login with
`MARMOT_ADMIN_PASSWORD`, the three plugin ids loaded, and the ingestion
schedules present (`edw-postgres`, `airflow-dags`, and `dbt-grocery` once the
dbt manifest exists). Offline proof: `bash e2e-testing/test-full-cycle-guard.sh`
(register DEF-06 fixed, `t_15900a17`).

Troubleshooting:

- **Login loop / bootstrap says the admin exchange never settled**: the catalog's
  live admin password is neither `MARMOT_ADMIN_PASSWORD` nor `admin` (someone
  changed it in the UI). Either set it back in the UI to the universal password,
  or reset the catalog DB volume:
  `docker compose -f /opt/data-lab/marmot/compose.yaml down` then
  `rm -rf /opt/data-lab/_conf/marmot/pgdata` and start again (this wipes catalog
  assets/owners/glossary but nothing in the EDW).
- **EDW pipeline shows TLS/verify-full failures**: confirm
  `/opt/data-lab/_conf/postgres/tls/ca.crt` exists, and that the EDW cert SAN
  includes `postgres` (`openssl x509 -in … -noout -text | grep DNS`).
- **dbt pipeline missing**: its target manifest has not been generated yet; run
  `python3 /opt/data-lab/marmot/bootstrap.py` after Airflow's dbt DAG has run.
- **Plugins not loaded**: fresh containers download core plugins from ghcr; check
  `docker logs marmot` for `Installing plugin`, and that the slot has internet.

## Stop / remove

`stop.sh` stops `marmot` before `dbt-docs`/`postgres` (reverse start order).
Removing the stack: `docker compose -f /opt/data-lab/marmot/compose.yaml down`,
`rm -rf /opt/data-lab/_conf/marmot`, and drop the EDW role with
`docker exec postgres psql -U postgres -d grocery -c 'DROP OWNED BY marmot_reader; DROP ROLE marmot_reader;'`.
