# Data Lab

A full analytics engineering stack with realistic grocery store mock data, pre-wired and ready to explore. One command on a fresh Debian machine gives you a complete data pipeline.

**Stack:** Verisim Grocery (mock data) → API DAG (Airflow) → PostgreSQL EDW → dbt (transform) → Superset (BI) + dbt Docs (catalog) + Marmot (searchable catalog, lineage, glossary) + CloudBeaver (DB IDE) + Airflow (orchestration)

---

## One-Liner Install

```bash
curl -fsSL https://raw.githubusercontent.com/smitimus/data-lab/main/install.sh | sudo bash
```

Requires: Debian or Ubuntu, internet access, ~10 GB disk space. Installs Docker if needed.

---

## What You Get

```
Verisim Grocery          →  API DAG (Airflow)      →  PostgreSQL EDW
(mock data generator)       (HTTP API paginated       (raw_* schemas)
30-day auto-backfill        ingestion)
                                    ↓
                             dbt (Airflow)
                        (staging → mart models)
                                    ↓
                     Superset (dashboards) + dbt Docs (catalog)
```

| Service | URL | Credentials | Purpose |
|---------|-----|-------------|---------|
| Homepage | http://SERVER_IP:80 | no auth | Service dashboard |
| Airflow | http://SERVER_IP:8080 | admin / **universal console password** (`CONSOLE_PASSWORD` in `global.env`) | Pipeline orchestration |
| Superset | http://SERVER_IP:8088 | admin / **universal console password** | BI dashboards |
| CloudBeaver | http://SERVER_IP:8978 | admin / **universal console password** | Database IDE |
| Marmot | http://SERVER_IP:8980 | admin / **universal console password** | Searchable data catalog, lineage, glossary |
| dbt Docs | http://SERVER_IP:8082 | no auth | dbt lineage and docs |
| Dockhand | `127.0.0.1:3000` on the slot (ssh tunnel; loopback only, no LAN URL) | none — auth off, no users | Docker management |
| Verisim UI | http://SERVER_IP:8501 | no auth | Generator control |
| Verisim API | http://SERVER_IP:8010/docs | no auth | REST API |
| PostgreSQL EDW | SERVER_IP:5432 | postgres / generated (see `global.env`) | Analytics database |
| Verisim DB | SERVER_IP:5499 | verisim / generated (see `global.env`) | Source database |

---

## Manual Setup (without curl-pipe-bash)

<details>
<summary>Expand for step-by-step</summary>

### 1. Install Docker on Debian

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg lsb-release
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/debian/gpg \
  | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/debian $(lsb_release -cs) stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
```

Log out and back in for the group change to take effect.

### 2. Clone and configure

Run the block below **on the machine that will host the stack** (on this estate, the slot —
CT107). `/opt/data-lab` there is the deployment, not the repo to edit: change source in a
checkout and deploy it. The per-host configuration these steps write (`global.env`, each
service's `.env`) is the exception — it is meant to be edited in place.

```bash
git clone https://github.com/smitimus/data-lab.git /opt/data-lab
cd /opt/data-lab

# Optional: pin the IP/paths by hand. generate-secrets.sh below detects both
# (IP from the routing table, CONF/STACKS from the clone path) when they are
# still YOUR_* placeholders.
nano global.env

# The homepage dashboard rejects Host headers it does not recognise, so its
# extra hostnames must be substituted per host — generate-secrets.sh does not
# cover this one (install.sh does). Use this machine's short name.
sed -i "s|YOUR_HOSTNAME|$(hostname -s)|g" global.env

# Generate .env files from templates
for d in airflow postgres superset cloudbeaver homepage dbt-docs dockhand verisim-grocery verisim-support; do
  cp $d/.env.example $d/.env
done

# No docker group GID is needed: as of 261001 no container mounts the docker
# socket for airflow (see docs/accepted-docker-sockets.md).

# Generate this host's secrets and propagate them to every service .env.
# Same generator install.sh runs: it writes into global.env (the source of
# truth) and then syncs, so the per-host values win over whatever the tree
# ships. It replaces the GENERATE_ME_SECRET sentinels global.env carries; the
# .env templates' own GENERATE_ME_* placeholders are overwritten by the sync
# with those same values.
#
# global.env also ships two key-shaped defaults (AIRFLOW_FERNET_KEY,
# ENCRYPTION_KEY) that it cannot express as a sentinel — they must be
# well-formed keys or Airflow/Dockhand refuse to start. They work as-is and are
# recognisable (`base64 -d` prints "data-lab-shipped-default-key-00N"); rotate
# them deliberately before this instance stores credentials. See the Secrets
# section of global.env. (On a genuinely fresh environment there is nothing
# stored to orphan: `init.sh` below runs `generate-secrets.sh --rotate-all`,
# which mints BOTH key-shaped defaults too, along with every password class —
# so `bash init.sh` on its own is enough to come up with a full per-env secret
# set; the explicit generate-secrets.sh run above is the optional step.)
#
# One of the three it does replace, SUPERSET_SECRET_KEY, decrypts data at rest
# as well (Superset stores its connection passwords encrypted with it). On a
# fresh clone that is free — nothing is stored yet. Re-running this script on an
# instance that has already provisioned its connections is not: it warns, and
# the stored ciphertext has to be re-encrypted under the new key
# (`docker exec superset superset re-encrypt-secrets --previous_secret_key
# <old>`). Same section of global.env.
#
# The same caution applies to the three published-default credentials
# (POSTGRES_PASSWORD / S3_ACCESS_KEY / S3_SECRET_KEY), one step harder: the
# Postgres ROLE and the object store's root user were bootstrapped from them at
# first start and do not follow global.env, so on an instance that is already up use
#   bash generate-secrets.sh --no-rotate
# which fills absent keys only and keeps a published default in place. Rotate
# those deliberately (ALTER USER, then the file, then recreate the consumers) —
# see "Secrets" in global.env and docs/edw-credential.md.
# S3_ACCESS_KEY/S3_SECRET_KEY are one root credential (RustFS since t_2c9dfdd8):
# --no-rotate fills an entirely absent pair and keeps a present one whole, but
# REFUSES a half-present pair (exit 4, nothing written) — read the live pair from
# the running container (`docker exec objectstore printenv RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY`)
# instead of inventing the missing half.
bash generate-secrets.sh
```

### 3. Start

```bash
bash init.sh
bash start.sh
```

On a fresh `_conf/` (and on `bash init.sh --wipe`, the reset path) `init.sh`
itself mints a fresh per-host secret set — it runs `generate-secrets.sh
--rotate-all`, which replaces every secret class (session keys, both at-rest
keys, the universal console password and its aliases, EDW/source passwords, the
object-store root pair and the Marmot secrets) and REFUSES (exit 3) if stored
state under `_conf/` would be orphaned. An existing environment is never
rotated by `init.sh` (a rebuild keeps its keys); `refresh-slot-tree.sh` likewise
preserves `global.env` and `_conf/`.

### 4. Superset dashboards (bundled import)

`install.sh` imports the bundled dashboards in the background once Superset is
healthy — but the bundle carries one Superset dataset per mart table, so the
import is **deferred while the mart schema is empty** (on a fresh install it
always is: the first pipeline run is triggered by hand afterwards). Importing
earlier would land charts whose datasets have no table behind them, which
Superset answers with a cheerful `200 {"message": "OK"}`.

Once the DAG has populated the marts, re-run just the import **on that host** (the
deployed tree, not a working copy):

```bash
bash /opt/data-lab/install.sh --dashboards-only
```

It imports with `overwrite=true` (safe to repeat), reports per object — every
bundled dashboard/chart/dataset present or MISSING, plus the gate's own
`datasource_id` / `query_context` checks — and exits non-zero if the import left
Superset incomplete (`DASH_STRICT=0` downgrades that to a warning).

Manual alternative: Superset → Dashboards → ⋮ → Import, then select the file from
`superset/dashboards/`.

</details>

---

## First-Time Setup After Install

1. **Trigger the Airflow DAG:** Airflow → DAGs → `grocery_pipeline` → ▶ Trigger
   - Run the pipeline: trigger `grocery_ingest_api` → `grocery_dbt` (staging → marts → tests)
2. **Check Superset dashboards** — data appears after the first successful DAG run
3. **Re-run the bundled dashboard import** — it defers until the marts exist; run it on
   the host (the deployed tree): `bash /opt/data-lab/install.sh --dashboards-only`
4. **Adopt stacks in Dockhand:** `bash setup.sh` (or follow prompts)
5. **dbt Docs catalog** — browse model lineage and columns at `http://SERVER_IP:8082`
6. **Marmot catalog** — search assets, lineage and glossary at `http://SERVER_IP:8980`
   (admin / universal console password); its pipelines for the EDW, dbt models and
   Airflow DAGs are created by `marmot/bootstrap.py` on stack start

---

## Stack Reference

Each service has its own README with access details, config files, and usage notes (the ingestion row links the DAG that implements that step):

| Service | README |
|---------|--------|
| Airflow | [airflow/README.md](airflow/README.md) |
| PostgreSQL | [postgres/README.md](postgres/README.md) |
| Ingestion (API DAG) | [airflow/dags/grocery_ingest_api.py](airflow/dags/grocery_ingest_api.py) |
| Superset | [superset/README.md](superset/README.md) |
| CloudBeaver | [cloudbeaver/README.md](cloudbeaver/README.md) |
| Marmot | [marmot/README.md](marmot/README.md) — data catalog, universal console login, pipelines |
| Homepage | [homepage/README.md](homepage/README.md) |
| dbt Docs | [dbt-docs/README.md](dbt-docs/README.md) |
| Dockhand | [dockhand/README.md](dockhand/README.md) |
| Verisim Grocery | [verisim-grocery/README.md](verisim-grocery/README.md) |
| Verisim Support | [verisim-support/README.md](verisim-support/README.md) — contact-centre source, pinned by digest; ports 5501/8013/8503 |

---

## Adding Your Own Data Sources

**Add a new ingestion source:** Add a new DAG in `airflow/dags/` following the `grocery_ingest_api` pattern.

**Add a dbt project:** Create a new project in `airflow/dbt/`, add a profiles entry in `airflow/dbt/profiles.yml`, add a DAG in `airflow/dags/`.

**Add a Superset data source:** Superset → Settings → Database Connections → + Database.

---

## Verify a Checkout (fast, non-destructive)

One command proves the checked-out tree is internally consistent without touching any
database, container or slot:

```bash
bash scripts/verify-all.sh          # 54 checks, exit 0 = PASS
bash scripts/verify-all.sh --list   # names + commands only, runs nothing
bash scripts/verify-all.sh --root /path/to/other/checkout
```

It prints one `PASS` / `FAIL` / `SKIP` line per check, then a totals line and a final
`VERIFY-ALL: PASS (N passed, 0 failed, N skipped) in Xm Ys` verdict. Exit `0` = nothing
failed (a `SKIP` is printed and counted, not a failure), `1` = any check failed, `2` = bad
invocation or missing prerequisite. Per-check logs go to a fresh `$TMPDIR/verify-all.*`
directory printed in the banner. No tracked file is modified and no data is touched;
gitignored `__pycache__/` dirs and `e2e-testing/{logs,logs-reset,stub,stub-reset}/`
outputs are left inside the checkout (`git status --porcelain` stays empty).
`--root` points the same checks at another checkout.

**Needs:** `bash`, `python3` with PyYAML (`pip install pyyaml`), `git`, and a git
checkout. No dbt binary, no EDW, no slot and no credentials.

**No docker daemon needed — and safe on a root slot host.** A handful of checks use
the client-side `docker compose config` resolver (it never contacts a daemon), and
every fixture that would talk to docker uses its own `DOCKER_CMD` / `PATH` stub.
When `verify-all.sh` runs on a **root slot host** — docker daemon reachable and/or
`/var/lib/data-lab/slot.json` present, as on prod/109 as root — it prints one
`NOTE  slot host detected` line and exports `DOCKER_HOST` to a non-existent socket
for every check, so any daemon call fails closed while `docker compose config`
keeps working; the data-rules guard (`column-profile-rules-guard`) then reports
`SKIP` unless host postgres server binaries exist. **No slot container is created,
recreated or removed** by the run — the guard against the `t_da0c28a0` incident,
where `e2e-testing/test-secret-defaults.sh` part 9 reached the real daemon through
`scripts/superset-secret-key.sh` and recreated prod/109's `superset` container.
`python3` on prod/109 has no PyYAML and no pip: stage a pure-python `yaml` package
and run with `PYTHONPATH=/path/to/that` (verified 2026-12-31 on prod/109).

**What it covers** — the CI static-job blocking checks that need nothing but `bash`,
`python3` + PyYAML and `git`, plus the docs-counts guard and the data-rules contract:

- **Data rules contract** — `data-tests/rules.json`: every `allow` and
  `must_not_regress` entry carries a `column` and a non-empty `why`; the three
  sampling/cap knobs (`sample_above_rows`, `sample_percent`, `constant_min_rows`) are
  positive and `future_tolerance_ratio` is non-negative
  (`data-tests/column_profile.py --validate-rules`).
- **dbt column-test coverage** — the static meta-check over both dbt projects
  (`airflow/dags/tests/test_dbt_test_coverage.py`, inside the `dags-tests-static`
  battery): every testable column is tested or carries a recorded reason. Reports:
  [docs/dbt-test-coverage.md](docs/dbt-test-coverage.md) and
  [docs/dbt-test-coverage-support.md](docs/dbt-test-coverage-support.md).
- **Docs gates** — `e2e-testing/test-docs-gate.sh`; the model-documentation contract
  (`ci/check_models_documented.py`); the docs-count guard
  (`airflow/dags/tests/test_manifest_vs_docs.py --project airflow/dbt/grocery`); the dbt
  package lock/ignore contract (`--packages-only`).
- **D2 reach map** — `scripts/check_reach_map.py` over `docs/pdd/reach-map.yml` (rendered
  `docs/pdd/reach.md`): every ingested dbt source and every mart / served MetricFlow table
  traced to a Superset dataset and chart, validated offline against the dbt tree (the
  manifest inputs) and the Superset seed definitions; every gap row must carry a kanban
  card id. `--manifest` additionally cross-checks a real dbt `manifest.json`.
- **Contract / structural checks** — `ci/lint_dags.py` (DAG compile/import/unique ids);
  the semantic-serve spec; the `dags/tests` static battery (ingest contracts,
  load-order/pager, retention registry, source-window contract, semantic grain/product
  key, exec report); and the CI guards' own self-tests (manifest-vs-DAG docs, stale
  manifest, raw-column freshness, `_conf` drift).
- **Offline guards** — credential guards (EDW + Superset admin login), image-pin +
  doc-table guard, reset-client wipe guard, seed contracts (pipeline-health, support
  ops, dbt-deps provisioning) and the 33 offline `e2e-testing/test-*.sh` tree guards CI
  runs as one step.
- **Data-rules guard** — `e2e-testing/test-column-profile.sh` proves every
  `column_profile` rule fires against a throwaway postgres cluster. Reported `SKIP` (not
  failed) on a host with neither postgres server binaries nor a working docker; it runs
  in full on a slot (`full-cycle.sh` phase 8d).

**What it does not cover** — three CI static-job blocking steps that need a tool this
command does not require, then everything that needs a live slot or a warehouse:

- `ci/check_manifest_vs_dag_docs.py` and
  `airflow/dags/tools/check_manifest_matches_files.py --project airflow/dbt/grocery`
  (CI steps "Manifest vs DAG docs inventory" and "Manifest describes the model files") —
  both need a parsed manifest, i.e. `dbt-core` on PATH (`dbt parse`; no warehouse),
  which this command does not install.
- the `shellcheck -S warning` step
  (`shellcheck -S warning ci/dbt-build-ci.sh init.sh scripts/check-conf-drift.sh
  scripts/verify-all.sh ci/tests/test_check_conf_drift.sh`) — needs the `shellcheck`
  binary.
- `bash e2e-testing/full-cycle.sh --verify` — the slot gate: Airflow, EDW row counts,
  marts, Superset seed, DOM scan, the 8d control battery, the 10-surface endpoint sweep.
- `dbt build` / `dbt test` against a real EDW or throwaway postgres
  (`ci/dbt-build-ci.sh`, CI's `dbt build (blocking)` job) and `ci/check_semantic_columns.py`
  (CI step in that job — needs the built marts in a warehouse, not just a parsed manifest).
- `data-tests/column_profile.py --host <slot>` — the live EDW column profile
  (report-only in `full-cycle.sh` phase 8b-iii).
- `e2e-testing/verify-image-pins.sh --online` — live registry/container digest
  comparison (the offline pin guard IS covered above).
- destructive cycles: `full-cycle.sh` (wipe+reseed), `--no-wipe`, and
  `e2e-testing/verisim-reset-cycle.sh`.

Measured runtime (brain host, warm tree, 2026-12-30): **6 m 54 s** for 54 checks at this
tree — 53 PASS, 0 FAIL, 1 SKIP (`column-profile-rules-guard`, no postgres/docker on that
host). The `reach-map` check itself runs in 0.5 s. The 53-check tree measured 5 m 48 s
(52 PASS, 0 FAIL, 1 SKIP) earlier the same day; the 52-check tree measured 5 m 27 s on
2026-12-29. The
full wipe cycle is ~90 min. The slot harness is documented in
[e2e-testing/README.md](e2e-testing/README.md); CI in [ci/README.md](ci/README.md).

**Root slot host run (t_da0c28a0):** re-measured on prod/109 as root (docker daemon
reachable) on 2026-12-31 at `c88828b`, from a staged clone with a pure-python `yaml`
package on `PYTHONPATH`: the `NOTE  slot host detected` line printed and daemon access
was disabled — **52 PASS / 1 FAIL / 1 SKIP in 5 m 1 s, `VERIFY-ALL: FAIL`, exit 1**
(the one failure is `docs-counts`, the pre-existing `AGENTS.md` count drift on main;
the SKIP is `column-profile-rules-guard`, no host postgres binaries). `e2e/test-full-cycle-guard`
PASS (26 cases, 81 assertions) and `e2e/test-secret-defaults` PASS (276 assertions)
there; the same `test-secret-defaults.sh` standalone: PASS (276 assertions). `docker ps`
`{{.Names}}|{{.ID}}` and `docker inspect` `{{.Name}}|{{.Id}}|{{.State.StartedAt}}` were
identical before and after every run — no container recreated or removed.

---

## Management

```bash
bash start.sh              # start all stacks
bash stop.sh               # stop all stacks
bash init.sh               # reseed _conf/ (prompts to wipe)
bash init.sh --seed-only   # re-seed _conf/ from this tree ONLY: no wipe, no prompt,
                           # no TLS, no restart — safe on a live slot (t_c469e624)
bash setup.sh              # adopt stacks in Dockhand (first-time)
bash generate-secrets.sh   # generate per-host secrets (replaces global.env's shipped defaults)
bash generate-secrets.sh --rotate-all  # fresh value for EVERY secret class on a
                           # genuinely fresh environment (init.sh runs this itself on
                           # a fresh or wiped _conf/; refuses when stored state would
                           # be orphaned)
bash generate-secrets.sh --no-rotate  # on a LIVE instance: fill absent keys only,
                           # keep a published default (rotation needs ALTER USER first)
python3 global-env-sync.py # sync global.env changes to all .env files
```

### A repo change is not a running change: `_conf/` holds COPIES

The containers do not read this tree. `init.sh` **copies** a fixed set into `_conf/`
(`superset/*.py`, `cloudbeaver`'s workspace file, `homepage/*.yaml`), and compose
mounts `_conf/`: superset executes `_conf/superset/superset_config.py`, homepage reads
`_conf/homepage/*.yaml`. So after a `git pull` / slot refresh, the file on disk is new
while the process keeps executing the old copy — and a `docker compose up -d
--force-recreate` does not help, because it re-reads the same stale file.

Two commands close that gap; the set itself is defined once, in `init.sh`'s
`seed_pairs()` (both read it, so a report can never describe a different set from the
one a seed writes):

```bash
bash scripts/check-conf-drift.sh   # report-only: STALE lines for every seeded file
                                  # that differs from the tree; exit 1 if any
bash init.sh --seed-only          # the repair: copy the set again, wipe nothing
```

Restart the service afterwards if the file is read at start-up (`superset_config.py`
is: `docker compose -f superset/compose.yaml restart superset`).

Reset a single stack:
```bash
cd stacks/<service> && docker compose down
rm -rf _conf/<service>
# re-run init.sh or manually reseed, then:
cd stacks/<service> && docker compose up -d
```

---

## License

MIT — see [LICENSE](LICENSE)
