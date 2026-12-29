# The EDW superuser credential — where it lives, and the one rule about its line

**One location — on the slot:** `POSTGRES_USER` / `POSTGRES_PASSWORD` in `/opt/data-lab/global.env`.
That tree's copy is site-local and is preserved byte-for-byte by
`infra/scripts/refresh-slot-tree.sh`; the committed copy carries the shipped default.

Everything else is either a **copy** of that value or a **consumer** of it. Nothing
else is allowed to be a second source of truth.

This document exists because for months the working value *looked* like it lived
somewhere else: the Postgres exporter on the monitoring pane could not authenticate
with the credential it read out of `global.env`, and the fix at the time was to
build its `DATA_SOURCE_NAME` from `/opt/airflow/dbt/profiles.yml` inside the airflow
worker instead. That is not a documented path, and the reason it worked was not
"the profile is authoritative" — see *the defect* below.

## Consumers, and what each one reads

| Consumer | How it gets the value | Notes |
|---|---|---|
| `postgres/compose.yaml` | `${POSTGRES_USER}` / `${POSTGRES_PASSWORD}` — compose's `.env` parser | strips a trailing comment |
| `airflow`, `superset`, `dbt-docs`, `cloudbeaver`, `verisim-grocery` | the same, from their own `.env` files, which `global-env-sync.py` writes from `global.env` | the sync writes **clean** values (it strips comments), so service `.env` files are always bare tokens |
| `e2e-testing/.env` (a harness — no `compose.yaml`) | `EDW_PASS` / `EDW_USER` from `global.env`'s `POSTGRES_PASSWORD` / `POSTGRES_USER`, through an explicit include list in `global-env-sync.py` (`EXPLICIT_ENV_TARGETS`, t_fe015eea) | the compose heuristic never selected this directory, so its auth block rotted across every rotation (t_4c96a817); the sync now rewrites the eight auth keys — clean tokens — and leaves the harness's own hosts/ports/loopback IP/db names byte-for-byte |
| `airflow/compose.yaml` → `x-airflow-common.environment` | `${POSTGRES_PASSWORD}` from `airflow/.env`, injected into every airflow container | this is what makes the next row work (t_eee5f92c) |
| `airflow/dbt/profiles.yml` (mounted into `airflow-worker` as `/opt/airflow/dbt/profiles.yml`) | `{{ env_var('POSTGRES_PASSWORD') }}` | a tracked copy with **no** value in it: the profile reads the container environment, which the row above supplies. A rotation needs the airflow containers **recreated**, not this file edited |
| `dbt-docs/profiles.yml` | `{{ env_var('POSTGRES_PASSWORD', '') }}` | env-driven with an **empty** default (t_bca11a62). It used to default to `postgres`, the published literal — a *working* credential on any slot whose role still used it. `dbt-docs/compose.yaml` now requires the key (`${POSTGRES_PASSWORD:?…}`), so a missing value stops compose instead of authenticating |
| anything outside compose: `docker run --env-file`, `env_file:`, a `grep '^KEY=' \| cut` script, a Prometheus exporter | the line **literally** | **strips nothing** — this is the reading that broke |

## The defect this file records (t_f96d2f11, measured 2026-11-15)

`global.env` used to carry:

```
POSTGRES_USER=postgres           # ${POSTGRES_USER} - Shared EDW superuser
POSTGRES_PASSWORD=postgres       # ${POSTGRES_PASSWORD} - Shared EDW password
```

The **value was right**. On both slots the initialized database held the SCRAM
verifier for `postgres`, every service `.env` said `postgres`, and the dbt profile
said `postgres` — they all agreed. What was wrong is that the **line meant two
things**:

```
# on the slot (CT107)
docker run --rm --env-file /opt/data-lab/global.env … postgres:18
  POSTGRES_PASSWORD  len=59  contains '#'    -> pq: password authentication failed for user "postgres"
comment-stripped (compose / global-env-sync.py):
  POSTGRES_PASSWORD  len=8   ("postgres")    -> select 1 -> 1
```

Docker's env-**file** parser takes everything after `=` as the value, comment
included; compose's `${VAR}` interpolation strips a trailing ` # …`. So the file
read correct to every compose stack and handed a 59-byte password to anyone who
read it literally. The exporter was that consumer.

### The rule

**A credential line in `global.env` carries no trailing comment, no trailing spaces
and no quotes. Put the explanation on the line above.** The value must be a bare
token, because that is the only shape every parser agrees on.

`scripts/check-edw-credential.sh` asserts this (both readings of the line must be
identical) and `start.sh` runs it right after `wait_for_postgres`, so the class of
defect cannot come back silently:

```
bash scripts/check-edw-credential.sh              # both assertions, needs the stack up
bash scripts/check-edw-credential.sh --parse-only # the line-format assertion only, offline
```

`e2e-testing/test-edw-credential.sh` pins it off-network: the shipped file must be
unambiguous, the pre-fix shape must FAIL naming the key, and the connectivity half
must name the right key for each server answer (`password authentication failed` →
`POSTGRES_PASSWORD`, `role … does not exist` → `POSTGRES_USER`).

## Which one is authoritative? The database, at runtime.

`pg_authid` in the initialized data directory is what actually decides whether a
connection is accepted. `global.env` is the **declaration** — the file an operator,
a rebuild, or a rotation reaches for first — and it must agree with the database.
When they disagree, the database is not wrong; the file is stale.

That asymmetry is why the rule for changing one is *"change the database first"*:
an env file that half the fleet has not picked up yet is safe (those consumers fail
loudly on their next connection), while a database that no file names is a
credential nobody can rotate later.

## Rotating it (deliberately, in this order)

Rotating is not a find/replace: five consumers hold the value and two of them are
inside running containers. **No python file holds it** — the four python consumers
that used to carry their own copy now ask `airflow/dags/tools/edw.py`, which
contains no value (see *Python consumers* below). Do it in this order, on one slot
at a time.

```bash
cd /opt/data-lab      # on the slot (CT107)
NEW='<the new password>'

# 1. The database decides. Nothing else can accept the new value until this runs.
docker exec postgres psql -U postgres -d postgres -c \
  "ALTER USER postgres WITH PASSWORD '$NEW'"

# 2. The declaration follows the database, as a bare token (see the rule above).
#    Do not use `sed -i /^POSTGRES_PASSWORD=/` with a value containing `/`.
python3 - "$NEW" <<'PY'
import re, sys, pathlib
p = pathlib.Path("global.env")
t = p.read_text()
t = re.sub(r'(?m)^POSTGRES_PASSWORD=.*$', 'POSTGRES_PASSWORD=' + sys.argv[1], t, count=1)
p.write_text(t)
PY

# 3. Propagate to every service .env (the sync strips comments; the files get a
#    bare token either way).
python3 global-env-sync.py

# 4. Prove the file now opens the database BEFORE restarting anything.
bash scripts/check-edw-credential.sh

# 5. The two dbt profiles are NOT covered by the sync. Both read the container
#    environment now (t_eee5f92c), so neither needs an edit:
#      - airflow/dbt/profiles.yml: password: "{{ env_var('POSTGRES_PASSWORD', '') }}"
#        and airflow/compose.yaml injects POSTGRES_PASSWORD into every airflow
#        container — step 6's --force-recreate is what makes it take effect;
#      - dbt-docs/profiles.yml: password: "{{ env_var('POSTGRES_PASSWORD', '') }}"
#        (empty default since t_bca11a62 — it used to fall back to the published
#        `postgres`), and dbt-docs/compose.yaml passes the key with `:?`, so a
#        missing value fails compose rather than connecting as a published role.

# 6. Restart the consumers, in dependency order. Each one holds the old value in its
#    process environment, so an env change is inert until its container is recreated
#    (a plain `restart` re-reads the .env too, but --force-recreate is unambiguous).
#    postgres itself needs nothing: ALTER USER already changed the live verifier.
docker compose -f airflow/compose.yaml up -d --force-recreate
docker compose -f superset/compose.yaml up -d --force-recreate
docker compose -f dbt-docs/compose.yaml up -d --force-recreate
docker compose -f cloudbeaver/compose.yaml up -d --force-recreate

# 7. Prove it — both halves of "the credential is right". Offline, no stack
#    needed; part 5 of the first command runs the python guard.
bash e2e-testing/test-edw-credential.sh
```

Two consumers do **not** pick the value up from the environment, and both fail in a
way that looks like something else:

* **Superset** stores connection passwords encrypted under `SUPERSET_SECRET_KEY`.
  A rotated EDW password leaves the stored URI stale: `/api/v1/database/` errors
  while login and dashboards stay 200. Re-enter it with
  `docker exec superset superset set-database-uri -d Grocery -u "postgresql+psycopg2://$POSTGRES_USER:$POSTGRES_PASSWORD@postgres:5432/grocery"`.
* **CloudBeaver** stores its data sources in the workspace, not in the environment.
  Since t_e4d8ed68 (Option B) the seeded workspace file carries user names only and
  **no password** — the console prompts once per connection on first use — and is
  mode 600 owned by uid 8978 (`dbeaver`), the uid the server runs as. A rotation
  therefore needs no re-seed for the console: the next prompt uses the new value.
  `bash init.sh --seed-only` refreshes the user names and the file's mode/owner;
  `scripts/check-conf-drift.sh` reports the workspace file as STALE while it carries
  a `password` key, is the wrong mode/owner, or disagrees with the tree's seed or
  `global.env`'s user names. Anything saved in the console since is CloudBeaver's
  own state and is not touched by the seed.

Finally, anything *outside* this stack that reads `global.env` literally must be
re-derived from the new file. The per-slot postgres exporters are that consumer,
and they live **on the slot** at `/opt/pg-exporter/.env` (`DSN_GROCERY`,
`DSN_AIRFLOW`); the monitoring pane only scrapes `:9187` and `:9188`. Derive it
with the comment stripped:

```bash
PW=$(sed -n 's/^POSTGRES_PASSWORD=//p' /opt/data-lab/global.env | head -1 | sed 's/[[:space:]]*#.*$//')   # on the slot (CT107)
printf 'DSN_GROCERY=postgresql://postgres:%s@postgres:5432/grocery?sslmode=require\n' "$PW" > /opt/pg-exporter/.env
printf 'DSN_AIRFLOW=postgresql://postgres:%s@postgres:5432/airflow?sslmode=require\n' "$PW" >> /opt/pg-exporter/.env
chmod 600 /opt/pg-exporter/.env
cd /opt/pg-exporter && docker compose up -d
```

On a deploy this is automatic: infra's `scripts/app-layer.sh` step 8c re-renders
`/opt/pg-exporter/.env` from the slot's own `global.env` with the shipped
`render-env.sh` and recreates the two exporter containers when the DSN changed, and
`scripts/deploy.sh` step 4c re-ships those files through
`monitoring/pg-exporter/install.sh` for any slot `slots.yaml monitoring.postgres`
declares. After a bare `generate-secrets.sh` run on a live slot (no deploy),
re-render and recreate by hand from the infra repo:

```bash
bash monitoring/pg-exporter/install.sh --recreate root@<slot-ip>
```

Until then `pg_up` reads 0 on `:9187`/`:9188`, and the estate exporter pages once it
has read `pg_up` 0 for 15 minutes.

## The tracked copies of the credential (closed by t_eee5f92c)

`airflow/dbt/profiles.yml` used to hardcode `password: postgres` because
`POSTGRES_PASSWORD` was **not** in the airflow containers' environment — a value in
`airflow/.env` only fed compose's `${…}` substitution, it was not injected into the
container. So the tracked file was a duplicate of the credential, and a rotation had
to edit it or dbt runs kept using the old one.

That is closed: `airflow/compose.yaml` adds `POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}`
to `x-airflow-common.environment`, and both profiles read
`env_var('POSTGRES_PASSWORD')`. No tracked file carries the value any more, so a
rotation is the `ALTER USER` + `global.env` + sync + **recreate the consumers**
sequence above — nothing to edit, and nothing to commit.

## Verifying, without taking a commit message's word for it

```bash
# the file's own value opens the database (both slots)
ssh root@192.168.3.6 'cd /opt/data-lab && bash scripts/check-edw-credential.sh'
ssh root@192.168.3.7 'cd /opt/data-lab && bash scripts/check-edw-credential.sh'

# the exporter's DSN is the same password, and the exporter agrees
ssh root@<slot> 'docker exec pg-exporter-grocery-1 sh -lc "echo \$DATA_SOURCE_NAME" | sed "s/:[^:@]*@/:***@/"'
curl -s http://<slot>:9187/metrics | grep '^pg_up'
```

`pg_up 1` on `:9187` and `:9188` is the end-to-end proof: it means the credential in
the environment, read literally, authenticated to the EDW.

## Python consumers: one module, and a guard that says so

### Rotating it touches no python file — and one specific module is NOT the file to edit

**Short answer to "which file do I touch to rotate the EDW password?": `global.env`
— and no python file at all.** The database decides (`ALTER USER`), `global.env` is
the declaration, and step 6 of the rotation above recreates the consumers.

`airflow/dags/tools/edw.py` is where a *consumer* asks for the credential — **not**
a file a rotation edits. It contains no value and no copy of the line: it
yaml-loads `airflow/dbt/profiles.yml` and renders that profile's
`{{ env_var('POSTGRES_PASSWORD', '') }}` against the container environment on every
call. Editing the module to change the password would create exactly the second
source of truth this whole section exists to remove. If a rotation seems to require
touching `edw.py`, the rotation procedure is wrong, not the module.

### The four consumers that used to carry their own copy

All four now delegate; the file that changes when a consumer needs the credential
is `airflow/dags/tools/edw.py`, and a rotation changes none of them:

| consumer | how it delegates now |
|---|---|
| `airflow/dags/grocery_ingest_api.py` | `_edw_conn()` → `edw.connect()`; the `EDW_CONN` dict is **deleted** (`b9acc0b`) |
| `airflow/dags/semantic_serve.py` | `profile_connection_kwargs()` → `edw.profile_params()` + `edw.require_credential()` (the refusal surfaces unwrapped) |
| `airflow/dags/tools/record_source_freshness.py` | re-exports the owner; `load_profile_dsn` **is** `edw.profile_params` (identity pinned by `test_profile_env_var.py`) |
| `airflow/dbt/grocery/tools/check_customer_tests_are_live.py` | `load_edw()` finds the owner by repo layout or at `/opt/airflow/dags/tools`, and refuses when it cannot — no fourth dict |

(`tools/apply_retention.py`'s `metadata_conn()` and `verisim_readiness.py` are the
same story: `edw.connect(...)` and the ingest's connector, respectively.)

### Two guards, two different defects — run the one that covers yours

| guard | defect it catches | looks at python? |
|---|---|---|
| `e2e-testing/test-edw-credential.sh` | the credential **line** meaning two things to two parsers: a trailing comment / spaces that compose strips and `--env-file` does not (the 2026-11-15 defect above) | no — it reads `global.env`, the checker and `start.sh` |
| `e2e-testing/test-edw-python-credential.sh` | a python **consumer** that carries or re-resolves the literal: dict/kwarg/subscript/`setdefault`/attribute password, a `postgres` fallback, an EDW URL literal, `PGPASSWORD=`, an unrendered `env_var()` template or a yaml-loaded profile reaching libpq without the owner, a direct `POSTGRES_PASSWORD` read outside the owner — plus (part 5) the tracked dbt profile itself | yes — every `*.py` under `airflow/` and `superset/`, and `airflow/dbt/profiles.yml` |

They are separate suites with separate red controls, but they are wired into one
command, because at the point of a rotation "is the EDW credential right?" is one
question and a green line over half of it is the failure mode this stack keeps
paying for:

```bash
bash e2e-testing/test-edw-credential.sh            # parts 1-4 + part 5 = the python guard
bash e2e-testing/test-edw-python-credential.sh     # the python guard alone (--verbose, --root)
```

### What each consumer asks the owner for

Every python consumer of this credential asks `airflow/dags/tools/edw.py`. It
yaml-loads the same `airflow/dbt/profiles.yml`, renders the one `env_var(...)` form,
refuses an empty credential before opening a socket, and exposes `connect()` /
`connection_kwargs()` / `dsn()` (plus `profile_params()`, the same dict under the
name the first consumers imported). Retention, the freshness recorder, the ingest,
`semantic_serve`, `verisim_readiness` and the dbt customer-test control import it;
nothing else resolves the credential. (The two superset scripts are the documented
exception — that container has no dbt profile, so they read `POSTGRES_PASSWORD`
with no fallback.)

`import edw` resolves with `airflow/dags/tools` on `sys.path` — which a tool run
as `python .../dags/tools/<tool>.py` gets for free, and a DAG file gets by
inserting the tools dir before importing. `airflow/dags/edw.py` is a loader shim
(it defines nothing; it executes `tools/edw.py` *as* the module `edw` and replaces
itself in `sys.modules`, so `edw.__file__` is `tools/edw.py` and there is one
module object per process), which makes the same `import edw` work with only
`airflow/dags` on `sys.path` — the DagBag, and
`cd airflow/dags && python -c "import edw; print(edw.dsn())"`. A script under
`airflow/dbt/grocery` (a dbt project, not a python package) inserts the tools dir
explicitly, or uses that control's `load_edw()`, which finds the owner by layout
and refuses when it cannot.

So a rotation still touches **no python file**. The rule that keeps it that way is
offline, and it has teeth in both directions:

```bash
bash e2e-testing/test-edw-python-credential.sh          # the python guard alone
bash e2e-testing/test-edw-credential.sh                 # …and as part 5 of this one
```

It AST-scans every `*.py` under `airflow/` and `superset/` and fails with
`file:line` on a hard-coded password (a dict entry, a `password=` kwarg,
`d["password"] = …`, `d.setdefault("password", …)`, or a `password` attribute in
a file that opens a connection), a `postgres` fallback for
`POSTGRES_PASSWORD`, an EDW URL carrying a literal password, a `PGPASSWORD=`
value (in a string or written into `os.environ`), an unrendered `env_var()`
template reaching a libpq connect (`psycopg2.connect`, or `connect(...)`
imported by name), dbt's own
`profiles.yml` yaml-loaded in-file and handed to `psycopg2.connect` without the
owner (the shape that shipped — `yaml.safe_load` renders nothing, so libpq got
the template text), or — under `airflow/` — any direct `POSTGRES_PASSWORD` read
outside `tools/edw.py`. `--verbose` prints every file the scan actually read.

**Its red controls are the point, and they are in the suite, not in this doc.**
Part 2 of the wrapper copies the tree, re-introduces `"password": "postgres"` in
the ingest's own connection dict, and requires the engine to exit 1 *naming that
file:line* — a guard that always exits 0 fails there. Part 3 does the same once
per rule (published fallback + direct env read, EDW URL literal, template
reaching libpq, the dbt profile yaml-loaded in-file, the assignment shapes, the
by-name `connect(...)`), and part 4 pins the two shapes that must stay CLEAN: the
owner module alone, and a delegating consumer. Part 4d's negative control is a
credential-shaped literal in a module that reaches NEITHER libpq nor the Superset
login — the shape that genuinely has no policy — and it names
`test-superset-login-credential.sh` as the owner of the login shape, because that
one stopped being readable as "a UI login, a different policy" the moment
`generate-secrets.sh` started rotating the password per host (t_3431ab85).
New rules need a red control on the *syntactic variant* they claim to
cover — the two escapes found after the first version (`d["password"] = …` and
`from psycopg2 import connect`) each scored PASS without one.

Why it exists: `t_521f96b2`'s rotation left four python
consumers on the published literal, and a full cycle found each one at a
different layer (`t_f4bd4e9b`, `t_e80cce98`).

### Part 5 — the tracked profile is in scope too

The python scan can be green over a tree that still leaks the credential one layer
down: the value every consumer resolves comes out of `airflow/dbt/profiles.yml`,
and dbt reads the same file for its own runs. A literal there is the published
superuser password *and* a rotation that never reaches dbt. Measured, twice:

* `t_521f96b2` fixed `grocery`'s output and the python consumers kept the value;
* the support pipeline (`bba24bf`) added a `support` output with
  `password: postgres` — the pre-rotation shape, in a tracked file — and a local
  `EDW_CONN` dict beside it in `support_ingest_api.py`. The python half was caught
  by part 1 of this suite (which is how the defect was found, on a tree that had
  been green when the guard landed); the profile half was invisible, because
  nothing looked at yaml.

Part 5 runs `e2e-testing/lib/check_profile_credential.py`: every `password:` line
in **every** `profiles.yml` under the tree — `airflow/dbt/profiles.yml` and
`dbt-docs/profiles.yml` today — must be exactly
`"{{ env_var('POSTGRES_PASSWORD', '') }}"` (the no-default form is accepted; a
NON-empty default is the same defect spelled as a fallback). It is line-based on
purpose — it names `file:line` and needs no yaml module on a box without one — and
a tree with no profile, or with profiles but no `password:` line at all, is exit
**2**, not a pass. Its red controls: a literal in the `support` output, an
`env_var` with a `postgres` default, and the `dbt-docs` fallback
(`dbt-docs/profiles.yml:9` at `179516a`), each must fail and be named at the line.

Why it globs instead of naming a path (t_bca11a62): the first version hardcoded
`airflow/dbt/profiles.yml`. At main `179516a` it therefore printed
`PASS 2 password line(s)` while `dbt-docs/profiles.yml:9` still carried
`env_var('POSTGRES_PASSWORD', 'postgres')` — and on dev/106 that fallback is a
**working** credential (the EDW role's password there is `postgres`), so
`env -u POSTGRES_PASSWORD dbt debug --profiles-dir <dir holding that file>`
connected. A guard that only sees the file it was written for is how a defect
class survives its own fix; the path list would have needed the same maintenance
again for the next profile file.

(`test-edw-credential.sh` also has a "part 5". The two files number their own
parts: in the credential suite, part 5 is the python suite itself.)


