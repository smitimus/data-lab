# CloudBeaver

## Access
| Item     | Value                                                        |
|----------|--------------------------------------------------------------|
| URL      | http://YOUR_SERVER_IP:8978                                   |
| Username | value of `CB_ADMIN_NAME` in `global.env` (default: `admin`) |
| Password | the **universal console password** — `CONSOLE_PASSWORD` in `global.env` (= `CB_ADMIN_PASSWORD`), generated per host, not published |
| Port     | 8978                                                         |

The password is not in this file, and that is the point (t_29683062). It used to
be documented here as `admin`, hardcoded in `compose.yaml`, and live on every
host seeded from this tree — including a console with interactive SQL against the
EDW superuser. To read it on the slot (CT107) — that host's own deployed tree:

```bash
grep '^CB_ADMIN_PASSWORD=' /opt/data-lab/global.env
```

If it says `GENERATE_ME_SECRET`, the host has never run the generator:
`bash generate-secrets.sh`.

## What It Does
Web-based database IDE (DBeaver in a browser). Pre-configured with connections to all databases in the stack (each asks for its password once on first use):
- **Grocery — EDW** — `postgres:5432/grocery`, superuser `POSTGRES_USER` from `global.env`
- **Verisim Grocery** — `verisim-grocery:5432/grocery` on the `datalab_shared` network, user `VERISIM_POSTGRES_USER` from `global.env`
- **Airflow metadata** — `postgres:5432/airflow`, the same superuser

**No database password is committed to this repository, and none is rendered into
`_conf/` either (t_e4d8ed68).** The tracked seed
(`cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json`) carries the
connections and user names only; `init.sh` renders this host's `POSTGRES_USER` and
`VERISIM_POSTGRES_USER` into the workspace copy at seed time and installs it mode
**600**, owned by **uid/gid 8978** (`dbeaver`), with `save-password: false`. There
is no `password` key at all: CloudBeaver prompts once per connection on first use
and keeps the credential only in its own store. That matters on a fresh install:
`install.sh` rotates the EDW superuser password *before* it seeds, so a copy of the
published literal would fail to authenticate from the first login (t_5377b572 /
audit M4).

The ownership is load-bearing: the image entrypoint (`launch-product.sh`) chowns
the workspace to `DBEAVER_UID=8978` and `exec su dbeaver`, so the JVM runs as uid
8978, **not root**. A root-owned 0600 file is unreadable to it — an earlier
revision rendered `POSTGRES_PASSWORD`/`VERISIM_POSTGRES_PASSWORD` there and a
re-seed blanked the console until a container restart (Option B ruling,
2026-12-28; the rendered copy now carries no password and is chowned 8978:8978).

Rotating `POSTGRES_PASSWORD` therefore needs no re-seed for the console: the
connection stores no password, so the next prompt uses the new value.
`bash init.sh --seed-only` only refreshes the user names and the copy's
mode/owner; the server can read it immediately (restart `cloudbeaver` only when
connection definitions themselves change). `scripts/check-conf-drift.sh` reports
the workspace file as STALE if it carries a `password` key, is the wrong
mode/owner, or disagrees with the tree's seed or `global.env`'s user names.

## Key Config Files
- `cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json` — tracked connection definitions (**no passwords**)
- `_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json` — the copy CloudBeaver reads: seeded per host from the seed by `init.sh` (user names only, no password), mode 600 owned by 8978:8978, not in git

## Usage Notes
- **Admin credentials:** `CB_ADMIN_NAME` / `CB_ADMIN_PASSWORD` from `global.env`,
  which `compose.yaml` reads with a `:?` guard — if either is unset the
  container refuses to start rather than silently falling back to a default.
- Connections are pre-loaded — expand the connection tree on the left to browse tables
- SQL editor: right-click a database → SQL Editor
- If connections disappear after a reset, re-run `init.sh` to reseed from `cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json`

## Rotating the admin password
`CB_ADMIN_NAME` / `CB_ADMIN_PASSWORD` are applied by CloudBeaver **only when the
workspace is first initialized**, when they seed the local auth provider into a
brand-new H2 database. Writing a new value into `global.env` on a host whose
workspace already exists changes the env and **not** the credential — the old
password keeps working while both files claim otherwise.

### In place, once the console is reachable

`authChangeLocalPassword` rewrites the credential in the existing store and
touches nothing else — no lost connections, no lost users:

```bash
# 1. record the new value FIRST, so there is always a way back in
NEWPW=$(bash -c 'source <(sed -n "/^generate_cb_admin_password() {/,/^}/p" generate-secrets.sh); generate_cb_admin_password')
#    ... write it into global.env and run python3 global-env-sync.py ...
# 2. then rotate the live credential with NEWPW as both old and new are wrong
#    here: the console's CURRENT password is what you must supply as old.
curl -s -c /tmp/cb.jar -X POST http://localhost:8978/api/gql \
  -H 'Content-Type: application/json' \
  -d '{"query":"query authLogin($provider: ID!, $credentials: Object) { authInfo: authLogin(provider: $provider, credentials: $credentials) { userTokens { displayName } } }","variables":{"provider":"local","credentials":{"user":"admin","password":"<MD5(CURRENT) UPPERCASED>"}}}'
curl -s -b /tmp/cb.jar -X POST http://localhost:8978/api/gql \
  -H 'Content-Type: application/json' \
  -d '{"query":"query authChangeLocalPassword($o: String!, $n: String!) { authChangeLocalPassword(oldPassword: $o, newPassword: $n) }","variables":{"o":"<MD5(CURRENT) UPPERCASED>","n":"<MD5(NEW) UPPERCASED>"}}'
```

**Record the new password before you rotate, never after.** If you shred the
generated value first and the rotation then leaves you unable to log back in,
recovery means the workspace wipe below — and you no longer know what the
credential is supposed to be.

Two traps in that call, both of which produce a misleading error:
- the password is sent as **`MD5(password).toUpperCase()`**, never plaintext —
  the `local` provider declares that parameter `encryption: "hash"` and the
  server compares the hash. A plaintext POST returns "Invalid user
  credentials", indistinguishable from a genuinely wrong password;
- the session is a **`cb-session-id` cookie in the response HEADERS** of
  `authLogin`, not in the body. Skip it and the change-password call answers
  "User must be logged in", which reads like a bad password rather than a
  missing session.

### Losing the password (workspace reset)

If the current password is unknown, the only deterministic path is to wipe the
workspace so auth re-initializes from the env:

```bash
cd ${CONF}/cloudbeaver
docker compose down
rm -rf workspace/.data workspace/GlobalConfiguration   # discards auth + saved connections
docker compose up -d
bash /opt/data-lab/init.sh                             # on the slot: reseed connections
```

**What this costs:** everything under `workspace/`. Saved connections come back
from `init.sh`; any CloudBeaver users created since first init do not. Back up
`_conf/cloudbeaver/workspace` first if that matters.
