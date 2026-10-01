# CloudBeaver

## Access
| Item     | Value                                                        |
|----------|--------------------------------------------------------------|
| URL      | http://YOUR_SERVER_IP:8978                                   |
| Username | value of `CB_ADMIN_NAME` in `global.env` (default: `admin`) |
| Password | value of `CB_ADMIN_PASSWORD` in `global.env` — generated, not published |
| Port     | 8978                                                         |

The password is not in this file, and that is the point (t_29683062). It used to
be documented here as `admin`, hardcoded in `compose.yaml`, and live on every
host seeded from this tree — including a console with interactive SQL against the
EDW superuser. To read it on a host:

```bash
grep '^CB_ADMIN_PASSWORD=' /opt/data-lab/global.env
```

If it says `GENERATE_ME_SECRET`, the host has never run the generator:
`bash generate-secrets.sh`.

## What It Does
Web-based database IDE (DBeaver in a browser). Pre-configured with connections to all databases in the stack:
- **EDW** — `postgres:5432/edw` (postgres/postgres)
- **Verisim Grocery** — `verisim-grocery:5432/grocery` (verisim/verisim)
- **Airflow metadata** — `postgres:5432/airflow` (postgres/postgres)

## Key Config Files
- `_conf/cloudbeaver/GlobalConfiguration/` — connection definitions (seeded from `stacks/cloudbeaver/data-sources.json` by `init.sh`)

## Usage Notes
- **Admin credentials:** `CB_ADMIN_NAME` / `CB_ADMIN_PASSWORD` from `global.env`,
  which `compose.yaml` reads with a `:?` guard — if either is unset the
  container refuses to start rather than silently falling back to a default.
- Connections are pre-loaded — expand the connection tree on the left to browse tables
- SQL editor: right-click a database → SQL Editor
- If connections disappear after a reset, re-run `init.sh` to reseed from `stacks/cloudbeaver/data-sources.json`

## Rotating the admin password
`CB_ADMIN_NAME` / `CB_ADMIN_PASSWORD` are applied by CloudBeaver **only when the
workspace is first initialized**, when they seed the local auth provider into a
brand-new H2 database. Writing a new value into `global.env` on a host whose
workspace already exists changes the env and **not** the credential — the old
password keeps working while both files claim otherwise.

To actually rotate it, reset the workspace so auth re-initializes from the env:

```bash
cd ${CONF}/cloudbeaver
docker compose down
rm -rf workspace/.data workspace/GlobalConfiguration   # discards auth + saved connections
docker compose up -d
```

Read the new password back out of `global.env` and confirm it before you trust it:

```bash
grep '^CB_ADMIN_PASSWORD=' /opt/data-lab/global.env
```

**What this costs:** everything under `workspace/`. Saved connections (reseed
with `init.sh` — see Usage Notes above) and any CloudBeaver users created since
first init are gone. Connections come back from `init.sh`; extra users do not.

Note that CloudBeaver's login form sends the password as
`MD5(password).toUpperCase()`, so anything scripted against the API must hash it
first — a plaintext POST returns "Invalid user credentials" and is
indistinguishable from a genuinely wrong password.
