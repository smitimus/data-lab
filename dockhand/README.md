# Dockhand

## Access

| Item     | Value                                                        |
|----------|--------------------------------------------------------------|
| URL      | `http://127.0.0.1:3000` **on the slot** — loopback only       |
| Tunnel   | `ssh -L 3000:127.0.0.1:3000 root@<slot>` then `http://127.0.0.1:3000/` |
| Login    | none — auth ships **off** on this stack (no users exist)      |
| Port     | 3000, published on `127.0.0.1` only                           |

There is **no LAN URL**. Since 2026-12-14 (card `t_ce4519d2`) the port is bound to
loopback because the API answers unauthenticated and cannot be made to stop: auth
is the `auth_settings.auth_enabled` row inside `${CONF}/dockhand/db/dockhand.db`,
that directory is re-created by any deploy/reset, and the app re-initialises it
auth-off. The socket behind the API is rw, so a LAN publish was a Docker control
plane for the subnet. Resetting `_conf` cannot undo a bind in `compose.yaml`, which
`deploy.sh` resets to `origin/main` — that is why the fix lives there. Full record:
`docs/accepted-docker-sockets.md`; guard: `e2e-testing/test-dockhand-loopback.sh`
(`--live` checks a slot's listener). The estate's working Dockhand is the central
instance at `https://dockhand.afastbox.com`.

The `admin` / `admin` pair this README used to print was never a real credential on
this stack — it is the app's no-auth fallback, and the tile description that
advertised it was removed with the LAN publish.

## What It Does
Docker stack management UI. Provides a web interface to start, stop, and manage all docker-compose stacks without SSH. All stacks in the data-lab directory are bulk-adopted on first setup via `setup.sh`.

## Key Config Files
- `stacks/dockhand/.env` — `ENCRYPTION_KEY` (generated per install; keep stable — changing it loses stored credentials), `HOST_DATA_DIR` (host-side path to _conf/dockhand)

## Usage Notes
- **Bulk adopt all stacks:** Run `bash setup.sh` after first start (or via Dockhand UI → Import). `setup.sh` and `adopt.py` run **on the slot** and use `http://127.0.0.1:3000`; do not point them at the slot's LAN address.
- **ENCRYPTION_KEY** must be base64-encoded 32 bytes (`openssl rand -base64 32`). Hex format silently fails.
- Stack directories are mounted at matching host paths to avoid path translation issues
- If stacks disappear from the UI, re-run `python3 stacks/dockhand/adopt.py`
- **Do not re-widen the published port** to `3000:3000`. `e2e-testing/test-dockhand-loopback.sh` fails the tree when it stops being loopback, and there is no durable auth to put in front of it.
