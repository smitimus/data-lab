# Accepted `/var/run/docker.sock` mounts

The stack's **accepted** set of containers that hold the Docker socket. Anything
holding this socket is **root-equivalent on the host** — a compromise of that
container is a compromise of the machine, identical to membership of the host's
`docker` group.

- **Owner:** audit C3 (`t_e059c85d`)
- **Last verified:** 2026-10-01, on CT106 `dev` (192.168.3.6), live `docker inspect`
- **Enforced by:** `e2e-testing/test-accepted-sockets.sh`

## The accepted set (2 services)

| Service | File | Why the socket is required | Residual risk |
|---------|------|----------------------------|---------------|
| `homepage` | `homepage/compose.yaml` | Label-based **service auto-discovery**. Live `GET /api/services` returns every tile with `"server":"my-docker"`, i.e. homepage asks the daemon for each service. Without it the dashboard renders nothing. | Root-equivalent, mitigated upstream: homepage runs no user-supplied code and has no inbound write path. LAN-bound, not internet-facing. |
| `dockhand` | `dockhand/compose.yaml` | Dockhand *is* a Docker management UI. The socket is the product, not an accident. | **Loopback-only since 2026-12-14** — the unauthenticated API is no longer a LAN surface. See "dockhand: closed by a loopback bind" below. Still root-equivalent to anything already running on the guest. |

## Explicitly NOT accepted (and removed)

**All of `airflow` — 6 services.** `airflow-apiserver`, `airflow-scheduler`,
`airflow-dag-processor`, `airflow-triggerer`, `airflow-worker`, `airflow-init`.

These inherited the socket from the shared `&a1` YAML anchor on
`x-airflow-common`, so a mount added for one service silently reached all of them
— the reason the count was 8 resolved services / 7 running containers rather than
the 3 the repo's declarations suggested. Two independent reasons the capability was
unused:

1. It was added for a **Meltano** trigger (`airflow/compose.yaml:22`). Meltano
   left the stack in `8cee1bd`; ingestion is API-only now.
2. **No DAG reaches it.** Every `docker exec` in `airflow/dags/` sits inside a
   docstring telling a human to run it *from the host*. The tasks are
   `BashOperator(dbt ...)` and `PythonOperator`; `docker` appears in no `.py` file
   in the repo (no SDK import, no subprocess call). Verified on the live instance:
   no process in any airflow container holds the socket open.

The `DOCKER_GID` `group_add` that existed to open that socket was removed with it,
along with the `DOCKER_GID` / `DETECT_ME_DOCKER_GID` installer plumbing.

## Why nothing here uses `:ro`

Do not "fix" a surviving mount by appending `:ro`. It does not work on a Unix
socket, and assuming it does is worse than leaving the mount alone.

Measured on CT106, 2026-10-01, with a throwaway container:

    docker run --rm -v /var/run/docker.sock:/var/run/docker.sock:ro docker:cli \
      -c 'docker run --rm alpine:3 echo ESCALATION_OK'
    ESCALATION_OK

`:ro` restricts *writing to the socket file*, not the operations issued over it.
Every docker API call is a write at the protocol level, so a read-only bind leaves
container-creation — and therefore root on the host — fully available. Real
containment means a socket **proxy** that filters the API (e.g. Tecnativa's
`docker-socket-proxy`) or not mounting the socket at all.

## What the walk counts as a stack

The audit reads every `compose.yaml` in the tree, so it must never read output as if
it were the record. Two directories are output and are pruned in ONE place
(`OUTPUT_DIRS` in `e2e-testing/test-accepted-sockets.sh`):

| Directory | What it holds | Why it is not a stack |
|-----------|---------------|-----------------------|
| `logs/` | throwaway stacks rendered by other e2e tests (nine per variant, kept for post-mortem) | test output; those fixtures mount the socket on purpose (t_7b25545b) |
| `_backups/` | a slot's credentials-rotation copies (`_backups/cred-rotation-<tag>/compose.yaml`) | untracked, slot-only, and a copy can predate a socket removal — on test/107 the walk read 10 stacks against a recorded 9 (t_74d74b1f) |

The audit **prints** what it pruned and asserts the scope on every run: every
top-level `*/compose.yaml` on disk must still be in the list, nothing under an
output directory may be in it, and everything the prune dropped must be under one.
`bash e2e-testing/test-accepted-sockets.sh --list-stacks` shows the list, its count
and the exclusions without needing docker — the cheap way to compare a clean
checkout against a slot. A new output directory goes into that one list, never into
a private copy of the `find`: a verification that reads the wrong set is the failure
this audit exists to catch.

## dockhand: closed by a loopback bind (2026-12-14, card `t_ce4519d2`)

Found while verifying the above, on 2026-10-01. It was fixed on 2026-10-01
(`t_0452633c`: `/api/stacks` and `/api/containers` → 401, one admin user,
`auth_enabled=1`) — and the fix **did not survive**, twice, for the same reason.
That is the part worth keeping:

- Dockhand's auth is not an environment variable. It is a row in
  `${CONF}/dockhand/db/dockhand.db` (`auth_settings.auth_enabled`) plus a `users`
  row. `DOCKHAND_*` in the image build has no auth switch at all.
- `${CONF}/dockhand` is derived state. Any deploy/reset re-creates it empty and the
  app re-initialises the DB **auth-off** on first boot. Measured on `test`/107:
  the tree redeployed at 2026-12-13 22:52–22:54 (container `StartedAt`
  22:53:33Z), the DB row reads `auth_settings.created_at == updated_at ==
  22:53:35` with `users` = 0 and `auth_enabled` = 0, and when re-probed at
  2026-12-14 02:20–02:40Z (3.5 h later) the API was answering 200 with no
  credential again (from the LAN listener `0.0.0.0:3000`: `/api/stacks`
  200, 41,654 B; `/api/containers?env=1&all=true` 200, 55,871 B;
  `/api/users` 200 `[]`; `/api/auth/tokens` 400 "Authentication is not enabled").
  No session probed the API in the 22:53 minute — that clock is the DB row's
  `created_at`, not a probe time.
  A DB-only fix is therefore a fix that lasts until the next deploy.

The durable half is the **publish binding**, because it lives in a file
`deploy.sh` resets to `origin/main` and no `_conf` wipe can undo it:

```yaml
    ports:
      - 127.0.0.1:3000:3000
```

Consequences, all measured on `test`/107 after the change (see the card):

- Nothing off the guest can reach the API: `GET http://192.168.3.7:3000/api/stacks`
  and `/api/containers` are **connection refused**, `ss -ltn` on the slot shows
  `127.0.0.1:3000` only, and `docker port dockhand` prints `127.0.0.1:3000`.
- The UI still works on the slot (loopback `GET /` → 200), through an ssh tunnel:
  `ssh -L 3000:127.0.0.1:3000 root@<slot>`.
- `setup.sh` / `dockhand/adopt.py` run **on the slot** and now use
  `http://127.0.0.1:3000`; the old `${IP}:3000` URL would have sat in `wait_for`
  and failed the first-time adopt.
- The homepage tile lost its `homepage.href` (a dead LAN link) and its
  `admin/admin` description (a credential this stack never had — auth ships off,
  and this instance has 0 users, so nobody can log in even if it were enabled).

Residual risk, stated plainly: the socket mount remains (the UI is its product),
so a process **already running on the guest** still has root-equivalence through
dockhand — that is the same capability the socket grants directly. Auth remains
off. What is gone is the *unauthenticated network* path to it. Retiring the stack
outright (the estate's working Dockhand is the central instance) stays a product
decision; loopback binding is what makes waiting for that decision safe.

Enforced by `e2e-testing/test-dockhand-loopback.sh` — tree mode resolves
`dockhand/compose.yaml` through `docker compose config` (so a widened publish fails
the PR), `--live` asserts the slot's listener, and a red control re-widens a
throwaway copy to prove the guard can fail.

## Changing the accepted set

1. Edit this table — it is the source of truth, not the other way round.
2. Run `bash e2e-testing/test-accepted-sockets.sh`. It resolves each
   `compose.yaml` through `docker compose config` (so YAML anchors and merge keys
   are expanded exactly as the daemon sees them) and fails on any socket mount or
   `group_add` outside the table above. It needs the docker CLI but **not** a
   running daemon, and it works on a bare checkout with no rendered `_conf/`:
   every `:?` variable the seven guarding stacks declare (`POSTGRES_PASSWORD`,
   `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `CB_ADMIN_NAME`, `CB_ADMIN_PASSWORD`,
   `AIRFLOW_WWW_USER_PASSWORD`, `SUPERSET_ADMIN_PASSWORD`,
   `VERISIM_POSTGRES_USER`, `VERISIM_POSTGRES_PASSWORD`, `MARMOT_DB_PASSWORD`,
   `MARMOT_ENCRYPTION_KEY`) is filled with interpolation-only placeholders when
   unset, so what is audited is the *resolved set*, never a partial one.
3. A stack the resolver cannot read is **refused** (exit 2, named) rather than
   skipped: a skipped stack used to be compared as if it held nothing, and on a
   bare checkout that made the accepted-set check run on 7 of 9 stacks and report
   `ok` (`t_be4787ed`). If you see the refusal, fix the interpolation input — do
   not widen the accepted set to match a truncated resolution.
4. If you add an accepted service, say what it needs the socket for *and* what its
   residual root-equivalent risk is. "It seemed convenient" is not a rationale;
   both of the survivors are justified by a mechanism that stops working without it.