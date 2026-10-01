# MinIO — S3-compatible object storage

Standalone service, started by `start.sh` as `start_or_fail minio` and stopped first by
`stop.sh`. It joins the external `postgres_postgres_network` so `airflow-worker` reaches it at
`http://minio:9000` by service name. The web console is exposed on the host at `${IP}:9001`
(`admin` / `adminadmin`).

It exists to be the exec report's export target (data-lab#35 / #36): the
`exec_report_s3_export` DAG writes the 8 charts of the "Store — Executive Performance
Overview" dashboard to the `reports` bucket each day, under `exec-report/<date>/`.

## The image is PINNED BY DIGEST, in a registry we control

    image: gitea.afastbox.com/admin/minio@sha256:a1a8bd4ac40ad7881a245bab97323e18f971e4d4cba2c2007ec1bedd21cbaba2
    image: gitea.afastbox.com/admin/mc@sha256:eb4ea9884b77704230e2423e9004d2fa738dc272876b9cc41a297d29443b8780

Versions behind those digests, read from `--version` inside the running containers:
`minio` = **RELEASE.2025-09-07T16-13-09Z** (commit `07c3a429bfed`), `mc` =
**RELEASE.2025-08-13T08-35-41Z** (commit `7394ce0dd2a8`). The two ship on their own
cadence, which is why `mc` trails the server by one release.

A floating tag is not a version, and this image was already the reason the stack could
differ between slots — see the history note in `compose.yaml`.

## Why the repo is `gitea.afastbox.com` and not `quay.io` (261001, t_03f13a8f)

**MinIO retired these community images, and no reachable registry served them
anymore.** Verified 2026-10-01 against live registries, not inferred:

| Source | Result |
|---|---|
| `quay.io/minio/minio`, `quay.io/minio/mc` | `401 UNAUTHORIZED` on anonymous pull — the whole `minio` namespace |
| `docker.io/minio/minio`, `docker.io/minio/mc` | repository deleted upstream; `HEAD` → 404 |
| `ghcr.io`, `mirror.gcr.io`, `registry.k8s.io` | never carried these images |
| `public.ecr.aws` | not published there |

That is upstream image retirement, not a registry outage. No tag pin would have been
re-resolvable on a fresh host either — the `RELEASE.*` tags this stack was supposed to
pin to are simply gone.

So the bytes were **pushed to our own Gitea registry** on 2026-10-01, and the pins moved
to `gitea.afastbox.com/admin/{minio,mc}`. That is the whole reason the repo path is
ours: it is the one registry where a prune, a force-push, or a vendor's decision
cannot take the only copy of these bytes away from us.

### The digests changed, and the runtime did not — this is not a redeploy

The old pins were `sha256:14cea493…` (server) and `sha256:a7fe349e…` (client). Those
were **image IDs / config digests, not registry manifests** — provable because
`RepoDigests` equalled `.Id` on both slots. A pin naming a config digest can never
resolve on a host that does not already hold the bytes, which is exactly why these
pins were described as "records of what the slots run" rather than something a fresh
slot could honour.

Re-pushing the same layer content produces a **real manifest**, which hashes to
`a1a8bd4a…` / `eb4ea988…`. So:

- the running code is unchanged — same config digest (`14cea493…` / `a7fe349e…`),
  same 9 / 6 layers, same `RELEASE.*` versions;
- `docker inspect` on a running `minio`/`minio-init` container still reports the
  **config** digest, so the `--host` check in `verify-image-pins.sh` compares
  `14cea493…`, **not** the new manifest digest;
- to see that the manifest is the one we pinned, ask the registry:
  `bash e2e-testing/lib/registry-digest.sh gitea.afastbox.com/admin/minio sha256:a1a8bd4a…`

### What a fresh slot now needs

A registry credential. Gitea's package registry is private, so pulling these requires
a login — see the "registry access" section below. This is a deliberate trade: a
revocable read-only token is recoverable after a prune in a way that bytes sitting in
one LXC's image store never were.

```bash
# what a fresh slot does first (deploy path, not a human step)
docker login gitea.afastbox.com --username admin --password-stdin < <(get-token)
```

## Registry access

The three byte-preservation-critical images live in our Gitea container registry
under the `admin` owner:

| Image | Repository | Tag |
|---|---|---|
| minio server | `gitea.afastbox.com/admin/minio` | `latest` |
| minio client | `gitea.afastbox.com/admin/mc` | `latest` |
| verisim-grocery | `gitea.afastbox.com/admin/verisim-grocery` | `dev-2026-09-21-0745` |

**The registry is private**, so a pull needs a token. Nothing in the repo carries one.

To re-publish after a deliberate bump (the sanctioned path is in
`docs/image-pins.lock`):

```bash
# on a host that holds the image
docker tag <image> gitea.afastbox.com/admin/<name>:<tag>
docker push gitea.afastbox.com/admin/<name>:<tag>
# then edit minio/compose.yaml AND docs/image-pins.lock in ONE commit
bash e2e-testing/verify-image-pins.sh --online    # confirms the new digest resolves
```

**If you are reading this because you are about to prune a slot: you no longer have
to be afraid of it.** The bytes are in the registry, so `docker system prune` is
recoverable. It was not true before 2026-10-01, when these two images existed only in
dev 106's and test 107's image stores and a prune would have been permanent.

## Operations

```bash
# Start / stop (or use the repo-level start.sh / stop.sh)
cd /opt/data-lab && docker compose -f minio/compose.yaml up -d
cd /opt/data-lab && docker compose -f minio/compose.yaml down

# Health
docker compose -f minio/compose.yaml ps          # minio must be (healthy)
docker logs minio-init                           # ends "bucket 'reports' ready."

# Prove the S3 round trip from inside the worker (this is the exec-report path)
docker exec airflow-worker python3 -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); \
  import export_exec_report as m; s=m._s3_client(); print(s.list_buckets()['Buckets'])"

# What the export DAG has actually written
docker exec airflow-worker python3 -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); \
  import export_exec_report as m; s=m._s3_client(); \
  print([o['Key'] for p in s.get_paginator('list_objects_v2').paginate(Bucket=m.S3_BUCKET) for o in p.get('Contents',[])])"
```

`minio-init` is a one-shot, idempotent job (`mc mb --ignore-existing`): it runs on every
`up`, waits for `minio` to report healthy, and exits 0. `Exited (0)` is its healthy state.

## Config

Credentials and bucket come from `global.env` (`S3_ACCESS_KEY`, `S3_SECRET_KEY`,
`S3_BUCKET`, `S3_REGION`, `S3_ENDPOINT`) via `minio/.env`. The dev defaults are
`admin` / `adminadmin` — MinIO enforces an 8-character minimum on the root password, which
is why the literal `admin` cannot be used. `init.sh` creates `${CONF}/minio` world-writable
so the container user can write `/data`.

`airflow/dags/export_exec_report.py` re-declares these same defaults as module constants
and only honours `S3_*` env overrides when run as a script, not as a DAG task. Keep the
two in sync if you change a bucket name.

## Related

- `reporting/README.md` — the scheduled digest and this bucket's role in it.
- `airflow/dags/exec_report_s3_export_dag.py` — the DAG (`0 6 * * *`, `catchup=False`).
- `docs/image-pins.md` + `docs/image-pins.lock` — the repo-wide pin rule, the
  checker (`e2e-testing/verify-image-pins.sh`) and the reviewed-digest record
  (audit H6, `t_c7a88c03`). That card pinned `dockhand` and `homepage`; the two
  minio images here were pinned by `t_fb328b0c`. As of 2026-10-01 (`t_03f13a8f`)
  every digest in this repo resolves in a registry — including the
  `smiti/verisim-grocery` pin that was ORPHANED (the Docker Hub repo published, but
  under no tag did it publish that digest). Both problems had the same cause class:
  a pin into a registry whose publishing we do not control.
- The CVE scan of these two images is in `docs/cve-scan-2026-10-01.md`:
  **9 CRITICAL / 112 HIGH** on `minio` and **2 CRITICAL / 51 HIGH** on `mc`. The
  `mc` figure is the sharp end — `minio-init` runs it on every `compose up` with the
  S3 root credentials in its environment, and MinIO publishes no newer build to
  re-pin to. **Republishing to our own registry does not fix that**: it makes the
  vulnerable build recoverable, not upgradable. Closing it means a vendor-or-build
  decision (a rebuilt image from source, or replacing MinIO), not a compose edit —
  see the card's option 3.