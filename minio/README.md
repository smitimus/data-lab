# MinIO — S3-compatible object storage

Standalone service, started by `start.sh` as `start_or_fail minio` and stopped first by
`stop.sh`. It joins the external `postgres_postgres_network` so `airflow-worker` reaches it at
`http://minio:9000` by service name. The web console is exposed on the host at `${IP}:9001`;
log in as `S3_ACCESS_KEY` with the password `S3_SECRET_KEY` from `global.env` (both are
generated per host by `generate-secrets.sh` — there is no published root credential, t_521f96b2).

It exists to be the exec report's export target (data-lab#35 / #36): the
`exec_report_s3_export` DAG writes the 8 charts of the "Store — Executive Performance
Overview" dashboard to the `reports` bucket each day, under `exec-report/<date>/`.

## The image is PINNED BY DIGEST, in a registry we control

    image: ${MINIO_REGISTRY:-registry.invalid}/admin/minio@sha256:a1a8bd4ac40ad7881a245bab97323e18f971e4d4cba2c2007ec1bedd21cbaba2
    image: ${MINIO_REGISTRY:-registry.invalid}/admin/mc@sha256:eb4ea9884b77704230e2423e9004d2fa738dc272876b9cc41a297d29443b8780

Versions behind those digests, read from `--version` inside the running containers:
`minio` = **RELEASE.2025-09-07T16-13-09Z** (commit `07c3a429bfed`), `mc` =
**RELEASE.2025-08-13T08-35-41Z** (commit `7394ce0dd2a8`). The two ship on their own
cadence, which is why `mc` trails the server by one release.

A floating tag is not a version, and this image was already the reason the stack could
differ between slots — see the history note in `compose.yaml`.

### `MINIO_REGISTRY` — the one thing a fresh slot must set

These two digests are **not public**, so the host cannot be a literal in the
published file and cannot have a useful default either. It is an env variable, read
by Docker Compose from `minio/.env`, whose value the slot supplies:

| | value | meaning |
|---|---|---|
| slot (required) | the estate's registry host | the registry that holds these bytes |
| unset | `registry.invalid` | RFC 2606 reserved TLD — **never resolves**, so the failure is loud |

The default is deliberately unresolvable. A placeholder that pointed at some
plausible public host would either 404 on every fresh slot or, far worse, quietly
resolve to *different bytes* for the same digest story; `registry.invalid` can do
neither. `pull_policy: missing` means a slot that already holds the image never
contacts a registry at all, so the live slots keep working without the variable —
it is a **fresh-slot** requirement, not an upgrade blocker.

Where the value comes from: `global.env` carries `MINIO_REGISTRY=registry.invalid`
as a committed sentinel (it must never be a real host — that would name the internal
registry in the public mirror), `install.sh` prompts for the real host and
substitutes `YOUR_INTERNAL_REGISTRY`, and `global-env-sync.py` pushes it into
`minio/.env`, which is the file Compose reads.

Two paths set it without a human in the loop, because a slot that never had the
prompt answered kept the sentinel for months and only failed once a cycle reached
phase 4 (kanban `t_4188a74d`, measured on CT107 then CT106 — the images were on both
hosts; only the host name was unset):

- **the deploy path** — `infra/scripts/app-layer.sh` step 4 sets it authoritatively
  beside `IP`/`CONF`/`STACKS`, from `MINIO_REGISTRY`, `INTERNAL_REGISTRY`, or the
  estate's registry (`ESTATE_REGISTRY`, default `gitea.afastbox.com`), and step 5's
  `global-env-sync.py --force` pushes it into `minio/.env`;
- **the failure itself** — `start.sh` refuses a stack whose rendered refs still name
  `registry.invalid`, *before* pulling, and names `MINIO_REGISTRY`, `global.env` and
  the sync command. `full-cycle.sh` reports the same condition as
  `start (MINIO_REGISTRY is the committed sentinel …)` instead of the old
  `start (some stacks)`, so a configuration gap is not read as a stack that is down.

`pull_policy: missing` still means a slot that already holds the images never
contacts a registry, so the sentinel only bites when a container is recreated — which
is exactly what a full cycle does, and why the gap could stay invisible for weeks.

## Why these images are only in our own registry (261001, t_03f13a8f)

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
to the estate's own `admin/` namespace (`${MINIO_REGISTRY}/admin/{minio,mc}`). That is
the whole reason the repo path is ours: it is the one registry where a prune, a
force-push, or a vendor's decision cannot take the only copy of these bytes away from
us. Re-measured 261004 across every public candidate — `docker.io/smiti/minio` 404,
`quay.io` 401, `public.ecr.aws` 401, `mirror.gcr.io` 404, `ghcr.io` no-token — none
of them serves these digests, which is why the host has to be supplied rather than
defaulted.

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
  `bash e2e-testing/lib/registry-digest.sh "${MINIO_REGISTRY}/admin/minio" sha256:a1a8bd4a…`

### A fresh slot needs no credential

**These packages pull anonymously.** Verified 2026-10-01 by deleting the images from a
host that had never run this stack, logging that host out of the registry, and then
pulling the pinned digests with the real `docker` client: all three succeed.

Gitea challenges with `Bearer realm="…/v2/token"` and its token endpoint issues an
anonymous-scope token for these repos, so `docker pull` succeeds with no stored login.
A bare `curl` to `/v2/…/manifests/<digest>` **without** that token exchange returns
401 — that is the unauthenticated challenge, not a refusal, and it is why a naive
probe can make a publicly pullable image look private. If you are writing a checker,
do the token exchange; do not conclude "private" from a raw 401.

Consequence: a fresh slot needs nothing pre-loaded and no secret. It clones the repo
and runs `compose up`.

## Registry access

The three byte-preservation-critical images live in our Gitea container registry
under the `admin` owner. The host is written `$MINIO_REGISTRY` (or
`${VERISIM_IMAGE_PREFIX}` for verisim-grocery, whose project path differs — see that
stack's compose file) because the published copy of this repo must not name it:

| Image | Repository | Tag | Pullable anonymously |
|---|---|---|---|
| minio server | `$MINIO_REGISTRY/admin/minio` | `latest` | yes |
| minio client | `$MINIO_REGISTRY/admin/mc` | `latest` | yes |
| verisim-grocery | `$VERISIM_IMAGE_PREFIX/verisim-grocery` | `dev-2026-09-21-0745` | yes |

The `verisim-grocery` tag is dated rather than `latest` on purpose: a moving tag
under a digest pin is a contradiction, and a dated tag is what a release process
produces. `latest` here on the minio images is harmless because nothing pins the
tag — the pin is the digest, and the digest is what `compose` asks for.

To re-publish after a deliberate bump (the sanctioned path is in
`docs/image-pins.lock`):

```bash
# on a host that holds the image (a login is only needed to PUSH)
docker login "$MINIO_REGISTRY" --username admin --password-stdin
docker tag  <image> "$MINIO_REGISTRY/admin/<name>:<tag>"
docker push "$MINIO_REGISTRY/admin/<name>:<tag>"
# then edit minio/compose.yaml AND docs/image-pins.lock in ONE commit
set -a; . ./global.env; set +a                     # MINIO_REGISTRY must be in scope
bash e2e-testing/verify-image-pins.sh --online     # confirms the new digest resolves
```

**Before you prune a slot, run the check rather than trusting this paragraph:**

```bash
bash e2e-testing/verify-registry-recovery.sh
# REGISTRY RECOVERY: SAFE  -> a prune is recoverable
# REGISTRY RECOVERY: AT RISK -> do NOT prune; the bytes exist in no registry
```

That is the claim this card makes, and it is a check rather than a comment because the
thing it replaced was a comment that was true for months while the bytes stayed in two
LXC image stores.

## Operations

```bash
# Start / stop on the slot (CT107), from the deployed tree's root (or use the repo-level start.sh / stop.sh)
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
`S3_BUCKET`, `S3_REGION`, `S3_ENDPOINT`) via `minio/.env`; the key pair is generated per
host by `generate-secrets.sh` (t_521f96b2), so no published value opens this console.
MinIO enforces an 8-character minimum on the root password, and that floor is why the
tree's *historical* default was the `admin` literal doubled rather than the bare
four-character one — a shorter password leaves MinIO unable to start at all
(`MINIO_MIN_SECRET_LEN` in `install.sh`, the same floor in `generate-secrets.sh`).
`init.sh` creates `${CONF}/minio` world-writable so the container user can write `/data`.

`airflow/dags/export_exec_report.py` still declares those published values as
module-constant fallbacks, and `reporting/schedule_exec_report.py` mirrors them. That is
deliberate, not drift: the fallback is the last resort that keeps the module importable on
a slot that predates the deploy, and the reason is written down in the module. It can
never win on a live stack either — `airflow/compose.yaml` passes `S3_ACCESS_KEY` /
`S3_SECRET_KEY` as `:?` guards, so the container environment always carries the generated
pair. The e2e fixtures build the pre-rotation shape from those same published values
(`e2e-testing/test-full-cycle-no-wipe.sh`). Keep the two files in sync if you change a
bucket name.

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