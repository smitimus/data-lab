# MinIO — S3-compatible object storage

Standalone service, started by `start.sh` as `start_or_fail minio` and stopped first by
`stop.sh`. It joins the external `postgres_postgres_network` so `airflow-worker` reaches it at
`http://minio:9000` by service name. The web console is exposed on the host at `${IP}:9001`
(`admin` / `adminadmin`).

It exists to be the exec report's export target (data-lab#35 / #36): the
`exec_report_s3_export` DAG writes the 8 charts of the "Store — Executive Performance
Overview" dashboard to the `reports` bucket each day, under `exec-report/<date>/`.

## The image is PINNED BY DIGEST

    image: quay.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e
    image: quay.io/minio/mc@sha256:a7fe349ef4bd8521fb8497f55c6042871b2ae640607cf99d9bede5e9bdf11727

Versions behind those digests, read from `--version` inside the running containers:
`minio` = **RELEASE.2025-09-07T16-13-09Z** (commit `07c3a429bfed`), `mc` =
**RELEASE.2025-08-13T08-35-41Z** (commit `7394ce0dd2a8`). The two ship on their own
cadence, which is why `mc` trails the server by one release.

A floating tag is not a version, and this image was already the reason the stack could
differ between slots — see the history note in `compose.yaml`. Pinning records the bytes
that are actually running; it does not change them.

## What you must know before you touch this: these images cannot be re-pulled

**There is no registry left that serves them.** Verified 2026-10-01 against live
registries, not inferred:

| Source | Result |
|---|---|
| `quay.io/minio/minio`, `quay.io/minio/mc` | `401 UNAUTHORIZED` on anonymous pull — the whole `minio` namespace |
| `docker.io/minio/minio`, `docker.io/minio/mc` | repository deleted upstream; `HEAD` → 404 |
| `ghcr.io`, `mirror.gcr.io`, `registry.k8s.io` | never carried these images |
| `public.ecr.aws` | not published there |

So the `RELEASE.*` tags this stack was supposed to pin to are gone upstream — that is
upstream image retirement, not a registry outage, and no tag pin would have been
re-resolvable on a fresh host either. The 2026-09-20 repoint to quay.io bought time; it
did not find a durable source.

Consequences, stated plainly:

- **dev (106) and test (107) are the only two places these bytes exist.** Both hold
  identical `RepoDigests` for both images (verified 2026-10-01). Do **not** prune them on
  either host.
- `pull_policy: missing` is set on both services so `compose up` does not chase a manifest
  that does not exist. A host that holds the image starts; a host that does not gets a
  loud pull failure at `compose up` instead of silently coming up on different bytes.
- A fresh slot cannot bring up `minio` until the bytes are vendored somewhere we control
  (`docker save` into a tarball under the deploy tree, or a registry we own). **That is
  the open follow-up, not this file.** If you need it, do not work around it by putting
  `:latest` back — see the `PINNED BY DIGEST` comment on the `image:` line.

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
  minio images here were pinned by `t_fb328b0c`. It also found that this stack's
  pin is registry-RETIRED while `smiti/verisim-grocery`'s is ORPHANED (the repo
  publishes, but under no tag does it publish that digest) — different problems,
  both meaning a fresh slot cannot rebuild, and both tracked on `t_03f13a8f`.
- The CVE scan of these two images is in `docs/cve-scan-2026-10-01.md`:
  **9 CRITICAL / 112 HIGH** on `minio` and **2 CRITICAL / 51 HIGH** on `mc`. The
  `mc` figure is the sharp end — `minio-init` runs it on every `compose up` with the
  S3 root credentials in its environment, and no registry serves a newer build to
  re-pin to. That is a vendor-or-build decision, not a compose edit.