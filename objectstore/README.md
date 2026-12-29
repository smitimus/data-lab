# Object storage — RustFS (S3-compatible)

Standalone service, started by `start.sh` as `start_or_fail objectstore` and stopped first
by `stop.sh`. It joins the external `postgres_postgres_network` so `airflow-worker` reaches
it at `http://objectstore:9000` by service name. The console is served under
**`/rustfs/console/`** and exposed on the host at `${IP}:9001`; log in as `S3_ACCESS_KEY`
with the password `S3_SECRET_KEY` from `global.env` (both are generated per host by
`generate-secrets.sh` — there is no published root credential, t_521f96b2).

It exists to be the exec report's export target (data-lab#35 / #36): the
`exec_report_s3_export` DAG writes the 8 charts of the "Store — Executive Performance
Overview" dashboard to the `reports` bucket each day, under `exec-report/<date>/`.

## It replaced MinIO on 2026-12-09 (t_2c9dfdd8)

`minio/minio` was archived 2026-04-25 and has had no security release since
`RELEASE.2025-09-07`. More concretely for this stack: **both of its images existed in no
public registry**, which is why it carried `${MINIO_REGISTRY}` with an unresolvable
`registry.invalid` sentinel default, why `install.sh` prompted for an internal registry,
and why `verify-registry-recovery.sh` had a special case for it. RustFS removes the cause:
one public, digest-pinnable image.

The decision record, the alternatives screened (SeaweedFS, VersityGW), the 15-check
solidity battery and the dated numbers are in **`docs/rustfs.md`**. The battery —
`e2e-testing/test-rustfs-battery.sh` — is the pre-swap admission test and remains the
pin-bump gate; it has no automated caller (accepted-manual, register DEF-05: owner
data-dev, run on every `objectstore/` pin bump with both `--fault` controls exiting 1).
The per-cycle surface check is `full-cycle.sh --verify` phase 8c's live
`objectstore :9000/health` probe (register DEF-06 fixed, `t_15900a17`); the deep
protocol battery stays accepted-manual as above.

## The image is PINNED BY DIGEST, from Docker Hub

    image: rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620

Version **1.1.0** (image labels `release: 1.1.0`, `version: v1.1.0`, vcs-ref
`6fcef9a75995…`; published 2026-12-18; re-pinned 2026-12-28 by `t_b575d11a`,
superseding 1.0.7 = `69bd3c4d…`). The digest is the **multi-arch index** digest,
so the same pin resolves on amd64 and arm64; the amd64 child is
`sha256:731e5da6197a…`. A floating tag is not a version — `rustfs/rustfs:1.1.0`
starts moving the moment 1.1.1 publishes, and the bytes that passed the battery are
the bytes this stack must run.

`pull_policy: missing` is kept from the MinIO stack. It is no longer load-bearing (the
image really is pullable anywhere), but it still means a slot that already holds the bytes
never contacts a registry — one less thing a boot depends on.

## Credentials

`RUSTFS_ACCESS_KEY`/`RUSTFS_SECRET_KEY` are wired from `S3_ACCESS_KEY`/`S3_SECRET_KEY`,
the pair `global.env` already carries per host. **No new secret was introduced.** The
export DAG, `reporting/schedule_exec_report.py` and the e2e fixtures all keep reading the
`S3_*` names, so rotation still means: rotate the pair in `global.env`, run
`global-env-sync.py`, recreate `objectstore` + `objectstore-init`.

RustFS enforces a **minimum length of 3 on the access key and no documented floor on the
secret**; the 8-character floor this repo asserts (`MINIO_MIN_SECRET_LEN` in
`generate-secrets.sh` / `install.sh`) is MinIO's, kept because a generated value below it
was the historical trap and there is no reason to relax it.

## Data directory

    ${CONF}/objectstore:/data      # RUSTFS_VOLUMES=/data

The image runs as the `rustfs` user (**uid/gid 10001**) and writes `.rustfs.sys` into that
directory. A rootful bind mount leaves the directory root-owned, so `init.sh` creates
`${CONF}/objectstore` and chowns it to `10001:10001` at mode 750 — **not** world-writable.
`scripts/assert-no-world-writable.sh` guards that rule.

RustFS reads the **existing MinIO on-disk layout directly** — measured 2026-12-09 against a
copy of dev/106's live data directory: 221/221 keys listed and read, including keys
carrying `:` and `%`. So a swap moves no objects. The swap as performed copied
`${CONF}/minio` to `${CONF}/objectstore` and left the original in place as the rollback
path (see *Rollback*).

## Bucket bootstrap without `mc`

`objectstore-init` is a one-shot, idempotent job that keeps `minio-init`'s shape and drops
its `mc` dependency. `minio/mc` is deleted from Docker Hub and 401s on quay, so the old
bootstrap could only run where the bytes already existed — one of the two images the estate
had to republish privately. It is replaced by public, digest-pinned **`amazon/aws-cli`**
(2.44.8, index `sha256:907b541299a1…`, re-pinned 2026-12-28 by `t_b575d11a` from
2.43.5 = `3919b7ef…`):

```sh
until aws --endpoint-url "$S3_ENDPOINT_URL" s3api list-buckets >/dev/null 2>&1; do sleep 1; done
aws --endpoint-url "$S3_ENDPOINT_URL" s3api head-bucket --bucket "$S3_BUCKET" 2>/dev/null \
  || aws --endpoint-url "$S3_ENDPOINT_URL" s3api create-bucket --bucket "$S3_BUCKET"
```

`head-bucket` returns 404 for a missing bucket, so the `||` arm creates it once and does
nothing afterwards. Measured against the pinned RustFS image on 2026-12-09: head-bucket on a
missing bucket → `An error occurred (404)`; `create-bucket` → `{"Location":"/reports"}`;
head-bucket again → exit 0. Re-verified 2026-12-28 with the 2.44.8 client against the 1.1.0
pin on a disposable container: the same three answers (404 rc 254, `{"Location":"/reports"}`,
exit 0). Its `Exited (0)` is the healthy state; `docker logs
objectstore-init` ends `objectstore-init: bucket 'reports' ready.`

## Operations

```bash
# On a slot, from the deployed tree's root (or use the repo-level start.sh / stop.sh)
cd /opt/data-lab && docker compose -f objectstore/compose.yaml up -d
cd /opt/data-lab && docker compose -f objectstore/compose.yaml down

# Health — the container must be (healthy); /health answers with the version
docker compose -f objectstore/compose.yaml ps
docker logs objectstore-init                     # ends "bucket 'reports' ready."
curl -fsS http://127.0.0.1:9000/health           # {"service":"rustfs-endpoint","status":"ok",…}

# Prove the S3 round trip from inside the worker (this is the exec-report path)
docker exec airflow-worker python3 -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); \
  import export_exec_report as m; s=m._s3_client(); print(s.list_buckets()['Buckets'])"

# What the export DAG has actually written
docker exec airflow-worker python3 -c "import sys; sys.path.insert(0,'/opt/airflow/dags'); \
  import export_exec_report as m; s=m._s3_client(); \
  print(len([o['Key'] for p in s.get_paginator('list_objects_v2').paginate(Bucket=m.S3_BUCKET) \
             for o in p.get('Contents',[])]))"
```

## Known deviation from S3

RustFS refuses keys containing `..`, an empty path segment (`a//b`) or a control character
and answers `InvalidArgument`; AWS accepts all three. Nothing in the data-lab writes those
shapes (every live key is `prefix/date/name`). Recorded in `docs/rustfs.md` and asserted by
the battery rather than worked around.

## Rollback to MinIO (kept until the soak card passes)

The swap deliberately leaves everything a rollback needs in place:

1. **The old image is still in the slot's Docker store** — it is not removed by the swap
   (`docker images | grep admin/minio`). Nothing prunes images on these slots.
2. **The old data directory is untouched** — the swap *copied* `${CONF}/minio` to
   `${CONF}/objectstore`; RustFS never wrote into `${CONF}/minio`.
3. **The old compose file is in git** — `git show <swap-commit>^:minio/compose.yaml`.
   `MINIO_REGISTRY` is still in `global.env`, so the old file renders as it did.

To roll back on a slot:

```bash
cd /opt/data-lab
docker compose -f objectstore/compose.yaml down          # removes objectstore + init
git checkout <swap-commit>^ -- minio/compose.yaml        # or: git revert <swap-commit>
chown -R 0:0 _conf/minio                                 # the uid the MinIO image ran as
python3 global-env-sync.py                               # refreshes minio/.env
docker compose -f minio/compose.yaml up -d               # minio + minio-init
```

The two containers are mutually exclusive on ports 9000/9001, so take the new stack down
first. `_conf/objectstore` can be left in place; it is only read by RustFS.

After the soak card passes, the rollback path is retired: `${CONF}/minio` is deleted and
this section goes with it.

## Related

- `docs/rustfs.md` — why RustFS, the battery, the dated measurements, the deviation.
- `docs/image-pins.md` + `docs/image-pins.lock` — the repo-wide pin rule, the checker
  (`e2e-testing/verify-image-pins.sh`) and the reviewed-digest record (audit H6).
- `reporting/README.md` — the scheduled digest and this bucket's role in it.
- `airflow/dags/exec_report_s3_export_dag.py` — the DAG (`0 6 * * *`, `catchup=False`).
- The CVE scan of this pin is in `docs/cve-scan-*.md`; the newest record
  (`docs/cve-scan-2026-12-28T0630Z.md`) names `rustfs/rustfs@2b7ab5b9…` (0/0/0).
