# RustFS — the MinIO replacement

**Status:** DEPLOYED. The decision, the gate and the numbers below were committed by
`t_ed910a6f`; the stack swap is `t_2c9dfdd8` (2026-12-09), which put
`rustfs/rustfs@sha256:69bd3c4d…` into `objectstore/compose.yaml` and retired
`minio/compose.yaml`. What the swap measured on dev/106 is recorded on that card; the
re-runnable evidence is the battery below; phase 8c now carries a live
`objectstore :9000/health` surface check in `full-cycle.sh --verify` (register
DEF-06 fixed, `t_15900a17`), while the battery stays the accepted-manual deep
protocol gate. **Re-pinned 2026-12-28** by `t_b575d11a` to
`rustfs/rustfs@sha256:2b7ab5b9…` (1.1.0, published 2026-12-18) after the battery
passed on those bytes first (see *Measured numbers* → 2026-12-28).

## Why the replacement exists at all

`minio/minio` was archived 2026-04-25 and has had no security release since
`RELEASE.2025-09-07`. The two images the stack pins exist in no public registry,
which is why `MINIO_REGISTRY` exists, why its default is the unresolvable
`registry.invalid` sentinel, and why a slot with an unpassed registry fails to
start. The replacement has to remove that cause, not paper over it.

## Decision

**RustFS** — Apache-2.0, published on Docker Hub as `rustfs/rustfs`, 1.0.0 GA
2026-09-16, 1.0.7 published 2026-11-26, 1.1.0 published 2026-12-18 (pinned
2026-12-28 after the same battery passed on the new bytes — a minor bump is
admitted by the gate, not by the tag). One image, publicly digest-pinnable, no
registry indirection.

Alternatives screened on 2026-12-09:

- **SeaweedFS** — S3 is a gateway over a master/volume/filer topology. It works,
  but it is three or four moving parts where the stack has one, and its S3 layer
  does not carry the full object semantics the gate below requires
  (versioning and POST-policy conditions are the two that matter here).
- **VersityGW** — a POSIX-backed gateway, younger, and it does not implement
  object versioning. Versioning is a gate requirement, not a nicety: the
  `reports` bucket is the one place the platform writes a report and can write it
  again, and a backend that cannot keep both has no equivalent of that history.

RustFS was chosen because it is the only candidate that satisfied the whole
battery below *and* reads the existing MinIO data directory directly (see
"Adoption in place"), so the swap needs no data migration.

## What the gate measures

`e2e-testing/test-rustfs-battery.sh` boots the pinned image on a disposable
container, runs the stack's own client path (boto3, path-style, SigV4) against
it, then SIGKILLs the process and restarts it on the same data directory. It is
the admission test for the swap: a release that fails any line does not get
pinned.

```bash
bash e2e-testing/test-rustfs-battery.sh              # expect exit 0
bash e2e-testing/test-rustfs-battery.sh --keep       # leave the container + data dir
bash e2e-testing/test-rustfs-battery.sh --fault wrong-secret   # expect exit 1
bash e2e-testing/test-rustfs-battery.sh --fault bad-bucket     # expect exit 1
grep -n 'rustfs@sha256:' e2e-testing/test-rustfs-battery.sh    # the digest pin
```

Exit codes: `0` every check passed; `1` a check failed (this is what `--fault`
must produce); `2` the run was refused — no docker daemon, the image **could not
be pulled**, boto3 is not importable, or the server never became ready. A
skipped gate is the false pass the script exists to prevent, so an unpullable
pin is a loud failure, never a skip.

**When it runs.** On demand, and whenever the pin moves — that is the point at
which a decision has to be made. It is deliberately not a phase of
`full-cycle.sh`: a cycle runs on a slot whose job is the platform's data, and
this gate needs a disposable container, a Docker Hub pull and boto3 on the host.
**Accepted-manual gate** (register DEF-05, `t_37ce8964`): owner data-dev; trigger
= every `objectstore/` image pin bump, where the battery runs on the new bytes
BEFORE the pin lands and both `--fault` controls must exit 1 (last: 1.1.0 on
prod/109 2026-12-28, 15/15 + SIGKILL/restart durability); unblock condition for
automation = a scheduled/CI host with a docker daemon and boto3. The battery
has no per-cycle caller: phase 8c now probes the running stack's `:9000/health`
surface on every `--verify` (register DEF-06 fixed, `t_15900a17`), which proves
only that RustFS is up — so the battery stays the accepted-manual pre-swap
admission test and pin-bump gate, the record of what the chosen image was
measured to do.

The two `--fault` modes are the non-vacuity controls:

| fault | what is injected | what a green run would mean |
|---|---|---|
| `wrong-secret` | the server boots with a secret the client does not sign with | every authenticated check must FAIL; a pass means the gate cannot fail |
| `bad-bucket` | the battery is ordered to create a bucket name RustFS must refuse | bucket creation must FAIL; a pass means `create_bucket` errors are swallowed |

Checks (15, plus the durability phase):

1. put/get/head with content-type and user metadata
2. missing key -> 404
3. wrong access key AND wrong secret both rejected (`InvalidAccessKeyId` /
   `SignatureDoesNotMatch`)
4. six awkward keys round-trip (spaces, `+`, `%20`, `&`, `=`, unicode, a
   180-character name, a leading dot, `:`) **and** the three shapes RustFS
   refuses do get refused (see "Known deviations")
5. 1,200 keys listed through the paginator (more than one page)
6. 64 MB multipart upload, downloaded again and compared by sha256
7. 200 objects written by 20 concurrent writers, every read verified
8. presigned GET -> 200
9. presigned POST policy: `content-length-range` and `starts-with $key` both
   enforced (oversize -> 400, wrong prefix -> 400)
10. dotted bucket name works path-style
11. versioning enabled, both writes retained as versions
12. server-side copy of the 64 MB object, delimiter listing, `head_bucket`
13. batch delete of 200 keys (`Deleted` counted, no `Errors`, prefix empty)
14. inventory snapshot before the crash
15. final inventory (bucket set, 1,200 pos keys, versions present)

Then: `docker kill -s KILL` (exit code asserted `137`), `docker start` on the
same data directory, and a comparison of the snapshot's bucket counts and
sha256 checksums, plus versioning still enabled.

## Measured numbers

**2026-12-09**, the day this gate was committed:

| what | measured |
|---|---|
| checks | 15/15 PASS, exit 0 |
| cold boot to ready | 115–142 ms (container start ~400 ms), one-off session: 667 ms |
| SIGKILL then restart to ready | 116–121 ms; exit code 137 confirmed; wall 388–491 ms |
| data after the crash | 3 buckets / 1,203 objects in `raw-landing`, both checksums identical, versioning still Enabled |
| RSS after the 1,200-object + 64 MB run | 69.7–70.5 MiB (one-off session: 33 MiB idle, 67 MiB loaded) |
| presigned POST | valid 204, oversize 400, wrong prefix 400 |
| pagination | 1,200 objects over 2 list pages |

Same day, one-off session (rootless podman, image `rustfs/rustfs:1.0.7`), which is
where the CVE-class and adoption evidence comes from:

- Presigned POST policy enforcement holds: the CVE-2026-27607 class (alpha.56–82,
  fixed alpha.83) is about policy conditions not being applied; both conditions
  were rejected correctly here.
- Server-side copy of a 64 MB object, delimiter listing, `head_bucket` and batch
  delete all behave.
- **Adoption in place:** pointed at a copy of the slot's live MinIO data
  directory (`${CONF}/minio`, 17 MB) RustFS listed and read **221/221 keys**,
  including keys carrying `:` and `%`. No data migration is needed — the swap
  card can mount the existing directory.

The gate is the durable record; the one-off numbers are here because they are
the reason the swap was attempted at all. Re-run the gate for current numbers
rather than quoting this table.

**2026-12-28, the re-pin to 1.1.0 (t_b575d11a, CVE decision 2026-12-28).** The
battery was run FIRST on `rustfs/rustfs@sha256:2b7ab5b9…` (1.1.0, published
2026-12-18) before the pin moved, on prod/109 with boto3 1.37.9 (python3-boto3),
a disposable container and a throwaway data directory:

| what | measured |
|---|---|
| checks | 15/15 PASS, exit 0 |
| cold boot to ready | 71 ms (container start 281 ms) |
| SIGKILL then restart to ready | exit code 137 confirmed; 118 ms after restart (wall 339 ms) |
| data after the crash | 3 buckets / 1,203 objects in `raw-landing`, both checksums identical, versioning still Enabled |
| documented refusals | 6 awkward keys round-tripped; `..`, `//` and control-character keys refused with `InvalidArgument` (unchanged) |
| RSS after the 1,200-object + 64 MB run | 300.9 MiB / 12 GiB |
| non-vacuity controls | `--fault wrong-secret` 1/15, rc 1; `--fault bad-bucket` 2/15, rc 1 |

The one-off 1.0.7 numbers above stay as the swap's dated record; this battery is
the admission evidence for the pin now in `objectstore/compose.yaml`. The 1.0.7
CVE acceptance is superseded — the 1.1.0 row reads 0 CRITICAL / 0 HIGH / 0
MEDIUM in `docs/cve-scan-2026-12-28T0630Z.md`.

## Known deviations from S3

**RustFS refuses keys that contain `..`, an empty path segment (`a//b`), or a
control character; it answers `InvalidArgument`. AWS S3 accepts all three.**

This is a documented difference, not a defect, and it is not worked around:

- The data-lab's keys are all `prefix/date/name` shaped (`exec-report/<date>/…`,
  `pos/sales/<date>/page-*.json`, `concurrent/NNN.json`, `bulk/64mb.bin`), so no
  live key is affected.
- Refusing `..` and empty segments is a traversal-shaped input being rejected at
  the object layer. Any future importer that writes such a key would have been
  writing a key S3 clients already normalise; it should not appear.
- The gate asserts the refusal (`InvalidArgument`) rather than skipping the
  shapes, because the pin is a digest: the behaviour cannot change without the
  digest moving, and a silent change in either direction should be looked at.

Everything else checked matches S3 for the operations the platform uses: dotted
bucket names path-style, unicode and percent-bearing keys, 1,000-key pages,
multipart with a checksum, server-side copy, batch delete, versioning, presigned
GET and presigned POST policies.

## Console and ports (for the swap card)

The console is served under `/rustfs/console/` (not `/`), S3 on 9000 and the
console on 9001. The homepage tile href has to follow that path; that change
belongs to the swap card, not here.

## What this card does not change

No stack file outside `e2e-testing/` and `docs/` — `minio/compose.yaml`,
`global.env`, `docs/image-pins.lock` and the homepage were untouched BY THE GATE CARD
(`t_ed910a6f`). The pin entered the stack through the swap card (`t_2c9dfdd8`), which
also re-read the 221 existing objects from the live data directory and wrote the
rollback path down — so those four are now changed, by that card, on purpose.
