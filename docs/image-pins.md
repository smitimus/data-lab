# Image pins — the rule, the checker, and how to update one

Audit finding **H6** (card `t_c7a88c03`). The finding was that four images rode a
floating tag, so a rebuild silently changed the base image with no diff and no CVE
scan. Fixing the tags was the easy half. This file is the half that keeps the fix
from decaying.

## The rule

Every `image:` line in this repo names **bytes**, not a name:

```yaml
image: ghcr.io/gethomepage/homepage@sha256:62d91aa4…   # v2.9.1
```

- **No `:latest`** — ever, in any compose file. Not as a stopgap, not "temporarily
  while we sort out the digest". A floating tag is the exact condition H6 describes.
- **Digest, not version tag** — a version tag can be re-pushed under by its
  publisher with no change to this file. `postgres:18` and `superset:4.1.2` are still
  on version tags; they are *warnings*, listed on every run, and can be promoted to
  failures with `--require-digest`. They are not H6, and treating them as H6 would
  bury the signal.
- **`pull_policy: missing`** on every digest-pinned service, so a host that already
  holds the exact bytes does not chase a manifest at `compose up`.
- **The version goes in a comment**, not in the `image:` line. Bytes on the line,
  the human-readable release next to it.

## Why the pin needed a second file

Writing the digest was necessary and **not sufficient**. Measured on 2026-10-01
while building the checker: re-pointing `dockhand`'s `image:` to a *different but
perfectly valid* digest — a real one, `fnsys/dockhand` v1.0.50, HTTP 200 from
Docker Hub — left every other check green and the checker reporting `PASS`.

That is H6's second pitfall exactly: *a pin that is never verified against
something is just a slower `:latest`.* A compose file cannot carry the record of
which digest was reviewed, because whoever re-pins writes the new value into the
same line the old one was on.

So the reviewed digests live in **[`image-pins.lock`](image-pins.lock)** — a
separate committed file. Re-pointing only the compose file is now a **failure**,
and it is test case 3 in `e2e-testing/test-image-pins.sh`.

## The checker

```bash
bash e2e-testing/verify-image-pins.sh                          # offline, fast
bash e2e-testing/verify-image-pins.sh --online                 # + registry reachability
bash e2e-testing/verify-image-pins.sh --host root@192.168.3.7 --ssh-key ~/.ssh/hermes_migration
bash e2e-testing/verify-image-pins.sh --json /tmp/pins.json   # machine-readable
bash e2e-testing/verify-image-pins.sh --require-digest         # promote version tags to failures
bash e2e-testing/test-image-pins.sh                            # the negative tests
```

What each mode proves:

| Mode | Proves | Needs |
|---|---|---|
| default | no floating tag; every pin is a well-formed digest; `pull_policy` present; record matches `image-pins.lock` (each `${VAR:-default}` reduced to its default on both sides) | nothing |
| `--online` | each pinned digest **still resolves** in its registry — probed at the host the *environment* supplies for an interpolated ref, always at the digest the *tree* pins. A pin whose host is still a reserved `.invalid` sentinel is reported as **not probed** (named and counted, never a failure and never silent). Since 261209 no pinned ref carries a sentinel (MinIO's two did; the objectstore stack is public), so the not-probed path has no live caller — it stays because it is the correct handling of a `.invalid` host, and its unit coverage is cases 11–14 of `test-image-pins.sh` | network |
| `--host <t>` | the **running** container's image id equals the pin, read from `docker`; for an interpolated digest (`repo@${VAR:-sha256:…}`) the slot's stack `.env` also carries an ACTIVE `<VAR>` equal to the reviewed pin (check G) | ssh + docker on the target |
| `--require-digest` | version tags fail too (not H6; opt-in) | — |

`--host` is the one that closes the loop. The finding this card exists for is a
compose file that disagrees with what runs, so the runtime check reads the digest
back off the container rather than trusting the record. A pin that no longer
matches a running slot is reported as **divergence**, not silently accepted.

### `--host` also requires the site-local `.env` pin

For a pin whose DIGEST is an interpolation (`verisim-grocery`'s
`docker.io/smiti/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:…}`) the slot is
supposed to override the tree's default from its gitignored `.env`. Check F alone is
blind to that pin being absent whenever the default equals the reviewed digest: on
2026-12-29 a re-provision of prod/109 wiped `verisim-grocery/.env`'s
`VERISIM_IMAGE_DIGEST`, and `--online --host` read `PASS (60 assertions)` through the
whole unpinned window because the running container matched the fallback (t_61dba14b).
The next tracked fallback bump would then have moved the slot with no alarm — exactly
what the site-local pin exists to prevent (t_66647bbd).

Check G reads the slot's stack `.env` over the same ssh — the stack dir comes from
the running container's `com.docker.compose.project.working_dir` label, and only the
one named key is read, never the whole file. It fails, naming the slot and the stack,
when:

- there is **no active `<VAR>`** — `.env` missing, the line commented out, or the
  assignment empty (compose's `:-` treats empty as unset, so the default is used):
  `slot <ssh-target> (<stack>): no .env pin …`;
- the value is **not `sha256:<64 hex>`** (compose cannot resolve a valid image);
- the value **disagrees with the reviewed tree pin** (the slot would resolve compose
  to a digest `docs/image-pins.lock` does not name).

An active pin equal to the reviewed tree pin passes and is asserted by name. A
re-provision starts from a fresh tree and loses `.env` (a normal `deploy.sh` excludes
`*/.env` and preserves it); restore it with the stack's `pin-image.sh`. Negative
coverage is cases 21–27 of `e2e-testing/test-image-pins.sh` — including the acceptance
case where the pin is cleared while the running digest equals the fallback.

### Interpolated refs are compared by their DEFAULT

An `image:` line may name its registry host or its digest through compose
interpolation — `…/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:…}`. A slot
supplies the real digest in its `.env`; the default is what a clone with no `.env`
gets. Since 261219 every live pin names its registry host LITERALLY (grocery:
`docker.io/smiti`) — the registry-prefix indirection
`${VERISIM_IMAGE_PREFIX:-docker.io/smiti}` was RETIRED 2026-12-19 (t_18b938c5)
because the estate registry lane stopped receiving images (t_563c72f1) and no
slot may select it any more. `infra/scripts/app-layer.sh` no longer needs to set
a prefix beside `IP`.

MinIO's two pins used to be the other example, written as
`${MINIO_REGISTRY:-registry.invalid}/admin/minio@sha256:…`. They are gone with the stack
(t_2c9dfdd8): the objectstore stack pins public digests with no `${…}` group at all, so
`registry.invalid` now appears in no live ref. `MINIO_REGISTRY` itself is still in
`global.env` — it is removed with the rest of the registry apparatus by a follow-up card.

`verify-image-pins.sh` therefore reduces every `${VAR:-default}` group to `default`
on **both** sides — the compose `image:` line and the lock key — before it classifies
or compares anything, and then compares the reduced forms exactly. Three
consequences worth knowing:

- A lock key may be written either way, the interpolation or the resolved text. They
  are the same claim, and both are compared as the same string.
- A group with **no** default (`${VAR}`) is a **hard failure**, not a warning: its
  address depends on a slot's environment, so no committed record can be compared to
  it. Refusing to guess is what keeps the next env indirection from re-blinding the
  gate.
- The default is a statement about the *tree*, not about a running slot. What a slot
  actually pulls is a different question, asked of docker by `--host` (check F). A
  default that diverges between compose and the lock still fails, which is the case
  that matters for a fresh clone.

**The 261116 regression this closes (t_3ad51939).** `t_66647bbd` (261025) moved the
verisim digest behind `${VERISIM_IMAGE_DIGEST:-sha256:…}` while the lock kept the bare
digest. The checker compared exact strings, so the pair never matched — and worse, the
ref no longer contained a literal `@sha256:`, so it did not even classify as a digest
pin. It was reported as *"pinned to a VERSION tag, not a digest"* and skipped checks
B, C, D-forward and E. Measured on origin/main `b873e9f`: the same **4 BAD / 23
assertions** on a correct tree and on a tree whose verisim digest had been re-pointed
to an unreviewed one — the gate could not tell the two apart. That is H6's thesis
applied to the checker itself, and it landed on the one pin whose loss has already
cost data dirs. Cases 9d–9g of `e2e-testing/test-image-pins.sh` now hold it: a
re-point inside the interpolation fails, a re-point in the lock fails, a group with no
default fails as not-checkable, and a resolved-literal lock key still passes.

### `--online` probes the host the environment supplies — and says when it cannot

Checks A–D use the default and nothing else, because they ask about the *tree*. Check E
asks a *registry* a question, and a default is not always an address:
`${MINIO_REGISTRY:-registry.invalid}` used to resolve to `registry.invalid`, a reserved
(RFC 2606) name that can never resolve, because no public registry served those digests.
Handing it to the probe produced a transport error and a **standing false failure**:
`--online` could not exit 0 on a correct tree, anywhere — including on a slot, since the
documented slot procedure supplied nothing. A gate that always fails is a gate people learn
to skip, so check E alone resolves interpolation against the
**environment** (compose precedence: exported wins, otherwise the default) and probes
that host. Two limits, both deliberate:

- **The digest stays the tree's.** Check E asks whether the *recorded* digest can still
  be re-fetched, so an exported `VERISIM_IMAGE_DIGEST` cannot move the probe target. A
  re-pointed digest therefore goes red under `--online` exactly as it does offline.
- **A host that is still `*.invalid` is NOT PROBED.** It cannot resolve by design, so a
  transport failure there is a fact about the placeholder, not about the image. The
  pins are named, counted (`"not_probed": N` in `--json`) and printed on **stderr** so
  `--quiet` cannot bury them, with the one command that would change it. Anything else
  — a real host that will not answer — is still a failed probe and still a failure.

So `--online` has three outcomes per pin rather than two, and they must not be
conflated:

| outcome | meaning | verdict |
|---|---|---|
| resolves | the registry serves that digest | pass |
| does not resolve | the registry answered, and the digest is gone | **failure** (unless `--allow-unreachable`) |
| not probed | the host is the committed sentinel — no slot told this run where its registry is | neither: counted and named |

**No live pin is in the sentinel state since 261209.** MinIO's two were; the objectstore
stack pins public digests, so a plain `--online` now probes every pin on every tree. The
not-probed path is kept because a `.invalid` host is still the correct thing to refuse to
probe, and it is exercised by a fixture rather than by the tree (cases 11–14 of
`e2e-testing/test-image-pins.sh`, which plant a sentinel ref and a stub probe, so they hold
with no network).

For an interpolated ref whose host a slot supplies, name the variable the ref uses.
Since 261219 no live pin interpolates its registry HOST — the grocery pin names
`docker.io/smiti` literally and the sentinel path is fixture-only (above) — so this
is the form for a pin that reintroduces a host interpolation:

```bash
<HOST_VAR>=<host>/<namespace> bash e2e-testing/verify-image-pins.sh --online
```

That is worth doing rather than accepting a skip: with the host supplied, a digest
re-pointed in **both** files — the shape that leaves check D nothing to compare — is
still caught by the probe, and without it, that pin is unverified.

### The three states, and why the distinction matters

A grep cannot tell these apart, which is the whole reason the script exists:

1. **Pinned, registry-reachable** — a fresh slot can rebuild from scratch.
2. **Pinned, registry-retired / orphaned** — the pin is correct and locally
   verifiable, but nothing can re-fetch the bytes. *Not* a failure of the pin; a
   failure of the rebuild path. Two causes, and they need different owners:
   - **RETIRED** — the publisher withdrew the image. `quay.io/minio/*` (quay 401s
     the whole namespace, Docker Hub 404s).
   - **ORPHANED** — the repo is alive and publishing, but *this digest* is under no
     tag. `smiti/verisim-grocery` before 261001: 18 published tags, live `latest`,
     and `sha256:39f53c44…` under none of them. Verified by walking every tag, not
     inferred from one 404.
3. **Pinned, locally-only** — consequence of (2): the bytes exist only where they
   already are. Before 261001, dev 106 and test 107 were the only holders of both
   minio images, so a prune on either was unrecoverable. **No pin is in this state
   now**: python, dockhand, homepage, verisim, rustfs and the aws-cli bootstrap all
   resolve from a public registry (re-measured 261207/261209); the two MinIO pins that
   used to sit here were removed with the stack on 261209 (t_2c9dfdd8), and nothing
   pinned today needs a slot-supplied host. The state stays in the taxonomy because
   the next orphan will look exactly like this — `e2e-testing/verify-registry-recovery.sh`
   still asks the registry *and* the local image store, so it can tell "registry says
   no" from "this host holds it".

`--allow-unreachable` downgrades state 2 to a warning. It is off by default because
the point of surfacing it is that the rebuild path is broken and needs an owner.

## Slot-local pins — a container a slot runs that the deploy tree does not own

The gate walks the `image:` lines it finds in the tree; a stack **outside** `/opt/data-lab`
has none, so it is the gate's blind spot. Almost everything out there is not data-lab's
(the infra app layer's `pg-exporter`, `/opt/pg-exporter`), but one container is a real
estate component that must stay: **`hawser`**, the Dockhand edge agent that carries
Dockhand env 10 (`test`) — the transport the homelable canvas and the hourly docker-sync
read test/107 through (re-seated there 2026-12-23 by `t_174f1571`).

It cannot move into the tree: `start.sh` starts every tree stack on **both** slots, and
prod/109's Dockhand env 8 (`S4N`) is a direct socket — a second hawser there would
register a **prod** docker socket in the test env. So it is recorded as a **slot-local
pin**: a normal lock line whose comment opens with the marker

    [slot-local host=<ssh-target> container=<name>]

e.g. `ghcr.io/finsys/hawser@sha256:a4eb7980…  # [slot-local host=root@192.168.3.7 container=hawser] 0.2.54 …`
(`docs/image-pins.lock`, section "SLOT-LOCAL"). What `verify-image-pins.sh` does with it:

- it is **excluded from the tree-pin comparison in both directions** — a tree `image:`
  line still needs an ordinary record line, and the reverse arm ("lock entry nothing
  pins") judges tree keys only, so a slot-local line is never called stale;
- it is **asserted on its own** offline (64-hex digest, `host=`, `container=` in the marker);
- `--online` probes its digest in its registry (ghcr.io is public);
- `--host` reads `docker inspect --format '{{.Image}}' <container>` **off the slot the
  line names**; on the other slot the line is a note, never a failure (prod/109 does not
  run it);
- § Current state below still carries a row for it — the table↔lock check is both-ways,
  so a lock line with no table row fails `test-image-pins.sh`.

The compose file itself lives on the slot — `/opt/hawser/compose.yaml`, sha256
`7d6357e2ffa4…` at 2026-12-29 — and is deliberately not in the tree; its token is
`/root/.hawser.env` (0600 root, one `TOKEN=` line), never in git. **A slot rebuild drops
both** (`/opt/hawser`, `/root/.hawser.env`): re-seat from that compose plus a fresh
Dockhand token (`POST /api/hawser/tokens`, env 10), as `slots.md` already notes.

The 107-only inventory after `t_a8d741e7` (2026-12-29): `docker ps -a` on test/107 is
27 containers — 24 from the 11 tree stacks, 1 the slot-local `hawser`, and 2 the infra
app layer's `pg-exporter-airflow-1` / `pg-exporter-grocery-1` (`/opt/pg-exporter`,
deployed by `app-layer.sh`, image `postgres-exporter:v0.17.1` — a tag, outside this repo
and outside this checker). The two `dbgate-trial` containers that were also here were a
trial of a CloudBeaver replacement: archived to `/root/backups/dbgate-trial-20261229.tar.gz`
on test/107 (`.env` excluded — rendered from `global.env`, never archived) and removed
on `t_a8d741e7`; the CloudBeaver 25.3.5 → 26.3.1 retest (`t_e394592e`) runs in a pr
sandbox and did not need it.

## Updating a pin — the sanctioned path

This is card item 4: "bumping these four by hand is the ongoing cost. State it in
the repo." The cost is real and here is the deliberate procedure.

**1. Resolve the new digest and check it exists.**

```bash
bash e2e-testing/lib/registry-digest.sh <repo> <new-digest>   # exit 0 = resolves
```

**2. Read the version out of the image, not out of a tag list.**

```bash
docker run --rm <repo>@<new-digest> --version
```

**3. Scan it.** A re-pin is the moment a new base image enters the estate, which is
the only moment a scan is worth running.

```bash
bash e2e-testing/cve-scan.sh --host root@192.168.3.7 \
  --ssh-key ~/.ssh/hermes_migration --out docs/cve-scan-$(date -u +%F).md
```

`--ssh-key` is passed as `-i` to every ssh the scan makes, with
`IdentitiesOnly=yes` so that key is the only identity offered. Without it the command
depends on ambient ssh auth (an agent, or running on the slot itself) — the slots are
not on the default identity, and step 5 supplies the same flag for the same reason.
The script probes reachability (`ssh … true`) before it looks for trivy, so an
authentication, host or DNS failure is reported as `cannot reach <host> over ssh: …`
and exit 2, never as "trivy is not installed".

**The scanner itself is pinned and provisioned.** The slots clone a bare golden
template, so a rebuild starts with no `/usr/local/bin/trivy` — after prod/109's
2026-12-29 re-provision a re-scan exited 2 until trivy 0.77.0 was reinstalled by
hand (t_1a36c4c1). `e2e-testing/install-trivy.sh` now holds the pin (0.77.0 plus
the release tarball's sha256, verified before anything is installed) and the
deploy's app-layer step 1b runs it on every provision/rebuild, so a fresh slot
answers `ssh root@<slot> 'trivy --version'` with the pinned version when GitHub is
reachable — a failed download warns and the deploy continues, leaving the repair
below. On a slot
that lost it the repair is one command — re-deploy the slot, or on the slot
itself:

```bash
ssh -i ~/.ssh/hermes_migration root@192.168.3.9 \
  'cd /opt/data-lab && bash e2e-testing/install-trivy.sh'
```

**The command above cannot overwrite a record.** If `docs/cve-scan-$(date -u +%F).md`
already exists — a second scan on a UTC day that already has one, which is exactly what
a bump-then-rescan day produces — the script exits 2 naming that file and writes
nothing (the check runs before the scanner probe, so it costs no scan and reads the
same whether or not the slot is reachable). Re-run with the UTC hour in the name:

```bash
bash e2e-testing/cve-scan.sh --host root@192.168.3.7 \
  --ssh-key ~/.ssh/hermes_migration --out docs/cve-scan-$(date -u +%FT%H%MZ).md
```

Both records then stay committed, because both are cited: a record is evidence of
*when* a set of bytes was measured, not a mutable current state, so an older scan of
bytes that have since been re-pinned is still the row source for that pin
(`t_389a518d`; [`cve-scan-2026-12-07.md`](cve-scan-2026-12-07.md) and the same day's
[`cve-scan-2026-12-07T2146Z.md`](cve-scan-2026-12-07T2146Z.md) are that pair).
Deleting the old record is only correct when nothing cites it and it is superseded —
and then the files that cite it move in the same commit.

Read the summary before you commit the record: `scanned: <N>` must account for every
entry in the lock, and the table must hold one row per entry, in lock order. The
script enforces that now — a run that accounts for fewer entries than the lock has
exits 2 and moves its short record out of the way to `<out>.partial`, so nothing at the
record path claims to cover the whole set (`t_aaee8d1d`: the `--host` arm used to scan
the first image only, because the ssh inside the loop ate the loop's own stdin).
`bash e2e-testing/test-cve-scan.sh` is the offline guard for both invariants.

**4. Edit BOTH files in ONE commit** — the `image:` line in the stack's
`compose.yaml` **and** the matching line in `docs/image-pins.lock` — and put the
why in the commit message. The lock's per-line comment should carry the version and
anything the next re-pin needs to know.

**5. Roll both slots onto the new pin, then prove it, reading the digest back off
the running containers.**

The two live slots are **test/107 = `192.168.3.7`** and **prod/109 = `192.168.3.9`**.
(dev/106 was retired 2026-12-13 and is not a slot.) **Both slots track data-lab
main's pins** — neither is allowed to lag main; if a slot is ever ruled exempt, the
allowance goes here and `verify-image-pins.sh` learns it.

Roll the moved pin's service on each slot, from `/opt/data-lab`:

```bash
cd /opt/data-lab
docker compose -f <stack>/compose.yaml config --images | xargs -r -n1 docker pull
docker compose -f <stack>/compose.yaml up -d --no-deps --force-recreate <service>
```

One pull per stack whose pin moved, then a recreate for each service in that stack
whose image moved — a stack can carry more than one, on different pins: the 2026-12-29
roll of test/107 recreated `homepage` on its own `ghcr.io/gethomepage/homepage` v2.11.0
pin and `csp-homepage` on the shared `python:3.12-slim` base pin, and the same base
pin moved `csp-cloudbeaver` and `csp-dbt-docs`; `objectstore-init` followed
`objectstore` and is the one-shot that runs to exit 0. `--no-deps` keeps the in-stack
dependencies up on purpose: the `depends_on` targets declared inside the pinned
stacks — `homepage`, `cloudbeaver`, `dbt-docs`, `objectstore`, `marmot-db` — are not
recreated with the service. Other stacks (`airflow`, `postgres`, `superset`) are
separate compose projects that `-f <stack>/compose.yaml` never reaches. A stack with
no moved pin is not rolled.

A tree refresh is not needed when the slot's HEAD already pins the digest —
`docker compose -f <stack>/compose.yaml config --images` on the slot proves it renders
what the tree pins. Never `git reset --hard` (or `git checkout`/`git clean` or
`refresh-slot-tree`) a slot over a pin: it reverts the pin (t_66647bbd) and wipes that
slot's deployed WIP — the roll is a pull plus a recreate, not a tree reset.

Then prove it on both slots from a checkout of main, reading the digest back off the
running containers. `--ssh-key` is passed as `-i` exactly as in step 3, because the
slots are not on the default identity:

```bash
bash e2e-testing/verify-image-pins.sh --online --host root@192.168.3.7 --ssh-key ~/.ssh/hermes_migration
bash e2e-testing/verify-image-pins.sh --online --host root@192.168.3.9 --ssh-key ~/.ssh/hermes_migration
```

As of 2026-12-29 (11 tree pins + 1 slot-local pin in the lock) the run prints
`PASS (37 assertions)` offline, `PASS (49 assertions)` with `--online`, and
`PASS (62 assertions)` with `--host` on test/107 (12 pinned refs + 12 read-backs +
check G's 1 site-local `.env`-pin assertion); on prod/109 the slot-local line is a
note, not a check (that slot does not run the container), so the `--online --host`
run there prints `PASS (61 assertions)` (61/60 before t_61dba14b added check G;
measured on both slots 2026-12-29 from 5b7bb1c and again after check G). One caveat
on measurement: the brain host shares Docker Hub's anonymous rate limit (100 per
rolling hour — `x-ratelimit-remaining: 0` seen 2026-12-29T12:58Z), so a Hub-hosted
row can answer `http-429` on an `--online` run; that is a rate limit, not a pin —
re-probe or wait for the window. Since 2026-12-29 08:46 EST the checker reports such
a row as `not probed … registry rate-limited (HTTP 429 … NOT a verdict on the pin)`
and counts it in the `N pin(s) not probed` note instead of failing it as `does NOT
resolve in registry` — measured on prod/109: five Hub-hosted pins were called
missing while the registry was answering `TOOMANYREQUESTS`,
`x-ratelimit-remaining: 0;w=3600`. The assertion count drops by the number of
rate-limited pins (62 -> 55 with all seven Hub probes refused), so a floor that reads
only `PASS (N assertions)` must allow for them. Quote the line the run prints — the
count is a function of the pin set, not a constant.

Editing only the compose file is a silent unaudited redeploy and the checker fails
on it. That is the intended behaviour, not an obstacle.

### Cadence

There is no automated bump, deliberately. A bot that re-pins to whatever is newest
reproduces H6 with extra steps — it would move the base image without a human having
looked at it, which is the finding. The cost of a manual bump is the cost of a
review; the point of this file is that the review is where the value is.

What *is* worth automating is **detection**, and that is what `--online` gives you:
a scheduled run that fails the moment a pinned digest stops resolving, or the moment
the record and the tree disagree. Detection is cheap and boring; a bump is a
decision. Re-run the CVE scan whenever a bump happens — Trivy's database moves
daily, so a scan result is a dated record, not a standing claim, and the committed
`docs/cve-scan-*.md` files are that history.

Trivy itself is a pinned slot tool, not a stack image: `e2e-testing/install-trivy.sh`
holds the version (0.77.0) and its sha256, and the deploy's app-layer step installs
it on every provision/rebuild, so a rebuilt slot no longer starts without a
scanner (t_1a36c4c1). The step warns and the deploy continues if GitHub is
unreachable, in which case the repair below is the way back. Moving the scanner is
a deliberate edit to that one file —
and to the counts it produces; a slot that is missing trivy repairs with
`bash /opt/data-lab/e2e-testing/install-trivy.sh`.

The scheduled run behind that claim is Hermes cron job `57419f9b4402` ("Image pin
drift (test/107 + prod/109)", profile `infra-dev`, `45 5 * * *` America/New_York —
daily 05:45 ET): `infra/scripts/image-pin-drift.sh` resets the brain's
`~/deploy/data-lab` checkout to `origin/main` and runs this checker with `--online
--host` against test/107 and prod/109, failing on anything but a per-host `IMAGE PIN
CHECK: PASS` at or above the 60-assertion floor plus that host's running-container
section. Failures page ntfy directly and via the job's `failure_deliver`; success is
silent.

## Current state (CVE re-pin batch 2026-12-28 + verisim 1.3.15 image-size, 1.3.16 support keyset-cursor 1.3.17 CI-published, 1.3.18 support voice-outbound, 1.3.19 support team-lead-routing, 1.3.20 support training-lifecycle, 1.3.21 support ticket-first-response and 1.3.22 grocery vendor-coverage 1.3.23 grocery SEMA-30 assignment-epoch re-pins + the slot-local hawser pin — newest scan cve-scan-20270101T1125Z.md; decision cve-decision-2026-12-28.md; objectstore RustFS 1.0.7 → 1.1.0 and aws-cli 2.43.5 → 2.44.8; dockhand v1.0.48 → v1.0.62; homepage v2.9.1 → v2.11.0; python:3.12-slim refreshed 3.12.16 build; verisim-grocery 1.3.17 (2026-12-29), verisim-grocery 1.3.22 (2026-12-30), verisim-grocery 1.3.23 (2026-12-30), verisim-grocery 1.3.24 (2026-12-31), verisim-grocery 1.3.25 (2026-12-31), verisim-grocery 1.3.26 (2027-01-01); verisim-support 1.3.17 (2026-12-29), verisim-support 1.3.18 (2026-12-30), verisim-support 1.3.19 (2026-12-30), verisim-support 1.3.20 (2026-12-30), verisim-support 1.3.21 (2026-12-30); Marmot catalog images added 2026-12-20; slot-local hawser added 2026-12-29)

| image | pin | registry | CVE (CRIT/HIGH) |
|---|---|---|---|
| `rustfs/rustfs` | `2b7ab5b97481…` (1.1.0) | reachable (Docker Hub; `latest` == 1.1.0) | 0 / 0 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md); battery 15/15 + SIGKILL (docs/rustfs.md) |
| `amazon/aws-cli` | `907b541299a1…` (2.44.8) | reachable (Docker Hub) | 0 / 0 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) |
| `fnsys/dockhand` | `ec63e06a52b4…` (v1.0.62) | reachable (Docker Hub; `latest` == v1.0.62) | 0 / 1 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) (was 4 / 54 on v1.0.48: the 4 CRITICAL are gone; 1 fixable HIGH, parse5 8.0.1 → 8.1.1) |
| `ghcr.io/gethomepage/homepage` | `4a82cc6e2cd6…` (v2.11.0) | reachable (ghcr.io; `latest` == v2.11.0) | 0 / 26 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) (was 0 / 36 on v2.9.1; 25 fixable base packages + 1 no-fix promzard) |
| `docker.io/smiti/verisim-grocery` | `185735171d73…` (1.3.26) | **reachable** (Docker Hub, published 2027-01-01T11:08Z by GitHub Actions run 53128941845 — grocery CI success after the seeded `pos.price_history` own drift accumulates and carries its variance share (verisim t_cc3bd1c3: `sample_price_paths` own drift backward-cumulative, `(1 - w)` share of the seeded log-price variance), tags `1.3.26` + `latest` with OCI labels version=1.3.26 / revision=1b6308e; 1.3.25 `64bae740845b…` stays on Hub as the rollback; pinned literally since 261219 — estate registry lane retired) | 1 / 114 — [scan 20270101T1125Z](cve-scan-20270101T1125Z.md) (293 MEDIUM; same package set as 1.3.25 — 1 no-fix CRITICAL (libxml2 CVE-2026-6653) + 112 no-fix HIGH (106 Debian + 6 libxml2) + 2 fixable vendoring artefacts remain; the delta from 1.3.25's 114/293 scan is the Trivy DB moving) |
| `smiti/verisim-support` | `a2f9fdfbf6a7…` (1.3.21) | **reachable** (Docker Hub, published 2026-12-30T11:31Z by GitHub Actions run 52740250976 — support CI success, tags `1.3.21` + `latest` with OCI labels version=1.3.21 / revision=9a34c1a; 1.3.20 `a8bfed36…` stays on Hub as the rollback) | 1 / 113 — [scan 2026-12-30T1137Z](cve-scan-2026-12-30T1137Z.md) (273 MEDIUM; same package set as 1.3.20 — 1 no-fix CRITICAL libxml2 CVE-2026-6653 + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts t_4aad7821) |
| `python:3.12-slim` | `df5f432edede…` (3.12.16) | reachable (Docker Hub; refreshed build 2026-12-23) | 0 / 53 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) (12 fixable HIGH closed vs the `5e2bdb1b` build; 53 no-fix remain, accept-with-note) |
| `ghcr.io/marmotdata/marmot` | `4be8ddd2c6d6…` (0.16.3) | reachable (ghcr.io, public) | 0 / 1 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) (no-fix go-jose; accept-with-note in [the decision](cve-decision-2026-12-28.md); pin == latest) |
| `postgres` | `e7642ac3e515…` (16-alpine) | reachable (Docker Hub, public) | 1 / 32 — [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md) (gosu CVE-2025-68121 + 32 HIGH; no newer 16-alpine digest to re-pin to; accept-with-note in [the decision](cve-decision-2026-12-28.md); separate from the EDW's `postgres:18` tag) |
| `ghcr.io/finsys/hawser` | `a4eb798003d5…` (0.2.54; slot-local — test/107 only) | reachable (ghcr.io, public; `latest` == 0.2.54) | 0 / 21 — [scan 2026-12-29](cve-scan-2026-12-29.md) (all 21 fixable upstream: wolfi glibc-2.44 / openssl-4.0 / docker-cli-buildx / docker-compose + Go stdlib 1.27.4 in the binary; pin == latest, no newer digest — accept-with-note until upstream rebuilds) |

Every live row names its registry host literally and publicly: the objectstore images
and the Docker Hub pins are public, and since 261219 the grocery pin names
`docker.io/smiti` directly — the registry-prefix indirection was retired 2026-12-19
(t_18b938c5) after the estate registry lane stopped receiving images, so no slot can
point a pull at it. The digest is the cross-registry identity, and the grocery lock key
still interpolates only its DIGEST (`…@${VERISIM_IMAGE_DIGEST:-sha256:…}`).
`$MINIO_REGISTRY` appears in no row any more: the objectstore pins are public (261209,
`t_2c9dfdd8`).

Every count above is the count in the dated scan its row cites. The newest record is
[`cve-scan-2026-12-09.md`](cve-scan-2026-12-09.md) (Trivy 0.75.0 on test 107, all seven
locked images scanned, none skipped, `not-scanned: 0`), taken when the objectstore pins
entered the lock. Its two new rows are the reason to read the counts as dated:
`rustfs@69bd3c4d…` reads 0 CRITICAL / 7 HIGH / 4 MEDIUM and `aws-cli@3919b7ef…` reads
clean. **The 7 HIGH on RustFS was an ACCEPTED finding at that record, not an oversight** —
1.0.7 was the then-current release, the count is base-image packages, and the acceptance
lives in `docs/image-pins.lock:76` (the 12-09 record; `docs/rustfs.md` holds the admission
gate and the battery, not an ACCEPT decision). It was re-scanned on the next re-pin and
superseded by [`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): the 1.1.0 row
reads 0 / 0 / 0 on 2026-12-28T0630Z — never carry these numbers forward.
[`cve-scan-2026-12-07T2146Z.md`](cve-scan-2026-12-07T2146Z.md) remains the record for
the 1.3.10 grocery bytes as the lock stood before this swap, and
[`cve-scan-2026-12-07.md`](cve-scan-2026-12-07.md) is the 20:33Z run of that day, which
read the lock before the 1.3.10 re-pin and so carries `f05528c1c63b…` (1.3.9) in the
grocery row. Two records for one day is the cadence working — a bump is exactly when
step 3 says to re-scan — and the older one is still cited by name for the 1.3.9 bytes,
so neither may be overwritten: a second same-day record takes its UTC hour in the name
(`docs/cve-scan-2026-12-07T2146Z.md`), never the bare date. That is enforced, not merely
written down — `cve-scan.sh` exits 2 rather than replace an existing record
(`t_389a518d`), so the 21:46Z run that produced this pair could not have destroyed the
20:33Z one even without a hand-chosen `--out`.

The newest record is [`cve-scan-2026-12-28.md`](cve-scan-2026-12-28.md) (Trivy 0.77.0
on prod/109, `--host root@192.168.3.9`), taken for the verisim-support 1.3.12 re-pin
(t_6b78c995): all 9 images on the lock were scanned, `not-scanned: 0`. Its support row
(`verisim-support@a9e7e5bb6552…`) reads 6 CRITICAL / 159 HIGH / 310 MEDIUM. Every other
row reads higher there than in the 12-09 count because the Trivy DB moved, not because
the bytes did (grocery `341c874bd6de…` 6/172, rustfs `69bd3c4d8d79…` 13 HIGH, homepage
`62d91aa40aaa…` 36 HIGH); the table above keeps citing the 12-09 scan for the pins that
have not been re-pinned since. The RustFS ACCEPT above (1.0.7 was the current release
when written) is not re-decided by a DB refresh — it is superseded by
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md) (1.1.0 was published
2026-12-18) and by the 1.1.0 re-pin below. A CRITICAL/HIGH response is a per-finding
decision — this scan states counts, the pin check is the gate. The response — patch,
re-pin, or accept-with-note for each pin — is recorded in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md).

The newest record is now [`cve-scan-2026-12-28T0630Z.md`](cve-scan-2026-12-28T0630Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`), the re-scan taken with the
2026-12-28 CVE re-pin batch (t_b575d11a, from decision t_4f7ed4e4): all 9 pins
scanned, `not-scanned: 0`, every count a measurement of the new bytes. The five moved
rows are: `rustfs@2b7ab5b97481…` 1.1.0 **0 / 0 / 0 clean** (was 13 HIGH on 1.0.7;
admission battery 15/15 + SIGKILL, docs/rustfs.md); `aws-cli@907b541299a1…` 2.44.8
0 / 0 / 0; `dockhand@ec63e06a52b4…` v1.0.62 0 / 1 / 1 (was 4 CRITICAL / 54 HIGH on
v1.0.48 — the 4 CRIT are gone; 1 fixable HIGH remains, parse5 8.0.1 → 8.1.1 in the
app's npm tree); `homepage@4a82cc6e2cd6…` v2.11.0 0 / 26 / 14 (was 0 / 36 on v2.9.1:
25 fixable base packages — tar 7.5.22 → 8.0.x ×22, busybox/busybox-binsh/ssl_client
1.38.0-r9 → r12 ×3 — and 1 no-fix, promzard 3.0.1); `python:3.12-slim@df5f432edede…`
3.12.16 refreshed build 0 / 53 / 88 (12 fixable HIGH closed vs `5e2bdb1b…`, all 53
remaining no-fix). Grocery `341c874bd6de…`, support `a9e7e5bb6552…`, postgres
`e7642ac3e515…` and marmot `4be8ddd2c6d6…` did not move; their rows repeat the
05:20Z counts because the bytes and the Trivy DB are the same (6/172, 6/159, 1/32,
0/1). postgres and marmot are accept-with-note in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md), not re-decided here — no
newer digest to re-pin to on either. A record is evidence of when; a re-pin re-scans.

The newest record is now [`cve-scan-2026-12-28T0819Z.md`](cve-scan-2026-12-28T0819Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`), the re-scan taken when the two
verisim pins moved to 1.3.14 (t_b575d11a, the Python-half PATCH from
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md) — verisim card t_bdfbdb9e —
carried through the dead-Streamlit-dashboard fix, verisim card t_5797360b; 1.3.13 was
never pinned here, 1.3.14 superseded it ~84 min after the push): all 9 pins scanned,
`not-scanned: 0`. Both moved rows read **1 CRITICAL / 118 HIGH / 286 MEDIUM** —
`verisim-support@1682406d5b8d…` (was 6/159/310 on 1.3.12,
[scan 2026-12-28](cve-scan-2026-12-28.md)) and `verisim-grocery@a92f69ad110a…` (was
6/172/348 on 1.3.10, [scan 2026-12-28T0630Z](cve-scan-2026-12-28T0630Z.md)): the 5
CRITICAL pillow findings and 41 of the 44 fixable HIGH are gone, and 1.3.14 changes no
package over 1.3.13 (same count on the interim 1.3.13 scan of the 07:49Z lock — not
committed, that pin was never published to the tree). The 1 remaining CRITICAL is
libxml2 CVE-2026-6653 (no fix; accept-with-note in the decision); of the 118 HIGH, 115
are Debian no-fix (same note) and 3 are fixable vendoring artefacts the uplift did not
reach — setuptools 70.3.0 (CVE-2025-47273) read out of the venv's
`pip/_vendor/vendor.txt:15` (the installed setuptools is 84.2.1) and jaraco.context
5.3.0 + wheel 0.45.1 vendored inside the base image's system setuptools 79.0.1 (the
app runs the venv, whose setuptools 84.2.1 vendors 6.1.0 / 0.46.3). The other seven
rows read the same as in the 0630Z record because neither the bytes nor the Trivy DB
moved. A count is a dated record; a re-pin re-scans.

The newest record is [`cve-scan-2026-12-29T0819Z.md`](cve-scan-2026-12-29T0819Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`), the re-scan taken when the support
pin moved to **1.3.16** (t_89b313db; verisim card t_194a7be7 — keyset cursor paging on the
two ticket routes; Gitea main `b447cea`, VERSION 1.3.16): all 9 pins scanned,
`not-scanned: 0`. The moved row reads **1 CRITICAL / 113 HIGH / 269 MEDIUM** —
`verisim-support@7511efd3dace…`, the same counts as on 1.3.15 ([scan
2026-12-29T0551Z](cve-scan-2026-12-29T0551Z.md)) because the release changes only
`/app/api/main.py` route code, so the Python package set and OS layers are identical; the
residual is the same 1 no-fix CRITICAL (libxml2 CVE-2026-6653) + 111 Debian no-fix HIGH +
2 fixable vendoring artefacts (`t_4aad7821`) recorded in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md). `Verisim Support CI/CD` run
52479045827 succeeded at 08:14Z on the mirror push of `b447cea` and published `1.3.16` +
`latest` as index `7511efd3…` (OCI labels version=1.3.16 / revision=b447cea); 1.3.15
(`5c66c48c…`) stays on Hub as the rollback. A count is a dated record; a re-pin re-scans.

The newest record is [`cve-scan-20270101T1125Z.md`](cve-scan-20270101T1125Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2027-01-01T11:24:43Z), the re-scan
taken when the grocery pin moved to **1.3.26** (t_e4472168; verisim t_cc3bd1c3 — seeded
`pos.price_history` own drift now accumulates backward and carries the documented
`(1 - price_market_factor_weight)` variance share (~35% at the shipped 0.65) over the legacy
`0.05 * (1 - w)` total width, where `sample_price_paths` had used `own[min(own)]` and applied
`(1 - w)` twice; own share of log-price variance median 0.356 / mean 0.545 across 200 seeds,
`log(price) ~ log(market)` R² mean 0.661; no schema DDL or API route change — seeded-value
distribution only; Gitea main `1b6308e`, VERSION 1.3.26): all 10 entries scanned,
`not-scanned: 0`. The moved row reads **1 CRITICAL / 114 HIGH / 293 MEDIUM** —
`verisim-grocery@185735171d73…` (`source=local-id`: the 1.3.26 bytes were pulled on prod/109
before the scan; same package set as 1.3.25, [scan 20261231T1436Z](cve-scan-20261231T1436Z.md)
read 1 / 114 / 293 — the delta is the Trivy DB moving). `Verisim Grocery CI/CD` run
53128941845 succeeded at 2027-01-01T11:08Z on the mirror push of `1b6308e` and published
`1.3.26` + `latest` as index `185735171d73…` (OCI labels version=1.3.26 / revision=1b6308e; no
bare-SHA tag, PR #123); `1.3.25` (`64bae740845b…`) stays on Hub as the rollback. Existing
slots keep their old seeded rows until a repeat `TRUNCATE pos.price_history` + generator
restart (decision) — test/107's 1.3.24-reseeded rows carry the old own jitter, prod/109's are
1.3.23-era. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 112 no-fix HIGH (106 Debian + 6 libxml2) + 2 fixable vendoring artefacts
(jaraco.context 5.3.0 CVE-2026-23949, wheel 0.45.1 CVE-2026-24049; `t_4aad7821`). A count is
a dated record; a re-pin re-scans.

The previous record is [`cve-scan-20261231T1436Z.md`](cve-scan-20261231T1436Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-31T14:36:20Z), the re-scan
taken when the grocery pin moved to **1.3.25** (t_94c91ede; verisim t_d51fc2ca — SEMA-16 now
scopes through the ORIGINATING store order: `AND COALESCE(so.created_at, se.created_at) >=
ip.supplier_assigned_at`, joining `inv.products ip`, `LEFT JOIN fulfillment.orders fo`,
`LEFT JOIN ordering.store_orders so`, so pre-epoch Deli warehouse store orders stop tripping
the receiving short-ship assertion; Gitea main `4d368fa`, VERSION 1.3.25): all 10 entries
scanned, `not-scanned: 0`. The moved row reads **1 CRITICAL / 114 HIGH / 293 MEDIUM** —
`verisim-grocery@64bae740845b…` (`source=local-id`: the 1.3.25 bytes were pulled on prod/109 before the
scan; same package set as 1.3.24, [scan 20261231T1049Z](cve-scan-20261231T1049Z.md) read
1 / 114 / 293 — the counts are identical, the Trivy DB had not moved). `Verisim Grocery
CI/CD` run 52979796267 succeeded at 2026-12-31T14:23Z on the mirror push of `4d368fa` and
published `1.3.25` + `latest` as index `64bae740845b…` (OCI labels version=1.3.25 / revision=4d368fa;
no bare-SHA tag, PR #123); `1.3.24` (`5c0db07d897b…`) stays on Hub as the rollback. Residual
unchanged and accepted in [`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix
CRITICAL (libxml2 CVE-2026-6653) + 112 no-fix HIGH (106 Debian + 6 libxml2) + 2 fixable
vendoring artefacts (jaraco.context 5.3.0 CVE-2026-23949, wheel 0.45.1 CVE-2026-24049;
`t_4aad7821`). A count is a dated record; a re-pin re-scans.

The previous record is [`cve-scan-20261231T1049Z.md`](cve-scan-20261231T1049Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-31T10:49:24Z), the re-scan
taken when the grocery pin moved to **1.3.24** (t_ef8bebe8; verisim t_111f0462 — seeded
`pos.price_history` writes `old_price` as the price BEFORE the change: `sample_price_paths`
now reads `points[i-1]` with the oldest recorded point self-referencing, where it had read
`points[i+1]`, the newer point, so the seeded window carried `old_price = lead(new_price)`
and an inverted `(new_price - old_price)` sign; Gitea main `9cb3a27`, VERSION 1.3.24): all
10 entries scanned, `not-scanned: 0`. The moved row reads **1 CRITICAL / 114 HIGH / 293
MEDIUM** — `verisim-grocery@5c0db07d897b…` (`source=local-id`: the 1.3.24 bytes were pulled
on prod/109 before the scan; same package set as 1.3.23, [scan
20261230T1432Z](cve-scan-20261230T1432Z.md) read 1 / 113 / 273 — the delta is the Trivy DB
moving, as the unchanged images moved too: dockhand 1 → 6 HIGH, homepage 26 → 30 HIGH,
`python:3.12-slim` 53 → 54 HIGH and 92 → 112 MEDIUM, hawser 31 → 34 MEDIUM). `Verisim
Grocery CI/CD` run 52949027939 succeeded at 2026-12-31T10:41Z on the mirror push of
`9cb3a27` and published `1.3.24` + `latest` as index `5c0db07d…` (OCI labels
version=1.3.24 / revision=9cb3a27; no bare-SHA tag, PR #123); `1.3.23` (`a0c5cc8212e6…`)
stays on Hub. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 112 no-fix HIGH (106 Debian + 6 libxml2) + 2 fixable vendoring artefacts
(jaraco.context 5.3.0 CVE-2026-23949, wheel 0.45.1 CVE-2026-24049; `t_4aad7821`). A count
is a dated record; a re-pin re-scans.

The previous record is [`cve-scan-20261230T1432Z.md`](cve-scan-20261230T1432Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T14:32:06Z), the re-scan
taken when the grocery pin moved to **1.3.23** (t_da717be7; verisim t_6dde0c4a — SEMA-30 is
scoped to the supplier-assignment epoch `AND so.created_at >= ip.supplier_assigned_at`,
and the shared `/{industry}/inventory/products` route now projects
`ip.supplier_assigned_at` behind the same `_has_column` guard as `supplier_id`; Gitea main
`404d0c9`, VERSION 1.3.23): all 10 entries scanned, `not-scanned: 0`. The moved row reads
**1 CRITICAL / 113 HIGH / 273 MEDIUM** — `verisim-grocery@a0c5cc8212e6…` (`source=local-id`:
the 1.3.23 bytes were pulled on prod/109 before the scan; same package set as 1.3.22, [scan
2026-12-30T1207Z](cve-scan-2026-12-30T1207Z.md) read 273 MEDIUM — the release changes
`api/main.py` route code and the generator integrity SQL + tests only, no new Python
package, no migration change). `Verisim Grocery CI/CD` run 52768731157 succeeded at
2026-12-30T14:29Z on the mirror push of `404d0c9` and published `1.3.23` + `latest` as
index `a0c5cc82…` (OCI labels version=1.3.23 / revision=404d0c9; no bare-SHA tag, PR
#123); `1.3.22` (`5859e96b…`) stays on Hub as the rollback. Residual unchanged and
accepted in [`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL
(libxml2 CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts
(`t_4aad7821`). A count is a dated record; a re-pin re-scans.

The newest record is [`cve-scan-2026-12-30T1207Z.md`](cve-scan-2026-12-30T1207Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T12:07:36Z), the re-scan
taken when the grocery pin moved to **1.3.22** (t_e8b25599; verisim t_b5339905 — the
grocery generator now gives every configured vendor at least one department, so no
vendor is left with delivery schedules and zero SKUs; on the shipped catalogue Deli
moves FreshFields → KeHE and Dairy & Eggs UNFI → McLane; Gitea main `4ae72a1`, VERSION
1.3.22): all 10 entries scanned, `not-scanned: 0`. The moved row reads **1 CRITICAL /
113 HIGH / 273 MEDIUM** — `verisim-grocery@5859e96b9d70…` (`source=local-id`: the 1.3.22
bytes were pulled on prod/109 before the scan; same package set as 1.3.17, [scan
2026-12-29T1454Z](cve-scan-2026-12-29T1454Z.md) read 269 MEDIUM — the delta is the Trivy
DB moving; the release changes `suppliers.py` and a config comment only, no new Python
package, no migration change). `Verisim Grocery CI/CD` run 52744468955 succeeded at
2026-12-30T12:00Z on the mirror push of `4ae72a1` and published `1.3.22` + `latest` as
index `5859e96b…` (OCI labels version=1.3.22 / revision=4ae72a1; no bare-SHA tag, PR
#123 — Hub lists 22 grocery tags); `1.3.17` (`1c0c02da…`) stays on Hub as the rollback.
The same mirror push also published 1.3.22 for verisim-support (`aa461905…`) and
verisim-gas-station (`6ed3ba4a…`); neither pin is moved by this card. Residual unchanged
and accepted in [`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix
CRITICAL (libxml2 CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring
artefacts (`t_4aad7821`). A count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-30T1137Z.md`](cve-scan-2026-12-30T1137Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T11:35:49Z), the re-scan
taken when the support pin moved to **1.3.21** (t_3763efac; verisim t_529c17bb — the
support ticket generator now stamps `first_response_dt` only when an agent actually
replied, so genuinely unanswered tickets exist; Gitea main `9a34c1a`, VERSION 1.3.21):
all 10 entries scanned, `not-scanned: 0`. The moved row reads **1 CRITICAL / 113 HIGH /
273 MEDIUM** — `verisim-support@a2f9fdfbf6a7…` (`source=local-id`: the 1.3.21 bytes were
pulled on prod/109 before the scan; same package set as 1.3.20, [scan
2026-12-30](cve-scan-2026-12-30.md) — the release changes generator model files and
config only: `tickets.py`, `config.py`, `config.yaml`, no new Python package, no
migration change). `Verisim Support CI/CD` run 52740250976 succeeded at
2026-12-30T11:31Z on the mirror push of `9a34c1a` and published `1.3.21` + `latest` as
index `a2f9fdfb…` (OCI labels version=1.3.21 / revision=9a34c1a; no bare-SHA tag, PR
#123 — Hub lists 1.3.8…1.3.21 + latest, 13 tags); `1.3.20` (`a8bfed36…`) stays on Hub
as the rollback. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts (`t_4aad7821`).
A count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-30.md`](cve-scan-2026-12-30.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T11:15:34Z), the re-scan
taken when the support pin moved to **1.3.20** (t_2d739cf7; verisim t_9c9d0639 — the
support generator now assigns mandatory training to every active employee in a course's
target departments, team_lead/management included, and records a real attempt ladder;
Gitea main `ac668ea`, VERSION 1.3.20): all 10 entries scanned, `not-scanned: 0`. The
moved row reads **1 CRITICAL / 113 HIGH / 273 MEDIUM** — `verisim-support@a8bfed369619…`
(`source=local-id`: the 1.3.20 bytes were pulled on prod/109 before the scan; same
package set as 1.3.19, [scan 2026-12-30T1034Z](cve-scan-2026-12-30T1034Z.md) — the
release changes generator model files and config only: `training.py`, `main.py`,
`config.py`, `config.yaml`, no new Python package, no migration change). `Verisim
Support CI/CD` run 52736537441 succeeded at 2026-12-30T11:08Z on the mirror push of
`ac668ea` and published `1.3.20` + `latest` as index `a8bfed36…` (OCI labels
version=1.3.20 / revision=ac668ea; no bare-SHA tag, PR #123 — Hub lists 1.3.8…1.3.20 +
latest, 13 tags); `1.3.19` (`b81fd29a…`) stays on Hub as the rollback. Residual unchanged
and accepted in [`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix
CRITICAL (libxml2 CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts
(`t_4aad7821`). A count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-30T1034Z.md`](cve-scan-2026-12-30T1034Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T10:34:17Z), the re-scan
taken when the support pin moved to **1.3.19** (t_28c6ade8; verisim t_4b597c40 — the
support generator now routes contacts to active `team_lead` employees as well as `agent`
employees; Gitea main `569d1b7`, VERSION 1.3.19): all 10 entries scanned, `not-scanned: 0`.
The moved row reads **1 CRITICAL / 113 HIGH / 273 MEDIUM** —
`verisim-support@b81fd29a4c31…` (`source=registry`: the support bytes had not yet been
pulled on prod/109 at scan time, so `cve-scan.sh` scanned the public `repo@sha256:…`
reference; same package set as 1.3.18, [scan 2026-12-30T1015Z](cve-scan-2026-12-30T1015Z.md) —
the release is generator model files only: `hr.py`, `tickets.py`, `voice.py`, `chat.py`,
no new Python package, no config or migration change). `Verisim Support CI/CD` run
52730685725 succeeded at 2026-12-30T10:31Z on the mirror push of `569d1b7` and published
`1.3.19` + `latest` as index `b81fd29a…` (OCI labels version=1.3.19 / revision=569d1b7;
no bare-SHA tag, PR #123 — Hub lists 1.3.8…1.3.19 + latest, 13 tags); `1.3.18`
(`b6c6d489…`) stays on Hub as the rollback. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts (`t_4aad7821`).
A count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-30T1015Z.md`](cve-scan-2026-12-30T1015Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-30T10:12:44Z), the re-scan
taken when the support pin moved to **1.3.18** (t_655606d1; verisim t_d7b54aac — the
support voice generator now emits outbound callback calls; Gitea main `afe0c4d`,
VERSION 1.3.18): all 10 entries scanned, `not-scanned: 0`. The moved row reads
**1 CRITICAL / 113 HIGH / 273 MEDIUM** — `verisim-support@b6c6d4895171…` (same
package set as 1.3.17, [scan 2026-12-29T1454Z](cve-scan-2026-12-29T1454Z.md); the
release is generator code + config + docs only: new `/app/generator/models/voice.py`,
`/app/generator/config.py`, `/app/config.yaml` keys and `/app/generator/docs/voice_model.md`,
no new Python package, migrations 001-003 unchanged). The MEDIUM moved 269 -> 273 on
**unchanged** bytes too — `verisim-grocery@1c0c02da…` (not re-pinned, still 1.3.17) reads
273 in this record — so the delta is the Trivy DB, not the image. `Verisim Support CI/CD`
run 52726951296 succeeded at 2026-12-30T10:07Z on the mirror push of `afe0c4d` and
published `1.3.18` + `latest` as index `b6c6d489…` (OCI labels version=1.3.18 /
revision=afe0c4d; no bare-SHA tag, PR #123); `1.3.17` (`4d5e236f…`) stays on Hub as the
rollback. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts (`t_4aad7821`).
A count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-29T1454Z.md`](cve-scan-2026-12-29T1454Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-29T14:54:45Z), the re-scan
taken when both verisim pins moved to **1.3.17** (t_3f34370a; verisim card t_a22dc38e —
Gitea main `58d6447`, VERSION 1.3.17, after PR #120 / t_5110a8ab pinned the
vendor-lifecycle reference day so grocery CI publishes again): all 10 entries scanned,
`not-scanned: 0`. Both verisim rows read **1 CRITICAL / 113 HIGH / 269 MEDIUM** —
`verisim-grocery@1c0c02da5d15…` (same counts as 1.3.15, [scan
2026-12-29T0551Z](cve-scan-2026-12-29T0551Z.md); `/app/api/main.py` now carries the 1.3.16
keyset cursor and `suppliers.py` the optional `today` anchor, package set identical) and
`verisim-support@4d5e236fc8e8…` (identical image content to 1.3.16, [scan
2026-12-29T0819Z](cve-scan-2026-12-29T0819Z.md)); the other eight rows repeat the 12:54Z
counts because neither their bytes nor the Trivy DB moved. `Verisim Grocery CI/CD` run
52521175850 (push `58d6447`, 2026-12-29T12:38Z; unit 708 passed / 190 skipped, 17
test_vendor_lifecycle PASSED, coverage 69.86%) and `Verisim Support CI/CD` run 52521175697
(12:35Z) both published `1.3.17` + `latest` with OCI labels version=1.3.17 / revision=58d6447
(no bare-SHA tag, PR #123) — grocery index `1c0c02da…`, support `4d5e236f…`. 1.3.15
(`0ca41b4a…`, hand-built) stays on Hub for grocery rollback; 1.3.16 (`7511efd3…`) for
support. Residual unchanged and accepted in
[`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md): 1 no-fix CRITICAL (libxml2
CVE-2026-6653) + 111 Debian no-fix HIGH + 2 fixable vendoring artefacts (`t_4aad7821`). A
count is a dated record; a re-pin re-scans.

The previous record was [`cve-scan-2026-12-29.md`](cve-scan-2026-12-29.md) (Trivy
0.77.0 on prod/109, `--host root@192.168.3.9`, 2026-12-29T12:54:07Z), taken when the
slot-local **hawser** pin entered the lock (`t_a8d741e7`): all 10 entries scanned,
`not-scanned: 0`. The 9 tree rows read the same counts as
[`cve-scan-2026-12-29T0819Z.md`](cve-scan-2026-12-29T0819Z.md) (bytes and DB
unchanged); the new row is `hawser@a4eb798003d5…` **0 CRITICAL / 21 HIGH / 31
MEDIUM**, `source=registry` — the scan host does not hold the bytes, so `cve-scan.sh`
now falls back to the full `repo@sha256:…` reference and pulls the public pin instead
of writing NOT SCANNED (the source column is that fact now: `local-id` when the bytes
came from the scan host's store, `registry` when they were pulled — it used to be
guessed from the finding count, which labelled clean-by-id rows `registry`). All 21
HIGH are fixable upstream (wolfi glibc-2.44 / openssl-4.0 / docker-cli-buildx /
docker-compose, Go stdlib 1.27.4 in the binary) and `0.2.54` is the newest tag ==
`latest`: **accept-with-note** until upstream rebuilds; re-scan on the next digest.

The previous record was [`cve-scan-2026-12-29T0551Z.md`](cve-scan-2026-12-29T0551Z.md)
(Trivy 0.77.0 on prod/109, `--host root@192.168.3.9`), the re-scan taken when the two
verisim pins moved to **1.3.15** (t_32e782a6, the image-size release from verisim card
t_c649e0ca; Gitea main `6ccc327`, VERSION 1.3.15): all 9 pins scanned, `not-scanned: 0`.
Both moved rows read **1 CRITICAL / 113 HIGH / 269 MEDIUM** —
`verisim-grocery@0ca41b4ada80…` and `verisim-support@5c66c48c072d…` (was 1/118/286 on
1.3.14, [scan 2026-12-28T0819Z](cve-scan-2026-12-28T0819Z.md)): the image-size layer cut
(curl, gnupg-l10n, /usr/share/{doc,man,i18n}, the app venv's pip module + bytecode
(pip-26.3.1.dist-info metadata remains; the base image's system pip 24.0 is unchanged),
dependency test suites, the PGDG build tools, the split images' gcc/libpq-dev toolchain)
closed 5 HIGH and 17 MEDIUM — one of the 5 is the setuptools 70.3.0 trivy read out of the
venv's `pip/_vendor/vendor.txt:15`, gone because the app venv's pip module is removed
(the base image's system pip 24.0 is untouched). The 3 fixable HIGH of 1.3.14 are now 2:
jaraco.context 5.3.0
(CVE-2026-23949) + wheel 0.45.1 (CVE-2026-24049) still vendored inside the base image's
system setuptools 79.0.1 (`t_4aad7821` residual); the 1 CRITICAL is libxml2 CVE-2026-6653
(no fix) and 111 HIGH are Debian no-fix, unchanged in class from the 1.3.14 decision
([`cve-decision-2026-12-28.md`](cve-decision-2026-12-28.md)). **The tag moved between the
card and the commit:** the release card probed `1.3.15` at 03:40Z carrying a local support
build (`6002fe08…`, 22:14 ET); the GitHub mirror sync then ran the workflows on `6ccc327`
at 03:53Z, `Verisim Support CI/CD` succeeded and at 03:58Z published `1.3.15` + `latest`
as index `5c66c48c…` (OCI labels version=1.3.15 / revision=6ccc327). The re-probe before
committing caught it and the pin names the CI-published digest; the boot-verified support
bytes are `5c66c48c…` itself. `Verisim Grocery CI/CD` failed on the same push at
`Generator unit tests + coverage gate` (the 3 pre-existing `test_vendor_lifecycle`
failures, t_5110a8ab; its approved PR #120 is not merged) so grocery's `Push to Docker Hub`
was skipped and grocery's `1.3.15`/`latest` are the hand-built `0ca41b4ada80…` (no OCI
version/revision labels). A count is a dated record; a re-pin re-scans.

[`cve-scan-2026-10-01.md`](cve-scan-2026-10-01.md) is the earlier record of the same
minio/mc/dockhand bytes — it reads lower because the Trivy database moves daily:
dockhand is 0 / 7 there and 4 / 39 on the identical digest `63ffc7dd…`, which is
exactly why a count here is a dated record and not a property of the image. The two
verisim rows read the same counts on two different image IDs; that was checked
rather than assumed — same base image plus the same Python package versions, 671
distinct (id, package, version) tuples in each scan and the sets identical.

The table is asserted, not merely written: cases 15–17 of
`e2e-testing/test-image-pins.sh` compare it to [`image-pins.lock`](image-pins.lock)
in BOTH directions — a stale digest, a row with no lock entry, and a lock entry with
no row each fail naming the offending row (t_c5efef3b). Before those cases existed
this table sat three releases behind the lock and omitted a row, and nothing noticed.

The three registry pins moved on 2026-10-01 and the CVE counts travelled with the bytes —
same config digests (`14cea493…`, `a7fe349e…`), same 9/6 and 1 layers, same versions.
`quay.io/minio/minio@sha256:14cea493d9a3…` was **retired** (quay 401s the whole `minio`
namespace) and `smiti/verisim-grocery@sha256:39f53c449f3b…` was **orphaned** (alive repo,
that digest under no tag — a force-push or re-publish had dropped it). The grocery pin now
resolves under the estate's own `infra/*` namespace (`t_03f13a8f`, `t_62b06c60`), so state 1
above is what a fresh slot gets for it. The MinIO half of that relocation is history: the
stack was replaced by RustFS on 261209 (t_2c9dfdd8) and both MinIO keys left
`image-pins.lock` with it. The old values are kept in git as the history.

That relocation covered the 2026-09-21 grocery bytes only. The pin has since moved
four releases — `45bdc612…` / 1.3.6 (2026-11-16), `ed2ada0f…` / 1.3.8 (2026-12-01),
`f05528c1…` / 1.3.9 and `341c874b…` / 1.3.10 (both 2026-12-07) — and only the current
release matters for a pull: re-measured 261207, the estate served 1.3.6 and 1.3.8 by
digest and tag (1.3.8 was mirrored under `t_ef33f85a`) and answered 404 for both
`f05528c1…` and `341c874b…`. Since 261219 `compose.yaml` pins `docker.io/smiti`
literally — the registry-prefix indirection was retired (t_18b938c5) after the estate
lane stopped receiving images, so no slot can point a pull at it and the mirror card
`t_1082970b` is moot (t_fc61ed48).

Two things that scan is evidence of, not a suggestion:

- **`minio/mc` was the sharp end, and that is why it is gone.** `minio-init` ran `mc`
  as a one-shot on every `compose up` with the S3 root credentials in its environment,
  and the pinned binary carried 2 CRITICAL / 58 HIGH (2 / 51 in the 2026-10-01 record).
  Republishing made the vulnerable build *recoverable*, not *upgradable*: no registry
  serves any other version of it, so upgrading was a vendor-or-build decision
  (`t_03f13a8f`). The resolution was to remove the dependency rather than patch it —
  `objectstore-init` now uses public, digest-pinned `amazon/aws-cli` for the same
  head-bucket/create-bucket bootstrap (t_2c9dfdd8).
- **These counts are dominated by the base OS**, not by application code, which is
  why the fix for a future finding is nearly always a re-pin rather than a patch.

## Related

- `objectstore/README.md` — the current stack: why RustFS, the pin, the data dir, the
  uid contract and the rollback path.
- `docs/rustfs.md` — the decision record and the admission battery behind that pin.
  (`minio/README.md`, the retired stack's record of why its two images could not be
  re-pulled, is in git history at the swap commit `t_2c9dfdd8`.)
- `e2e-testing/test-source-pin.sh` — the older, verisim-specific pin check. Kept:
  it asserts the data-contract properties of that one stack (pull_policy, no other
  stack claiming the same container_name). `verify-image-pins.sh` is repo-wide and
  does not subsume it.
- `t_03f13a8f` — vendor or publish minio/mc and the verisim pin.
- `t_44f5663e` (verisim CI gating), `t_08134a54` (data-lab CI) — where this checker
  should eventually be wired to fail a build.
