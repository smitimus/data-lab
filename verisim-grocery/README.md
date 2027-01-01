# Verisim Grocery

## Access
| Item         | Value                                                           |
|--------------|-----------------------------------------------------------------|
| Streamlit UI | http://YOUR_SERVER_IP:8501                                      |
| API docs     | http://YOUR_SERVER_IP:8010/docs                                 |
| PostgreSQL   | YOUR_SERVER_IP:5499 / user: verisim / pass: verisim / db: grocery |

## What It Does
Standalone grocery store mock data generator. Runs the verisim-grocery image as a single container — PostgreSQL + FastAPI + Streamlit UI + data generator managed internally by supervisord.

**The image is PINNED BY DIGEST, and the pin is SITE-LOCAL.** The digest lives in
`verisim-grocery/.env`, not in a tracked file:

    verisim-grocery/.env    VERISIM_IMAGE_DIGEST=sha256:<digest>

`compose.yaml` interpolates that variable and carries only a fallback, so a clone with no `.env`
pin still comes up on real, pullable bytes:

    image: docker.io/smiti/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:185735171d73…}

The fallback is `sha256:185735171d73…` — release **1.3.26** (2027-01-01), grocery CI publishing
the seeded `pos.price_history` own drift that accumulates backward and carries its documented
variance share (verisim `t_cc3bd1c3`), published to
Docker Hub by GitHub Actions
`Verisim Grocery CI/CD` run 53128941845 (tags `1.3.26` + `latest` with OCI labels version=1.3.26 /
revision=1b6308e; rollback 1.3.25 = `64bae740845b…`, still on Hub) and recorded with its
measurements in `docs/image-pins.lock`. The registry is
pinned to Docker Hub (`docker.io/smiti`): the estate registry lane was retired 2026-12-19
(`t_18b938c5`), so no slot can point the pull at another registry. A deployed slot normally pins
its own digest rather than the fallback; what a slot actually runs is what its `.env` says.

Move the pin with `bash verisim-grocery/pin-image.sh sha256:<digest>` (`--show` reads it, `--clear`
drops it). The script writes `.env`, backs the previous one up, and refuses a digest that is
neither on this host nor pullable. **Do not "re-pin" by editing the default in `compose.yaml`** —
that moves the fallback, not the pin, and the slot keeps running the old bytes. Ask compose what a
slot will run, do not infer it from the file:

    docker compose -f verisim-grocery/compose.yaml config --images

A floating tag is not a version, and this stack's *content* is a data contract: the Airflow DAG
reads 32 named relations out of it, so an image that serves fewer of them does not error — the
readiness sensor holds the run and it looks like a hang. On 2026-09-21 dev (106) and test (107) ran
the same `:latest` tag with different bytes (dev a 07:45 build serving `online.orders` /
`pos.returns`; test the three-week-old 1.3.2 serving neither), five ingest tasks 404'd, and nothing
said so until the pipeline was already stuck (`t_9f544379`). The same class had bitten minio earlier
(a `:latest` namespace that had gone unpullable).

### How the pin got here

A digest is pinned because a tag is not a version. But a digest written into `compose.yaml` is a
*tracked* fact, and that was the next failure. Every digest below is dated history — the pin itself
is per-slot, in `.env`.

- **2026-10-04, 08:45Z** — first digest pin: the published release **verisim 52a93b5** (origin/main's
  tip, `t_a6ecb731`), Docker Hub tag `smiti/verisim-grocery:52a93b5d102011753ec3c41da44d52f59c48e108`
  = `:latest`, CI-pushed at 08:45Z, OCI index digest `sha256:03a0692e…`. It was re-mirrored into our
  own registry byte-for-byte (tag `dev-2026-10-04-0845`), so that pin named Gitea while resolving to
  the exact published manifest (`t_eb192cb9`; the mirror is required by `docs/image-pins.lock` — a pin
  into someone else's registry is only as durable as their publishing hygiene, and Docker Hub had
  already orphaned one of ours, `t_03f13a8f`). The pin it replaced, `sha256:39f53c44…` (verisim
  37c8d7d), had never been released at all, so `39f53c44… != 03a0692e…` made that re-pin a fleet
  **upgrade**, not a re-tag.
- **2026-10-04, 10:11Z** — re-pinned 86 minutes later to **verisim 416ea83** (`sha256:b1589f84…`) for
  the one-commit price-history fix. `03a0692e…` was a perfectly good pin that simply did not contain
  the fix, and verisim's CI publishes to Docker Hub only, so the new release never reached our mirror.
  (86 minutes is Docker Hub publication time, `tag_last_pushed` 08:45:34Z → 10:11:44Z; the two
  data-lab pin commits, `54a8520` → `0126b26`, are 69 minutes apart.)
- **2026-10-25** — **the pin left `compose.yaml`** (`t_66647bbd`). A literal digest in a tracked file
  is a tracked fact, and a slot runs `git reset --hard origin/main` routinely (every dbt/DAG update,
  and every refresh). The reset restored the old digest, the next `docker compose up` silently started
  the old image, and that image bootstrapped the data dir with an old `schema.sql` the current image
  could not seed against — crash-looping every 4s behind a `pg_isready` healthcheck that stayed green.
  Hence the gitignored `.env` plus `pin-image.sh`, which `git reset --hard` cannot reach.
- **2026-11-16** — the fallback caught up to release **1.3.6** (`sha256:45bdc612…`), the first publish
  since 2026-10-04 and the first fallback that answers every route the ingest declares, the six vendor
  routes included.
- **2026-12-04** — the fallback moved to **1.3.8** (`ed2ada0f…`, published 2026-12-01); then
  **2026-12-07** — it moved on to **1.3.9** (`f05528c1…`) and **1.3.10** (`341c874b…`), the
  release carrying the one-time-bootstrap price-history seed. `docs/image-pins.lock` holds the
  measurements for all three and a CVE record for 1.3.9 and 1.3.10 only; 1.3.8's scan is
  `docs/cve-scan-2026-12-06.md` (`6 CRITICAL / 150 HIGH / 242 MEDIUM`).
- **2026-12-28** — the fallback moved to **1.3.14** (`a92f69ad110a…`), the pillow-13.0.0 /
  starlette-1.11.2 dependency uplift plus the dead-Streamlit-dashboard `/health` key fix
  (t_5797360b), on top of 1.3.11's generator fixes and 1.3.12's support indexes; the 2026-12-28
  re-scan (`docs/cve-scan-2026-12-28T0819Z.md`) reads 1 / 118 / 286 against 1.3.10's 6 / 172 /
  348. 1.3.10 (`341c874b…`) stays on Hub for rollback.
- **2026-12-29** — the fallback moved to **1.3.15** (`0ca41b4ada80…`), the image-size release
  (the app venv's pip module + bytecode removed, `pip-26.3.1.dist-info` metadata remains;
  base-image system pip 24.0 unchanged; no dependency test suites, no PGDG build tools, no
  apt-created cluster, no `/usr/share/i18n`; no schema/API/config change — `/app/api/main.py`
  `c7c13683…` byte-identical); the 2026-12-29 re-scan (`docs/cve-scan-2026-12-29T0551Z.md`)
  reads 1 / 113 / 269 against 1.3.14's 1 / 118 / 286. 1.3.14 (`a92f69ad110a…`) stays on Hub
  for rollback.
- **2027-01-01 (1)** — the fallback moved to **1.3.26** (`185735171d73…`), CI-published
  after the seeded `pos.price_history` own-drift fix (verisim `t_cc3bd1c3`:
  `sample_price_paths` used `own[min(own)]`, always `own[0] = 1.0`, so the SKU-own channel
  never accumulated, and applied `(1 - price_market_factor_weight)` twice; own drift now
  accumulates backward and carries the documented `(1 - w)` variance share (~35% at the
  shipped 0.65) over the legacy `0.05 * (1 - w)` total width; own share of log-price variance
  median 0.356 / mean 0.545 across 200 seeds, log(price) ~ log(market) R² mean 0.661; newest
  point `price == current_price` 200/200; `old_price = lag(new_price)` chain unchanged).
  vs 1.3.25 `/app/generator/elasticity.py` moved (`5a504c0b…`, was `cdfb3899…`),
  `/app/generator/config.py` doc comment only (`8527f061…`, was `53ddc425…`),
  `/app/generator/tests/test_price_elasticity.py` moved (`4be15b48…`, was `f93e9ee0…`; new
  own-drift test) and `/app/config.yaml` comment only (`37ceed4d…`, was `b750ce05…`);
  API/UI/generator-main/schema/integrity-SQL/migrations/packages unchanged. No schema DDL
  or `sources.yml` change — seeded-value distribution only (the seed runs only while
  `pos.price_history` is EMPTY; existing slots keep their old rows until a repeat
  `TRUNCATE pos.price_history` + generator restart). The 20270101T1125Z re-scan
  (`docs/cve-scan-20270101T1125Z.md`) reads 1 CRITICAL / 114 HIGH / 293 MEDIUM, the same
  package set as 1.3.25 (delta is the Trivy DB). 1.3.25 (`64bae740845b…`) stays on Hub for
  rollback.
- **2026-12-31 (2)** — the fallback moved to **1.3.25** (`64bae740845b…`), CI-published
  after SEMA-16 is scoped to the originating store order's write clock (verisim `t_d51fc2ca`:
  `AND COALESCE(so.created_at, se.created_at) >= ip.supplier_assigned_at`, joining
  `inv.products ip`, `LEFT JOIN fulfillment.orders fo`, `LEFT JOIN ordering.store_orders so`, so
  a receiving short is scoped by its store order's write clock and a `dsd_delivery` short by its
  own — no fulfillment parent, CHECK). vs 1.3.24
  `/app/generator/sql/check_cross_schema_integrity.sql` moved (`7a8e09a8…`, was `d72cf887…`),
  the integrity spec moved (`af8d5d7a…`, was `b85038b6…`), and
  `test_supplier_assignment_stability.py` (`c0fce1c1…`) and
  `cross_schema_relationship_map.md` (`75f5f19a…`) moved; API/UI/generator-main/config/schema/
  migrations/packages unchanged. The 20261231T1436Z re-scan
  (`docs/cve-scan-20261231T1436Z.md`) reads 1 CRITICAL / 114 HIGH / 293 MEDIUM, the same
  package set and counts as 1.3.24. 1.3.24 (`5c0db07d897b…`) stays on Hub for rollback. The
  existing slots' `inv.short_ship_events` rows are lawful history and are not deleted.
- **2026-12-31 (1)** — the fallback moved to **1.3.24** (`5c0db07d897b…`), CI-published
  after the seeded pos.price_history `old_price` fix (verisim `t_111f0462`:
  `sample_price_paths` took `points[i+1]` (the newer point) as `old_price`, so the seeded
  window had `old_price = lead(new_price)` and an inverted `(new_price - old_price)` sign;
  it now takes `points[i-1]`, the oldest recorded point self-referencing). vs 1.3.23
  `/app/generator/elasticity.py` moved (`cdfb3899…`, was `ddddf38d…`) and
  `/app/generator/tests/test_price_walk.py` moved (`30b33098…`); API/UI/generator-main/
  config/schema/migrations/packages unchanged. The 20261231T1049Z re-scan
  (`docs/cve-scan-20261231T1049Z.md`) reads 1 CRITICAL / 114 HIGH / 293 MEDIUM, the same
  package set as 1.3.23 (the delta is the Trivy DB). 1.3.23 (`a0c5cc8212e6…`) stays on Hub
  for rollback. Existing slots keep their inverted seeded rows until a wipe-and-reseed —
  the seed only runs on an EMPTY pos.price_history.
- **2026-12-30 (2)** — the fallback moved to **1.3.23** (`a0c5cc8212e6…`), CI-published
  after the SEMA-30 assignment-epoch fix (verisim `t_6dde0c4a`: SEMA-30 scoped with `AND
  so.created_at >= ip.supplier_assigned_at`; shared `/{industry}/inventory/products` now
  projects `ip.supplier_assigned_at`, payload key set 11 -> 12); vs 1.3.22 `/app/api/main.py`
  moved (`6c9beca8…`), `/app/generator/sql/check_cross_schema_integrity.sql` moved
  (`d72cf887…`), the integrity spec/test/docs moved; UI/generator-main/config/schema/
  migrations/packages unchanged. The 20261230T1432Z re-scan (`docs/cve-scan-20261230T1432Z.md`)
  reads 1 CRITICAL / 113 HIGH / 273 MEDIUM, the same package set as 1.3.22. 1.3.22
  (`5859e96b…`) stays on Hub for rollback.
- **2026-12-30** — the fallback moved to **1.3.22** (`5859e96b9d70…`), CI-published
  after the grocery vendor-coverage fix (verisim `t_b5339905`: `plan_supplier_assignments`
  seats every vendor in a pool on at least one department — Deli FRFP -> KEHE, Dairy & Eggs
  UNFI -> MCLN on the shipped catalogue; existing data dirs repair on next boot, 90 rows);
  vs 1.3.17 `/app/generator/models/suppliers.py` moved (`77c387ad…`), `/app/config.yaml`
  comment only (`b750ce05…`), API/UI/generator-main/schema/migrations/packages unchanged.
  The 2026-12-30T1207Z re-scan (`docs/cve-scan-2026-12-30T1207Z.md`) reads 1 CRITICAL /
  113 HIGH / 273 MEDIUM, the same package set as 1.3.17 (269 MEDIUM there — the Trivy
  DB moved). 1.3.17 (`1c0c02da…`)
  stays on Hub for rollback.
- **2026-12-29 (2)** — the fallback moved to **1.3.17** (`1c0c02da5d15…`), CI-published again
  after the vendor-lifecycle tests pinned a reference day (PR #120, t_5110a8ab;
  `advance_vendor_lifecycle` gained an optional `today=None` anchor); vs 1.3.15 the API main
  carries the 1.3.16 keyset cursor and `suppliers.py` moved, packages unchanged. The
  2026-12-29T1454Z re-scan (`docs/cve-scan-2026-12-29T1454Z.md`) reads 1 / 113 / 269, the same as
  1.3.15. 1.3.15 (`0ca41b4a…`, hand-built) stays on Hub for rollback.

Moving the pin is still deliberate and reviewable — it now edits `.env` through `pin-image.sh` instead
of a tracked line. `app-layer.sh` step 6b fetches and verifies the pin compose resolves before
`start.sh` runs; the deploy summary then reports `verisim=sha256:…` per slot and refuses `provisioned`
when the running container is not the pinned image.

On first start, the generator auto-backfills 30 days of transaction history, then switches to real-time simulation (15-minute ticks). The Airflow pipeline reads from this database every 15 minutes.

**Streamlit UI tabs:** Dashboard (live metrics, auto-refresh) · Generator Control (start/stop/backfill) · Scenarios · Promotions (coupons, weekly ads) · Distributions · Table Explorer · Data Dictionary

## Key Config Files
- `verisim-grocery/compose.yaml` — its `image:` line interpolates
  `docker.io/smiti/verisim-grocery@${VERISIM_IMAGE_DIGEST:-sha256:185735171d73…}`
  and exposes ports 5499, 8010, 8501. The live pin is `verisim-grocery/.env`, moved with
  `pin-image.sh` (see above) — the default here is only the fallback. The registry is
  pinned to `docker.io/smiti` (estate registry lane retired 2026-12-19, t_18b938c5).
- **Networks:** the container sits on `verisim-grocery_default` plus `datalab_shared`.
  The Airflow worker joins `datalab_shared` to reach the source **by service name**
  (`verisim-grocery:8000` for the API, `:5432` for the DB) instead of the host IP.
  Never address the source by host IP from the pipeline: a stale `IP` value makes the
  ingest silently read a *different* instance's dataset (t_05b48b69, 2026-09-21).

## Usage Notes
- **This is the release-mode stack** — pulls the pinned release image from Docker Hub
  (`docker.io/smiti/verisim-grocery`; the registry is pinned to Docker Hub since the estate
  registry lane was retired 2026-12-19, `t_18b938c5`), no source code needed
- **For development** on the generator itself: use `verisim/switch.sh dev` from the verisim repo
- **Querying the source data:**
  ```bash
  docker exec verisim-grocery psql -U verisim -d grocery -c "SELECT COUNT(*) FROM pos.transactions;"
  ```
- **Check generator status:** Streamlit UI → Generator Control tab, or:
  ```bash
  curl http://localhost:8010/grocery/generator/status
  ```
- **Force backfill reset** — clears generated data for a date range and re-backfills it:
  ```bash
  curl -X POST http://localhost:8010/grocery/generator/start \
    -H "Content-Type: application/json" \
    -d '{"mode":"backfill","force":true}'
  ```
  **`force=true` was broken and is now fixed** (verisim t_e1a82c0c): `_clear_date_range`
  deleted `pos.transactions` and `online.orders` without deleting `inv.stockout_events`,
  which FKs both, so the call aborted on the constraint as soon as any stockout row
  existed. Nothing in this repo calls it — the only mention of `force` here is this
  line — so no data-lab task silently failed on it.

  For a full re-seed, prefer `e2e-testing/verisim-reset-cycle.sh`, which drives the
  dedicated reset route and then rebuilds the EDW to match. A generator-side reset
  invalidates the raw layer: `full` tables self-heal on re-ingest, but `incremental`
  ones do not (their watermark predates the regenerated history), so the raw schemas
  must be dropped and rebuilt — see that script and `airflow/README.md`,
  "Recovering from an excess".

- Meltano reads from this postgres (port 5499) — the shared EDW postgres (port 5432) is a separate container
