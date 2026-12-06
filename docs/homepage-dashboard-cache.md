# HomePage's server-rendered dashboard cache — the reboot path (accepted limitation)

Status: **accepted limitation** for the host-reboot path on the data-lab slots, recorded
2026-12-06 under card **t_7c5a7a63**. Card **t_223fc97b** (homepage v2.4.0 → v2.9.1)
fixed the *version* defect and added the `start.sh` convergence step this document
describes; this is the residual that review of t_223fc97b measured and carded.

## The mechanism (upstream source, v2.9.1)

HomePage v2.6.0+ renders `/` on the server with `getServerSideProps`. That path calls
`getDashboardData()`, which keeps its result in an in-process `memory-cache` with **no
TTL**:

- `src/utils/config/dashboard.js` — `getDashboardData()` does
  `cache.get("homepageDashboardData")`; on a miss it builds the payload, `cache.put(...)`
  the pending promise, and returns it. Nothing expires it.
- `src/pages/api/revalidate.js` — calls `invalidateDashboardData()` (`cache.del`) and
  returns `{"revalidated":true}`.
- `src/pages/api/services/index.js` — calls `servicesResponse()` **live on every
  request**; it is **not** cached. This is the endpoint a focused browser re-fetches.
- `src/pages/api/healthcheck.js` — returns the literal string `up`; it does not touch the
  dashboard cache.

So the first request to `/` after the process starts fixes the server-rendered payload
until something calls `/api/revalidate`.

## Which start path converges, and which does not

- **`start.sh` path — converges.** `start.sh` starts homepage early (step 2) so the
  landing page is up while the rest comes online, then **step 11** calls
  `/api/revalidate` after the last stack starts. A normal `stop.sh` → `start.sh` cycle is
  therefore correct.
- **Host-reboot path — does not converge.** A reboot does not run `start.sh`. Containers
  return via their `restart:` policies. HomePage's own healthcheck
  (`test: wget -qO- http://localhost:3000`, `start_period: 40s`) is then the **first**
  request to `/`, and it fires while slower stacks (airflow, superset, dbt-docs) are still
  starting. The server-rendered page freezes that subset for every later reader until
  something calls `/api/revalidate`.

## Measured behaviour

Measured 2026-12-06 on dev/106 and test/107, homepage v2.9.1
(`ghcr.io/gethomepage/homepage@sha256:62d91aa4…`):

- A **focused browser self-heals.** The page issues `/api/services` on load and again on
  the focus event (verified with CDP `Emulation.setFocusEmulationEnabled`), so the client
  renders the live service set even when the server payload was frozen. A real browser
  shows all eight services.
- **`curl` and any JS-less/monitoring client read the frozen server payload.** That is the
  same page `start.sh` step 11 exists to prevent — just reached by a different start path.
- The live endpoint is truthful: `GET /api/services` returns the current eight services
  (`Airflow, CloudBeaver, dbt Docs, Dockhand, MinIO, PostgreSQL, Superset, Verisim Grocery`);
  `GET /` on a converged instance is `200`, 56 339 B, one `Data` group with eight tiles.

Re-verified live on dev/106 and test/107 on 2026-12-06: `/` → `200`, 56 339 B, eight
`service-name` tiles, one `service-group-name` (`Data`); `/api/services` → eight containers;
`/api/healthcheck` → `up`; `/api/revalidate` → `{"revalidated":true}` and the next `/`
rebuilds the full eight tiles.

## Why this is accepted (and not fixed here)

The two candidate fixes both add machinery to a state this card should not perturb:

- **A boot-time converger** (a `systemd` oneshot on each slot, or a compose sidecar that
  revalidates when the `/api/services` set changes) is the real fix, but these slots are
  **ephemeral staging/test guests** (`slots.yaml` role `staging`, `backup: none`) rebuilt
  from template + repo. A host `systemd` unit would need cross-repo install plumbing in
  `app-layer.sh` and would not survive a rebuild; a new sidecar container would contradict
  the "17 long-running containers the stack is made of" list in `infra/scripts/app-layer.sh`,
  so that deploy-side count would need an infra-repo edit.
- Those slots are also **70 commits behind `origin/main`** with an open refresh/deploy
  decision owned by another card (**t_a0d30e09**). Landing new boot machinery into that
  drift is a bigger, riskier change than this residual warrants right now.

And the blast radius is genuinely narrow: **no automated consumer in this estate reads `/`
for service presence.** The monitoring pane's blackbox targets are airflow, superset and
verisim only, plus node/postgres exporters (`infra/slots.yaml` → `monitoring:`); HomePage is
not an HTTP probe there.

## Contract: what monitoring/automation may read

- **Service presence / inventory:** read **`/api/services`** — it is live per request.
  Parse the array of groups → services → `name`.
- **Liveness:** read `/api/healthcheck` — it returns the literal `up` and does not touch the
  dashboard cache. Do **not** use `/api/ping` as a health check: it is the per-service ICMP
  endpoint (`?groupName=…&serviceName=…`, and the service needs a configured `ping:` host);
  with no parameters it answers `400`.
- **Do not** read `/` for service presence. It is a no-TTL server render on the reboot
  path and may be a frozen subset. A `200` from `/` proves the process answers; it does
  **not** prove every tile is present.

## Converge by hand (or from your own boot hook)

```bash
docker exec homepage wget -qO- --header='Host: localhost' \
  http://localhost:3000/api/revalidate
```

Returns `{"revalidated":true}`. The next request to `/` rebuilds the payload from the
services that are up at that moment. `start.sh` step 11 runs exactly this after the stack
starts; the reboot path has no equivalent until the deferred fix lands.

## Revisit

This stops being "accepted" the moment a boot-time converger ships. Land it together with
the slot refresh (t_a0d30e09) so the machinery arrives on a tree that can actually be
deployed and verified. A converger that revalidates whenever the `/api/services` set
changes needs no hard-coded service count and covers late-arriving stacks.
