# Inbound rate limiting — which layer limits what

Written 2026-10-01 (card `t_d41042aa`, audit finding H1). The point of this file
is that the next audit does **not** have to re-derive the answer.

## The short version

**There is no edge.** The stack publishes its ports directly and nothing proxies
them, so "put a rate limiter at the edge" is not available today. What exists is
per-service, and only two of the published ports have any inbound limit at all.

| Published port | Service | Inbound limit today | Where it is set |
|---|---|---|---|
| 80 | homepage | none | — |
| ~~3000~~ | dockhand — **no longer a published port** (loopback only since 2026-12-14, t_ce4519d2) | n/a | `dockhand/compose.yaml` binds `127.0.0.1:3000` |
| 5432 | postgres | **ceiling only**, 40 concurrent connections | `postgres/compose.yaml` `command:` |
| 8080 | airflow | **none** | — |
| 8082 | dbt-docs | none | — |
| 8088 | superset | **per-path**: login 10/min, SQL Lab 5/min, everything else 50/s, `/health` unlimited | `superset/superset_config.py` |
| 8501 / 8010 / 5499 | verisim-grocery | none | — |
| 8978 | cloudbeaver | **none** | — |
| 9000 / 9001 | objectstore (RustFS) | none | — |

## Why there is no edge layer

The audit assumed nginx-proxy-manager fronts the estate. It does not, for this
stack. Verified on CT106 `dev` 2026-10-01:

* No proxy container exists on the host — `docker ps -a` has no nginx/traefik/caddy.
* The host that runs nginx-proxy-manager (`dr1`, 192.168.3.3) does not answer ARP
  or ICMP from this network, and its NPM admin port is closed.
* Every data-lab port answers **directly** on the LAN from a second host:
  `http://192.168.3.6:8088` → 302, `:8080` → 200, `:8978` → 200.

So any per-service limit has to live in the service. If a proxy is ever put in
front of these ports, this table is the list of limits that proxy would sit in
front of, and the residual gaps below become the reason to add it.

## Superset — what the fix changed, and what was already true

The audit's claim was that no rate limiting exists anywhere in `data-lab`. For
Superset that is **wrong**, and the correction matters because it changes what
the fix had to be.

Superset already rate-limits, and has for a long time:

```python
# upstream superset/config.py:296
RATELIMIT_ENABLED = os.environ.get("SUPERSET_ENV") == "production"
```

The image sets `SUPERSET_ENV=production`, so the limiter is live. A 60-request
burst of `GET /api/v1/dashboard/` returns `429 "429 Too Many Requests: 50 per 1
second"` at request 44. That is real, working inbound rate limiting.

What made it worthless was two gaps, both measured on the live instance:

1. **50/s for every path is not a limit worth having here.** Each request can be
   a SQL Lab query against the EDW, and `SQLLAB_TIMEOUT` is 300 s — so 50/s
   permits 50 concurrent multi-minute arbitrary-SQL queries.
2. **`/api/v1/security/login` was completely unlimited.** 60 rapid logins
   returned 60× HTTP 200 and zero 429. Flask-AppBuilder ships `AUTH_RATE_LIMIT`
   ("5 per second" by its own `setdefault`) and it is attached — but to its own
   login **blueprint** (`flask_appbuilder/security/manager.py:820-823`), which is
   the browser form at `/login/`. The REST login that the seed scripts use, and
   that a credential-stuffing run would use, is not covered by it.

The fix replaces the flat string with a per-path decision:

```python
RATELIMIT_APPLICATION = _superset_rate_limit   # a callable, resolved per request
```

flask-limiter resolves `RATELIMIT_APPLICATION` on every request, so returning a
different string per path gives per-path limits in one config key. Verified
in-image against flask-limiter 3.7.0, through the same `init_app` path FAB uses:
login → `429` on the 4th request, SQL Lab → `429` on the 6th, `/health` → 150
consecutive `200`.

### The login budget is 10/min, and that number was not the first one

The first value deployed was 3/min, chosen from the security side alone. It
broke the stack's own reseed chain, which is the one thing a rate limit must
never do. `superset-setup` runs `setup.py` plus three `create_*_dashboard.py`
scripts in sequence at every stack start, and **each authenticates separately**
— four logins back to back. Measured on the live instance at 3/min: login 1 →
200, login 2 → 200, login 3 → **429**. What that leaves behind is the
previously-seeded dashboard set and a failed setup, which is the worst possible
failure mode for this kind of change.

A multi-value limit (`"3 per minute; 10 per 5 minutes"`) would express "strict
sustained rate, generous burst", but it **does not work** here: verified in-image,
flask-limiter 3.7.0 applies only the first element and still blocks at 3. So
the burst allowance has to come from a single number that fits the workflow.
10/min caps credential stuffing at 600 attempts/hour per source IP and clears
the chain with 6 requests of headroom.

`e2e-testing/test-rate-limits.sh` guards this: it fails if six sequential
logins do not all return 200. It runs inside the release gate as
`full-cycle.sh` phase 8d (t_bfa91143), against the slot's own Superset; the
admin credential is read from that slot's `global.env` (`SUPERSET_USER` /
`SUPERSET_PASS`), because the password is generated per host since
t_8bfb10c8 — the pre-rotation default pair only works on a slot that never
rotated.

### Testing the SQL Lab path needs a bearer token

Worth knowing before anyone "fixes" a red test: an unauthenticated POST to
`/api/v1/sqllab/execute/` returns **400 "The CSRF token is missing"** and never
reaches the rate limiter, because CSRF (card `t_fe20cb78`) rejects it in a
`before_request` handler. A burst built that way reports a limit as missing when
it is present. The test logs in once and sends `Authorization: Bearer`.

The proven result on the live instance, authenticated:

```
superset login            n=60  {200: 3, 429: 57}   first429_at=3   (at 3/min)
superset SQL Lab execute  n=30  {400: 5, 429: 25}   first429_at=5
  429 body: "429 Too Many Requests: 5 per 1 minute"
superset /health          n=120 {200: 120}         never throttled
```

(The 400s on the SQL Lab line are the empty `{}` body failing validation *after*
the limiter admits it — they are the requests that counted against the budget.)

Limits come from `global.env` (`SUPERSET_RL_LOGIN`, `SUPERSET_RL_SQLLAB`,
`SUPERSET_RL_DEFAULT`, `SUPERSET_RL_HEALTH`, `SUPERSET_RL_STORAGE_URI`), so they
are per-host configurable like everything else in this stack.

### Two caveats that are part of the design, not bugs

**`/health` is deliberately exempt.** A throttled health probe makes Docker
report the container `unhealthy` and any monitoring in front of it report the
instance DOWN — the limiter would cause the outage it exists to prevent. Upstream's
flat 50/s would in fact throttle a busy poll loop.

**The limits are per gunicorn worker.** Storage defaults to in-memory, and this
image runs 2 workers, so a `3 per minute` budget is ~`6 per minute` in practice
and a container restart clears the count. Set `SUPERSET_RL_STORAGE_URI` to a
shared store to make it exact. Not done here on purpose: the only redis on the
stack is Airflow's, on `airflow_airflow_network`, and Superset is not on that
network — joining two stacks that currently share no failure domain is a
decision for the operator, not a side effect of a security fix. The
`SUPERSET_RL_STORAGE_URI` plumbing is in place for when it is made.

## Postgres — a ceiling, not a rate limiter

`max_connections` is lowered from the 100 default to 40 via a server start
parameter in `postgres/compose.yaml`. Every role in `pg_roles` had
`rolconnlimit = -1` (unlimited), including the `postgres` superuser that Airflow,
Superset, dbt-docs, CloudBeaver and the EDW tooling all authenticate as.

This bounds the blast radius — a connection flood now fails with "too many
clients" instead of forking 100 backends and taking every stack on the host down
with it. It does **not** police who connects: Postgres has no native per-IP
connection-rate limit, so a flood from one host can still consume the whole
budget. 40 was chosen from measurement: 16 connections at steady state, dbt
running 4 threads. Applying it needs a container recreate.

## What is still unmitigated

Stated plainly rather than left for the next audit to rediscover:

* **airflow (8080) has no inbound limit and no lever for one.** Verified
  in-image on 3.3.0: zero hits for `rate.?limit|throttl|max_requests` in its
  config template, and zero hits for any limiter in the whole `airflow` package.
  `/auth/token` took 40 rapid requests with no 429, and each DAG trigger is real
  work against the warehouse. Closing this needs a reverse proxy in front of
  8080, or an ASGI/FastAPI middleware added to the image.
* **cloudbeaver (8978) has no inbound limit and no lever for one.** It is an
  ad-hoc SQL IDE on the LAN, so it is the same exposure SQL Lab has, with the
  `admin`/`admin` credential problem from card H3 on top. No rate-limit or
  throttle knob exists in its conf, and no `CB_*` env var exposes one.
* **dbt-docs (8082), objectstore (9000/9001), verisim (8010/8501) and
  homepage (80) are unthrottled** and mostly cheap, so the practical risk is low.
  The object store is the exception worth noting: 9000/9001 publish its admin
  console (RustFS at `/rustfs/console/` since t_2c9dfdd8; MinIO before that), and its
  root credential is generated per host into `global.env`
  (`S3_ACCESS_KEY`/`S3_SECRET_KEY`) instead of shipping as a default, so the
  console is a real admin surface behind a per-install secret.
* **No edge means no defence in depth.** Every limit here is per-service and
  dies with its container. A proxy in front would be strictly better and would
  also let the residual gaps above be closed in one place.

**Recommendation for the next pass:** put a reverse proxy in front of the
published ports. It is the only change that closes airflow, cloudbeaver and
dbt-docs together, and the per-service limits documented above would then sit
behind it rather than instead of it.

## How to verify any of this still holds

```bash
# Superset: login is limited, SQL Lab is limited, /health is not
# (see e2e-testing/test-rate-limits.sh — it prints the status-code histogram
#  per endpoint, which is the only proof that a limit fires)

# Postgres: the ceiling in force right now
docker exec postgres psql -U postgres -tAc "show max_connections;"

# The table at the top of this file, re-derived from the running host
docker ps --format "{{.Names}}\t{{.Ports}}" | sort
```
