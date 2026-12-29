# Content-Security-Policy — what each surface actually gets, and why

Audit finding H4 (`t_f4202b79`, re-run audit 2026-10-01). The finding as written said
**no CSP is configured anywhere** and offered two mutually exclusive layers (nginx-proxy-manager,
or per-app). Both options were wrong on this stack. This file records what is really true, so the
next audit does not re-derive it.

## Status

| | state |
|---|---|
| Superset `:8088` | **already has CSP** — upstream Flask-Talisman. No change made, deliberately. |
| Airflow `:8080` | CSP via `airflow/plugins/csp_middleware.py` (an `AirflowPlugin`), bind-mounted into every airflow service. **Deployed 2026-11-16.** |
| HomePage `:80` | no app-level knob. CSP via the `csp-homepage` sidecar (`csp-proxy.py`). **Deployed 2026-11-16.** |
| CloudBeaver `:8978` | no app-level knob. CSP via the `csp-cloudbeaver` sidecar. **Deployed 2026-11-16.** |
| dbt-docs `:8082` | no app-level knob. CSP via the `csp-dbt-docs` sidecar. **Deployed 2026-11-16.** |
| Marmot `:8980` | **app-level CSP built into the binary** (hash-based `script-src`, no `'unsafe-inline'`), so NO sidecar — fronting it with one would weaken it. **Deployed 2026-12-20.** |

Verified on CT106 `dev` against the running stack, not by reading config.

## How it is wired (261116)

Three things changed, and the shape matters more than the policy text:

**1. Airflow — the plugin is loaded by Airflow's plugin manager, not by a
monkeypatch.** `airflow/compose.yaml` bind-mounts the tree's
`airflow/plugins/csp_middleware.py` at `/opt/airflow/plugins/csp_middleware.py`
(inside the existing `${CONF}/airflow/plugins` directory mount, so a runtime drop-in
still works). Airflow 3.3 collects `AirflowPlugin.fastapi_root_middlewares` in
`plugins_manager.get_fastapi_plugins()` and applies each entry with
`app.add_middleware()` in `init_plugins()`.

> **The first version of this plugin did nothing at all.** It exported a
> module-level `init_middlewares(app)` and claimed that was the plugin hook. It is
> not: `init_middlewares` is Airflow's *own* internal function and iterates no
> plugins. The old harness "proved" it by calling `app.add_middleware()` itself, so
> it would have passed with the plugin deleted. Both are fixed; the harness now
> goes through the real plugins folder and asserts that Airflow discovers the
> middleware. This is the failure mode to remember: **a header test that injects
> the header itself proves nothing about deployment.**

**2. The three knob-less surfaces are fronted by a sidecar, and the app is no
longer published on the LAN.** In each of `homepage/`, `cloudbeaver/` and
`dbt-docs/` the app container is now bound to loopback
(`127.0.0.1:13000/18978/18082` → container port) and the `csp-*` sidecar publishes
the real port (`80` / `8978` / `8082`). Publishing both would leave an unheadered
path to the same origin, which is a bypass rather than a fallback — the loopback
mapping exists only so verification can compare bodies byte-for-byte against the
direct upstream.

The sidecar runs `python:3.12-slim` (pinned by digest) with `csp-proxy.py` mounted
read-only, one container per surface. No image is built, so there is nothing to
drift and nothing to rebuild on a policy edit — recreate the sidecar.

**3. The deploy path asserts the header.** `infra/scripts/app-layer.sh` now reads
`Content-Security-Policy` back from all five surfaces over the wire during
`provisioned` verification and counts a missing header as a failed claim. That is
what stops this from rotting the next time a compose file is edited.


## The finding was wrong about three things

**1. Superset already serves a strict CSP.** Over the wire, `:8088` returns:

```
default-src 'self'; base-uri 'self'; object-src 'none'; style-src 'self' 'unsafe-inline';
script-src 'self' 'strict-dynamic'; worker-src 'self' blob:; connect-src 'self' https://api.mapbox.com ...
```

plus `X-Frame-Options: SAMEORIGIN`, `X-Content-Type-Options: nosniff`, `Referrer-Policy`,
`Permissions-Policy`. Provenance, read off the **running app object** inside the container:
`TALISMAN_ENABLED = True` and `TALISMAN_CONFIG` come from **`superset/config.py` (upstream)** with
`content_security_policy_nonce_in: ['script-src']`, *not* from this repo. The audit grepped
`superset_config.py`, found no TALISMAN block, and concluded no CSP existed — a false negative
from grepping the wrong layer. **Lesson: for a header, read the response, then read the running
app object. A config grep proves nothing about what ships.**

**2. There is no nginx-proxy-manager in front of this stack.** No `nginx`/`traefik`/`caddy`/
`haproxy` container (`docker ps -a`) and no matching systemd unit on CT106. The host that ran NPM
(`dr1`, 192.168.3.3) does not answer ARP. Every published port answers **directly** on the LAN
(`:8088` → 302, `:8080` → 200, `:8978` → 200). Independently found on card H1 (`t_d41042aa`).

**3. Airflow 3.3.0 cannot be given a CSP by configuration.** It removed the Flask webserver that
carried Flask-Talisman:

| probe | result in `airflow-apiserver` |
|---|---|
| `import airflow.www.talisman` | `ModuleNotFoundError` (the module is gone) |
| `importlib.util.find_spec("flask_talisman")` | **ABSENT** |
| `find_spec("talisman")` | **ABSENT** |
| CSP-ish keys in the effective `airflow.cfg` | **none** — only `access_control_allow_{headers,methods,origins}` |

So "Airflow via its Talisman config" is not possible; it needs an ASGI middleware.
`create_app()` → `init_middlewares(app)` is the supported seam.

## Which layer does what, and why it is split

The card said pick one layer. The honest answer is **one layer per surface, because the surfaces
do not offer the same options** — and Superset is deliberately excluded from both.

| surface | mechanism | why not the other |
|---|---|---|
| Superset | none — upstream Talisman already strict | a second policy would be the "both layers" error |
| Airflow | in-app ASGI middleware | it is the only one with a real extension seam, and needs no proxy |
| HomePage / CloudBeaver / dbt-docs | one shared sidecar proxy | none of the three exposes any CSP knob |

Native-knob audit (why the sidecar is necessary for those three):

- **HomePage** — no `middleware.ts`/`middleware.js` in the image, no `*_CSP*` env var.
- **CloudBeaver** — `cloudbeaver.conf` is `${VAR:default}` HOCON; **zero** matches for
  `contentSecurityPolicy` anywhere under `/opt/cloudbeaver/`.
- **dbt-docs** — `dbt docs serve` is `dbt/task/docs/serve.py`, a bare `http.server` subclass.

## The policy, and what it does NOT buy

```
default-src 'self'; base-uri 'self'; object-src 'none'; frame-ancestors 'self';
form-action 'self'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self';
script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'
```

Both policies also carry `worker-src 'self' blob:`. That directive is not
decoration — see "What a browser actually said" below: without it the Airflow UI
cannot start its Web Worker.

`'unsafe-inline'` in `script-src` is **required** on all four surfaces and is a real weakening:
HomePage ships 1 inline `<script>`, CloudBeaver 1, dbt-docs 4, Airflow bootstraps React inline.
There is no nonce pipeline to replace them with, and no external origin to allow — every asset on
all four is self-hosted (parsed from the real HTML: HomePage 20 origins, CloudBeaver 4, dbt-docs 1,
Airflow 2, **all** on their own host:port).

So state the limit honestly, because an audit that oversells CSP produces a finding nobody
prioritises:

- CSP does **not** stop CSRF (C4, `t_fe20cb78`), the docker socket (C3, `t_e059c85d`), or
  `admin`/`admin` CloudBeaver (H3, `t_29683062`). It stops none of them alone.
- Because `script-src` keeps `'unsafe-inline'`, an injected **inline** script still executes. What
  this policy does constrain is **where** such a script may exfiltrate (`connect-src 'self'`) and
  whether an injected frame can be aimed at these origins (`frame-ancestors 'self'`).
- It becomes meaningfully stronger if a surface can move to nonce-based `script-src`. Airflow's
  `script-src` is env-overridable (`AIRFLOW__API__CSP_SCRIPT_SRC`) for exactly that; the other
  three would need a proxy-side nonce.

## Why this sat undeployed for six weeks (and what unblocked it)

The work was written and verified on 2026-10-01, then deliberately left
undeployed: while gating the deploy, the **live EDW on CT106 `dev` was destroyed**
— `init.sh` wipes `_conf/` when run non-interactively (fixed in `2d35772`).
Restarting an apiserver and adding sidecars to a stack whose warehouse had just
been emptied is the wrong moment, so the files landed in the repo and the deploy
waited for a restore decision.

On 2026-11-16 the estate was reset cleanly (both slots at a recorded main sha with
fresh secrets), which removed the reason to wait: there was no populated warehouse
to disturb, and the CSP change is a restart plus three sidecars. It was deployed to
test (107) as canary first, then to dev (106).

## Verification (live, 2026-11-16)

The acceptance criterion is the response header, so that is what is recorded —
`curl -D -` against the published port on each slot, not a config grep:

| surface | port | header on the LAN port | body through proxy vs direct |
|---|---|---|---|
| Superset | 8088 | `Content-Security-Policy` (Talisman, nonce) | n/a — not proxied |
| Airflow | 8080 | `Content-Security-Policy` (plugin) | `/login` 200, same length |
| HomePage | 80 | `Content-Security-Policy` (sidecar) | byte-identical |
| CloudBeaver | 8978 | `Content-Security-Policy` (sidecar) | byte-identical |
| dbt-docs | 8082 | `Content-Security-Policy` (sidecar) | byte-identical |

The per-surface checks that established the policy is safe to enforce at all are
below; both harnesses were re-run against the deployed sidecars.

**Airflow middleware** — through the REAL plugin path
(`AIRFLOW__CORE__PLUGINS_FOLDER` → `plugins_manager` → `AirflowPlugin` →
`fastapi_root_middlewares` → `init_plugins()`), enforced mode:

```
/health                  HTTP 404  csp YES  nosniff YES  X-Frame-Options SAMEORIGIN
/api/v2/monitor/health   HTTP 200  csp YES  nosniff YES  X-Frame-Options SAMEORIGIN
/login                   HTTP 200  csp YES  nosniff YES  X-Frame-Options SAMEORIGIN
/api/v2/dags             HTTP 401  csp YES  nosniff YES  X-Frame-Options SAMEORIGIN
```

`/login` body **493 bytes, unchanged** — header-only, so it cannot corrupt a response
(the same claim was made of the sidecar and was wrong for compressed responses;
see "The representation trap" below). The 401 on
`/api/v2/dags` is the load-bearing one: it proves the middleware intercepts an
**auth-rejecting** path, not just the happy ones.

**Sidecar proxy** — against each live upstream (see `e2e-testing/test-csp-proxy.py`,
which asserts both directions):

| surface | upstream | through proxy | body identical | subresource |
|---|---|---|---|---|
| HomePage | 200, 49562 B | 200, 49562 B | **yes** | webpack JS 200, 8035 B |
| CloudBeaver | 200, 6725 B | 200, 6725 B | **yes** | style CSS 200, 832891 B |
| dbt-docs | 200, 1818461 B | 200, 1818461 B | **yes** | manifest.json 200, 2992347 B |

### The representation trap: an unencoded request is not a proxy test

Every comparison above is made with a client that sends **no `Accept-Encoding`**
(`curl` and `http.client` both default to identity). The upstream then answers
uncompressed, so "body identical" holds even for a proxy that corrupts the
response for a real browser. That is exactly what happened, and it stayed
invisible for two months:

- `csp-proxy.py` listed `content-encoding` among its hop-by-hop response
  headers, so it forwarded a gzip body with the label stripped. RFC 9110 does
  not make `Content-Encoding` hop-by-hop, and a proxy that never decodes a body
  is in no position to drop the header describing it.
- HomePage is the only one of the three upstreams that compresses, which is why
  the blast radius was one surface: measured 2026-12-06, `GET /` with
  `Accept-Encoding: gzip` returned **13535 bytes of gzip with no
  `Content-Encoding`** on :80, while CloudBeaver (:8978) and dbt-docs (:8082)
  returned plain HTML and were unaffected.
- `curl` saw perfect 49562-byte HTML, `/api/services` returned perfect JSON, and
  `test-csp-proxy.py` passed — three green signals for a dashboard that rendered
  ~10 KB of mojibake in both slots.

So the harness now also fetches each public port with
`Accept-Encoding: gzip` and requires the response to be self-describing: a body
starting with the gzip magic must carry `Content-Encoding: gzip`, and it must
inflate to the same bytes the direct upstream serves. Add an encoded case to any
future comparison here — a header-only proxy's failure mode is precisely the
header/body pairing, which an identity request cannot exercise.

### What a browser actually said (and the two bugs it found)

Headers prove the policy is served. They do not prove the app still works, so
each surface was loaded in headless Chrome on both slots, with the console, CSP
violations and blocked requests captured over CDP — and, for every "error", the
same page loaded against the *unproxied* instance for comparison.

| surface | console after CSP | verdict |
|---|---|---|
| Superset | clean | — |
| Airflow | clean (only the pre-existing `401` probe and a `TypeError … 'tz'` that the unproxied instance shows too) | **fixed twice, see below** |
| HomePage | one `404` for `/favicon.ico` (no icon is shipped) | pre-existing, cosmetic |
| CloudBeaver | one benign `Manifest: one of 'url' or 'id' is required` warning | **fixed, see below** |
| dbt-docs | 3 × `404` — the identical three the unproxied instance returns (dbt renders `{{ getIcon(...) }}` unexpanded) | pre-existing |

Two real breakages came out of this, and **neither was visible from a header or
a config review**:

1. **Airflow's Web Worker.** `Creating a worker from 'blob:http://host:8080/<uuid>'
   violates … script-src 'self' 'unsafe-inline'`. With no `worker-src`, it falls
   back to `script-src`, which does not list `blob:`, so the worker is refused and
   whatever feature uses it dies silently. Fixed by adding
   `worker-src 'self' blob:` to both policies (Superset's Talisman policy already
   had it).
2. **CloudBeaver's WebSocket.** The HTTP path strips `Upgrade` (hop-by-hop), so
   Jetty saw a plain `GET /api/ws` and answered `404`:
   direct `8978` → `101 Switching Protocols`; through the proxy → handshake
   failed. The page still rendered, so it looked fine. Fixed by tunnelling the
   upgrade in `csp-proxy.py`; the same browser probe now reports `101` through the
   proxy on both slots.

One block is **intentional and left in place**: dbt-docs injects dbt's Snowplow
analytics script from `//d1fc8wv8zag5ca.cloudfront.net/2.9.0/sp.js`, and
`script-src 'self'` refuses it. That is the policy doing its job — a third-party
script was executing in the docs origin, and now it cannot. The docs UI does not
depend on it (telemetry only), and `e2e-testing/test-csp-proxy.py` prints it as
`BLOCKED BY POLICY (third-party, intended)` so nobody chases it as a bug.

### The Host-header trap (this will bite whoever deploys it)

The first version of the proxy rewrote `Host` to `upstream:port`. That **400s the entire HomePage
dashboard**: HomePage matches the *whole* Host header by exact string equality against
`HOMEPAGE_ALLOWED_HOSTS`, and the port is part of it. Measured on dev
(`HOMEPAGE_ALLOWED_HOSTS=192.168.3.6,localhost,dev`):

```
Host: 192.168.3.6      -> 200     Host: 192.168.3.6:80 -> 400
Host: localhost        -> 200     Host: 127.0.0.1:80   -> 400
```

Worse, this fails *silently*: HomePage's own healthcheck probes `localhost`, which is always
allowed, so the container stays healthy while every browser gets a 400. The proxy forwards
`Host` verbatim and records the original in `X-Forwarded-Host`. The sidecar's own healthcheck
sends `Host: localhost` for the same reason.

## Operating it

There is no copy step and no image to rebuild: the plugin and the proxy are bind-mounted
from the tree, so what runs is what is committed.

```bash
# After editing a policy, recreate only what consumes it.
docker compose -f airflow/compose.yaml     up -d --force-recreate airflow-apiserver
docker compose -f homepage/compose.yaml    up -d --force-recreate csp-homepage
docker compose -f cloudbeaver/compose.yaml up -d --force-recreate csp-cloudbeaver
docker compose -f dbt-docs/compose.yaml    up -d --force-recreate csp-dbt-docs

# The only claim that counts — read the header back:
for p in 8088 8080 80 8978 8082; do
  printf ':%s ' "$p"
  curl -sI "http://localhost:$p/" | grep -i '^content-security-policy:' || echo 'NO CSP'
done
```

Report-only first, if you want to watch what an app actually needs:

- **Airflow** — add `AIRFLOW__API__CSP_REPORT_ONLY: "true"` to the airflow services'
  environment and recreate; the header name becomes `-Report-Only`.
- **Sidecar** — append `--report-only` to the service's `command` and recreate.

If the estate ever gains a real reverse proxy, **delete `csp-proxy.py` rather than growing it** —
it exists only because no proxy is in front of this stack today.

## Re-run the checks

```bash
# Airflow: the harness stages the plugin in a scratch plugins folder, points
# AIRFLOW__CORE__PLUGINS_FOLDER at it, and lets Airflow's own plugin manager load
# it — so a plugin that is not a real AirflowPlugin fails the test.
docker exec airflow-apiserver mkdir -p /tmp/cspcheck
docker cp airflow/plugins/csp_middleware.py \
    airflow-apiserver:/tmp/cspcheck/csp_middleware.py
docker exec -i airflow-apiserver python - < e2e-testing/test-airflow-csp.py

# Sidecars: run ON THE SLOT. Compares the public port (must carry CSP) against
# the loopback upstream (must not), body byte-for-byte, plus a subresource.
python3 e2e-testing/test-csp-proxy.py
```

The Airflow harness asserts 9 things (plugin discovery through the real plugin folder, policy
contents, the header on 4 paths including the 401 `/api/v2/dags`, unchanged body, report-only
header name, env override). The proxy harness asserts, per surface, that the public port carries
the policy, that the loopback upstream does not, that the body is byte-identical, and that a real
subresource still loads. Both print `ALL CHECKS PASSED` and exit non-zero on failure.

**Both are automated gates now** (t_37ce8964, register DEF-05): `e2e-testing/full-cycle.sh`
phase **8d** calls them on every full cycle and every `--verify` on a slot, through
`control_run()` (exit code **and** the `ALL CHECKS PASSED` verdict line; a refusal fails the
phase). The airflow check runs via `airflow_csp_control()`, which copies
`airflow/plugins/csp_middleware.py` into `airflow-apiserver:/tmp/cspcheck/` and pipes
`e2e-testing/test-airflow-csp.py` into the container; the proxy check runs `python3` on the
slot itself. The manual commands above stay for running one while debugging. Measured on
test/107 2026-12-29: `test-csp-proxy.py` 0.37 s, `test-airflow-csp.py` 8.8 s, both
`ALL CHECKS PASSED`.

## Deliberately left without a CSP

None. All six web surfaces (Superset, Airflow, HomePage, CloudBeaver, dbt-docs, Marmot) serve a policy.
The audit's four named surfaces plus dbt-docs, which was added because it is the same class of
surface (self-hosted docs UI, no knob) and is linked from HomePage.
