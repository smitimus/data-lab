# Content-Security-Policy — what each surface actually gets, and why

Audit finding H4 (`t_f4202b79`, re-run audit 2026-10-01). The finding as written said
**no CSP is configured anywhere** and offered two mutually exclusive layers (nginx-proxy-manager,
or per-app). Both options were wrong on this stack. This file records what is really true, so the
next audit does not re-derive it.

## Status

| | state |
|---|---|
| Superset `:8088` | **already has CSP** — upstream Flask-Talisman. No change made, deliberately. |
| Airflow `:8080` | no CSP. Fix written + verified: `airflow/plugins/csp_middleware.py`. **Not deployed** — see below. |
| HomePage `:80` | no CSP. No app-level knob exists. Fix: `csp-proxy.py` sidecar. **Not deployed.** |
| CloudBeaver `:8978` | no CSP. No app-level knob exists. Fix: `csp-proxy.py` sidecar. **Not deployed.** |
| dbt-docs `:8082` | no CSP. No app-level knob exists. Fix: `csp-proxy.py` sidecar. **Not deployed.** |

Verified on CT106 `dev` 2026-10-01 against the running stack, not by reading config.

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

## Why the deploy is gated

On 2026-10-01 at ~14:10, while gating this change, the **live EDW on CT106 `dev` was destroyed** —
`init.sh` wipes `_conf/` when run non-interactively (see `t_f4202b79`, fixed in `2d35772`).
Everything above is written and verified but **not applied to any slot**, because restarting an
apiserver and adding a sidecar to a stack whose warehouse is empty is not a safe time to do
either. Landing these files is therefore safe; deploying them is a separate, deliberate step.

## Verification (all on CT106 `dev`, before the wipe)

**Airflow middleware** — against the real `create_app()` inside the container, report-only:

```
/health                  HTTP 404  report-only CSP YES  nosniff YES  X-Frame-Options SAMEORIGIN
/api/v2/monitor/health   HTTP 200  report-only CSP YES  nosniff YES  X-Frame-Options SAMEORIGIN
/login                   HTTP 200  report-only CSP YES  nosniff YES  X-Frame-Options SAMEORIGIN
/api/v2/dags             HTTP 401  report-only CSP YES  nosniff YES  X-Frame-Options SAMEORIGIN
```

`/login` body **493 bytes, unchanged** — header-only, so it cannot corrupt a response. The 401 on
`/api/v2/dags` is the load-bearing one: it proves the middleware intercepts an
**auth-rejecting** path, not just the happy ones. Enforced mode emits
`Content-Security-Policy` and does **not** leak the `-Report-Only` variant.

**Sidecar proxy** — report-only, against each live upstream:

| surface | upstream | through proxy | body identical | subresource |
|---|---|---|---|---|
| HomePage | 200, 49562 B | 200, 49562 B | **yes** | webpack JS 200, 8035 B |
| CloudBeaver | 200, 6725 B | 200, 6725 B | **yes** | style CSS 200, 832891 B |
| dbt-docs | 200, 1818461 B | 200, 1818461 B | **yes** | manifest.json 200, 2992347 B |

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
allowed, so the container stays healthy while every browser gets a 400. The proxy now forwards
`Host` verbatim and records the original in `X-Forwarded-Host`.

## Operating it

```bash
# Airflow: drop the plugin in, restart, confirm over the wire.
cp airflow/plugins/csp_middleware.py "${CONF}/airflow/plugins/"
docker compose -f airflow/compose.yaml up -d --force-recreate airflow-apiserver
curl -sI http://${IP}:8080/login | grep -i content-security-policy

# Report-only first, if you want to watch what the apps actually need:
export AIRFLOW__API__CSP_REPORT_ONLY=true   # then recreate
```

Sidecar, per surface (run beside the service, not in front of the published port until you have
repointed it):

```bash
python3 csp-proxy.py --surface homepage    --listen-port 3990 --upstream-port 80
python3 csp-proxy.py --surface cloudbeaver --listen-port 3991 --upstream-port 8978
python3 csp-proxy.py --surface dbt-docs    --listen-port 3992 --upstream-port 8082
# add --report-only to watch before enforcing
```

If the estate ever gains a real reverse proxy, **delete `csp-proxy.py` rather than growing it** —
it exists only because no proxy is in front of this stack today.

## Re-run the checks

Both harnesses are written to be piped in over stdin (that is the only way they can reach
inside the container without a nested-quote mess, and the reason the surrounding commands look
indirect):

```bash
# Airflow policy — verified against the REAL create_app() inside the container.
# Needs the plugin staged where the harness imports it:
docker exec airflow-apiserver mkdir -p /tmp/cspcheck
docker cp airflow/plugins/csp_middleware.py \
    airflow-apiserver:/tmp/cspcheck/airflow_csp_plugin.py
docker exec -i airflow-apiserver python - < e2e-testing/test-airflow-csp.py

# Sidecar — runs on the HOST, because the upstreams it fronts are published on
# localhost there. Point it at a scratch copy of the proxy:
mkdir -p /tmp/cspcheck
cp csp-proxy.py /tmp/cspcheck/
cd /tmp/cspcheck && python3 - < <repo>/e2e-testing/test-csp-proxy.py
```

The Airflow harness asserts 7 things (policy contents, report-only header on 4 paths including
the 401 `/api/v2/dags`, unchanged body, enforced-mode header name, env override). The proxy
harness asserts byte-identical bodies against each live upstream plus a real subresource fetch.
Both print `ALL CHECKS PASSED` / the summary and exit non-zero on failure.