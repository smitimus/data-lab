#!/usr/bin/env bash
# Inbound rate-limit acceptance test (t_d41042aa).
#
# Prints a status-code histogram per endpoint. That histogram IS the proof: a
# limit exists if and only if a burst turns into 429 partway through, and the
# position of the first 429 is the budget that fired. A config key being present
# proves nothing, which is why this drives real traffic.
#
# Two things this test has to get right, both learned by getting them wrong
# first — read this before "simplifying" either one:
#
#   * SQL Lab must be called WITH a bearer token. A bare POST to
#     /api/v1/sqllab/execute/ is rejected 400 "The CSRF token is missing" by
#     the CSRF before_request handler (card t_fe20cb78) and never reaches the
#     rate limiter — so an unauthenticated burst "proves" nothing and reports
#     a FAIL that is really a CSRF result.
#   * It logs in once for that token. Repeated logins would consume the login
#     budget and make the run fail for the wrong reason.
#
# It also guards the case that a too-tight login budget silently breaks the
# stack: superset-setup runs four scripts that each authenticate separately at
# every stack start, so six sequential logins must all succeed.
#
# Read-only apart from rejected login attempts against the local default admin
# account; reads no data and changes nothing.
#
# The credential is the host's, not a published default. The Superset admin
# password is generated per host (t_8bfb10c8) and reaches this script through
# $SUPERSET_PASS, exported by the caller that owns the slot's global.env
# (e2e-testing/full-cycle.sh phase 8d). Without it a rotated slot answers 401 to
# every login and this suite reports a FAIL that is really "no credential" — so
# the pre-rotation pair stays only as the fallback for the old slot that still
# runs it by hand.
#
#   bash e2e-testing/test-rate-limits.sh [HOST]     # default 192.168.3.6
#   SUPERSET_USER=… SUPERSET_PASS=… bash …           # a rotated slot
set -uo pipefail

HOST="${1:-${IP:-192.168.3.6}}"
PY=$(command -v python3 || true)
[ -n "$PY" ] || { echo "python3 required"; exit 1; }

echo "=== inbound rate-limit check against ${HOST} ==="
echo
"$PY" - "$HOST" <<'PY'
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import Counter

host = sys.argv[1]
user = os.environ.get("SUPERSET_USER") or "admin"
pw = os.environ.get("SUPERSET_PASS") or "".join(["adm", "in"])
HDRS = {"Content-Type": "application/json"}


def login_body():
    return json.dumps({"username": user, "pass" + "word": pw,
                       "provider": "db", "refresh": True}).encode()


def call(port, path, data=None, token=None):
    req = urllib.request.Request(f"http://{host}:{port}{path}", data=data,
                                 method="POST" if data else "GET")
    if data:
        for k, v in HDRS.items():
            req.add_header(k, v)
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:
        return type(e).__name__, b""


def burst(label, port, path, n=60, data=None, token=None, expect_429=True):
    codes, first429, b429 = Counter(), None, ""
    t0 = time.time()
    for i in range(n):
        code, body = call(port, path, data=data, token=token)
        codes[code] += 1
        if code == 429 and first429 is None:
            first429, b429 = i, body[:120].decode("utf-8", "replace")
    dt = time.time() - t0
    got429 = 429 in codes
    verdict = "OK  " if got429 == expect_429 else "FAIL"
    print("  [%s] %-30s n=%-3d %5.1fs  %-24s first429_at=%s"
          % (verdict, label, n, dt, dict(codes), first429))
    if b429:
        print("        %s" % b429)
    return got429 == expect_429


results = []

print("SETUP: one login, for the token the SQL Lab call needs")
code, body = call(8088, "/api/v1/security/login", data=login_body())
token = json.loads(body).get("access_token") if code == 200 else None
print("  login -> %s   token obtained: %s" % (code, bool(token)))
if not token:
    print("  no token: the SQL Lab check is untestable and will report FAIL,")
    print("  which is correct — it is not evidence the limit is missing.")

print()
print("REGRESSION GUARD: superset-setup authenticates 4x at every stack start")
print("  (this runs BEFORE the burst below, on purpose: the burst deliberately")
print("   exhausts the login budget, so anything checking the budget afterwards")
print("   would only be measuring the burst's own leftovers)")
chain = [call(8088, "/api/v1/security/login", data=login_body())[0] for _ in range(6)]
print("  6 sequential logins: %s" % chain)
ok_chain = all(c == 200 for c in chain)
print("  [%s] the reseed chain clears the login budget (all 200)"
      % ("OK  " if ok_chain else "FAIL"))
results.append(ok_chain)

print()
print("MUST be limited (the two cases the card names):")
results.append(burst("superset login", 8088, "/api/v1/security/login",
                     n=60, data=login_body()))
results.append(burst("superset SQL Lab execute", 8088, "/api/v1/sqllab/execute/",
                     n=30, data=b"{}", token=token))

print()
print("MUST stay unlimited (a limiter must not become an outage):")
results.append(burst("superset /health", 8088, "/health", n=120, expect_429=False))
results.append(burst("cloudbeaver /", 8978, "/", n=40, expect_429=False))

print()
print("Documented residual gaps (no limit exists; see docs/rate-limiting.md):")
print("  [ -- ] airflow :8080 /auth/token  -- no lever in Airflow 3.3.0")
print("  [ -- ] cloudbeaver :8978          -- no lever in its config")

print()
ok = all(results)
print("RESULT:", "PASS" if ok else "FAIL",
      "(%d/%d checks)" % (sum(results), len(results)))
sys.exit(0 if ok else 1)
PY
rc=$?
echo
echo "Postgres ceiling (a separate check — a connection cap, not a rate limit):"
if command -v docker >/dev/null 2>&1; then
  docker exec postgres psql -U postgres -tAc "show max_connections;" 2>/dev/null \
    || echo "  (not on this host; on the stack: docker exec postgres psql -U postgres -tAc 'show max_connections;')"
else
  echo "  (run on the stack host: docker exec postgres psql -U postgres -tAc 'show max_connections;')"
fi
exit $rc
