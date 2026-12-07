#!/usr/bin/env bash
# Prove the COMMITTED superset/superset_config.py enforces CSRF (t_fe20cb78).
#
# Reads the config out of the repo, renders a runnable copy, and runs the real
# apache/superset image against a THROWAWAY postgres. Nothing on the slot is
# touched: no live metadata DB, no live container, no bind to ${CONF}/superset
# except a read-only mount of pip-extra (psycopg2 lives there, not in the image).
#
#   bash e2e-testing/test-superset-csrf.sh              # prove enforcement
#   bash e2e-testing/test-superset-csrf.sh --negative   # prove the test can fail
#
# The --negative control flips WTF_CSRF_ENABLED to False and REQUIRES the proof
# to fail. Without it a test that passes on any input would look like a pass.
set -uo pipefail

H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$H/.." && pwd)"
CFG="${CFG:-$REPO/superset/superset_config.py}"
IMG="${SUPERSET_IMAGE:-apache/superset:4.1.2}"
PIP_EXTRA="${PIP_EXTRA:-}"
# psycopg2 lives in the slot's rendered `_conf/superset/pip-extra`, not in the
# image, and the two hosts that run this suite lay `_conf/` out differently: a
# slot checkout is /opt/data-lab with /opt/data-lab/_conf, while the brain host's
# checkout sits beside /opt (so `_conf` is the repo's PARENT). Prefer the
# in-repo layout, fall back to the parent one, and let PIP_EXTRA override both —
# the caller in full-cycle.sh phase 8d passes the slot's path explicitly.
if [ -z "$PIP_EXTRA" ]; then
  if [ -d "$REPO/_conf/superset/pip-extra" ]; then
    PIP_EXTRA="$REPO/_conf/superset/pip-extra"
  else
    PIP_EXTRA="$(cd "$REPO/.." 2>/dev/null && pwd)/_conf/superset/pip-extra"
  fi
fi

NEGATIVE=0
[ "${1:-}" = "--negative" ] && NEGATIVE=1

NET="csrfproof-net-$$"
DB="csrfproof-db-$$"
STAGE="$(mktemp -d /tmp/cfgtest-XXXXXX)"
# mktemp -d creates 0700, but the superset image runs as uid 1000 and has to READ
# the rendered config through the bind mount. Without this the proof dies with
# PermissionError before any CSRF code runs.
chmod 755 "$STAGE"
EFF="$STAGE/superset_config_effective.py"

cleanup() {
  echo
  echo "=== cleanup: removing the throwaway db + network + stage ==="
  docker rm -f "$DB" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$STAGE"
  echo "  done (live postgres + live superset were never touched)"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

echo "=== 1. the committed config under test ==="
[ -f "$CFG" ] || fail "config not found: $CFG"
echo "  file : $CFG"
echo "  sha256: $(sha256sum "$CFG" | cut -d' ' -f1)"
grep -n '^WTF_CSRF_ENABLED\|^SESSION_COOKIE' "$CFG" | sed 's/^/  /'
cp "$CFG" "$STAGE/superset_config.py"
chmod 644 "$STAGE/superset_config.py"

echo
echo "=== 2. preconditions ==="
[ -d "$PIP_EXTRA" ] || fail "pip-extra not found at $PIP_EXTRA (psycopg2 lives there)"
echo "  pip-extra : $PIP_EXTRA"
echo "  image     : $IMG"
docker image inspect "$IMG" >/dev/null 2>&1 || fail "image not present: $IMG"
command -v docker >/dev/null || fail "docker not available"

echo
echo "=== 3. render a runnable copy (strips TLS params only) ==="
PROOF_SRC="$STAGE/superset_config.py" PROOF_DST="$EFF" \
  python3 "$H/lib/prove_superset_csrf_config.py" || fail "could not render the config"
chmod 644 "$EFF"

if [ "$NEGATIVE" -eq 1 ]; then
  echo
  echo "=== 3b. NEGATIVE CONTROL: forcing WTF_CSRF_ENABLED = False ==="
  sed -i.bak 's/^WTF_CSRF_ENABLED = True/WTF_CSRF_ENABLED = False/' "$EFF"
  grep -n '^WTF_CSRF_ENABLED' "$EFF" | sed 's/^/  /'
  echo "  the proof MUST now fail; an unexpected pass means the test is vacuous"
fi

echo
echo "=== 4. throwaway postgres ==="
docker network create "$NET" >/dev/null 2>&1 || fail "could not create the scratch network"
docker run -d --name "$DB" --network "$NET" --network-alias postgres \
  -e POSTGRES_PASSWORD=proof-only postgres:18 >/dev/null 2>&1 \
  || fail "could not start the throwaway postgres"
echo "  postgres: $DB (throwaway, removed on exit)"

ready=0
for _ in $(seq 1 45); do
  if docker exec "$DB" pg_isready -U postgres >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ "$ready" -eq 1 ] || fail "throwaway postgres never became ready"
docker exec "$DB" createdb -U postgres superset 2>/dev/null || true
echo "  ready; scratch 'superset' db created"

# The stage is mounted at a FIXED path inside the container, so SUPERSET_CONFIG_PATH
# must be the container-side path -- not $EFF, which is a host path.
CFG_IN_CONTAINER=/tmp/cfgtest/superset_config_effective.py

echo
echo "=== 5. the proof ==="
# PYTHONPATH is what the real superset container sets so pip-extra resolves; the
# image alone does not, and without it create_app() dies on `import psycopg2`.
docker run --rm \
  --network "$NET" \
  -e SUPERSET_CONFIG_PATH="$CFG_IN_CONTAINER" \
  -e SUPERSET_SECRET_KEY=proof-only-not-a-real-secret \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=proof-only \
  -e "FLASK_APP=superset.app:create_app()" \
  -e PYTHONPATH=/app/superset_home/pip-extra \
  -e SUPERSET_LOAD_EXAMPLES=no \
  -v "$STAGE":/tmp/cfgtest:ro \
  -v "$H/lib/prove_superset_csrf.py":/tmp/prove.py:ro \
  -v "$PIP_EXTRA":/app/superset_home/pip-extra:ro \
  "$IMG" \
  python3 /tmp/prove.py
rc=$?

echo
echo "=== 6. verdict ==="
if [ "$NEGATIVE" -eq 1 ]; then
  if [ "$rc" -eq 0 ]; then
    echo "  UNEXPECTED PASS -- the test is vacuous and proves nothing"
    exit 9
  fi
  echo "  proof failed as required (rc=$rc): the test IS sensitive to"
  echo "  WTF_CSRF_ENABLED, so a pass in the positive direction is meaningful."
  exit 0
fi

if [ "$rc" -ne 0 ]; then
  echo "  FAIL: the proof exited $rc"
  exit "$rc"
fi
echo "  PASS: the committed config enforces CSRF on cookie sessions and"
echo "  exempts the Bearer-JWT automation path."
