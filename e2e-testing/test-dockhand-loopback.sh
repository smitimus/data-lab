#!/usr/bin/env bash
# test-dockhand-loopback.sh — dockhand must not be reachable off the slot.
#
# WHY THIS EXISTS (card t_ce4519d2, 2026-12-14)
# ---------------------------------------------
# dockhand holds a rw /var/run/docker.sock (see docs/accepted-docker-sockets.md)
# and answers its admin API with no credential. That was "fixed" on 2026-10-01
# (t_0452633c: /api/stacks -> 401, one admin user, auth_enabled=1) and the fix did
# not survive: dockhand's auth is NOT an environment variable, it is
# `auth_settings.auth_enabled` + a `users` row inside ${CONF}/dockhand, which any
# deploy re-creates. Measured on test/107: the slot redeployed on 2026-12-13
# 22:53 (container StartedAt 22:53:33Z), the app re-initialised the DB auth-off
# at 22:53:35 (`auth_settings.created_at == updated_at == 22:53:35`, users 0),
# and when re-probed at 2026-12-14 02:20-02:40Z the LAN listener was answering
# 200 with no credential (stacks 41,654 B, containers 55,871 B, users []).
#
# So the durable property is not "auth is on" (it cannot be made durable by an
# edit to this repo) — it is "the port is not published on the LAN". That lives
# in dockhand/compose.yaml, a file deploy.sh resets to origin/main, and no _conf
# wipe can undo it. This test pins that property in two places:
#
#   tree mode (default, offline)   resolve dockhand/compose.yaml through
#                                  `docker compose config` and assert the
#                                  publish is 127.0.0.1-only. Needs the docker
#                                  CLI, NOT a daemon (same posture as
#                                  test-accepted-sockets.sh). This is the PR
#                                  gate: a widened publish fails here.
#   --live [lan-ip]                run ON a slot: assert the host listens on
#                                  127.0.0.1:3000 only, that the LAN address
#                                  refuses the connection, and that the API
#                                  still answers over loopback (so "closed" is
#                                  not confused with "broken").
#
# A tree-only guard cannot catch a slot that was deployed from an older commit —
# that is why --live exists and why the card's evidence is a re-measurement on
# the slot after the change. Run it there after any dockhand/deploy change.
#
# A RED CONTROL re-widens a throwaway copy to `3000:3000` and asserts this test's
# own assertion FAILS on it, so a green run cannot be a vacuous pass.
#
# usage:
#   bash e2e-testing/test-dockhand-loopback.sh                 # tree, from anywhere
#   bash e2e-testing/test-dockhand-loopback.sh --live          # on a slot
#   bash e2e-testing/test-dockhand-loopback.sh --live 192.168.3.7
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
MODE=tree
LAN_IP=""
for a in "$@"; do
  case "$a" in
    --live) MODE=live ;;
    -h|--help) sed -n '2,40p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) LAN_IP="$a" ;;
  esac
done

PASS=0; FAIL=0
ok()  { echo "  ok   $*"; PASS=$((PASS + 1)); }
bad() { echo "  BAD  $*"; FAIL=$((FAIL + 1)); }

# Placeholder interpolation for the tree resolver. None of these are secrets and
# none are used in the assertions; dockhand/compose.yaml guards no variable with
# `:?`, so an unset one interpolates to "" — filling them keeps the resolver
# output quiet and independent of whoever's shell this runs in.
export CONF="${CONF:-/tmp/dockhand-loopback-test/conf}"
export STACKS="${STACKS:-/tmp/dockhand-loopback-test/stacks}"
export TZ="${TZ:-UTC}"
export ENCRYPTION_KEY="${ENCRYPTION_KEY:-cGxhY2Vob2xkZXIta2V5LTMyLWJ5dGVzLWxvbmc=}"
export HOST_DATA_DIR="${HOST_DATA_DIR:-/tmp/dockhand-loopback-test/conf/dockhand}"
export IP="${IP:-10.255.255.1}"
export HOMEPAGE_GROUP="${HOMEPAGE_GROUP:-Data}"

# assert_loopback <compose file> -> 0 when the resolved publish is loopback-only.
# Resolves the file (never greps it: anchors/merge keys are the recorded reason
# test-accepted-sockets.sh uses the resolver — see its header).
assert_loopback() {
  local file="$1" resolved="$2" block
  docker compose -p dockhand-loopback-test -f "$file" config > "$resolved" 2>"$resolved.err" || {
    echo "    (resolver rc $?)"; return 1
  }
  # The service block, from `  dockhand:` to the file-level `networks:`/`volumes:`
  # tail. Single service, so the first `^[a-z]` boundary is the right one.
  block="$(awk '/^  dockhand:/{inb=1} inb && /^[a-z]/ && !/^  dockhand:/{exit} inb{print}' "$resolved")"
  [ -n "$block" ] || { echo "    (no dockhand service in the resolved file)"; return 1; }
  grep -qE '^[[:space:]]+ports:' <<< "$block" || { echo "    (no ports: in the resolved service)"; return 1; }
  grep -qE '^[[:space:]]+host_ip:[[:space:]]*127\.0\.0\.1[[:space:]]*$' <<< "$block" \
    || { echo "    (host_ip is not 127.0.0.1)"; return 1; }
  if grep -qE '^[[:space:]]+host_ip:[[:space:]]*(0\.0\.0\.0|\[::\])[[:space:]]*$' <<< "$block"; then
    echo "    (a host_ip is 0.0.0.0/[::])"; return 1
  fi
  grep -qE '^[[:space:]]+published:[[:space:]]*"?3000"?[[:space:]]*$' <<< "$block" \
    || { echo "    (published is not 3000)"; return 1; }
  grep -qE '^[[:space:]]+target:[[:space:]]*3000[[:space:]]*$' <<< "$block" \
    || { echo "    (target is not 3000)"; return 1; }
  return 0
}

if [ "$MODE" = live ]; then
  echo "=== dockhand loopback (LIVE, card t_ce4519d2)"
  command -v docker >/dev/null 2>&1 || { echo "  BAD  docker CLI not found — cannot answer"; exit 2; }
  if ! docker inspect dockhand >/dev/null 2>&1; then
    echo "  SKIP no dockhand container on this host — 0 assertions ran, nothing to bind"
    exit 0
  fi
  IP="${LAN_IP:-}"
  if [ -z "$IP" ]; then
    IP="$(hostname -I 2>/dev/null | awk '{print $1}')"
  fi
  [ -n "$IP" ] || { echo "  BAD  could not determine this host's LAN address — pass one as an argument"; exit 2; }
  echo "  host: $(hostname) lan-ip: $IP"

  PORTS="$(docker port dockhand 2>&1)"
  echo "  docker port dockhand:"; sed 's/^/    /' <<< "$PORTS"
  if grep -qE '^(0\.0\.0\.0|\[::\]):3000' <<< "$PORTS"; then
    bad "docker port shows a LAN/any-address publish (0.0.0.0 or [::]:3000)"
  else
    ok "docker port publishes no any-address mapping"
  fi
  if grep -qE -- '-> 127\.0\.0\.1:3000$' <<< "$PORTS"; then
    ok "docker port publishes 127.0.0.1:3000"
  else
    bad "docker port has no 127.0.0.1:3000 mapping"
  fi

  LISTEN="$(ss -ltnH 'sport = :3000' 2>/dev/null || true)"
  echo "  ss -ltn 'sport = :3000':"; [ -n "$LISTEN" ] && sed 's/^/    /' <<< "$LISTEN" || echo "    (nothing listening)"
  if grep -qE '(^|[[:space:]])(0\.0\.0\.0|\*|\[::\]):3000' <<< "$LISTEN"; then
    bad "a listener on :3000 is bound to an any-address (0.0.0.0/[::]/*)"
  else
    ok "no any-address listener on :3000"
  fi
  if grep -qE '(^|[[:space:]])127\.0\.0\.1:3000' <<< "$LISTEN"; then
    ok "loopback listener present on 127.0.0.1:3000"
  else
    bad "no 127.0.0.1:3000 listener (the fix must not be an outage)"
  fi

  # The API over loopback: an HTTP status (200 = auth off, 401 = auth on) proves
  # the service answers; 000 proves it is gone. Either real status is acceptable.
  LOOP_RC="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://127.0.0.1:3000/api/stacks?env=1" 2>/dev/null)"
  LAN_RC="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://$IP:3000/api/stacks?env=1" 2>/dev/null)"
  LOOP_RC="${LOOP_RC:-000}"; LAN_RC="${LAN_RC:-000}"
  if [ "$LOOP_RC" = 200 ] || [ "$LOOP_RC" = 401 ]; then
    ok "loopback /api/stacks answers over HTTP (status $LOOP_RC)"
  else
    bad "loopback /api/stacks does not answer (status $LOOP_RC)"
  fi
  if [ "$LAN_RC" = 200 ] || [ "$LAN_RC" = 401 ] || [ "$LAN_RC" = 403 ]; then
    bad "the LAN address answered /api/stacks (status $LAN_RC) — the port is still published"
  else
    ok "the LAN address does not serve /api/stacks (status $LAN_RC)"
  fi
  echo
  echo "DOCKHAND LOOPBACK (live): PASS=$PASS FAIL=$FAIL"
  [ "$FAIL" = 0 ] || exit 1
  exit 0
fi

# ------------------------------------------------------------------ tree mode
echo "=== dockhand loopback (tree, card t_ce4519d2)"
echo "  root: $ROOT"

# Skill pitfall #7: prove the resolver before trusting a negative from it.
if ! command -v docker >/dev/null 2>&1; then
  echo "  BAD  docker CLI not found — cannot resolve compose files (refusing to report PASS)"; exit 2
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "  BAD  'docker compose' unavailable — cannot resolve the compose file"; exit 2
fi
ok "resolver available: $(docker compose version 2>/dev/null | head -1)"

COMPOSE="$ROOT/dockhand/compose.yaml"
[ -f "$COMPOSE" ] || { echo "  BAD  missing $COMPOSE"; exit 2; }
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

if assert_loopback "$COMPOSE" "$WORK/resolved.yaml"; then
  ok "dockhand/compose.yaml resolves to a loopback-only publish (127.0.0.1:3000)"
else
  bad "dockhand/compose.yaml does not resolve to a loopback-only publish"
fi

# The tile must not advertise a LAN URL it can no longer serve, and must not name
# a credential this stack does not have. Read from the RESOLVED config so a label
# added under an anchor/merge key cannot hide here.
if grep -qE '^[[:space:]]*homepage\.href:' "$WORK/resolved.yaml"; then
  bad "a homepage.href label is still set ($(grep -m1 -E '^[[:space:]]*homepage\.href:' "$WORK/resolved.yaml" | tr -d ' ')) — a LAN tile link that no longer resolves"
else
  ok "no homepage.href label (no dead LAN tile link)"
fi
if grep -qiE 'homepage\.description:.*admin/admin' "$WORK/resolved.yaml"; then
  bad "the homepage description still advertises admin/admin"
else
  ok "the homepage description does not advertise admin/admin"
fi

# The in-tree client (setup.sh runs ON the slot and drives adopt.py) must stay on
# loopback, or first-time adopt waits 90 s and fails after the bind change.
if grep -qE '^DOCKHAND_URL="http://127\.0\.0\.1:3000"' "$ROOT/setup.sh"; then
  ok "setup.sh drives dockhand over loopback (DOCKHAND_URL)"
else
  bad "setup.sh does not set DOCKHAND_URL to http://127.0.0.1:3000"
fi

# No OTHER stack may grab host port 3000 on all interfaces. This one is a text
# scan on purpose: it is a tripwire for a second publisher appearing, and every
# stack it would catch is written in the short form.
WIDE="$(grep -rnE '^[[:space:]]*-[[:space:]]*"?(0\.0\.0\.0:)?3000:3000"?[[:space:]]*$' \
          --include=compose.yaml "$ROOT" 2>/dev/null \
        | grep -v '/e2e-testing/logs/' | grep -v '/e2e-testing/_backups/' || true)"
if [ -n "$WIDE" ]; then
  bad "a compose file publishes host port 3000 on all interfaces:"; sed 's/^/       /' <<< "$WIDE"
else
  ok "no compose file in the tree publishes :3000 on all interfaces"
fi

# --- red control: the same assertion must FAIL on a widened copy -------------
WIDE_DIR="$WORK/wide"; mkdir -p "$WIDE_DIR"
sed 's|^      - 127\.0\.0\.1:3000:3000$|      - 3000:3000|' "$COMPOSE" > "$WIDE_DIR/compose.yaml"
if grep -qE '^      - 3000:3000$' "$WIDE_DIR/compose.yaml"; then
  if assert_loopback "$WIDE_DIR/compose.yaml" "$WORK/wide-resolved.yaml" >/dev/null 2>&1; then
    bad "red control: a 3000:3000 publish PASSED the loopback assertion (the guard cannot fail)"
  else
    ok "red control: a 3000:3000 publish fails the loopback assertion"
  fi
else
  bad "red control could not build a widened copy (the port line changed shape)"
fi

echo
echo "DOCKHAND LOOPBACK (tree): PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ] || exit 1
exit 0
