#!/usr/bin/env bash
# test-rustfs-battery.sh — the RustFS solidity gate (card t_ed910a6f)
#
# WHY THIS EXISTS
# ---------------
# MinIO's community edition is over: `minio/minio` was archived 2026-04-25, no
# security release since RELEASE.2025-09-07, and the two images the stack pins
# exist in no public registry (which is why `MINIO_REGISTRY` exists at all). The
# replacement chosen is RustFS (Apache-2.0, Docker Hub public). Nothing in the
# stack changes until this battery is a committed, re-runnable gate rather than a
# one-off session — so this script is the swap's admission test, not a demo.
#
# It measures the S3 behaviours the data-lab actually depends on, against the
# pinned image, on a disposable container: CRUD, credential rejection, 1,200-key
# pagination, a 64 MB multipart upload with a checksum, 20 concurrent writers,
# presigned GET, presigned POST policy enforcement, versioning, and SIGKILL +
# restart durability on the same data directory. Client is boto3, path-style,
# SigV4 — the stack's own client path.
#
# The numbers this gate first measured, the one S3 deviation that must be read
# before the swap (`..`, `//` and control characters are refused), and the
# decision record live in docs/rustfs.md.
#
# WHAT IT TOUCHES
# ---------------
# One container named `rustfs-battery-$$-<rand>` on a random loopback port, one
# throwaway data directory under $TMPDIR, and nothing else. No stack file, no
# named volume, no network beyond 127.0.0.1. The container and directory are
# removed on exit unless --keep is given. Credentials are generated per run and
# never printed: no credential literal lives in this tree.
#
# USAGE
# -----
#   bash e2e-testing/test-rustfs-battery.sh          # expect exit 0
#   bash e2e-testing/test-rustfs-battery.sh --keep   # leave the container/data dir
#   bash e2e-testing/test-rustfs-battery.sh --fault wrong-secret
#   bash e2e-testing/test-rustfs-battery.sh --fault bad-bucket
#
# The two --fault modes are the non-vacuity controls: they prove a green run is
# not a green light that cannot go red.
#   wrong-secret  the server boots with a secret the client does not sign with,
#                 so every authenticated check must FAIL -> non-zero exit
#   bad-bucket    the battery is ordered to create a bucket name RustFS must
#                 refuse, so bucket creation FAILS -> non-zero exit
#
# EXIT CODES
# ----------
#   0  every check passed, including SIGKILL + restart durability
#   1  a check failed (this is what --fault must produce)
#   2  environment refused the run: no docker daemon, the image cannot be
#      PULLED, boto3 is not importable, or the server never became ready. This
#      is a loud failure, never a skip: a gate that quietly does not run is the
#      false pass it exists to prevent.
#
# env knobs: RUSTFS_IMAGE (default: the digest pin below), DOCKER (docker),
#            BATTERY_PYTHON (python3), TMPDIR.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
LIB="$HERE/lib/rustfs_battery.py"

# Pinned by the multi-arch index digest, not by tag: 1.1.0 is a moving target
# once 1.1.1 publishes, and the whole point of this gate is that the bytes that
# passed are the bytes the stack will run. `docker manifest inspect
# rustfs/rustfs:1.1.0` / registry-digest.sh resolved to this index on 2026-12-28
# (the 1.1.0 re-pin, t_b575d11a — the battery passed 15/15 + SIGKILL/restart on
# these bytes the same day; 1.0.7 = 69bd3c4d… was the first pin, gate 2026-12-09).
RUSTFS_IMAGE="${RUSTFS_IMAGE:-rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620}"
DOCKER="${DOCKER:-docker}"
PY="${BATTERY_PYTHON:-python3}"

FAULT=""
KEEP=0
CTR=""
WORK=""
PORT=""

say() { printf '%s\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 2; }

usage() { sed -n '2,70p' "$0" | sed 's/^# \{0,1\}//'; exit 0; }

while [ $# -gt 0 ]; do
  case "$1" in
    --fault)   [ $# -ge 2 ] || die "--fault needs a mode"; FAULT="$2"; shift 2 ;;
    --fault=*) FAULT="${1#--fault=}"; shift ;;
    --keep)    KEEP=1; shift ;;
    --python)  [ $# -ge 2 ] || die "--python needs a path"; PY="$2"; shift 2 ;;
    -h|--help) usage ;;
    *)         die "unknown argument: $1 (try --help)" ;;
  esac
done
case "$FAULT" in
  ""|wrong-secret|bad-bucket) ;;
  *) die "--fault must be wrong-secret or bad-bucket (got '$FAULT')" ;;
esac

# ---- cleanup -----------------------------------------------------------------
# Only ever removes the container this run created by name, and the temp dir it
# created. Guarded on both variables: an empty CTR must not become `docker rm
# -f ""`, and an empty WORK must not become `rm -rf ""`.
cleanup() {
  local status=$?
  if [ -n "$CTR" ]; then
    if [ "$KEEP" = 1 ]; then
      say "KEEP: container $CTR left running (data dir ${WORK:-?}/data)"
    else
      "$DOCKER" rm -f "$CTR" >/dev/null 2>&1 || true
    fi
  fi
  if [ -n "$WORK" ] && [ -d "$WORK" ] && [ "$KEEP" != 1 ]; then
    rm -rf "$WORK" 2>/dev/null || true
  fi
  return "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- prerequisites, loudly ---------------------------------------------------
command -v "$DOCKER" >/dev/null 2>&1 || die "$DOCKER is not on PATH — this gate needs a docker CLI"
command -v curl >/dev/null 2>&1 || die "curl is not on PATH"
command -v "$PY" >/dev/null 2>&1 || die "$PY is not on PATH"

"$DOCKER" info --format '{{.ServerVersion}}' >/dev/null 2>&1 \
  || die "no docker daemon answers '$DOCKER info' (permission on /var/run/docker.sock, or no daemon)"

say "=== RustFS battery: $RUSTFS_IMAGE"
say "docker: $($DOCKER info --format '{{.ServerVersion}}' 2>/dev/null)   python: $($PY -V 2>&1)"
[ -n "$FAULT" ] && say "FAULT INJECTED: $FAULT (expecting a NON-ZERO exit)"

"$PY" "$LIB" probe >/dev/null 2>&1 \
  || { "$PY" "$LIB" probe || true; die "boto3/botocore are not importable by $PY — install them or pass --python"; }
say "client: $("$PY" "$LIB" probe)"

# A pull that fails is a FAILED GATE, not a skip: the pin could not be obtained,
# so nothing about the image was certified.
say "pull: $RUSTFS_IMAGE"
if ! "$DOCKER" pull "$RUSTFS_IMAGE" >/tmp/rustfs-pull.$$ 2>&1; then
  sed 's/^/  /' /tmp/rustfs-pull.$$ | tail -15 >&2
  rm -f /tmp/rustfs-pull.$$
  die "cannot pull $RUSTFS_IMAGE — the gate did not run (this is a FAILURE, never a skip)"
fi
rm -f /tmp/rustfs-pull.$$

# ---- disposable server -------------------------------------------------------
WORK="$(mktemp -d "${TMPDIR:-/tmp}/rustfs-battery.XXXXXX")" || die "cannot create a temp dir"
DATA="$WORK/data"
mkdir -p "$DATA" || die "cannot create $DATA"

# The image runs as uid/gid 10001 (`rustfs`). A rootful docker bind mount leaves
# the directory root-owned, so the server cannot write its .rustfs.sys tree —
# chown it through the same image rather than leaning on a world-writable dir
# (a 777 data dir is what init.sh's uid rule exists to avoid). If the helper
# cannot run, fall back to 0777 inside this throwaway tree and say so.
if ! "$DOCKER" run --rm --user 0:0 --entrypoint /bin/chown \
      -v "$DATA:/data" "$RUSTFS_IMAGE" -R 10001:10001 /data >/dev/null 2>&1; then
  chmod 0777 "$DATA" || die "cannot make $DATA writable"
  say "note: chown helper failed; $DATA is 0777 inside a private temp dir"
fi

# Fresh credentials per run, generated from /dev/urandom. Nothing secret is
# committed and nothing secret is printed.
AK="ak$(od -An -tx1 -N12 /dev/urandom | tr -d ' \n')"
SK="sk$(od -An -tx1 -N24 /dev/urandom | tr -d ' \n')"
SERVER_SK="$SK"
# wrong-secret: the server gets a DIFFERENT secret than the client signs with.
[ "$FAULT" = wrong-secret ] && SERVER_SK="sk-server-side-only-$(od -An -tx1 -N12 /dev/urandom | tr -d ' \n')"

CTR="rustfs-battery-$$-$RANDOM"
# Pick the host port ONCE and publish it explicitly. `-p 127.0.0.1::9000` draws a
# fresh random port on every `docker start`, so the id we polled before the
# SIGKILL would be stale after the restart (measured: 32775 -> 32776) and the
# durability phase would fail on the harness, not on the data dir.
PORT="$("$PY" "$LIB" free-port)"
case "$PORT" in
  ''|*[!0-9]*) die "could not allocate a loopback port (free-port returned '$PORT')" ;;
esac
BOOT0=$(date +%s%N)
"$DOCKER" run -d --name "$CTR" \
  --label data-lab.e2e=rustfs-battery \
  -p "127.0.0.1:$PORT:9000" \
  -e RUSTFS_ACCESS_KEY="$AK" \
  -e RUSTFS_SECRET_KEY="$SERVER_SK" \
  -v "$DATA:/data" \
  "$RUSTFS_IMAGE" >/dev/null || die "could not start the $RUSTFS_IMAGE container"
END="$(date +%s%N)"
PUBLISHED="$("$DOCKER" port "$CTR" 9000/tcp 2>/dev/null | head -1 | sed 's/.*://')"
[ "$PUBLISHED" = "$PORT" ] || die "docker published '$PUBLISHED', expected $PORT"

wait_ready() { # wait_ready <budget-seconds> -> sets READY_MS
  local budget="$1" code
  local t0; t0=$(date +%s%N)
  local remaining=$((budget * 10))
  while [ "$remaining" -gt 0 ]; do
    remaining=$((remaining - 1))
    # Any S3 server answers anonymous list with 403; 200 means something else is
    # already on that port. Both mean "listening"; 000 means nothing is.
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$PORT/" 2>/dev/null)"
    if [ "$code" = 403 ] || [ "$code" = 200 ]; then
      READY_MS=$(( ($(date +%s%N) - t0) / 1000000 ))
      return 0
    fi
    sleep 0.1
  done
  return 1
}

wait_ready 30 || { "$DOCKER" logs --tail 30 "$CTR" 2>&1 | sed 's/^/  /' >&2; die "RustFS did not answer on 127.0.0.1:$PORT within 30s"; }
BOOT_MS=$(( (END - BOOT0) / 1000000 ))
say "ready: http 127.0.0.1:$PORT after ${READY_MS} ms (container start ${BOOT_MS} ms)"

export S3_ENDPOINT_URL="http://127.0.0.1:$PORT"
export S3_AK="$AK" S3_SK="$SK"
export SNAP="$WORK/snapshot.json"
export OUT="$HERE/logs/rustfs-battery-last.json"
export BATTERY_FAULT="$FAULT"
mkdir -p "$HERE/logs"

say ""
"$PY" "$LIB" battery
RC=$?
if [ "$RC" -ne 0 ]; then
  say ""
  say "BATTERY FAILED (rc=$RC) — last container log lines:"
  "$DOCKER" logs --tail 20 "$CTR" 2>&1 | sed 's/^/  /'
  say "RESULT: FAIL — see the FAIL lines above (results: $OUT)"
  exit 1
fi

say "RSS after battery: $("$DOCKER" stats --no-stream --format '{{.MemUsage}}' "$CTR" 2>/dev/null)"

# ---- SIGKILL + restart on the SAME data directory ----------------------------
say ""
say "durability: SIGKILL (not stop) then restart on the same data dir"
"$DOCKER" kill -s KILL "$CTR" >/dev/null || die "could not SIGKILL $CTR"
EXIT_CODE="$("$DOCKER" inspect --format '{{.State.ExitCode}}' "$CTR" 2>/dev/null)"
[ "$EXIT_CODE" = 137 ] || die "expected exit 137 after SIGKILL, got '${EXIT_CODE:-<empty>}'"
say "killed: exit $EXIT_CODE (SIGKILL confirmed)"

K0=$(date +%s%N)
"$DOCKER" start "$CTR" >/dev/null || die "could not restart $CTR"
PUBLISHED="$("$DOCKER" port "$CTR" 9000/tcp 2>/dev/null | head -1 | sed 's/.*://')"
[ "$PUBLISHED" = "$PORT" ] || die "host port moved across the restart ($PORT -> ${PUBLISHED:-none})"
wait_ready 30 || { "$DOCKER" logs --tail 30 "$CTR" 2>&1 | sed 's/^/  /' >&2; die "RustFS did not come back on 127.0.0.1:$PORT after the SIGKILL"; }
say "restart ready in ${READY_MS} ms (wall $(( ($(date +%s%N) - K0) / 1000000 )) ms)"

"$PY" "$LIB" verify-restart
RC=$?
if [ "$RC" -ne 0 ]; then
  say ""
  say "RESULT: FAIL — the inventory did not survive SIGKILL + restart"
  exit 1
fi

say ""
if [ -n "$FAULT" ]; then
  say "RESULT: FAIL — --fault $FAULT produced a GREEN run; the control did not fire"
  exit 1
fi
say "RESULT: PASS — 15/15 protocol checks + SIGKILL/restart durability on $RUSTFS_IMAGE"
say "results: $OUT"
exit 0
