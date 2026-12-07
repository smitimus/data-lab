#!/usr/bin/env bash
# Offline test for start.sh's registry-sentinel guard (t_4188a74d).
#
# WHAT IT PINS
#   minio/compose.yaml renders its image refs as
#   `${MINIO_REGISTRY:-registry.invalid}/admin/{minio,mc}@sha256:…`. A slot whose
#   global.env still carries the committed sentinel used to fail phase 4 with
#       failed to resolve reference "registry.invalid/admin/minio@sha256:…"
#   which names neither MINIO_REGISTRY nor global.env — a configuration gap
#   reported as an image problem (measured on CT107 then CT106). start.sh must now
#   refuse that stack BEFORE the pull, name the variable and the file, and never
#   call `docker pull` or `docker compose up` for it. A real host must still start
#   exactly as before.
#
#   The functions are EXTRACTED from the shipped start.sh (same technique as
#   test-start-postgres-gate.sh), so this measures the file, not a re-typed copy.
#   Stub `docker`; nothing is pulled, started or stopped.
#
# Cases:
#   sentinel            registry.invalid ref -> exit 1, names MINIO_REGISTRY and
#                       global.env, pulls nothing, starts nothing
#   sentinel+continue   --continue-on-error policy -> WARNING naming the sentinel,
#                       returns 0 (so the remaining stacks still come up), still
#                       pulls and starts nothing for that stack
#   mixed-refs          one sentinel ref among a group -> refuses the whole stack
#                       before pulling ANY of its refs
#   real-host           registry host supplied -> pull + up exactly as before
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="${1:-$HERE/../start.sh}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() { # LABEL RC
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
contains() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 0 ;; *) check "$1" 1; echo "       want: $3" ;; esac
}
lacks() { # LABEL HAYSTACK NEEDLE
  case "$2" in *"$3"*) check "$1" 1; echo "       must not contain: $3" ;; *) check "$1" 0 ;; esac
}

echo "=== start.sh registry-sentinel guard"
echo "script: $SCRIPT"

# --- the shipped bytes ------------------------------------------------------
for fn in fail_stack sentinel_refs start_or_fail; do
  sed -n "/^$fn() {/,/^}/p" "$SCRIPT" > "$WORK/$fn.sh"
  grep -q "^$fn() {" "$WORK/$fn.sh" \
    && check "$fn() is present in $SCRIPT" 0 \
    || { check "$fn() is present in $SCRIPT" 1; echo; echo "SENTINEL TESTS: FAIL ($FAILS of $CHECKS)"; exit 1; }
done
cat "$WORK/fail_stack.sh" "$WORK/sentinel_refs.sh" "$WORK/start_or_fail.sh" > "$WORK/fns.sh"

# --- stub docker ------------------------------------------------------------
# `config --images` prints whatever the case wrote to $STUB_IMAGES; every other
# call is recorded so the test can assert on what was NOT done.
mkdir -p "$WORK/bin" "$WORK/tree/minio"
printf 'services:\n  minio:\n    image: stub\n' > "$WORK/tree/minio/compose.yaml"
cat > "$WORK/bin/docker" <<'EOS'
#!/usr/bin/env bash
echo "docker $*" >> "$STUB_LOG"
case "$*" in
  *"config --images"*) cat "$STUB_IMAGES" ;;
  *"compose"*"up -d"*) echo "  stub: containers started" ;;
  *"pull "*)           echo "  stub: pulled ${*##* }" ;;
esac
exit 0
EOS
chmod +x "$WORK/bin/docker"
export PATH="$WORK/bin:$PATH"
export STUB_LOG="$WORK/calls.log" STUB_IMAGES="$WORK/images.txt"

# run_case CONTINUE_ON_ERROR(true|false) — drives the shipped start_or_fail
run_case() {
  : > "$STUB_LOG"
  # FAILURES is start.sh's own counter (top-level, so not in the extracted bodies);
  # --continue-on-error increments it, and `set -u` would abort without it.
  ( CONTINUE_ON_ERROR="$1"; FAILURES=0; STACKS="$WORK/tree"; . "$WORK/fns.sh"; start_or_fail minio ) \
    > "$WORK/out" 2>&1
}

# --- case 1: the sentinel is refused, loudly, before any pull ---------------
echo
echo "-- sentinel"
printf '%s\n' \
  'registry.invalid/admin/minio@sha256:a1a8bd4ac40ad7881a245bab97323e18f971e4d4cba2c2007ec1bedd21cbaba2' \
  'registry.invalid/admin/mc@sha256:eb4ea9884b77704230e2423e9004d2fa738dc272876b9cc41a297d29443b8780' \
  > "$STUB_IMAGES"
# start_or_fail is EXPECTED to refuse (non-zero) for the sentinel cases; capture
# the status in an `if` — a bare call would abort the run under `set -e`.
if run_case false; then rc=0; else rc=$?; fi
OUT="$(cat "$WORK/out")"; CALLS="$(cat "$STUB_LOG")"
check "sentinel: exit 1" "$([ "$rc" = 1 ] && echo 0 || echo 1)"
contains "sentinel: names the reserved host" "$OUT" "registry.invalid"
contains "sentinel: names MINIO_REGISTRY"    "$OUT" "MINIO_REGISTRY"
contains "sentinel: names the file to edit"  "$OUT" "global.env"
contains "sentinel: names the sync step"     "$OUT" "global-env-sync.py"
contains "sentinel: says the images are not missing" "$OUT" "images are not missing"
lacks    "sentinel: does NOT call docker pull" "$CALLS" "docker pull"
lacks    "sentinel: does NOT call compose up"  "$CALLS" "up -d"

# --- case 2: --continue-on-error counts it and moves on ----------------------
echo
echo "-- sentinel + --continue-on-error"
run_case true; rc=$?
OUT="$(cat "$WORK/out")"; CALLS="$(cat "$STUB_LOG")"
check "continue: returns 0 so later stacks still come up" "$([ "$rc" = 0 ] && echo 0 || echo 1)"
contains "continue: WARNING names the stack and the cause" "$OUT" "WARNING: minio (registry sentinel) failed (exit 1)"
lacks    "continue: still nothing pulled" "$CALLS" "docker pull"
lacks    "continue: still nothing started" "$CALLS" "up -d"

# --- case 3: one sentinel ref poisons the whole stack ------------------------
echo
echo "-- mixed refs"
printf '%s\n' \
  'gitea.example.net/admin/mc@sha256:eb4ea9884b77' \
  'registry.invalid/admin/minio@sha256:a1a8bd4ac40a' \
  > "$STUB_IMAGES"
if run_case false; then rc=0; else rc=$?; fi
CALLS="$(cat "$STUB_LOG")"
check "mixed: exit 1" "$([ "$rc" = 1 ] && echo 0 || echo 1)"
lacks "mixed: does not pull the resolvable ref first" "$CALLS" "docker pull"

# --- case 4: a real host is pulled and started exactly as before ------------
echo
echo "-- real host"
printf '%s\n' \
  'gitea.example.net/admin/mc@sha256:eb4ea9884b77' \
  'gitea.example.net/admin/minio@sha256:a1a8bd4ac40a' \
  > "$STUB_IMAGES"
run_case false; rc=$?
OUT="$(cat "$WORK/out")"; CALLS="$(cat "$STUB_LOG")"
check "real: exit 0" "$([ "$rc" = 0 ] && echo 0 || echo 1)"
contains "real: pulls the mc ref"    "$CALLS" "pull gitea.example.net/admin/mc@sha256:eb4ea9884b77"
contains "real: pulls the minio ref" "$CALLS" "pull gitea.example.net/admin/minio@sha256:a1a8bd4ac40a"
contains "real: starts the stack"    "$CALLS" "up -d"
lacks    "real: no sentinel error"   "$OUT" "registry.invalid"

echo
if [ "$FAILS" -gt 0 ]; then
  echo "SENTINEL TESTS: FAIL ($FAILS of $CHECKS)"
  exit 1
fi
echo "SENTINEL TESTS: PASS ($CHECKS checks)"
