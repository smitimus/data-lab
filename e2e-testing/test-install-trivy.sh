#!/usr/bin/env bash
# test-install-trivy.sh — offline guard for install-trivy.sh (t_1a36c4c1).
#
# The installer's whole value is that it REFUSES rather than installs bytes it
# did not verify, and that it leaves a pinned binary alone. So the cases here
# drive the real script against stub curl / uname and assert on the exit code,
# the message and the install directory:
#
#   * a binary already answering the pinned version exits 0 with NO download;
#   * a binary answering ANY OTHER version is not "already installed" — it tries
#     to reinstall (and a bad download leaves it untouched);
#   * a download that fails the pinned sha256 exits non-zero and installs nothing;
#   * a local TRIVY_TARBALL is still checksum-checked;
#   * an architecture with no pinned tarball refuses before downloading.
#
# No network, no docker, no ssh. TRIVY_TEST_LIVE=1 additionally runs the REAL
# download into a temp dir (needs GitHub) — the offline suite stays network-free.
set -uo pipefail
H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$H/install-trivy.sh"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/install-trivy.XXXXXX")" || exit 1
trap 'rm -rf "$WORK"' EXIT

PASS=0; FAIL=0
ok()  { PASS=$((PASS + 1)); echo "  ok   $*"; }
bad() { FAIL=$((FAIL + 1)); echo "  BAD  $*"; }
chk() { if [ "$2" = "$3" ]; then ok "$1: $2"; else bad "$1: got '$2' want '$3'"; fi; }
chk_has()   { if grep -qF -- "$2" <<<"$1"; then ok "says '$2'"; else bad "missing '$2' in: $1"; fi; }
chk_lacks() { if grep -qF -- "$2" <<<"$1"; then bad "should not say '$2': $1"; else ok "no '$2'"; fi; }

BIN="$WORK/bin"; mkdir -p "$BIN"
# curl stub: honours -o, logs the URL, fails on STUB_CURL_FAIL.
cat > "$BIN/curl" <<'CURL'
#!/usr/bin/env bash
out=""; url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
[ -n "${STUB_CURL_LOG:-}" ] && printf '%s\n' "$url" >> "$STUB_CURL_LOG"
[ "${STUB_CURL_FAIL:-0}" = 1 ] && { echo "curl: (22) stub failure" >&2; exit 22; }
[ -n "$out" ] && printf 'not-a-real-trivy-tarball\n' > "$out"
exit 0
CURL
# uname stub: only overrides -m when STUB_ARCH is set.
cat > "$BIN/uname" <<'UNAME'
#!/usr/bin/env bash
if [ "${1:-}" = "-m" ] && [ -n "${STUB_ARCH:-}" ]; then echo "$STUB_ARCH"; exit 0; fi
exec /usr/bin/uname "$@"
UNAME
chmod +x "$BIN/curl" "$BIN/uname"
export PATH="$BIN:$PATH"

run_installer() { # dir tarball
  TRIVY_INSTALL_DIR="$1" TRIVY_TARBALL="${2:-}" STUB_CURL_LOG="$WORK/curl.log" \
    bash "$SCRIPT" 2>&1
}

fake_trivy() { # path version
  printf '#!/usr/bin/env bash\necho "Version: %s"\necho "Vulnerability DB: stub"\n' "$2" > "$1"
  chmod +x "$1"
}

echo "=== install-trivy.sh offline guard"

# --- 1. pinned already present: exit 0, no network --------------------------
echo; echo "1. binary already at the pinned version — no download"
D="$WORK/d1"; mkdir -p "$D"; fake_trivy "$D/trivy" 0.77.0
BEFORE="$(sha256sum "$D/trivy" | awk '{print $1}')"
: > "$WORK/curl.log"
if out="$(run_installer "$D")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 0
chk_has "$out" "already installed"
chk "did not call curl" 0 "$(grep -c . "$WORK/curl.log" || true)"
chk "binary untouched" "$BEFORE" "$(sha256sum "$D/trivy" | awk '{print $1}')"

# --- 2. absent + tampered download: sha mismatch, nothing installed ---------
echo; echo "2. absent, download fails the pinned sha256 — refuse"
D="$WORK/d2"; mkdir -p "$D"
: > "$WORK/curl.log"
if out="$(run_installer "$D")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 2
chk_has "$out" "sha256 MISMATCH"
chk "nothing installed" no "$([ -e "$D/trivy" ] && echo yes || echo no)"
chk "it did try the pinned release URL" 1 \
  "$(grep -cF 'aquasecurity/trivy/releases/download/v0.77.0/trivy_0.77.0_Linux-' "$WORK/curl.log" || true)"

# --- 3. a WRONG version is not 'already installed' ---------------------------
echo; echo "3. a different version present — tries reinstall, leaves it untouched on a bad download"
D="$WORK/d3"; mkdir -p "$D"; fake_trivy "$D/trivy" 0.70.0
BEFORE="$(sha256sum "$D/trivy" | awk '{print $1}')"
: > "$WORK/curl.log"
if out="$(run_installer "$D")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 2
chk_lacks "$out" "already installed"
chk "did call curl" 1 "$(grep -c . "$WORK/curl.log" || true)"
chk "old binary unchanged" "$BEFORE" "$(sha256sum "$D/trivy" | awk '{print $1}')"
chk "old version still answers" 0.70.0 "$("$D/trivy" --version | awk '/^Version:/ {print $2}')"

# --- 4. a local tarball is still checksum-checked ----------------------------
echo; echo "4. TRIVY_TARBALL searched for the pin — mismatch refuses"
printf 'tampered\n' > "$WORK/fake.tar.gz"
D="$WORK/d4"; mkdir -p "$D"
if out="$(run_installer "$D" "$WORK/fake.tar.gz")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 2
chk_has "$out" "sha256 MISMATCH"
chk "nothing installed" no "$([ -e "$D/trivy" ] && echo yes || echo no)"

# --- 5. a missing local tarball is a clear error -----------------------------
echo; echo "5. TRIVY_TARBALL that does not exist"
D="$WORK/d5"; mkdir -p "$D"
if out="$(run_installer "$D" "$WORK/nope.tar.gz")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 2
chk_has "$out" "not found"

# --- 6. unsupported architecture refuses before downloading -----------------
echo; echo "6. unsupported architecture — refuse, no download"
D="$WORK/d6"; mkdir -p "$D"
: > "$WORK/curl.log"
if out="$(STUB_ARCH=riscv64 run_installer "$D")"; then rc=0; else rc=$?; fi
chk "exit code" "$rc" 2
chk_has "$out" "unsupported architecture riscv64"
chk "did not call curl" 0 "$(grep -c . "$WORK/curl.log" || true)"
chk "nothing installed" no "$([ -e "$D/trivy" ] && echo yes || echo no)"

# --- 7. optional live download (network) -------------------------------------
if [ "${TRIVY_TEST_LIVE:-0}" = 1 ]; then
  echo; echo "7. LIVE — real download of the pinned tarball into a temp dir"
  D="$WORK/live"; mkdir -p "$D"
  # Real curl: the stub above is first on PATH, so strip it for this case.
  REAL_PATH="${PATH#"$BIN:"}"
  if out="$(PATH="$REAL_PATH" TRIVY_INSTALL_DIR="$D" bash "$SCRIPT" 2>&1)"; then rc=0; else rc=$?; fi
  chk "exit code" "$rc" 0
  chk_has "$out" "installed 0.77.0 at $D/trivy"
  if [ -x "$D/trivy" ]; then
    chk "binary answers the pin" 0.77.0 "$("$D/trivy" --version | awk '/^Version:/ {print $2}')"
  else
    bad "no binary at $D/trivy"
  fi
  if out2="$(PATH="$REAL_PATH" TRIVY_INSTALL_DIR="$D" bash "$SCRIPT" 2>&1)"; then rc2=0; else rc2=$?; fi
  chk "second run exit code" "$rc2" 0
  chk_has "$out2" "already installed"
else
  echo; echo "7. live download skipped (run with TRIVY_TEST_LIVE=1 to exercise GitHub)"
fi

echo
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ]
