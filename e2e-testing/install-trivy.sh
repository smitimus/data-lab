#!/usr/bin/env bash
# install-trivy.sh — install the PINNED Trivy CVE scanner into /usr/local/bin.
#
# WHY THIS EXISTS (kanban t_1a36c4c1)
# ---------------------------------------------------------------------------
# cve-scan.sh (docs/image-pins.lock's dated re-scan on every pin bump) needs
# trivy WHERE THE IMAGES ARE — normally a data-lab slot. A slot is cloned from
# the bare golden template (9000), so a rebuild starts with no trivy: after the
# 2026-12-29 re-provision of prod/109 the next pin card stalled with
# `cve-scan: trivy is not installed on root@192.168.3.9`, exit 2, until someone
# reinstalled 0.77.0 by hand.
#
# So the version and its sha256 are pinned HERE, in the tree the deploy ships:
#   * the deploy's app-layer step "trivy (CVE scanner)" runs this script on
#     every provision/rebuild (infra/scripts/app-layer.sh), and
#   * the same script is the one-command repair by hand on a slot that lost it:
#
#       bash /opt/data-lab/e2e-testing/install-trivy.sh
#
# PINNED, WITH ITS CHECKSUM. The tarball's sha256 is checked against the pin
# BEFORE anything is installed, and the installed binary's own `Version:` line
# is read back afterwards. A blocked or altered download fails non-zero and
# leaves nothing in /usr/local/bin — a scanner that silently no-ops is worse
# than none, so this never reports success it did not measure.
#
# Idempotent: a binary at the install path that already answers the pinned
# version prints and exits 0 without touching the network. A binary answering
# any OTHER version (or none) is replaced — `command -v trivy` alone proves
# nothing.
#
# Env overrides (used by test-install-trivy.sh):
#   TRIVY_INSTALL_DIR  directory to install into (default: /usr/local/bin)
#   TRIVY_TARBALL      local tarball to verify/extract instead of downloading
#
# Exit: 0 = pinned version present and verified, 2 = could not install/verify.
set -uo pipefail

TRIVY_VERSION="0.77.0"
# trivy_0.77.0_checksums.txt (aquasecurity/trivy GitHub release v0.77.0)
TRIVY_SHA256_AMD64="c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6"
TRIVY_SHA256_ARM64="fd74c0251b136a68532f1cdbe38c3a52c2da1b4f11b0b81f643babfbc36ca595"

INSTALL_DIR="${TRIVY_INSTALL_DIR:-/usr/local/bin}"
BIN="$INSTALL_DIR/trivy"

die() { echo "install-trivy: $*" >&2; exit 2; }

# Read the version the binary itself reports. A file named trivy that is not an
# executable (or is a different major) answers nothing and is NOT "installed".
got_version() {
  [ -x "$1" ] || return 0
  "$1" --version 2>/dev/null | awk '/^Version:/ {print $2; exit}'
}

# --- already pinned? ---------------------------------------------------------
if [ "$(got_version "$BIN")" = "$TRIVY_VERSION" ]; then
  echo "trivy: ${TRIVY_VERSION} already installed at $BIN"
  exit 0
fi

# --- which pinned artifact does this architecture take? ----------------------
case "$(uname -m)" in
  x86_64|amd64)   TB_NAME="trivy_${TRIVY_VERSION}_Linux-64bit.tar.gz";  TB_SHA="$TRIVY_SHA256_AMD64" ;;
  aarch64|arm64)  TB_NAME="trivy_${TRIVY_VERSION}_Linux-ARM64.tar.gz";  TB_SHA="$TRIVY_SHA256_ARM64" ;;
  *) die "unsupported architecture $(uname -m) — no pinned tarball for it (amd64/arm64 only)" ;;
esac
command -v sha256sum >/dev/null 2>&1 || die "sha256sum not found — verify the tarball before installing (apt-get install -y coreutils)"

# --- fetch (or take the local tarball) and VERIFY its sha256 ------------------
WORK="$(mktemp -d)" || die "cannot create a temp dir"
trap 'rm -rf "$WORK"' EXIT

if [ -n "${TRIVY_TARBALL:-}" ]; then
  TB="$TRIVY_TARBALL"
  [ -f "$TB" ] || die "TRIVY_TARBALL $TB not found"
else
  TB="$WORK/$TB_NAME"
  URL="https://github.com/aquasecurity/trivy/releases/download/v${TRIVY_VERSION}/${TB_NAME}"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 --connect-timeout 15 --max-time 300 -o "$TB" "$URL" \
      || die "download failed: $URL"
  elif command -v wget >/dev/null 2>&1; then
    wget -q -O "$TB" "$URL" || die "download failed: $URL"
  else
    die "neither curl nor wget is installed (apt-get update && apt-get install -y curl ca-certificates)"
  fi
fi

GOT_SHA="$(sha256sum "$TB" | awk '{print $1}')"
if [ "$GOT_SHA" != "$TB_SHA" ]; then
  die "sha256 MISMATCH for $TB_NAME — refusing to install
  expected $TB_SHA
  got      $GOT_SHA"
fi

# --- extract, install, read the version back --------------------------------
tar -xzf "$TB" -C "$WORK" trivy || die "cannot extract trivy from $TB"
[ -f "$WORK/trivy" ] || die "$TB_NAME did not contain a trivy binary"
mkdir -p "$INSTALL_DIR" || die "cannot create $INSTALL_DIR"
install -m 0755 "$WORK/trivy" "$BIN" || die "cannot install to $BIN"

NOW="$(got_version "$BIN")"
if [ "$NOW" != "$TRIVY_VERSION" ]; then
  die "installed binary at $BIN answers version '${NOW:-nothing}', expected $TRIVY_VERSION"
fi
echo "trivy: installed ${TRIVY_VERSION} at $BIN (sha256 verified: $TB_SHA)"
