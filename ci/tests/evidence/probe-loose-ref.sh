#!/usr/bin/env bash
# WHY can a slot stay behind while deploys run? The loose-ref gotcha.
#
# git resolves refs/heads/main as: the LOOSE file wins if it exists, else
# packed-refs. tar-streaming a tree copies whatever ref STORAGE the source
# happens to use. So:
#
#   source has main ONLY in packed-refs  +  guest already has a LOOSE main
#   => tar overwrites packed-refs, the loose file survives, and the guest's
#      HEAD stays exactly where it was. The deploy shipped main's files and
#      reported success while the tree silently stayed N commits behind.
#
# Reproduces both storage shapes hermetically.
set -uo pipefail
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
fails=0
ok()  { printf '  ok   %s\n' "$*"; }
bad() { printf '  FAIL %s\n' "$*"; fails=$((fails+1)); }

seed() {
  git init -q -b main "$1"
  git -C "$1" config user.email t@invalid; git -C "$1" config user.name t
  git -C "$1" config commit.gpgsign false
  mkdir -p "$1/models/marts"; printf 'select 1\n' > "$1/models/marts/a.sql"
  git -C "$1" add -A; git -C "$1" commit -qm one
}
advance() { # advance <repo> <n>
  local i=0
  while [ "$i" -lt "$2" ]; do
    printf 'x%s\n' "$i" > "$1/models/marts/c$i.sql"
    git -C "$1" add -A; git -C "$1" commit -qm "c$i"; i=$((i+1))
  done
}

echo "=== CASE A: source ref is LOOSE, guest has no loose main ==="
seed "$TMP/srcA"; advance "$TMP/srcA" 3
mkdir -p "$TMP/guestA"; seed "$TMP/guestA"
tar cf - -C "$TMP/srcA" . | tar xf - -C "$TMP/guestA"
A_SRC="$(git -C "$TMP/srcA" rev-parse HEAD)"; A_GUEST="$(git -C "$TMP/guestA" rev-parse HEAD)"
if [ "$A_GUEST" = "$A_SRC" ]; then ok "loose source ref moved the guest to ${A_SRC:0:8}"
else bad "expected ${A_SRC:0:8}, guest is at ${A_GUEST:0:8}"; fi

echo
echo "=== CASE B: source ref is PACKED, guest already has a LOOSE main ==="
seed "$TMP/srcB"; advance "$TMP/srcB" 3
git -C "$TMP/srcB" pack-refs --all          # main now lives only in packed-refs
[ -f "$TMP/srcB/.git/refs/heads/main" ] && bad "setup: source still has a loose main" \
  || echo "  source main is packed-only, as intended"

mkdir -p "$TMP/guestB"; seed "$TMP/guestB"; advance "$TMP/guestB" 1
git -C "$TMP/guestB" update-ref refs/heads/main "$(git -C "$TMP/guestB" rev-parse HEAD)"
BEFORE="$(git -C "$TMP/guestB" rev-parse HEAD)"
echo "  guest HEAD before = ${BEFORE:0:8} (loose ref)"

tar cf - -C "$TMP/srcB" . | tar xf - -C "$TMP/guestB"

AFTER="$(git -C "$TMP/guestB" rev-parse HEAD)"
SRC_B="$(git -C "$TMP/srcB" rev-parse HEAD)"
echo "  guest HEAD after  = ${AFTER:0:8}"
echo "  main files DID land: $(ls "$TMP/guestB/models/marts" | wc -l) marts on disk, source has $(ls "$TMP/srcB/models/marts" | wc -l)"
echo
if [ "$AFTER" = "$BEFORE" ]; then
  ok "CONFIRMED: a packed source ref does NOT move a guest that holds a loose main"
  echo "       -> the guest is left behind while main's FILES are on disk."
  echo "       -> this is the silent-drift mechanism, and it needs no staleness bug:"
  echo "          just a ref-storage mismatch between the tree shipped and the slot."
else
  bad "expected the guest to stay at ${BEFORE:0:8}, it moved to ${AFTER:0:8}"
fi

echo
echo "=== CONTROL: does the loose ref survive, and does packed-refs now lie? ==="
if [ -f "$TMP/guestB/.git/refs/heads/main" ]; then
  ok "the guest's loose .git/refs/heads/main survived the tar overwrite"
else
  bad "loose ref was overwritten — mechanism differs from the claim"
fi
PACKED="$(grep 'refs/heads/main' "$TMP/guestB/.git/packed-refs" 2>/dev/null | awk '{print $1}')"
echo "  guest packed-refs now claims main = ${PACKED:0:8} (source of truth)"
echo "  guest HEAD actually resolves to      = ${AFTER:0:8}"
[ "$PACKED" != "$AFTER" ] && ok "packed-refs and HEAD now DISAGREE — the tell is readable" \
                           || ok "packed-refs agrees with HEAD in this case"
exit "$fails"
