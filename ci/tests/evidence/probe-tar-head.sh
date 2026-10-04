#!/usr/bin/env bash
# Does streaming a tree with tar (the way deploy.sh ships /opt/data-lab) move
# the GUEST's HEAD/ref, or only its working files?
#
# Reproduces deploy.sh's exact transport:
#   tar cf - -C "$SRC" . | ssh 'tar xf - -C "$DST"'
# and then asks the destination what commit it is on.
set -uo pipefail
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
fails=0
ok()  { printf '  ok   %s\n' "$*"; }
bad() { printf '  FAIL %s\n' "$*"; fails=$((fails+1)); }

seed() { git init -q -b main "$1"; git -C "$1" config user.email t@invalid
         git -C "$1" config user.name t; git -C "$1" config commit.gpgsign false
         mkdir -p "$1/models/marts"; printf 'select 1\n' > "$1/models/marts/a.sql"
         git -C "$1" add -A; git -C "$1" commit -qm one; }

seed "$TMP/brain"
git -C "$TMP/brain" checkout -q -b side
printf 'select 2\n' > "$TMP/brain/models/marts/b.sql"
git -C "$TMP/brain" add -A; git -C "$TMP/brain" commit -qm two
git -C "$TMP/brain" checkout -q main
printf 'select 3\n' > "$TMP/brain/models/marts/c.sql"
git -C "$TMP/brain" add -A; git -C "$TMP/brain" commit -qm three
printf 'select 4\n' > "$TMP/brain/models/marts/d.sql"
git -C "$TMP/brain" add -A; git -C "$TMP/brain" commit -qm four

mkdir -p "$TMP/guest"
seed "$TMP/guest"
printf 'GUEST-ONLY\n' > "$TMP/guest/models/marts/guest_only.sql"
git -C "$TMP/guest" add -A; git -C "$TMP/guest" commit -qm "guest goes its own way"
git -C "$TMP/guest" checkout -q -b diverged      # HEAD on a branch main does not have
printf 'GUEST-DIRTY\n' >> "$TMP/guest/models/marts/a.sql"

GUEST_HEAD_BEFORE="$(git -C "$TMP/guest" rev-parse HEAD)"
BRAIN_HEAD="$(git -C "$TMP/brain" rev-parse HEAD)"

echo "  brain HEAD = ${BRAIN_HEAD:0:8}"
echo "  guest HEAD = ${GUEST_HEAD_BEFORE:0:8} (on branch 'diverged')"
echo
echo "  streaming the brain tree over tar, exactly as deploy.sh does..."
tar cf - -C "$TMP/brain" . | tar xf - -C "$TMP/guest"

GUEST_HEAD_AFTER="$(git -C "$TMP/guest" rev-parse HEAD 2>&1)"
echo "  guest HEAD after = ${GUEST_HEAD_AFTER:0:8}"
echo
if [ "$GUEST_HEAD_AFTER" = "$BRAIN_HEAD" ]; then
  ok "tar-streaming .git DID move the guest HEAD to the shipped commit"
else
  bad "tar-streaming .git left the guest HEAD at ${GUEST_HEAD_AFTER:0:8} (expected ${BRAIN_HEAD:0:8})"
  echo "       -> this is why a deploy leaves the guest unable to say how far behind it is"
fi
if git -C "$TMP/guest" cat-file -e "$BRAIN_HEAD" 2>/dev/null; then
  ok "the guest DOES hold the shipped commit's object, so 'am I behind?' is answerable in principle"
else
  bad "the guest does not hold the shipped commit object at all"
fi
# Does the guest know the shipped sha was ever main?
if git -C "$TMP/guest" show-ref --verify --quiet refs/remotes/origin/main; then
  ok "guest has an origin/main ref"
else
  bad "guest has NO origin/main ref -- 'behind' is not computable on the guest alone"
fi
exit "$fails"
