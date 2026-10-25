#!/usr/bin/env bash
# =============================================================================
# scripts/check-conf-drift.sh — is the running stack reading THIS tree?
#
#   bash scripts/check-conf-drift.sh               # report; exit 1 if drifted
#   CONF=/tmp/other-conf bash scripts/check-conf-drift.sh
#   bash scripts/check-conf-drift.sh --quiet       # exit code only, no summary
#
# REPORT-ONLY. It copies nothing, creates nothing, restarts nothing. The repair
# it names is `bash init.sh --seed-only`, and the operator decides when to run it
# (and whether the service needs a restart afterwards).
#
# WHY THIS EXISTS (kanban t_c469e624, 2026-10-25)
#
# The stack does not read the repo. init.sh COPIES a fixed set of files from the
# tree into _conf/ — superset/*.py, cloudbeaver's workspace file, homepage/*.yaml
# — and the containers mount _conf/. A refresh of /opt/data-lab therefore moves
# files that the running process never opens: superset kept executing the old
# _conf/superset/superset_config.py while the tree already carried the fix, and
# every dashboard answered 429 on 49 of 84 panels. Two --force-recreate changed
# nothing, because the file they re-read was the stale one.
#
# The asymmetry that hid it: a compose-file change is obviously inert (nothing
# restarted it), while a change to a bind-mounted file LOOKS applied — the file is
# on the slot. Nothing on the slot distinguished "tree refreshed" from "stack
# running the refreshed tree". This script is that sentence.
#
# It reads the seeded set from `init.sh --seed-manifest` rather than carrying its
# own list, so this report can never describe a different set from the one a seed
# would write.
#
# EXIT CODES
#
#   0  every seeded file in _conf/ is byte-identical to the tree
#   1  at least one differs, or is missing from _conf/ (each one named)
#   2  cannot ask — no init.sh here, or its manifest failed
# =============================================================================
set -uo pipefail

QUIET=0
for arg in "$@"; do
    case "$arg" in
        --quiet) QUIET=1 ;;
        -h|--help) sed -n '2,30p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "check-conf-drift: unknown arg '$arg'" >&2; exit 2 ;;
    esac
done

STACKS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONF="${CONF:-$STACKS/_conf}"

die_cannot_ask() { echo "conf-drift: cannot ask — $*"; exit 2; }

[ -f "$STACKS/init.sh" ] ||
    die_cannot_ask "no $STACKS/init.sh, so the seeded set cannot be established (is this the repo root?)"
[ -d "$STACKS/.git" ] || [ -d "$CONF" ] ||
    die_cannot_ask "neither a git tree nor $CONF at $STACKS"

if ! MANIFEST="$(bash "$STACKS/init.sh" --seed-manifest)"; then
    printf 'conf-drift: cannot ask — init.sh --seed-manifest failed:\n%s\n' "$MANIFEST"
    exit 2
fi
[ -n "$MANIFEST" ] ||
    die_cannot_ask "init.sh --seed-manifest printed nothing — the seeded set is not defined?"

TOTAL=0
STALE=0
while IFS=$'\t' read -r SRC DEST; do
    [ -n "${SRC:-}" ] || continue
    TOTAL=$((TOTAL + 1))
    S="$STACKS/$SRC"
    D="$CONF/$DEST"

    if [ ! -e "$S" ]; then
        STALE=$((STALE + 1))
        echo "STALE: _conf/$DEST has no source — $SRC is not in this tree — re-seed: bash init.sh --seed-only"
        continue
    fi
    if [ ! -e "$D" ]; then
        STALE=$((STALE + 1))
        echo "STALE: _conf/$DEST is MISSING (never seeded from this tree) — re-seed: bash init.sh --seed-only"
        continue
    fi
    if ! cmp -s "$S" "$D"; then
        STALE=$((STALE + 1))
        echo "STALE: _conf/$DEST differs from the tree — re-seed: bash init.sh --seed-only"
    fi
done <<< "$MANIFEST"

if [ "$STALE" -eq 0 ]; then
    [ "$QUIET" = "1" ] ||
        echo "conf-drift: all $TOTAL seeded file(s) in _conf/ match this tree — the stack is reading this tree's copies"
    exit 0
fi

echo "conf-drift: $STALE of $TOTAL seeded file(s) DIFFER from the tree. The stack reads _conf/,"
echo "            not the tree, so it is still running the older copies."
echo "            Repair:  bash init.sh --seed-only"
echo "            Then restart the service that reads the changed file (a file read at"
echo "            start-up stays in memory until its container restarts)."
exit 1
