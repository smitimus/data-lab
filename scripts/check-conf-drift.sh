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

# render_is_current SRC DEST — is a RENDERED seeded file current for this host?
# Prints the reason and exits 1 when it is not.
#
# Byte-identity is the wrong question for these: init.sh renders the host's
# POSTGRES_PASSWORD into them at seed time (render_cloudbeaver_datasources), so a
# correct copy NEVER equals its source. The right question is "was it rendered
# from this tree's seed AND this host's current global.env?" — compared here
# without invoking the renderer, because a report must not write.
#
# The password comparison is what catches the real case: a rotation that updated
# global.env but did not re-seed leaves CloudBeaver's console unable to
# authenticate, and it would otherwise look in step because nothing else changed.
render_is_current() {
    STACKS="$STACKS" SRC="$1" DEST="$2" python3 <<'PY'
import json, os, re, stat, sys

src, dest, stacks = os.environ["SRC"], os.environ["DEST"], os.environ["STACKS"]


def fail(msg):
    print(msg)
    sys.exit(1)


def global_value(key):
    try:
        for line in open(os.path.join(stacks, "global.env"), errors="replace"):
            m = re.match(r"^%s=(.*)$" % key, line.rstrip("\n"))
            if m:
                return m.group(1).split("#")[0].strip()
    except OSError:
        pass
    return ""


mode = stat.S_IMODE(os.stat(dest).st_mode)
if mode != 0o600:
    fail("is mode %04o, not 0600 (it carries this host's credentials)" % mode)

try:
    seed = json.load(open(src))
    got = json.load(open(dest))
except Exception as exc:  # noqa: BLE001 - any parse error means not a usable seed
    fail("is not readable JSON (%s)" % exc)


def shape(conn):
    """The connection as seeded, minus what the render legitimately changes."""
    out = json.loads(json.dumps(conn))
    out.pop("_datalab-seed-note", None)
    conf = out.get("configuration", {})
    conf.pop("_datalab-seed-note", None)
    auth = conf.get("auth-properties", {})
    auth.pop("password", None)
    auth.pop("user", None)
    return out


pw = global_value("POSTGRES_PASSWORD")
if pw == "" or pw == "GENERATE_ME_SECRET" or pw.startswith("YOUR_"):
    # init.sh's degraded path: no usable password, so the file is the plain seed.
    if open(src, "rb").read() != open(dest, "rb").read():
        fail("was rendered from a password this tree cannot read, and differs from the seed")
    sys.exit(0)

for cid, seed_conn in seed.get("connections", {}).items():
    got_conn = got.get("connections", {}).get(cid)
    if got_conn is None:
        fail("is missing connection %s" % cid)
    if shape(got_conn) != shape(seed_conn):
        fail("connection %s no longer matches the tree's seed" % cid)

expected_user = global_value("POSTGRES_USER") or "postgres"
for cid in ("postgres-jdbc-grocery-edw", "postgres-jdbc-airflow-meta"):
    auth = got.get("connections", {}).get(cid, {}).get("configuration", {}).get("auth-properties", {})
    if auth.get("password") != pw:
        fail("holds a different POSTGRES_PASSWORD than global.env — re-seed so the console can log in")
    if auth.get("user") != expected_user:
        fail("holds a different POSTGRES_USER (%s) than global.env" % auth.get("user"))
PY
}

while IFS=$'\t' read -r SRC DEST KIND; do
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
    if [ "$KIND" = "render" ]; then
        if ! WHY="$(render_is_current "$S" "$D")"; then
            STALE=$((STALE + 1))
            echo "STALE: _conf/$DEST $WHY — re-seed: bash init.sh --seed-only"
        fi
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
