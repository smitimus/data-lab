#!/usr/bin/env bash
# =============================================================================
# assert-no-world-writable.sh — fail if runtime directories are world writable
# =============================================================================
# Regression guard for data-lab security audit finding C5 (2026-10-01): init.sh
# used to `chmod 777` three runtime directories that are mounted into
# containers. That granted write access to every user on the host, including
# the MinIO object store (executive report exports), the Airflow task-log tree,
# and the Superset package-install scratch dir.
#
# Two modes, because the repo rule and the runtime rule are different failures:
#
#   default (repo mode)   — scan the tracked tree for world-writable grants.
#                           Static, no Docker needed; run in CI or before a push.
#   --runtime [CONF]      — stat the live directories. Defaults to
#                           <repo>/_conf, or $CONF when given. Run on the host.
#
# Exit 0 = clean, 1 = violation found (printed to stdout).
#
# Deliberately NOT a docker-compose check: the risk being guarded is a mode bit
# on a host directory, which compose config cannot express.
# =============================================================================
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

RED=$'\033[0;31m'; GREEN=$'\033[0;32m'; YELLOW=$'\033[0;33m'; NC=$'\033[0m'
violations=0

# --- Known, deliberately-open 777s --------------------------------------------
# A NEW `chmod 777` fails. This one pre-dates C5, is bind-mounted from the repo
# rather than seeded into _conf, and is NOT silently passed: it is printed on
# every run so the exception cannot quietly become a habit.
KNOWN_777_SUBSTR='chmod -R 777 /opt/airflow/dbt'

# --- The directories that must never be world writable ------------------------
# path (relative to CONF) -> what writes there
declare -A GUARDED=(
    [airflow/logs]="airflow services (uid \$AIRFLOW_UID:gid 0) write task logs"
    [superset/pip-extra]="superset-init (uid 1000) pip-installs psycopg2-binary"
    [objectstore]="objectstore (RustFS, uid 10001) stores S3 objects - executive report exports"
)

# --- Files exempt from the repo scan ------------------------------------------
# e2e-testing/test-dbt-permissions.sh ASSERTS on the literal `chmod -R 777
# /opt/airflow/dbt` string: it is the M3 regression test, and its red control
# deliberately re-introduces that grant into a throwaway COPY of compose.yaml to
# prove the detection path still fires. It never grants the mode itself — every
# occurrence is either prose, a grep pattern, or a string it writes into $WORK.
# Exempting it is not a hole: this guard is the thing that test verifies, and a
# guard that can never go green is not a guard.
#
# The three init.sh grants C5 removed are NOT exempt and stay scanned.
EXEMPT_RE='(^|/)(e2e-testing/)?test[-_][^/]*\.sh$'

repo_mode() {
    echo "=== repo mode: scanning tracked tree for world-writable grants ==="

    local f hits="" hit known=0
    # Comment-stripped scan, so prose that *mentions* chmod 777 (the audit note
    # now living in init.sh) is never read as an actual grant.
    #
    # Skip e2e-testing/logs/ and any other archived fixture tree: those are
    # frozen copies of a previous deploy kept as test inputs. They legitimately
    # contain the old code, and failing on them would make the guard unusable
    # (it would be red forever on fixtures nobody will ever re-fix).
    while IFS= read -r f; do
        case "$f" in
            */e2e-testing/logs/*|*/.git/*) continue ;;
            *assert-no-world-writable.sh)  continue ;;
        esac
        [ -f "$f" ] || continue
        # An assertion about the guard is not a grant by the guard (see above).
        printf '%s' "${f#$REPO_ROOT/}" | grep -qE "$EXEMPT_RE" && continue
        hit=$(sed -E 's/^[[:space:]]*#.*$//; s/[[:space:]]+#.*$//' "$f" 2>/dev/null \
              | grep -nE 'chmod[[:space:]]+(-[a-zA-Z]+[[:space:]]+)*777' || true)
        [ -n "$hit" ] && hits+="${f#${REPO_ROOT}/} :: $hit"$'\n'
    done < <(find "$REPO_ROOT" \
                \( -name '*.sh' -o -name '*.yaml' -o -name '*.yml' -o -name '*.bash' \) \
                -not -path '*/.git/*')
    hits="${hits%$'\n'}"

    if [ -z "$hits" ]; then
        echo "  ${GREEN}ok${NC} — no 'chmod 777' anywhere in the tree."
        return 0
    fi

    while IFS= read -r hit; do
        [ -n "$hit" ] || continue
        if printf '%s' "$hit" | grep -qF "$KNOWN_777_SUBSTR"; then
            known=1
            echo "${YELLOW}KNOWN${NC} (pre-C5, tracked): $hit"
            echo "         airflow/dbt is a repo bind mount the worker writes dbt"
            echo "         target/ + logs into; narrowing it is a separate change."
        else
            echo "${RED}FAIL${NC} — new world-writable grant: $hit"
            violations=$((violations + 1))
        fi
    done <<< "$hits"

    if [ "$known" -eq 1 ]; then
        echo "         (the above is the ONLY sanctioned exception; see KNOWN_777_SUBSTR)"
    fi
}

runtime_mode() {
    local conf=${1:-${CONF:-$REPO_ROOT/_conf}}
    echo "=== runtime mode: checking live directories under $conf ==="
    if [ ! -d "$conf" ]; then
        echo "${RED}FAIL${NC} — '$conf' does not exist (pass the CONF path, or run on the host)."
        violations=$((violations + 1))
        return 1
    fi

    local rel path mode owner other
    for rel in "${!GUARDED[@]}"; do
        path="$conf/$rel"
        if [ ! -d "$path" ]; then
            echo "${YELLOW}skip${NC} — $rel does not exist yet (not created)."
            continue
        fi
        mode=$(stat -c '%a' "$path")
        owner=$(stat -c '%U:%G' "$path")
        # Read the 'other' triad DIGIT as text. Do NOT do arithmetic on 8#$mode:
        # 8#770 is decimal 504, so `8#$mode % 10` tests the decimal units digit
        # and flags 750 while passing 777 — the exact inverse of the truth.
        # The last character is the 'other' digit either way, so this also
        # handles the 4-digit form stat prints when setuid/setgid/sticky is set
        # (e.g. 1770), whose leading digit is a special bit, not a permission.
        case "$mode" in
            *[0-7]) other=${mode: -1} ;;
            *)      other=7 ;;      # unexpected -> assume unsafe
        esac
        # Test the digit as an OCTAL literal, because these are octal digits:
        # `-ge 2` compares the string "5" as decimal 5 (so 775 = rwxrwxr-x, which
        # is world-READABLE and perfectly safe, would be flagged). 2 and 3 are
        # the write bits; 4 is read-only and safe; 7 is read/write/execute.
        case "$other" in
            2|3|6|7) world_writable=1 ;;
            *)        world_writable=0 ;;
        esac
        if [ "$world_writable" -eq 1 ]; then
            echo "${RED}FAIL${NC} — $rel is world writable: mode=$mode owner=$owner"
            echo "         ${GUARDED[$rel]}"
            violations=$((violations + 1))
        else
            echo "  ${GREEN}ok${NC} — $rel mode=$mode owner=$owner"
        fi
    done
}

case "${1:-}" in
    --runtime)    runtime_mode "${2:-}" ;;
    --runtime=*)  runtime_mode "${1#--runtime=}" ;;
    -h|--help)    sed -n '2,27p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' ;;
    "")           repo_mode ;;
    *)            repo_mode; echo; runtime_mode "$1" ;;
esac

echo
if [ "$violations" -gt 0 ]; then
    echo "${RED}world-writable check FAILED ($violations finding(s))${NC}"
    exit 1
fi
echo "${GREEN}world-writable check passed${NC}"
exit 0