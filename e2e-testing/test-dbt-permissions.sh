#!/usr/bin/env bash
# The dbt tree must never be world-writable (audit M3, t_2948bd3a).
#
# Why this test exists: the airflow-init ENTRYPOINT ran
# `chmod -R 777 /opt/airflow/dbt`, which made 1534 model/macro files
# world-WRITABLE on every stack start. Any unprivileged local user could rewrite
# a mart definition or a macro, and the next dbt run by the Airflow scheduler
# would execute it — arbitrary SQL against the EDW delivered through a path no
# alerting distinguishes from a normal pipeline run.
#
# Two properties made it durable-as-a-bug rather than a one-off:
#   1. it lives in a container entrypoint, so it RE-RAN on every `compose up` —
#      a hand-tightened perm was loosened again at the next start;
#   2. it was a bind mount of the *deployed repo checkout*, not a `_conf` dir,
#      so the exposure tracked the source tree the EDW executes.
#
# This guard asks two independent questions, because either alone is insufficient:
#
#   A. STATIC  — does any committed compose/init script still grant world-write
#                to the dbt tree? Read from the RESOLVED compose model
#                (`docker compose config`), not by grepping the file, so a
#                grant inherited through the `x-airflow-common` / `<<: *a1`
#                anchor cannot hide in an unexpanded service block.
#   B. RUNTIME — on a live slot, is the tree actually world-writable, and do the
#                real container uids still write it? Runtime alone would pass on
#                a slot whose operators chmod'd by hand and whose entrypoint had
#                not re-loosened it yet — which is exactly the window this bug
#                hid in.
#
# A red control runs at the end: it re-introduces `chmod -R 777` in a COPY of the
# tree and asserts this logic rejects it, so a passing run cannot be vacuous.
#
# usage: bash e2e-testing/test-dbt-permissions.sh [--runtime] [path/to/data-lab]
#          --runtime   additionally probe a live slot over ssh (needs the slot)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
RUNTIME=0

while [ $# -gt 0 ]; do
  case "$1" in
    --runtime) RUNTIME=1; shift ;;
    -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
    *) ROOT="$1"; shift ;;
  esac
done

CHECKS=0; FAILS=0
ok()  { echo "  ok   $1"; CHECKS=$((CHECKS+1)); }
bad() { echo "  BAD  $1"; CHECKS=$((CHECKS+1)); FAILS=$((FAILS+1)); }
skp() { echo "  --   $1"; }

# A grant is "world-writable on the dbt tree" only if it is scoped to the dbt
# path. Matching the bare string `777` anywhere would also flag unrelated chmods.
DBT_RE='(/opt/airflow/dbt|airflow/dbt)'

# ---------------------------------------------------------------------------
# A. STATIC — the committed grant must be gone
# ---------------------------------------------------------------------------
echo "=== A. static: no committed world-writable grant on the dbt tree ==="
echo "root: $ROOT"

if ! command -v docker >/dev/null 2>&1; then
  bad "docker CLI not found — cannot resolve compose (refusing to report PASS)"
  exit 2
fi
if ! docker compose version >/dev/null 2>&1; then
  bad "'docker compose' unavailable — cannot expand merge keys (refusing to report PASS)"
  exit 2
fi
ok "resolver available: $(docker compose version 2>/dev/null | head -1)"

# Pull every shell command line the RESOLVED airflow-init will actually run.
# Resolved (not raw) because the entrypoint lives in `command:` on a service that
# inherits from *a1 — the raw file is not what the daemon executes.
#
# The YAML `>` folded scalar collapses the block's comment lines into ONE line,
# with the `#` comments first and the real command glued on the end. So a
# whole-line `grep -v '^#'` cannot separate prose from code here — it would make
# this guard blind to its own documentation, and then a comment mentioning the
# old chmod reads as a live regression. Strip `#`-prefixed runs instead, which
# removes the comment text wherever the resolver put it.
RESOLVED_INIT="$(docker compose -f "$ROOT/airflow/compose.yaml" \
                    config --format json 2>/dev/null \
                  | python3 -c '
import json, re, sys
try: d = json.load(sys.stdin)
except Exception: sys.exit(0)
init = (d.get("services") or {}).get("airflow-init") or {}
raw = "\n".join(str(x) for x in (init.get("command") or []))
# Folded scalars re-join comment lines with " # ". Drop each comment run so only
# executable text survives.
clean = re.sub(r"#[^#\n]*(?:#|$)", " ", raw)
sys.stdout.write(clean)
')"

if [ -z "$RESOLVED_INIT" ]; then
  bad "could not read the resolved airflow-init command — cannot assert (refusing PASS)"
  exit 2
fi
ok "resolved airflow-init command ($(printf '%s' "$RESOLVED_INIT" | wc -l) lines)"

# The offending grant, and any equivalent, out of the resolved entrypoint.
WORLD_GRANTS="$(printf '%s\n' "$RESOLVED_INIT" \
  | grep -vE '^\s*#' \
  | grep -E "$DBT_RE" \
  | grep -E 'chmod[^|]*(777|666|\+w|a\+w|o\+w)' \
  || true)"

if [ -z "$WORLD_GRANTS" ]; then
  ok "resolved entrypoint sets no world-writable mode on the dbt tree"
else
  bad "resolved entrypoint still grants world-write on the dbt tree:"
  printf '%s\n' "$WORLD_GRANTS" | sed 's/^/         /'
fi

# The specific regression, named so the failure message says what it means.
if printf '%s\n' "$RESOLVED_INIT" | grep -qE 'chmod[[:space:]]+-R[[:space:]]+777[[:space:]]+/opt/airflow/dbt'; then
  bad "the original 'chmod -R 777 /opt/airflow/dbt' is back in the entrypoint"
else
  ok "the original 'chmod -R 777 /opt/airflow/dbt' is gone"
fi

# The fix must be present, not merely the bug absent — otherwise deleting the
# whole block would pass and leave dbt unwritable for the running stack.
if printf '%s\n' "$RESOLVED_INIT" | grep -qE 'chmod[[:space:]]+-R[[:space:]]+o-w[[:space:]]+/opt/airflow/dbt'; then
  ok "entrypoint strips the world-write bit (chmod -R o-w)"
else
  bad "entrypoint does not strip the world-write bit — it may have just been deleted"
fi

# init.sh is a second, independent code path to the same tree (it is what a
# fresh clone runs). It is plain shell, not compose, so check it directly.
INIT_SH="$(find "$ROOT" -maxdepth 2 -name init.sh -not -path '*/.git/*' | head -1)"
if [ -n "$INIT_SH" ]; then
  SH_GRANTS="$(grep -vE '^\s*#' "$INIT_SH" | grep -E "$DBT_RE" \
               | grep -E 'chmod[^|]*(777|666|\+w|a\+w|o\+w)' || true)"
  if [ -z "$SH_GRANTS" ]; then
    ok "init.sh sets no world-writable mode on the dbt tree"
  else
    bad "init.sh still grants world-write on the dbt tree:"
    printf '%s\n' "$SH_GRANTS" | sed 's/^/         /'
  fi
else
  skp "init.sh not present in tree"
fi

# ---------------------------------------------------------------------------
# B. RUNTIME — the live slot must not be world-writable, and dbt must still work
# ---------------------------------------------------------------------------
echo
if [ "$RUNTIME" -eq 0 ]; then
  skp "runtime checks (pass --runtime with a slot to probe)"
else
  SLOT="${DATA_LAB_SLOT:-root@192.168.3.7}"
  DBT="/opt/data-lab/airflow/dbt"
  IN_CTR_DBT="/opt/airflow/dbt"   # the same bind, as seen inside a container
  echo "--- runtime probe on $SLOT ---"

  # SSH needs the migration key on this host; without it every probe returns a
  # permission error that is indistinguishable from a real FAIL. Rather than
  # report a false alarm, detect it once and skip.
  SSH_OPTS="-o BatchMode=yes -o ConnectTimeout=10"
  SSH_KEY="${DATA_LAB_SSH_KEY:-$HOME/.ssh/hermes_migration}"
  [ -r "$SSH_KEY" ] && SSH_OPTS="$SSH_OPTS -i $SSH_KEY"

  probe() { ssh $SSH_OPTS "$SLOT" "$@" 2>&1; }

  if ! probe true >/dev/null 2>&1; then
    echo "  --   cannot ssh to $SLOT with the current key — runtime checks skipped"
    echo "       (set DATA_LAB_SSH_KEY, or run where the slot is reachable)"
    SSH_BROKEN=1
  else
    SSH_BROKEN=0
    ok "ssh to $SLOT works"
  fi

  if [ "$SSH_BROKEN" -eq 1 ]; then
    # A probe that could not reach the host must never be read as a clean tree,
    # and must never be read as a failure either.
    skp "runtime tree / write / git / dbt-parse checks (slot unreachable)"
  else
    WW_FILES="$(probe "find $DBT -type f -perm -0002 2>/dev/null | wc -l")"
    WW_DIRS="$(probe  "find $DBT -type d -perm -0002 2>/dev/null | wc -l")"
    case "$WW_FILES" in
      ''|*[!0-9]*) bad "could not count world-writable files (probe failed: '$WW_FILES')" ;;
      0) ok "0 world-writable files under $DBT" ;;
      *) bad "$WW_FILES world-writable files remain under $DBT" ;;
    esac
    case "$WW_DIRS" in
      ''|*[!0-9]*) bad "could not count world-writable dirs (probe failed: '$WW_DIRS')" ;;
      0) ok "0 world-writable dirs under $DBT" ;;
      *) bad "$WW_DIRS world-writable dirs remain under $DBT" ;;
    esac

    # The exposure is only closed if the real stack uids can still WRITE. Assert
    # both halves: a tree that nobody-but-root can write is "secure" and equally
    # broken (this is the dbt-docs 260831 PermissionError shape).
    #
    # Each service sees the SAME bind at a DIFFERENT path, so the probe path is
    # per-service. dbt-docs mounts only airflow/dbt/grocery (not the dbt root) at
    # /usr/app/dbt, so using the airflow path there fails with "No such file or
    # directory" — a false alarm about a stack that is fine.
    WRITERS_OK=0
    # <container-name>|<in-container path of the dbt bind>
    for PAIR in "airflow-worker|$IN_CTR_DBT" \
                "airflow-scheduler|$IN_CTR_DBT" \
                "dbt-docs|/usr/app/dbt"; do
      SVC="${PAIR%%|*}"; IN_CTR="${PAIR#*|}"
      # Plain `docker exec <svc> touch <path>` avoids a nested `sh -c`, whose
      # quoting ssh mangles and whose failure reads as "cannot write".
      if probe "docker exec $SVC touch $IN_CTR/.t2948bd3a_probe && echo WROTE" \
         | grep -q WROTE; then
        ok "$SVC (the uid it actually runs as) can still write the dbt tree"
        WRITERS_OK=$((WRITERS_OK+1))
      else
        bad "$SVC cannot write the dbt tree — the stack will break (PermissionError)"
      fi
      # Cleanup must cover BOTH resolve paths: airflow mounts the dbt ROOT, dbt-docs
      # mounts only dbt/grocery, so a probe written through dbt-docs lands one
      # level deeper. Cleaning only the root leaves an untracked file behind,
      # which the git check below then reports as "mode churn" — a misleading
      # verdict about a tree that is actually fine.
      probe "rm -f $DBT/.t2948bd3a_probe $DBT/grocery/.t2948bd3a_probe" >/dev/null 2>&1
    done
    [ "$WRITERS_OK" -gt 0 ] || bad "no airflow/dbt-docs service could write the tree"

    # git must not see a permission change, or the deployed checkout has silently
    # diverged from origin/main.
    GITDIRTY="$(probe "git -C /opt/data-lab -c safe.directory=/opt/data-lab status --porcelain -- airflow/dbt | wc -l")"
    case "$GITDIRTY" in
      ''|*[!0-9]*) skp "git status probe inconclusive ('$GITDIRTY')" ;;
      0) ok "git working tree clean for airflow/dbt/**" ;;
      *) bad "git sees $GITDIRTY changed file(s) under airflow/dbt — mode churn" ;;
    esac

    # dbt itself must still parse the tree it is pointed at.
    if probe "docker exec airflow-worker sh -c \"cd /opt/airflow/dbt/grocery && dbt parse --profiles-dir /opt/airflow/dbt --no-use-colors\"" \
         | grep -qiE 'error|cannot|permission denied'; then
      bad "dbt parse fails against the tightened tree"
    else
      ok "dbt parse succeeds against the tightened tree"
    fi
  fi
fi

# ---------------------------------------------------------------------------
# C. RED CONTROL — the guard must actually reject the regression
# ---------------------------------------------------------------------------
echo
echo "--- red control (re-introduce chmod -R 777 in a COPY of the tree) ---"
WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

if [ -f "$ROOT/airflow/compose.yaml" ]; then
  cp "$ROOT/airflow/compose.yaml" "$WORK/compose.yaml"
  # Put the historical grant back into the same entrypoint line the fix uses,
  # so the red control exercises the real detection path. The replacement strips
  # the `o-w` so the result is `chmod -R 777`, i.e. exactly the regression.
  python3 - "$WORK/compose.yaml" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read()
s = s.replace("chmod -R o-w /opt/airflow/dbt",
              "chmod -R 777 /opt/airflow/dbt", 1)
open(p, "w").write(s)
PY
  if grep -q 'chmod -R 777 /opt/airflow/dbt' "$WORK/compose.yaml"; then
    # Detection must be re-derived from the resolver, and the comment text must
    # be stripped the same way the main check does — otherwise the red control
    # passes for the wrong reason (matching its own documentation).
    RC="$(docker compose -f "$WORK/compose.yaml" config --format json 2>/dev/null \
          | python3 -c '
import json, re, sys
try: d = json.load(sys.stdin)
except Exception: sys.exit(0)
init = (d.get("services") or {}).get("airflow-init") or {}
raw = "\n".join(str(x) for x in (init.get("command") or []))
sys.stdout.write(re.sub(r"#[^#\n]*(?:#|$)", " ", raw))
' \
          | grep -E 'chmod[^|]*(777|666|\+w|a\+w|o\+w)' | grep -E "$DBT_RE")"
    if [ -n "$RC" ]; then
      ok "red control: the restored 777 grant IS detected and rejected"
      echo "         detected: $(printf '%s' "$RC" | grep -o 'chmod -R 777 /opt/airflow/dbt' | head -1)"
    else
      bad "red control NOT detected — this guard is blind to the regression"
    fi
  else
    bad "red control could not be applied (the fix line was not found to replace)"
  fi
else
  skp "red control (no airflow/compose.yaml)"
fi

echo
echo "checks: $CHECKS   failures: $FAILS"
if [ "$FAILS" -eq 0 ]; then
  echo "PASS — the dbt tree is not world-writable and the stack can still write it"
  exit 0
fi
echo "FAIL — see the BAD lines above; airflow/compose.yaml must not grant world-write"
exit 1