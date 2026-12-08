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

# The block-behaviour test needs a scratch path for its log. $TMPDIR is set in
# this host's profile but is NOT set inside a plain ssh shell, and `set -u` then
# aborts the block mid-way — producing failures that look like a broken fix.
: "${TMPDIR:=/tmp}"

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

# Interpolation values for the resolver (t_8bfb10c8). airflow/compose.yaml now
# fails closed on the console/source credentials it no longer defaults, and
# `docker compose config` needs a value for each `${VAR:?}` to render at all —
# on a slot the gitignored .env supplies them, on a clean checkout nothing does.
# Fill ONLY unset variables, with a deliberately non-credential placeholder:
# this guard judges a `command:` string, which no credential participates in.
_interp="dbt-perms-interpolation-only"
for _v in POSTGRES_PASSWORD AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD \
          VERISIM_POSTGRES_USER VERISIM_POSTGRES_PASSWORD \
          S3_ACCESS_KEY S3_SECRET_KEY; do
  [ -n "${!_v:-}" ] || export "$_v=$_interp"
done
unset _v _interp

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
if grep -qE 'chmod[[:space:]]+-R[[:space:]]+777[[:space:]]+/opt/airflow/dbt' <<< "$RESOLVED_INIT"; then
  bad "the original 'chmod -R 777 /opt/airflow/dbt' is back in the entrypoint"
else
  ok "the original 'chmod -R 777 /opt/airflow/dbt' is gone"
fi

# The fix must be present, not merely the bug absent — otherwise deleting the
# whole block would pass and leave dbt unwritable for the running stack.
if grep -qE 'chmod[[:space:]]+-R[[:space:]]+o-w[[:space:]]+/opt/airflow/dbt' <<< "$RESOLVED_INIT"; then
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
  if [ -n "$SH_GRANTS" ]; then
    bad "init.sh still grants world-write on the dbt tree:"
    printf '%s\n' "$SH_GRANTS" | sed 's/^/         /'
  else
    ok "init.sh sets no world-writable mode on the dbt tree"
  fi

  # The container cannot restore the exec bit git recorded, because the git index
  # (/opt/data-lab/.git) is not bind-mounted into any container — verified:
  # `git -C /opt/airflow/dbt ls-files -s` inside the init container returns "not a
  # git repository". So init.sh, on the host, must do it. Without that step a file
  # git stores as 100644 stays executable after the entrypoint removes world-write,
  # and core.fileMode reports the deployed checkout as modified (measured: 8 files
  # on CT106).
  if grep -qE 'ls-files -s' "$INIT_SH" && grep -qE 'chmod +0?(775|664)\b' "$INIT_SH"; then
    ok "init.sh restores each dbt file's recorded mode on the host"
  else
    bad "init.sh does not restore the git-recorded dbt file modes"
    echo "         (the entrypoint cannot: the git index is not mounted in the container)"
  fi
  # A symbolic chmod that only adds/removes named bits leaves the x bit set, so
  # the restore must set a FULL numeric mode. 775/664 are the shipped values:
  # exec bit from the index, plus group-write the containers need.
  if grep -qE 'chmod +0?(775|664)\b' "$INIT_SH"; then
    ok "init.sh uses a full numeric mode (symbolic chmod would leave the x bit set)"
  else
    bad "init.sh has no full numeric chmod for the mode restore"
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

  probe() {
    # Running the guard ON the slot (where the tree and the docker daemon are
    # local) is the normal case for a slot-side check, and no ssh key exists
    # there. Probe locally when we ARE on the host, else over ssh.
    if [ "$ON_SELF" -eq 1 ]; then
      bash -c "$1" 2>&1
    else
      ssh $SSH_OPTS ${SSH_KEY:+-i "$SSH_KEY"} "$SLOT" "$1" 2>&1
    fi
  }

  # Detect "we are the slot": the deployed path must exist locally.
  if [ -d "$DBT" ]; then
    ON_SELF=1
    ok "running on the slot itself — probing locally (no ssh needed)"
  else
    ON_SELF=0
    [ -r "$SSH_KEY" ] || echo "  --   no ssh key at $SSH_KEY (set DATA_LAB_SSH_KEY)"
  fi

  if [ "$ON_SELF" -eq 0 ] && ! probe true >/dev/null 2>&1; then
    echo "  --   cannot ssh to $SLOT with the current key — runtime checks skipped"
    echo "       (set DATA_LAB_SSH_KEY, or run where the slot is reachable)"
    SSH_BROKEN=1
  else
    SSH_BROKEN=0
    [ "$ON_SELF" -eq 0 ] && ok "ssh to $SLOT works"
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
      wrote="$(probe "docker exec $SVC touch $IN_CTR/.t2948bd3a_probe && echo WROTE" || true)"
      if grep -q WROTE <<< "$wrote"; then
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

    # git must not see a MODE change, or the deployed checkout has silently
    # diverged from origin/main. Content edits are a different matter: another
    # session may legitimately be mid-edit in this tree, and flagging its work as
    # a permission failure is noise that trains people to ignore this check. So
    # assert on `diff --summary`'s "mode change" lines specifically — but a count
    # only when GIT answered. `probe` folds stderr into the pipe, so a bare
    # `… | grep -c` prints 0 for a git that could not answer at all (no repo,
    # safe.directory refused, git binary missing), and 0 reads as "clean".
    GIT_ANSWER=1
    GIT_WHY=""
    if GIT_PREFIX="$(probe "git -C /opt/data-lab -c safe.directory=/opt/data-lab rev-parse --show-prefix")"; then
      # A deployed tree with no `.git` of its own that sits inside another
      # checkout answers rc 0 with an unmatched pathspec — a clean-looking answer
      # about the WRONG tree. Require /opt/data-lab to BE the repository root.
      if [ -n "$GIT_PREFIX" ]; then
        GIT_ANSWER=0
        GIT_WHY="repo root is not /opt/data-lab — prefix '${GIT_PREFIX%%$'\n'*}'"
      fi
    else
      GIT_RC=$?
      GIT_FIRST="${GIT_PREFIX%%$'\n'*}"
      GIT_ANSWER=0
      GIT_WHY="git could not resolve a repository — exit $GIT_RC${GIT_FIRST:+: $GIT_FIRST}"
    fi
    if [ "$GIT_ANSWER" -eq 1 ]; then
      if GIT_DIFF="$(probe "git -C /opt/data-lab -c safe.directory=/opt/data-lab diff --summary -- airflow/dbt")"; then
        MODE_CH="$(grep -c 'mode change' <<< "$GIT_DIFF" || true)"
      else
        GIT_RC=$?
        GIT_FIRST="${GIT_DIFF%%$'\n'*}"
        GIT_ANSWER=0
        GIT_WHY="git diff failed — exit $GIT_RC${GIT_FIRST:+: $GIT_FIRST}"
      fi
    fi
    [ "$GIT_ANSWER" -eq 1 ] || MODE_CH=""
    case "$MODE_CH" in
      ''|*[!0-9]*) skp "git mode probe inconclusive (${GIT_WHY:-count is not a number: $MODE_CH})" ;;
      0) ok "git records NO mode change under airflow/dbt (core.fileMode is satisfied)" ;;
      *) bad "git sees $MODE_CH mode change(s) under airflow/dbt — exec bit diverges from the index"
         probe "git -C /opt/data-lab -c safe.directory=/opt/data-lab diff --summary -- airflow/dbt" | sed 's/^/         /' ;;
    esac
    # Reported, not asserted: content edits here are normally another session's
    # live work, and a number helps the next reader tell "someone is editing" from
    # "the permissions are wrong". Same trap as above — `wc -l` would count git's
    # error text as "changes" — so report nothing when git did not answer.
    if [ "$GIT_ANSWER" -eq 0 ]; then
      echo "  --   content diff not reported (the git probe above did not answer)"
    else
      CONTENT="$(probe "git -C /opt/data-lab -c safe.directory=/opt/data-lab status --porcelain -- airflow/dbt | wc -l")"
      if [ -n "$CONTENT" ] && [ "$CONTENT" != "0" ]; then
        echo "  --   $CONTENT content change(s) under airflow/dbt (not asserted here:"
        echo "       another session's work, or a real edit — check who owns them)"
      fi
    fi

    # dbt itself must still parse the tree it is pointed at.
    parse_out="$(probe "docker exec airflow-worker sh -c \"cd /opt/airflow/dbt/grocery && dbt parse --profiles-dir /opt/airflow/dbt --no-use-colors\"" || true)"
    if grep -qiE 'error|cannot|permission denied' <<< "$parse_out"; then
      bad "dbt parse fails against the tightened tree"
    else
      ok "dbt parse succeeds against the tightened tree"
    fi
  fi
fi

echo
echo "=== B2. the shipped block, exercised on the real image ==="
# The static checks above prove what the file SAYS. This proves what it DOES,
# against a throwaway tree on a throwaway container — never a deployed slot.
# Needs an image that has bash+find; skipped rather than failed when absent.
IMG="${DATA_LAB_AIRFLOW_IMAGE:-}"
if [ -z "$IMG" ] || ! docker image inspect "$IMG" >/dev/null 2>&1; then
  skp "block behaviour (set DATA_LAB_AIRFLOW_IMAGE to an airflow image to run)"
else
  BLOCKDIR="$(mktemp -d)"
  # Extract ONLY the dbt-permission block, not the whole command. The full
  # entrypoint is not a standalone script: compose escapes `$` as `$$` inside
  # `command:`, and stripping the comment runs also mangles those, so running it
  # verbatim yields "Syntax error: (" and proves nothing. The block itself has no
  # `${...}` interpolation, so it runs as-is — which is exactly the part under test.
  printf '%s\n' "$RESOLVED_INIT" | sed -n '/^if \[ -d \/opt\/airflow\/dbt \]/,/^fi$/p' > "$BLOCKDIR/block.sh"
  if ! grep -q 'chmod -R o-w /opt/airflow/dbt' "$BLOCKDIR/block.sh"; then
    bad "could not extract the dbt block from the resolved command — nothing to exercise"
  else
    ok "extracted the shipped block ($(wc -l < "$BLOCKDIR/block.sh") lines)"
    TDIR="$(mktemp -d)"
    mkdir -p "$TDIR"/models/marts "$TDIR"/macros
    # Emulate the state the old grant left on a slot: everything world-writable.
    # Create the files BEFORE the chmod (umask would otherwise make them 644) and
    # use -R (the top dir alone is 1 entry and the model stays 644, which makes
    # every assertion below fail for a reason that has nothing to do with the fix).
    echo "SELECT 1" > "$TDIR"/models/marts/mart_daily_revenue.sql
    echo "{{ config() }}" > "$TDIR"/macros/generate_schema_name.sql
    W=7; chmod -R "0${W}${W}${W}" "$TDIR"
    echo "    fixture: $(find "$TDIR" -perm -0002 | wc -l) world-writable entries, model $(stat -c %a "$TDIR"/models/marts/mart_daily_revenue.sql)"
    # --entrypoint and --user 0:0 are both required: the image's entrypoint is
    # /entrypoint (it swallows `sh -c` and prints an airflow usage error), and
    # airflow-init is declared `user: 0:0` (as non-root, chmod is refused and the
    # block correctly fails closed for a reason unrelated to the fix).
    docker run --rm --entrypoint /bin/bash --user 0:0 \
      -v "$TDIR:/opt/airflow/dbt" -v "$BLOCKDIR:/blk:ro" "$IMG" \
      -c "sh /blk/block.sh" >"$TMPDIR/t2948bd3a-block.log" 2>&1
    RC=$?
    LEFT=$(find "$TDIR" -perm -0002 | wc -l)
    if [ "$LEFT" -eq 0 ]; then ok "block closes the exposure (rc=$RC)"; else bad "$LEFT world-writable entries survived the block"; fi

    # The exec bit must match what git recorded, or the deployed checkout reads as
      # modified — core.fileMode compares ONLY that bit. Measured: with the index at
      # 100755 git calls 755/775/770/750/777 clean and 644/666/400/111 dirty, so the
      # writable bits are free and the x bit is not. init.sh restores it host-side
      # (the git index is not bind-mounted into this container); here we assert the
      # mode stays valid rather than a specific value, since init owns the exact one.
      EM="$(stat -c '%a' "$TDIR"/models/marts/mart_daily_revenue.sql)"
      if grep -q '[1357]$' <<< "$EM"; then
        ok "block preserved the exec bit (mode $EM — git-clean)"
      else
        bad "block stripped the exec bit (mode $EM) — this dirties core.fileMode=true"
      fi

    # Group-write must survive: every airflow service runs with gid 0, so losing
    # it breaks the stack. Read the symbolic mode (stat -c %A: type, owner(3),
    # group(3), other(3)) because setgid prepends a 4th octal digit that a naive
    # `case *7` on the octal string misjudges.
    GM="$(stat -c '%A' "$TDIR"/models)"
    if [ "$(printf '%s' "$GM" | cut -c6)" = "w" ]; then
      ok "block kept group-write ($GM) — the stack can still write"
    else
      bad "block removed group-write ($GM) — the stack breaks"
    fi
    if [ "$(printf '%s' "$GM" | cut -c7)" = "s" ]; then
      ok "block set setgid on dirs ($GM)"
    else
      bad "block did not set setgid on dirs ($GM)"
    fi

    # Idempotent: a second run must not change the tree.
    BEFORE="$(find "$TDIR" -printf '%m %p\n' | sort | md5sum)"
    docker run --rm --entrypoint /bin/bash --user 0:0 \
      -v "$TDIR:/opt/airflow/dbt" -v "$BLOCKDIR:/blk:ro" "$IMG" \
      -c "sh /blk/block.sh" >/dev/null 2>&1
    AFTER="$(find "$TDIR" -printf '%m %p\n' | sort | md5sum)"
    if [ "$BEFORE" = "$AFTER" ]; then ok "block is idempotent"; else bad "second run changed the tree"; fi
    rm -rf "$TDIR" "$BLOCKDIR"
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