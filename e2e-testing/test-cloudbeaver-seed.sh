#!/usr/bin/env bash
# Prove the CloudBeaver seed carries no DB password and that init.sh renders this
# host's credential into the workspace copy (audit M4 / t_deea3f25, regression
# closed by t_5377b572).
#
# WHY THIS EXISTS
#
# The seed committed "password": "postgres" for the EDW and Airflow metadata
# connections and copied it verbatim into _conf/, so the EDW superuser
# credential lived in a git-tracked file and in a world-readable file on every
# host. Rotating POSTGRES_PASSWORD touched neither copy.
#
# install.sh now rotates that password on a FRESH install, before init.sh runs,
# so the old literal is not merely a leak — it is an outage: Postgres
# bootstraps the role with the generated value and a console seeded with
# "postgres" cannot authenticate from the first login. The seed therefore holds
# connections and user names only, and init.sh renders the host value at seed
# time, mode 600.
#
#   bash e2e-testing/test-cloudbeaver-seed.sh [tree]   (default: repo root)
#
# Runs entirely in a temp dir: nothing in the tree is written.
set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TREE=${1:-$HERE}
TREE=$(cd "$TREE" && pwd)
SEED_REL=cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json
SEED="$TREE/$SEED_REL"
FAIL=0
pass() { printf '  ok   %s\n' "$*"; }
fail() { printf '  FAIL %s\n' "$*"; FAIL=$((FAIL+1)); }
eq()   { [ "$2" = "$3" ] && pass "$1" || fail "$1 (got '$2' want '$3')"; }

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cb-seed.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

[ -f "$SEED" ] || { echo "not found: $SEED"; exit 1; }
[ -f "$TREE/init.sh" ] || { echo "not found: $TREE/init.sh"; exit 1; }

# ---------------------------------------------------------------------------
echo "=== 1. the tracked seed carries no password"
# ---------------------------------------------------------------------------
eq "the seed has no \"password\" key at all" \
  "$(grep -c '"password"' "$SEED" | tr -d ' ')" 0
eq "no connection sets save-password true" \
  "$(grep -c '"save-password": true' "$SEED" | tr -d ' ')" 0
# A marker on each connection, so a reader of the file knows where the value is.
eq "all three connections carry the seed marker" \
  "$(grep -c '_datalab-seed-note' "$SEED" | tr -d ' ')" 3
# 100755 was an accident on a data file; it holds no credential now, so a plain
# 644 is right. What must NOT happen is it becoming executable again.
eq "the seed is not executable" \
  "$([ -x "$SEED" ] && echo yes || echo no)" "no"

# ---------------------------------------------------------------------------
echo "=== 2. init.sh renders this host's credential into the workspace copy, mode 600"
# ---------------------------------------------------------------------------
fixture() { # fixture <dir>
  local d=$1
  mkdir -p "$d/cloudbeaver/seed/GlobalConfiguration/.dbeaver"
  cp "$TREE/init.sh" "$d/init.sh"
  cp "$SEED" "$d/$SEED_REL"
  printf 'POSTGRES_USER=postgres\nPOSTGRES_PASSWORD=\n' > "$d/global.env"
}

set_pg_pw() { # set_pg_pw <dir> <value|__UNSET__|__SENTINEL__>
  PW="$2" python3 - "$1/global.env" <<'PY'
import os, re, sys
p, pw = sys.argv[1], os.environ["PW"]
if pw == "__UNSET__":
    pw = ""
elif pw == "__SENTINEL__":
    pw = "GENERATE_ME_SECRET"
s = open(p).read()
s = re.sub(r"^POSTGRES_PASSWORD=.*$", lambda m: "POSTGRES_PASSWORD=" + pw, s, flags=re.M)
open(p, "w").write(s)
PY
}

run_seed() { # run_seed <dir>  -> SEED_RC, output in <dir>/init.log
  local d=$1
  ( cd "$d" && env -u POSTGRES_PASSWORD -u POSTGRES_USER bash init.sh --seed-only ) \
      > "$d/init.log" 2>&1
  SEED_RC=$?
}

auth_pw() { # auth_pw <rendered file> <connection id> -> password or <absent>
  python3 - "$1" "$2" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
a = d["connections"][sys.argv[2]]["configuration"].get("auth-properties", {})
print(a.get("password", "<absent>"))
PY
}

save_flag() { # save_flag <rendered file> -> number of connections with save-password true
  python3 - "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(sum(1 for c in d["connections"].values() if c.get("save-password") is True))
PY
}

FX="$WORK/fx"
fixture "$FX"
SEED_SHA_BEFORE=$(sha256sum "$SEED" | awk '{print $1}')
set_pg_pw "$FX" 's3cret-real-pw'
run_seed "$FX"
eq "init.sh --seed-only exits 0" "$SEED_RC" 0
OUT="$FX/_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
eq "the workspace copy exists where compose mounts it" \
  "$([ -f "$OUT" ] && echo yes || echo no)" "yes"
eq "the workspace copy is mode 600" "$(stat -c '%a' "$OUT" 2>/dev/null)" 600
eq "the EDW connection carries this host's password" \
  "$(auth_pw "$OUT" postgres-jdbc-grocery-edw)" "s3cret-real-pw"
eq "the Airflow metadata connection carries it too" \
  "$(auth_pw "$OUT" postgres-jdbc-airflow-meta)" "s3cret-real-pw"
eq "the Verisim connection is rendered from its own constant" \
  "$(auth_pw "$OUT" postgres-jdbc-grocery-source)" "verisim"
eq "no connection asks CloudBeaver to save the password back" "$(save_flag "$OUT")" 0
eq "the seed marker is stripped from the rendered copy" \
  "$(grep -c '_datalab-seed-note' "$OUT" | tr -d ' ')" 0
eq "the tracked seed was not written by the render" \
  "$(sha256sum "$SEED" | awk '{print $1}')" "$SEED_SHA_BEFORE"
# The whole point of the render: the published literal is not in any password
# field of the copy the console reads, even though it is still what a fresh
# tree's global.env ships. (`"user": "postgres"` and `"host": "postgres"` are
# names, not credentials, and stay.)
eq "no published literal is left in a password field" \
  "$(python3 - "$OUT" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(sum(1 for c in d["connections"].values()
          if c.get("configuration", {}).get("auth-properties", {}).get("password")
          in ("postgres", "admin", "adminadmin")))
PY
)" 0

# A render, not a rotation: the copy follows global.env on every seed.
set_pg_pw "$FX" 'rotated-pw-0002'
run_seed "$FX"
eq "a rotated global.env re-renders the copy" \
  "$(auth_pw "$OUT" postgres-jdbc-grocery-edw)" "rotated-pw-0002"

# Awkward values must survive JSON rendering — a renderer that breaks on a quote
# or a backslash gets "fixed" by someone putting the literal back.
for pw in 'has"quote' 'has\backslash' 'has space and $dollar and `tick`' 'ünïcode-pä55'; do
  set_pg_pw "$FX" "$pw"
  run_seed "$FX"
  eq "round-trips a password containing $(printf '%s' "$pw" | head -c 18)" \
    "$(auth_pw "$OUT" postgres-jdbc-grocery-edw)" "$pw"
done

# Degraded paths: no value must mean "seed the connection, ship no password",
# never "ship whatever the shell happened to have".
for degraded in __UNSET__ __SENTINEL__; do
  set_pg_pw "$FX" "$degraded"
  run_seed "$FX"
  eq "$degraded: init.sh --seed-only still exits 0" "$SEED_RC" 0
  eq "$degraded: warns instead of shipping a value" \
    "$(grep -c 'WARNING: POSTGRES_PASSWORD is unset or still a placeholder' "$FX/init.log")" 1
  eq "$degraded: the connection is still seeded" \
    "$(auth_pw "$OUT" postgres-jdbc-grocery-edw)" "<absent>"
  eq "$degraded: the degraded copy is still mode 600" "$(stat -c '%a' "$OUT")" 600
done

# A tree that ships the published value still renders it — that IS the password
# the local Postgres bootstrapped with — but says so, so the host is rotated.
set_pg_pw "$FX" 'postgres'
run_seed "$FX"
eq "the published default warns instead of passing silently" \
  "$(grep -c 'still a value this tree publishes' "$FX/init.log")" 1
eq "the published default is still rendered, so a default host works" \
  "$(auth_pw "$OUT" postgres-jdbc-grocery-edw)" "postgres"

# ---------------------------------------------------------------------------
echo "=== 3. no tracked shipping file carries the removed password literals"
# ---------------------------------------------------------------------------
if [ "$(git -C "$TREE" rev-parse --show-toplevel 2>/dev/null)" = "$TREE" ]; then
  REPORT="$(python3 - "$TREE" <<'PY'
import os, re, subprocess, sys, tokenize

tree = sys.argv[1]
files = subprocess.run(["git", "-C", tree, "ls-files"], capture_output=True,
                       text=True).stdout.split()
# Prose and data files are skipped: prose cannot connect to anything, and the
# seed's own JSON is covered by section 1. What is left is code that could
# actually open a connection. Comments are dropped too — the change notes in
# init.sh and cloudbeaver/README.md quote the literals so a reader can see what
# was removed.
SKIP_SUFFIX = (".md", ".txt", ".lock", ".yml", ".yaml", ".json", ".cfg", ".ini")
# The scan is about SHIPPING code, so the two verification trees are out of
# scope: `e2e-testing/` and `ci/` run against the repo from a workstation or a
# CI job and never ship inside a slot's stack. A red control lives there and is
# a password literal ON PURPOSE — the credential guard's own fixture (t_e80cce98)
# rebuilds the pre-b9acc0b shape by writing `"password": "postgres"` into a
# throwaway copy, and a heredoc body is a STRING to `tokenize`, so no
# comment-stripping can hide it (t_938bd61e). Skipping the trees, rather than
# teaching the scan to recognise a marked fixture, is the durable rule: a marker
# convention un-scans the first literal whose author did not know it — including
# one copied back into shipping code. The COVERS line below is the other half of
# that trade, so a filter that matched nothing fails here instead of passing
# vacuously.
NON_SHIPPING = ("e2e-testing/", "ci/")
pat = re.compile(r'"password"\s*:\s*"(postgres|verisim)"')
hits, scanned, covers = [], 0, set()
for rel in files:
    if rel.endswith(SKIP_SUFFIX) or rel.startswith(NON_SHIPPING):
        continue
    path = os.path.join(tree, rel)
    if not os.path.isfile(path):
        continue
    if rel.endswith((".py", ".sh", ".bash")):
        try:
            with open(path, "rb") as fh:
                src = "".join(tok.string for tok in tokenize.tokenize(fh.readline)
                              if tok.type != tokenize.COMMENT)
        except Exception:
            src = "\n".join(l for l in open(path, errors="replace")
                            if not l.lstrip().startswith("#"))
    else:
        continue
    scanned += 1
    covers.add(rel.split("/")[0] if "/" in rel else ".")
    for i, line in enumerate(src.split("\n"), 1):
        if pat.search(line):
            hits.append("%s:%s" % (rel, i))
print("SCANNED %d" % scanned)
print("COVERS " + " ".join(sorted(covers)))
for h in hits:
    print("LEAK " + h)
PY
)"
  LEAK="$(printf '%s\n' "$REPORT" | sed -n 's/^LEAK //p')"
  SCANNED="$(printf '%s\n' "$REPORT" | sed -n 's/^SCANNED //p')"
  COVERS="$(printf '%s\n' "$REPORT" | sed -n 's/^COVERS //p')"
  eq "no tracked shipping file carries a postgres/verisim password literal" "$LEAK" ""
  # The scope is asserted, not assumed: every tree that ships code has to be in
  # it, so narrowing the scan to nothing (or losing a directory to a refactor)
  # goes red here. `109` is the shipping-file count when this was written; it is
  # a tripwire against a silent collapse, and it moves with the tree. The literal
  # is the scan's own sorted COVERS output, so a newly tracked shipping tree has
  # to be added here in the same commit — `marmot` (tracked 2026-12-20) was
  # missing and turned this assertion red on a clean tree (t_ffe1adb0).
  eq "the scan still covers every shipping tree ($SCANNED tracked files)" \
    "$COVERS" ". airflow data-tests dockhand marmot postgres reporting scripts superset verisim-grocery"
  [ "${SCANNED:-0}" -ge 100 ] \
    && pass "the scan reads the whole shipping tree ($SCANNED files, was 109)" \
    || fail "the scan reads the whole shipping tree (got '$SCANNED' files, was 109)"
else
  # A git archive has no .git, and `git ls-files` there would print nothing and
  # make this assertion vacuously green. Say so instead.
  echo "  skip no tracked shipping file... — $TREE is not a git work tree"
fi

echo
if [ "$FAIL" = 0 ]; then
  echo "CLOUDBEAVER SEED: PASS"
  exit 0
fi
echo "CLOUDBEAVER SEED: FAIL ($FAIL)"
exit 1
