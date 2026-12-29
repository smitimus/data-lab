#!/usr/bin/env bash
# Prove the CloudBeaver seed carries NO DB password and that init.sh renders this
# host's user names into a workspace copy CloudBeaver's server uid can read
# (audit M4 / t_deea3f25; Option B ruling t_e4d8ed68).
#
# WHY THIS EXISTS
#
# The seed once committed "password": "postgres" for the EDW and Airflow metadata
# connections and copied it verbatim into _conf/, so the EDW superuser credential
# lived in a git-tracked file and in a world-readable file on every host. The first
# fix (t_5377b572) kept the seed password-free and had init.sh render this host's
# POSTGRES_PASSWORD / VERISIM_POSTGRES_PASSWORD into the workspace copy, mode 600.
# That was wrong twice (measured 2026-12-18, t_e4d8ed68):
#   * the cloudbeaver container does NOT run as root. Its entrypoint
#     /opt/cloudbeaver/launch-product.sh runs `chown -R $DBEAVER_UID:$DBEAVER_GID
#     workspace` then `exec su dbeaver`, so the JVM is uid 8978 and could not read
#     a root-owned 0600 file — every `init.sh --seed-only` blanked the console
#     (GraphQL userConnections -> []) until a container restart;
#   * it left plaintext database passwords on disk under _conf/ for no reason:
#     CloudBeaver prompts each connection's password on first use.
# Ruling (Chris, decision desk 2026-12-28): NO password is rendered. The workspace
# copy carries user names only, stays mode 600, and is chowned 8978:8978 so a
# re-seed is readable by the server without a restart. The Verisim source host is
# `verisim-grocery:5432` on the `datalab_shared` network — `verisim-base-postgres`
# has had no container alias since verisim_network was removed (260426).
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
echo "=== 1. the tracked seed carries no password and points at the live source"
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
# The Verisim source connection must name the container that actually exists on
# datalab_shared, not the dead verisim-base-postgres alias (resolves to public
# DNS inside cloudbeaver, :5432 refused).
eq "the seed never names verisim-base-postgres" \
  "$(grep -c 'verisim-base-postgres' "$SEED" | tr -d ' ')" 0
eq "the Verisim source host is verisim-grocery" \
  "$(python3 - "$SEED" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
c = d["connections"]["postgres-jdbc-grocery-source"]["configuration"]
print(c.get("host", "<absent>"))
PY
)" "verisim-grocery"
eq "the Verisim source JDBC url uses verisim-grocery:5432" \
  "$(python3 - "$SEED" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(d["connections"]["postgres-jdbc-grocery-source"]["configuration"].get("url", "<absent>"))
PY
)" "jdbc:postgresql://verisim-grocery:5432/grocery"

# ---------------------------------------------------------------------------
echo "=== 2. init.sh renders user names only, mode 600, owned by the dbeaver uid"
# ---------------------------------------------------------------------------
# Fixture values are built at runtime: no credential-shaped literal lives here.
PG_PW="fx$(printf 'edw%s' 0123abcd)"
VS_PW="fx$(printf 'vs%s' 4567cdef)"

fixture() { # fixture <dir>
  local d=$1
  mkdir -p "$d/cloudbeaver/seed/GlobalConfiguration/.dbeaver"
  cp "$TREE/init.sh" "$d/init.sh"
  cp "$SEED" "$d/$SEED_REL"
  cat > "$d/global.env" <<EOF
POSTGRES_USER=edw_owner
POSTGRES_PASSWORD=$PG_PW
VERISIM_POSTGRES_USER=vs_owner
VERISIM_POSTGRES_PASSWORD=$VS_PW
EOF
}

set_env_val() { # set_env_val <dir> <key> <value>
  KEY="$2" VAL="$3" python3 - "$1/global.env" <<'PY'
import os, re, sys
p, k, v = sys.argv[1], os.environ["KEY"], os.environ["VAL"]
s = open(p).read()
if re.search(r"^%s=.*$" % re.escape(k), s, flags=re.M):
    s = re.sub(r"^%s=.*$" % re.escape(k), lambda m: k + "=" + v, s, flags=re.M)
else:
    s += k + "=" + v + "\n"
open(p, "w").write(s)
PY
}

# A chown stub records what the renderer asks for without needing root. The chown
# assertion is the precondition the old test missed: it only ever asked whether
# root could stat a 0600 file, never whether uid 8978 could read it.
mkdir -p "$WORK/stub"
cat > "$WORK/stub/chown" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CHOWN_LOG"
exit 0
SH
chmod +x "$WORK/stub/chown"

run_seed_stub() { # run_seed_stub <dir>  -> SEED_RC, chown calls in <dir>/chown.log
  local d=$1
  ( cd "$d" && env -u POSTGRES_PASSWORD -u POSTGRES_USER \
        -u VERISIM_POSTGRES_PASSWORD -u VERISIM_POSTGRES_USER \
        -u VERISIM_DB_PASSWORD -u VERISIM_DB_USER \
        PATH="$WORK/stub:$PATH" CHOWN_LOG="$d/chown.log" \
        bash init.sh --seed-only ) > "$d/init.log" 2>&1
  SEED_RC=$?
}

run_seed() { # run_seed <dir>  -> SEED_RC, output in <dir>/init.log (real chown)
  local d=$1
  ( cd "$d" && env -u POSTGRES_PASSWORD -u POSTGRES_USER \
        -u VERISIM_POSTGRES_PASSWORD -u VERISIM_POSTGRES_USER \
        -u VERISIM_DB_PASSWORD -u VERISIM_DB_USER \
        bash init.sh --seed-only ) > "$d/init.log" 2>&1
  SEED_RC=$?
}

auth_field() { # auth_field <rendered file> <connection id> <key> -> value or <absent>
  python3 - "$1" "$2" "$3" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
a = d["connections"][sys.argv[2]]["configuration"].get("auth-properties", {})
print(a.get(sys.argv[3], "<absent>"))
PY
}

password_key_count() { # password_key_count <file> -> connections carrying a "password" key
  python3 - "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(sum(1 for c in d["connections"].values()
          if "password" in c.get("configuration", {}).get("auth-properties", {})))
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
run_seed_stub "$FX"
eq "init.sh --seed-only exits 0" "$SEED_RC" 0
OUT="$FX/_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
eq "the workspace copy exists where compose mounts it" \
  "$([ -f "$OUT" ] && echo yes || echo no)" "yes"
eq "the workspace copy is mode 600" "$(stat -c '%a' "$OUT" 2>/dev/null)" 600
eq "the renderer chowns the copy to the CloudBeaver uid 8978:8978" \
  "$(grep -cxF "8978:8978 $OUT" "$FX/chown.log" || true)" 1
# Only measurable for real when the suite runs as root; the chown call above is
# the assertion that holds on every runner.
if [ "$(id -u)" = 0 ]; then
  run_seed "$FX"
  eq "the rendered copy is owned 8978:8978 on disk" \
    "$(stat -c '%u:%g' "$OUT")" "8978:8978"
else
  echo "  skip owner-on-disk check (needs root); the chown call above is asserted"
fi
eq "no connection has a password key in the rendered copy" \
  "$(password_key_count "$OUT")" 0
eq "the rendered copy has no \"password\" literal at all" \
  "$(grep -c '"password"' "$OUT" | tr -d ' ')" 0
eq "neither fixture password value appears in the rendered file" \
  "$(grep -cF -e "$PG_PW" -e "$VS_PW" "$OUT" | tr -d ' ')" 0
eq "no auth field hashes to either fixture password (sha256[:12])" \
  "$(PG_PW="$PG_PW" VS_PW="$VS_PW" python3 - "$OUT" <<'PY'
import hashlib, json, os, sys
bad_hashes = {hashlib.sha256(os.environ[k].encode()).hexdigest()[:12]
              for k in ("PG_PW", "VS_PW")}
d = json.load(open(sys.argv[1]))
bad = 0
for c in d["connections"].values():
    for v in c.get("configuration", {}).get("auth-properties", {}).values():
        if hashlib.sha256(str(v).encode()).hexdigest()[:12] in bad_hashes:
            bad += 1
print(bad)
PY
)" 0
eq "the three connections are still seeded" \
  "$(python3 - "$OUT" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(",".join(sorted(d["connections"])))
PY
)" "postgres-jdbc-airflow-meta,postgres-jdbc-grocery-edw,postgres-jdbc-grocery-source"
eq "the EDW connection's user comes from global.env POSTGRES_USER" \
  "$(auth_field "$OUT" postgres-jdbc-grocery-edw user)" "edw_owner"
eq "the Airflow metadata connection's user comes from global.env too" \
  "$(auth_field "$OUT" postgres-jdbc-airflow-meta user)" "edw_owner"
eq "the Verisim connection's user comes from global.env VERISIM_POSTGRES_USER" \
  "$(auth_field "$OUT" postgres-jdbc-grocery-source user)" "vs_owner"
eq "the rendered Verisim connection host is verisim-grocery" \
  "$(python3 - "$OUT" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(d["connections"]["postgres-jdbc-grocery-source"]["configuration"].get("host", "<absent>"))
PY
)" "verisim-grocery"
eq "no connection asks CloudBeaver to save the password back" "$(save_flag "$OUT")" 0
eq "the seed marker is stripped from the rendered copy" \
  "$(grep -c '_datalab-seed-note' "$OUT" | tr -d ' ')" 0
eq "the tracked seed was not written by the render" \
  "$(sha256sum "$SEED" | awk '{print $1}')" "$SEED_SHA_BEFORE"
# Red control: the password-key detector is not vacuous.
cp "$OUT" "$WORK/red-password.json"
python3 - "$WORK/red-password.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["connections"]["postgres-jdbc-grocery-edw"]["configuration"]["auth-properties"]["password"] = "x"
json.dump(d, open(p, "w"))
PY
eq "red control: an injected password key is counted" \
  "$(password_key_count "$WORK/red-password.json")" 1

# A rotation of the password must not appear anywhere in the rendered copy: the
# console never stores it, so it has nothing to go stale.
ROT_PG="fx$(printf 'rotated01')"
ROT_VS="fx$(printf 'rotated02')"
set_env_val "$FX" POSTGRES_PASSWORD "$ROT_PG"
set_env_val "$FX" VERISIM_POSTGRES_PASSWORD "$ROT_VS"
run_seed_stub "$FX"
eq "a rotated global.env still seeds without a password" \
  "$(password_key_count "$OUT")" 0
eq "the rotated POSTGRES_PASSWORD is not rendered" \
  "$(grep -cF -- "$ROT_PG" "$OUT" | tr -d ' ')" 0
eq "the rotated VERISIM_POSTGRES_PASSWORD is not rendered" \
  "$(grep -cF -- "$ROT_VS" "$OUT" | tr -d ' ')" 0

# A rotated user name DOES follow global.env on the next seed.
set_env_val "$FX" POSTGRES_USER rotated_owner
set_env_val "$FX" VERISIM_POSTGRES_USER rotated_vs
run_seed_stub "$FX"
eq "a rotated POSTGRES_USER re-renders the EDW user" \
  "$(auth_field "$OUT" postgres-jdbc-grocery-edw user)" "rotated_owner"
eq "a rotated VERISIM_POSTGRES_USER re-renders the source user" \
  "$(auth_field "$OUT" postgres-jdbc-grocery-source user)" "rotated_vs"
set_env_val "$FX" POSTGRES_USER edw_owner
set_env_val "$FX" VERISIM_POSTGRES_USER vs_owner

# An ambient shell value must never override global.env.
( cd "$FX" && env POSTGRES_USER=ambient_owner POSTGRES_PASSWORD=ambientpw \
      VERISIM_POSTGRES_USER=ambient_vs VERISIM_POSTGRES_PASSWORD=ambientvspw \
      bash init.sh --seed-only ) > "$FX/ambient.log" 2>&1
eq "ambient env: init.sh still exits 0" "$?" 0
eq "ambient env: the EDW user still comes from global.env" \
  "$(auth_field "$OUT" postgres-jdbc-grocery-edw user)" "edw_owner"
eq "ambient env: the ambient password is not rendered" \
  "$(grep -cF -- 'ambientpw' "$OUT" | tr -d ' ')" 0

# Awkward password values must not leak or break JSON: no sed, no shell
# interpolation. The password is never rendered, so each must simply stay out.
for pw in 'has"quote' 'has\backslash' 'has space and $dollar and `tick`' 'ünïcode-pä55'; do
  set_env_val "$FX" POSTGRES_PASSWORD "$pw"
  run_seed_stub "$FX"
  eq "an awkward password ($(printf '%s' "$pw" | head -c 12)) still exits 0" "$SEED_RC" 0
  eq "an awkward password ($(printf '%s' "$pw" | head -c 12)) does not reach the copy" \
    "$(grep -cF -- "$pw" "$OUT" | tr -d ' ')" 0
done

# Degraded paths: an unset / sentinel / published password changes nothing —
# there is no password to render in any case and the connections still seed.
for degraded in __UNSET__ __SENTINEL__ __PUBLISHED__; do
  case "$degraded" in
    __UNSET__)     v="" ;;
    __SENTINEL__)  v="GENERATE_ME_SECRET" ;;
    __PUBLISHED__) v="postgres" ;;
  esac
  set_env_val "$FX" POSTGRES_PASSWORD "$v"
  run_seed_stub "$FX"
  eq "$degraded: init.sh --seed-only still exits 0" "$SEED_RC" 0
  eq "$degraded: no password key is rendered" "$(password_key_count "$OUT")" 0
  eq "$degraded: the connection is still seeded" \
    "$(auth_field "$OUT" postgres-jdbc-grocery-edw user)" "edw_owner"
  eq "$degraded: the degraded copy is still mode 600" "$(stat -c '%a' "$OUT")" 600
done

# ---------------------------------------------------------------------------
echo "=== 3. compose and docs match the shipped wiring"
# ---------------------------------------------------------------------------
COMPOSE="$TREE/cloudbeaver/compose.yaml"
eq "compose joins the cloudbeaver service to datalab_shared" \
  "$(grep -c '^      - datalab_shared$' "$COMPOSE")" 1
eq "compose declares datalab_shared external with name datalab_shared" \
  "$(python3 - "$COMPOSE" <<'PY'
import re, sys
s = open(sys.argv[1]).read()
m = re.search(r"^  datalab_shared:\n((?:    .*\n)+)", s, flags=re.M)
body = m.group(1) if m else ""
print("yes" if "external: true" in body and "name: datalab_shared" in body else "no")
PY
)" "yes"
eq "the CloudBeaver README no longer names the dead verisim-base-postgres alias" \
  "$(grep -c 'verisim-base-postgres' "$TREE/cloudbeaver/README.md" | tr -d ' ')" 0
eq "the CloudBeaver README documents the 8978 ownership" \
  "$([ "$(grep -c '8978' "$TREE/cloudbeaver/README.md")" -ge 1 ] && echo yes || echo no)" "yes"
eq "init.sh no longer claims the container runs as root" \
  "$(grep -c 'container runs as root' "$TREE/init.sh" | tr -d ' ')" 0

# ---------------------------------------------------------------------------
echo "=== 4. no tracked shipping file carries the removed password literals"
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
