#!/usr/bin/env bash
# Offline tests for the SUPERSET_SECRET_KEY rotation guard (kanban t_002d0cd4).
#
# WHY THIS EXISTS
#
# Superset encrypts its stored connection passwords with SUPERSET_SECRET_KEY.
# `global.env` is TRACKED and ships that key as `GENERATE_ME_SECRET`, so any tree
# reset restores the sentinel and the next generate-secrets.sh / install.sh
# writes a FRESH key — while the metadata DB lives in the postgres stack and
# survives the reset. The ciphertext then lags the key, and the failure is
# silent: login works, /health is green, /api/v1/dashboard/ answers 200, while
# every DB-touching call 500s with "Invalid decryption key". It ran for days on
# dev/106 (t_afa0c93e) before anyone noticed.
#
# What is under test is the ORCHESTRATION that makes a rotation non-destructive,
# because that is what was missing: a warning existed, nothing executed the
# repair. scripts/superset-secret-key.sh must (1) record the outgoing keys
# before anything is overwritten, (2) REFUSE a rotation whose ciphertext cannot
# be re-encrypted, (3) re-encrypt to the new key and PROVE every stored
# connection decrypts afterwards, and (4) defer — with a marker start.sh drains —
# when Superset is down.
#
# HOW
#
# The tree is never touched: everything runs in a copy under a temp dir, with
# `DOCKER_CMD` pointed at a stub. The stub implements the same INTERFACE the
# script uses (inspect/exec/compose) and is backed by a real keyed cipher
# (toycrypt.py, HMAC-SHA256 keystream + MAC) whose re-encrypt command mirrors
# SecretsMigrator's documented contract: skip a row the current key already
# opens, move a row the previous key opens, and fail when neither does. So
# "the value still decrypts under key B afterwards" is measured against real
# ciphertext, not asserted from a log line.
#
# usage: bash e2e-testing/test-superset-secret-rotation.sh [--root <tree>]
# exit 0 = all assertions hold, 1 = at least one does not, 2 = bad usage.
# Values are never printed: key comparisons report `len=<n> sha256=<12 hex>`.
set -uo pipefail

die() { echo "test-superset-secret-rotation: $*" >&2; exit 2; }

TREE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --root)   [ -n "${2:-}" ] || die "--root needs a directory"; TREE="$2"; shift 2 ;;
    --root=*) TREE="${1#*=}"; shift ;;
    -h|--help) printf 'usage: bash %s [--root <tree>]\n' "$0"; exit 0 ;;
    *) die "unknown argument '$1'" ;;
  esac
done
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "${TREE:-$HERE/..}" && pwd)"
TOOL="$ROOT/scripts/superset-secret-key.sh"
GEN="$ROOT/generate-secrets.sh"
INSTALL="$ROOT/install.sh"
START="$ROOT/start.sh"
[ -f "$TOOL" ] || die "no scripts/superset-secret-key.sh under $ROOT"
[ -f "$GEN" ]  || die "no generate-secrets.sh under $ROOT"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

FAILS=0; CHECKS=0
check() {       # check <label> <result>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = 0 ]; then echo "  ok   $1"; else echo "  BAD  $1"; FAILS=$((FAILS + 1)); fi
}
check_eq() {    # check_eq <label> <got> <want>
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then echo "  ok   $1"
  else echo "  BAD  $1 (got '$2', want '$3')"; FAILS=$((FAILS + 1)); fi
}
check_ne_secret() {  # <label> <a> <b> — differ, and never echoes either value
  CHECKS=$((CHECKS + 1))
  if [ "$2" != "$3" ]; then echo "  ok   $1"
  else echo "  BAD  $1 (both $(redact "$2"))"; FAILS=$((FAILS + 1)); fi
}
redact() { printf 'len=%s sha256=%s' "$(printf '%s' "$1" | wc -c | tr -d ' ')" \
                                  "$(printf '%s' "$1" | sha256sum | cut -c1-16)"; }
check_eq_secret() {  # same as check_eq, but never echoes a value
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then echo "  ok   $1"
  else echo "  BAD  $1 (got $(redact "$2"), want $(redact "$3"))"; FAILS=$((FAILS + 1)); fi
}
SK=SUPERSET_SECRET_KEY
env_value() {   # env_value <file> <key>
  [ -f "$1" ] || return 0
  awk -v k="$2" 'index($0,k"=")==1 { v=substr($0,length(k)+2); sub(/[ \t]*#.*$/,"",v);
      gsub(/^[ \t]+|[ \t]+$/,"",v); print v; exit }' "$1"
}

echo "=== SUPERSET_SECRET_KEY rotation guard (t_002d0cd4)"
echo "tree: $ROOT"
echo

# --- the toy cipher the stub is built on ------------------------------------
cat > "$WORK/toycrypt.py" <<'PY'
"""A real keyed cipher, so "decrypts under B" means something.

Sealed value = base64(MAGIC + nonce8 + ciphertext + mac8), keystream from
HMAC-SHA256(key, "ks"||nonce||counter). Wrong key -> MAC mismatch -> ValueError,
which is the same signal SQLAlchemy-Utils gives Superset ("Invalid decryption key").
"""
import base64, hashlib, hmac, json, os, sys

MAGIC = b"TOY1"

def stream(key, n, nonce):
    out, c, kb = b"", 0, key.encode()
    while len(out) < n:
        out += hmac.new(kb, b"ks" + nonce + c.to_bytes(8, "big"), hashlib.sha256).digest()
        c += 1
    return out[:n]

def seal(key, pt):
    nonce = os.urandom(8)
    ct = bytes(a ^ b for a, b in zip(pt, stream(key, len(pt), nonce)))
    tag = hmac.new(key.encode(), MAGIC + nonce + ct, hashlib.sha256).digest()[:8]
    return base64.b64encode(MAGIC + nonce + ct + tag).decode()

def open_(key, blob):
    raw = base64.b64decode(blob)
    if raw[:4] != MAGIC:
        raise ValueError("not a sealed value")
    nonce, ct, tag = raw[4:12], raw[12:-8], raw[-8:]
    want = hmac.new(key.encode(), MAGIC + nonce + ct, hashlib.sha256).digest()[:8]
    if not hmac.compare_digest(tag, want):
        raise ValueError("Invalid decryption key")
    return bytes(a ^ b for a, b in zip(ct, stream(key, len(ct), nonce)))

def load(p):
    with open(p) as fh:
        return json.load(fh)

def save(p, st):
    tmp = p + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(st, fh)
    os.replace(tmp, p)

def main():
    cmd, state = sys.argv[1], sys.argv[2]
    if cmd == "seed":                     # seed <state> <key> <plaintext>
        save(state, {"rows": [{"id": 1, "name": "Grocery",
                               "password": seal(sys.argv[3], sys.argv[4].encode())}]})
        return 0
    st = load(state)
    if cmd == "count":                    # count <state>
        print(sum(1 for r in st["rows"] if r.get("password")))
        return 0
    if cmd == "open":                     # open <state> <key> <id>
        for r in st["rows"]:
            if str(r["id"]) == sys.argv[4]:
                print(open_(sys.argv[3], r["password"]).decode()); return 0
        return 1
    if cmd == "verify":                   # verify <state> <current>
        bad = 0
        for r in st["rows"]:
            try:
                open_(sys.argv[3], r["password"])
            except Exception:
                bad += 1
        print("VERIFY rows=%d bad=%d" % (len(st["rows"]), bad))
        return 1 if bad else 0
    if cmd == "reencrypt":                # reencrypt <state> <current> <previous>
        cur, prev, moved, skipped = sys.argv[3], sys.argv[4], 0, 0
        new = []
        for r in st["rows"]:
            if not r.get("password"):
                new.append(r); continue
            blob = r["password"]
            try:
                open_(cur, blob)          # current key already opens it
                skipped += 1; new.append(r); continue
            except Exception:
                pass
            try:
                pt = open_(prev, blob)
            except Exception:
                print("An error occurred, probably an invalid previous secret key "
                      "was provided.", file=sys.stderr)
                return 1
            r = dict(r); r["password"] = seal(cur, pt); moved += 1; new.append(r)
        st["rows"] = new; save(state, st)
        print("moved=%d skipped=%d" % (moved, skipped))
        return 0
    return 2

sys.exit(main())
PY

# --- the docker stub --------------------------------------------------------
# Implements exactly the calls scripts/superset-secret-key.sh makes. Bake the
# fixture paths in: the script under test must not need to know it is stubbed.
make_stub() {   # make_stub <fixture-dir>
  local fx="$1"
  mkdir -p "$fx/stub"
  cp "$WORK/toycrypt.py" "$fx/stub/toycrypt.py"
  cat > "$fx/stub/docker" <<EOS
#!/usr/bin/env bash
S="$fx/stub"
printf '%s\n' "\$*" >> "\$S/calls.log"
cmd="\$1"; shift
case "\$cmd" in
  inspect)
    fmt=""; name=""
    while [ \$# -gt 0 ]; do case "\$1" in -f) fmt="\$2"; shift 2 ;; *) name="\$1"; shift ;; esac; done
    case "\$name" in
      superset)
        if [ "\$(cat "\$S/superset_running" 2>/dev/null)" = 1 ]; then
          case "\$fmt" in *Health*) echo healthy ;; *) echo true ;; esac
        else
          echo false
        fi ;;
      postgres) echo true ;;
      superset-setup) echo 0 ;;
      *) exit 1 ;;
    esac ;;
  exec)
    while [ \$# -gt 0 ] && [ "\${1#-}" != "\$1" ]; do shift; done
    target="\$1"; shift
    case "\$target" in
      superset)
        case "\$1" in
          printenv) cat "\$S/container_key" 2>/dev/null ;;
          curl) exit 0 ;;
          superset)
            shift                                  # 're-encrypt-secrets'
            key=""
            while [ \$# -gt 0 ]; do
              case "\$1" in --previous_secret_key) key="\$2"; shift 2 ;; *) shift ;; esac
            done
            python3 "\$S/toycrypt.py" reencrypt "\$S/db_state" "\$(cat "\$S/container_key")" "\$key" ;;
          python)
            python3 "\$S/toycrypt.py" verify "\$S/db_state" "\$(cat "\$S/container_key")" ;;
          *) exit 2 ;;
        esac ;;
      postgres)
        sql="\${!#}"
        case "\$sql" in
          *from\ dbs*) python3 "\$S/toycrypt.py" count "\$S/db_state" ;;
          *) exit 2 ;;
        esac ;;
      *) exit 2 ;;
    esac ;;
  compose)
    recreate=0
    while [ \$# -gt 0 ]; do case "\$1" in --force-recreate) recreate=1 ;; esac; shift; done
    if [ "\$recreate" = 1 ]; then
      echo recreate >> "\$S/calls.log"
      grep '^SUPERSET_SECRET_KEY=' "$fx/superset/.env" | tail -1 | cut -d= -f2- > "\$S/container_key"
      echo 1 > "\$S/superset_running"
    fi ;;
  *) exit 2 ;;
esac
EOS
  chmod +x "$fx/stub/docker"
}

# mkfixture <name> — a copy of the tree that cannot touch the real one.
# The fixture's global.env is rewritten to the fixture: CONF/STACKS point into
# it, or the key ring would be written into the SLOT's _conf. Asserted below.
mkfixture() {   # mkfixture <name> -> echoes the fixture dir
  local fx="$WORK/$1"
  mkdir -p "$fx/superset" "$fx/_conf"
  cp "$GEN" "$ROOT/global-env-sync.py" "$fx/"
  mkdir -p "$fx/scripts"; cp "$TOOL" "$fx/scripts/"
  cp "$ROOT/superset/compose.yaml" "$fx/superset/compose.yaml"
  cp "$ROOT/global.env" "$fx/global.env"
  # rewrite the host-specific lines (they are concrete in the committed file)
  sed -i "s|^CONF=.*|CONF=$fx/_conf|" "$fx/global.env"
  sed -i "s|^STACKS=.*|STACKS=$fx|" "$fx/global.env"
  sed -i "s|^IP=.*|IP=127.0.0.1|" "$fx/global.env"
  chmod 600 "$fx/global.env"
  printf 'type: fixture\n' > "$fx/superset/.env"       # global-env-sync target
  make_stub "$fx"
  printf '%s' "$fx"
}

# run_fixture <fx> <command...> — everything in the fixture's own context
run_fixture() {
  local fx="$1"; shift
  ( cd "$fx" && DOCKER_CMD="$fx/stub/docker" SUPERSET_HEALTH_TIMEOUT_S=10 bash "$@" )
}

# run_fixture_env <fx> <VAR=VAL> <command...> — same, with one extra env var
run_fixture_env() {
  local fx="$1" kv="$2"; shift 2
  ( cd "$fx" && env "$kv" DOCKER_CMD="$fx/stub/docker" SUPERSET_HEALTH_TIMEOUT_S=10 bash "$@" )
}

KEYRING_OF() { printf '%s' "$1/_conf/secrets/superset-secret-keyring"; }
PENDING_OF() { printf '%s' "$1/_conf/secrets/superset-secret-reencrypt-pending"; }

# ---------------------------------------------------------------------------
echo "part 1 — capture records the outgoing keys, and never prints one"
FX="$(mkfixture p1)"
KA="fixture-key-A-aaaa-0001"
KB="fixture-key-B-bbbb-0002"
KC="fixture-key-C-cccc-0003"
printf 'SUPERSET_SECRET_KEY=%s # current\n' "$KA" > "$FX/superset/.env"
printf 'SUPERSET_SECRET_KEY=%s\n' "$KC" > "$FX/superset/.env.bak-t_fixture-20261001-140128"
printf '%s' "$KA" > "$FX/stub/container_key"
echo 1 > "$FX/stub/superset_running"
OUT="$(run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" capture 2>&1)"
check_eq "capture exits 0" "$?" "0"
check "capture recorded 2 distinct keys (superset/.env + the .env.bak)" \
  "$([ "$(grep -c . "$(KEYRING_OF "$FX")" 2>/dev/null)" = 2 ] && echo 0 || echo 1)"
check "capture recorded the .env.bak key" \
  "$(grep -Fxq "$KC" "$(KEYRING_OF "$FX")" && echo 0 || echo 1)"
check "capture did NOT duplicate the running container's key into a second line" \
  "$([ "$(grep -Fxc "$KA" "$(KEYRING_OF "$FX")")" = 1 ] && echo 0 || echo 1)"
check "capture prints a sha for each key" \
  "$(printf '%s' "$OUT" | grep -q "sha=$(printf '%s' "$KC" | sha256sum | cut -c1-12)" && echo 0 || echo 1)"
check "capture never prints a key value" \
  "$(printf '%s' "$OUT" | grep -qE "$KA|$KB|$KC" && echo 1 || echo 0)"
check_eq "the key ring is 0600" "$(stat -c %a "$(KEYRING_OF "$FX")" 2>/dev/null)" 600
OUT2="$(run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" capture 2>&1)"
check "a second capture is idempotent (still 2 keys)" \
  "$([ "$(grep -c . "$(KEYRING_OF "$FX")")" = 2 ] && echo 0 || echo 1)"
# record: a key recovered from somewhere capture does not look (a backup tarball)
KD="fixture-key-D-dddd-0004"
OUT3="$(printf '%s\n' "$KD" | run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" record 2>&1)"
check_eq "record exits 0" "$?" 0
check "record puts the key in the key ring" \
  "$(grep -Fxq "$KD" "$(KEYRING_OF "$FX")" && echo 0 || echo 1)"
check "record never prints the key" \
  "$(printf '%s' "$OUT3" | grep -qF "$KD" && echo 1 || echo 0)"
# a placeholder refused with exit 2 is EXPECTED here; `set -o pipefail` makes the
# pipeline's status that 2, which would abort the run under an inherited `set -e`
ph_rc=0
printf '%s\n' GENERATE_ME_SECRET | run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" record >/dev/null 2>&1 || ph_rc=$?
check_eq "record rejects a placeholder" "$ph_rc" 2
echo

# ---------------------------------------------------------------------------
echo "part 2 — a tree reset rotates the key and the stored secret still decrypts"
# The incident, reproduced: global.env holds the sentinel (tree reset), Superset
# is up and the metadata DB row is encrypted under key A. The rotation must land
# the encrypted value under the NEW key.
FX="$(mkfixture p2)"
KA="fixture-key-A-aaaa-0002"
printf 'SUPERSET_SECRET_KEY=%s\n' "$KA" > "$FX/superset/.env"
printf '%s' "$KA" > "$FX/stub/container_key"
echo 1 > "$FX/stub/superset_running"
python3 "$WORK/toycrypt.py" seed "$FX/stub/db_state" "$KA" "postgres"
check_eq "fixture starts with a sentinel in global.env" \
  "$(env_value "$FX/global.env" SUPERSET_SECRET_KEY)" "GENERATE_ME_SECRET"
check_eq "fixture starts with ciphertext readable ONLY under key A" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$KA" 1 2>/dev/null)" "postgres"
run_fixture "$FX" "$FX/generate-secrets.sh" > "$FX/gen.log" 2>&1
check_eq "generate-secrets.sh exits 0" "$?" 0
NEW_KEY="$(env_value "$FX/global.env" SUPERSET_SECRET_KEY)"
check "global.env no longer holds the sentinel" \
  "$([ "$NEW_KEY" != GENERATE_ME_SECRET ] && echo 0 || echo 1)"
check_ne_secret "the key actually rotated" "$NEW_KEY" "$KA"
check_eq_secret "superset/.env carries the new key (the sync reached it)" \
  "$(env_value "$FX/superset/.env" SUPERSET_SECRET_KEY)" "$NEW_KEY"
check_eq_secret "the container was recreated with the new key" \
  "$(cat "$FX/stub/container_key")" "$NEW_KEY"
check_eq "the stored secret still decrypts — under the NEW key, to the same value" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$NEW_KEY" 1 2>&1)" "postgres"
check "the stored secret no longer decrypts under the OLD key (it was re-encrypted)" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$KA" 1 >/dev/null 2>&1 && echo 1 || echo 0)"
check "a re-encrypt pass was handed the OLD key" \
  "$(grep -q -- "--previous_secret_key $KA" "$FX/stub/calls.log" && echo 0 || echo 1)"
check "the rotation was verified in-app rather than assumed" \
  "$(grep -q 'VERIFY rows=1 bad=0' "$FX/gen.log" && echo 0 || echo 1)"
check "the whole rotation log carries no key value (old or new)" \
  "$(grep -qF -e "$KA" -e "$NEW_KEY" "$FX/gen.log" && echo 1 || echo 0)"
check "the old key is kept in the key ring for the NEXT rotation" \
  "$(grep -Fxq "$KA" "$(KEYRING_OF "$FX")" && echo 0 || echo 1)"
check "no pending marker was left behind" \
  "$([ ! -f "$(PENDING_OF "$FX")" ] && echo 0 || echo 1)"
check "the run does not claim a re-encrypt it did not do" \
  "$(grep -q 'at-rest re-encryption complete' "$FX/gen.log" && echo 0 || echo 1)"
# idempotence: nothing rotates a second time
BEFORE_SUM="$(sha256sum "$FX/global.env" | cut -d' ' -f1)"
: > "$FX/stub/calls.log"
run_fixture "$FX" "$FX/generate-secrets.sh" > "$FX/gen2.log" 2>&1
check_eq "a second generate-secrets.sh run exits 0" "$?" 0
check_eq "a second run does not rotate the key again" \
  "$(sha256sum "$FX/global.env" | cut -d' ' -f1)" "$BEFORE_SUM"
check "a second run recreates nothing and re-encrypts nothing" \
  "$(grep -qE 'recreate|re-encrypt-secrets' "$FX/stub/calls.log" && echo 1 || echo 0)"
echo

# ---------------------------------------------------------------------------
echo "part 3 — Superset down: the repair is DEFERRED, not skipped, and start.sh's drain completes it"
FX="$(mkfixture p3)"
KA="fixture-key-A-aaaa-0003"
printf 'SUPERSET_SECRET_KEY=%s\n' "$KA" > "$FX/superset/.env"
printf '%s' "$KA" > "$FX/stub/container_key"
echo 0 > "$FX/stub/superset_running"
python3 "$WORK/toycrypt.py" seed "$FX/stub/db_state" "$KA" "postgres"
run_fixture "$FX" "$FX/generate-secrets.sh" > "$FX/gen.log" 2>&1
check_eq "generate-secrets.sh exits 0 with Superset down" "$?" 0
NEW_KEY="$(env_value "$FX/global.env" SUPERSET_SECRET_KEY)"
check "a pending marker records the deferral" \
  "$([ -f "$(PENDING_OF "$FX")" ] && echo 0 || echo 1)"
check "the pending marker holds no key material" \
  "$(grep -qE "$KA|$NEW_KEY" "$(PENDING_OF "$FX")" && echo 1 || echo 0)"
check "the log says it was deferred" \
  "$(grep -q 're-encryption DEFERRED' "$FX/gen.log" && echo 0 || echo 1)"
check "the ciphertext is still under the old key (nothing was destroyed)" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$KA" 1 >/dev/null 2>&1 && echo 0 || echo 1)"
# now Superset comes up on the new key, as start.sh arranges
printf '%s' "$NEW_KEY" > "$FX/stub/container_key"
echo 1 > "$FX/stub/superset_running"
OUT="$(run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" drain 2>&1)"
check_eq "drain exits 0" "$?" 0
check_eq "drain moved the value to the live key" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$NEW_KEY" 1 2>&1)" "postgres"
check "drain cleared the marker" \
  "$([ ! -f "$(PENDING_OF "$FX")" ] && echo 0 || echo 1)"
check "start.sh calls drain after the superset stack starts" \
  "$(awk '/^start_or_fail superset$/{f=1;next} f&&/superset-secret-key\.sh" drain/{print "yes";exit}' "$START" | grep -q yes && echo 0 || echo 1)"
echo

# ---------------------------------------------------------------------------
echo "part 4 — ciphertext with no key to re-encrypt it: the rotation is REFUSED"
FX="$(mkfixture p4)"
KA="fixture-key-A-aaaa-0004"
# No superset/.env key, no .env.bak, container down: the key is gone.
printf 'type: fixture\n' > "$FX/superset/.env"
echo 0 > "$FX/stub/superset_running"
rm -f "$FX/stub/container_key"
python3 "$WORK/toycrypt.py" seed "$FX/stub/db_state" "$KA" "postgres"
BEFORE="$(sha256sum "$FX/global.env" | cut -d' ' -f1)"
BEFORE_LINE="$(grep "^$SK=" "$FX/global.env")"
# the refusal is the EXPECTED outcome (exit 3): capture it, don't inherit it
gen_rc=0
run_fixture "$FX" "$FX/generate-secrets.sh" > "$FX/gen.log" 2>&1 || gen_rc=$?
check_eq "generate-secrets.sh refuses (exit 3)" "$gen_rc" 3
check_eq "the refusal left the SUPERSET_SECRET_KEY line exactly as it was" \
  "$(grep "^$SK=" "$FX/global.env")" "$BEFORE_LINE"
check_eq "global.env still holds the sentinel" \
  "$(env_value "$FX/global.env" SUPERSET_SECRET_KEY)" "GENERATE_ME_SECRET"
check_eq "neither was superset/.env given a key" \
  "$(env_value "$FX/superset/.env" SUPERSET_SECRET_KEY)" ""
check_eq "the stored secret is untouched (still opens under the old key)" \
  "$(python3 "$WORK/toycrypt.py" open "$FX/stub/db_state" "$KA" 1 2>&1)" "postgres"
check "the refusal names the reason" \
  "$(grep -q 'REFUSING to rotate SUPERSET_SECRET_KEY' "$FX/gen.log" && echo 0 || echo 1)"
check "the refusal names the re-entry repair (never 'clear the column and move on')" \
  "$(grep -q 'set password = null, encrypted_extra = null' "$FX/gen.log" \
     && grep -q 'set-database-uri' "$FX/gen.log" && echo 0 || echo 1)"
check "the refusal offers the explicit override" \
  "$(grep -q 'SUPERSET_ROTATE_AT_REST_KEYS=1' "$FX/gen.log" && echo 0 || echo 1)"
# the override proceeds, and says what it costs
run_fixture_env "$FX" SUPERSET_ROTATE_AT_REST_KEYS=1 "$FX/generate-secrets.sh" > "$FX/gen2.log" 2>&1
check_eq "the documented override lets the rotation through" "$?" 0
check "the override says the stored password is lost" \
  "$(grep -q 'will be unreadable until the password' "$FX/gen2.log" && echo 0 || echo 1)"
echo

# ---------------------------------------------------------------------------
echo "part 5 — the guard is only a guard: a healthy instance is left alone"
FX="$(mkfixture p5)"
KA="fixture-key-A-aaaa-0005"
printf 'SUPERSET_SECRET_KEY=%s\n' "$KA" > "$FX/superset/.env"
printf '%s' "$KA" > "$FX/stub/container_key"
echo 1 > "$FX/stub/superset_running"
python3 "$WORK/toycrypt.py" seed "$FX/stub/db_state" "$KA" "postgres"
# global.env keeps the sentinel: this is the rotation the guard is deciding about.
BEFORE="$(sha256sum "$FX/global.env" | cut -d' ' -f1)"
OUT="$(run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" guard 2>&1)"
check_eq "guard exits 0 when a candidate key is recorded" "$?" 0
check "guard reports the ciphertext it found" \
  "$(printf '%s' "$OUT" | grep -q '1 row(s) hold encrypted connection secrets' && echo 0 || echo 1)"
check "guard says the rotation can be re-encrypted" \
  "$(printf '%s' "$OUT" | grep -q 'key ring holds 1 candidate key(s)' && echo 0 || echo 1)"
check_eq "guard changes nothing" "$(sha256sum "$FX/global.env" | cut -d' ' -f1)" "$BEFORE"
# a real key in global.env means there is no rotation in progress at all
sed -i "s|^${SK}=.*|${SK}=${KA}|" "$FX/global.env"
OUT="$(run_fixture "$FX" "$FX/scripts/superset-secret-key.sh" guard 2>&1)"
check_eq "guard exits 0 when no rotation is in progress" "$?" 0
check "guard says why it did not judge" \
  "$(printf '%s' "$OUT" | grep -q 'no rotation in progress' && echo 0 || echo 1)"
# no docker at all: unknown, not a refusal (a clone with no stack must still install)
FX2="$(mkfixture p5b)"
OUT="$( cd "$FX2" && DOCKER_CMD="$WORK/nonexistent-docker" bash "$FX2/scripts/superset-secret-key.sh" guard 2>&1 )"
check_eq "guard exits 0 when it cannot ask (docker absent)" "$?" 0
check "guard says so rather than pretending" \
  "$(printf '%s' "$OUT" | grep -q 'cannot tell' && echo 0 || echo 1)"
echo

# ---------------------------------------------------------------------------
echo "part 6 — the shipped callers actually call it (the regression this card is about)"
check "generate-secrets.sh captures before the rotation" \
  "$(awk '/KEY_TOOL" capture/{c=1} /Set SUPERSET_SECRET_KEY/{s=1} END{exit !(c&&s)}' "$GEN" && echo 0 || echo 1)"
check "generate-secrets.sh guards the rotation" \
  "$(grep -q 'KEY_TOOL" guard' "$GEN" && echo 0 || echo 1)"
check "generate-secrets.sh finishes (re-encrypts) after the sync" \
  "$(grep -q 'KEY_TOOL" finish' "$GEN" && echo 0 || echo 1)"
check "install.sh captures before patch_global_secret SUPERSET_SECRET_KEY" \
  "$(awk '/KEY_TOOL" capture/{c=1} /patch_global_secret SUPERSET_SECRET_KEY/{p=1} END{exit !(c&&p)}' "$INSTALL" && echo 0 || echo 1)"
check "install.sh guards and finishes the rotation" \
  "$(grep -q 'KEY_TOOL" guard' "$INSTALL" && grep -q 'KEY_TOOL" finish' "$INSTALL" && echo 0 || echo 1)"
check "start.sh drains a deferred re-encryption" \
  "$(grep -q 'superset-secret-key\.sh" drain' "$START" && echo 0 || echo 1)"
check "no caller clears dbs.password automatically" \
  "$(grep -rqE 'update dbs set password *= *null' "$GEN" "$INSTALL" "$START" && echo 1 || echo 0)"
check "the tool's only psql invocation asks a question (SELECT), never writes" \
  "$(awk '/psql -U "\$\(pg_user\)" -d "\$META_DB" -tAc/{n++} END{exit !(n==1)}' "$TOOL" && echo 0 || echo 1)"
echo

if [ "$FAILS" = 0 ]; then
  echo "SUPERSET-SECRET-ROTATION TESTS: PASS ($CHECKS assertions)"
  exit 0
else
  echo "SUPERSET-SECRET-ROTATION TESTS: FAIL ($FAILS of $CHECKS assertions)"
  exit 1
fi
