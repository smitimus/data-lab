#!/usr/bin/env bash
# Guard tests for the env-level secret bootstrap (t_96c6176d).
#
# WHAT THIS PINS
# --------------
# Chris, 2026-12-20: a brand-new user's environment, at create or reset, must
# start with per-env generated secrets — the at-rest keys AND the service
# passwords alike — instead of the tracked template's defaults or a manual
# reset afterwards.
#
#   * `generate-secrets.sh --rotate-all` is the mechanism: it mints a fresh
#     value for EVERY secret class whatever global.env holds now.
#   * Its live-host guard is the rule from t_c575890b: REFUSE (exit 3, nothing
#     written) when stored state exists that the rotation would orphan — an
#     initialised Postgres cluster, Dockhand's DB, Marmot's cluster or
#     CloudBeaver's workspace — and REFUSE when the source-database data dir
#     survived the wipe while VERISIM_POSTGRES_PASSWORD is still a published
#     default. A surviving source cluster whose password is already per-host is
#     KEPT (rotating the file would lock every consumer out of that role).
#   * `init.sh` is the environment bootstrap: on a genuinely fresh _conf/ and on
#     an `--wipe` reset it runs `--rotate-all` itself (before seed_conf, so the
#     CloudBeaver datasource render carries the NEW passwords). A run that keeps
#     an existing _conf/ (`--no-wipe`, a non-TTY prompt, --seed-only) never
#     rotates anything.
#
# Every case runs offline in a throwaway copy of the tree; nothing in the repo
# is written. Values are never printed — a mismatch is `len=… sha256=…`.
#
#   bash e2e-testing/test-secret-bootstrap.sh [tree]   (default: repo root)
set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
TREE=${1:-$(cd "$HERE/.." && pwd)}
TREE=$(cd "$TREE" && pwd)
GEN="$TREE/generate-secrets.sh"
INIT="$TREE/init.sh"
SYNC="$TREE/global-env-sync.py"
KEYTOOL="$TREE/scripts/superset-secret-key.sh"
GLOBAL="$TREE/global.env"
for f in "$GEN" "$INIT" "$SYNC" "$KEYTOOL" "$GLOBAL"; do
  [ -f "$f" ] || { echo "test-secret-bootstrap: missing $f" >&2; exit 2; }
done

WORK=$(mktemp -d "${TMPDIR:-/tmp}/secret-bootstrap.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

PASS=0
FAIL=0
ok()   { echo "  ok   $*"; PASS=$((PASS + 1)); }
bad()  { echo "  BAD  $*"; FAIL=$((FAIL + 1)); }
is()   { # is LABEL GOT WANT
  if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (got '$2', want '$3')"; fi
}
redact() { printf 'len=%s sha256=%s' \
  "$(printf '%s' "$1" | wc -c | tr -d ' ')" \
  "$(printf '%s' "$1" | sha256sum | cut -c1-16)"; }
is_s() { # is_s LABEL GOT WANT — never prints the value
  if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (got $(redact "$2"), want $(redact "$3"))"; fi
}
has()   { # has LABEL NEEDLE HAYSTACK
  if grep -qF -- "$2" <<<"$3"; then ok "$1"; else bad "$1 (missing '$2')"; fi
}
lacks() { # lacks LABEL NEEDLE HAYSTACK
  if grep -qF -- "$2" <<<"$3"; then bad "$1 (has '$2')"; else ok "$1"; fi
}

SECRET_KEYS_SHARED="AIRFLOW_SECRET_KEY AIRFLOW_JWT_SECRET SUPERSET_SECRET_KEY"
AT_REST_KEYS="AIRFLOW_FERNET_KEY ENCRYPTION_KEY"
CONSOLE_ALIASES="CB_ADMIN_PASSWORD AIRFLOW_WWW_USER_PASSWORD SUPERSET_ADMIN_PASSWORD MARMOT_ADMIN_PASSWORD"
ROTATE_KEYS="$SECRET_KEYS_SHARED $AT_REST_KEYS CONSOLE_PASSWORD $CONSOLE_ALIASES VERISIM_POSTGRES_PASSWORD MARMOT_DB_PASSWORD MARMOT_ENCRYPTION_KEY MARMOT_READER_PASSWORD POSTGRES_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY"
SERVICES="airflow superset cloudbeaver dockhand marmot objectstore postgres verisim-grocery verisim-support"
SENT_SWEEP="GENERATE_ME_ YOUR_"

val() { sed -n "s/^$2=//p" "$1" | head -1 | sed -E 's/[[:space:]]+#.*$//; s/[[:space:]]+$//'; }
b64txt() { printf '%s' "$1" | tr '_-' '/+' | base64 -d 2>/dev/null | tr -d '\000'; }
b64len() { printf '%s' "$1" | tr '_-' '/+' | base64 -d 2>/dev/null | wc -c | tr -d ' '; }
mode_of() { stat -c %a "$1" 2>/dev/null || stat -f %Lp "$1" 2>/dev/null; }
sha_of() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }

# make_tree <name> — a fresh-clone fixture: the shipped generator, sync, key tool
# and global.env pointed at itself, with the service templates copied as .env
# (no _conf/ runtime data at all).
make_tree() {
  local d="$WORK/$1" svc
  mkdir -p "$d/scripts"
  cp "$GEN" "$SYNC" "$GLOBAL" "$d/"
  cp "$KEYTOOL" "$d/scripts/"
  chmod +x "$d/generate-secrets.sh"
  for svc in $SERVICES; do
    mkdir -p "$d/$svc"
    printf 'services: {}\n' > "$d/$svc/compose.yaml"
    cp "$TREE/$svc/.env.example" "$d/$svc/.env.example"
    cp "$d/$svc/.env.example" "$d/$svc/.env"
  done
  sed -i "s|^CONF=.*|CONF=$d/_conf|; s|^STACKS=.*|STACKS=$d|" "$d/global.env"
  chmod 600 "$d/global.env"
  printf '%s' "$d"
}

# make_init_tree <name> — the make_tree fixture plus what a real init.sh run
# copies into _conf/ (the superset seed files, the reporting registry, the
# CloudBeaver datasource seed, homepage config, a TLS-cert stub).
make_init_tree() {
  local d="$WORK/$1" svc
  mkdir -p "$d/scripts" "$d/reporting" "$d/homepage/config" \
           "$d/postgres" "$d/cloudbeaver/seed"
  cp "$INIT" "$GEN" "$SYNC" "$GLOBAL" "$d/"
  cp "$KEYTOOL" "$d/scripts/"
  chmod +x "$d/init.sh" "$d/generate-secrets.sh"
  for svc in $SERVICES; do
    mkdir -p "$d/$svc"
    printf 'services: {}\n' > "$d/$svc/compose.yaml"
    cp "$TREE/$svc/.env.example" "$d/$svc/.env.example"
    cp "$d/$svc/.env.example" "$d/$svc/.env"
  done
  cp "$TREE"/superset/*.py "$d/superset/"
  cp "$TREE/reporting/registry.yml" "$d/reporting/"
  cp -a "$TREE/cloudbeaver/seed/." "$d/cloudbeaver/seed/"
  cp -a "$TREE/homepage/config/." "$d/homepage/config/"
  printf '#!/usr/bin/env bash\nexit 0\n' > "$d/postgres/generate-tls-certs.sh"
  chmod +x "$d/postgres/generate-tls-certs.sh"
  sed -i "s|^CONF=.*|CONF=$d/_conf|; s|^STACKS=.*|STACKS=$d|" "$d/global.env"
  chmod 600 "$d/global.env"
  printf '%s' "$d"
}

# check_secret_set LABEL FILE — every secret class is a concrete per-env value:
# no sentinel / placeholder, no shipped-default at-rest key, no published
# password, sane format and the aliases equal the universal console password.
check_secret_set() {
  local label=$1 f=$2 k v off="" pub="" fernet enc
  for k in $ROTATE_KEYS; do
    v=$(val "$f" "$k")
    case "$v" in
      ''|GENERATE_ME_*|YOUR_*) off="$off $k" ;;
    esac
  done
  is "$label: no secret key is empty or a sentinel" "$off" ""
  fernet=$(b64txt "$(val "$f" AIRFLOW_FERNET_KEY)")
  enc=$(b64txt "$(val "$f" ENCRYPTION_KEY)")
  case "$fernet" in
    data-lab-shipped-default-key-*) bad "$label: AIRFLOW_FERNET_KEY decodes to the shipped-default dummy" ;;
    *) ok "$label: AIRFLOW_FERNET_KEY is a per-env key (not the shipped dummy)" ;;
  esac
  case "$enc" in
    data-lab-shipped-default-key-*) bad "$label: ENCRYPTION_KEY decodes to the shipped-default dummy" ;;
    *) ok "$label: ENCRYPTION_KEY is a per-env key (not the shipped dummy)" ;;
  esac
  [ "$(val "$f" POSTGRES_PASSWORD)" = postgres ] && pub="$pub POSTGRES_PASSWORD"
  [ "$(val "$f" AIRFLOW_WWW_USER_PASSWORD)" = admin ] && pub="$pub AIRFLOW_WWW_USER_PASSWORD"
  [ "$(val "$f" SUPERSET_ADMIN_PASSWORD)" = admin ] && pub="$pub SUPERSET_ADMIN_PASSWORD"
  [ "$(val "$f" CB_ADMIN_PASSWORD)" = admin ] && pub="$pub CB_ADMIN_PASSWORD"
  [ "$(val "$f" S3_ACCESS_KEY)" = admin ] && pub="$pub S3_ACCESS_KEY"
  [ "$(val "$f" S3_SECRET_KEY)" = adminadmin ] && pub="$pub S3_SECRET_KEY"
  [ "$(val "$f" VERISIM_POSTGRES_PASSWORD)" = verisim ] && pub="$pub VERISIM_POSTGRES_PASSWORD"
  is "$label: no published-default credential on its own key" "$pub" ""
  is "$label: AIRFLOW_FERNET_KEY is 44 chars" "$(printf '%s' "$(val "$f" AIRFLOW_FERNET_KEY)" | wc -c | tr -d ' ')" 44
  is "$label: AIRFLOW_FERNET_KEY decodes to 32 bytes" "$(b64len "$(val "$f" AIRFLOW_FERNET_KEY)")" 32
  is "$label: ENCRYPTION_KEY decodes to 32 bytes" "$(b64len "$(val "$f" ENCRYPTION_KEY)")" 32
  is "$label: MARMOT_ENCRYPTION_KEY decodes to 32 bytes" "$(b64len "$(val "$f" MARMOT_ENCRYPTION_KEY)")" 32
  [ "$(val "$f" POSTGRES_PASSWORD | wc -c | tr -d ' ')" -ge 16 ] \
    && ok "$label: POSTGRES_PASSWORD clears its 16-char floor" \
    || bad "$label: POSTGRES_PASSWORD is shorter than 16 chars"
  [ "$(val "$f" S3_SECRET_KEY | wc -c | tr -d ' ')" -ge 8 ] \
    && ok "$label: S3_SECRET_KEY clears the 8-char floor" \
    || bad "$label: S3_SECRET_KEY below the 8-char floor"
  local shared console
  shared=$(val "$f" AIRFLOW_SECRET_KEY)
  is_s "$label: AIRFLOW_JWT_SECRET shares the session secret" "$(val "$f" AIRFLOW_JWT_SECRET)" "$shared"
  is_s "$label: SUPERSET_SECRET_KEY shares the session secret" "$(val "$f" SUPERSET_SECRET_KEY)" "$shared"
  console=$(val "$f" CONSOLE_PASSWORD)
  is "$label: CONSOLE_PASSWORD is 32 chars" "$(printf '%s' "$console" | wc -c | tr -d ' ')" 32
  local alias_off=""
  for k in $CONSOLE_ALIASES; do
    [ "$(val "$f" "$k")" = "$console" ] || alias_off="$alias_off $k"
  done
  is "$label: console aliases equal CONSOLE_PASSWORD" "$alias_off" ""
  [ "$(val "$f" VERISIM_POSTGRES_PASSWORD)" != "$console" ] \
    && ok "$label: VERISIM_POSTGRES_PASSWORD stays distinct from CONSOLE_PASSWORD" \
    || bad "$label: VERISIM_POSTGRES_PASSWORD equals CONSOLE_PASSWORD"
  is "$label: CB_ADMIN_NAME is the documented admin name" "$(val "$f" CB_ADMIN_NAME)" "admin"
}

# snapshot_values FILE -> lines "KEY VALUE" for ROTATE_KEYS (kept in a var, never
# printed: only compared).
snapshot_values() {
  local f=$1 k
  for k in $ROTATE_KEYS; do printf '%s\t%s\n' "$k" "$(val "$f" "$k")"; done
}

# changed_keys SNAPSHOT FILE -> space-separated keys whose value differs
changed_keys() {
  local snap=$1 f=$2 k old new out=""
  while IFS=$'\t' read -r k old; do
    new=$(val "$f" "$k")
    [ "$new" != "$old" ] && out="$out $k"
  done <<<"$snap"
  printf '%s' "$out" | sed 's/^ //'
}

echo "=== 1. options"
if help_out=$(cd "$TREE" && bash generate-secrets.sh --help 2>&1); then
  has "--help documents --rotate-all" "--rotate-all" "$help_out"
else
  bad "--help exited non-zero"
fi
if (cd "$TREE" && bash generate-secrets.sh --no-rotate --rotate-all >/dev/null 2>&1); then
  bad "conflicting --no-rotate + --rotate-all exited 0"
else
  rc=$?
  is "conflicting --no-rotate + --rotate-all exits 2" "$rc" 2
fi
if (cd "$TREE" && bash generate-secrets.sh --bogus-flag >/dev/null 2>&1); then
  bad "unknown flag exited 0"
else
  rc=$?
  is "unknown flag exits 2" "$rc" 2
fi

echo
echo "=== 2. --rotate-all on a genuinely fresh tree mints every secret class"
F1=$(make_tree fresh)
TEMPLATE_CONSOLE=$(val "$GLOBAL" CONSOLE_PASSWORD)
TEMPLATE_FERNET=$(b64txt "$(val "$GLOBAL" AIRFLOW_FERNET_KEY)")
if (cd "$F1" && bash generate-secrets.sh --rotate-all) >"$F1/run1.log" 2>&1; then
  ok "--rotate-all exits 0 on a fresh tree"
else
  bad "--rotate-all exited non-zero on a fresh tree"
fi
check_secret_set "fresh" "$F1/global.env"
# The key tool's deferred marker is for a LIVE Superset whose key moved; a
# rotate-all proved no metadata DB exists, so it must not leave one that would
# make start.sh's drain wait for a brand-new Superset.
[ -e "$F1/_conf/secrets/superset-secret-reencrypt-pending" ] \
  && bad "fresh: rotate-all left a re-encrypt pending marker (no metadata DB exists)" \
  || ok "fresh: rotate-all leaves no SUPERSET re-encrypt pending marker"
is "fresh: global.env is left 0600" "$(mode_of "$F1/global.env")" 600
has "fresh: the log reports the rotate-all summary" "rotate-all complete" "$(cat "$F1/run1.log")"
# The template's own console password was GENERATE_ME_SECRET: a fresh run must
# have moved it off the sentinel (part 1 asserts that too; this is the direct check).
[ "$(val "$F1/global.env" CONSOLE_PASSWORD)" != "$TEMPLATE_CONSOLE" ] \
  && ok "fresh: CONSOLE_PASSWORD moved off the template sentinel" \
  || bad "fresh: CONSOLE_PASSWORD is still the template sentinel"
[ "$(val "$F1/global.env" AIRFLOW_FERNET_KEY)" != "$(val "$GLOBAL" AIRFLOW_FERNET_KEY)" ] \
  && ok "fresh: AIRFLOW_FERNET_KEY moved off the shipped default line" \
  || bad "fresh: AIRFLOW_FERNET_KEY is still the shipped default line"
[ "$(b64txt "$(val "$F1/global.env" AIRFLOW_FERNET_KEY)")" != "$TEMPLATE_FERNET" ] \
  && ok "fresh: AIRFLOW_FERNET_KEY decodes to a different key" \
  || bad "fresh: AIRFLOW_FERNET_KEY decodes to the same key"
# The sync carried the new set into every service .env (global-env-sync.py).
SYNC_BAD=""
for svc in $SERVICES; do
  [ "$(val "$F1/$svc/.env" POSTGRES_PASSWORD)" = "$(val "$F1/global.env" POSTGRES_PASSWORD)" ] || SYNC_BAD="$SYNC_BAD $svc:POSTGRES_PASSWORD"
  [ "$(val "$F1/$svc/.env" AIRFLOW_WWW_USER_PASSWORD)" = "$(val "$F1/global.env" AIRFLOW_WWW_USER_PASSWORD)" ] || SYNC_BAD="$SYNC_BAD $svc:AIRFLOW_WWW_USER_PASSWORD"
  [ "$(val "$F1/$svc/.env" AIRFLOW_FERNET_KEY)" = "$(val "$F1/global.env" AIRFLOW_FERNET_KEY)" ] || SYNC_BAD="$SYNC_BAD $svc:AIRFLOW_FERNET_KEY"
  [ "$(val "$F1/$svc/.env" ENCRYPTION_KEY)" = "$(val "$F1/global.env" ENCRYPTION_KEY)" ] || SYNC_BAD="$SYNC_BAD $svc:ENCRYPTION_KEY"
done
is "fresh: every service .env carries the rotated set (sync)" "$SYNC_BAD" ""

echo
echo "=== 3. a second --rotate-all rotates again (not a fill-only pass)"
SNAP1=$(snapshot_values "$F1/global.env")
if (cd "$F1" && bash generate-secrets.sh --rotate-all) >"$F1/run2.log" 2>&1; then
  ok "second --rotate-all exits 0"
else
  bad "second --rotate-all exited non-zero"
fi
CHANGED=$(changed_keys "$SNAP1" "$F1/global.env")
UNCHANGED=""
for k in $ROTATE_KEYS; do
  case " $CHANGED " in *" $k "*) ;; *) UNCHANGED="$UNCHANGED $k" ;; esac
done
is "second --rotate-all changes every one of the 16 secret classes" "$UNCHANGED" ""
check_secret_set "rotate2" "$F1/global.env"

echo
echo "=== 4. live-host guard: stored state makes --rotate-all refuse (exit 3, nothing written)"
guard_case() { # guard_case LABEL MARKER_PATH...
  local label=$1; shift
  local d m before rc
  d=$(make_tree "guard-$label")
  for m in "$@"; do
    mkdir -p "$(dirname "$d/$m")"
    printf 'fixture-state\n' > "$d/$m"
  done
  before=$(sha_of "$d/global.env")
  if (cd "$d" && bash generate-secrets.sh --rotate-all) >"$d/guard.log" 2>&1; then
    rc=0
  else
    rc=$?
  fi
  is "$label: --rotate-all refuses with exit 3" "$rc" 3
  is "$label: global.env is byte-identical (nothing written)" "$(sha_of "$d/global.env")" "$before"
  has "$label: the refusal names stored state" "REFUSING --rotate-all: stored state exists" "$(cat "$d/guard.log")"
  has "$label: the refusal says nothing was written" "Nothing was written." "$(cat "$d/guard.log")"
}
guard_case "edw"        "_conf/postgres/data/PG_VERSION"
guard_case "dockhand"   "_conf/dockhand/dockhand.db"
guard_case "marmot"     "_conf/marmot/pgdata/PG_VERSION"
guard_case "cloudbeaver" "_conf/cloudbeaver/workspace/.data"

echo
echo "=== 5. surviving source clusters: per-host password KEPT, published default REFUSED"
VS_PW="vsperhostfixturevalue0123456789abcd"
F2=$(make_tree vkeep)
mkdir -p "$F2/_conf/verisim-grocery"
printf 'fixture\n' > "$F2/_conf/verisim-grocery/PG_VERSION"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=$VS_PW|" "$F2/global.env"
SNAP_V=$(snapshot_values "$F2/global.env")
if (cd "$F2" && bash generate-secrets.sh --rotate-all) >"$F2/keep.log" 2>&1; then
  ok "surviving source cluster (per-host password): --rotate-all exits 0"
else
  bad "surviving source cluster (per-host password): --rotate-all exited non-zero"
fi
is_s "surviving source cluster: VERISIM_POSTGRES_PASSWORD is KEPT" "$(val "$F2/global.env" VERISIM_POSTGRES_PASSWORD)" "$VS_PW"
has "surviving source cluster: the log says KEPT" "KEPT VERISIM_POSTGRES_PASSWORD" "$(cat "$F2/keep.log")"
KEPT_BAD=""
for k in $ROTATE_KEYS; do
  [ "$k" = "VERISIM_POSTGRES_PASSWORD" ] && continue
  case " $(changed_keys "$SNAP_V" "$F2/global.env") " in
    *" $k "*) ;;
    *) KEPT_BAD="$KEPT_BAD $k" ;;
  esac
done
is "surviving source cluster: every OTHER secret class rotated" "$KEPT_BAD" ""
check_secret_set "vkeep" "$F2/global.env"

# A surviving cluster whose file password is still the published default cannot
# be reconciled from the file: refuse rather than orphan.
F3=$(make_tree vpub)
mkdir -p "$F3/_conf/verisim-support"
printf 'fixture\n' > "$F3/_conf/verisim-support/PG_VERSION"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=verisim|" "$F3/global.env"
before=$(sha_of "$F3/global.env")
if (cd "$F3" && bash generate-secrets.sh --rotate-all) >"$F3/vpub.log" 2>&1; then
  rc=0
else
  rc=$?
fi
is "surviving source cluster with a published default: exits 3" "$rc" 3
is "surviving source cluster with a published default: nothing written" "$(sha_of "$F3/global.env")" "$before"
has "surviving source cluster with a published default: refusal is named" "VERISIM_POSTGRES_PASSWORD is absent or still a published default" "$(cat "$F3/vpub.log")"

echo
echo "=== 6. init.sh: a fresh environment mints the secret set itself"
I1=$(make_init_tree fresh-init)
if (cd "$I1" && bash init.sh </dev/null) >"$I1/init.log" 2>&1; then
  ok "init.sh exits 0 on a fresh tree"
else
  bad "init.sh exited non-zero on a fresh tree"
fi
has "fresh init: init.sh announces the fresh mint" "Minting a fresh per-host secret set (fresh environment)" "$(cat "$I1/init.log")"
check_secret_set "fresh init" "$I1/global.env"
# The CloudBeaver datasource seed is written from global.env DURING init.sh. Since
# t_e4d8ed68 (Option B) it carries USER NAMES ONLY and no password, so what must
# hold on a fresh host is: the file was seeded, it has no plaintext credential,
# and neither the newly minted EDW nor source password appears in it.
CB_SEED="$I1/_conf/cloudbeaver/workspace/GlobalConfiguration/.dbeaver/data-sources.json"
if [ -f "$CB_SEED" ]; then
  ok "fresh init: the CloudBeaver datasource seed was rendered"
  cur_edw=$(val "$I1/global.env" POSTGRES_PASSWORD)
  cur_vs=$(val "$I1/global.env" VERISIM_POSTGRES_PASSWORD)
  if grep -q '"password"' "$CB_SEED"; then
    bad "fresh init: the CloudBeaver seed carries a plaintext password key"
  else
    ok "fresh init: the CloudBeaver seed carries no plaintext password"
  fi
  if grep -qF -- "$cur_edw" "$CB_SEED"; then
    bad "fresh init: the CloudBeaver seed contains the rotated EDW password"
  else
    ok "fresh init: the CloudBeaver seed does not contain the rotated EDW password"
  fi
  if grep -qF -- "$cur_vs" "$CB_SEED"; then
    bad "fresh init: the CloudBeaver seed contains the rotated source password"
  else
    ok "fresh init: the CloudBeaver seed does not contain the rotated source password"
  fi
else
  bad "fresh init: the CloudBeaver datasource seed was not rendered"
fi

echo
echo "=== 7. init.sh: keeping an existing _conf/ never rotates"
I2=$(make_init_tree kept-init)
mkdir -p "$I2/_conf/postgres/data"
printf 'fixture\n' > "$I2/_conf/postgres/data/PG_VERSION"
KEPT_PW_VAL="keptconsolefixturevalue001234567"
sed -i "s|^CONSOLE_PASSWORD=.*|CONSOLE_PASSWORD=$KEPT_PW_VAL|" "$I2/global.env"
before=$(sha_of "$I2/global.env")
if (cd "$I2" && bash init.sh </dev/null) >"$I2/init.log" 2>&1; then
  ok "init.sh exits 0 on a kept _conf/ (non-TTY answers no)"
else
  bad "init.sh exited non-zero on a kept _conf/"
fi
lacks "kept init: init.sh does not announce a mint" "Minting a fresh per-host secret set" "$(cat "$I2/init.log")"
is "kept init: global.env is byte-identical (nothing rotated)" "$(sha_of "$I2/global.env")" "$before"
is_s "kept init: the per-host value survived" "$(val "$I2/global.env" CONSOLE_PASSWORD)" "$KEPT_PW_VAL"

echo
echo "=== 8. init.sh --wipe (the reset path): wipes state and rotates everything it can"
I3=$(make_init_tree reset-init)
# A surviving source cluster with an already per-host password — init.sh --wipe
# does not list the verisim dirs, so this credential must be KEPT.
mkdir -p "$I3/_conf/verisim-grocery"
printf 'fixture\n' > "$I3/_conf/verisim-grocery/PG_VERSION"
sed -i "s|^VERISIM_POSTGRES_PASSWORD=.*|VERISIM_POSTGRES_PASSWORD=$VS_PW|" "$I3/global.env"
if (cd "$I3" && bash generate-secrets.sh --rotate-all) >"$I3/pre.log" 2>&1; then
  ok "reset fixture: pre-reset rotate-all exits 0"
else
  bad "reset fixture: pre-reset rotate-all exited non-zero"
fi
# Make the fixture a POPULATED environment (the state --wipe must discard).
mkdir -p "$I3/_conf/postgres/data" "$I3/_conf/dockhand" "$I3/_conf/marmot/pgdata" "$I3/_conf/cloudbeaver/workspace/.data"
printf 'fixture\n' > "$I3/_conf/postgres/data/PG_VERSION"
printf 'fixture\n' > "$I3/_conf/dockhand/dockhand.db"
printf 'fixture\n' > "$I3/_conf/marmot/pgdata/PG_VERSION"
SNAP_R=$(snapshot_values "$I3/global.env")
if (cd "$I3" && bash init.sh --wipe </dev/null) >"$I3/init.log" 2>&1; then
  ok "init.sh --wipe exits 0 on a populated tree"
else
  bad "init.sh --wipe exited non-zero on a populated tree"
fi
has "reset init: init.sh announces the reset mint" "Minting a fresh per-host secret set (reset)" "$(cat "$I3/init.log")"
for m in _conf/postgres/data/PG_VERSION _conf/dockhand/dockhand.db _conf/marmot/pgdata/PG_VERSION _conf/cloudbeaver/workspace/.data; do
  [ -e "$I3/$m" ] && bad "reset init: $m survived --wipe" || ok "reset init: $m was wiped"
done
[ -f "$I3/_conf/verisim-grocery/PG_VERSION" ] \
  && ok "reset init: the verisim cluster survived (as init.sh --wipe ships)" \
  || bad "reset init: the verisim fixture was wiped (the test fixture no longer matches init.sh)"
RESET_BAD=""
CHANGED_R=$(changed_keys "$SNAP_R" "$I3/global.env")
for k in $ROTATE_KEYS; do
  [ "$k" = "VERISIM_POSTGRES_PASSWORD" ] && continue
  case " $CHANGED_R " in *" $k "*) ;; *) RESET_BAD="$RESET_BAD $k" ;; esac
done
is "reset init: every secret class without surviving state rotated" "$RESET_BAD" ""
is_s "reset init: VERISIM_POSTGRES_PASSWORD is KEPT (surviving cluster)" "$(val "$I3/global.env" VERISIM_POSTGRES_PASSWORD)" "$VS_PW"
has "reset init: the log says VERISIM_POSTGRES_PASSWORD was KEPT" "KEPT VERISIM_POSTGRES_PASSWORD" "$(cat "$I3/init.log")"
check_secret_set "reset init" "$I3/global.env"

echo
if [ "$FAIL" -eq 0 ]; then
  echo "SECRET-BOOTSTRAP TESTS: PASS ($PASS assertions)"
else
  echo "SECRET-BOOTSTRAP TESTS: FAIL ($FAIL failed, $PASS passed)"
fi
exit $((FAIL > 0))
