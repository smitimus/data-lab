#!/usr/bin/env bash
# Postgres TLS invariants (audit H8, t_2cecee9b).
#
# Why this test exists. The finding it closes was "no sslmode on any Postgres
# connection", but the interesting part is not that a grep once returned zero
# hits — it is that the obvious fix is a no-op. Measured on a probe container
# before writing any of this:
#
#   * `ssl = on` alone does NOT refuse a cleartext client. A `sslmode=disable`
#     client still connected at pg_stat_ssl.ssl = f. Enabling TLS on a server
#     adds an option; it does not remove the cleartext path.
#   * Rewriting the LAST pg_hba line to `hostssl` does NOT refuse one either.
#     pg_hba is first-match-wins and initdb's own file begins with
#     `host all all 127.0.0.1/32 trust`, so a loopback cleartext client matches
#     that and never reaches a hostssl rule below it. It looks like enforcement
#     and is not.
#
# So this test asserts the two properties that actually hold the line:
#   1. every Postgres connection in the repo names an explicit sslmode, and
#   2. the server's authentication rules refuse a client with no encryption.
#
# Check (1) is static, so it runs anywhere with no daemon. Check (2) is enforced
# by postgres/pg_hba.conf, which is committed and wired in via `-c hba_file=`;
# it is asserted here structurally (every TCP rule is hostssl, no TCP rule is
# `trust`) because that file is what `hba_file` loads.
#
# A red control runs at the end: the test re-introduces a connection with no
# sslmode and asserts this test FAILS, so a green run cannot be vacuous.
#
# usage: bash e2e-testing/test-pg-tls.sh [path/to/data-lab]
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${1:-$(cd "$HERE/.." && pwd)}"

FAILURES=0
ok()   { echo "  ✓ $*"; }
bad()  { echo "  ✗ $*" >&2; FAILURES=$((FAILURES + 1)); }

echo "=== Postgres TLS invariants (audit H8, t_2cecee9b) ==="
echo "repo: $ROOT"

echo
echo "--- 1. explicit sslmode on every connection surface ---"
# superset/compose.yaml is listed for the CA MOUNT, not for an sslmode: the
# URIs it backs live in superset_config.py and setup.py. Requiring sslmode here
# would be requiring a string that has no business in this file.
declare -A EXPECT=(
  ["postgres/compose.yaml"]="ssl=on"
  ["postgres/pg_hba.conf"]="hostssl"
  ["airflow/compose.yaml"]="sslmode=verify-full"
  ["airflow/dbt/profiles.yml"]="sslmode: verify-full"
  # `airflow/dags/grocery_ingest_api.py` is NOT listed: since t_e80cce98 it builds
  # no connection of its own — it asks tools/edw.py, which reads the profile
  # asserted two lines above. A string in that file would now prove nothing.
  ["superset/compose.yaml"]="ca.crt"
  ["superset/superset_config.py"]="sslmode=verify-full"
  ["superset/setup.py"]="sslmode=verify-full"
  ["dbt-docs/compose.yaml"]="ca.crt"
  ["dbt-docs/profiles.yml"]="sslmode: verify-full"
  ["cloudbeaver/compose.yaml"]="ca.crt"
  ["cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json"]="sslmode=verify-full"
  ["e2e-testing/lib/api_helpers.py"]="verify-full"
)
for rel in "${!EXPECT[@]}"; do
    f="$ROOT/$rel"
    if [[ ! -f "$f" ]]; then
        bad "missing: $rel"
        continue
    fi
    if grep -qF -- "${EXPECT[$rel]}" "$f"; then
        ok "$rel (${EXPECT[$rel]})"
    else
        bad "$rel does not carry '${EXPECT[$rel]}'"
    fi
done

# A connection-shaped line with NO sslmode is the actual defect, so look for
# that specifically rather than trusting the per-file check above.
#
# Three things must be excluded or the check cries wolf:
#   * comment lines — a comment QUOTING a historical URI (e.g. the note about
#     RESULT_BACKEND's old literal) is documentation, not a connection;
#   * the verisim source datasource — ssl=off in its own image, so verify-full
#     would break it (documented in grocery_ingest_api.py's VERISIM_DB);
#   * URIs built across several f-string lines, where the sslmode lands on a
#     LATER line. Those are matched by requiring an sslmode somewhere in the
#     same file, which check 1 already did.
# A multi-line Python f-string builds its URI across several quoted segments:
#     f"postgresql://{os.environ.get('POSTGRES_USER', 'postgres')}"
#     f":{os.environ.get('POSTGRES_PASSWORD', 'postgres')}"
#     f"@postgres:5432/superset"
#     f"?sslmode=verify-full&sslrootcert=/etc/pg/tls/ca.crt"
# No single line carries the whole URI, so a per-line grep cannot judge it. The
# sslmode lands on the LAST segment; assert per file that it is present (1b-ii)
# and here only flag lines whose URI does not continue onto another line.
echo
echo "--- 1b. no bare Postgres URI/dict without sslmode ---"
bare=$(grep -rnE '(postgresql(\+psycopg2)?://|jdbc:postgresql://)' "$ROOT" \
        --include='*.py' --include='*.yaml' --include='*.yml' --include='*.json' \
        --exclude-dir=.git --exclude-dir=logs 2>/dev/null \
      | grep -v 'sslmode' \
      | grep -vE 'verisim-base-postgres|verisim-grocery' \
      | grep -vE ':[[:space:]]*#|^[[:space:]]*#|"#' \
      || true)
if [[ -z "$bare" ]]; then
    ok "no single-line Postgres URI without sslmode"
else
    while IFS= read -r line; do
        # A segment of a multi-line f-string: the quoted literal ends with
        # either "://" alone or an interpolation, and the next source line
        # continues the URI. 1b-ii proves the file as a whole has the sslmode.
        if [[ "$line" =~ f\"postgresql(\+psycopg2)?://.*\"[[:space:]]*$ ]]; then
            continue
        fi
        bad "URI without sslmode: ${line#"$ROOT"/}"
    done <<< "$bare"
fi

# A file that builds a multi-line f-string URI must carry an sslmode in it; the
# per-line grep above cannot see that, so assert it per file.
echo
echo "--- 1b-ii. multi-line URI builders carry an sslmode ---"
for rel in "superset/superset_config.py" "superset/setup.py"; do
    if grep -q "sslmode=verify-full" "$ROOT/$rel"; then
        ok "$rel builds its URI with sslmode"
    else
        bad "$rel builds a Postgres URI with no sslmode"
    fi
done

# dbt profiles use the native key, so grep them for the key rather than a URI.
echo
echo "--- 1c. dbt profiles carry sslmode + sslrootcert ---"
for rel in "airflow/dbt/profiles.yml" "dbt-docs/profiles.yml"; do
    f="$ROOT/$rel"
    if grep -q "sslmode: verify-full" "$f" && grep -q "sslrootcert:" "$f"; then
        ok "$rel"
    else
        bad "$rel missing sslmode: verify-full or sslrootcert"
    fi
done

# -----------------------------------------------------------------------------
# 2. The server must REFUSE a client with no encryption.
# -----------------------------------------------------------------------------
echo
echo "--- 2. every TCP auth rule is hostssl (no cleartext fallback) ---"
HBA="$ROOT/postgres/pg_hba.conf"
if [[ ! -f "$HBA" ]]; then
    bad "postgres/pg_hba.conf is missing"
else
    # local* rules may stay trust (unix socket, no wire, and the entrypoint plus
    # the pg_isready healthcheck depend on it). Any TCP rule (host/hostssl/
    # hostnossl/gssenc/sirv) must be hostssl AND must not be trust.
    tcp_bad=$(grep -vE '^\s*#|^\s*$' "$HBA" \
              | awk '$1 ~ /^(host|hostssl|hostnossl|hostgssenc|hostsirv)$/ {
                            if ($1 != "hostssl") print "not hostssl: " $0;
                            if ($NF == "trust") print "TCP trust: " $0 }' || true)
    if [[ -z "$tcp_bad" ]]; then
        ok "all TCP rules are hostssl and none are trust"
    else
        while IFS= read -r line; do bad "$line"; done <<< "$tcp_bad"
    fi

    # A `host` line (rather than hostssl) is exactly the bug this card fixes.
    if grep -qE '^\s*host\s' "$HBA"; then
        bad "postgres/pg_hba.conf still contains a plain 'host' TCP rule"
    else
        ok "no plain 'host' rule that would admit cleartext"
    fi
fi

echo
echo "--- 2b. postgres/compose.yaml wires ssl=on and hba_file ---"
PC="$ROOT/postgres/compose.yaml"
for needle in "ssl=on" "hba_file=" "ssl_cert_file="; do
    if grep -q -- "$needle" "$PC"; then
        ok "postgres/compose.yaml has $needle"
    else
        bad "postgres/compose.yaml missing $needle"
    fi
done

# -----------------------------------------------------------------------------
# 3. The cert generator exists, is wired into init.sh, and is idempotent.
# -----------------------------------------------------------------------------
echo
echo "--- 3. certificate generation is wired in and idempotent ---"
GEN="$ROOT/postgres/generate-tls-certs.sh"
if [[ ! -x "$GEN" && ! -f "$GEN" ]]; then
    bad "postgres/generate-tls-certs.sh missing"
elif [[ ! -x "$GEN" ]]; then
    bad "postgres/generate-tls-certs.sh is not executable"
else
    ok "postgres/generate-tls-certs.sh present and executable"
    if grep -q "generate-tls-certs.sh" "$ROOT/init.sh"; then
        ok "init.sh issues the certificate"
    else
        bad "init.sh does not call generate-tls-certs.sh — a fresh clone would have no cert and postgres would not start"
    fi
    # Idempotency: run it twice into a throwaway CONF and compare fingerprints.
    TMP=$(mktemp -d)
    if CONF="$TMP" bash "$GEN" >/dev/null 2>&1; then
        fp1=$(openssl x509 -in "$TMP/postgres/tls/server-combined.pem" -noout -fingerprint 2>/dev/null)
        if CONF="$TMP" bash "$GEN" >/dev/null 2>&1; then
            fp2=$(openssl x509 -in "$TMP/postgres/tls/server-combined.pem" -noout -fingerprint 2>/dev/null)
            if [[ -n "$fp1" && "$fp1" == "$fp2" ]]; then
                ok "re-running the generator keeps the certificate (no needless rotation)"
            else
                bad "the generator rotated the certificate on a second run"
            fi
        else
            bad "the generator failed on its second (idempotent) run"
        fi
        # Permissions: 0600 and owned by the postgres uid. Both are load-bearing
        # and both fail loudly-but-confusingly if wrong.
        mode=$(stat -c '%a' "$TMP/postgres/tls/server-combined.pem" 2>/dev/null)
        if [[ "$mode" == "600" ]]; then
            ok "server-combined.pem is mode 0600"
        else
            bad "server-combined.pem is mode $mode, expected 600 (postgres refuses world-readable keys)"
        fi
        for leftover in ca.key server.csr ca.srl; do
            if [[ -e "$TMP/postgres/tls/$leftover" ]]; then
                bad "generator left $leftover behind (ca.key can mint trusted certificates)"
            fi
        done
        [[ -f "$TMP/postgres/tls/ca.crt" ]] && ok "trust anchor ca.crt published for clients"
    else
        bad "generate-tls-certs.sh failed on a fresh CONF"
    fi
    rm -rf "$TMP"
fi

# -----------------------------------------------------------------------------
# Red control — prove the test can fail.
# -----------------------------------------------------------------------------
echo
echo "--- red control: a connection with no sslmode must be caught ---"
# The control tree is deliberately MINIMAL — just the files the checks read.
# Copying whole service dirs would drag in the test script itself and recurse.
# H8_CONTROL=1 makes the nested run skip this section so one accidental
# inclusion cannot turn into an unbounded loop.
if [[ "${H8_CONTROL:-0}" == "1" ]]; then
    echo "  (nested control run — red control skipped)"
else
CTRL=$(mktemp -d)
mkdir -p "$CTRL/postgres" "$CTRL/airflow/dbt" "$CTRL/airflow/dags" \
         "$CTRL/superset" "$CTRL/dbt-docs" "$CTRL/cloudbeaver/seed/GlobalConfiguration/.dbeaver" \
         "$CTRL/e2e-testing/lib"
for rel in postgres/compose.yaml postgres/pg_hba.conf postgres/generate-tls-certs.sh \
           airflow/compose.yaml airflow/dbt/profiles.yml airflow/dags/grocery_ingest_api.py \
           superset/compose.yaml superset/superset_config.py superset/setup.py \
           dbt-docs/compose.yaml dbt-docs/profiles.yml \
           cloudbeaver/compose.yaml \
           cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json \
           e2e-testing/lib/api_helpers.py; do
    [[ -f "$ROOT/$rel" ]] && cp "$ROOT/$rel" "$CTRL/$rel"
done
# Break it the way the original finding looked: remove the sslmode line.
sed -i '/sslmode:/d' "$CTRL/airflow/dbt/profiles.yml" 2>/dev/null
ctrl_out=$(H8_CONTROL=1 bash "$HERE/test-pg-tls.sh" "$CTRL" 2>&1 || true)
if echo "$ctrl_out" | grep -q "✗"; then
    ok "red control: removing sslmode makes the test fail as it must"
else
    bad "RED CONTROL FAILED — the test passes even without sslmode, so it is vacuous"
    echo "$ctrl_out" | sed 's/^/      | /'
fi
rm -rf "$CTRL"
fi

echo
echo "=== Result: $FAILURES failure(s) ==="
[[ $FAILURES -eq 0 ]] || exit 1
echo "All Postgres TLS invariants hold."