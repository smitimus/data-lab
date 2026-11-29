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
#   1. every EDW Postgres connection in the repo names an explicit sslmode, and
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
# NOT IN THE CYCLE (t_688e6931). full-cycle.sh has no offline-guard phase — it
# runs zero test-*.sh — so this file is a manual/PR-time guard, and its red is a
# defect in the commit, never a platform failure. Recorded in
# e2e-testing/README.md with the rest of the offline guards.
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
# The scan below is a LINE scan, deliberately NOT an AST: it has to run on any
# checkout with nothing installed. But a line scan that only looked for the
# scheme would flag four shapes that are not connection surfaces, which is why
# this guard was 4-red on main (88807d1) for a class it never meant to cover
# (t_688e6931). So the scan is SHAPE-aware: it skips, and PRINTS the reason for,
#
#   a. comment lines — a comment QUOTING a historical URI (the note about
#      RESULT_BACKEND's old literal) is documentation, not a connection;
#   b. an f-string BUILDER whose URI is assembled across several lines, so the
#      sslmode lands on a LATER line. Those are covered per file by 1b-ii
#      (superset/setup.py, superset/superset_config.py) and by check 1. The
#      discriminator is whether the f-string already names the EDW host: a
#      builder fragment does not, a complete f-string URL does and still fails;
#   c. a URI literal used as a PREFIX or in a COMPARISON — `dsn.startswith(
#      "postgresql+psycopg2://")`, `tool.dsn() == "postgresql://…"` — which is
#      an assertion about a string, never a connection. By SHAPE, not by path:
#      a `==` in production code is no more a connection than one in a test;
#   d. a SOURCE-database DSN. `sslmode=verify-full` is an EDW invariant: the
#      Verisim source is a different connection with ssl=off in its own image,
#      documented at grocery_ingest_api.py's VERISIM_DB. The EDW is the
#      connection whose host is the compose service `postgres`; every other
#      host (verisim-grocery, verisim-base-postgres, `elsewhere`, a fixture's
#      made-up `z`) is out of scope HERE.
#
# Skips are printed, so a green run is auditable line by line rather than
# silent. An EDW URI (host `postgres`) with no sslmode is still a failure, and
# the red controls at the end of this file prove the scan still bites on one.
#
# A multi-line Python f-string builds its URI across several quoted segments:
#     f"postgresql://{os.environ.get('POSTGRES_USER', 'postgres')}"
#     f":{os.environ.get('POSTGRES_PASSWORD', 'postgres')}"
#     f"@postgres:5432/superset"
#     f"?sslmode=verify-full&sslrootcert=/etc/pg/tls/ca.crt"
# No single line carries the whole URI, so nothing here can judge it.
echo
echo "--- 1b. no bare EDW Postgres URI without sslmode ---"
scan_out=$(python3 - "$ROOT" <<'PY'
# Line-shape classifier for section 1b. No AST, no imports beyond stdlib: it has
# to run on a bare workstation. Each line that carries a pg URI and no sslmode
# is printed as one of:
#   FAIL  <path:line>  <content>   an EDW connection surface with no sslmode
#   SKIP  <reason>     <path:line> a shape this guard does not cover, with why
#   SCAN  <files> <skipped> <comments>   the totals, so "it passed" is measured
import os
import re
import sys

root = sys.argv[1]
EXT = (".py", ".yaml", ".yml", ".json")
PRUNE = {".git", "logs", "__pycache__", "node_modules", ".venv", "venv"}
SCHEME = re.compile(r"(?:jdbc:)?postgresql(?:\+psycopg2)?://")
FSTRING = re.compile(r"""[fF][rRbB]{0,2}\s*['"](?:jdbc:)?postgresql""")
PREFIX = re.compile(r"""\.startswith\(\s*['"](?:jdbc:)?postgresql""")
COMPARE = re.compile(
    r"""(?:==|!=)\s*['"](?:jdbc:)?postgresql"""
    r"""|['"](?:jdbc:)?postgresql[^'"]*['"]\s*(?:==|!=)"""
)


def hosts(text):
    """The authority host of every pg URI on the line ('' when there is none)."""
    out = []
    for m in SCHEME.finditer(text):
        authority = re.split(r"""[/?\"'\s#,)]""", text[m.end():], maxsplit=1)[0]
        if "@" in authority:
            authority = authority.rsplit("@", 1)[1]
        out.append(authority.split(":", 1)[0])
    return out


def code_part(line):
    """Drop a leading comment and any ` # …` tail (YAML/JSON/Python spelling)."""
    if line.lstrip().startswith("#"):
        return ""
    cut = line.find(" #")
    return line if cut < 0 else line[:cut]


files = skipped = comments = 0
for dirpath, dirnames, filenames in os.walk(root):
    dirnames[:] = sorted(d for d in dirnames if d not in PRUNE)
    for name in sorted(filenames):
        if not name.endswith(EXT):
            continue
        path = os.path.join(dirpath, name)
        rel = os.path.relpath(path, root)
        try:
            with open(path, encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
        except OSError:
            continue
        files += 1
        for no, raw in enumerate(lines, 1):
            line = raw.rstrip("\n")
            if "sslmode" in line or not SCHEME.search(line):
                continue
            code = code_part(line)
            if not code:
                comments += 1
                continue
            where = f"{rel}:{no}"
            found = hosts(code)
            if FSTRING.search(code) and "postgres" not in found:
                print(f"SKIP\tf-string builder, sslmode on a later line\t{where}")
                skipped += 1
            elif PREFIX.search(code) or COMPARE.search(code):
                print(f"SKIP\tprefix/comparison, a string assertion not a connection\t{where}")
                skipped += 1
            elif "postgres" not in found:
                label = ", ".join(h for h in found if h) or "no host (scheme prefix)"
                print(f"SKIP\tsource-db host={label}, the EDW is the postgres service\t{where}")
                skipped += 1
            else:
                print(f"FAIL\t{where}\t{line.strip().replace(chr(9), '    ')}")
print(f"SCAN\t{files}\t{skipped}\t{comments}")
PY
)
if [[ $? -ne 0 ]]; then
    bad "the URI shape scan itself failed (python3 exited non-zero)"
else
    bare=0
    while IFS=$'\t' read -r kind a b c; do
        case "$kind" in
            FAIL) bare=$((bare + 1)); bad "URI without sslmode: $a: $b" ;;
            SKIP) echo "  · skipped ($a): $b" ;;
            SCAN) echo "  · scanned $a files: $bare EDW hit(s), $b out-of-scope, $c comment line(s)" ;;
        esac
    done <<< "$scan_out"
    if [[ $bare -eq 0 ]]; then
        ok "no EDW Postgres URI without sslmode (shape-aware; skips listed above)"
    fi
fi

# A file that builds a multi-line f-string URI must carry an sslmode in it; the
# line scan above skips builder fragments, so assert the file as a whole.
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
# Red controls — prove the test can fail, and that its skips are SHAPE rules.
# -----------------------------------------------------------------------------
echo
echo "--- red controls: a real EDW connection with no sslmode must be caught ---"
# The control tree is deliberately MINIMAL — just the files the checks read.
# Copying whole service dirs would drag in the test script itself and recurse.
# H8_CONTROL=1 makes the nested run skip this section so one accidental
# inclusion cannot turn into an unbounded loop.
if [[ "${H8_CONTROL:-0}" == "1" ]]; then
    echo "  (nested control run — red controls skipped)"
else
    ctrl_tree() { # ctrl_tree <dest> <source-tree>
        local d="$1" src="$2"
        mkdir -p "$d/postgres" "$d/airflow/dbt" "$d/airflow/dags" \
                 "$d/superset" "$d/dbt-docs" "$d/cloudbeaver/seed/GlobalConfiguration/.dbeaver" \
                 "$d/e2e-testing/lib"
        for rel in postgres/compose.yaml postgres/pg_hba.conf postgres/generate-tls-certs.sh \
                   init.sh \
                   airflow/compose.yaml airflow/dbt/profiles.yml airflow/dags/grocery_ingest_api.py \
                   superset/compose.yaml superset/superset_config.py superset/setup.py \
                   dbt-docs/compose.yaml dbt-docs/profiles.yml \
                   cloudbeaver/compose.yaml \
                   cloudbeaver/seed/GlobalConfiguration/.dbeaver/data-sources.json \
                   e2e-testing/lib/api_helpers.py; do
            [[ -f "$src/$rel" ]] && cp "$src/$rel" "$d/$rel"
        done
    }
    ctrl_run() { H8_CONTROL=1 bash "$HERE/test-pg-tls.sh" "$1" 2>&1; }
    # EVERY control copies the tree that SHIPS this script, not a tree passed as
    # $1: the controls exist to prove the scan's RULES still bite, so a defect in
    # the tree under test must not make them fail (or pass) for the wrong reason.
    # The outer run above is what diagnoses $1.
    SHIPPED="$(cd "$HERE/.." && pwd)"

    # A. BASELINE. The same minimal tree, copied verbatim, must PASS — otherwise
    #    the three red controls below could be red for a reason of their own and
    #    would prove nothing about the sslmode rule.
    A=$(mktemp -d); ctrl_tree "$A" "$SHIPPED"
    if ctrl_out=$(ctrl_run "$A"); then
        ok "control A (baseline): the copied shipped tree passes"
    else
        bad "control A FAILED — the copied shipped tree is not green, so the controls below prove nothing"
        echo "$ctrl_out" | sed 's/^/      | /'
    fi
    rm -rf "$A"

    # B. The original finding, unchanged: remove the sslmode key from the dbt
    #    profile. Must FAIL and must NAME the file.
    B=$(mktemp -d); ctrl_tree "$B" "$SHIPPED"
    sed -i '/sslmode:/d' "$B/airflow/dbt/profiles.yml" 2>/dev/null
    if ctrl_out=$(ctrl_run "$B"); then
        bad "RED CONTROL B FAILED — no sslmode in airflow/dbt/profiles.yml still passes"
    elif grep -q 'airflow/dbt/profiles.yml does not carry' <<< "$ctrl_out"; then
        ok "control B: removing sslmode from airflow/dbt/profiles.yml fails and names it"
    else
        bad "control B: failed, but did not name airflow/dbt/profiles.yml"
        echo "$ctrl_out" | sed 's/^/      | /'
    fi
    rm -rf "$B"

    # C. A literal EDW URL with no sslmode, in a file that exists only here.
    #    Spelled from parts so the tracked tree carries no connection-shaped
    #    literal of its own. This is the control the line scan must still bite
    #    on now that it skips source DSNs and string assertions.
    C=$(mktemp -d); ctrl_tree "$C" "$SHIPPED"
    URI_SCHEME="postgresql"; URI_HOST="postgres"
    printf 'EDW_URL = "%s://app@%s:5432/grocery"\n' "$URI_SCHEME" "$URI_HOST" \
        > "$C/airflow/dags/edw_url_fixture.py"
    if ctrl_out=$(ctrl_run "$C"); then
        bad "RED CONTROL C FAILED — a literal EDW URL with no sslmode passes the scan"
    elif grep -q 'airflow/dags/edw_url_fixture.py:1:' <<< "$ctrl_out"; then
        ok "control C: a literal EDW URL without sslmode fails and is named"
    else
        bad "control C: failed, but did not name airflow/dags/edw_url_fixture.py:1"
        echo "$ctrl_out" | sed 's/^/      | /'
    fi
    rm -rf "$C"

    # D. The four hits that made this guard 4-red on main (88807d1) must be
    #    covered by the RULE, not by a file:line list. The same three SHAPES,
    #    under filenames that exist only here, must stay green — and the run
    #    must print the rule that covered each one, so the skip is auditable.
    D=$(mktemp -d); ctrl_tree "$D" "$SHIPPED"; mkdir -p "$D/airflow/dags/tests"
    {
        printf 'prefix_only = dsn.startswith("%s+psycopg2://")\n' "$URI_SCHEME"
        printf 'SOURCE = "%s://u:***@elsewhere:5555/other"\n' "$URI_SCHEME"
        printf 'same = tool.source_dsn() == "%s://u:***@elsewhere:5555/other"\n' "$URI_SCHEME"
    } > "$D/airflow/dags/tests/shape_fixture.py"
    if ctrl_out=$(ctrl_run "$D"); then
        ok "control D: the prefix/comparison/source-db shapes stay green under new names"
    else
        bad "RED CONTROL D FAILED — a new file with the same shapes fails the scan, so the rule is a path list"
        echo "$ctrl_out" | sed 's/^/      | /'
    fi
    for n in 1 2 3; do
        if grep -q "shape_fixture.py:$n" <<< "$ctrl_out"; then
            ok "control D: shape_fixture.py:$n was seen and skipped, not ignored"
        else
            bad "control D: shape_fixture.py:$n was not reported at all (the scan skipped the file)"
        fi
    done
    if grep -q 'source-db host=elsewhere' <<< "$ctrl_out" \
       && grep -q 'prefix/comparison' <<< "$ctrl_out"; then
        ok "control D: the skip says WHICH rule covered it (source-db, prefix/comparison)"
    else
        bad "control D: the skips do not name their rule"
        echo "$ctrl_out" | sed 's/^/      | /'
    fi
    rm -rf "$D"
fi

echo
echo "=== Result: $FAILURES failure(s) ==="
[[ $FAILURES -eq 0 ]] || exit 1
echo "All Postgres TLS invariants hold."