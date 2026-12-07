#!/usr/bin/env bash
# Offline tests for superset/verify_docs.sh + e2e-testing/lib/docs_gate.py (t_88d6a5cd).
#
# The gate's job is to catch a defect class every other gate misses: a dbt model
# with no documentation. It has to fail on exactly that, and it has to fail
# LOUDLY rather than pass when it cannot read a manifest at all — a docs gate
# that silently skips is the same invisible hole it was written to close.
#
# The comparison reads a manifest and a registry, so the cases are driven
# through fixtures rather than a live slot: the logic under test is the
# comparison, not docker.
#
#   bash e2e-testing/test-docs-gate.sh
#   GATE=... VERIFY=... bash e2e-testing/test-docs-gate.sh
set -uo pipefail
H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATE="${GATE:-$H/lib/docs_gate.py}"
VERIFY="${VERIFY:-$(cd "$H/.." && pwd)/superset/verify_docs.sh}"
WORK="$H/logs/docs-gate"
rm -rf "$WORK"; mkdir -p "$WORK"

PY=""
for c in python3 python; do command -v "$c" >/dev/null 2>&1 && { PY="$c"; break; }; done
[ -n "$PY" ] || { echo "SKIP: no python3 on this host"; exit 0; }

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS + 1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL + 1)); }
rc_is() { if [ "$2" = "$3" ]; then ok "$1: exit $2"; else bad "$1: exit $2 (want $3)"; fi; }
contains() { if printf '%s' "$2" | grep -qF -- "$3"; then ok "$1: $3"; else bad "$1: missing '$3'"; fi; }

# ------------------------------------------------------------------ fixtures
# A minimal but REAL-shaped manifest: `meta.grain` is where dbt puts a
# properties-file `config.meta`, `columns` values carry `description`, and a
# dependency unique_id is `model.<package>.<name>`.
model() { # model <name> <desc|-> <grain|-> <col_has_desc:0|1>
  local n="$1" d="$2" g="$3" c="$4"
  cat <<EOF
"model.grocery.$n": {
  "resource_type": "model", "name": "$n", "path": "marts/$n.sql",
  "package_name": "grocery",
  "description": $([ "$d" = "-" ] && echo null || echo "\"desc for $n\""),
  "meta": $([ "$g" = "-" ] && echo '{}' || echo "{\"grain\": \"one row per $n\"}"),
  "columns": {
    "order_id": {"name": "order_id", "type": "text", "description": $([ "$c" = "0" ] && echo null || echo "\"the key\"")}
  }
}
EOF
}

exposure() { # exposure <name> <slug-model-list-comma>
  local n="$1" deps="$2" deps_json=""
  for m in $(echo "$deps" | tr ',' ' '); do
    [ -z "$deps_json" ] || deps_json="$deps_json, "
    deps_json="$deps_json\"model.grocery.$m\""
  done
  cat <<EOF
"exposure.grocery.$n": {
  "resource_type": "exposure", "name": "$n", "type": "dashboard",
  "description": "a dashboard", "label": "A Dashboard",
  "owner": {"email": "someone@example.com", "name": "Someone"},
  "url": "http://example/d/$n/",
  "depends_on": {"macros": [], "nodes": [$deps_json]}
}
EOF
}

write_manifest() { # write_manifest <file> <body>
  { echo '{ "nodes": {'; cat; echo '}, "exposures": {'; cat; echo '}, "sources": {}, "child_map": {}, "parent_map": {} }'
  } > "$1"
}

write_registry() { # write_registry <file> <domain> <slug> <datasets-csv>
  cat > "$1" <<EOF
# test registry
dashboards:
- domain: $2
  dashboard_slug: $3
  dashboard_title: "T"
  kpi_cards:
  - kpi_one
  datasets_used:
$(echo "$4" | tr ',' '\n' | sed 's/^/  - /')
  refresh_cadence: daily
EOF
}

# ---------------------------------------------------------------- case 1: clean
{
  model mart_a "d" "g" 1
  echo ","
  model mart_b "d" "g" 1
} > "$WORK/n1.body"
{ exposure superset_store_alpha "mart_a,mart_b"; } > "$WORK/e1.body"
write_manifest "$WORK/clean.json" <(cat "$WORK/n1.body")
# splice: build clean.json properly (nodes body + exposures body)
{ echo '{ "nodes": {'; cat "$WORK/n1.body"; echo '}, "exposures": {'; cat "$WORK/e1.body"; echo '}, "sources": {} }'; } > "$WORK/clean.json"
write_registry "$WORK/reg_clean.yml" alpha store_alpha mart_a,mart_b

OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/clean.json" --registry "$WORK/reg_clean.yml" 2>&1)"; RC=$?
rc_is clean "$RC" 0
contains clean "$OUT" "all 2 models described with a documented grain"
contains clean "$OUT" "exposures match reporting/registry.yml"

# ------------------------------------------- case 2: THE CARD's case, undocumented
# mart_a: no description, no grain, no described column.
# mart_b: fine. So each check must report exactly ONE model.
{ model mart_a - - 0; echo ","; model mart_b "d" "g" 1; } > "$WORK/n2.body"
{ echo '{ "nodes": {'; cat "$WORK/n2.body"; echo '}, "exposures": {'; cat "$WORK/e1.body"; echo '}, "sources": {} }'; } > "$WORK/undoc.json"
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/undoc.json" --registry "$WORK/reg_clean.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is undocumented "$RC" 1
contains undocumented "$OUT" "model description missing (1):"
contains undocumented "$OUT" "config.meta.grain missing (1):"
contains undocumented "$OUT" "no described column (1):"
contains undocumented "$OUT" "mart_a"

# ------------------------------------------------- case 3: described but no grain
{ model mart_a "d" - 1; echo ","; model mart_b "d" "g" 1; } > "$WORK/n3.body"
{ echo '{ "nodes": {'; cat "$WORK/n3.body"; echo '}, "exposures": {'; cat "$WORK/e1.body"; echo '}, "sources": {} }'; } > "$WORK/nograin.json"
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/nograin.json" --registry "$WORK/reg_clean.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is nograin "$RC" 1
contains nograin "$OUT" "config.meta.grain missing (1):"

# ----------------------------------- case 4: exposure drifts from the registry
write_registry "$WORK/reg_drift.yml" alpha store_alpha mart_a
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/clean.json" --registry "$WORK/reg_drift.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is registry-drift "$RC" 1
contains registry-drift "$OUT" "exposure depends_on != registry datasets_used"
contains registry-drift "$OUT" "mart_b"

# ------------------------------- case 5: exposure depends on a model that is gone
{ exposure superset_store_alpha "mart_a,mart_ghost"; } > "$WORK/e5.body"
{ echo '{ "nodes": {'; cat "$WORK/n1.body"; echo '}, "exposures": {'; cat "$WORK/e5.body"; echo '}, "sources": {} }'; } > "$WORK/ghost.json"
write_registry "$WORK/reg_ghost.yml" alpha store_alpha mart_a,mart_ghost
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/ghost.json" --registry "$WORK/reg_ghost.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is ghost-model "$RC" 1
contains ghost-model "$OUT" "exposure depends on a missing model"
contains ghost-model "$OUT" "mart_ghost"

# ------------------------------------- case 6: NO exposures at all is a failure
{ echo '{ "nodes": {'; cat "$WORK/n1.body"; echo '}, "exposures": {}, "sources": {} }'; } > "$WORK/noexp.json"
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/noexp.json" --registry "$WORK/reg_clean.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is no-exposures "$RC" 1
contains no-exposures "$OUT" "no exposures declared"

# --------------------------- case 6b: an EMPTY registry is a failure, not a skip
# `dashboards: []` disables every exposure<->registry comparison below
# (`if slug is None and contract`), so the gate used to report the clean manifest
# as GREEN against a contract that promises nothing (t_0f626849).
{
  echo "dashboards: []"
} > "$WORK/reg_empty.yml"
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/clean.json" --registry "$WORK/reg_empty.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is empty-registry "$RC" 1
contains empty-registry "$OUT" "registry declares no dashboards"

# ------------------------------- case 7: an unreadable manifest fails, never passes
if OUT="$("$PY" "$GATE" "$WORK" --manifest "$WORK/does_not_exist.json" --registry "$WORK/reg_clean.yml" 2>&1)"; then RC=0; else RC=$?; fi
rc_is no-manifest "$RC" 2
contains no-manifest "$OUT" "CANNOT RUN: no manifest"

# --------------------------- case 8: verify_docs.sh is a pass-through wrapper
[ -f "$VERIFY" ] && ok "verify_docs.sh exists" || bad "verify_docs.sh missing"
grep -qF 'docs_gate.py' "$VERIFY" && ok "verify_docs.sh runs the gate" || bad "verify_docs.sh does not run the gate"
if OUT="$(bash "$VERIFY" --project "$WORK" 2>&1 < /dev/null)"; then RC=0; else RC=$?; fi
# with no manifest under $WORK/target it must be loud, not silent
if [ "$RC" = "2" ] || printf '%s' "$OUT" | grep -qF "CANNOT"; then
    ok "verify_docs.sh fails loudly when it cannot read a manifest"
else
    bad "verify_docs.sh returned $RC with no manifest and said: $OUT"
fi

# --------------------------------------------------- wiring: the gate is run
ROOT="$(cd "$H/.." && pwd)"
grep -qF 'verify_docs.sh' "$ROOT/superset/verify_seed.sh" \
    && ok "verify_seed.sh runs the docs gate" || bad "verify_seed.sh does not run the docs gate"
grep -qF 'verify_docs.sh' "$ROOT/e2e-testing/full-cycle.sh" \
    && ok "full-cycle.sh runs the docs gate" || bad "full-cycle.sh does not run the docs gate"

echo
echo "test-docs-gate.sh: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ] || exit 1