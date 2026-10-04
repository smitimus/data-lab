#!/usr/bin/env bash
# verify_docs.sh — the documentation floor for the dbt project (t_88d6a5cd).
#
# WHY THIS EXISTS. On 2026-10-04 this project shipped 86 dbt models of which 8
# carried a description and NONE carried a grain, and declared zero exposures.
# `dbt docs serve` therefore rendered the catalog as a bare column dump with
# lineage that stopped dead at the mart layer — and nothing in the stack
# reported it. `dbt parse` passed. The DAG passed. The mart gate passed. A model
# with no documentation is not a broken model, it is an undocumented one, and no
# gate in the project was looking for that.
#
# So this is that gate. It reads target/manifest.json — what dbt itself parsed,
# not a text scan of the YAML — and fails when:
#   * a model has no `description`
#   * a model has no `config.meta.grain`
#   * a model has no described column
#   * an exposure has no description or owner
#   * an exposure's `depends_on` disagrees with its reporting/registry.yml
#     `datasets_used` (the registry is the contract; drift is silent lineage rot)
#
# It reads the manifest rather than grepping the YAML on purpose. These property
# files contain `description:` under models, columns, semantic_models and
# metrics, all at similar indentation; a text scan of marts.yml counts 46
# "model descriptions" in a file that has none. Only the manifest knows which
# key landed where.
#
# Usage: bash superset/verify_docs.sh [--project DIR] [--registry FILE]
# exit: 0 clean | 1 gate failure | 2 cannot run (no manifest)
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
PROJECT="${STACKS:-/opt/data-lab}/airflow/dbt/grocery"
REGISTRY="$ROOT/reporting/registry.yml"
GATE="$ROOT/e2e-testing/lib/docs_gate.py"

while [ $# -gt 0 ]; do
    case "$1" in
        --project)  PROJECT="$2"; shift 2 ;;
        --registry) REGISTRY="$2"; shift 2 ;;
        -h|--help)  sed -n '2,30p' "$0"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

if [ ! -f "$GATE" ]; then
    echo "✗ docs gate missing at $GATE"
    echo "  (this stack is older than t_88d6a5cd; nothing to enforce)"
    exit 0
fi

# The gate is pure-python and reads a JSON file, so run it wherever python3
# exists — the dbt project lives in a container but the repo does not.
PY=""
for c in python3 python; do
    if command -v "$c" >/dev/null 2>&1; then PY="$c"; break; fi
done
if [ -z "$PY" ]; then
    echo "✗ CANNOT RUN the docs gate: no python3 on this host"
    exit 2
fi

"$PY" "$GATE" "$PROJECT" --registry "$REGISTRY"
rc=$?
case "$rc" in
    0) echo "OK: dbt documentation floor met (descriptions, grains, exposures)" ;;
    2) echo "✗ CANNOT READ the dbt manifest under $PROJECT/target — run 'dbt parse' first" ;;
esac
exit "$rc"