"""Parse every dbt YAML and report the source tables declared under raw_inv."""
import sys
from pathlib import Path

import yaml

PROJ = Path(__file__).resolve().parents[1]

# The raw_inv relations that DO NOT exist on a slot whose verisim image predates
# the card that added them. Each one reaches data-lab through a staging model
# that degrades to a typed empty set when the relation is absent
# (`raw_relation_exists()` in macros/pos_elasticity_columns.sql), and each one's
# invariants are asserted on the STAGING model rather than here.
#
#   t_959cd040 — inv.stockout_events, inv.sku_demand_daily
#   t_57b1a1ab — the six vendor tables
#
# This list is the guard: a source-level test on any of these raises
# `relation "..." does not exist` at run time, and a dbt ERROR fails the whole
# `dbt test` invocation, so one wrongly-declared test here takes staging red on
# every slot that has not been redeployed and wiped+reseeded.
DEGRADING_RAW_INV_TABLES = (
    "stockout_events",
    "sku_demand_daily",
    "suppliers",
    "supplier_delivery_schedules",
    "short_ship_events",
    "supplier_credit_memos",
    "dsd_deliveries",
    "dsd_delivery_items",
)

bad = 0
for p in sorted(PROJ.rglob("*.yml")):
    if "dbt_packages" in p.parts or "target" in p.parts:
        continue
    try:
        yaml.safe_load(p.read_text())
    except Exception as exc:  # noqa: BLE001
        bad += 1
        print(f"YAML FAIL {p.relative_to(PROJ)}: {exc}")
print(f"parsed all yml, {bad} failures")

doc = yaml.safe_load((PROJ / "models" / "sources.yml").read_text())
for src in doc["sources"]:
    if src["name"] == "raw_inv":
        names = [t["name"] for t in src["tables"]]
        print("raw_inv tables:", names)
        for want in DEGRADING_RAW_INV_TABLES:
            assert want in names, f"{want} missing from raw_inv"
        print("all degrade-aware raw_inv source tables declared")

# The two new relations must carry NO source-level columns/tests: a source()
# test queries the raw relation directly and cannot degrade when the relation is
# absent, so declaring one errors and fails the build on every slot predating
# t_959cd040. Their invariants live on the staging models instead.
inv_src = next(s for s in doc["sources"] if s["name"] == "raw_inv")
for t in DEGRADING_RAW_INV_TABLES:
    tbl = next(x for x in inv_src["tables"] if x["name"] == t)
    assert "columns" not in tbl, (
        f"{t} declares source-level columns; a source test cannot degrade on an "
        f"absent relation")
    assert "meta" in tbl and "note" in tbl["meta"], f"{t} has no recorded rationale"
    print(f"{t}: no source-level tests, rationale recorded ({len(tbl['meta']['note'])} chars)")

# ...and the lost_quantity > 0 invariant must have MOVED, not vanished.
staging_doc = yaml.safe_load(
    (PROJ / "models" / "staging" / "staging.yml").read_text())
so = next(m for m in staging_doc["models"] if m["name"] == "stg_inv_stockout_events")
lq = next(c for c in so["columns"] if c["name"] == "lost_quantity")
assert "data_tests" in lq, "lost_quantity lost its > 0 expectation"
print("lost_quantity data_tests on staging:", lq["data_tests"])
sd = next(m for m in staging_doc["models"] if m["name"] == "stg_inv_sku_demand_daily")
assert any(d.get("dbt_expectations.expect_compound_columns_to_be_unique")
           for d in sd.get("data_tests", [])), "composite-key uniqueness missing"
print("sku_demand_daily composite uniqueness present")

# The same rule, extended to the DEGRADED SHAPE of a staging model (t_b332c9f7).
#
# A model that guards an absent relation with `{% if relation_exists %}` has two
# branches, and only ONE of them is ever exercised on a slot that predates the
# card. Every static check in this project — a YAML parse, the docs build, the
# manifest guard — reads the REAL branch, so a column present in one and missing
# from the other is invisible to all of them and only surfaces when someone builds
# a downstream model on a pre-card slot. That is exactly how
# `column s.source_relation_available does not exist` reached `dbt run
# --select mart_vendor_performance` on test CT107: stg_inv_suppliers' empty branch
# omitted a column its own mart selected.
#
# So for the six vendor models, assert that every model selecting FROM one of them
# only names columns BOTH branches produce. Read as text on purpose — this is a
# shape question about Jinja branches, which no SQL parser here can answer.
import re

STAGING_DIR = PROJ / "models" / "staging"
VENDOR_STAGING = (
    "stg_inv_suppliers",
    "stg_inv_supplier_delivery_schedules",
    "stg_inv_short_ship_events",
    "stg_inv_supplier_credit_memos",
    "stg_inv_dsd_deliveries",
    "stg_inv_dsd_delivery_items",
)


def branch_texts(sql: str) -> tuple:
    """(real_branch_text, degraded_branch_text) for a guarded staging model.

    Split on the `{% if %}` / `{% else %}` CONTROL tags only (not on `{{ }}`
    value expressions, which contain the same `if` keyword and would split the
    branch in half).
    """
    arms = re.split(r"\{%-?\s*(?:if|else)\b[^%]*-?%\}", sql)
    if len(arms) < 3:
        return "", ""
    return arms[1], arms[2]


SQL_KEYWORDS = {
    "select", "from", "where", "and", "or", "not", "as", "on", "group", "order",
    "by", "case", "when", "then", "else", "end", "join", "left", "inner", "null",
    "true", "false", "with", "limit", "union", "all", "distinct", "having",
}


def renamed_forwards(sql: str) -> set:
    """Bare `name,` forwards in the `renamed` CTE — columns taken as-is."""
    if "renamed as (" not in sql:
        return set()
    body = sql.rsplit("renamed as (", 1)[-1]
    out = set()
    for line in body.splitlines():
        if line.strip().startswith("--"):
            continue
        m = re.match(r"^\s+([a-z_][a-z0-9_]*)\s*,\s*$", line, re.I)
        if m:
            out.add(m.group(1).lower())
    return out - SQL_KEYWORDS


def degraded_spells(branch: str) -> set:
    """Columns the degraded branch produces: typed NULLs AND Jinja aliases.

    The Jinja alias form matters and is why this is not a bare-forward regex:
    every degrade-aware model spells its provenance columns as
    `{{ 'true' if relation_exists else 'false' }} as source_relation_available`.
    """
    out = set(re.findall(r"\bnull::[a-z0-9 ]+\s+as\s+([a-z_][a-z0-9_]*)", branch, re.I))
    out |= {m.group(1).lower()
            for m in re.finditer(r"as\s+([a-z_][a-z0-9_]*)", branch, re.I)}
    return out - SQL_KEYWORDS


shape_problems = []
for vendor in VENDOR_STAGING:
    f = STAGING_DIR / f"{vendor}.sql"
    if not f.exists():
        shape_problems.append(f"{vendor}: file missing")
        continue
    sql = f.read_text()
    real_text, degraded = branch_texts(sql)
    if not real_text and not degraded:
        shape_problems.append(
            f"{vendor}: no if/else guard found — a degrade-aware model must have both")
        continue
    # THE ASSERTION, and the direction matters: every column `renamed` FORWARDS
    # must be SPELLED by the degraded branch.
    #
    # It is not "every column the degraded branch spells is forwarded" (the reverse
    # is harmless — a spelled-but-unforwarded column just does not appear), and it
    # is not "the two branches alias the same set" either. The real branch is
    # `select *` from the relation, so it always has every column; only the
    # degraded branch has to enumerate them, and a column `renamed` forwards that
    # it does not enumerate is a column that does not EXIST on a pre-card slot.
    #
    # `_sdc_extracted_at` is the documented exception: the degraded branch spells it
    # under its RAW name while `renamed` forwards it as `_extracted_at`, which is
    # the shape stg_inv_stockout_events.sql explains at length.
    unspelled = sorted(renamed_forwards(sql) - degraded_spells(degraded)
                       - {"_sdc_extracted_at"})
    if unspelled:
        shape_problems.append(
            f"{vendor}: degraded branch does not spell {unspelled} — a downstream "
            f"model selecting them fails to compile on a pre-card slot")
assert not shape_problems, "degraded-branch shape problems: " + "; ".join(shape_problems)
print("every vendor staging model's degraded branch spells the columns it forwards")

# ...and every one of the six must actually PUBLISH the provenance pair (t_98515f00).
#
# The assertion above covers one direction only: a column `renamed` FORWARDS must be
# spelled by the degraded branch. A model that never emits the provenance columns AT
# ALL forwards nothing to spell, so it satisfies that check vacuously — which is how
# `stg_inv_supplier_delivery_schedules` shipped with no `source_relation_available`
# and no `_extract_source` on EITHER branch while this guard stayed green on all six
# (measured on dev 106, 2026-11-16: five of six models carry the column, this one did
# not). Nothing referenced it, so no test went red; but that model is the one a BI
# consumer opens to ask "does any DSD vendor schedule a visit?", and its degraded
# branch is a typed empty set — so without the pair, an empty table on a pre-card slot
# reads as "no vendor schedules anything" with no way to tell the two apart.
#
# The family contract is therefore: a guarded vendor model publishes BOTH columns, as
# Jinja literals inside `renamed` (so both branches compile without a source
# reference). This is the invariant the shape check cannot see.
PROVENANCE_COLUMNS = ("source_relation_available", "_extract_source")

provenance_problems = []
for vendor in VENDOR_STAGING:
    f = STAGING_DIR / f"{vendor}.sql"
    if not f.exists():
        continue  # already reported by the shape check above
    sql = f.read_text()
    renamed_body = sql.rsplit("renamed as (", 1)[-1] if "renamed as (" in sql else ""
    aliased = {m.lower() for m in re.findall(r"\bas\s+([a-z_][a-z0-9_]*)", renamed_body, re.I)}
    missing = [c for c in PROVENANCE_COLUMNS if c not in aliased]
    if missing:
        provenance_problems.append(
            f"{vendor}: `renamed` never produces {missing}, so the live and degraded "
            f"branches are indistinguishable from the data")
assert not provenance_problems, ("provenance problems: " + "; ".join(provenance_problems))
print("all six vendor staging models publish source_relation_available + _extract_source")

# 10. The AGENTS.md source-table contract must AGREE with the ingest registry
# (t_b332c9f7).
#
# This doc's count has now drifted TWICE — it read 27, was corrected to 29, and
# neither matched what the pipeline actually loaded (34 before this card). Every
# drift was silent: nothing in the repo compared the two, so the number was
# maintained by hand and went stale the moment a card added a route. The fix is not
# a better number, it is a CHECK that fails when the two disagree.
#
# It lives here rather than in a test because this file already walks the project
# YAML, and the registry it must agree with is a Python literal in
# airflow/dags/grocery_ingest_api.py — so it reads that with `ast` rather than a
# regex. A regex probe undercounted SOURCE_RELATIONS badly (the dict is
# hand-aligned, and the alignment made the pattern skip entries), which is how a
# first attempt "verified" a wrong number. Read the literal.
import ast

# PROJ is `.../airflow/dbt/grocery`:
#   parents[0] = dbt, parents[1] = airflow, parents[2] = repo root
# The DAG registry is a sibling of `dbt/` under `airflow/`, and AGENTS.md is the
# repo-root file. Both of these were off by one in a first attempt, which made the
# guard read a non-existent path — the failure mode being guarded against is a
# silent one, so a guard that cannot find its own inputs must say so loudly rather
# than skip.
DAG_FILE = PROJ.parents[1] / "dags" / "grocery_ingest_api.py"
AGENTS_MD = PROJ.parents[2] / "AGENTS.md"

for p in (DAG_FILE, AGENTS_MD):
    assert p.exists(), (
        f"contract guard cannot read {p} — resolved from PROJ={PROJ}. If the "
        f"project moved, fix the path here rather than deleting the check.")

registry = {}
for node in ast.parse(DAG_FILE.read_text()).body:
    if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
        name = node.targets[0].id
        if name in ("TABLE_CONFIGS", "SOURCE_RELATIONS"):
            registry[name] = ast.literal_eval(node.value)

assert "SOURCE_RELATIONS" in registry, "SOURCE_RELATIONS not found in the ingest DAG"
loaded = set(registry["SOURCE_RELATIONS"].values())

ag_txt = AGENTS_MD.read_text()
stated = re.search(r"expects these (\d+) source tables", ag_txt)
assert stated, "AGENTS.md no longer states a source-table count"
stated_n = int(stated.group(1))

doc_rows = re.findall(r"^\|\s*([a-z]+)\s*\|\s*([a-z_]+)\s*\|\s*(stg_[a-z_]+)\s*\|",
                      ag_txt, re.M)
documented = {f"{r[0]}.{r[1]}" for r in doc_rows}

print(f"AGENTS.md: states {stated_n}, table has {len(doc_rows)} rows "
      f"({len(documented)} distinct)")
print(f"ingest registry: {len(registry['SOURCE_RELATIONS'])} relations "
      f"({len(loaded)} distinct)")

# The stated count must equal the row count, or the number a reader trusts is not
# the table they are looking at.
assert stated_n == len(doc_rows), (
    f"AGENTS.md says {stated_n} source tables but its table has {len(doc_rows)} rows")

# Every relation the ingest loads must be documented, and every documented relation
# must be one the ingest loads. Either direction alone is enough to be wrong: a
# missing row hides a table a downstream agent needs, and an extra row describes a
# relation that does not exist.
missing = sorted(loaded - documented)
extra = sorted(documented - loaded)
if missing:
    print("MISSING from AGENTS.md (ingested but undocumented):")
    for r in missing:
        print("   ", r)
if extra:
    print("EXTRA in AGENTS.md (documented but not ingested):")
    for r in extra:
        print("   ", r)
assert not missing and not extra, (
    f"AGENTS.md contract is out of sync with the ingest registry: "
    f"{len(missing)} missing, {len(extra)} extra")

print("AGENTS.md contract agrees with the ingest registry")

# 9. NO column anywhere may declare BOTH `tests` and `data_tests`. dbt rejects it
# at parse time with "Invalid test config: cannot have both 'tests' and
# 'data_tests' defined" — and a YAML parse check cannot see the error, because
# the document is valid YAML; only `dbt build` catches it. This bit the
# lost_quantity column on its first run.
both = []
for p in PROJ.rglob("*.yml"):
    if "dbt_packages" in p.parts or "target" in p.parts:
        continue
    doc = yaml.safe_load(p.read_text()) or {}
    # Not every yml in the project has a `models:` list, and some spell it as a
    # scalar — this walk is a guard over the whole project, so it has to tolerate
    # whatever shape it finds rather than assume the two files it was written for.
    models = doc.get("models")
    if not isinstance(models, list):
        continue
    for model in models:
        if not isinstance(model, dict):
            continue
        for col in model.get("columns") or []:
            if isinstance(col, dict) and "tests" in col and "data_tests" in col:
                both.append(f"{p.name}:{model.get('name')}.{col.get('name')}")
assert not both, f"columns declaring both tests and data_tests: {both}"
print("no column declares both tests and data_tests (all yml checked)")
sys.exit(0)