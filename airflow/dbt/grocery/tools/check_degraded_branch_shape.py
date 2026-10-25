#!/usr/bin/env python3
"""
Negative control for the degraded-branch shape guard (t_b332c9f7).
================================================================
Run inside an airflow container that can import yaml and reach the dbt project:

    docker exec airflow-scheduler python /opt/airflow/dbt/grocery/tools/check_degraded_branch_shape.py

Exit 0 = the guard still catches the defect it exists for. Exit 1 = it does not.

WHY THIS FILE EXISTS. ``tools/check_project_yaml.py`` asserts that every
degrade-aware staging model's empty branch spells every column its ``renamed`` CTE
forwards — the rule that stops a mart failing to compile on a slot predating
verisim t_57b1a1ab. That assertion was written once, passed on the first run, and
was WRONG: it compared the wrong two sets and so passed just as happily on a
deliberately broken model. A guard that cannot be shown to fail is not a guard.

The defect it must catch, verbatim from the incident (test CT107,
``dbt run --select mart_vendor_performance``):

    Database Error in model mart_vendor_performance
      column s.source_relation_available does not exist

``mart_vendor_performance`` selects that column off ``stg_inv_suppliers``, whose
degraded branch did not spell it. So the break to make here is in the DEGRADED
BRANCH, not in ``renamed``:

  * breaking ``renamed`` (dropping the forward) is HARMLESS and correctly not
    caught — the column still exists in the empty set, it is merely not selected;
  * breaking the DEGRADED BRANCH (dropping the spelling) is the real defect: the
    column vanishes from the model on exactly the slots the degradation exists to
    protect.

Two earlier attempts failed in instructive ways and are recorded here so nobody
re-treads them:

  1. Scanning the degraded branch with a bare-forward regex (``^\\s*(\\w+)\\s*,$``)
     reported all six provenance columns MISSING, because they are spelled as
     Jinja expressions — ``{{ ... }} as source_relation_available`` — not as bare
     forwards. The guard cried wolf on a healthy tree.
  2. Subtracting the degraded branch's aliases from ``renamed``'s bare forwards
     passed on a model broken in ``renamed``, because the degraded branch still
     contained those names, so the set difference was empty.

What survives is: read ``renamed``'s BARE forwards (what it takes from the source
CTE by name) and require the degraded branch to SPELL each one (by typed-NULL
alias or Jinja alias). That is the direction in which an omission is a defect.
"""

import pathlib
import re
import sys

PROJ = pathlib.Path(__file__).resolve().parents[1]
STAGING_DIR = PROJ / "models" / "staging"
VENDOR_STAGING = (
    "stg_inv_suppliers",
    "stg_inv_supplier_delivery_schedules",
    "stg_inv_short_ship_events",
    "stg_inv_supplier_credit_memos",
    "stg_inv_dsd_deliveries",
    "stg_inv_dsd_delivery_items",
)
SQL_KEYWORDS = {
    "select", "from", "where", "and", "or", "not", "as", "on", "group", "order",
    "by", "case", "when", "then", "else", "end", "join", "left", "inner", "null",
    "true", "false", "with", "limit", "union", "all", "distinct", "having",
}


def branch_texts(sql):
    arms = re.split(r"\{%-?\s*(?:if|else)\b[^%]*-?%\}", sql)
    return (arms[1], arms[2]) if len(arms) >= 3 else ("", "")


def renamed_forwards(sql):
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


def degraded_spells(branch):
    out = set(re.findall(r"\bnull::[a-z0-9 ]+\s+as\s+([a-z_][a-z0-9_]*)", branch, re.I))
    out |= {m.group(1).lower()
            for m in re.finditer(r"as\s+([a-z_][a-z0-9_]*)", branch, re.I)}
    return out - SQL_KEYWORDS


def unspelled(sql):
    """Columns `renamed` forwards that the degraded branch does not spell."""
    _real, degraded = branch_texts(sql)
    return sorted(renamed_forwards(sql) - degraded_spells(degraded)
                  - {"_sdc_extracted_at"})


def main():
    failures = []

    # 1. The healthy tree must be clean for all six models.
    for vendor in VENDOR_STAGING:
        f = STAGING_DIR / f"{vendor}.sql"
        if not f.exists():
            failures.append(f"{vendor}: file missing")
            continue
        got = unspelled(f.read_text())
        if got:
            failures.append(f"{vendor}: healthy tree already unspelled {got}")

    # 2. Each model, broken in its DEGRADED BRANCH, must be reported.
    #
    # The break must be a column that is genuinely FORWARDED from the degraded
    # branch — not one a model computes in `renamed`. All six guard-aware models
    # now derive their provenance columns (`source_relation_available` /
    # `_extract_source`) with a Jinja expression inside `renamed`, so there is
    # nothing for the degraded arm to spell for those and the branch does not need
    # to — which is correct SQL, not a gap. (stg_inv_suppliers used to forward
    # `source_relation_available` bare from the degraded arm, which is what made the
    # mart fail on a pre-card slot; t_e242247b moved it into `renamed` like the
    # other five, so no model is special-cased here any more.)
    #
    # So the break is chosen per model: the first column the degraded branch
    # actually spells with a typed NULL alias AND `renamed` forwards bare.
    # If a model has no such column the control says so rather than passing
    # vacuously — a control that cannot break anything proves nothing.
    for vendor in VENDOR_STAGING:
        f = STAGING_DIR / f"{vendor}.sql"
        if not f.exists():
            continue
        good = f.read_text()
        _real, degraded = branch_texts(good)
        forwarded = renamed_forwards(good)
        spelled = degraded_spells(degraded)

        breakable = sorted(forwarded & spelled - {"_sdc_extracted_at"})
        if not breakable:
            failures.append(
                f"{vendor}: no column is both forwarded and spelled, so this model "
                f"cannot be broken — the control would pass vacuously here "
                f"(forwarded={sorted(forwarded)}, spelled={sorted(spelled)})")
            continue

        # Try EVERY breakable column rather than only the alphabetically first.
        # The first version broke `breakable[0]` and gave up if it could not find
        # that column's spelling — which coupled the control to column NAMES and to
        # column ORDER. It passed for months on luck: stg_inv_dsd_deliveries only
        # worked because `delivery_date` sorted first and happened to be a bare
        # forward. Casting that column (`delivery_date::date`, t_e242247b) moved
        # breakable[0] to `dsd_delivery_id`, and the control reported "could not
        # locate its degraded-branch spelling" on a genuinely healthy model.
        #
        # Two spellings to look for, and the typed-NULL one may follow `select`:
        # the degraded arm's FIRST column is spelled `select null::text as x,`, not
        # `null::text as x,`, so anchoring on `^\s*null::` misses exactly the column
        # the loop reaches first.
        column = None
        broken = None
        for candidate in breakable:
            m = re.search(
                r"^\s*(?:select\s+)?null::[a-z0-9 ()]+\s+as\s+" + candidate + r"\s*,\s*$",
                degraded, re.M | re.I) \
                or re.search(r"^\s*\{\{.*?\}\}\s+as\s+" + candidate + r"\s*,\s*$",
                             degraded, re.M | re.I | re.S)
            if m:
                column = candidate
                broken = good.replace(m.group(0), "", 1)
                break
        if broken is None:
            failures.append(
                f"{vendor}: found {breakable} forwardable+spellable but could not "
                f"locate any of their degraded-branch spellings to remove")
            continue
        assert broken != good, f"{vendor}: negative control did not modify the file"
        got = unspelled(broken)
        if column not in got:
            failures.append(
                f"{vendor}: removing the degraded-branch spelling of {column} was "
                f"NOT reported (got {got}) — the guard is decorative")
        else:
            print(f"OK   {vendor}: dropping {column} from the degraded branch is caught")

    if failures:
        print()
        for f in failures:
            print(f"FAIL {f}")
        return 1
    print()
    print(f"all {len(VENDOR_STAGING)} models: guard is live (healthy clean, break caught)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
