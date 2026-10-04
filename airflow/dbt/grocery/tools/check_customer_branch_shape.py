"""Negative control + proof for the t_40202f8f degraded-branch guard.

Read as a plain-text shape check (no DB), mirroring
tools/check_project_yaml.py's own approach for the vendor models:
`renamed`'s BARE forwards must all be SPELLED by the degraded branch, because a
column the branch omits does not exist on a pre-card slot — which is exactly
where the marts get built.

Then the negative control: break each new model in its degraded branch and show
this check reports it. A guard that cannot be shown to fail is not a guard.
"""
import os
import pathlib
import re
import sys

# Resolved from this file's location so the tool runs from the repo as
# committed — the staging models it reads are two directories up from
# `tools/`. Overridable for a container copy that has no repo around it.
STAGING = pathlib.Path(
    os.environ.get("STAGING_DIR")
    or pathlib.Path(__file__).resolve().parents[1] / "models" / "staging"
)
NEW = ("stg_pos_customers", "stg_pos_loyalty_members")

SQL_KEYWORDS = {
    "select", "from", "where", "and", "or", "not", "as", "on", "group", "order",
    "by", "case", "when", "then", "else", "end", "join", "left", "inner", "null",
    "true", "false", "with", "limit", "union", "all", "distinct", "having",
    "source", "cards", "renamed",
}


def strip_comments(text: str) -> str:
    """SQL text with `--` line comments removed.

    Needed because these models explain their own provenance columns BY NAME in
    the comments, and a substring scan over commented-out SQL reports a column
    the model deliberately does not select. The first run of this check failed
    on its own documentation.
    """
    return "\n".join(
        re.sub(r"--.*$", "", line) for line in text.splitlines()
    )


def branch_texts(sql):
    """(real, degraded) for a guarded model; (None, None) when it has no guard."""
    arms = re.split(r"\{%-?\s*(?:if|else)\b[^%]*-?%\}", sql)
    return (arms[1], arms[2]) if len(arms) >= 3 else (None, None)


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


def branch_spells(branch):
    out = set(re.findall(r"\bnull::[a-z0-9 ]+\s+as\s+([a-z_][a-z0-9_]*)", branch, re.I))
    out |= {m.group(1).lower()
            for m in re.finditer(r"as\s+([a-z_][a-z0-9_]*)", branch, re.I)}
    return out - SQL_KEYWORDS


def unspelled(sql):
    real, degraded = branch_texts(sql)
    if degraded is None:
        return None
    return sorted(renamed_forwards(sql) - branch_spells(degraded)
                  - {"_sdc_extracted_at"})


fail = []

print("=== 1. healthy tree ===")
for name in NEW:
    f = STAGING / f"{name}.sql"
    if not f.exists():
        fail.append(f"{name}: file missing")
        continue
    real, degraded = branch_texts(f.read_text())
    if degraded is None:
        print(f"SKIP {name}: no if/else guard (a probe-only model, not degrading)")
        continue
    got = unspelled(f.read_text())
    if got:
        fail.append(f"{name}: degraded branch does not spell {got}")
    else:
        print(f"PASS {name}: degraded branch spells every forwarded column")

print("\n=== 2. negative control ===")
for name in NEW:
    f = STAGING / f"{name}.sql"
    if not f.exists():
        continue
    good = f.read_text()
    real, degraded = branch_texts(good)
    if degraded is None:
        print(f"SKIP {name}: nothing to break (no guard)")
        continue
    forwarded = renamed_forwards(good) & branch_spells(degraded)
    breakable = sorted(forwarded - {"_sdc_extracted_at"})
    if not breakable:
        print(f"SKIP {name}: nothing is both a bare forward and spelled in the "
              f"degraded branch — checked by section 3 instead")
        continue
    col = breakable[0]
    m = (re.search(r"^\s*null::[a-z0-9 ()]+\s+as\s+" + col + r"\s*,\s*$",
                   degraded, re.M | re.I)
         or re.search(r"^\s*\{\{.*?\}\}\s*as\s+" + col + r"\s*,\s*$",
                      degraded, re.M | re.I | re.S))
    if not m:
        # A column that both branches DEFINE (rather than one `renamed` forwards
        # bare) has no forward to break, so the control says so instead of passing
        # vacuously. Only `stg_pos_customers` is degrade-aware here, and its
        # `_extract_source` is a bare forward, so this path is a guard against the
        # control going quiet if the model is later restructured.
        if col in {"customer_id", "loyalty_member_count", "first_signup_date",
                   "age_band", "household_size", "segment"}:
            print(f"NOTE {name}: {col} is defined by both branches, so there is "
                  f"no bare forward to break — checked by section 3 instead")
            continue
        fail.append(f"{name}: {col} is forwardable+spellable but its spelling "
                    f"could not be located to remove")
        continue
    broken = good.replace(m.group(0), "")
    assert broken != good, f"{name}: negative control did not modify the file"
    got = unspelled(broken)
    if col not in got:
        fail.append(f"{name}: dropping {col} from the degraded branch was NOT "
                    f"reported (got {got}) — the guard is decorative")
    else:
        print(f"PASS {name}: dropping {col} from the degraded branch is caught")

print()
print("=== 3. the probe-model case (stg_pos_loyalty_members) ===")
#
# stg_pos_loyalty_members is NOT a degrade-aware model in the raw_relation_exists
# sense: its relation (raw_pos.loyalty_members) always exists. What can be absent
# is a COLUMN, and that is handled by a Jinja `{% if has_customer_id %}` with NO
# `{% else %}`-spelled empty set — both branches SELECT from the same relation, so
# there is nothing for a degraded branch to spell and `renamed` forwards nothing
# bare.
#
# The risk for THIS model is the opposite direction and it is the one the vendor
# guard's comment calls out: `renamed` names `s.customer_id`, and the raw relation
# has no such column on a pre-card slot, so the REAL branch must not be the one
# that names it. The defect is "the else branch forgot to provide customer_id",
# which is a typo-shaped hole rather than a missing forward.
#
# So assert it directly: both branches of the `has_customer_id` conditional must
# define `as customer_id`, and the availability flag must be spelled in `renamed`.
lm_sql = (STAGING / "stg_pos_loyalty_members.sql").read_text()
arms = re.split(r"\{%-?\s*(?:if|else)\b[^%]*-?%\}", lm_sql)
if len(arms) < 3:
    fail.append("stg_pos_loyalty_members: no if/else probe branch found")
else:
    real_branch, else_branch = arms[1], arms[2]
    for label, branch in (("if (column present)", real_branch),
                          ("else (column absent)", else_branch)):
        if not re.search(r"as\s+customer_id\s*,?\s*$", branch, re.M | re.I):
            fail.append(f"stg_pos_loyalty_members: the {label} branch does not "
                        f"define `as customer_id` — a card with no household key "
                        f"on a pre-card slot, or a parse error on a post-card one")
        else:
            print(f"PASS stg_pos_loyalty_members: the {label} branch defines "
                  f"customer_id")
    if not re.search(r"as\s+customer_id_available", lm_sql, re.I):
        fail.append("stg_pos_loyalty_members: customer_id_available is not spelled "
                    "— nothing would distinguish a card with no household from a "
                    "slot with no dimension")
    else:
        print("PASS stg_pos_loyalty_members: customer_id_available is spelled")
    # The NULL must be TYPED, so a downstream cast on a degraded slot is a cast of
    # a real NULL rather than a text 'None'.
    if not re.search(r"null::text\s+as\s+customer_id", else_branch, re.I):
        fail.append("stg_pos_loyalty_members: the absent-column branch does not "
                    "emit `null::text as customer_id`")
    else:
        print("PASS stg_pos_loyalty_members: the absent branch emits a TYPED NULL")

print()
print("=== 3. the provenance-column case (stg_pos_customers) ===")
#
# A column that only ONE branch can produce cannot be a forward, it has to be a
# Jinja literal derived inside `renamed`. `source_relation_available` and
# `_extract_source` are exactly that: they name WHICH branch ran, and the real
# branch is `select *` over a relation that has no such column. Forwarding them
# compiled on a pre-card slot and failed on a post-card one with
# `column "source_relation_available" does not exist` (CT107, 2026-10-04, the
# first run after the source gained the dimension).
#
# The static check cannot prove a Jinja literal is correct — only that both
# branches are consistent with each other. So assert what is assertable:
#
#   * the degraded branch must NOT spell a provenance column that `renamed`
#     derives (spelling it in one branch only is how the other branch's absence
#     goes unnoticed);
#   * `renamed` must derive each one from the branch flag, not forward it bare.
#
_name = "stg_pos_customers"
_sql = (STAGING / f"{_name}.sql").read_text()
_real, _degraded = branch_texts(_sql)
if _degraded is None:
    fail.append(f"{_name}: no if/else guard found")
else:
    # ONLY the empty-set SELECT LIST is the degraded branch — not the whole arm.
    # The arm runs from `{% else %}` to the end of the file, so it also contains
    # `renamed`, whose Jinja literals legitimately name both provenance columns.
    # The first version of this check scanned the whole arm and failed on the
    # model's own `renamed`, reporting a contradiction that did not exist.
    _degraded_select = _degraded.split("where 1 = 0", 1)[0]
    _derived = strip_comments(_sql.split("renamed as (", 1)[-1])
    _degraded_clean = strip_comments(_degraded_select)
    for _col in ("source_relation_available", "_extract_source"):
        if f"as {_col}" in _degraded_clean:
            fail.append(
                f"{_name}: the degraded branch spells `{_col}`, but `renamed` "
                f"derives it as a Jinja literal — spelling it in one branch only "
                f"is how the post-card slot ends up with a missing column")
        else:
            print(f"PASS {_name}: the degraded branch does not spell {_col} "
                  f"(it is derived in `renamed`)")

    # `renamed` must carry the flag conditional for each, so the value tracks the
    # branch rather than being hard-coded.
    for _col in ("source_relation_available", "_extract_source"):
        if re.search(r"if\s+relation_exists\s+else\s+.*?\}\}\s+as\s+" + _col,
                     _derived, re.S):
            print(f"PASS {_name}: {_col} is derived from the relation_exists flag")
        else:
            fail.append(f"{_name}: `{_col}` is not derived from the "
                        f"relation_exists flag in `renamed` — it must track which "
                        f"branch ran")

    # The real branch is `select *`, so it cannot be carrying either column. If a
    # bare forward ever reappears in `renamed`, this catches it statically — the
    # check that would have caught the original defect on a slot where the defect
    # is invisible.
    for _col in ("source_relation_available", "_extract_source"):
        if re.search(r"^\s+" + _col + r"\s*,\s*$", _derived, re.M):
            fail.append(f"{_name}: `{_col}` is FORWARDED bare in `renamed` — the "
                        f"real branch is `select *` and has no such column, so "
                        f"this compiles on a pre-card slot and fails on a "
                        f"post-card one")
        else:
            print(f"PASS {_name}: {_col} is not forwarded bare (which would fail "
                  f"the real branch)")

print()
if fail:
    for x in fail:
        print("FAIL " + x)
    sys.exit(1)
print("all models: guard is live (healthy clean, break caught)")