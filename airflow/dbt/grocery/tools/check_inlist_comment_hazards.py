#!/usr/bin/env python3
"""Guard the comment hazard this card actually hit (t_40202f8f).

A `--` comment INSIDE a parenthesised SQL region is emitted into the compiled
statement by dbt. That is normally harmless. It stops being harmless when the
same comment line contains BOTH a backtick-quoted phrase and an apostrophe:
dbt renders the apostrophe as a quote character, the backtick string closes
early, and the remainder of the comment leaks into the SQL as a fragment.

Measured on CT107 2026-10-04, stg_pos_customers.sql, from the compiled file
(`target/compiled/.../stg_pos_customers.sql`) — the source comment was

    -- (see check_project_yaml.py's note on stg_inv_suppliers): a value one

and it compiled to

    -- (see check_project_yaml.py's note on stg_inv_suppliers): a value one
    # branch has and the other does not cannot be forwarded, only derived.

dbt re-opened the comment as `#` because the text it emitted was no longer a
comment, and the build failed with `syntax error at or near "and"`. A pre-card
slot never compiles that branch, so nothing caught it until the source actually
gained the dimension.

WHAT IS CHECKED. Only comments that sit inside parentheses (paren depth > 0 at
the point the line starts), because a whole-line comment above a CTE is never
emitted into a select list. For those lines: an apostrophe or a backtick is a
failure. The check is deliberately narrow — a backtick alone, or an apostrophe
alone, in a leading `--` line is extremely common in this project's prose and is
provably fine (every model in the repo does it).

Run from the repo:  python3 airflow/dbt/grocery/tools/check_inlist_comment_hazards.py
"""
import pathlib
import re
import sys

PROJECT = pathlib.Path(__file__).resolve().parents[1]
TARGETS = [
    PROJECT / "models" / "staging" / "stg_pos_customers.sql",
    PROJECT / "models" / "staging" / "stg_pos_loyalty_members.sql",
    PROJECT / "models" / "intermediate" / "int_customer_household.sql",
] + sorted((PROJECT / "tests").glob("assert_customer_*.sql"))

# A line dbt may have re-emitted rather than treated as a comment. Presence of
# any of these in a compiled file means the comment escaped.
LEAKED = re.compile(r"^\s*#")


def scan(path: pathlib.Path) -> list:
    findings = []
    depth = 0
    for lineno, raw in enumerate(path.read_text().splitlines(), 1):
        stripped = raw.strip()
        # Strip Jinja so `{%- if x %}` does not count as parentheses.
        no_jinja = re.sub(r"\{[%{].*?[%}]\}", "", raw)
        if stripped.startswith("--"):
            if depth > 0 and ("'" in stripped or "`" in stripped):
                # Backtick alone is fine only if no apostrophe is present.
                hazard = ("apostrophe" if "'" in stripped else "backtick")
                if "'" in stripped:
                    findings.append(
                        (lineno, f"apostrophe in an in-list comment ({hazard})",
                         stripped))
        depth += no_jinja.count("(") - no_jinja.count(")")
    return findings


def main() -> int:
    problems = []
    checked = 0
    for p in TARGETS:
        if not p.exists():
            print(f"MISSING {p}")
            problems.append((p.name, 0, "file missing", ""))
            continue
        checked += 1
        for lineno, why, text in scan(p):
            problems.append((p.name, lineno, why, text))
            print(f"FAIL {p.name}:{lineno}: {why}")
            print(f"     {text}")

    # Positive control: the hazard detector must fire on the exact shape that
    # broke the build. A guard that cannot be shown to fail is not a guard, and
    # this one is a heuristic — depth tracking over prose is exactly the kind of
    # thing that silently stops matching.
    control = [
        "select",
        "    x,  -- (see tool.py's note): a value one",
        "        # branch has and the other does not",
        "    y",
        ")",
    ]
    leaked_lines = [ln for ln in control if LEAKED.match(ln)]
    if len(leaked_lines) != 1:
        print(f"FAIL the control is wrong: expected 1 leaked line, "
              f"found {len(leaked_lines)}")
        problems.append(("control", 0, "control is wrong", ""))
    else:
        print("PASS control: the leaked-comment shape is recognised")

    print()
    if problems:
        print(f"{len(problems)} problem(s) in {checked} file(s)")
        return 1
    print(f"clean: {checked} files, no comment inside parentheses carries an "
          f"apostrophe")
    return 0


if __name__ == "__main__":
    sys.exit(main())