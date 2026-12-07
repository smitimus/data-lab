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
emitted into a select list. For those lines an apostrophe is a failure — the
strict rule, kept deliberately: it catches the backtick+apostrophe shape that
broke the build and every arrangement of it, at the cost of flagging an
apostrophe that would have compiled. An apostrophe alone in a leading `--` line
at depth 0 is extremely common in this project's prose and is fine.

HOW DEPTH IS COMPUTED (t_f515ef1f). Depth must mean real SQL nesting, so every
line is reduced to the SQL code it contributes before the brackets are counted:
Jinja is removed, a single-quoted literal is removed (its brackets are data, and
the literal state carries across lines), and the trailing `--` comment is
removed. Only then does `depth += code.count("(") - code.count(")")` run. Before
this, brackets inside prose or inside a literal moved the counter exactly as SQL
nesting did — a comment parenthetical such as

    -- same clock. Both clocks are BUSINESS clocks as of t_7b8b7610 (this model's is

took depth 0 -> 1, so the next comment line carrying an apostrophe was reported
as an in-list comment, over two comments dbt emitted verbatim into a model that
compiled and built (t_38cf5fbe). This project uses no `/* */` block comments and
no `$$`-quoted strings in models/ or tests/, so `--` and single quotes are the
whole lexical surface the tracker needs to know about.

The controls at the bottom of main() are part of the guard, not decoration: the
leaked-comment one shows the escape shape is still recognised, the positive one
shows the CT107 shape is still reported, and the two negative ones show that a
prose parenthetical and a bracket inside a literal no longer move the counter.
A guard that cannot be shown both to fail and to stay quiet is just a regex.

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

# `{{ ... }}` and `{% ... %}`; removed before the quote/comment scan so a Jinja
# expression's own quotes and brackets are never mistaken for SQL syntax.
JINJA = re.compile(r"\{[%{].*?[%}]\}")


def sql_code(line: str, in_literal: bool = False):
    """Reduce one raw source line to the SQL code it contributes.

    Returns (code, in_literal). Removes Jinja, the contents of single-quoted
    literals (`''` is an escaped quote; the state carries to the next line so a
    multi-line literal is not half-counted) and the trailing `--` comment.
    Brackets in any of that removed text are data or prose, never SQL nesting.
    """
    code = JINJA.sub("", line)
    kept = []
    i = 0
    n = len(code)
    quote = in_literal
    while i < n:
        ch = code[i]
        if quote:
            if ch == "'":
                if i + 1 < n and code[i + 1] == "'":
                    i += 2          # escaped quote inside the literal
                    continue
                quote = False
            i += 1
            continue
        if ch == "'":
            quote = True
            i += 1
            continue
        if ch == "-" and i + 1 < n and code[i + 1] == "-":
            break                   # rest of the line is comment text
        kept.append(ch)
        i += 1
    return "".join(kept), quote


def scan_lines(lines):
    """Report `--` comment lines that sit inside real SQL parentheses."""
    findings = []
    depth = 0
    in_literal = False
    for lineno, raw in enumerate(lines, 1):
        stripped = raw.strip()
        code, in_literal = sql_code(raw, in_literal)
        if stripped.startswith("--") and depth > 0 and "'" in stripped:
            findings.append(
                (lineno, "apostrophe in an in-list comment (apostrophe)",
                 stripped))
        depth += code.count("(") - code.count(")")
    return findings


def scan(path: pathlib.Path) -> list:
    return scan_lines(path.read_text().splitlines())


# Positive: the CT107 shape — a backtick phrase and an apostrophe in a comment
# that really is inside a select list — must be reported on its own line.
TEETH_IN_LIST = [
    "select",
    "    coalesce(",
    "        a,",
    "        -- (see check_project_yaml.py's note on stg_inv_suppliers): a value one",
    "        b",
    "    ) as c",
]

# Negative: comment prose with an unmatched `(` and a later comment line with an
# apostrophe (int_customer_household.sql:151-153 before t_38cf5fbe). No code
# bracket exists, so nothing is in a select list.
TEETH_PROSE = [
    "-- same clock. Both clocks are BUSINESS clocks as of t_7b8b7610 (this model's is",
    "-- mart_loyalty_rfm's is the newest parented transaction_date in the point",
    "select 1 as n",
]

# Negative: brackets inside quoted literals are data, not nesting.
TEETH_LITERAL = [
    "select '(' as open_paren, 'a -- b' as dashes,",
    "    -- don't let these move the counter",
    "    1 as n",
]

CONTROLS = [
    ("an apostrophe in an in-list comment is reported", TEETH_IN_LIST, [4]),
    ("a prose parenthetical is not reported", TEETH_PROSE, []),
    ("brackets in a quoted literal are not counted", TEETH_LITERAL, []),
]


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

    # The leaked-comment shape is detected by its own regex over hardcoded
    # lines, so it is independent of the depth tracker and survives any change
    # to it.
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

    # Depth-tracker controls: must fire on the real hazard and stay quiet on
    # the prose/literal shapes that used to be false positives.
    for label, lines, expected in CONTROLS:
        got = [line for line, _why, _text in scan_lines(lines)]
        if got != expected:
            print(f"FAIL control: {label} — expected hits at {expected}, "
                  f"got {got}")
            problems.append(("control", 0, f"control wrong: {label}", ""))
        else:
            print(f"PASS control: {label}")

    print()
    if problems:
        print(f"{len(problems)} problem(s) in {checked} file(s)")
        return 1
    print(f"clean: {checked} files, no comment inside parentheses carries an "
          f"apostrophe")
    return 0


if __name__ == "__main__":
    sys.exit(main())
