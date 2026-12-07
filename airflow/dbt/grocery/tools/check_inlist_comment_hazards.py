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
Jinja is removed with its delimiter tracked across lines (`{{ }}`, `{% %}` and
`{# #}` — dbt renders Jinja before it looks at SQL, so a Jinja expression or
comment may span lines, and nothing inside one is SQL); a single-quoted literal
is removed (its brackets are data, and the literal state carries across lines);
and the trailing `--` comment is removed. Only then does
`depth += code.count("(") - code.count(")")` run. Before this, brackets inside
prose or inside a literal moved the counter exactly as SQL nesting did — a
comment parenthetical such as

    -- same clock. Both clocks are BUSINESS clocks as of t_7b8b7610 (this model's is

took depth 0 -> 1, so the next comment line carrying an apostrophe was reported
as an in-list comment, over two comments dbt emitted verbatim into a model that
compiled and built (t_38cf5fbe). This project uses no `/* */` block comments, no
`$$`-quoted strings and no `E'...'` escape-string literals in models/ or tests/
(measured over the 153 .sql: `/*` occurs nowhere, the only `*/` tokens are cron
expressions inside comments, and `E'` matches are word tails such as `'IDLE'`),
so `--`, single quotes and the three Jinja delimiter pairs are the whole lexical
surface the tracker needs to know about today. Add a case here before
introducing any of the others.

The controls at the bottom of main() are part of the guard, not decoration: the
leaked-comment one shows the escape shape is still recognised; the positive ones
show the CT107 shape is still reported, including behind a Jinja comment that
carries an apostrophe (which must not switch the literal state on and swallow
the hazard — that fail-open was review round 1's defect); the negative ones show
that prose parentheticals, brackets inside a literal, and brackets inside
Jinja (including a multi-line `{{ config(...) }}`) no longer move the counter.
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

# Jinja opener -> the delimiter that closes it. Tracked across lines: a Jinja
# expression, statement or comment may span lines, and dbt renders Jinja before
# it parses SQL, so nothing inside one of these is SQL.
JINJA_DELIMITERS = (("{{", "}}"), ("{%", "%}"), ("{#", "#}"))


def sql_code(line: str, in_literal: bool = False, jinja: str = ""):
    """Reduce one raw source line to the SQL code it contributes.

    Returns (code, in_literal, jinja). `jinja` is the delimiter that is still
    open ("" when not inside Jinja); the caller threads all three across lines.

    Removes, in one stateful left-to-right pass: Jinja (see JINJA_DELIMITERS —
    an apostrophe or bracket in a Jinja comment or expression is neither SQL
    code nor a SQL quote), the contents of single-quoted literals (`''` is an
    escaped quote; the state carries to the next line so a multi-line literal is
    not half-counted) and the trailing `--` comment. Brackets in any of that
    removed text are data or prose, never SQL nesting.
    """
    kept = []
    i = 0
    n = len(line)
    quote = in_literal
    while i < n:
        if jinja:
            if line.startswith(jinja, i):
                i += 2
                jinja = ""
            else:
                i += 1
            continue
        opened = ""
        for opener, closer in JINJA_DELIMITERS:
            if line.startswith(opener, i):
                opened = closer
                i += 2
                break
        if opened:
            jinja = opened
            continue
        ch = line[i]
        if quote:
            if ch == "'":
                if i + 1 < n and line[i + 1] == "'":
                    i += 2          # escaped quote inside the literal
                    continue
                quote = False
            i += 1
            continue
        if ch == "'":
            quote = True
            i += 1
            continue
        if ch == "-" and i + 1 < n and line[i + 1] == "-":
            break                   # rest of the line is comment text
        kept.append(ch)
        i += 1
    return "".join(kept), quote, jinja


def scan_lines(lines):
    """Report `--` comment lines that sit inside real SQL parentheses."""
    findings = []
    depth = 0
    in_literal = False
    jinja = ""
    for lineno, raw in enumerate(lines, 1):
        stripped = raw.strip()
        jinja_at_start = jinja
        code, in_literal, jinja = sql_code(raw, in_literal, jinja)
        # A line that starts inside a Jinja block is Jinja text, not a SQL
        # comment, even when its first characters are `--`.
        if (not jinja_at_start and stripped.startswith("--")
                and depth > 0 and "'" in stripped):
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

# Positive, fail-open pin (review round 1): a valid Jinja comment carrying an
# apostrophe must not open the literal state and swallow the real in-list hazard
# that follows it. Before the Jinja state was tracked, the apostrophe in
# `don't` did exactly that and this shape came back clean.
TEETH_JINJA_FAILOPEN = ["{# don't split on the if/else tokens #}"] + TEETH_IN_LIST

# Negative: brackets inside a multi-line Jinja block are Jinja, not nesting. If
# the `(` in config counted, the `--` line with an apostrophe would sit at
# depth 1 and be reported (that is how 22 of 153 files read before the fix).
TEETH_JINJA_MULTILINE = [
    "{{",
    "    config(",
    "        materialized='table'",
    "        -- don't let the config brackets move the counter",
    "    )",
    "}}",
    "select 1 as n",
]

# Negative: a `{# ... #}` comment may contain brackets and an apostrophe and
# span lines without moving depth or being reported. Three such blocks exist in
# models/ today (2 files).
TEETH_JINJA_COMMENT = [
    "{# a note ( with an unmatched bracket",
    "   and an apostrophe: don't #}",
    "-- it's at depth 0 and must not be reported",
    "select 1 as n",
]

CONTROLS = [
    ("an apostrophe in an in-list comment is reported", TEETH_IN_LIST, [4]),
    ("the in-list hazard is reported behind a Jinja comment",
     TEETH_JINJA_FAILOPEN, [5]),
    ("a prose parenthetical is not reported", TEETH_PROSE, []),
    ("brackets in a quoted literal are not counted", TEETH_LITERAL, []),
    ("brackets in a multi-line Jinja block are not counted",
     TEETH_JINJA_MULTILINE, []),
    ("a `{# #}` Jinja comment does not move the counter",
     TEETH_JINJA_COMMENT, []),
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
