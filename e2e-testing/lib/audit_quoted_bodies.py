#!/usr/bin/env python3
"""audit_quoted_bodies.py — the engine behind e2e-testing/test-harness-quoting.sh.

A single-quoted ``bash -c '…'`` body is ONE argument. An apostrophe inside it
(``the cycle's run``) ends the string early; bash then hands the rest of the
intended program to ``bash -c`` as extra argv ($0, $1, …), which it does not
execute — no error, no failure, the later commands simply never run. ``bash -n``
cannot see it either, because the quotes re-sync on the next apostrophe. That is
how the full cycle left ``grocery_retention`` and ``grocery_semantic_serve``
paused on test/107 (2026-11-23, t_f4bd4e9b) while the only symptom in the phase
log was ``line 711: ambiguous redirect``.

Static and offline: reads every ``*.sh`` under ROOT, models enough shell quoting
to know whether a ``bash -c '`` opener is real code (not a comment, and not
inside an ``err "…"`` message or a quoted string), then checks the quoted span:

  * the character that ENDS it — if a letter/digit sits on both sides of that
    quote it is an apostrophe inside a word (``comment's``), not a terminator;
  * what FOLLOWS it on that line — a separator (``|``, ``&&``, ``;``, ``2>``,
    ``)``, EOL, …) is the normal shape; prose is the signature of a body that
    ended early and left the rest of the program as argv.

What the scanner models, and what it does NOT. It tracks single quotes, double
quotes, `#` comments, backslash escapes, command substitution inside double
quotes (`"$( … )"`, which is code again), and heredoc bodies (text, not code —
their apostrophes must not put the scanner into a quote state that hides a real
opener later in the file). It does not model `${…}` nesting or `case`/`if`
grammar, and it does not need to: neither changes whether a `'` opens a string.

When a `$( … )` inside double quotes has quotes that do not balance — which is
the shape a broken body leaves — the scanner treats everything after it as code
rather than giving up on the file. That over-reports at worst; it never goes
blind, because a guard that silently skips half a file is the bug it exists to
catch.

Usage: python3 audit_quoted_bodies.py [ROOT]     (default: this file's repo)
Exit:  0 clean · 1 findings · 2 bad invocation
"""

from __future__ import annotations

import bisect
import os
import re
import sys

# `bash -c '`, `sh -c '`, `dash -c '`, and the combined/leading-flag forms
# (`bash -lc '`, `sh -e -c '`). Deliberately not `-ce`-style trailing flags: the
# tree has none, and a wider pattern buys false positives, not coverage.
OPENER = re.compile(r"\b(bash|sh|dash)\s+(?:-[A-Za-z]+\s+)*-[A-Za-z]*c\s+'")

SKIP_DIRS = {".git", "node_modules", "__pycache__", ".venv", "venv"}

# After the closing quote these are legitimate shell continuations. Anything
# else on the line is prose — the shape a broken body leaves behind.
_LEAD_OK = "|&;)({}#\\`"


def _match_cmdsub(text: str, start: int) -> int | None:
    """`text[start:start+2] == '$('`; return the index of its closing ')'."""
    depth = 0
    i = start + 1
    n = len(text)
    while i < n:
        c = text[i]
        if c == "\\":
            i += 2
            continue
        if c == "'":
            j = text.find("'", i + 1)
            if j < 0:
                return None
            i = j + 1
            continue
        if c == '"':
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if c == "(":
            depth += 1
            i += 1
            continue
        if c == ")":
            depth -= 1
            if depth == 0:
                return i
            i += 1
            continue
        i += 1
    return None


_HEREDOC_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _parse_heredoc(text: str, i: int):
    """`text[i:i+2] == '<<'`; -> (delimiter, strip_tabs, index_after_operator) or None.

    Only a word-shaped delimiter counts. That is what keeps `$((1 << 2))` out:
    a heredoc operator is always followed by a NAME, an arithmetic shift by an
    expression, and a delimiter that is never found would swallow the file.
    """
    n = len(text)
    j = i + 2
    if j >= n:
        return None
    strip_tabs = text[j] == "-"
    if strip_tabs:
        j += 1
    while j < n and text[j] in " \t":
        j += 1
    if j >= n:
        return None
    if text[j] in "'\"":
        q = text[j]
        k = text.find(q, j + 1)
        if k < 0:
            return None
        delim = text[j + 1 : k]
        return (delim, strip_tabs, k + 1) if delim else None
    m = _HEREDOC_WORD.match(text, j)
    if not m:
        return None
    return (m.group(0), strip_tabs, m.end())


def _skip_heredocs(text: str, i: int, pending: list[tuple[str, bool]]) -> int | None:
    """Index after the bodies of `pending` heredocs; None if a delimiter is missing."""
    n = len(text)
    for delim, strip_tabs in pending:
        found = False
        while i < n:
            eol = text.find("\n", i)
            if eol < 0:
                return None
            line = text[i:eol].rstrip("\r")
            if (line.lstrip("\t") if strip_tabs else line) == delim:
                i = eol + 1
                found = True
                break
            i = eol + 1
        if not found:
            return None
    return i


def code_spans(text: str) -> list[tuple[int, int]]:
    """Half-open [start, end) ranges of `text` that are shell CODE.

    Excluded: single-quoted strings, double-quoted strings, `#` comments,
    heredoc BODIES, and escapes. Two of these matter for false negatives as
    much as false positives:

      * a command substitution inside double quotes (`"$( … )"`) is code again —
        the shell parses its single quotes normally — so it is scanned
        recursively; skipping it would hide the very sites that sit in
        `ret_out="$(docker exec … sh -c '…')"`;
      * a heredoc body is TEXT. Its apostrophes are not quotes, and leaving
        them in the code stream would put the scanner into a single-quote
        state that hides every real opener after it in the same file.
    """
    spans: list[tuple[int, int]] = []
    n = len(text)
    ctx = "code"
    seg_start = 0
    i = 0
    pending: list[tuple[str, bool]] = []

    def close_seg(end: int) -> None:
        if end > seg_start:
            spans.append((seg_start, end))

    while i < n:
        c = text[i]
        if ctx == "code":
            if c == "\\":
                i += 2
            elif c == "'":
                close_seg(i)
                ctx = "sq"
                i += 1
            elif c == '"':
                close_seg(i)
                ctx = "dq"
                i += 1
            elif c == "#" and (i == 0 or text[i - 1] in " \t\n;|&()<>"):
                close_seg(i)
                ctx = "comment"
                i += 1
            elif (
                text.startswith("<<", i)
                and not text.startswith("<<<", i)
                and text[i - 1 : i] != "<"
            ):
                h = _parse_heredoc(text, i)
                if h is None:
                    i += 2
                else:
                    pending.append((h[0], h[1]))
                    i = h[2]
            elif c == "\n" and pending:
                end = _skip_heredocs(text, i + 1, pending)
                pending = []
                if end is None:
                    # An unterminated heredoc must not blind the rest of the
                    # file: keep scanning it as code (loud beats silent).
                    i += 1
                else:
                    close_seg(i)
                    seg_start = end
                    i = end
            else:
                i += 1
        elif ctx == "sq":
            if c == "'":
                ctx = "code"
                seg_start = i + 1
            i += 1
        elif ctx == "dq":
            if c == "\\":
                i += 2
            elif c == '"':
                ctx = "code"
                seg_start = i + 1
                i += 1
            elif c == "$" and i + 1 < n and text[i + 1] == "(":
                end = _match_cmdsub(text, i)
                off = i + 2
                if end is None:
                    # The substitution's own quotes do not balance, which is the
                    # shape a broken `sh -c '…'` body leaves. Treat everything
                    # from here to EOF as code: a loud report beats a silent miss.
                    for s, e in code_spans(text[off:]):
                        spans.append((off + s, off + e))
                    return spans
                for s, e in code_spans(text[off:end]):
                    spans.append((off + s, off + e))
                i = end + 1
            elif c == "`":
                end = text.find("`", i + 1)
                off = i + 1
                if end < 0:
                    for s, e in code_spans(text[off:]):
                        spans.append((off + s, off + e))
                    return spans
                for s, e in code_spans(text[off:end]):
                    spans.append((off + s, off + e))
                i = end + 1
            else:
                i += 1
        else:  # comment
            if c == "\n":
                ctx = "code"
                seg_start = i + 1
            i += 1

    close_seg(n)
    return spans


def _in_spans(spans: list[tuple[int, int]], starts: list[int], pos: int) -> bool:
    k = bisect.bisect_right(starts, pos) - 1
    return k >= 0 and pos < spans[k][1]


def _ok_after(rest: str) -> bool:
    """True when what follows the closing quote is a shell separator, not prose."""
    s = rest.strip()
    if not s:
        return True
    if s[0] in _LEAD_OK:
        return True
    if s[0] in "<>":
        return True
    if s[0].isdigit():
        return bool(re.match(r"^\d*(?:>>?|<<?)", s))
    return False


def _line_of(text: str, pos: int) -> int:
    return text.count("\n", 0, pos) + 1


def audit_text(rel: str, text: str) -> list[str]:
    findings: list[str] = []
    spans = code_spans(text)
    starts = [s for s, _ in spans]

    for m in OPENER.finditer(text):
        if not _in_spans(spans, starts, m.start()):
            continue
        shell = m.group(1)
        open_line = _line_of(text, m.start())
        open_q = m.end() - 1
        close_q = text.find("'", open_q + 1)
        where = f"{rel}:{open_line}"

        if close_q < 0:
            findings.append(
                f"{where}: the single-quoted `{shell} -c` body opened here never "
                f"closes — `bash -n` would reject the file, so this is reported "
                f"only to name the site)"
            )
            continue

        close_line = _line_of(text, close_q)
        eol = text.find("\n", close_q)
        if eol < 0:
            eol = len(text)
        rest = text[close_q + 1 : eol]

        # 1. the quote that ended the span sits INSIDE a word: an apostrophe.
        if (
            0 < close_q
            and text[close_q - 1].isalnum()
            and close_q + 1 < len(text)
            and text[close_q + 1].isalnum()
        ):
            w0 = close_q
            while w0 > 0 and text[w0 - 1].isalnum():
                w0 -= 1
            w1 = close_q + 1
            while w1 < len(text) and text[w1].isalnum():
                w1 += 1
            findings.append(
                f'{where}: apostrophe inside the single-quoted `{shell} -c` body '
                f'(span opens here, and the quote that ends it at line {close_line} '
                f'is inside the word "{text[w0:w1]}") — it terminates the body, so '
                f"every later line becomes argv to `{shell} -c` instead of a command "
                f"and silently never runs. Rephrase the possessive."
            )
            continue

        # 2. prose after the closing quote: a body that ended early.
        if not _ok_after(rest):
            tail = rest.strip()
            if len(tail) > 60:
                tail = tail[:57] + "..."
            findings.append(
                f'{where}: the single-quoted `{shell} -c` body opened here closes at '
                f'line {close_line} and is followed by prose ("{tail}") instead of a '
                f"separator — if the body holds an apostrophe, bash passed everything "
                f"after it to `{shell} -c` as argv and never ran it."
            )
    return findings


def iter_shell_files(root: str):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
        for name in sorted(filenames):
            if name.endswith(".sh"):
                yield os.path.join(dirpath, name)


def default_root() -> str:
    """The repo this engine lives in: `<repo>/e2e-testing/lib/this-file` -> `<repo>`.

    Layout-based on purpose. Climbing to the nearest `.git` wanders into an
    enclosing repo whenever a checkout sits inside one — a kanban workspace
    under ~/.hermes resolved to ~/.hermes and scanned 2,363 unrelated scripts.
    """
    return os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )


def main(argv: list[str]) -> int:
    explicit = len(argv) > 1
    root = os.path.abspath(argv[1]) if explicit else default_root()
    if not os.path.isdir(root):
        print(f"audit_quoted_bodies: not a directory: {root}", file=sys.stderr)
        return 2
    if not explicit:
        # Refuse to scan a guessed root that is not this file's own repo: a
        # silent scan of the wrong tree is the failure this guard exists for.
        probe = os.path.join(root, "e2e-testing", "lib", os.path.basename(__file__))
        if os.path.abspath(probe) != os.path.abspath(__file__):
            print(
                f"audit_quoted_bodies: {root} does not look like this engine's "
                f"repo (expected {probe}); pass ROOT explicitly",
                file=sys.stderr,
            )
            return 2

    findings: list[str] = []
    scanned = 0
    for path in iter_shell_files(root):
        scanned += 1
        rel = os.path.relpath(path, root)
        try:
            with open(path, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
        except OSError as exc:
            findings.append(f"{rel}: unreadable ({exc})")
            continue
        findings.extend(audit_text(rel, text))

    for f in findings:
        print(f)
    print(
        f"quoted-body audit: {scanned} shell files scanned in {root}, "
        f"{len(findings)} finding(s)"
    )
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
