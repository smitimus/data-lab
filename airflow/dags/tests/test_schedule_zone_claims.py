#!/usr/bin/env python3
"""
schedule-zone claims guard — a UTC cron mapped to ET must name both seasons
===========================================================================

    python3 airflow/dags/tests/test_schedule_zone_claims.py
    python3 airflow/dags/tests/test_schedule_zone_claims.py --root /tmp/wt

Airflow here evaluates every cron in **UTC**: `AIRFLOW__CORE__DEFAULT_TIMEZONE`
is unset and `TZ=America/New_York` in `global.env` only moves the container
clock (`airflow/README.md` » "The 6-hourly cadence",
`grocery_complete_pipeline.py` module docstring). Prose, however, is authored in
EST, so "`05:00 UTC = 00:00 ET`" gets written as one mapping and is wrong for
half the year. The same defect was carded four times, each time fixing only the
sites named in the card body:

  * t_bfa87fa7 (f5238e3) — the EDT-only 6-hourly cadence table
    (`airflow/README.md`, `grocery_complete_pipeline.py` docstring);
  * t_c5eac2a1 (3607fc3, 3186e4a) — `support_complete_pipeline` 04:00 UTC =
    23:00 ET, EST-only;
  * t_a486f213 (3d716ea) — `grocery_retention` 05:00 UTC = 00:00 ET, EST-only
    (`grocery_retention.py:216`, `docs/RETENTION.md`);
  * t_6f59d8dd (0e38c5e) — `05:00Z = 00:00 America/New_York … 00:00:0x local`
    in `docs/RETENTION.md` §3e and `airflow/dags/tools/apply_retention.py`.

This is the static-tier guard that stops site #7. It scans the files where a
schedule claim can live — `airflow/dags/*.py` and `airflow/dags/tools/*.py`
(module docstrings, string literals and comments), `airflow/README.md`,
`docs/RETENTION.md` — one **logical block** at a time (a Markdown paragraph /
list item / table row; a Python comment run or string literal), because the
landed two-zone shapes wrap across lines.

WHAT IS IN SCOPE
----------------
A line/block is a schedule-zone claim when it carries BOTH

  * a UTC schedule token — a 5-field cron expression (`0 5 * * *`,
    `30 */6 * * *`, with at least two `*` fields), or an `HH:MM UTC` /
    `HH:MMZ` / `HH:MM:SSZ` clock; and
  * a local-zone phrase — `ET`, `EST`, `EDT`, `America/New_York` — or a bare
    "local" cutoff wording beside the UTC token (`00:00:0x local`).

A UTC-only quote (`05:00Z` with no ET time at all) is not a claim and passes.

WHAT PASSES
-----------
Only two shapes (t_e1ba77e8):

  (i)  both seasons named with their UTC offsets — `EST` and `EDT` present and
       attached to their own offset (`EST` … `UTC-5`, `EDT` … `UTC-4`; no
       season attached to the other season's offset). This is the landed shape
       at `grocery_retention.py:216`, `support_complete_pipeline.py:51-56`,
       `grocery_complete_pipeline.py:20-25`, `airflow/README.md:362-365`,
       `docs/RETENTION.md:1840` and `apply_retention.py:101-108`.
  (ii) an explicit measurement date — a full `YYYY-MM-DD` anywhere in the block,
       making the local time a dated observation rather than a schedule mapping
       (`docs/RETENTION.md:250` was written as a dated 2026-12-31 measurement;
       `RETENTION.md:733` is a dated replay report; `grocery_freshness.py:14-21`
       is a dated `2027-01-01 00:00Z run` report). A date does NOT excuse a
       block that states the schedule mapping: a claim is a claim even when the
       paragraph carries a date. Two mappings are recognised — `=` / `→` between
       the UTC token and the local time (the pre-f5238e3 table said `… UTC =
       20:00 … in America/New_York` next to "(measured on both slots,
       2026-09-30)" and was wrong from November to March) and schedule-causal
       wording in one sentence, `it is scheduled at 05:00Z, so its cutoff lands
       at 00:00:0x local` (the pre-0e38c5e `apply_retention.py` docstring
       paragraph carried 2026-12-07 for a different measurement two sentences
       earlier). Past tense (`the row landed 19:00 ET`) is still an observation,
       not a claim.

Everything else FAILS with `path:line` and the offending text. `line` is the
line the offending wording sits on inside its block (a docstring paragraph can
span ten lines); when that differs from the block's first line the finding also
names the block's start, e.g.
`apply_retention.py:104 — … (block begins at apply_retention.py:96)`. The suite
runs its own fixture controls (temp files, the shape `test_dag_registry_guard.py`
uses for throwaway repos) plus the live repo tree, so a green line means both
"the scanner has teeth" and "the tree is clean".

This suite is `static`: stdlib only (re + tokenize), no Airflow, no DB. It
reads the repo tree outside the two directories `airflow-worker` mounts, so
`run_all.py` registers it in `REPO_TREE_FILES` — `--all` in the worker SKIPS it
with the reason, and a partial checkout is a named failure.
"""
from __future__ import annotations

import io
import os
import re
import shutil
import sys
import tempfile
import tokenize
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
DAGS_DIR = os.path.dirname(HERE)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    if ok:
        PASS.append(name)
        print(f"PASS  {name}")
    else:
        FAIL.append(name)
        print(f"FAIL  {name}" + (f" — {detail}" if detail else ""))


def find_repo_root(start: str) -> str:
    """The checkout root above `start`, or "" — the same predicate as
    `test_manifest_vs_docs.py` and `run_all.py` (`AGENTS.md` +
    `airflow/dbt/grocery`). Inside `airflow-worker` only dags/ and dbt/ are
    mounted, so this finds nothing and the runner SKIPs the suite."""
    d = start
    for _ in range(6):
        if os.path.isfile(os.path.join(d, "AGENTS.md")) and \
                os.path.isdir(os.path.join(d, "airflow", "dbt", "grocery")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return ""


# --------------------------------------------------------------- token sets --

# A 5-field cron expression. Fields are digits, ranges, lists, steps or `*`;
# the caller additionally requires at least two `*`-carrying fields so ordinary
# prose ("1 2 3 4 5") or a date span never matches.
_CRON_FIELD = r"(?:\*(?:/\d{1,2})?|\d{1,2}(?:-\d{1,2})?(?:/\d{1,2})?|\d{1,2}(?:,\d{1,2})+)"
CRON_RE = re.compile(rf"(?<![\w*:/.\-]){_CRON_FIELD}(?:\s+{_CRON_FIELD}){{4}}(?![\w*])")

# `05:00 UTC`, `05:00Z`, `19:00:06.996Z` — not the offset of a season (`UTC-5`).
CLOCK_UTC_RE = re.compile(
    r"(?<![\d:])(?:[01]?\d|2[0-3]):[0-5]\d(?::[0-5]\d)?\s*(?:UTC|Z)\b(?![-−]\d)")

LOCAL_ZONE_RE = re.compile(r"\b(?:ET|EST|EDT)\b|America/New_York")
LOCAL_WORD_RE = re.compile(r"\blocal\b", re.IGNORECASE)
CLOCK_ANY_RE = re.compile(r"\d{1,2}:\d{2}")
DATE_RE = re.compile(r"\b20\d{2}-\d{2}-\d{2}(?!\d)")

_SEASON_GAP = r"[*_(),`\-\u2014 ]{0,8}"


def _season_with_offset(text: str, season: str, offset: str) -> bool:
    """`season` immediately followed by its own offset, allowing markup only
    between them: `EST (UTC-5)`, `EST, UTC-5`, `EST** (UTC-5)`."""
    pat = rf"\b{season}\b{_SEASON_GAP}{offset}\b"
    return re.search(pat, text) is not None


def _has_utc_token(text: str) -> bool:
    for m in CRON_RE.finditer(text):
        if m.group(0).count("*") >= 2:
            return True
    return CLOCK_UTC_RE.search(text) is not None


def in_scope(text: str) -> bool:
    if not _has_utc_token(text):
        return False
    if LOCAL_ZONE_RE.search(text):
        return True
    return bool(LOCAL_WORD_RE.search(text) and CLOCK_ANY_RE.search(text))


def both_seasons(text: str) -> tuple[bool, str]:
    """(i) — both seasons named, each with its own UTC offset."""
    has_est = re.search(r"\bEST\b", text) is not None
    has_edt = re.search(r"\bEDT\b", text) is not None
    if not (has_est and has_edt):
        missing = "EST" if not has_est else "EDT"
        return False, f"does not name {missing}"
    est5 = _season_with_offset(text, "EST", r"UTC[-−]5")
    edt4 = _season_with_offset(text, "EDT", r"UTC[-−]4")
    if _season_with_offset(text, "EST", r"UTC[-−]4"):
        return False, "attaches UTC-4 to EST (UTC-4 is EDT)"
    if _season_with_offset(text, "EDT", r"UTC[-−]5"):
        return False, "attaches UTC-5 to EDT (UTC-5 is EST)"
    if not (est5 or edt4):
        return False, "names neither season with its UTC offset"
    return True, ""


def _local_phrase(text: str) -> bool:
    return bool(LOCAL_ZONE_RE.search(text) or LOCAL_WORD_RE.search(text))


_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+")

# Schedule-causal wording that ties a UTC token to a local reading without `=`:
# `it is scheduled at 05:00Z, so its cutoff lands at 00:00:0x local`, `the four
# runs land at 00:00 UTC ... 19:00 ET`. Past tense (`the row landed 19:00 ET`)
# reports what a run did, so it is not a cue.
_MAPPING_CUE_RE = re.compile(
    r"(?i)\b(?:schedul\w*|runs?|fires?|lands?|landing)\s+(?:at|on)\b")


def is_clock_mapping(text: str) -> bool:
    """True when the text states a schedule mapping from a UTC token to a local
    time — `00:00 UTC = 20:00 … America/New_York`, `05:00Z = 00:00`, `0 4 * * *
    = 23:00 ET`, `UTC (= 23:00 ET)`, or schedule-causal wording in one sentence
    (`it is scheduled at 05:00Z, so its cutoff lands at 00:00:0x local`). A
    mapping is a schedule claim: a date elsewhere in the paragraph cannot
    downgrade it to an observation (the pre-f5238e3 table carried "(measured on
    both slots, 2026-09-30)" and was still wrong from November to March; the
    pre-0e38c5e apply_retention.py paragraph carried 2026-12-07 for a different
    measurement). An `=` outside that pairing (`end_dt=…`, `is_paused=f`,
    `raw_inv.receipts = 6,807`) is not a clock mapping."""
    for m in re.finditer(r"[=→]", text):
        before = text[max(0, m.start() - 30):m.start()]
        after = text[m.end():m.end() + 50]
        if _has_utc_token(before) and _local_phrase(after):
            return True
        if _local_phrase(before) and _has_utc_token(after):
            return True
    for sentence in _SENTENCE_SPLIT_RE.split(text):
        if (_has_utc_token(sentence) and _local_phrase(sentence)
                and _MAPPING_CUE_RE.search(sentence)):
            return True
    return False


def dated_observation(text: str) -> bool:
    """(ii) — an explicit measurement date makes a local time a dated
    observation rather than a schedule mapping, unless the same block states
    the mapping (in a sentence of its own or with the date attached)."""
    if not DATE_RE.search(text):
        return False
    if is_clock_mapping(text):
        return False
    return True


# ----------------------------------------------------------------- blocks --

class Block:
    """One logical block of prose: the stripped source lines it was built from
    and their space-joined text. Keeping the line pieces lets a finding name the
    line the offending wording sits on rather than the paragraph's first line."""

    __slots__ = ("parts", "start", "text")

    def __init__(self, parts: list[tuple[int, str]]):
        self.parts = parts
        self.start = parts[0][0] if parts else 0
        self.text = " ".join(t for _, t in parts)

    def line_of(self, offset: int) -> int:
        line = self.start
        pos = 0
        for line_no, piece in self.parts:
            if pos <= offset:
                line = line_no
            else:
                break
            pos += len(piece) + 1
        return line


def md_blocks(text: str) -> list[Block]:
    """Markdown logical blocks: paragraphs, list items, table rows, headings.
    Fenced code is read in blank-line-separated runs (a fence is a boundary,
    not prose). Continuation lines are joined with a space so wrapped claims
    stay one block."""
    lines = text.splitlines()
    blocks: list[Block] = []
    i = 0
    n = len(lines)
    while i < n:
        stripped = lines[i].strip()
        if not stripped:
            i += 1
            continue
        start = i + 1
        if stripped.startswith("```"):
            i += 1
            run: list[tuple[int, str]] = []
            while i < n and not lines[i].strip().startswith("```"):
                body = lines[i].strip()
                if body:
                    run.append((i + 1, body))
                elif run:
                    blocks.append(Block(run))
                    run = []
                i += 1
            if run:
                blocks.append(Block(run))
            i += 1                      # closing fence
            continue
        if stripped.startswith("|") or stripped.startswith("#"):
            blocks.append(Block([(start, stripped)]))
            i += 1
            continue
        buf: list[tuple[int, str]] = [(start, stripped)]
        i += 1
        while i < n:
            nxt = lines[i].strip()
            if not nxt:
                break
            if nxt.startswith("|") or nxt.startswith("#") or nxt.startswith("```"):
                break
            if re.match(r"^([-*+]|\d+\.)\s", nxt):
                break
            buf.append((i + 1, nxt))
            i += 1
        blocks.append(Block(buf))
    return blocks


def py_blocks(text: str) -> list[Block]:
    """Python logical blocks: consecutive comment lines (including a trailing
    comment and its `#` continuation lines) as one block, and each string
    literal — docstring or plain — split into blank-line paragraphs with the
    paragraph's own starting line."""
    blocks: list[Block] = []
    try:
        toks = list(tokenize.generate_tokens(io.StringIO(text).readline))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        for ln, line in enumerate(text.splitlines(), 1):
            if line.strip():
                blocks.append(Block([(ln, line.strip())]))
        return blocks

    comments: list[tuple[int, str]] = []
    for tok in toks:
        if tok.type == tokenize.COMMENT:
            comments.append((tok.start[0], tok.string.strip()))
        elif tok.type == tokenize.STRING:
            para: list[tuple[int, str]] = []
            for off, raw in enumerate(tok.string.splitlines()):
                piece = raw.strip()
                if piece:
                    para.append((tok.start[0] + off, piece))
                elif para:
                    blocks.append(Block(para))
                    para = []
            if para:
                blocks.append(Block(para))

    # A trailing comment and its `#` continuation lines are ONE comment run:
    # they are adjacent by line number even though NL/NEWLINE tokens sit
    # between them. Group the comment tokens by line adjacency; a banner /
    # separator comment (`#`, `# ----`) closes the paragraph so a claim is
    # not joined to a different section of the file.
    run_parts: list[tuple[int, str]] = []
    run_end = 0
    for line_no, line in comments:
        payload = line.lstrip("#").strip()
        if not payload or re.fullmatch(r"[-=_*#~\s]+", payload):
            if run_parts:
                blocks.append(Block(run_parts))
                run_parts = []
            continue
        if run_parts and line_no <= run_end + 1:
            run_parts.append((line_no, line))
            run_end = line_no
        else:
            if run_parts:
                blocks.append(Block(run_parts))
            run_parts = [(line_no, line)]
            run_end = line_no
    if run_parts:
        blocks.append(Block(run_parts))
    blocks.sort(key=lambda b: b.start)
    return blocks


# ------------------------------------------------------------------- scan --

SCAN_SUFFIX_GLOBS = (
    ("airflow/dags/*.py", py_blocks),
    ("airflow/dags/tools/*.py", py_blocks),
    ("airflow/README.md", md_blocks),
    ("docs/RETENTION.md", md_blocks),
)


def claim_offset(block: str) -> int:
    """Character offset inside `block` of the first wording that makes it a
    claim — a UTC schedule token, a local-zone phrase or bare `local`. Used to
    name the line the offending wording is on inside a multi-line block."""
    offsets: list[int] = []
    for m in CRON_RE.finditer(block):
        if m.group(0).count("*") >= 2:
            offsets.append(m.start())
    for rx in (CLOCK_UTC_RE, LOCAL_ZONE_RE, LOCAL_WORD_RE):
        m = rx.search(block)
        if m:
            offsets.append(m.start())
    return min(offsets) if offsets else 0


def scan_text(rel_path: str, text: str, blocker) -> list[tuple[str, int, str, str]]:
    """Findings as `(path, line, reason, excerpt)` for one file. `line` is the
    line of the offending wording inside the block, not the block's first line."""
    findings = []
    for blk in blocker(text):
        block = blk.text
        if not in_scope(block):
            continue
        ok, reason = both_seasons(block)
        if ok:
            continue
        if dated_observation(block):
            continue
        line = blk.line_of(claim_offset(block))
        reason = reason or "unqualified ET time on a UTC schedule token"
        if line != blk.start:
            reason += f" (block begins at {rel_path}:{blk.start})"
        excerpt = block if len(block) <= 160 else block[:157] + "..."
        findings.append((rel_path, line, reason, excerpt))
    return findings


def scan_repo(root: str) -> list[tuple[str, int, str, str]]:
    findings: list[tuple[str, int, str, str]] = []
    for pattern, blocker in SCAN_SUFFIX_GLOBS:
        for path in sorted(Path(root).glob(pattern)):
            rel = path.relative_to(root).as_posix()
            text = path.read_text(encoding="utf-8", errors="replace")
            findings.extend(scan_text(rel, text, blocker))
    return findings


def format_finding(finding: tuple[str, int, str, str]) -> str:
    rel, line, reason, excerpt = finding
    return f"{rel}:{line} — {reason}: {excerpt}"


# ------------------------------------------------------------- fixtures ----

# Each case writes ONE file into a throwaway repo-shaped root and expects the
# scan verdict below. The negative controls are the four shipped defects plus
# the bare-"local" wording; the positives are the landed repairs and the
# UTC-only quote that is not a claim.

NEGATIVES: list[tuple[str, str, str, int]] = [
    ("N1 EST-only parenthetical on a retention cron (pre-3d716ea)",
     "airflow/dags/grocery_retention.py",
     'with build_dag(\n'
     '    dag_id="grocery_retention",\n'
     '    schedule="0 5 * * *",          # 05:00 UTC = 00:00 ET\n'
     ') as dag:\n'
     '    pass\n',
     3),

    ("N2 05:00Z = 00:00 America/New_York (the t_6f59d8dd shape)",
     "docs/RETENTION.md",
     "`grocery_retention` is scheduled at 05:00Z = 00:00 America/New_York, so its\n"
     "cutoff lands at `00:00:0x` local — a day boundary.\n",
     1),

    ("N3 04:00 UTC (= 23:00 ET), the pre-3607fc3 shape",
     "airflow/dags/support_complete_pipeline.py",
     '"""Support Complete Pipeline.\n'
     '\n'
     'Schedule: daily at 04:00 UTC (`0 4 * * *` = 23:00 ET).\n'
     '"""\n',
     3),

    ("N4 EDT-only 6-hourly cadence table, the pre-f5238e3 shape",
     "airflow/README.md",
     "- **The cron is evaluated in UTC, not ET.** The four runs\n"
     "  land at **00:00 / 06:00 / 12:00 / 18:00 UTC = 20:00 / 02:00 / 08:00 / 14:00 in\n"
     "  America/New_York** (measured on both slots, 2026-09-30).\n",
     1),

    ("N5 bare 'local' cutoff wording beside 05:00Z (the RETENTION.md:1071 shape)",
     "airflow/dags/tools/apply_retention.py",
     '"""Retention.\n'
     '\n'
     'The nightly DAG misses this by LUCK — it is scheduled at 05:00Z, so its\n'
     'cutoff lands at `00:00:0x` local, on a day boundary.\n'
     '"""\n',
     3),

    ("N6 EDT-only table row: 20:00 / 02:00 ET with no EST season",
     "airflow/README.md",
     "| `grocery_complete_pipeline` | `0 */6 * * *` | lands at 20:00 / 02:00 / 08:00 / 14:00 ET in America/New_York (EDT) |\n",
     1),

    ("N7 season attached to the WRONG offset",
     "airflow/dags/grocery_retention.py",
     "# 05:00 UTC = 00:00 ET in EST (UTC-4), 01:00 ET in EDT (UTC-4)\n",
     1),

    # Verbatim paragraph from `git show 3d716ea:airflow/dags/tools/apply_retention.py`
    # (source lines 96-111; the claim `05:00Z, so its cutoff lands at 00:00:0x
    # local` is on 104). The date 2026-12-07 dates the off-schedule EDW apply
    # two sentences earlier and must NOT excuse the schedule-causal sentence.
    ("N8 verbatim pre-0e38c5e apply_retention docstring paragraph (t_6f59d8dd)",
     "airflow/dags/tools/apply_retention.py",
     '"""Retention.\n'
     '\n'
     '…and a DAY is deleted whole, or not at all (t_b3ab4bc4). The family and chain rules\n'
     "make a row's *neighbourhood* atomic; this one makes its *day* atomic, because the\n"
     'cutoff used to be an instant (`now() - make_interval(days => N)`) over relations whose\n'
     'integrity invariant is per day. Measured on dev/106, 2026-12-07: an off-schedule EDW\n'
     'apply at 01:25:16 with the 32-day window cut `raw_timeclock.events` at\n'
     '`2026-11-05 01:25:16-05` and deleted the two `clock_in` rows of 11-05 while their\n'
     '`clock_out` siblings survived, which reddened `assert_timeclock_pairs` on the next run\n'
     '(`FAIL 2`, critical tier). The nightly DAG misses this by LUCK — it is scheduled at\n'
     '05:00Z, so its cutoff lands at `00:00:0x` local, on a day boundary (measured cutoffs\n'
     '`00:00:03.5`…`00:00:06.9`, every one taking exactly one whole day) — and a manual run,\n'
     'a DST shift, a scheduler slip or a day whose first punch is after the slip breaks the\n'
     'luck. So the cutoff is now **truncated to the start of the business day**\n'
     '(`cutoff_sql`), every registry entry declares its `grain`, and the audit row records\n'
     'the instant each relation was actually cut at. The price is at most 23 hours of extra\n'
     'retention per relation and it is the safe direction: the day that is kept is kept\n'
     'whole.\n'
     '"""\n',
     11),
]

POSITIVES: list[tuple[str, str, str]] = [
    ("P1 grocery_retention.py:216 landed both-zone comment",
     "airflow/dags/grocery_retention.py",
     'with build_dag(\n'
     '    dag_id="grocery_retention",\n'
     '    schedule="0 5 * * *",          # 05:00 UTC = 00:00 ET in EST (UTC-5),\n'
     '                                    # 01:00 ET in EDT (UTC-4); after the 00:00 UTC\n'
     '                                    # pipeline run and clear of the 06:00 one\n'
     ') as dag:\n'
     '    pass\n'),

    ("P2 support_complete_pipeline landed both-zone docstring",
     "airflow/dags/support_complete_pipeline.py",
     '"""Support Complete Pipeline.\n'
     '\n'
     'Schedule: daily at 04:00 UTC (`0 4 * * *`). In America/New_York that is 23:00 ET\n'
     'in EST (UTC-5) and 00:00 ET the next day in EDT (UTC-4) — the EST-only\n'
     'parenthetical was wrong from March to November.\n'
     '"""\n'),

    ("P3 grocery_complete_pipeline landed 6-hourly both-zone docstring",
     "airflow/dags/grocery_complete_pipeline.py",
     '"""Grocery Complete Pipeline.\n'
     '\n'
     'Schedule: every 6 hours on the **UTC** clock (00:00, 06:00, 12:00, 18:00 UTC). In\n'
     'America/New_York that is 19:00, 01:00, 07:00, 13:00 ET in EST (UTC-5) and 20:00,\n'
     '02:00, 08:00, 14:00 ET in EDT (UTC-4) — the 00:00 UTC run lands on the previous ET\n'
     'evening.\n'
     '"""\n'),

    ("P4 airflow/README.md:362-365 landed both-zone bullet",
     "airflow/README.md",
     "- **The cron is evaluated in UTC, not ET.** The four runs\n"
     "  land at **00:00 / 06:00 / 12:00 / 18:00 UTC** — that is\n"
     "  **19:00 / 01:00 / 07:00 / 13:00 ET in EST** (UTC-5) and\n"
     "  **20:00 / 02:00 / 08:00 / 14:00 ET in EDT** (UTC-4). Quote the UTC schedule.\n"),

    ("P5 UTC-only quote: `0 5 * * *` with no ET time at all (README:302)",
     "airflow/README.md",
     "| `grocery_retention` | `0 5 * * *` | the scheduler — delete-by-date retention on the raw layer and the verisim source DB. |\n"),

    ("P6 dated EST measurement (docs/RETENTION.md:250 shape)",
     "docs/RETENTION.md",
     "* the 00:00 EST EDW retention run held `raw_fulfillment.orders` below its\n"
     "  cutoff (measured on test/107, 2026-12-31; planned 8 / deleted 0);\n"),

    ("P7 dated run observation with a UTC token and an EST clock reading",
     "airflow/dags/grocery_freshness.py",
     '"""Grocery freshness.\n'
     '\n'
     '* `check_source_freshness` reported `ERROR STALE` at that instant (2027-01-01\n'
     '  00:00Z run: attempt 1 red at 00:00:05–00:00:08Z; the row landed 19:00:06.996\n'
     '  ET with age 128.6 s).\n'
     '"""\n'),
]


def write_fixture(root: Path, rel: str, body: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    root = ""
    if argv and argv[0] == "--root":
        if len(argv) < 2:
            print("usage: test_schedule_zone_claims.py [--root <repo-root>]")
            return 2
        root = os.path.abspath(argv[1])
    else:
        root = find_repo_root(HERE)

    if not root:
        print(f"SKIP schedule-zone claims: no repo root (AGENTS.md + "
              f"airflow/dbt/grocery) above {HERE} — airflow-worker mounts only "
              f"dags/ and dbt/; run from a checkout")
        return 0
    if not os.path.isdir(os.path.join(root, "docs")):
        print(f"SKIP schedule-zone claims: {root} has no docs/ tree")
        return 0

    # --- controls: every fixture is scanned in its own throwaway root -------
    work = tempfile.mkdtemp(prefix="schedule_zone_")
    try:
        for name, rel, body, expect_line in NEGATIVES:
            case = Path(work) / ("neg_" + name.split()[0])
            write_fixture(case, rel, body)
            found = scan_repo(str(case))
            hit = [f for f in found if f[0] == rel]
            check(f"negative control {name} FAILS",
                  bool(hit),
                  "scanner returned no finding for the fixture")
            if hit:
                check(f"negative control {name} names {rel}:{expect_line}",
                      hit[0][1] == expect_line,
                      f"reported {format_finding(hit[0])}")

        for name, rel, body in POSITIVES:
            case = Path(work) / ("pos_" + name.split()[0])
            write_fixture(case, rel, body)
            found = scan_repo(str(case))
            check(f"positive control {name} PASSES",
                  not found,
                  "; ".join(format_finding(f) for f in found))
    finally:
        shutil.rmtree(work, ignore_errors=True)

    # --- the live tree -------------------------------------------------------
    scanned = 0
    for pattern, _ in SCAN_SUFFIX_GLOBS:
        scanned += len(list(Path(root).glob(pattern)))
    check("the live tree has files to scan",
          scanned >= 3, f"only {scanned} file(s) matched under {root}")

    findings = scan_repo(root)
    check("live tree: no unqualified ET schedule claim in airflow/dags, "
          "tools, airflow/README.md or docs/RETENTION.md",
          not findings,
          "; ".join(format_finding(f) for f in findings))

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
