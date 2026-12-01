#!/usr/bin/env python3
"""The raw schemas this dbt project builds — the scope of the raw-landzone contract.

`ci/raw_columns.py` is both the CI fixture's contract AND the file
`ci/check_raw_columns_fresh.py` compares against the live EDW, so the two must
agree on WHICH schemas they are talking about. "Every schema matching `raw%`" is
the wrong answer on a slot that hosts more than one domain's landzone.

Measured 2026-11-29: test 107's `grocery` database holds exactly the nine
grocery schemas (41 tables, 570 columns), while dev 106's `grocery` database
holds those same 41 tables PLUS 31 tables / 431 columns in raw_chat, raw_support,
raw_survey, raw_training and raw_voice — the support stack's ingest and its
postgres-FDW verification artefacts (`*__verify_fdw`, `*_partial_ingest`). A
wholesale comparison fails on another project's tables, and a wholesale dump
would build them into the grocery fixture.

`airflow/dbt/grocery/models/sources.yml` is the project's own declaration of the
raw schemas it reads: nine `sources:` entries, one per schema. That is the
scope, derived rather than hard-coded, so a genuinely new domain enters the
contract the moment someone declares a source for it.

WHY THERE IS A YAML-FREE READER (t_0d0162a3)
---------------------------------------------
This module is imported by `ci/check_raw_columns_fresh.py`, which now runs on a
SLOT (e2e-testing/full-cycle.sh phase 8a-0) as well as in CI. The slot's host
python has no third-party packages — measured on CT106: `python3 -c 'import
yaml'` -> ModuleNotFoundError, and no pip — so a hard `import yaml` made the
guard crash with a traceback instead of comparing anything, on the one host
where a live landzone exists.

So the scope falls back to a strict reader that understands exactly one shape:
the top-level `sources:` list and the `schema:` value of each entry. When PyYAML
IS importable it is still used (CI, a dev box), and the guard's suite pins the
two readings against each other on the real `sources.yml` — a fallback that
disagrees with the declaration is the same defect class as a stale snapshot.
The fallback refuses rather than guesses on anything it does not recognise
(a `schema:` outside the `sources:` block, an indented `sources:` under another
key), because a silently short scope would drop part of the landzone from the
comparison.
"""
from __future__ import annotations

import re
from pathlib import Path

try:                                    # CI / dev box: the whole file, properly
    import yaml
except ModuleNotFoundError:             # a slot: stdlib only (see above)
    yaml = None

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCES_YML = REPO_ROOT / "airflow" / "dbt" / "grocery" / "models" / "sources.yml"


def _schemas_from_yaml(path: Path) -> list[str]:
    if yaml is None:
        raise SystemExit("_schemas_from_yaml needs PyYAML (use _schemas_from_lines)")
    doc = yaml.safe_load(path.read_text()) or {}
    out: list[str] = []
    for src in doc.get("sources") or []:
        schema = (src or {}).get("schema")
        if schema and schema not in out:
            out.append(schema)
    return out


# `<2 spaces>- name: x` starts a source entry; `<4 spaces>schema: y` is its schema.
_ENTRY_RE = re.compile(r"^  - \S")
_SCHEMA_RE = re.compile(r"^    schema:\s*(?P<val>\S+)")


def _unquote(value: str) -> str:
    value = value.split(" #", 1)[0].strip()       # a trailing YAML comment
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        value = value[1:-1]
    return value


def _schemas_from_lines(path: Path) -> list[str]:
    """The `schema:` of every top-level `sources:` entry, without PyYAML.

    Deliberately narrow, and it refuses anything it does not recognise instead of
    returning a short list: a partial scope would silently stop comparing part of
    the landzone, and "compared less" must never read as "matches".
    """
    out: list[str] = []
    in_sources = False
    seen_entry = False
    pending: str | None = None                  # schema of the entry being read
    for lineno, line in enumerate(path.read_text().splitlines(), 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith((" ", "\t")):
            # a top-level key: `sources:` opens the block, anything else closes it
            if stripped == "sources:":
                in_sources = True
                continue
            if in_sources:
                break
            continue
        if not in_sources:
            if stripped.startswith("schema:") or _ENTRY_RE.match(line):
                raise SystemExit(
                    f"{path}:{lineno}: a source entry/schema appears before the "
                    "top-level `sources:` block -- this file needs PyYAML, the "
                    "stdlib reader only understands the plain `sources:` list."
                )
            continue
        if _ENTRY_RE.match(line):
            if pending is not None and pending not in out:
                out.append(pending)
            pending = None
            seen_entry = True
            continue
        m = _SCHEMA_RE.match(line)
        if m:
            if not seen_entry:
                raise SystemExit(
                    f"{path}:{lineno}: `schema:` with no `- name:` entry above it "
                    "-- the stdlib reader cannot place it."
                )
            pending = _unquote(m.group("val"))
    if pending is not None and pending not in out:
        out.append(pending)
    return out


def declared_schemas(sources_yml: str | Path | None = None) -> list[str]:
    """The `schema:` of every `sources:` entry, in declaration order."""
    path = Path(sources_yml) if sources_yml else DEFAULT_SOURCES_YML
    if yaml is not None:
        out = _schemas_from_yaml(path)
    else:
        out = _schemas_from_lines(path)
    if not out:
        raise SystemExit(
            f"{path} declares no source schemas -- cannot scope the raw "
            "landzone. Pass --schemas or --all-schemas."
        )
    return out


def schema_of(qualified_table: str) -> str:
    """`raw_inv.products` -> `raw_inv`."""
    return qualified_table.partition(".")[0]
