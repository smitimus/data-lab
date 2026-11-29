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
"""
from __future__ import annotations

from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCES_YML = REPO_ROOT / "airflow" / "dbt" / "grocery" / "models" / "sources.yml"


def declared_schemas(sources_yml: str | Path | None = None) -> list[str]:
    """The `schema:` of every `sources:` entry, in declaration order."""
    path = Path(sources_yml) if sources_yml else DEFAULT_SOURCES_YML
    doc = yaml.safe_load(path.read_text()) or {}
    out: list[str] = []
    for src in doc.get("sources") or []:
        schema = (src or {}).get("schema")
        if schema and schema not in out:
            out.append(schema)
    if not out:
        raise SystemExit(
            f"{path} declares no source schemas -- cannot scope the raw "
            "landzone. Pass --schemas or --all-schemas."
        )
    return out


def schema_of(qualified_table: str) -> str:
    """`raw_inv.products` -> `raw_inv`."""
    return qualified_table.partition(".")[0]
