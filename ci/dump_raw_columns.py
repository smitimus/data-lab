#!/usr/bin/env python3
"""Emit the raw-landzone column contract as a Python dict literal.

Built from the information_schema dump taken off the live EDW on 2026-10-01
(401 columns over 32 tables, every one of type `text`), which is the shape
`grocery_ingest_api` actually builds. This is the authoritative answer to "what
columns does the raw layer have" — `sources.yml` documents only the TESTED
columns, so a fixture built from it is missing ~40% of what the staging models
read, and every staging model then fails on a missing column.

Usage: dump_raw_columns.py <raw_ddl.tsv> <out.py>
"""
import sys
from pathlib import Path

tsv = Path(sys.argv[1]).read_text().splitlines()
tables: dict[str, dict[str, list[str]]] = {}
for line in tsv:
    if not line.strip():
        continue
    schema, table, _pos, col, _dtype, _nullable, _default = line.split("|")[:7]
    tables.setdefault(schema, {}).setdefault(table, []).append(col)

out = ["# GENERATED from the live EDW by ci/dump_raw_columns.py on 2026-10-01.",
       "# 32 tables, 401 columns, every one of type `text` (that is what the",
       "# landzone really holds: grocery_ingest_api._ensure_table builds each table",
       "# from the Verisim API JSON payload, so every value arrives as text and each",
       "# staging model does its own casting).",
       "#",
       "# Keyed by `schema.table`, NOT by bare table name: `products`, `orders`,",
       "# `items` and `loads` each exist in two schemas with DIFFERENT columns",
       "# (raw_pos.products has price/cost, raw_inv.products has reorder_point), so",
       "# a bare-name key would silently merge them and lose columns.",
       "#",
       "# This is the authoritative raw contract for CI. `models/sources.yml`",
       "# documents only the columns that carry TESTS, which is ~40% of what the",
       "# staging models actually read -- building a fixture from sources.yml alone",
       "# fails with `column \"_sdc_extracted_at\" does not exist` in 23 of the 34",
       "# staging models (measured 2026-10-01, the first CI dbt build).",
       "RAW_COLUMNS: dict[str, list[str]] = {"]
for schema in sorted(tables):
    for table in sorted(tables[schema]):
        cols = ", ".join(f'"{c}"' for c in tables[schema][table])
        out.append(f"    \"{schema}.{table}\": [{cols}],")
out.append("}")
Path(sys.argv[2]).write_text("\n".join(out) + "\n")
print(f"wrote {sys.argv[2]}: {sum(len(t) for t in tables.values())} tables, "
      f"{sum(len(c) for t in tables.values() for c in t.values())} columns")