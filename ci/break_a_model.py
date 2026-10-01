#!/usr/bin/env python3
"""Break a dbt model on purpose, so the CI gate can be proven to go RED.

Two failure classes, because they exercise different parts of the gate:

  breaking-bad-sql   a syntax error in a model       -> dbt reports an ERROR
  breaking-nulls     a model that stops deduplicating -> an error-severity TEST
                     fails (a not_null / unique / accepted-range test)

`breaking-bad-sql` proves dbt's own error propagation reaches the exit code.
`breaking-nulls` is the one that matters: it proves the TIERED GATE is actually
enforced, i.e. that `+severity: error` in dbt_project.yml is doing work and a
data-quality regression blocks the merge. A gate that only catches syntax
errors would pass that second test vacuously.

Edits are made to a THROKEN copy of the repo passed in -- never the real tree.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

BROKEN_BASE = "models/marts/mart_daily_revenue.sql"


def break_bad_sql(root: Path) -> str:
    """Syntax error in a real model."""
    p = root / "airflow/dbt/grocery" / BROKEN_BASE
    s = p.read_text()
    # `from pos p` -> `from pos p where` : a parse error, so dbt cannot compile.
    marker = "from {{ ref('stg_pos_transactions') }}\n    group by 1, 2"
    assert marker in s, "fixture drift: expected the group-by clause to be present"
    p.write_text(s.replace(marker, "from {{ ref('stg_pos_transactions') }}\n    where (\n    group by 1, 2"))
    return f"injected a syntax error into {BROKEN_BASE}"


def break_nulls(root: Path) -> str:
    """A VALID model whose data trips an error-severity not_null test.

    `total_revenue` becomes a literal NULL. The model still compiles, still
    builds and still passes every column that does not involve revenue — but
    `not_null_mart_daily_revenue_total_revenue` fails, and that test carries the
    DEFAULT `severity: error` from dbt_project.yml. So this break proves the
    TIERED GATE is enforced (a data-quality regression blocks the merge), which
    a syntax error cannot: that only proves dbt can report a crash.

    Deliberately NOT done by removing `location_id` from the GROUP BY: that
    makes `p.location_id` an invalid grouping key and Postgres rejects the
    query, so dbt reports a model ERROR and the test gate is never reached.
    """
    p = root / "airflow/dbt/grocery" / BROKEN_BASE
    s = p.read_text()
    marker = "    p.pos_revenue                                           as total_revenue"
    assert marker in s, "fixture drift: expected the total_revenue projection"
    p.write_text(
        s.replace(
            marker,
            "    cast(null as numeric)                                  as total_revenue",
        )
    )
    return (f"injected a NULL into mart_daily_revenue.total_revenue ({BROKEN_BASE}) "
            f"— the model still builds, its not_null test does not")


BREAKERS = {
    "bad-sql": break_bad_sql,
    "nulls": break_nulls,
}


def main() -> int:
    if len(sys.argv) != 3 or sys.argv[2] not in BREAKERS:
        print(f"usage: {sys.argv[0]} <clean-repo> <bad-sql|nulls>", file=sys.stderr)
        print("  copies <clean-repo> to <clean-repo>.broken and edits THAT", file=sys.stderr)
        return 2
    clean = Path(sys.argv[1]).resolve()
    which = sys.argv[2]
    broken = clean.parent / f"{clean.name}.broken"

    if broken.exists():
        shutil.rmtree(broken)
    shutil.copytree(clean, broken, ignore=shutil.ignore_patterns(
        ".git", "target", "dbt_packages", "__pycache__"))
    note = BREAKERS[which](broken)
    print(f"{note}\nbroken tree: {broken}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())