#!/usr/bin/env python3
"""
The ingest's retention floor, against the real DAG module (t_dcc91646)
=====================================================================
    docker exec airflow-worker python /opt/airflow/dags/tests/test_ingest_retention_floor.py
    python3 airflow/dags/tests/test_ingest_retention_floor.py    # host: skips, no airflow

`grocery_ingest_api` imports Airflow and psycopg2, so the offline suite
(`test_retention_registry.py`) can only REGEX its constants. This exercises the two
helpers the floor is actually built from, in the runtime that runs them:

  * `_retention_floor_start` — raises a window start to `now - retention window`,
    keeps the shape (a `*_date` route stays date-only), and leaves a start that is
    already inside the window untouched;
  * `_assert_window_survives_the_floor` — a DAG-param window that lies entirely below
    the floor is REFUSED with the floor named, rather than served as an inverted
    window (`start > end`) or as zero rows that read like an empty period.

Nothing here writes: no connection is opened, no table is touched.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

DAGS = str(Path(__file__).resolve().parent.parent)
if DAGS not in sys.path:
    sys.path.insert(0, DAGS)

try:
    import grocery_ingest_api as g
except Exception as exc:                                   # noqa: BLE001 - diagnostic
    print(f"SKIPPED: cannot import the ingest DAG here ({type(exc).__name__}: {exc}).")
    print("This suite needs the worker image — run it there:")
    print("  docker exec airflow-worker python "
          "/opt/airflow/dags/tests/test_ingest_retention_floor.py")
    raise SystemExit(0)

FAILURES: list[str] = []
CHECKS = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {name}" + (f"  ({detail})" if detail else ""))
    else:
        FAILURES.append(f"{name}: {detail}")
        print(f"  FAIL  {name}  {detail}")


def main() -> int:
    print(f"retention floor — {g._retention_floor_days()} day(s), "
          f"variable {g.RETENTION_DAYS_VARIABLE}\n")
    floor = g._retention_floor()

    clamped = g._retention_floor_start("probe", "2025-11-15T00:00:00+00:00",
                                       "probe window")
    check("an ISO start below the floor is raised",
          datetime.fromisoformat(clamped) >= floor, clamped)

    clamped_date = g._retention_floor_start("probe", "2026-01-01", "probe window")
    check("a date-only start stays date-only",
          len(clamped_date) == 10 and clamped_date[4] == "-", clamped_date)

    above = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()
    check("a start inside the window is untouched",
          g._retention_floor_start("probe", above, "probe window") == above, above)

    try:
        g._assert_window_survives_the_floor(
            "probe", "2026-10-01T00:00:00+00:00",
            datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            "2026-10-05T00:00:00+00:00")
    except RuntimeError as exc:
        check("a window entirely below the floor is refused",
              "below the retention floor" in str(exc), str(exc)[:70] + "…")
    else:
        check("a window entirely below the floor is refused", False, "no refusal")

    g._assert_window_survives_the_floor(
        "probe", "2026-10-01T00:00:00+00:00",
        floor.isoformat(), datetime.now(timezone.utc).isoformat())
    check("a window straddling the floor is served from the floor", True)

    print()
    if FAILURES:
        print(f"FAILED ({len(FAILURES)} of {CHECKS} checks):")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print(f"All {CHECKS} floor checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
