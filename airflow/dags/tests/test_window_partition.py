#!/usr/bin/env python3
"""
Window-partition tests for grocery_ingest_api.py  [t_4fd1809a]
=============================================================
Run INSIDE the airflow-worker container (needs airflow; no source or EDW reach —
every response is fabricated):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_window_partition.py

No pytest required — plain asserts, exit code 0 = pass.

THE DEFECT THIS EXISTS FOR. A 32-day DAG-param window on
`/grocery/pos/price-history` (test/107, 2026-11-15 20:19 ET, run t_010b12d5_heal)
failed its reconciliation:

    source advertised 107435 rows ... but only 107425 distinct rows could be
    loaded — 10 row(s) are unreachable through the API's paging

Nothing was truncated: the route now caps a page at 1000 rows, so `_fetch_all`
bisected 107,435 rows into ~110 single-request sub-windows and every one of them
returned exactly the rows it advertised. The 10 rows were never ASKED for. The DAG
param `end_dt` is naive (`2026-11-16T01:16:47`), and:

  * `_fetch_all` reads a naive bound as UTC for its split arithmetic — 01:16:47Z;
  * the SOURCE reads the same string in its own session timezone
    (America/New_York) — 06:16:47Z, five hours later.

Measured on the slot, the same request in the two footings:

    end_dt=2026-11-16T01:16:47          -> total 107530
    end_dt=2026-11-16T01:16:47+00:00    -> total 107425

So the request covered 107,530 rows and the derived leaves covered 107,425. The
seam [01:16:47Z, 06:16:47Z] held 105 rows when this test was written and held
exactly the 10 reported rows at the instant the run probed (the source writes ~5
price changes a minute, and the run's own probe was 125 s past the naive bound).

THE RULE. A split may not narrow the window that was requested: every piece keeps
its PARENT'S own bound strings at the two outer edges, so the union of the leaves
IS the request whatever footing the route gives it (`_partition`). Interior edges
are still derived, and still emitted with an explicit offset.

Cases:
  1. the measured defect: a naive end bound the source reads 5 h later
     -> every advertised row is reachable (pre-fix: short by the seam)
  2. the same window with both bounds explicit (+00:00)
     -> unchanged: every row reachable, the non-regression arm
  3. the outer edges: the request's own strings survive to a leaf at each end
  4. no part of the SERVED window is left uncovered by the leaves
  5. one request when the window fits the cap — the split never runs
  6. a `*_date` route keeps its date-shaped interior edges
  7. the ledger records advertised vs returned per leaf
  8. `_explain_shortfall` calls a shortfall COVERAGE when no leaf was truncated
  9. ... and TRUNCATION, naming the leaf, when one was
 10. ... and names the missing keys + minute buckets when the source answers
 11. `_is_naive_bound` reads footing off the string, not off a guess
"""
from __future__ import annotations

import importlib.util
import logging
import os
import sys
from datetime import datetime, timedelta, timezone

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
DAG_PATH = os.environ.get(
    "GIA_DAG_PATH", os.path.join(DAGS_DIR, "grocery_ingest_api.py"))
sys.path.insert(0, DAGS_DIR)

spec = importlib.util.spec_from_file_location("gia_partition", DAG_PATH)
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

PASS: list[str] = []
FAIL: list[str] = []
SKIP: list[str] = []

# The same file is run against the DEPLOYED dag file — that is how the defect is
# demonstrated rather than asserted: cases 1/3/4 must FAIL there and pass here.
# The helper API that only the fixed code has is skipped when it is absent, so a
# pre-fix run still reports the measurement instead of dying on an ImportError.
HAS_PARTITION = hasattr(gia, "_partition")
HAS_EXPLAIN = hasattr(gia, "_explain_shortfall")
HAS_LEDGER = "ledger" in gia._fetch_all.__code__.co_varnames


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def skip(name: str, why: str) -> None:
    SKIP.append(name)
    print(f"SKIP {name} — {why}")


class Resp:
    """The three attributes the loader reads off a response."""

    def __init__(self, payload):
        self._payload = payload
        self.status_code = 200

    def json(self):
        return self._payload

    def raise_for_status(self):
        pass


class Fabric:
    """A fake route that reads bounds the way the real source reads them.

    `session_shift` is how far the source's session timezone sits from UTC. A
    NAIVE bound is read there — that is exactly what `pos.price_history` does on
    test/107 (`show timezone` = America/New_York), and exactly what `_fetch_all`'s
    arithmetic does not account for. An explicit offset is honoured as written.
    """

    def __init__(self, rows, key="changed_at", pk="price_history_id",
                 session_shift=timedelta(hours=5)):
        self.rows = sorted(rows, key=lambda r: r[key])
        self.key = key
        self.pk = pk
        self.shift = session_shift
        self.calls: list[dict] = []

    def bound(self, val: str) -> datetime:
        dt, _ = gia._parse_window(val)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc) + self.shift
        return dt

    def __call__(self, url, params, timeout_s, path):
        self.calls.append(dict(params))
        lo = self.bound(params["start_dt"])
        hi = self.bound(params["end_dt"])
        matched = [r for r in self.rows
                   if lo <= datetime.fromisoformat(r[self.key]) <= hi]
        limit = int(params.get("limit", 200))
        offset = int(params.get("offset", 0))
        return Resp({"data": matched[offset:offset + limit], "total": len(matched),
                     "limit": limit, "offset": offset})

    def keys(self, pages):
        return {r[self.pk] for page in pages for r in page}


def spread(n, start, end):
    """`n` price changes spread evenly over [start, end)."""
    lo = datetime.fromisoformat(start)
    hi = datetime.fromisoformat(end)
    step = (hi - lo) / n
    return [{"price_history_id": f"P{i:06d}",
             "changed_at": (lo + step * i).isoformat()} for i in range(n)]


def tail(n, start, step_seconds=300):
    """`n` rows written forward from `start` — the seam the defect left behind."""
    lo = datetime.fromisoformat(start)
    return [{"price_history_id": f"T{i:06d}",
             "changed_at": (lo + timedelta(seconds=step_seconds * (i + 1))).isoformat()}
            for i in range(n)]


def run(fabric, start, end, limit=1000, start_key="start_dt", end_key="end_dt",
        ledger=None):
    saved_req, saved_params = gia._request_page, gia._route_query_params
    gia._request_page = fabric
    gia._route_query_params = lambda path: {"start_dt", "end_dt", "limit", "offset"}
    extra = {"ledger": ledger} if HAS_LEDGER else {}
    try:
        return list(gia._fetch_all("/grocery/fake/price-history",
                                   {start_key: start, end_key: end},
                                   start_key, end_key, single_limit=limit,
                                   **extra))
    finally:
        gia._request_page, gia._route_query_params = saved_req, saved_params


def main() -> int:
    logging.basicConfig(level=logging.ERROR, format="%(levelname)s %(message)s")

    # 32 days of price changes at ~5/minute is the measured slot; scale the count
    # down to keep the unit test quick but keep the SHAPE: several leaves, and a
    # TAIL written after the naive bound's UTC reading.
    NAIVE_END = "2026-11-16T01:16:47"        # what the DAG param handed over
    UTC_END = "2026-11-16T01:16:47+00:00"    # the instant _fetch_all believed in
    AWARE_END = "2026-11-16T06:16:47+00:00"  # what the source heard instead
    START = "2026-10-15T01:18:52+00:00"
    BODY = spread(2960, START, UTC_END)      # inside BOTH readings of the window
    TAIL = tail(40, UTC_END)                 # 20 min of writes past the UTC reading
    DATA = BODY + TAIL
    TAIL_KEYS = {r["price_history_id"] for r in TAIL}

    # ------------------------------------------------------------------
    # 1. the measured defect
    # ------------------------------------------------------------------
    f = Fabric(DATA)
    pages = run(f, START, NAIVE_END)
    got = f.keys(pages)
    check("1a naive end bound: every row of the SERVED window is reachable",
          len(got) == len(DATA), f"yielded {len(got)} of {len(DATA)}")
    check("1b the rows in the seam the old split stopped short of are included",
          TAIL_KEYS <= got, f"missing {len(TAIL_KEYS - got)} of {len(TAIL_KEYS)}")
    check("1c the walk really did split (several requests, not one)",
          len(f.calls) > 3, f"{len(f.calls)} request(s)")

    # ------------------------------------------------------------------
    # 2. non-regression: the same window read at the UTC instant it names
    # ------------------------------------------------------------------
    f = Fabric(DATA)
    got = f.keys(run(f, START, UTC_END))
    check("2a explicit bounds: the window the string names, exactly",
          got == {r["price_history_id"] for r in BODY},
          f"yielded {len(got)} of {len(BODY)} (tail excluded, as it should be)")
    f = Fabric(DATA)
    got = f.keys(run(f, START, AWARE_END))
    check("2b the source's own reading of the naive bound, spelled out, holds all",
          got == {r["price_history_id"] for r in DATA},
          f"yielded {len(got)} of {len(DATA)}")

    # ------------------------------------------------------------------
    # 3. the outer edges keep the caller's own strings
    # ------------------------------------------------------------------
    f_edge = Fabric(DATA)
    ledger: list = []
    run(f_edge, START, NAIVE_END, ledger=ledger)
    page_fetches = [c for c in f_edge.calls if int(c.get("limit", 0)) != 1]
    # The proof is in the PAGE requests, not the probes: a probe at the root also
    # carries the raw strings, so counting it would let a walk that re-formats every
    # leaf pass (which is exactly what the deployed code did).
    check("3a a page request still carries the raw start string",
          START in [c["start_dt"] for c in page_fetches],
          f"{len(page_fetches)} page request(s)")
    check("3b a page request still carries the raw end string",
          NAIVE_END in [c["end_dt"] for c in page_fetches],
          f"naive end {'kept' if NAIVE_END in [c['end_dt'] for c in page_fetches] else 'REWRITTEN'}")

    # ------------------------------------------------------------------
    # 4. the leaves cover the whole served window
    # ------------------------------------------------------------------
    served_hi = max(f_edge.bound(c["end_dt"]) for c in page_fetches)
    check("4a no page request stops short of the window the source served",
          served_hi >= f_edge.bound(NAIVE_END),
          f"latest page end {served_hi.isoformat()} vs served "
          f"{f_edge.bound(NAIVE_END).isoformat()}")

    # ------------------------------------------------------------------
    # 5. a window that fits the cap is one request, unchanged
    # ------------------------------------------------------------------
    small = spread(300, START, UTC_END)
    f_small = Fabric(small)
    got = f_small.keys(run(f_small, START, NAIVE_END))
    small_fetches = [c for c in f_small.calls if int(c.get("limit", 0)) != 1]
    check("5a a window under the cap is one page request",
          len(small_fetches) == 1 and len(got) == len(small),
          f"{len(small_fetches)} page request(s), {len(got)} rows")

    # ------------------------------------------------------------------
    # 6. `*_date` routes keep date-shaped interior edges
    # ------------------------------------------------------------------
    if not HAS_PARTITION:
        skip("6a/6b partition helper", "not present in this dag file")
    else:
        parts = gia._partition(
            datetime(2026, 10, 1, tzinfo=timezone.utc),
            datetime(2026, 10, 5, tzinfo=timezone.utc),
            4, "2026-10-01", "2026-10-05", date_only=True)
        check("6a date-only splits emit date-shaped interior edges",
              all(len(p[2]) == 10 and len(p[3]) == 10 for p in parts[1:-1]),
              str([(p[2], p[3]) for p in parts]))
        check("6b ... and keep the caller's raw strings on the outer edges",
              parts[0][2] == "2026-10-01" and parts[-1][3] == "2026-10-05")

    # ------------------------------------------------------------------
    # 7. the ledger
    # ------------------------------------------------------------------
    if not HAS_LEDGER:
        skip("7a-7c ledger", "`_fetch_all` takes no ledger in this dag file")
    else:
        check("7a the ledger has one entry per leaf page request",
              len(ledger) == len(page_fetches),
              f"{len(ledger)} entries, {len(page_fetches)} page request(s)")
        check("7b every ledger row carries advertised, returned and the bounds asked for",
              all(set(e) == {"lo", "hi", "advertised", "rows", "paged"} for e in ledger))
        check("7c a complete walk's leaves all match what they advertised",
              all(e["advertised"] is None or e["rows"] == e["advertised"]
                  for e in ledger))

    # ------------------------------------------------------------------
    # 8/9. the refusal's verdict
    # ------------------------------------------------------------------
    clean = [{"lo": "2026-10-15T01:18:52+00:00", "hi": "2026-10-20T00:00:00+00:00",
              "advertised": 990, "rows": 990, "paged": False},
             {"lo": "2026-10-20T00:00:00+00:00", "hi": "2026-11-16T01:16:47",
              "advertised": 2010, "rows": 2010, "paged": False}]
    truncated = [dict(clean[0]), {**clean[1], "rows": 2000}]
    if not HAS_EXPLAIN:
        skip("8a-9a shortfall verdict", "no `_explain_shortfall` in this dag file")
    else:
        text = gia._explain_shortfall(
            "pos_price_history", "/grocery/pos/price-history",
            {"start_dt": START, "end_dt": NAIVE_END},
            "start_dt", "end_dt", 3000, 3010, clean)
        check("8a complete leaves are called a COVERAGE gap, not a truncation",
              "VERDICT: COVERAGE" in text, text.splitlines()[-1][:70])
        check("8b ... and the seam is named by bounds",
              "2026-11-16T01:16:47" in text)
        check("8c ... and the footing warning is printed for a naive bound",
              "FOOTING" in text and "end_dt" in text)

        text = gia._explain_shortfall(
            "pos_price_history", "/grocery/pos/price-history",
            {"start_dt": START, "end_dt": NAIVE_END},
            "start_dt", "end_dt", 3000, 2990, truncated)
        check("9a a short leaf is called a TRUNCATION and named",
              "VERDICT: TRUNCATION" in text and "advertised 2010, got 2000" in text)

    # ------------------------------------------------------------------
    # 10. missing keys + buckets, with the source stubbed
    # ------------------------------------------------------------------
    if not HAS_EXPLAIN:
        skip("10a-10c keys and buckets", "no `_explain_shortfall` in this dag file")
    else:
        saved = gia._source_keys_missing
        gia._source_keys_missing = lambda *a, **k: {
            "count": 10, "scanned": 3010, "truncated": False,
            "sample": [("2026-11-15 20:17:40.609357-05", "P0001"),
                       ("2026-11-15 20:18:40.767454-05", "P0002")],
            "buckets": [("2026-11-15 20:17", 6), ("2026-11-15 20:18", 4)],
            "error": None}
        try:
            text = gia._explain_shortfall(
                "pos_price_history", "/grocery/pos/price-history",
                {"start_dt": START, "end_dt": NAIVE_END}, "start_dt", "end_dt",
                3000, 2990, clean, relation="pos.price_history",
                pk_col="price_history_id", clock_col="changed_at",
                seen_pks={"P0003"})
        finally:
            gia._source_keys_missing = saved
        check("10a the missing keys are named in the refusal",
              "P0001" in text and "changed_at=2026-11-15 20:17:40.609357-05" in text)
        check("10b ... with the minute buckets, so the seam is a shape",
              "2026-11-15 20:17=6" in text, text.splitlines()[-1][:90])
        check("10c ... and the count first",
              "10 source row(s) in the window were never reached" in text)

    # ------------------------------------------------------------------
    # 11. footing is read off the string
    # ------------------------------------------------------------------
    if not hasattr(gia, "_is_naive_bound"):
        skip("11a-11d footing helper", "not present in this dag file")
    else:
        check("11a a naive bound is naive",
              gia._is_naive_bound("2026-11-16T01:16:47") is True)
        check("11b an explicit offset is not naive",
              gia._is_naive_bound("2026-11-16T01:16:47+00:00") is False)
        check("11c a date-only bound is not a naive instant",
              gia._is_naive_bound("2026-11-16") is False)
        check("11d an unparseable bound is not guessed at",
              gia._is_naive_bound("not-a-date") is False)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed"
          + (f", {len(SKIP)} skipped" if SKIP else ""))
    if FAIL:
        print("FAILED: " + "; ".join(FAIL))
    return 0 if not FAIL else 1


if __name__ == "__main__":
    sys.exit(main())
