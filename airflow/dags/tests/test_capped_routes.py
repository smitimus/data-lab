#!/usr/bin/env python3
"""
Capped-route completeness tests for grocery_ingest_api.py  [t_6b215e70]
=======================================================================
Run INSIDE the airflow-worker container (needs airflow; no source or EDW reach —
every response is fabricated):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_capped_routes.py

No pytest required — plain asserts, exit code 0 = pass.

THE DEFECT THIS EXISTS FOR. `/grocery/inventory/receipts` used to declare
`limit: int = Query(200, le=1000)` and **no `offset`**, and answer with a bare
JSON list (no `{data, total}`). Measured on test/107, 2026-11-15:

    window 2026-10-15..2026-11-16 (source: 6804 receipts) -> 1000 rows
    offset=0 / offset=900 / offset=1000 -> the SAME 1000 rows (offset ignored)
    limit=1001 -> 422 (the cap is server-side)

`_fetch_all` treated "the route advertises no total" as "one request is complete
by construction", so that full page landed as the whole window: raw_inv.receipts
held 1000 of 6804 rows while raw_inv.receipt_items held 44 days of line items,
leaving ~297k orphan rows that `grocery_retention`'s prune deleted and the next
ingest reloaded, every night, with the ingest task green throughout.

WHAT CHANGED SINCE (t_f8ff244a, verisim acd6784 / PR #18). That route now
declares `offset`, advertises `{data, total, limit, offset}`, and orders by
`received_dt DESC, receipt_id DESC`, so its loads are reconciled by count at every
leaf and it no longer exercises case 1 (measured on test/107: 6807 rows, 13
leaves, largest 714, `reconciliation ok — 6807 distinct vs 6807 advertised`; the
short-page line is gone from its log).

AND SINCE (t_0f5225d0, verisim 2f38b64 / PR #22) NO CONFIGURED ROUTE IS
COUNT-LESS AND CAPPED. `/grocery/pos/coupons` — the last one: `limit` le=1000, no
`offset`, bare list, ~8 rows — now answers `{data, total=8, limit, offset}` and
honours `offset` (measured on test/107 after the roll: 3/3/2 disjoint rows at
offsets 0/3/6, `limit=1001` → 422, `offset` declared in `/openapi.json`; the old
bytes returned the same three rows three times), and its loads are reconciled by
count like receipts'. The four remaining no-`total` routes serve the whole
relation with no `limit` at all, so there is nothing there to page.

So every count-less fixture below is a FABRICATED shape now, not a live route.
The rule is kept — and this file with it — because the next route to grow a cap
without a count must find the loader already refusing to trust a full page; this
file pins the loader, not any route's current shape.

THE RULE. For a route that reports no `total`, the only proof a window was read
whole is a SHORT PAGE. A full page is unprovable — a window holding exactly
`limit` rows and a window truncated at `limit` are the same payload — so the
window is split until every leaf comes back short. If the route also declares
`offset`, the pager does the same thing more cheaply. If neither lever exists and
the window cannot shrink (one second, or one day for a `*_date` parameter), the
load REFUSES: a page it cannot prove complete must never be reported as success.

Cases:
  1. the measured defect shape: bare list, no offset, 6804 rows > 1000-row cap
     -> every row is yielded (the old code yielded exactly 1000)
  2. a window holding exactly `limit` rows            -> complete, not duplicated
  3. a window that fits one page                      -> exactly one request
  4. a one-second window still over the cap, no lever -> RuntimeError (refuse)
  5. a one-DAY window on a `*_date` route over the cap-> RuntimeError (the date
                                                         floor, not a 60-deep
                                                         loop of the same day)
  6. bare list WITH `offset`                          -> pages to a short page
  7. the capability is DERIVED from the route's own declared parameters
  8. a `{data, total}` route — the shape `/grocery/inventory/receipts` has now:
     one request when total <= limit, and every row when it is not
  9. `inv_receipts` still declares the window this proof needs
 10. the server-side cap is what stops a single page, not a client choice
 11. a counted window over the page size is PARTITIONED, not paged: every request
     carries offset=0, each leaf is one request, and the union is the total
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

spec = importlib.util.spec_from_file_location("gia_capped", DAG_PATH)
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


class _Recorder(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record):
        self.messages.append(record.getMessage())


class Resp:
    """The three attributes the loader reads off a response."""

    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def _utc(dt: datetime) -> datetime:
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


class Fabric:
    """A fake source that behaves like one measured route, exactly.

    `total=True`  -> `{data, total, limit, offset}` envelope, `offset` honoured.
    `total=False` -> bare list; `offset_ok` decides whether `offset` is honoured
                     (the receipts route ignores it entirely).
    `date_only`   -> bounds are `*_date` strings and filter whole days.
    """

    def __init__(self, rows, key="received_dt", total=True, offset_ok=True,
                 date_only=False):
        self.rows = sorted(rows, key=lambda r: (_utc(datetime.fromisoformat(r[key])),
                                                r["receipt_id"]), reverse=True)
        self.key = key
        self.total = total
        self.offset_ok = offset_ok
        self.date_only = date_only
        self.calls: list[dict] = []

    def _in_window(self, row, start_key, end_key, params):
        lo, _ = gia._parse_window(params[start_key])
        hi, _ = gia._parse_window(params[end_key])
        dt = _utc(datetime.fromisoformat(row[self.key]))
        if self.date_only:
            return lo.date() <= dt.date() <= hi.date()
        return _utc(lo) <= dt <= _utc(hi)

    def __call__(self, url, params, timeout_s, path):
        self.calls.append(dict(params))
        start_key = "start_date" if self.date_only else "start_dt"
        end_key = "end_date" if self.date_only else "end_dt"
        matched = [r for r in self.rows
                   if self._in_window(r, start_key, end_key, params)]
        limit = int(params.get("limit", 200))
        offset = int(params.get("offset", 0)) if self.offset_ok else 0
        page = matched[offset:offset + limit]
        if self.total:
            return Resp({"data": page, "total": len(matched),
                         "limit": limit, "offset": offset})
        return Resp(page)

    # helpers for assertions
    def ids(self, pages):
        return {r["receipt_id"] for page in pages for r in page}


def rows(n, start="2026-10-15T00:00:00-04:00", step_minutes=6):
    """`n` receipts spread forward from `start`."""
    base = datetime.fromisoformat(start)
    return [{"receipt_id": f"R{i:05d}",
             "received_dt": (base + timedelta(minutes=i * step_minutes)).isoformat()}
            for i in range(n)]


def rows_at(n, at):
    """`n` receipts sharing one instant — the unsplittable-pile fixture."""
    return [{"receipt_id": f"R{i:05d}", "received_dt": at} for i in range(n)]


def run(fabric, start, end, declared, limit=1000, start_key="start_dt",
        end_key="end_dt"):
    """Drive the shipped `_fetch_all` against a fabricated route."""
    saved_req, saved_params = gia._request_page, gia._route_query_params
    gia._request_page = fabric
    gia._route_query_params = lambda path: declared
    try:
        params = {start_key: start, end_key: end}
        return list(gia._fetch_all("/grocery/fake/route", params, start_key,
                                   end_key, single_limit=limit))
    finally:
        gia._request_page, gia._route_query_params = saved_req, saved_params


def raises(fn, *a, **k) -> str | None:
    try:
        fn(*a, **k)
    except RuntimeError as e:
        return str(e)
    return None


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    # Sizes taken from the measured slot: 6804 receipts in a 32-day window,
    # ~357/day, page cap 1000.
    DATA = rows(6804)
    WIN = ("2026-10-15T00:00:00-04:00", "2026-11-17T00:00:00-05:00")

    # ------------------------------------------------------------------
    # 1. the measured defect SHAPE — receipts before acd6784: 6804 rows behind a
    #    1000-row cap, bare list, no offset. No configured route has this shape
    #    any more (`pos_coupons`, the last, became counted at verisim 2f38b64), so
    #    the fixture is the only place it survives.
    # ------------------------------------------------------------------
    f = Fabric(DATA, total=False, offset_ok=False)
    pages = run(f, *WIN, declared={"start_dt", "end_dt", "limit"})
    got = f.ids(pages)
    check("1a every row is yielded, not just the first page",
          len(got) == 6804, f"yielded {len(got)} of 6804 across {len(pages)} page(s)")
    check("1b the read splits instead of landing the first full page: every "
          "yielded page is a SHORT page",
          len(pages) > 1 and max(len(p) for p in pages) < 1000,
          f"{len(pages)} pages, largest {max((len(p) for p in pages), default=0)}")
    check("1c no page is fuller than the route's cap",
          all(len(p) <= 1000 for p in pages),
          f"largest page {max((len(p) for p in pages), default=0)}")
    check("1d the union of pages is exactly the source's key set",
          got == {r["receipt_id"] for r in DATA})
    check("1e splitting stayed cheap (no per-row requests)",
          len(f.calls) <= 40, f"{len(f.calls)} requests")

    # ------------------------------------------------------------------
    # 2. a window holding EXACTLY the page size: complete, and not lost
    # ------------------------------------------------------------------
    exact = rows(1000)
    f2 = Fabric(exact, total=False, offset_ok=False)
    pages2 = run(f2, *WIN, declared={"start_dt", "end_dt", "limit"})
    check("2a an exactly-full window is complete (1000 of 1000)",
          len(f2.ids(pages2)) == 1000, f"{len(f2.ids(pages2))} of 1000")

    # ------------------------------------------------------------------
    # 3. a window that fits one page: one request, and it says why it trusts it
    # ------------------------------------------------------------------
    rec = _Recorder()
    logs = logging.getLogger(gia.__name__)
    logs.addHandler(rec)
    small = rows(723)      # measured: 2026-11-13..2026-11-16 returns 723
    f3 = Fabric(small, total=False, offset_ok=False)
    pages3 = run(f3, *WIN, declared={"start_dt", "end_dt", "limit"})
    check("3a a short page is one request",
          len(f3.calls) == 2,   # one count probe + one page
          f"{len(f3.calls)} requests")
    check("3b a short page lands every row", len(f3.ids(pages3)) == 723)
    check("3c the log states the proof (short page: complete)",
          any("short page: complete" in m for m in rec.messages),
          "; ".join(m for m in rec.messages if "short page" in m)[:120])
    logs.removeHandler(rec)

    # ------------------------------------------------------------------
    # 4. REFUSE: a one-second window over the cap with no offset and no count
    # ------------------------------------------------------------------
    crowded = rows_at(1500, "2026-11-01T00:00:00-04:00")   # 1500 rows, one instant
    f4 = Fabric(crowded, total=False, offset_ok=False)
    err = raises(run, f4, "2026-11-01T00:00:00-04:00", "2026-11-01T00:00:01-04:00",
                 {"start_dt", "end_dt", "limit"})
    check("4a a page it cannot prove complete FAILS the load", err is not None,
          (err or "no error raised")[:140])
    check("4b the refusal names the route, the cap and the reason",
          bool(err) and "/grocery/fake/route" in err and "1000" in err
          and "cannot prove complete" in err)

    # ------------------------------------------------------------------
    # 5. the DATE floor: a one-day window on a `*_date` route cannot be split
    # ------------------------------------------------------------------
    f5 = Fabric(rows_at(1500, "2026-11-01T10:00:00-04:00"), total=False,
                offset_ok=False, date_only=True)
    err5 = raises(run, f5, "2026-11-01", "2026-11-02", {"start_date", "end_date"},
                  start_key="start_date", end_key="end_date")
    check("5a a one-day window over the cap refuses instead of re-asking the "
          "same day 60 times", err5 is not None, (err5 or "no error raised")[:140])
    check("5b the date-only refusal is bounded (no 60-deep walk)",
          len(f5.calls) <= 4, f"{len(f5.calls)} requests")

    # ------------------------------------------------------------------
    # 6. a bare list whose route DOES declare offset: page to a short page
    # ------------------------------------------------------------------
    f6 = Fabric(DATA, total=False, offset_ok=True)
    pages6 = run(f6, *WIN, declared={"start_dt", "end_dt", "limit", "offset"})
    check("6a an offset-capable count-less route lands every row",
          len(f6.ids(pages6)) == 6804, f"{len(f6.ids(pages6))} of 6804")
    check("6b it pages rather than bisecting",
          any(c.get("offset", 0) > 0 for c in f6.calls),
          f"offsets used: {sorted({c.get('offset', 0) for c in f6.calls})[:6]}")

    # ------------------------------------------------------------------
    # 7. the capability is DERIVED from the route's declared parameters.
    #    The two paths are deliberately FABRICATED: `_route_query_params` is
    #    stubbed underneath, so the only thing under test is the derivation.
    #    Naming a live route here is what made this case rot twice — receipts
    #    stopped being count-less at verisim acd6784 (t_f8ff244a) and coupons at
    #    2f38b64 (t_0f5225d0) — which turned a real assertion about `_route_takes`
    #    into a claim about a route's current shape. With no configured route
    #    count-less and capped any more, this is the ONLY place the derivation is
    #    pinned, so it must not name a route that can change shape under it.
    # ------------------------------------------------------------------
    saved = gia._route_query_params
    try:
        gia._route_query_params = lambda p: {"start_dt", "end_dt", "limit"}
        capped = gia._route_takes("/grocery/fake/count-less-route", "offset")
        gia._route_query_params = lambda p: {"start_dt", "end_dt", "limit", "offset"}
        pageable = gia._route_takes("/grocery/fake/counted-route", "offset")
        gia._route_query_params = lambda p: None
        unknown = gia._route_takes("/grocery/fake/count-less-route", "offset")
    finally:
        gia._route_query_params = saved
    check("7a a route with no `offset` is read as capped", capped is False)
    check("7b a route declaring `offset` is read as pageable", pageable is True)
    check("7c an unreadable spec is UNKNOWN, not 'capped' (fail closed), and the "
          "caller splits the window instead", unknown is None)

    # ------------------------------------------------------------------
    # 8. a `{data, total}` route is untouched
    # ------------------------------------------------------------------
    f8 = Fabric(DATA, total=True, offset_ok=True)
    pages8 = run(f8, *WIN, declared={"start_dt", "end_dt", "limit", "offset"})
    check("8a a counted route still lands every row",
          len(f8.ids(pages8)) == 6804, f"{len(f8.ids(pages8))} of 6804")
    f9 = Fabric(rows(400), total=True, offset_ok=True)
    pages9 = run(f9, *WIN, declared={"start_dt", "end_dt", "limit", "offset"})
    check("8b a counted window under the page size is still ONE page request",
          sum(1 for c in f9.calls if c.get("limit") != 1) == 1,
          f"{len(f9.calls)} requests total (incl. the count probe)")
    check("8c and it lands every row", len(f9.ids(pages9)) == 400)

    # ------------------------------------------------------------------
    # 9. the config the proof depends on: receipts keeps its window
    # ------------------------------------------------------------------
    cfg = next((c for c in gia.TABLE_CONFIGS if c[0] == "inv_receipts"), None)
    check("9a inv_receipts is configured incremental on received_dt with a window",
          cfg is not None and cfg[5] == "incremental" and cfg[6] == "received_dt"
          and (cfg[7], cfg[8]) == ("start_dt", "end_dt"),
          str(cfg))
    check("9b inv_receipts reconciles against inv.receipts",
          gia.SOURCE_RELATIONS.get("inv_receipts") == "inv.receipts",
          str(gia.SOURCE_RELATIONS.get("inv_receipts")))

    # ------------------------------------------------------------------
    # 10. the cap is the ROUTE's, not a client choice: the loader asks for the
    #     probed page size and never for more than it was allowed
    # ------------------------------------------------------------------
    check("10a the loader's page size honours the probe (limit passed through)",
          all(int(c["limit"]) <= 1000 for c in f.calls),
          f"limits used: {sorted({int(c['limit']) for c in f.calls})}")

    # ------------------------------------------------------------------
    # 11. a COUNTED window over the page size: partitioned, not paged. This is the
    #     shape `/grocery/inventory/receipts` has since verisim acd6784 and the path
    #     its loads actually take (measured on test/107, t_f8ff244a: 6807 rows,
    #     13 leaves, largest 714, every leaf "(single request)", reconciliation
    #     6807 distinct vs 6807 advertised). It differs from case 8 in size only:
    #     8 is the window that fits, this is the window that has to be split — and
    #     the assertion is that the split is by DATE, never by offset, so no page
    #     boundary can drop a row.
    # ------------------------------------------------------------------
    f11 = Fabric(DATA, total=True, offset_ok=True)
    pages11 = run(f11, *WIN, declared={"start_dt", "end_dt", "limit", "offset"})
    check("11a a counted window over the cap still lands every row",
          f11.ids(pages11) == {r["receipt_id"] for r in DATA},
          f"{len(f11.ids(pages11))} of 6804")
    check("11b it is partitioned, not paged: no request carries an offset",
          not any(int(c.get("offset", 0)) > 0 for c in f11.calls),
          f"offsets used: {sorted({int(c.get('offset', 0)) for c in f11.calls})}")
    check("11c no leaf exceeds the route's cap",
          all(len(p) <= 1000 for p in pages11),
          f"{len(pages11)} leaves, largest {max((len(p) for p in pages11), default=0)}")
    check("11d partitioning stayed cheap (a probe per node, one page per leaf, "
          "never a request per row)",
          len(f11.calls) <= 60 and len(f11.calls) < len(DATA) / 10,
          f"{len(f11.calls)} requests for {len(DATA)} rows over "
          f"{len(pages11)} leaves")

    print()
    print(f"{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("FAILED: " + "; ".join(FAIL))
    return 0 if not FAIL else 1


if __name__ == "__main__":
    sys.exit(main())
