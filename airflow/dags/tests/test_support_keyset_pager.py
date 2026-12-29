#!/usr/bin/env python3
"""
test_support_keyset_pager.py — `_Pager`'s keyset-cursor walk, and its OFFSET fallback
=====================================================================================

`_Pager` pages the two full-reload ticket routes (`/support/ticket-comments`,
`/support/ticket-actions`) with verisim's keyset cursor (t_194a7be7) and every
other route — and any route that does not serve the cursor params — by OFFSET.
Both walks must land exactly the source rows, because the completeness guard
(`rows_served >= advertised_total`) and `verify_raw_vs_source` are reconciled on
them. This suite drives the real `_Pager` against a stubbed route that honours
the verisim contract, and pins the four behaviours the switch depends on:

  1. **The cursor walk serves every row EXACTLY ONCE, with no page overlap.**
     Envelope: page 1 is `limit&offset=0` (envelope `data,total,limit,offset`);
     pages 2..N send `created_before` + `created_before_id` + `count=false` and
     receive rows strictly older than that `(created_dt, id)` pair, with
     `next_created_before`/`next_created_before_id` and NO `total` key. Tie-heavy
     seeds are included: the cursor is a two-column row comparison, so a page
     boundary inside a same-instant tie cluster must not drop or repeat a row.
  2. **A row prepended mid-walk does not disturb the walk.** That was the
     moving-head case the 250-row OFFSET overlap existed for (t_f7698f0e); rows
     are strictly older than the cursor, so they need no overlap at all. Every
     pre-existing row lands exactly once, and the prepended rows (newer than
     page 1's last row) wait for the next run.
  3. **A route that does not take the cursor still walks by OFFSET**: the two
     real shapes — an older support image that ignores the unknown query params
     and answers the offset=0 page again (200, no `next_created_before`), and a
     route that knows the params and rejects the pair (422). Both fall back
     mid-walk, keep the 1/PAGE_OVERLAP_FRACTION page overlap, and land every
     row.
  4. **`advertised_total` is page 1's `total` only.** Cursor pages carry no
     `total` (`count=false`), so the guard must still reconcile against the
     first page and still refuse a short walk.

No database, no API, no Airflow: `support_ingest_api` is exec'd with
airflow/psycopg2/requests/pipeline_dag/edw stubbed (the same loader
`test_support_ingest_contract.py` and `test_support_ingest_transition.py` use).
Plain asserts with a `__main__` runner — there is no pytest in this stack:

    python3 airflow/dags/tests/test_support_keyset_pager.py [dags_dir]
"""
from __future__ import annotations

from collections import Counter
import logging
import pathlib
import sys
import types

DAGS = pathlib.Path(__file__).resolve().parent.parent


# ── the module, with every runtime seam stubbed ─────────────────────────────

def load(dags_dir=None, name="si_keyset_pager"):
    """Exec support_ingest_api with airflow/psycopg2/requests/pipeline_dag/edw stubbed."""
    path = pathlib.Path(dags_dir or DAGS) / "support_ingest_api.py"
    src = path.read_text()

    class _Op:
        def __init__(self, *a, **kw):
            self.__dict__.update(kw)

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    class _TaskGroup:
        def __init__(self, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _OpList(list):
        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return other

    # The DAG body ends with `ingest_tasks >> verify`; a plain list cannot carry
    # `>>`. One named textual rewrite, asserted so a rename fails loudly here.
    _TASKS_INIT = "    ingest_tasks = []"
    assert _TASKS_INIT in src, (
        "support_ingest_api.py no longer contains `ingest_tasks = []` — this "
        "loader rewrites that initialiser to stub Airflow's `>>`")
    src = src.replace(_TASKS_INIT, "    ingest_tasks = _OpList()")

    pkg = types.ModuleType("airflow")
    pkg.__path__ = []
    ops = types.ModuleType("airflow.operators")
    ops.__path__ = []
    py = types.ModuleType("airflow.operators.python")
    py.PythonOperator = _Op
    utils = types.ModuleType("airflow.utils")
    utils.__path__ = []
    tg = types.ModuleType("airflow.utils.task_group")
    tg.TaskGroup = _TaskGroup
    for n, m in (("airflow", pkg), ("airflow.operators", ops),
                 ("airflow.operators.python", py),
                 ("airflow.utils", utils), ("airflow.utils.task_group", tg)):
        sys.modules[n] = m

    pd = types.ModuleType("pipeline_dag")

    class _Dag:
        tasks = []

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    pd.build_dag = lambda *a, **kw: _Dag()
    sys.modules["pipeline_dag"] = pd

    pa = types.ModuleType("pipeline_alerts")
    pa.alert_on_failure = lambda *a, **kw: None
    sys.modules["pipeline_alerts"] = pa

    psy = types.ModuleType("psycopg2")
    psy.Error = type("_Err", (Exception,), {})
    psy.extras = types.SimpleNamespace(execute_batch=lambda *a, **kw: None)
    sys.modules["psycopg2"] = psy
    sys.modules["psycopg2.extras"] = psy.extras

    rq = types.ModuleType("requests")
    rq.get = lambda *a, **kw: None
    rq.RequestException = Exception
    sys.modules["requests"] = rq

    edw = types.ModuleType("edw")
    edw.connect = lambda *a, **kw: None
    sys.modules["edw"] = edw

    mod = types.ModuleType(name)
    mod.__file__ = str(path)
    mod.__dict__["_OpList"] = _OpList
    exec(compile(src, str(path), "exec"), mod.__dict__)
    return mod


# ── a scripted route honouring the verisim t_194a7be7 contract ──────────────

class _Resp:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}: {self._body}")

    def json(self):
        return self._body


class FakeTicketRoute:
    """One ticket route, pageable the way the API really pages.

    contract="keyset" — verisim >= 1.3.16: the cursor pair runs the literal
        `(created_dt, id) < (created_before, created_before_id)` walk at
        OFFSET 0, adds `next_created_before`/`next_created_before_id`, and
        omits `total` when `count=false`.
    contract="ignore" — an OLDER support image: no cursor params declared, so
        the unknown query params are ignored and the request is an OFFSET page
        at the `offset` it carries (default 0).
    contract="reject" — a build that validates the pair and answers 422.
    """

    def __init__(self, rows, id_col="comment_id", contract="keyset",
                 total_override=None):
        self.id_col = id_col
        self.contract = contract
        self.total_override = total_override
        self.rows = sorted(rows, key=lambda r: (r.get("created_dt"),
                                                r.get(self.id_col)),
                           reverse=True)
        self.calls = []

    def __call__(self, url, params, timeout, path):
        self.calls.append(dict(params))
        p = dict(params)
        limit = int(p["limit"])
        offset = int(p.get("offset", 0))
        cb = p.get("created_before")
        cbid = p.get("created_before_id")
        if (cb is None) != (cbid is None):
            return _Resp(422, {"detail": "half a cursor pair"})
        if cb is not None:
            if self.contract == "reject":
                return _Resp(422, {"detail": "cursor params rejected"})
            if offset:
                return _Resp(422, {"detail": "nonzero offset with cursor"})
            if self.contract == "keyset":
                rest = [r for r in self.rows
                        if (r["created_dt"], r[self.id_col]) < (cb, cbid)]
                page = rest[:limit]
                body = {"data": page, "limit": limit, "offset": 0}
                if p.get("count", "true") not in ("false", False):
                    body["total"] = self.total()
                body["next_created_before"] = (page[-1]["created_dt"] if page
                                               else None)
                body["next_created_before_id"] = (page[-1][self.id_col] if page
                                                  else None)
                return _Resp(200, body)
            # "ignore": fall through to the OFFSET page (params unknown to it)
        page = self.rows[offset:offset + limit]
        return _Resp(200, {"data": page, "total": self.total(),
                           "limit": limit, "offset": offset})

    def total(self):
        return self.total_override if self.total_override is not None else len(self.rows)


def _seed(n, id_col="comment_id", *, tie_cluster=0, tz="+00:00",
          micros="000000"):
    """n rows, newest-first, fixed-width instants; `tie_cluster` rows per instant.

    With `tie_cluster=8`, rows i=0..7 share one `created_dt`, i=8..15 the next,
    and so on (seconds stay 00; the id breaks the tie). Pick a `page_size` that
    is not a multiple of `tie_cluster` so a page boundary lands inside a cluster.
    """
    rows = []
    for i in range(n):
        if tie_cluster:
            group = i // tie_cluster
            ts = (f"2026-12-27T10:{group // 60:02d}:{group % 60:02d}"
                  f".{micros}{tz}")
        else:
            ts = f"2026-12-27T10:{i // 60:02d}:{i % 60:02d}.{micros}{tz}"
        rows.append({id_col: f"00000000-0000-0000-0000-{i:012d}",
                     "created_dt": ts, "body": f"row {i}"})
    return rows


def _walk(mod, pager):
    landed = []
    for page in pager.pages():
        landed.extend(page)
    return landed


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())

    def text(self):
        return "\n".join(self.lines)


def _capture_into(mod):
    cap = _Capture()
    logger = logging.getLogger(mod.log.name)
    logger.setLevel(logging.DEBUG)
    logger.addHandler(cap)
    return logger, cap


# ── 1. the keyset walk: every row exactly once, no overlap ──────────────────

def test_cursor_walk_lands_every_row_exactly_once_on_both_ticket_routes():
    for path, id_col in (("/support/ticket-comments", "comment_id"),
                         ("/support/ticket-actions", "action_id")):
        mod = load()
        seed = _seed(53, id_col, tie_cluster=8)   # boundaries fall inside ties
        counts = Counter(r["created_dt"] for r in seed)
        assert max(counts.values()) == 8, (
            f"{path}: fixture must emit 8-row same-instant clusters, got max "
            f"timestamp multiplicity {max(counts.values())}")
        route = FakeTicketRoute(seed, id_col=id_col)
        mod._request_page = route
        pager = mod._Pager(path, {}, max_page_fetch=7)
        landed = _walk(mod, pager)

        ids = [r[id_col] for r in landed]
        assert len(ids) == len(set(ids)) == len(seed), (
            f"{path}: the keyset walk yielded {len(ids)} rows / {len(set(ids))} "
            f"distinct for a {len(seed)}-row seed — a cursor page must never "
            f"repeat or skip a row (no overlap on a keyset walk)")
        assert set(ids) == {r[id_col] for r in seed}, (
            f"{path}: the keyset walk missed rows: "
            f"{sorted({r[id_col] for r in seed} - set(ids))[:5]}")
        # page size 7 vs cluster 8: a boundary must split a tie cluster, so the
        # `(created_dt, id)` tiebreaker (not the timestamp alone) carries the walk
        same_instant_bounds = [
            k for k in range(7, len(landed), 7)
            if landed[k]["created_dt"] == landed[k - 1]["created_dt"]]
        assert same_instant_bounds, (
            f"{path}: no page boundary landed inside a same-instant tie cluster "
            f"— the (created_dt, id) tiebreaker would be untested")
        # within those clusters the route serves ids descending (the tiebreaker)
        for k in same_instant_bounds:
            assert landed[k - 1][id_col] > landed[k][id_col], (
                f"{path}: tie cluster not id-descending at boundary {k}: "
                f"{landed[k - 1][id_col]} then {landed[k][id_col]}")
        assert pager.walk_mode == "keyset", pager.walk_mode
        assert pager.advertised_total == 53, pager.advertised_total
        assert pager.rows_served == 53 and pager.pages_served == 8, (
            pager.rows_served, pager.pages_served)

        page1, rest = route.calls[0], route.calls[1:]
        assert "created_before" not in page1 and int(page1["offset"]) == 0, page1
        assert len(rest) == 7, len(rest)
        for c in rest:
            assert c.get("created_before") and c.get("created_before_id"), c
            assert c.get("count") == "false", (
                f"{path}: a cursor page did not carry count=false: {c}")
            assert int(c.get("offset", 0)) == 0, (
                f"{path}: a cursor page carried a non-zero offset: {c}")
            assert "limit" in c and "created_before" in c, c
        # every cursor is different from the one before it (strictly older)
        cursors = [(c["created_before"], c["created_before_id"]) for c in rest]
        assert all(cursors[i] != cursors[i - 1] for i in range(1, len(cursors))), (
            f"{path}: cursor repeated — {cursors}")


def test_cursor_values_are_the_previous_page_last_row_verbatim():
    """The cursor passed to page N+1 is the last row of page N, byte-for-byte.

    The route renders `created_dt` as a timestamp string with a `-05:00` offset
    on test/107 (or a UTC `+00:00` on another server); the loader must send it
    back verbatim rather than reformatting it.
    """
    mod = load()
    # 4 rows share an instant, 4-row pages -> page 2 starts inside a tie
    seed = _seed(10, tie_cluster=4, tz="-05:00", micros="123456")
    assert max(Counter(r["created_dt"] for r in seed).values()) == 4, (
        "fixture must emit 4-row same-instant clusters")
    route = FakeTicketRoute(seed)
    mod._request_page = route
    pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=4)
    landed = _walk(mod, pager)
    assert len(landed) == 10, len(landed)
    want = (landed[3]["created_dt"], landed[3]["comment_id"])
    got = (route.calls[1]["created_before"], route.calls[1]["created_before_id"])
    assert got == want, f"page 2 cursor {got} != page 1's last row {want}"
    want2 = (landed[7]["created_dt"], landed[7]["comment_id"])
    got2 = (route.calls[2]["created_before"], route.calls[2]["created_before_id"])
    assert got2 == want2, f"page 3 cursor {got2} != page 2's last row {want2}"


# ── 2. the moving-head case the OFFSET overlap existed for ──────────────────

def test_mid_walk_prepends_do_not_disturb_a_cursor_walk():
    mod = load()
    seed = _seed(30, tie_cluster=5)
    route = FakeTicketRoute(seed)
    # one new newest row arrives before each request after the first
    newborns = [{"comment_id": f"ffffffff-0000-0000-0000-{i:012d}",
                 "created_dt": f"2026-12-27T11:00:{i:02d}.000000+00:00",
                 "body": f"newborn {i}"} for i in range(5)]

    def handler(url, params, timeout, path):
        if route.calls and newborns:
            route.rows.insert(0, newborns.pop(0))
        return route(url, params, timeout, path)

    mod._request_page = handler
    pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=6)
    landed = _walk(mod, pager)

    ids = [r["comment_id"] for r in landed]
    assert len(ids) == len(set(ids)) == len(seed), (
        f"landed {len(ids)} rows / {len(set(ids))} distinct for a {len(seed)}-row "
        f"seed — a prepended row shifted the window (that is what the OFFSET "
        f"overlap used to absorb)")
    assert {r["comment_id"] for r in landed} == {r["comment_id"] for r in seed}
    assert pager.walk_mode == "keyset", pager.walk_mode
    assert not any(c.get("offset", 0) for c in route.calls), (
        "a keyset walk must never send a non-zero offset")
    assert pager.advertised_total == 30, pager.advertised_total


# ── 3. the OFFSET fallback: a route that does not serve the cursor ──────────

def test_route_that_ignores_cursor_params_falls_back_to_offset():
    """An older support image (no cursor params): 200, params ignored, and the
    request is served as an offset=0 page again — no next_created_before key."""
    mod = load()
    logger, cap = _capture_into(mod)
    try:
        seed = _seed(20)
        route = FakeTicketRoute(seed, contract="ignore")
        mod._request_page = route
        pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=7)
        landed = _walk(mod, pager)
    finally:
        logger.removeHandler(cap)

    assert {r["comment_id"] for r in landed} == {r["comment_id"] for r in seed}, (
        "the OFFSET fallback lost rows")
    assert pager.walk_mode == "offset", pager.walk_mode
    assert pager.advertised_total == 20, pager.advertised_total
    assert "route ignored the keyset cursor params" in cap.text(), cap.text()
    # the fallback walked OFFSET with the 1/PAGE_OVERLAP_FRACTION overlap
    offsets = [int(c["offset"]) for c in route.calls if "created_before" not in c]
    step = 7 - max(1, 7 // mod.PAGE_OVERLAP_FRACTION)
    assert offsets[:3] == [0, step, 2 * step], offsets
    assert any(c.get("count") is None for c in route.calls), (
        "the fallback kept count=false on an OFFSET page")
    # the discarded offset=0 cursor attempt was not yielded twice: page 1 (7),
    # then offsets step/2*step/3*step -> 7 + 7 + 7 + 2 = 23 rows (overlap only)
    assert len(landed) == 7 + 7 + 7 + 2, len(landed)


def test_route_that_rejects_cursor_params_422_falls_back_to_offset():
    mod = load()
    logger, cap = _capture_into(mod)
    try:
        route = FakeTicketRoute(_seed(20, "action_id"), id_col="action_id",
                                contract="reject")
        mod._request_page = route
        pager = mod._Pager("/support/ticket-actions", {}, max_page_fetch=7)
        landed = _walk(mod, pager)
    finally:
        logger.removeHandler(cap)

    assert len({r["action_id"] for r in landed}) == 20, (
        f"the 422 fallback landed {len({r['action_id'] for r in landed})} of 20")
    assert len(landed) > 20, (
        "the OFFSET fallback yielded no overlap rows — the 1/PAGE_OVERLAP_FRACTION "
        "step was lost on the fallback")
    assert pager.walk_mode == "offset", pager.walk_mode
    assert "route rejected the keyset cursor params (HTTP 422)" in cap.text(), cap.text()
    offsets = [int(c["offset"]) for c in route.calls if "created_before" not in c]
    step = 7 - max(1, 7 // mod.PAGE_OVERLAP_FRACTION)
    assert offsets[:3] == [0, step, 2 * step], offsets


def test_non_ticket_route_never_sends_cursor_params():
    """Every other route keeps the OFFSET walk untouched."""
    mod = load()
    seed = _seed(20)
    route = FakeTicketRoute(seed)
    mod._request_page = route
    pager = mod._Pager("/support/tickets", {}, max_page_fetch=7)
    assert pager.cursor_id_col is None, pager.cursor_id_col
    landed = _walk(mod, pager)
    assert {r["comment_id"] for r in landed} == {r["comment_id"] for r in seed}
    assert pager.walk_mode == "offset", pager.walk_mode
    assert all("created_before" not in c and "count" not in c for c in route.calls), (
        f"a non-ticket route was sent cursor params: {route.calls}")


def test_rows_without_cursor_columns_stay_on_the_offset_walk():
    """A stub / legacy row shape that carries no created_dt/id cannot build a
    cursor: the pager says so and keeps walking by OFFSET instead of raising."""
    mod = load()
    logger, cap = _capture_into(mod)
    try:
        seed = [{"id": f"r{i:03d}"} for i in range(12)]
        route = FakeTicketRoute(seed, id_col="id")
        mod._request_page = route
        pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=4)
        landed = _walk(mod, pager)
    finally:
        logger.removeHandler(cap)
    assert {r["id"] for r in landed} == {r["id"] for r in seed}
    assert pager.walk_mode == "offset", pager.walk_mode
    assert "no created_dt/comment_id" in cap.text(), cap.text()
    assert all("created_before" not in c for c in route.calls), (
        "sent a cursor built from a row that had none")


# ── 4. the completeness guard is page-1 `total` only ────────────────────────

def test_cursor_pages_carry_no_total_and_the_guard_still_fires():
    """`count=false` pages omit `total`; a walk short of page 1's total raises."""
    mod = load()
    seed = _seed(20)
    route = FakeTicketRoute(seed, total_override=20)
    seen = {"n": 0}

    def shrink_after_page_one(url, params, timeout, path):
        resp = route(url, params, timeout, path)
        seen["n"] += 1
        if seen["n"] == 1:
            body = resp.json()
            body["data"] = body["data"][:7]          # page 1 is full (7 rows)
            route.rows = route.rows[10:]             # tail gone for later pages
        return resp

    mod._request_page = shrink_after_page_one
    pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=7)
    try:
        _walk(mod, pager)
    except RuntimeError as e:
        assert "partial load" in str(e), str(e)
        assert "total=20" in str(e), str(e)
    else:
        raise AssertionError(
            f"a short walk (rows_served={pager.rows_served}) against page 1's "
            f"total=20 did not raise")
    # the later responses omitted `total` (count=false) and advertised_total
    # still equals page 1's figure
    assert pager.advertised_total == 20, pager.advertised_total
    assert pager.walk_mode == "keyset", pager.walk_mode


def test_cursor_that_does_not_advance_raises():
    """A server repeating its own cursor would loop forever; refuse it."""
    mod = load()
    seed = _seed(10, tie_cluster=5)
    route = FakeTicketRoute(seed)

    def stuck(url, params, timeout, path):
        resp = route(url, params, timeout, path)
        if "created_before" in params:
            body = resp.json()
            body["next_created_before"] = params["created_before"]
            body["next_created_before_id"] = params["created_before_id"]
        return resp

    mod._request_page = stuck
    pager = mod._Pager("/support/ticket-comments", {}, max_page_fetch=5)
    try:
        _walk(mod, pager)
    except RuntimeError as e:
        assert "keyset cursor did not advance" in str(e), str(e)
    else:
        raise AssertionError("a non-advancing cursor did not raise")


# ── registry: the cursor columns are the ticket tables' own PKs ─────────────

def test_cursor_columns_are_the_ticket_tables_pk_columns():
    mod = load()
    assert set(mod.KEYSET_CURSOR_ID_COLS) == {
        "/support/ticket-comments", "/support/ticket-actions"}, \
        mod.KEYSET_CURSOR_ID_COLS
    by_path = {cfg[1]: cfg[4] for cfg in mod.TABLE_CONFIGS}
    for path, col in mod.KEYSET_CURSOR_ID_COLS.items():
        assert path in by_path, f"{path} is not a configured route"
        assert by_path[path] == col, (
            f"{path} tiebreaker is {col!r} but its raw PK is {by_path[path]!r} — "
            f"the route returns that column as the cursor id")


# ── runner ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if len(sys.argv) > 1:
        DAGS = pathlib.Path(sys.argv[1]).resolve()
    failures = 0
    names = sorted(n for n in globals() if n.startswith("test_"))
    for name in names:
        fn = globals()[name]
        try:
            fn()
        except AssertionError as e:
            failures += 1
            print(f"FAIL {name}: {e}")
        except Exception as e:              # a raise IS a failure here
            failures += 1
            print(f"FAIL {name}: {type(e).__name__}: {e}")
        else:
            print(f"ok   {name}")
    print(f"\n{'FAILED' if failures else 'PASSED'} ({failures} failure(s))")
    sys.exit(1 if failures else 0)
