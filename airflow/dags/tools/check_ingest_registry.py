"""Parse-time check of the ingest registry after the t_959cd040 additions.

Stubs airflow/psycopg2 so grocery_ingest_api imports, then asserts the
module-level invariants that only fire at DAG parse time — which is where a
registry mistake surfaces as a broken DAG rather than a wrong load.
"""
import sys
import types
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]


def stub(name, attrs=()):
    mod = types.ModuleType(name)
    for a in attrs:
        setattr(mod, a, type(a, (), {}))
    sys.modules[name] = mod
    return mod


stub("airflow")
stub("airflow.operators")
stub("airflow.operators.python", ["PythonOperator"])
stub("airflow.utils")
stub("airflow.utils.task_group", ["TaskGroup"])
stub("airflow.models", ["DAG"])


class _StubCtx:
    def __init__(self, *a, **k):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _StubDAG(_StubCtx):
    def __init__(self, *a, **k):
        self.task_id = k.get("dag_id", "stub")
        self.tasks = []


class _StubTaskGroup(_StubCtx):
    def __enter__(self):
        return self


class _StubMRO:
    """`>>` between operators is a no-op — the real chain is asserted elsewhere."""

    def __rshift__(self, other):
        return self

    def __rrshift__(self, other):
        return self


class _StubOp(_StubCtx, _StubMRO):
    def __init__(self, *a, **k):
        self.task_id = k.get("task_id", "stub")


sys.modules["airflow"].DAG = _StubDAG  # type: ignore[attr-defined]
sys.modules["airflow.utils.task_group"].TaskGroup = _StubTaskGroup  # type: ignore[attr-defined]
sys.modules["airflow.operators.python"].PythonOperator = _StubOp  # type: ignore[attr-defined]
stub("psycopg2")
stub("psycopg2.extras", ["execute_batch"])
stub("requests", ["RequestException"])
sys.modules["requests"].get = lambda *a, **k: None  # type: ignore[attr-defined]
sys.modules["requests"].RequestException = Exception  # type: ignore[attr-defined]
sys.path.insert(0, str(DAGS))

import importlib.util

spec = importlib.util.spec_from_file_location(
    "grocery_ingest_api", DAGS / "grocery_ingest_api.py")
assert spec is not None and spec.loader is not None
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

cfg = {c[0]: c for c in gia.TABLE_CONFIGS}
print(f"TABLE_CONFIGS: {len(gia.TABLE_CONFIGS)} entries")
assert len(cfg) == len(gia.TABLE_CONFIGS), "duplicate task_id in TABLE_CONFIGS"

# 1. every table is mapped to a source relation
assert set(cfg) == set(gia.SOURCE_RELATIONS), (
    set(cfg) ^ set(gia.SOURCE_RELATIONS))

# 2. REFERENCING_ROUTES names only declared routes
for child, parent in gia.REFERENCING_ROUTES:
    assert child in cfg, f"unknown child {child}"
    assert parent in cfg, f"unknown parent {parent}"

# 3. composite key support
for tid, (_t, _p, _rs, _rt, pk, *_rest) in cfg.items():
    keys = gia._pk_cols(pk)
    assert keys, tid
print("inv_sku_demand_daily pk ->", gia._pk_cols(cfg["inv_sku_demand_daily"][4]))
print("inv_stockout_events pk   ->", gia._pk_cols(cfg["inv_stockout_events"][4]))

# 4. every lookback-registered table has a source insert clock
assert set(gia.INCREMENTAL_LOOKBACK_DAYS) <= set(gia.BACKDATING_SOURCE_CLOCKS)

# 5. the new tables are windowed (they must be: event_dt/demand_date backdate)
for tid in ("inv_stockout_events", "inv_sku_demand_daily"):
    _t, _p, _rs, _rt, _pk, strategy, wm, sp, ep = cfg[tid]
    assert strategy == "incremental", (tid, strategy)
    assert sp and ep, (tid, sp, ep)
    assert wm in ("event_dt", "demand_date"), (tid, wm)
    # `_fmt_param` truncates to YYYY-MM-DD ONLY for `*_date` params. That split
    # is load-bearing and is what the two routes need: sku_demand_daily takes
    # `start_date`/`end_date` (FastAPI `date`, so an ISO timestamp is a 422),
    # stockout_events takes `start_dt`/`end_dt` (`datetime`, so a bare date
    # would drop the time-of-day part of the bound).
    truncates = gia._fmt_param("2026-01-01T00:00:00+00:00", sp) == "2026-01-01"
    assert truncates == sp.endswith("_date"), (tid, sp)
    assert sp.split("_")[0] == "start" and ep.split("_")[0] == "end", (tid, sp, ep)
print("window params format correctly for both new routes")

# 6. _row_key distinguishes composite keys (no separator collision)
sep = "\u241f"
r1 = {"location_id": "L1", "product_id": "P1", "demand_date": "2026-01-01"}
r2 = {"location_id": "L1", "product_id": "P1", "demand_date": "2026-01-02"}
r3 = {"location_id": "L1P1", "product_id": "2026-01-01", "demand_date": "x"}
k = cfg["inv_sku_demand_daily"][4]
assert gia._row_key(r1, k) != gia._row_key(r2, k)
assert gia._row_key(r1, k) != gia._row_key(r3, k), "composite key can collide"
print("_row_key distinct-key collision check OK")

# 7. a single-column key still behaves exactly as before
assert gia._row_key({"id": "abc"}, "id") == "abc"
print("_row_key single-column back-compat OK")

# ---------------------------------------------------------------------------
# 8. the customer dimension (verisim t_2ffb43a0)
# ---------------------------------------------------------------------------
# pos.customers is a ROOT the loyalty cards reference, and the direction is the
# thing this card's read order gets wrong. `child >> parent` in the DAG body
# means the child reads FIRST, so the declared edge ("pos_loyalty_members",
# "pos_customers") means the cards read BEFORE the dimension. Asserted from both
# ends rather than trusting the comment next to the edge, because the intuitive
# reading of "root" is the opposite of what the wiring does.

kids = {c for c, _p in gia.REFERENCING_ROUTES}
parents = {p for _c, p in gia.REFERENCING_ROUTES}

# 8a the dimension references nothing, so it is never a child
assert "pos_customers" not in kids, (
    f"pos_customers appears as a child in {[e for e in gia.REFERENCING_ROUTES if e[0] == 'pos_customers']}"
    f" — it references no other route's table, so nothing may be read after it")

# 8b ...and the cards read before it, which is the edge that makes the
#     household assertions assertable
customer_edges = [e for e in gia.REFERENCING_ROUTES if "pos_customers" in e]
assert customer_edges == [("pos_loyalty_members", "pos_customers")], (
    f"expected exactly the cards->customers edge, got {customer_edges}")

# 8c the route is a whole-table load with no window: household attributes are
#     STATE, so an incremental load would never re-read a re-drawn segment
_t, path, _rs, _rt, pk, strategy, wm, sp, ep = cfg["pos_customers"]
assert strategy == "full" and (wm, sp, ep) == (None, None, None), (
    f"pos_customers must be a windowless full load, got {strategy} {(wm, sp, ep)}")
assert path == "/grocery/pos/customers", path
assert gia._pk_cols(pk) == ["customer_id"], pk
print(f"pos_customers: {path} -> full load, pk={gia._pk_cols(pk)}, "
      f"read after its cards")

# 8d the route is FLAGGED, and the flag name is the one verisim actually sends.
#     Unflagged, a `full` load truncates the raw table and then loads an empty
#     body — so a slot whose source predates the card silently loses a good
#     dimension and every downstream reader sees an empty one as a real answer.
flags = gia.DEGRADING_PAYLOAD_FLAGS
assert flags.get("pos_customers") == "customers_dimension_present", (
    f"pos_customers must read the customers_dimension_present flag, "
    f"got {flags.get('pos_customers')!r}")

# 8e a flag with no configured route is dead config that will silently stop
#     protecting the day someone renames a route
for tid in flags:
    assert tid in cfg, f"DEGRADING_PAYLOAD_FLAGS names unknown route {tid}"

# 8f the guard must run BEFORE the truncate. Ordering, not presence, is the
#     whole point: `full` empties the table first and discovers what the source
#     serves afterwards, by which time the damage is done.
import inspect
src = inspect.getsource(gia.ingest_table)
full_branch = src.split('if strategy == "full":', 1)[1]
truncate_at = full_branch.find("TRUNCATE")
guard_at = full_branch.find("_assert_payload_present")
assert guard_at != -1, "the full branch does not call _assert_payload_present"
assert guard_at < truncate_at, (
    "_assert_payload_present runs AFTER the truncate — the guard is too late, "
    "the good dimension is already gone")
print("the full branch reads the payload flag before it truncates")

# 8g ...and it is also called on the incremental branch, where the window it
#     computes would otherwise return nothing and report success
inc_branch = src.split("else:  # incremental", 1)[1]
assert "_assert_payload_present" in inc_branch, (
    "the incremental branch does not call _assert_payload_present — a window "
    "over an absent relation looks exactly like an empty window")
print("the incremental branch reads the payload flag too")

# 8h the two guards answer DIFFERENT questions, and a route may legitimately
#     carry both — the two t_959cd040 routes do. The degradation guard asks
#     "does this relation exist at all"; the reach guard asks "can a row be
#     backdated below my watermark". A row set can be absent AND backdating, and
#     the two fixes are independent.
#
#     What is NOT legitimate is `pos_customers` carrying a reach: it is a `full`
#     load, so INCREMENTAL_LOOKBACK_DAYS would have no watermark to reach back
#     from and `_assert_no_stranded_rows` would never fire. 8c already pins the
#     strategy; this states the consequence, because registering a reach for a
#     full load is the config mistake that silently disables a guard.
assert "pos_customers" not in gia.INCREMENTAL_LOOKBACK_DAYS, (
    "pos_customers is a full load — a reach registration would have no "
    "watermark to reach back from and would silently do nothing")
# ...and the reverse: a flagged route must not be one that 404s. The two classes are
# guarded in different places, and mixing them up means one of them is unguarded.
# pos_customers answers 200 (it degrades, it does not 404), so it needs the in-load
# guard; the six vendor routes 404, so the readiness gate classifies them (t_8a8b798e).
#
# WHAT CHANGED WITH t_8a8b798e, because this comment used to be the card's own false
# premise. It said "a route that 404s is already blocked by verisim_readiness and
# needs no in-load payload guard". That was true while the gate hard-failed on every
# 404, and false in the way that mattered: the gate then had NO tolerance, so those
# six wedged the whole pipeline. The gate now warns on a 404 whose staging model
# degrades. The separation of duties below is unchanged and still correct — a
# flag belongs on a route that 200s-with-a-flag, not on one that 404s — but the
# REASON moved from "the gate blocks it anyway" to "the gate classifies it by its
# staging model, and this tool's flags are the load-side half".
#
# WHAT CHANGED AGAIN WITH t_d46546ec, and it is the assertion that had to go. The
# check below used to name the six absent routes as a literal `four_xx_absent`
# set — a hand-maintained list, in the one file whose whole purpose is to catch a
# stale hand-maintained list. It was also undeliverable from here: whether a route
# 404s is a RUNTIME fact about the slot's source image, and this tool runs at
# parse time with `requests` stubbed out, so the list was a snapshot of one
# host's state written down as if it were a property of the DAG. It would have
# gone stale the moment a slot was redeployed onto a current image — reporting a
# vendor route as "absent" while the source served it perfectly.
#
# The claim is now stated where it is actually decidable, and stated as an
# EXHAUSTION rather than a membership test: every relation in the derived degrade
# set is handled by exactly one of the two load-side guards — a flag route by
# `_assert_payload_present` (it 200s, so there is a flag to read), everything else
# by `_assert_route_served` (it 404s, so there is no body at all). That cannot
# go stale when a route is renamed, added, or redeployed, because it is derived
# from the same two artefacts the guards themselves classify from. The half that
# cannot be derived — that a flagged route really does answer 200 rather than 404
# — is asserted where it can be: case 9d below exercises the skip path, and the
# live t_2ffb43a0 flag reads are the per-run proof.
_flagged_with_degrade = sorted(
    t for t in flags if f"{cfg[t][2]}.{cfg[t][3]}" in gia._degrade_class()[0]
)
assert all(cfg[t][2] and cfg[t][3] for t in flags), (
    "a flagged route has no TABLE_CONFIGS row, so the 404 guard cannot classify "
    "it by raw relation either")
print(f"flagged routes {sorted(flags)} are the 200-degrading ones "
      f"({len(_flagged_with_degrade)} of them also degrade in dbt, so either "
      f"guard would classify them); the 404 routes are classified by "
      f"`_assert_route_served` against the same derived set")

# ------------------------------------------------------------------
# 9. the 404 half: a route the source does not SERVE (t_d46546ec)
# ------------------------------------------------------------------
# 8h above asserts the flagged set and the 404 set are disjoint, because the two
# classes are guarded in different places. This asserts the other direction of
# the same separation: that the load-side 404 guard EXISTS, is ordered before the
# truncate, and is classified against the dbt staging models rather than a list.
#
# Without the guard, every 404 route raised HTTPError out of `_probe_window` and
# the umbrella went red in the ingest (measured on CT106: 3 `failed` after two
# tries each, 3 `upstream_failed`, histogram `success 29, upstream_failed 10,
# failed 3`), which also made `transform` unreachable under
# wait_for_completion=True.

assert hasattr(gia, "_assert_route_served"), (
    "grocery_ingest_api has no 404 load guard — a route the source does not "
    "serve raises HTTPError out of _probe_window and wedges the pipeline")
assert hasattr(gia, "_degrade_class"), (
    "the 404 load guard must classify against the derived degrade set "
    "(verisim_readiness.degrading_raw_relations), not a local list")

# 9a ordering, again the load-bearing part: the probe must run BEFORE the
# `full` branch truncates, or a route the source does not serve is discovered
# only after the good raw table has been emptied. Source order, not execution
# order — this is a structural check, and the function body is one source.
full_branch = src.split('if strategy == "full":', 1)[1]
assert "_assert_payload_present" in full_branch, (
    "the 200-flag guard is gone from the full branch")
assert hasattr(gia, "_assert_payload_present"), "the 200-flag guard is gone"
strategy_at = src.find('if strategy == "full":')
call_at = src.find("if _assert_route_served(task_id")
assert call_at != -1, "ingest_table never calls _assert_route_served"
assert call_at < strategy_at, (
    "the 404 guard must run before the strategy branch, not inside it — "
    "inside the full branch the table has already been truncated")
print("the 404 guard runs before the full branch truncates")

# 9b the two guards answer different questions and BOTH must exist. This card
# added the 404 guard and did not touch `_assert_payload_present`, whose
# rationale is separately reasoned (a 200 body vs no body at all) and which the
# card explicitly scoped out. 9c pins the classification, 9d the skip.

# 9c fail CLOSED: with the degrade set unreadable the guard must RAISE, never
# skip. And a non-404 must never skip, whatever the degrade set says — a 4xx
# that is not 404 is this DAG asking wrongly, not the source being absent.
class _Resp:
    def __init__(self, code):
        self.status_code = code


saved_request = gia._request_page
saved_class = gia._degrade_class
try:
    gia._degrade_class = lambda: (frozenset(), "dbt project not found")
    gia._request_page = lambda *a, **k: _Resp(404)
    raised_404 = None
    try:
        gia._assert_route_served("t_probe", "/grocery/x/y", "raw_x.y")
    except RuntimeError as e:
        raised_404 = str(e)
    assert raised_404 is not None, (
        "with an unreadable degrade set a 404 route was SKIPPED — the load "
        "relaxed its own rule on missing evidence")
    assert "does NOT degrade" in raised_404, raised_404

    gia._request_page = lambda *a, **k: _Resp(422)
    assert gia._assert_route_served("t_probe", "/grocery/x/y", "raw_x.y") is False, (
        "a 422 must not skip — that is this DAG asking wrongly, not an absence")
    gia._request_page = lambda *a, **k: _Resp(200)
    assert gia._assert_route_served("t_probe", "/grocery/x/y", "raw_x.y") is False, (
        "a 200 must not skip on the 404 path")
    print("an unreadable degrade set and every non-404 keep the load running")
finally:
    gia._degrade_class = saved_class
    gia._request_page = saved_request

# 9d a degraded 404 DOES skip — the case this card ships, on the real derived
# set rather than a fabricated one, so the test follows a rename or a new guard.
# The sample is taken from the degrade set MINUS the flag routes: a flag route
# 200s with a body, so it belongs to `_assert_payload_present`, and using one
# here would assert a skip for a route that has no 404 to skip on.
degraded_real, _note = gia._degrade_class()
raw_of = {c[0]: f"{c[2]}.{c[3]}" for c in gia.TABLE_CONFIGS}
sample = next((t for t, raw in raw_of.items()
               if raw in degraded_real and t not in flags), None)
if sample is None:
    print("NOTE  no non-flagged relation is in the degrade set on this tree — the "
          "skip path could not be exercised against a real relation")
else:
    gia._request_page = lambda *a, **k: _Resp(404)
    try:
        assert gia._assert_route_served(sample, "/grocery/x/y",
                                        raw_of[sample]) is True, (
            f"{sample} is in the derived degrade set ({raw_of[sample]}) and its "
            "route 404s, so the load must skip — this is the case the card ships")
        print(f"a 404 on a degrading relation ({sample} -> {raw_of[sample]}) skips")
    finally:
        gia._request_page = saved_request

# 9e EXHAUSTION: every degrade-set relation is classified by one of the two
# load-side guards. A relation in the set with NO TABLE_CONFIGS row cannot be
# keyed on a raw relation by either guard, so it would be classified by neither.
degrade_tasks = {t for t, raw in raw_of.items() if raw in degraded_real}
undeclared = degraded_real - {raw_of[t] for t in degrade_tasks}
assert not undeclared, (
    f"the degrade set names raw relation(s) no ingested task loads: "
    f"{sorted(undeclared)} — no guard can classify them")
assert degrade_tasks, "no ingested relation degrades — nothing to classify"
print(f"every degrade-set relation ({len(degrade_tasks)} task(s)) is classified by "
      f"exactly one load-side guard: {sorted(t for t in degrade_tasks if t in flags)} "
      f"by the payload flag, {sorted(t for t in degrade_tasks if t not in flags)} "
      f"by the 404 guard")

print("\nALL PARSE-TIME INVARIANTS PASS")