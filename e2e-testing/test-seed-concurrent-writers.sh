#!/usr/bin/env bash
# Offline tests for the SEED MUTEX and the RECONCILE (kanban t_59b72ef4).
#
# The defect: two seed runs that overlap both see a chart as absent — the check
# and the create are two HTTP calls with no transaction between them — and both
# create it. Nothing removes the loser afterwards: the Grocery Operations seed
# only ADDS links, so the instance keeps both rows and the dashboard renders one
# tile per LINK (20 tiles for 10 placed charts on test/107, 2026-11-22).
#
# Two things are asserted here against the REAL modules, not against prose:
#
#   1. `_superset_seed_lock.seed_lock()` — two real seed processes, one fake
#      Superset API (with a widened check-then-act window), one chart at the end.
#      The red control runs the same two processes with a no-op lock and MUST
#      end with two rows, otherwise this test proves nothing about the lock.
#
#   2. `_superset_reconcile.reconcile()` — an instance polluted with a second
#      writer's rows converges: the unplaced duplicate is unlinked and deleted,
#      and a duplicate a dashboard PLACES is kept (a rendered tile is not the
#      cleanup's to delete). The red control deletes without the placement check
#      and must be caught.
#
#   bash e2e-testing/test-seed-concurrent-writers.sh
set -uo pipefail
H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$H/.." && pwd)"
SUPERSET_DIR="$ROOT/superset"
SEED="$SUPERSET_DIR/create_missing_dashboards.py"
RECONCILE="$SUPERSET_DIR/_superset_reconcile.py"
LOCKLIB="$SUPERSET_DIR/_superset_seed_lock.py"
WORK="$H/logs/seed-concurrent-writers"
rm -rf "$WORK"; mkdir -p "$WORK"

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS + 1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL + 1)); }
rc_is() { if [ "$2" = "$3" ]; then ok "$1: exit $2"; else bad "$1: exit $2 (want $3)"; fi; }
contains() { if grep -qF -- "$3" <<< "$2"; then ok "$1: $3"; else bad "$1: missing '$3'"; fi; }
absent() { if grep -qF -- "$3" <<< "$2"; then bad "$1: should not say '$3'"; else ok "$1: no '$3'"; fi; }

for f in "$SEED" "$RECONCILE" "$LOCKLIB"; do
    [ -f "$f" ] || { echo "missing $f"; exit 1; }
done
command -v python3 >/dev/null || { echo "python3 missing"; exit 1; }

# ── the fake API ──────────────────────────────────────────────────────────────
# The smallest Superset surface the seed and the reconcile touch, over real HTTP
# (so two processes really do race), with state in a file the wrapper can read.
cat > "$WORK/fake_api.py" <<'PY'
"""Fake Superset chart/dashboard API. argv: state.json port.txt create_delay_s"""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

STATE_PATH, PORT_PATH, CREATE_DELAY = sys.argv[1], sys.argv[2], float(sys.argv[3])
LOCK = threading.Lock()


def load():
    try:
        with open(STATE_PATH) as fh:
            return json.load(fh)
    except (FileNotFoundError, ValueError):
        return {"charts": [], "dashboards": [], "next_id": 900, "writes": []}


def save(state):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(state, fh)
    os.replace(tmp, STATE_PATH)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):          # keep the test output readable
        pass

    def _send(self, code, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            return json.loads(raw or b"{}")
        except ValueError:
            return {}

    def _q(self):
        raw = parse_qs(urlparse(self.path).query).get("q")
        if not raw:
            return {}
        try:
            return json.loads(raw[0])
        except ValueError:
            return {}

    def _page(self, rows, q):
        size = min(int(q.get("page_size") or 100), 100)
        page = int(q.get("page") or 0)
        return rows[page * size:(page + 1) * size]

    def do_GET(self):
        path = urlparse(self.path).path
        q = self._q()
        with LOCK:
            state = load()
            if path == "/__state":
                return self._send(200, state)
            if path == "/api/v1/chart/":
                rows = state["charts"]
                for f in q.get("filters") or []:
                    if f.get("col") == "slice_name" and f.get("opr") == "eq":
                        rows = [c for c in rows if c.get("slice_name") == f.get("value")]
                return self._send(200, {"result": self._page(rows, q)})
            if path == "/api/v1/dashboard/":
                return self._send(200, {"result": self._page(state["dashboards"], q)})
        return self._send(404, {"message": "not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/__state":                  # the test's state loader
            with LOCK:
                state = self._body()
                state.setdefault("writes", [])
                save(state)
            return self._send(200, {"ok": True})
        if path == "/api/v1/chart/":
            body = self._body()
            # The check-then-act window every seed has: the row does not exist
            # yet when the POST arrives, and it exists only when this returns.
            time.sleep(CREATE_DELAY)
            with LOCK:
                state = load()
                cid = state["next_id"]
                state["next_id"] = cid + 1
                state["charts"].append({
                    "id": cid,
                    "slice_name": body.get("slice_name"),
                    "datasource_id": body.get("datasource_id"),
                    "params": body.get("params"),
                    "dashboards": [],
                })
                state["writes"].append(["POST", cid, body.get("slice_name")])
                save(state)
            return self._send(201, {"id": cid,
                                    "result": {"slice_name": body.get("slice_name")}})
        return self._send(404, {"message": "not found"})

    def do_PUT(self):
        path = urlparse(self.path).path
        body = self._body()
        parts = path.strip("/").split("/")
        with LOCK:
            state = load()
            if len(parts) == 4 and parts[2] == "chart":
                cid = int(parts[3])
                for chart in state["charts"]:
                    if chart["id"] == cid:
                        if "dashboards" in body:
                            chart["dashboards"] = [
                                d if isinstance(d, dict) else {"id": d}
                                for d in body["dashboards"]]
                        state["writes"].append(["PUT", cid])
                        save(state)
                        return self._send(200, {"result": {}})
                return self._send(404, {"message": "no such chart"})
            if len(parts) == 4 and parts[2] == "dashboard":
                did = int(parts[3])
                for dash in state["dashboards"]:
                    if dash["id"] == did:
                        for key in ("position_json", "dashboard_title", "slug"):
                            if key in body:
                                dash[key] = body[key]
                        state["writes"].append(["PUT-dashboard", did])
                        save(state)
                        return self._send(200, {"result": {}})
                return self._send(404, {"message": "no such dashboard"})
        return self._send(404, {"message": "not found"})

    def do_DELETE(self):
        path = urlparse(self.path).path
        parts = path.strip("/").split("/")
        with LOCK:
            state = load()
            if len(parts) == 4 and parts[2] == "chart":
                cid = int(parts[3])
                keep = [c for c in state["charts"] if c["id"] != cid]
                if len(keep) == len(state["charts"]):
                    return self._send(404, {"message": "no such chart"})
                state["charts"] = keep
                state["writes"].append(["DELETE", cid])
                save(state)
                return self._send(200, {"ok": True})
        return self._send(404, {"message": "not found"})


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(PORT_PATH, "w") as fh:
    fh.write(str(server.server_address[1]))
server.serve_forever()
PY

# ── a seed process: take (or not) the lock, then run the real create_chart ────
cat > "$WORK/seedrun.py" <<'PY'
"""argv: base_url lock_path barrier_epoch seed.py  — one real seed pass."""
import importlib.util
import os
import sys
import time
import types

BASE, LOCK_PATH, BARRIER, SRC = sys.argv[1], sys.argv[2], float(sys.argv[3]), sys.argv[4]
sys.path.insert(0, os.path.dirname(os.path.abspath(SRC)))
# SEEDLIB, when set, is searched FIRST — that is how the red control swaps in a
# no-op lock without touching the real module.
EXTRA = os.environ.get("SEEDLIB")
if EXTRA:
    sys.path.insert(0, os.path.abspath(EXTRA))

# query_context talks to Superset's own chart API; another module's contract.
qc = types.ModuleType("_superset_query_context")
qc.build_query_context = lambda ds_id, params, token=None, base_url=None: "{}"
sys.modules["_superset_query_context"] = qc

from _superset_seed_lock import seed_lock           # noqa: E402

spec = importlib.util.spec_from_file_location("seed_under_test", SRC)
seed = importlib.util.module_from_spec(spec)
spec.loader.exec_module(seed)

NAME = "Stock Aging Breakdown"
with seed_lock(path=LOCK_PATH, timeout=60):
    # Both processes reach this line as close together as the lock allows.
    time.sleep(max(0.0, BARRIER - time.time()))
    result = seed.create_chart(
        "tok", BASE, 7, NAME, "dist_bar",
        {"metrics": [seed.make_metric("lost_sales_value")], "groupby": ["category"]})
print("RESULT", result)
PY

# ── the reconcile driver: polluted instances, one case per contract clause ────
cat > "$WORK/driver_reconcile.py" <<'PY'
"""argv: base_url superset_dir — exercise the real reconcile() against the fake API."""
import json
import os
import sys
import urllib.request

BASE, SRC_DIR = sys.argv[1], sys.argv[2]
sys.path.insert(0, os.path.abspath(SRC_DIR))
EXTRA = os.environ.get("SEEDLIB")
if EXTRA:
    sys.path.insert(0, os.path.abspath(EXTRA))

import requests                                                  # noqa: E402
from _superset_reconcile import reconcile                         # noqa: E402

FAILURES = []


def check(label, cond, detail=""):
    if cond:
        print("  PASS  %s" % label)
    else:
        FAILURES.append(label)
        print("  FAIL  %s%s" % (label, (": " + detail) if detail else ""))


def load(payload):
    req = urllib.request.Request(BASE + "/__state", data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
    urllib.request.urlopen(req).read()
    return state()


def state():
    return json.loads(urllib.request.urlopen(BASE + "/__state").read())


def layout(*chart_ids):
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID"},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID"}}
    for cid in chart_ids:
        pos["CHART-%d" % cid] = {"type": "CHART", "id": "CHART-%d" % cid,
                                 "meta": {"chartId": cid}}
    return json.dumps(pos)


def chart(cid, name, ds, dashboards=(), params=None):
    return {"id": cid, "slice_name": name, "datasource_id": ds,
            "params": params or json.dumps({"datasource": "%d__table" % ds}),
            "dashboards": [{"id": d} for d in dashboards]}


def writes(st):
    return [w for w in st.get("writes", []) if w[0] in ("PUT", "DELETE")]


def ids(st):
    return sorted(c["id"] for c in st["charts"])


NAME = "Stock Aging Breakdown"

print("== a duplicate no dashboard places is unlinked and deleted ==")
st = load({
    "next_id": 900,
    "dashboards": [{"id": 1, "dashboard_title": "Grocery Operations",
                    "position_json": layout(9, 10)}],
    # 9/10 are the seed's rows and the layout places them; 153 is the second
    # writer's copy, linked to the same dashboard but placed nowhere — which is
    # exactly the state that rendered 20 tiles from 10 definitions.
    "charts": [chart(9, NAME, 7, [1]), chart(10, "Stock Alerts", 7, [1]),
               chart(153, NAME, 7, [1])],
})
summary = reconcile("tok", BASE)
st = state()
check("the unplaced duplicate is unlinked", 153 in [u["id"] for u in summary["unlinked"]],
      repr(summary["unlinked"]))
check("the unplaced duplicate is deleted", 153 in [d["id"] for d in summary["deleted"]],
      repr(summary["deleted"]))
check("it is gone from `slices`", ids(st) == [9, 10], repr(ids(st)))
check("the seed's own row is kept", 9 in ids(st))
check("the link row went with it", all(153 not in [d["id"] for d in c["dashboards"]]
                                       for c in st["charts"]))

print()
print("== a duplicate a dashboard PLACES is kept, and said out loud ==")
st = load({
    "next_id": 900,
    "dashboards": [{"id": 1, "dashboard_title": "Grocery Operations",
                    "position_json": layout(9)},
                   {"id": 4, "dashboard_title": "Some Other Dashboard",
                    "position_json": layout(153)}],
    "charts": [chart(9, NAME, 7, [1]), chart(153, NAME, 7, [4])],
})
summary = reconcile("tok", BASE)
st = state()
check("a placed duplicate is reported as kept",
      153 in [k["id"] for k in summary["kept"]], repr(summary["kept"]))
check("...and is NOT deleted (it is a rendered tile)", 153 in ids(st), repr(ids(st)))
check("...and is NOT unlinked from the dashboard that places it",
      [d["id"] for d in next(c for c in st["charts"] if c["id"] == 153)["dashboards"]] == [4])

print()
print("== the import ran LAST: the layout places the HIGHER id, and it must survive ==")
# Whichever writer ran last owns position_json. When that is the import, the
# seed's older rows are linked to nothing while the import's row is what the
# dashboard renders — measured live on test/107 after reproducing the overlap.
st = load({
    "next_id": 900,
    "dashboards": [{"id": 1, "dashboard_title": "Grocery Operations",
                    "position_json": layout(163)}],
    "charts": [chart(9, NAME, 7, []),        # the seed's row: linked to nothing
               chart(163, NAME, 7, [1])],    # the import's row: placed and linked
})
summary = reconcile("tok", BASE)
st = state()
check("the PLACED (higher-id) row is the one that survives", ids(st) == [163], repr(ids(st)))
check("the unplaced older row is deleted", 9 in [d["id"] for d in summary["deleted"]],
      repr(summary["deleted"]))
check("the dashboard's layout is never rewritten",
      not [w for w in st.get("writes", []) if w[0] == "PUT-dashboard"],
      repr(st.get("writes")))

print()
print("== the same NAME on a DIFFERENT dataset is not a duplicate ==")
st = load({
    "next_id": 900,
    "dashboards": [{"id": 1, "dashboard_title": "Grocery Operations",
                    "position_json": layout(18, 44)}],
    "charts": [chart(18, "Labor Cost % of Revenue", 10, [1]),
               chart(44, "Labor Cost % of Revenue", 24, [1])],
})
summary = reconcile("tok", BASE)
st = state()
check("two datasets keep two charts", ids(st) == [18, 44], repr(ids(st)))
check("nothing is deleted", summary["deleted"] == [], repr(summary["deleted"]))
check("nothing is unlinked", summary["unlinked"] == [], repr(summary["unlinked"]))

print()
print("== a layout that places NOTHING is never blanked ==")
st = load({
    "next_id": 900,
    "dashboards": [{"id": 5, "dashboard_title": "Empty On Purpose",
                    "position_json": layout()}],
    "charts": [chart(77, "Only Chart", 7, [5])],
})
summary = reconcile("tok", BASE)
check("the link on an empty layout is left alone", summary["unlinked"] == [],
      repr(summary["unlinked"]))

print()
print("== dry_run reports and writes nothing ==")
st = load({
    "next_id": 900,
    "dashboards": [{"id": 1, "dashboard_title": "Grocery Operations",
                    "position_json": layout(9)}],
    "charts": [chart(9, NAME, 7, [1]), chart(153, NAME, 7, [1])],
})
summary = reconcile("tok", BASE, dry_run=True)
st = state()
check("dry_run still reports the duplicate",
      153 in [d["id"] for d in summary["deleted"]], repr(summary["deleted"]))
check("dry_run issues no PUT and no DELETE", writes(st) == [], repr(writes(st)))
check("dry_run leaves both rows", ids(st) == [9, 153], repr(ids(st)))

print()
if FAILURES:
    print("driver: %d case(s) FAILED" % len(FAILURES))
    sys.exit(1)
print("driver: all cases passed")
PY

# ── state assertions for the concurrency run ─────────────────────────────────
cat > "$WORK/check_charts.py" <<'PY'
"""argv: state.json slice_name — print how many rows carry that name."""
import json
import sys

with open(sys.argv[1]) as fh:
    state = json.load(fh)
print(sum(1 for c in state["charts"] if c.get("slice_name") == sys.argv[2]))
PY

# ── start the fake API on a free port ────────────────────────────────────────
STATE="$WORK/state.json"
PORTF="$WORK/port.txt"
echo '{"charts": [], "dashboards": [], "next_id": 900, "writes": []}' > "$STATE"
python3 "$WORK/fake_api.py" "$STATE" "$PORTF" 0.4 &
API_PID=$!
cleanup() { kill "$API_PID" 2>/dev/null; }
trap cleanup EXIT
for _ in $(seq 1 50); do [ -s "$PORTF" ] && break; sleep 0.1; done
[ -s "$PORTF" ] || { echo "fake API did not start"; exit 1; }
PORT="$(cat "$PORTF")"
BASE="http://127.0.0.1:$PORT"
echo "fake Superset API on $BASE"

# ── 1. the lock: two real seed processes, one chart ─────────────────────────
echo
echo "== two seeds at once, WITH the lock: the second waits, one chart exists =="
echo '{"charts": [], "dashboards": [], "next_id": 900, "writes": []}' > "$STATE"
BARRIER="$(python3 -c 'import time; print(time.time() + 1.5)')"
LOCKF="$WORK/.superset-seed.lock"
python3 "$WORK/seedrun.py" "$BASE" "$LOCKF" "$BARRIER" "$SEED" > "$WORK/a.log" 2>&1 &
A=$!
python3 "$WORK/seedrun.py" "$BASE" "$LOCKF" "$BARRIER" "$SEED" > "$WORK/b.log" 2>&1 &
B=$!
wait "$A"; RC_A=$?
wait "$B"; RC_B=$?
rc_is "locked run A" "$RC_A" 0
rc_is "locked run B" "$RC_B" 0
N="$(python3 "$WORK/check_charts.py" "$STATE" "Stock Aging Breakdown")"
check_locked() { if [ "$1" = "1" ]; then ok "exactly one chart row exists ($1)"; else bad "chart rows: $1 (want 1)"; fi; }
check_locked "$N"
WAITED="$(cat "$WORK/a.log" "$WORK/b.log" | grep -c 'another Superset seed is running' || true)"
if [ "${WAITED:-0}" -ge 1 ]; then ok "the second seed logged that it waited"; else bad "no seed logged a wait (lock not exercised)"; fi
if grep -q 'seed lock acquired after' "$WORK/a.log" "$WORK/b.log"; then ok "the waiting seed reports the lock it acquired"; else bad "no 'seed lock acquired after' line"; fi

echo
echo "== red control: the same two processes with a NO-OP lock must duplicate =="
# Without the lock both processes pass the existence check before either POST
# lands — the defect the card measured. If this control does NOT produce two
# rows, the test above is not proving anything.
mkdir -p "$WORK/no-lock"
python3 - "$LOCKLIB" "$WORK/no-lock/_superset_seed_lock.py" <<'PY'
import sys
src, dst = sys.argv[1], sys.argv[2]
body = open(src).read()
needle = "@contextlib.contextmanager\ndef seed_lock(path=None, timeout=None, label=None):"
if needle not in body:
    sys.exit("seed_lock signature moved — update this red control")
open(dst, "w").write(body.replace(
    needle,
    "def seed_lock(path=None, timeout=None, label=None):\n"
    "    # red control: no mutex at all (the pre-t_59b72ef4 behaviour)\n"
    "    import contextlib as _c\n"
    "    return _c.nullcontext()\n\n\n"
    "def _unused_seed_lock(path=None, timeout=None, label=None):"))
PY
echo '{"charts": [], "dashboards": [], "next_id": 900, "writes": []}' > "$STATE"
BARRIER="$(python3 -c 'import time; print(time.time() + 1.5)')"
SEEDLIB="$WORK/no-lock" python3 "$WORK/seedrun.py" "$BASE" "$WORK/no-lock.lock" "$BARRIER" "$SEED" > "$WORK/c.log" 2>&1 &
C=$!
SEEDLIB="$WORK/no-lock" python3 "$WORK/seedrun.py" "$BASE" "$WORK/no-lock.lock" "$BARRIER" "$SEED" > "$WORK/d.log" 2>&1 &
D=$!
wait "$C"; RC_C=$?
wait "$D"; RC_D=$?
rc_is "unlocked run C" "$RC_C" 0
rc_is "unlocked run D" "$RC_D" 0
N2="$(python3 "$WORK/check_charts.py" "$STATE" "Stock Aging Breakdown")"
if [ "$N2" = "2" ]; then ok "control: without the lock two rows exist ($N2) — the race is real"; else bad "control: $N2 row(s) without the lock (want 2) — the test would pass on a broken lock"; fi

# ── 1b. the fallback: a conf dir the container cannot write ─────────────────
# `_conf/superset` is root-owned on a slot, so the lock file is created by
# init.sh; a slot provisioned before that change has no file there and cannot
# create one. The lock must MOVE (to the uid-writable pip-extra/ next door), not
# disappear — otherwise the newest slots are the unprotected ones.
if [ "$(id -u)" = "0" ]; then
    echo
    echo "== fallback lock path: SKIPPED (root ignores the directory mode) =="
else
    echo
    echo "== a read-only conf dir: the lock falls back to pip-extra/ =="
    mkdir -p "$WORK/ro/pip-extra"
    cp "$LOCKLIB" "$WORK/ro/_superset_seed_lock.py"
    cat > "$WORK/lock_probe.py" <<'PY'
import os
import sys

sys.path.insert(0, sys.argv[1])
import _superset_seed_lock as locklib

with locklib.seed_lock(timeout=5):
    print("CHOSEN", locklib.lock_candidates()[1],
          os.path.exists(locklib.lock_candidates()[1]))
PY
    chmod 555 "$WORK/ro"
    LP="$(python3 "$WORK/lock_probe.py" "$WORK/ro" 2>&1)"
    chmod 755 "$WORK/ro"
    if grep -qF "True" <<< "$LP"; then
        ok "the lock fell back to the uid-writable pip-extra/ file"
    else
        bad "no fallback lock was created: $LP"
    fi
    if grep -qF "WARNING: could not open the seed lock" <<< "$LP"; then
        bad "the fallback should not have needed the give-up warning"
    else
        ok "no give-up warning on a slot with only pip-extra/ writable"
    fi
fi

# ── 2. the reconcile ────────────────────────────────────────────────────────
echo
echo "== driver: reconcile() against a polluted instance =="
if OUT="$(python3 "$WORK/driver_reconcile.py" "$BASE" "$SUPERSET_DIR" 2>&1)"; then RC=0; else RC=$?; fi
printf '%s\n' "$OUT" | sed 's/^/    /'
rc_is driver "$RC" 0
contains driver "$OUT" "the unplaced duplicate is deleted"
contains driver "$OUT" "the unplaced duplicate is unlinked"
contains driver "$OUT" "a placed duplicate is reported as kept"
contains driver "$OUT" "two datasets keep two charts"
contains driver "$OUT" "the link on an empty layout is left alone"
contains driver "$OUT" "dry_run issues no PUT and no DELETE"

echo
echo "== red control: a reconcile that ignores PLACEMENT must delete a live tile =="
mkdir -p "$WORK/no-placement"
python3 - "$RECONCILE" "$WORK/no-placement/_superset_reconcile.py" <<'PY'
import sys
src, dst = sys.argv[1], sys.argv[2]
body = open(src).read()
needle = '            if row["id"] in placed_anywhere:'
if needle not in body:
    sys.exit("the placement check moved — update this red control")
open(dst, "w").write(body.replace(
    needle, '            if False:  # red control: delete the duplicate, placement or not'))
PY
if RED="$(SEEDLIB="$WORK/no-placement" python3 "$WORK/driver_reconcile.py" "$BASE" "$SUPERSET_DIR" 2>&1)"; then RRC=0; else RRC=$?; fi
rc_is red-control "$RRC" 1
contains red-control "$RED" "FAIL  a placed duplicate is reported as kept"
absent red-control "$RED" "driver: all cases passed"

echo
echo "== red control: keeping the LOWEST id instead of the PLACED row must be caught =="
# The second half of the survivor rule. Without it, a reconcile run after an
# import that took the layout would keep the rows nothing renders and delete the
# one the dashboard shows — the mirrored defect.
mkdir -p "$WORK/lowest-wins"
python3 - "$RECONCILE" "$WORK/lowest-wins/_superset_reconcile.py" <<'PY'
import sys
src, dst = sys.argv[1], sys.argv[2]
body = open(src).read()
needle = '        keeper = placed_rows[0] if placed_rows else rows[0]'
if needle not in body:
    sys.exit("the keeper rule moved — update this red control")
open(dst, "w").write(body.replace(
    needle, '        keeper = rows[0]  # red control: lowest id wins, placement ignored'))
PY
if RED2="$(SEEDLIB="$WORK/lowest-wins" python3 "$WORK/driver_reconcile.py" "$BASE" "$SUPERSET_DIR" 2>&1)"; then RRC2=0; else RRC2=$?; fi
rc_is red-control-lowest "$RRC2" 1
contains red-control-lowest "$RED2" "FAIL  the PLACED (higher-id) row is the one that survives"
absent red-control-lowest "$RED2" "driver: all cases passed"

# ── 3. wiring: the real seeds take the lock and run the reconcile ───────────
echo
echo "== wiring =="
for pair in \
    "setup.py|setup.py" \
    "create_grocery_ops_dashboard.py|create_grocery_ops_dashboard.py" \
    "create_missing_dashboards.py|create_missing_dashboards.py" \
    "create_data_quality_dashboard.py|create_data_quality_dashboard.py" \
    "create_pipeline_health_dashboard.py|create_pipeline_health_dashboard.py"; do
    f="${pair%%|*}"; label="${pair##*|}"
    if grep -qF "run_locked(_main, \"$label\")" "$SUPERSET_DIR/$f"; then
        ok "$f runs its main under the seed lock"
    else
        bad "$f does not take the seed lock"
    fi
done
for f in setup.py create_grocery_ops_dashboard.py create_missing_dashboards.py \
         create_data_quality_dashboard.py create_pipeline_health_dashboard.py; do
    if grep -qF "from _superset_reconcile import reconcile" "$SUPERSET_DIR/$f"; then
        ok "$f reconciles links and duplicate charts"
    else
        bad "$f never reconciles"
    fi
done
for f in _superset_seed_lock.py _superset_reconcile.py; do
    if grep -qF "superset/$f|superset/$f" "$ROOT/init.sh"; then
        ok "$f is in init.sh's seeded set"
    else
        bad "$f is not seeded into _conf/superset/ — the container would import the old copy"
    fi
done
if grep -qF "dashboard_id is null and slice_id is null" "$SUPERSET_DIR/setup.py"; then
    ok "setup.py prunes a dashboard_slices row with neither side set"
else
    bad "setup.py does not prune the importer's dangling link row"
fi
if grep -qF "[4e]" "$SUPERSET_DIR/verify_seed.sh"; then
    ok "verify_seed.sh asserts the seeding contract"
else
    bad "verify_seed.sh does not assert the seeding contract"
fi

echo
echo "test-seed-concurrent-writers.sh: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ] || exit 1
