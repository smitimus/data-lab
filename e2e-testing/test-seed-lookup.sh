#!/usr/bin/env bash
# Offline tests for the SHARED Superset list-API lookup (superset/_superset_lookup.py)
# and for the "keep the LOWEST id" rule in superset/setup.py's existence maps.
#
# Both defects share one shape: the API answers something other than what was
# asked, and the caller reads that as "the object is not there" — so the next
# seed run creates a second copy.
#
#   1. PAGE CLAMP. FAB clamps `page_size` to 100 whatever the request says, and a
#      clamped page looks like a last page. Measured on test/107 (t_8ce57e40).
#   2. `&` IN THE FILTER. `q={"filters":[{"col":"slice_name","opr":"eq",
#      "value":"A & B"}],…}` answers 400 `Not a valid rison/json argument`, while
#      the same name with a space answers 200. Measured on test/107 2026-11-22
#      (t_3255e0c9): one chart per `superset-setup`, 15 rows for one tile.
#      The unfiltered listing serves every one of them, so a refused filter must
#      fall back to a walk, never to an empty result.
#
#   bash e2e-testing/test-seed-lookup.sh
#   LOOKUP=/path/_superset_lookup.py SETUP=/path/setup.py bash e2e-testing/test-seed-lookup.sh
set -uo pipefail
H="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$H/.." && pwd)"
SRC="${LOOKUP:-$ROOT/superset/_superset_lookup.py}"
SETUP="${SETUP:-$ROOT/superset/setup.py}"
WORK="$H/logs/seed-lookup"
rm -rf "$WORK"; mkdir -p "$WORK"

[ -f "$SRC" ] || { echo "lookup not found at $SRC"; exit 1; }
[ -f "$SETUP" ] || { echo "setup.py not found at $SETUP"; exit 1; }

PASS=0; FAIL=0
ok()  { echo "  PASS  $*"; PASS=$((PASS + 1)); }
bad() { echo "  FAIL  $*"; FAIL=$((FAIL + 1)); }
rc_is() { if [ "$2" = "$3" ]; then ok "$1: exit $2"; else bad "$1: exit $2 (want $3)"; fi; }
contains() { if printf '%s' "$2" | grep -qF -- "$3"; then ok "$1: $3"; else bad "$1: missing '$3'"; fi; }
absent() { if printf '%s' "$2" | grep -qF -- "$3"; then bad "$1: should not say '$3'"; else ok "$1: no '$3'"; fi; }

# ── driver: the shared module against a fake Superset list API ───────────────
cat > "$WORK/lookup_driver.py" <<'PY'
"""Exercise _superset_lookup against a fake FAB list API."""
import importlib.util
import json
import sys
import types

SRC = sys.argv[1]
CLAMP = 100              # FAB_API_MAX_PAGE_SIZE
MAX_PAGE_SIZE = 100      # what a build may legitimately ask for
STATE = {"charts": [], "datasets": [], "calls": []}
FAILURES = []
REFUSE_AMPERSAND = True
IGNORE_FILTER = False


def check(label, cond, detail=""):
    if cond:
        print("  PASS  %s" % label)
    else:
        FAILURES.append(label)
        print("  FAIL  %s%s" % (label, (": " + detail) if detail else ""))


class Resp:
    def __init__(self, status, payload, text=""):
        self.status_code = status
        self._payload = payload
        self.text = text

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("%d error" % self.status_code)


def _page(rows, q, cap):
    size = min(int(q.get("page_size") or cap), cap)
    page = int(q.get("page") or 0)
    return rows[page * size:(page + 1) * size]


def fake_get(url, headers=None, params=None, timeout=None):
    q = json.loads(params["q"]) if params else {}
    STATE["calls"].append((url, q))
    if REFUSE_AMPERSAND and any("&" in str(f.get("value") or "")
                                for f in q.get("filters") or []):
        body = '{"message":"Not a valid rison/json argument"}'
        return Resp(400, {"message": "Not a valid rison/json argument"}, text=body)
    rows = STATE["charts"] if url.endswith("/chart/") else STATE["datasets"]
    if url.endswith("/chart/") and not IGNORE_FILTER:
        for f in q.get("filters") or []:
            if f.get("col") == "slice_name" and f.get("opr") == "eq":
                rows = [r for r in rows if r.get("slice_name") == f.get("value")]
    return Resp(200, {"result": _page(rows, q, CLAMP)})


requests = types.ModuleType("requests")
requests.get = fake_get
requests.post = lambda *a, **k: Resp(200, {"result": {}})
requests.put = lambda *a, **k: Resp(200, {"result": {}})
sys.modules["requests"] = requests

spec = importlib.util.spec_from_file_location("lookup_under_test", SRC)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

URL = "http://superset:8088"
AMP = "Cancellation & No-Show Rate by Channel"


def reset(charts=(), datasets=()):
    STATE["charts"] = list(charts)
    STATE["datasets"] = list(datasets)
    STATE["calls"] = []


def chart(cid, name, ds=1):
    return {"id": cid, "slice_name": name, "datasource_id": ds}


print("== all_pages walks past the 100-row clamp ==")
reset([chart(i, "Chart %03d" % i) for i in range(1, 251)])
rows = list(mod.all_pages("tok", URL, "/api/v1/chart/"))
check("250 rows over a 100-row clamp are all returned", len(rows) == 250, repr(len(rows)))
check("...unique, none repeated", len({r["id"] for r in rows}) == 250)
check("...in 3 requests, not 1", len(STATE["calls"]) == 3, repr(len(STATE["calls"])))
check("...and it never asks for more than the API serves",
      all(c[1]["page_size"] <= MAX_PAGE_SIZE for c in STATE["calls"]),
      repr([c[1]["page_size"] for c in STATE["calls"]]))

print()
print("== a plain name: the server-side filter is used, and honoured ==")
reset([chart(86, "Completed Orders by Store"), chart(87, AMP)])
rows = mod.chart_rows_by_name("tok", URL, "Completed Orders by Store")
check("the row is returned", [r["id"] for r in rows] == [86], repr(rows))
check("one filtered request is enough", len(STATE["calls"]) == 1, repr(len(STATE["calls"])))

print()
print("== a '&' name: the filter is REFUSED, the listing still has the rows ==")
reset([chart(86, AMP), chart(100, AMP), chart(101, AMP), chart(9, "Other")])
rows = mod.chart_rows_by_name("tok", URL, AMP)
check("every row with that exact name is returned", sorted(r["id"] for r in rows) == [86, 100, 101],
      repr([r["id"] for r in rows]))
check("the refusal did not read as 'no such chart'", rows != [])
walks = [c for c in STATE["calls"] if not (c[1].get("filters"))]
check("the unfiltered listing was walked", walks != [], repr(STATE["calls"][:2]))

print()
print("== a server that IGNORES the filter must not hand back a foreign row ==")
IGNORE_FILTER = True
reset([chart(i, "Chart %03d" % i, ds=99) for i in range(1, 231)]
      + [chart(177, "Labor Cost % of Revenue", ds=24)])
rows = mod.chart_rows_by_name("tok", URL, "Labor Cost % of Revenue")
check("only the named row is returned, never the 230 others",
      [r["id"] for r in rows] == [177], repr([r["id"] for r in rows][:5]))
check("...found past page 0, so the filter response was paged too",
      max(int(c[1].get("page") or 0) for c in STATE["calls"]) >= 1,
      repr([c[1].get("page") for c in STATE["calls"]]))
IGNORE_FILTER = False

print()
print("== dataset_id_by_table: pages, scopes by schema+db, keeps the LOWEST id ==")
filler = [{"id": i, "schema": "mart", "table_name": "mart_filler_%03d" % i,
           "database": {"id": 3}} for i in range(1, 121)]
reset(datasets=filler + [
    {"id": 141, "schema": "mart", "table_name": "mart_online_channel_daily", "database": {"id": 3}},
    {"id": 32, "schema": "mart", "table_name": "mart_online_channel_daily", "database": {"id": 3}},
    {"id": 7, "schema": "mart", "table_name": "mart_online_channel_daily", "database": {"id": 9}},
    {"id": 5, "schema": "semantic", "table_name": "metric_x_day", "database": {"id": 3}},
])
ds_id = mod.dataset_id_by_table("tok", URL, 3, "mart_online_channel_daily")
check("the LOWEST id on this database wins (32, not 141)", ds_id == 32, repr(ds_id))
check("...the other database's row is not adopted", ds_id != 7)
check("...the walk paged past the clamp",
      max(int(c[1].get("page") or 0) for c in STATE["calls"]) >= 1,
      repr([c[1].get("page") for c in STATE["calls"]]))
check("a table that is not there resolves to None",
      mod.dataset_id_by_table("tok", URL, 3, "mart_no_such_table") is None)

print()
if FAILURES:
    print("driver: %d case(s) FAILED" % len(FAILURES))
    sys.exit(1)
print("driver: all cases passed")
PY

echo "== driver: _superset_lookup against a fake list API =="
if OUT="$(python3 "$WORK/lookup_driver.py" "$SRC" 2>&1)"; then RC=0; else RC=$?; fi
printf '%s\n' "$OUT" | sed 's/^/    /'
rc_is lookup-driver "$RC" 0
contains lookup-driver "$OUT" "250 rows over a 100-row clamp are all returned"
contains lookup-driver "$OUT" "every row with that exact name is returned"
contains lookup-driver "$OUT" "the unfiltered listing was walked"
contains lookup-driver "$OUT" "only the named row is returned, never the 230 others"
contains lookup-driver "$OUT" "the LOWEST id on this database wins (32, not 141)"

# ── driver: setup.py's existence maps against the same fake API ──────────────
cat > "$WORK/setup_driver.py" <<'PY'
"""Exercise setup.py's existence maps: changed_on DESC ordering, lowest id kept."""
import importlib.util
import json
import sys
import types

SRC = sys.argv[1]
CLAMP = 100
STATE = {"charts": [], "datasets": []}
FAILURES = []


def check(label, cond, detail=""):
    if cond:
        print("  PASS  %s" % label)
    else:
        FAILURES.append(label)
        print("  FAIL  %s%s" % (label, (": " + detail) if detail else ""))


class Resp:
    def __init__(self, payload, status=200):
        self.status_code = status
        self._payload = payload

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("%d error" % self.status_code)


def fake_get(url, headers=None, params=None, timeout=None):
    q = json.loads(params["q"]) if params else {}
    size = min(int(q.get("page_size") or CLAMP), CLAMP)
    page = int(q.get("page") or 0)
    rows = STATE["charts"] if url.endswith("/chart/") else STATE["datasets"]
    return Resp({"result": rows[page * size:(page + 1) * size]})


requests = types.ModuleType("requests")
requests.get = fake_get
requests.post = lambda *a, **k: Resp({"result": {}})
requests.put = lambda *a, **k: Resp({"result": {}})
sys.modules["requests"] = requests

spec = importlib.util.spec_from_file_location("setup_under_test", SRC)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

print("== the API answers changed_on DESC, not ascending id ==")
# The measured order on test/107 (2026-11-22): chart page 0 ran 121, 120, 119 …
# 15 and page 1 continued 14, 13, 12 … 101, 100, 86.
newest_first = [{"id": i, "slice_name": "Chart %03d" % i, "datasource_id": 1,
                 "viz_type": "bar"} for i in range(121, 15, -1)]
newest_first += [{"id": 86, "slice_name": "Semantic Revenue", "datasource_id": 1,
                  "viz_type": "big_number_total"},
                 {"id": 14, "slice_name": "Chart 014", "datasource_id": 1, "viz_type": "bar"}]
# …and the same name appears twice: the row a later run must extend is 86.
newest_first.insert(0, {"id": 139, "slice_name": "Semantic Revenue", "datasource_id": 1,
                        "viz_type": "table"})
STATE["charts"] = newest_first
by_name = mod.existing_charts_by_name("tok")
row = by_name["Semantic Revenue"]
check("the LOWEST id is kept for a duplicated name", row["id"] == 86, repr(row["id"]))
check("...and the whole row is that oldest one (viz_type from id 86)",
      row["viz_type"] == "big_number_total", repr(row["viz_type"]))
check("...every distinct name is present", len(by_name) == len({c["slice_name"] for c in newest_first}))

print()
print("== the same rule for datasets, keyed (schema, table, database) ==")
STATE["datasets"] = [
    {"id": 50, "schema": "mart", "table_name": "mart_online_channel_daily", "database": {"id": 3}},
    {"id": 32, "schema": "mart", "table_name": "mart_online_channel_daily", "database": {"id": 3}},
    {"id": 47, "schema": "mart", "table_name": "mart_store_weekly_summary", "database": {"id": 3}},
]
by_key = mod.existing_datasets_by_key("tok")
check("the LOWEST dataset id is kept for a duplicated key",
      by_key[("mart", "mart_online_channel_daily", 3)] == 32,
      repr(by_key[("mart", "mart_online_channel_daily", 3)]))

print()
if FAILURES:
    print("driver: %d case(s) FAILED" % len(FAILURES))
    sys.exit(1)
print("driver: all cases passed")
PY

echo
echo "== driver: setup.py's existence maps keep the LOWEST id =="
OUT2="$(PYTHONPATH="$ROOT/superset" python3 "$WORK/setup_driver.py" "$SETUP" 2>&1)"; RC2=$?
printf '%s\n' "$OUT2" | sed 's/^/    /'
rc_is setup-driver "$RC2" 0
contains setup-driver "$OUT2" "the LOWEST id is kept for a duplicated name"
contains setup-driver "$OUT2" "the whole row is that oldest one"
contains setup-driver "$OUT2" "the LOWEST dataset id is kept for a duplicated key"

# ── red controls ─────────────────────────────────────────────────────────────
echo
echo "== red control: no fallback walk -> the '&' lookup returns nothing =="
mkdir -p "$WORK/no-fallback"
cp "$SRC" "$WORK/no-fallback/_superset_lookup.py"
python3 - "$WORK/no-fallback/_superset_lookup.py" <<'PY'
import sys
path = sys.argv[1]
body = open(path).read()
needle = ('        if rows is None:\n'
          '            rows = list(all_pages(token, base_url, "/api/v1/chart/",\n'
          '                                  page_size=page_size))\n')
if needle not in body:
    sys.exit("the fallback moved — update this red control")
open(path, "w").write(body.replace(
    needle,
    '        if rows is None:\n'
    '            return []  # red control: a refused filter reads as "absent"\n'))
PY
if NFB="$(PYTHONPATH="$WORK/no-fallback" python3 "$WORK/lookup_driver.py" "$WORK/no-fallback/_superset_lookup.py" 2>&1)"; then NFBRC=0; else NFBRC=$?; fi
rc_is no-fallback-control "$NFBRC" 1
contains no-fallback-control "$NFB" "FAIL  every row with that exact name is returned"
absent no-fallback-control "$NFB" "driver: all cases passed"

echo
echo "== red control: no client-side re-match -> a foreign row is adopted =="
mkdir -p "$WORK/no-rematch"
cp "$SRC" "$WORK/no-rematch/_superset_lookup.py"
python3 - "$WORK/no-rematch/_superset_lookup.py" <<'PY'
import sys
path = sys.argv[1]
body = open(path).read()
needle = '    return [c for c in rows if c.get("slice_name") == slice_name]\n'
if needle not in body:
    sys.exit("the client-side match moved — update this red control")
open(path, "w").write(body.replace(
    needle, '    return list(rows)  # red control: trust whatever the server sent\n'))
PY
if NRM="$(python3 "$WORK/lookup_driver.py" "$WORK/no-rematch/_superset_lookup.py" 2>&1)"; then NRMRC=0; else NRMRC=$?; fi
rc_is no-rematch-control "$NRMRC" 1
contains no-rematch-control "$NRM" "FAIL  only the named row is returned, never the 230 others"
absent no-rematch-control "$NRM" "driver: all cases passed"

echo
echo "== red control: setdefault in setup.py's maps -> the newest row is kept =="
python3 - "$SETUP" "$WORK/setup-newest.py" <<'PY'
import sys
src, dst = sys.argv[1], sys.argv[2]
body = open(src).read()
needles = [
    ('        cur = found.get(chart["slice_name"])\n'
     '        if cur is None or chart["id"] < cur["id"]:\n'
     '            found[chart["slice_name"]] = chart\n'),
    ('        key = (d["schema"], d["table_name"], d["database"]["id"])\n'
     '        if key not in found or d["id"] < found[key]:\n'
     '            found[key] = d["id"]\n'),
]
repl = [
    '        found.setdefault(chart["slice_name"], chart)  # red control\n',
    '        found.setdefault((d["schema"], d["table_name"], d["database"]["id"]), d["id"])  # red control\n',
]
for n in needles:
    if n not in body:
        sys.exit("the lowest-id rule moved — update this red control")
for n, r in zip(needles, repl):
    body = body.replace(n, r)
open(dst, "w").write(body)
PY
if SETUPRED="$(PYTHONPATH="$ROOT/superset" python3 "$WORK/setup_driver.py" "$WORK/setup-newest.py" 2>&1)"; then SRRC=0; else SRRC=$?; fi
rc_is setup-red-control "$SRRC" 1
contains setup-red-control "$SETUPRED" "FAIL  the LOWEST id is kept for a duplicated name"
contains setup-red-control "$SETUPRED" "FAIL  the LOWEST dataset id is kept for a duplicated key"
absent setup-red-control "$SETUPRED" "driver: all cases passed"

echo
echo "== driver: the Grocery Operations seed reuses through the same lookup =="
cat > "$WORK/grocery_driver.py" <<'PY'
"""create_grocery_ops_dashboard._find_chart_ids against a fake chart API."""
import importlib.util
import json
import os
import sys
import types

SRC = sys.argv[1]
sys.path.insert(0, os.path.dirname(os.path.abspath(SRC)))
STATE = {"charts": [], "posts": []}
FAILURES = []


def check(label, cond, detail=""):
    if cond:
        print("  PASS  %s" % label)
    else:
        FAILURES.append(label)
        print("  FAIL  %s%s" % (label, (": " + detail) if detail else ""))


class Resp:
    def __init__(self, status, payload, text=""):
        self.status_code = status
        self._payload = payload
        self.text = text

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("%d error" % self.status_code)


def fake_get(url, headers=None, params=None, timeout=None):
    q = json.loads(params["q"]) if params else {}
    if any("&" in str(f.get("value") or "") for f in q.get("filters") or []):
        return Resp(400, {"message": "Not a valid rison/json argument"},
                    text='{"message":"Not a valid rison/json argument"}')
    rows = STATE["charts"]
    for f in q.get("filters") or []:
        if f.get("col") == "slice_name":
            rows = [r for r in rows if r.get("slice_name") == f.get("value")]
    size = min(int(q.get("page_size") or 100), 100)
    page = int(q.get("page") or 0)
    return Resp(200, {"result": rows[page * size:(page + 1) * size]})


requests = types.ModuleType("requests")
requests.get = fake_get
requests.post = lambda *a, **k: STATE["posts"].append(k) or Resp(201, {"id": 999})
requests.put = lambda *a, **k: Resp(200, {"result": {}})
sys.modules["requests"] = requests

spec = importlib.util.spec_from_file_location("grocery_under_test", SRC)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

NAME = "Cancellation & No-Show Rate by Channel"
STATE["charts"] = [{"id": 152, "slice_name": NAME, "datasource_id": 32},
                   {"id": 86, "slice_name": NAME, "datasource_id": 32},
                   {"id": 9, "slice_name": NAME, "datasource_id": 11}]
ids = mod._find_chart_ids("tok", "http://superset:8088", NAME, ds_id=32)
check("both rows on the seeded dataset are found, oldest first", ids == [86, 152], repr(ids))
check("the foreign-dataset row is not adopted", 9 not in ids)
STATE["charts"] = []
check("a name that is genuinely absent returns [] (the caller then creates)",
      mod._find_chart_ids("tok", "http://superset:8088", NAME, ds_id=32) == [])
check("...and nothing was created by the lookup itself", STATE["posts"] == [])

print()
if FAILURES:
    print("driver: %d case(s) FAILED" % len(FAILURES))
    sys.exit(1)
print("driver: all cases passed")
PY
OUT3="$(python3 "$WORK/grocery_driver.py" "$ROOT/superset/create_grocery_ops_dashboard.py" 2>&1)"; RC3=$?
printf '%s\n' "$OUT3" | sed 's/^/    /'
rc_is grocery-driver "$RC3" 0
contains grocery-driver "$OUT3" "both rows on the seeded dataset are found, oldest first"
contains grocery-driver "$OUT3" "the foreign-dataset row is not adopted"

# ── wiring ───────────────────────────────────────────────────────────────────
echo
echo "== wiring: ONE lookup, shared by both dashboard seeds and setup.py =="
grep -qF 'from _superset_lookup import chart_rows_by_name' "$ROOT/superset/create_missing_dashboards.py" \
  && ok "create_missing_dashboards.py uses the shared chart lookup" \
  || bad "create_missing_dashboards.py still filters charts itself"
grep -qF 'from _superset_lookup import chart_rows_by_name' "$ROOT/superset/create_grocery_ops_dashboard.py" \
  && ok "create_grocery_ops_dashboard.py uses the shared chart lookup" \
  || bad "create_grocery_ops_dashboard.py still filters charts itself"
grep -qF 'from _superset_lookup import all_pages' "$ROOT/superset/create_grocery_ops_dashboard.py" \
  && ok "create_grocery_ops_dashboard.py pages its dataset lookup" \
  || bad "create_grocery_ops_dashboard.py still reads one page"
grep -qF 'from _superset_lookup import dataset_id_by_table' "$ROOT/superset/create_missing_dashboards.py" \
  && ok "create_missing_dashboards.py pages its dataset lookup" \
  || bad "create_missing_dashboards.py still reads one page"
grep -qF 'from _superset_lookup import all_pages as _walk' "$SETUP" \
  && ok "setup.py's all_pages delegates to the shared walker" \
  || bad "setup.py still carries its own page walk"
grep -qF 'superset/_superset_lookup.py|superset/_superset_lookup.py' "$ROOT/init.sh" \
  && ok "init.sh seeds the shared module into _conf" \
  || bad "init.sh does not copy the shared module — the seeds would ImportError on a slot"
for f in create_missing_dashboards.py create_grocery_ops_dashboard.py; do
  if grep -qE '"page_size": *[0-9]{3}' "$ROOT/superset/$f"; then
    bad "$f still asks for a page bigger than the API serves"
  else
    ok "$f never requests a page above the 100-row clamp"
  fi
done

echo
echo "test-seed-lookup.sh: $PASS passed, $FAIL failed"
[ "$FAIL" = "0" ] || exit 1
