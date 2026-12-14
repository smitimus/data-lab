#!/usr/bin/env python3
"""
verify_dashboard_charts.py — assert a seeded dashboard's charts actually RETURN DATA.

WHY THIS EXISTS WHEN THE SEED ALREADY REPORTS A CHECKMARK
`create_missing_dashboards.py` prints `✓ Chart '<name>' (id=N)` for a chart it
built, and that checkmark means "the API accepted the payload". It does NOT mean
the chart queries anything: a chart bound to a renamed mart column, to the wrong
schema, or to a column that is NULL for every row is created successfully and
renders as an empty tile. `verify_seed.sh`'s DB checks cannot see that either —
they count rows and look for NULL `datasource_id` / `query_context`, and a chart
with all three intact but an empty result passes every one.

So this runs each placed chart's OWN saved `query_context` back through
`/api/v1/chart/data` and reports the row count and status. A zero-row or errored
chart fails the script. That is the difference between "the tile exists" and
"the tile draws a number", and it is the only check that catches a chart wired to
the wrong column.

READING THE ROW COUNT — the one thing this script gets wrong if you let it
`/api/v1/chart/data` answers `{"result": [ {…one element per query…} ]}`, and the
ROWS live at `result[0]["data"]` inside that element. Counting `result` itself
reports the number of QUERIES — always 1 — so a naive len(result) passes every
chart including one whose query returned nothing, which is precisely the failure
this script exists to catch. It reads `data` (and falls back to `rowcount`) and
also surfaces `result[0]["error"]`, which a chart whose SQL is broken reports
inside a 200 response.

Usage (inside the superset container, where the API and its deps are):
    docker cp verify_dashboard_charts.py superset:/tmp/
    docker exec superset python3 /tmp/verify_dashboard_charts.py \
        --slug store_online_channel

With no --slug it checks EVERY dashboard the instance owns, so it is a general
post-seed gate rather than an online-specific one.

Exit 0 = every chart on every checked dashboard returns rows. Exit 1 = a missing
tile, an empty tile, or a query error.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

try:
    import requests
except ImportError:  # pragma: no cover
    print("requests is required (it is in the superset image)", file=sys.stderr)
    raise

DEFAULT_URL = "http://localhost:8088"


def admin_password() -> str:
    """The Superset admin password, from the environment, or a refusal.

    It is per slot (generate-secrets.sh writes SUPERSET_ADMIN_PASSWORD into
    global.env and superset-init creates the admin user with it), so the
    published `admin` literal this used to default to answers 401 on every fresh
    install — measured on the first fresh sandbox (pr-1/140, 2026-12-13, card
    t_f1603425), where it turned an otherwise-green `verify_seed.sh` red.

    `verify_seed.sh` prefers `--pw-stdin`, so the value never appears in this
    process's argv or environment; the environment read is the in-container path
    (superset-setup) and the fallback when the flag is not used.
    """
    value = os.environ.get("SUPERSET_ADMIN_PASSWORD")
    if not value:
        raise SystemExit(
            "no Superset admin password: pass --pw-stdin (verify_seed.sh pipes the "
            "slot's SUPERSET_ADMIN_PASSWORD from global.env) or set "
            "SUPERSET_ADMIN_PASSWORD. A published default here would authenticate "
            "with a value the repo publishes (t_8bfb10c8).")
    return value


def get_token(base: str, user: str, pw: str) -> str:
    r = requests.post(f"{base}/api/v1/security/login",
                      json={"username": user, "password": pw, "provider": "db"},
                      timeout=20)
    r.raise_for_status()
    return r.json()["access_token"]


def headers(tok: str) -> dict:
    return {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}


def find_dashboard(base: str, h: dict, slug: str | None):
    """The dashboard(s) to check, via a RISON `q` filter.

    Two traps this has to get right or it is a VACUOUS gate:

    * `filters` must be RISON-encoded. Passing it as a nested dict through
      requests' params is silently IGNORED by Superset — the listing comes back
      unfiltered and a `--slug` check quietly becomes a check of every dashboard.
      The seed already speaks RISON (`create_dashboard`'s existence probe), so
      this uses the same form.
    * Superset caps a listing at 100 rows per page whatever `page_size` asks
      (Flask-AppBinder's `_sanitize_page_args()` clamps to
      `FAB_API_MAX_PAGE_SIZE`, 100), so this walks pages. One
      "complete-looking" page is how a check ends up not checking.
    """
    page_size = 100
    prefix = (f"(page:{{page}},page_size:{page_size}"
              + (f",filters:!((col:slug,opr:eq,value:{slug}))" if slug else "")
              + ")")
    out, page = [], 0
    while True:
        r = requests.get(f"{base}/api/v1/dashboard/", headers=h,
                         params={"q": prefix.format(page=page)}, timeout=30)
        r.raise_for_status()
        body = r.json()
        out.extend(body.get("result", []))
        if not body.get("has_next"):
            break
        page += 1
    if slug and len(out) != 1:
        # Loud rather than permissive: either the filter is not being applied
        # (in which case every dashboard was just checked and this caller's
        # --slug meant nothing) or the instance has duplicate slugs, which the
        # importer's convergence rule forbids.
        raise RuntimeError(
            f"slug {slug!r} matched {len(out)} dashboards — expected exactly 1. "
            f"If this is the total dashboard count, the RISON filter is not "
            f"being applied and the check is not scoped."
        )
    return out


def placed_charts(dash: dict) -> dict:
    """chartId -> slice name, read from the LAYOUT (position_json), not from
    dashboard_slices. Those are two different things and only the layout decides
    what is actually drawn: install.sh's reconcile exists precisely because a
    linked-but-unplaced chart is still rendered as an extra tile."""
    pos = json.loads(dash["position_json"] or "{}")
    out = {}
    for v in pos.values():
        if isinstance(v, dict) and v.get("type") == "CHART":
            meta = v.get("meta") or {}
            if meta.get("chartId") is not None:
                out[meta["chartId"]] = meta.get("sliceName")
    return out


def rows_for(base: str, h: dict, chart_id: int) -> tuple[int, str | None, str | None]:
    """(row_count, status, error) for one chart's own saved query_context."""
    c = requests.get(f"{base}/api/v1/chart/{chart_id}", headers=h, timeout=30)
    c.raise_for_status()
    res = c.json().get("result", {})
    qc = res.get("query_context")
    if isinstance(qc, str):
        try:
            qc = json.loads(qc)
        except json.JSONDecodeError:
            return 0, None, "query_context is not valid JSON"
    if not qc:
        return 0, None, ("no query_context — the tile renders 'Chart has no "
                         "query context saved'")
    payload = dict(qc)
    payload["result_type"] = "full"
    qr = requests.post(f"{base}/api/v1/chart/data", headers=h, json=payload,
                       timeout=90)
    if qr.status_code != 200:
        return 0, None, f"chart/data HTTP {qr.status_code}: {qr.text[:140]}"
    body = qr.json()
    data = body.get("result")
    queries = data if isinstance(data, list) else [data]
    n, status, err = 0, None, None
    for q in queries:
        if not isinstance(q, dict):
            continue
        status = q.get("status", status)
        if q.get("error"):
            err = str(q["error"])[:180]
            continue
        rows = q.get("data")
        if isinstance(rows, list):
            n += len(rows)
        elif q.get("rowcount") is not None:
            n += int(q["rowcount"])
    return n, status, err


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--superset-url", default=DEFAULT_URL)
    ap.add_argument("--username", default=os.environ.get("SUPERSET_ADMIN_USERNAME") or "admin")
    ap.add_argument("--password", default=None,
                    help="prefer --pw-stdin — a password in argv is visible in the "
                         "process list")
    ap.add_argument("--pw-stdin", action="store_true",
                    help="read the admin password from stdin (one line, no newline "
                         "required); verify_seed.sh pipes the slot's credential in")
    ap.add_argument("--slug", default=None,
                    help="only this dashboard slug (default: every dashboard)")
    ap.add_argument("--expect", default=None,
                    help="comma-separated chart names that MUST be present")
    args = ap.parse_args()

    if args.pw_stdin:
        pw = sys.stdin.readline().rstrip("\n")
        if not pw:
            print("FAIL --pw-stdin was given but stdin carried no password",
                  file=sys.stderr)
            return 2
    else:
        pw = args.password or admin_password()

    tok = get_token(args.superset_url, args.username, pw)
    h = headers(tok)

    try:
        dashes = find_dashboard(args.superset_url, h, args.slug)
    except RuntimeError as e:
        print(f"FAIL {e}")
        return 1
    if not dashes:
        print(f"FAIL no dashboard matched slug={args.slug!r}")
        return 1

    expect = ({s.strip() for s in args.expect.split(",") if s.strip()}
              if args.expect else set())

    failures = []
    total = 0
    for d in dashes:
        title = d.get("dashboard_title")
        slug = d.get("slug")
        charts = placed_charts(d)
        print(f"\n=== {title!r} (id={d['id']}, slug={slug!r}) — "
              f"{len(charts)} chart(s) in the layout"
              f"{'' if d.get('published') else '  [NOT PUBLISHED]'} ===")
        if not charts:
            failures.append((title, "no charts placed in the layout"))
            continue
        missing = expect - set(charts.values())
        if missing:
            failures.append((title, f"missing expected tiles: {sorted(missing)}"))
        for cid, name in sorted(charts.items(), key=lambda kv: str(kv[1])):
            n, status, err = rows_for(args.superset_url, h, cid)
            total += 1
            if err:
                print(f"  FAIL {name}: {err}")
                failures.append((name, err))
            elif n == 0:
                msg = "ZERO ROWS — the tile renders empty"
                print(f"  FAIL {name}: {msg} (status={status})")
                failures.append((name, msg))
            else:
                print(f"  PASS {name}: {n} row(s)")

    print()
    if failures:
        print(f"{len(failures)} FAILURE(S) across {total} chart(s):")
        for n, why in failures:
            print(f"  - {n}: {why}")
        return 1
    print(f"OK every chart on {len(dashes)} dashboard(s) returns data "
          f"({total} chart(s))")
    return 0


if __name__ == "__main__":
    sys.exit(main())