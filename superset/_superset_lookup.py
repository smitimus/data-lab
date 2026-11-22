#!/usr/bin/env python3
"""Find existing Superset objects — page them, and never trust the `q` filter.

Both traps below look like "the object is not there" to a caller that treats a
refused or clamped answer as an empty one, and that is how a seed ends up
appending a new row on every run instead of reusing the row it could not see.

1. `page_size` is clamped to `FAB_API_MAX_PAGE_SIZE` (100) whatever the request
   asks for, and a clamped page is indistinguishable from a last page: it is
   full, short, or exactly full. A single `page_size: 500` call therefore sees
   only the first 100 rows and reports success. Measured on test/107
   (2026-11-22): charts past the 100th looked absent and were re-created
   (t_8ce57e40).

2. A `q` filter whose value contains `&` is REFUSED —
   `400 {"message": "Not a valid rison/json argument"}` — while the same name
   with a space answers 200, and a name that does not exist at all fails the
   same way, so it is the character, not the name. Measured on test/107
   (2026-11-22): `Cancellation & No-Show Rate by Channel` had 15 chart rows for
   ONE tile by the time this module was written, one more per `superset-setup`,
   and dashboard 10 carried all 15 in `dashboard_slices`. The rison form
   `(filters:!((col:slice_name,opr:eq,value:'… & …')))` answers 200 and returns
   them, which is why the unfiltered walk below is a correct fallback: the rows
   are reachable, only this spelling of the query is not.

So every lookup here walks pages, and a refused filter means "ask again
differently", never "no such object". Rows are matched on the exact field
client-side even on the filtered fast path, because a server that silently
ignores a filter it was given (also measured on this instance) must not be able
to hand a caller somebody else's row.
"""

import json
from urllib.parse import urljoin

import requests

PAGE_SIZE = 100          # the widest page FAB will actually serve
RUNAWAY_PAGES = 20       # stop-guard, not an expected exit (2100 rows)


def headers(token):
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def all_pages(token, base_url, endpoint, page_size=PAGE_SIZE, timeout=60):
    """Yield EVERY row of a FAB list endpoint (`/api/v1/dataset/`, `/chart/`, …).

    Walk until a page comes back short. `page_size` stays a parameter so a probe
    can force the multi-page path on a small instance — at the default this
    returns one page and proves nothing.
    """
    page = 0
    while True:
        r = requests.get(
            urljoin(base_url, endpoint),
            headers=headers(token),
            params={"q": json.dumps({"page": page, "page_size": page_size})},
            timeout=timeout,
        )
        r.raise_for_status()
        rows = r.json().get("result", [])
        yield from rows
        if len(rows) < page_size or page >= RUNAWAY_PAGES:
            return
        page += 1


def _filtered_chart_rows(token, base_url, slice_name, page_size):
    """Rows the server-side name filter returns, or None when it refuses.

    Paged like `all_pages()` because the filter is not load-bearing: a build
    that IGNORES an unknown filter serves the whole listing, and the row wanted
    may then sit on page 2 (create_grocery_ops_dashboard.py's documented
    'Stock Aging Breakdown' failure). Non-200 means the query itself was
    rejected (the `&` case) — that is not an empty result, so say so and let
    the caller walk the listing instead.
    """
    rows = []
    page = 0
    while True:
        r = requests.get(
            urljoin(base_url, "/api/v1/chart/"),
            headers=headers(token),
            params={"q": json.dumps({
                "filters": [{"col": "slice_name", "opr": "eq", "value": slice_name}],
                "page": page,
                "page_size": page_size,
            })},
            timeout=30,
        )
        if r.status_code != 200:
            print(f"  ⚠ Chart filter for '{slice_name}' answered {r.status_code} "
                  f"{r.text[:160]} — walking the unfiltered listing instead")
            return None
        batch = r.json().get("result", [])
        rows.extend(batch)
        if len(batch) < page_size or page >= RUNAWAY_PAGES:
            return rows
        page += 1


def chart_rows_by_name(token, base_url, slice_name, page_size=PAGE_SIZE):
    """Every chart list ROW whose `slice_name` is exactly this name.

    Dataset-agnostic: the caller applies its own dataset scoping, because a name
    is not an identity (t_0f87aab9). Returns `[]` when the lookup fails, so a
    network problem cannot kill a seed mid-run.
    """
    try:
        rows = _filtered_chart_rows(token, base_url, slice_name, page_size)
        if rows is None:
            rows = list(all_pages(token, base_url, "/api/v1/chart/",
                                  page_size=page_size))
    except Exception as e:  # network/JSON problems must not kill the seed
        print(f"  ⚠ Chart lookup for '{slice_name}' raised: {e}")
        return []
    return [c for c in rows if c.get("slice_name") == slice_name]


def dataset_id_by_table(token, base_url, db_id, table_name, schema="mart"):
    """LOWEST dataset id for (schema, table_name, db_id), paging the listing.

    Lowest, not first: the API returns `changed_on` DESC, so the first row is
    the most RECENTLY touched one. The row a first seed created is the one later
    runs should extend (same rule as `_find_chart_id()`'s `min(ids)`).
    """
    ids = []
    for d in all_pages(token, base_url, "/api/v1/dataset/"):
        if d.get("table_name") != table_name or d.get("schema") != schema:
            continue
        db = d.get("database")
        row_db_id = db.get("id") if isinstance(db, dict) else db
        if db_id and row_db_id and row_db_id != db_id:
            continue
        ids.append(d["id"])
    return min(ids) if ids else None
