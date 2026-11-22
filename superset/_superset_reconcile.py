#!/usr/bin/env python3
"""Converge a Superset instance on the seeding contract — two invariants.

WHY THIS EXISTS (t_59b72ef4)
============================
A dashboard stores its charts twice, and the two halves can disagree:

    position_json     the tiles the layout places (CHART nodes naming slice ids)
    dashboard_slices  the chart→dashboard LINKS the app hydrates from

Superset's dashboard importer only ever ADDS links — `importers/v1/__init__.py`
inserts one for every chart the imported layout names and never removes what an
earlier import, seed or hand run left behind — while a chart that is linked but
NOT placed is still drawn by the frontend, as an extra tile. So an instance that
has seen two generations of the same chart renders both. Measured on test/107
(2026-11-22): dashboard 1 `grocery-operations` had 20 `dashboard_slices` rows and
10 placed chartIds, and the DOM gate counted 20 tiles; install.sh's comment
records the same dashboard at 90 tiles on 2026-09-21.

Chart identity makes it worse, and makes it permanent. Every seed here identifies
a chart by (slice_name, datasource_id) — the only identity that survives a reseed
— but Superset's identity is the row id AND the uuid. The bundled ZIP ships the
ten Grocery Operations charts with ITS uuids; the scripted seed posts its own and
gets fresh uuids. Neither writer adopts the other's rows, so both generations
stay in `slices` for ever (128 rows for 118 distinct charts on test/107), and the
loser of the race is never re-asserted by anything: name lookups resolve to the
LOWEST id, so the extra rows simply sit there and render.

THE TWO INVARIANTS
==================
   1. `dashboard_slices` == the slice ids the dashboard's `position_json` places
      (for every dashboard whose layout places at least one chart — a layout
      that names nothing is left alone, never blanked).
   2. one `slices` row per `(slice_name, datasource_id)` on an instance the seeds
      own — since the seed's lookup adopts the LOWEST id and re-asserts it, any
      other row in the group is a leftover of a second writer.

WHAT IT DOES, AND WHAT IT REFUSES
=================================
   1. unlink every link the layout does not name;
   2. delete a duplicate row ONLY when no dashboard places it. The row that
      survives is the one a dashboard RENDERS (lowest id among the placed rows);
      if the group has no placed row at all, the lowest id survives, because that
      is the row the seeds' lookups adopt. A placed duplicate that is NOT the
      survivor is kept and reported: two rendered generations are somebody else's
      dashboard, and this cleanup does not rewrite another dashboard's layout.

Which row survives matters, and not only for tidiness. Whichever writer ran LAST
owns `position_json`: if that was the import, the layout names ITS chart ids, the
seed's older rows are linked to nothing, and the seed's next lookup (lowest id)
would re-assert a row no tile shows — the exact defect the card measured, mirrored.
Preferring the placed row converges to one row per pair with the dashboard
untouched, and the seed's next run re-asserts the row the dashboard renders.

Both halves are ordinary REST calls (`PUT /api/v1/chart/<id>` with `dashboards`,
`DELETE /api/v1/chart/<id>`), so they work from any container that can reach the
API and need no meta-DB access; the one thing the API cannot see — a
`dashboard_slices` row with BOTH sides NULL — is pruned by `setup.py`'s ORM link
step, which has the session anyway.

Idempotent, and cheap when there is nothing to do: two paged listings, no writes.
A failure to LIST (network, 500) is reported and returns an empty summary instead
of killing the seed — the cleanup is a repair, and a repair that cannot run must
not stop the thing it repairs.
"""

import json
from urllib.parse import urljoin

import requests

from _superset_lookup import all_pages, headers


def chart_dataset_id(row):
    """The dataset id a chart LIST row reads, or None when the row does not say.

    `datasource_id` is the dataset id on the list row (verified on test/107,
    Superset 4.1.2, t_fec9c741). Rows written by older builds carry it only
    inside `params["datasource"]` as `"<ds_id>__table"`, so fall back to that
    before giving up — a row whose dataset is unknown is never deleted.
    """
    ds_id = row.get("datasource_id")
    if isinstance(ds_id, int):
        return ds_id
    try:
        params = json.loads(row.get("params") or "{}")
    except (TypeError, ValueError):
        return None
    ds = params.get("datasource")
    if isinstance(ds, str) and "__" in ds and ds.split("__", 1)[0].isdigit():
        return int(ds.split("__", 1)[0])
    return None


def placed_ids(dashboard_row):
    """The chart ids a dashboard's `position_json` places."""
    try:
        position = json.loads(dashboard_row.get("position_json") or "{}")
    except (TypeError, ValueError):
        return set()
    ids = set()
    for node in position.values():
        if not isinstance(node, dict) or node.get("type") != "CHART":
            continue
        cid = (node.get("meta") or {}).get("chartId")
        if isinstance(cid, int):
            ids.add(cid)
    return ids


def linked_dashboard_ids(chart_row):
    """The dashboard ids a chart LIST row is linked to (`dashboards` column)."""
    ids = []
    for dash in chart_row.get("dashboards") or []:
        did = dash.get("id") if isinstance(dash, dict) else dash
        if isinstance(did, int):
            ids.append(did)
    return ids


def reconcile(token, base_url, dry_run=False):
    """Enforce both invariants; return `{"unlinked", "deleted", "kept", "skipped"}`.

    `kept` lists duplicate rows that a dashboard PLACES (a rendered tile this
    module refuses to delete) and `skipped` lists charts whose dataset id could
    not be read, so a run that changes nothing because it understood nothing
    reads differently from a clean instance.
    """
    summary = {"unlinked": [], "deleted": [], "kept": [], "skipped": []}
    try:
        charts = list(all_pages(token, base_url, "/api/v1/chart/"))
        dashboards = list(all_pages(token, base_url, "/api/v1/dashboard/"))
    except Exception as exc:                       # noqa: BLE001 — repair, not gate
        print(f"  WARNING: could not list charts/dashboards to reconcile: {exc}")
        return summary

    placed_by_dash = {d["id"]: placed_ids(d) for d in dashboards}
    # Only dashboards that place something are policed. A layout that names no
    # chart is either empty on purpose or half-written, and unlinking everything
    # from it would turn "unknown" into "deleted" — the same rule install.sh's
    # reconcile_dashboard_links() applies.
    judged = {did for did, ids in placed_by_dash.items() if ids}

    # ── 1. links that the layout does not name ────────────────────────────────
    for chart in charts:
        cid = chart["id"]
        wrong = [did for did in linked_dashboard_ids(chart)
                 if did in judged and cid not in placed_by_dash[did]]
        if not wrong:
            continue
        keep = [did for did in linked_dashboard_ids(chart) if did not in wrong]
        name = chart.get("slice_name")
        if dry_run:
            print(f"  − would unlink '{name}' (id={cid}) from dashboard(s) "
                  f"{sorted(wrong)}: its layout does not place it")
        else:
            r = requests.put(urljoin(base_url, f"/api/v1/chart/{cid}"),
                             headers=headers(token),
                             json={"dashboards": keep}, timeout=30)
            if r.status_code not in (200, 201):
                print(f"  WARNING: could not unlink '{name}' (id={cid}) from "
                      f"dashboard(s) {sorted(wrong)}: {r.status_code} "
                      f"{r.text[:160]}")
                continue
            print(f"  − unlinked '{name}' (id={cid}) from dashboard(s) "
                  f"{sorted(wrong)}: it is linked but not placed, so it renders "
                  f"as an extra tile")
        summary["unlinked"].append({"id": cid, "name": name,
                                    "dashboards": sorted(wrong)})

    # ── 2. duplicate rows no dashboard places ────────────────────────────────
    # Placement is recomputed from the rows just read; if this run unlinked a
    # chart above, its link is gone but its placement was never the issue.
    placed_anywhere = set()
    for ids in placed_by_dash.values():
        placed_anywhere |= ids

    groups = {}
    for chart in charts:
        ds_id = chart_dataset_id(chart)
        if ds_id is None:
            summary["skipped"].append({"id": chart["id"],
                                       "name": chart.get("slice_name")})
            continue
        groups.setdefault((chart.get("slice_name"), ds_id), []).append(chart)

    for (name, ds_id), rows in sorted(groups.items(),
                                      key=lambda kv: (str(kv[0][0]), kv[0][1])):
        if len(rows) < 2:
            continue
        rows.sort(key=lambda r: r["id"])
        # WHICH row survives: the one a dashboard RENDERS first, then the lowest
        # id. Placement first is the whole point — an import that ran last owns
        # the layout, so the row it places (a higher id, its own uuid) is the one
        # the dashboard shows, while the seed's older rows are the ones nobody
        # sees. Keeping "lowest id" there would delete the rendered tile's row
        # and leave the dashboard naming a chart that no longer exists; keeping
        # the placed row converges on the row the seed's next lookup adopts
        # (after the cleanup it is the only one left, so min(ids) finds it).
        placed_rows = [r for r in rows if r["id"] in placed_anywhere]
        keeper = placed_rows[0] if placed_rows else rows[0]
        for row in rows:
            if row is keeper:
                continue
            if row["id"] in placed_anywhere:
                dashes = [did for did, ids in placed_by_dash.items()
                          if row["id"] in ids]
                print(f"  ⚠ keeping '{name}' (id={row['id']}, dataset {ds_id}): "
                      f"dashboard(s) {sorted(dashes)} PLACE it — a rendered tile "
                      f"is not this cleanup's to delete")
                summary["kept"].append({"id": row["id"], "name": name,
                                        "dataset": ds_id,
                                        "dashboards": sorted(dashes)})
                continue
            if dry_run:
                print(f"  − would delete duplicate '{name}' (id={row['id']}, "
                      f"dataset {ds_id}): no dashboard places it; the surviving "
                      f"row is id={keeper['id']}")
            else:
                r = requests.delete(urljoin(base_url, f"/api/v1/chart/{row['id']}"),
                                    headers=headers(token), timeout=30)
                if r.status_code not in (200, 204):
                    print(f"  WARNING: could not delete duplicate '{name}' "
                          f"(id={row['id']}): {r.status_code} {r.text[:160]}")
                    continue
                print(f"  − deleted duplicate '{name}' (id={row['id']}, dataset "
                      f"{ds_id}): no dashboard places it; id={keeper['id']} is "
                      f"the row that stays")
            summary["deleted"].append({"id": row["id"], "name": name,
                                       "dataset": ds_id})

    if not any(summary[k] for k in ("unlinked", "deleted", "kept", "skipped")):
        print("  ✓ chart links and chart rows already match the layout "
              "(nothing to reconcile)")
    return summary
