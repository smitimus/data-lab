#!/usr/bin/env python3
"""One Superset seed at a time — the mutex every seed script takes.

WHY THIS EXISTS (t_59b72ef4)
============================
Every seed in this directory decides "does this chart exist?" and then creates it
if it does not — a check-then-act over an HTTP API with no transaction behind it.
Two seed runs that overlap therefore both see "absent" and both create, and the
Grocery Operations seed's link step only ever ADDS a link, so nothing removes the
loser's row afterwards: the dashboard then renders one tile per LINK, not per
placed chart. Measured on test/107 (2026-11-22): dashboard 1 `grocery-operations`
carried 20 `dashboard_slices` rows for the 10 `(slice_name, datasource_id)` pairs
its layout places, and the DOM gate counted 20 tiles; an earlier generation of
the same defect grew that dashboard to 90 tiles.

The two writers do not have to be the same script. The writers of a Superset meta
DB in this stack are:
  * `superset-setup` (compose), which runs setup.py, create_grocery_ops_dashboard.py,
    create_missing_dashboards.py and create_data_quality_dashboard.py in sequence;
  * anyone who re-runs one of those scripts by hand (`docker exec superset python
    /app/superset_home/create_missing_dashboards.py …`) — the documented reseed
    recipe, and what `e2e-testing/full-cycle.sh` does;
  * the dashboard ZIP import in the deploy (`infra/scripts/app-layer.sh` step 8b),
    which is a different lane and does NOT take this lock — see the note at the
    bottom.

THE LOCK
========
An exclusive `flock(2)` on a file in the shared Superset conf directory — the one
path every Superset container mounts (`${CONF}/superset` on the host,
`/app/superset_home` in the container), so the mutex spans:

  * superset-setup vs. the superset container (a hand re-run),
  * superset-setup vs. the next `docker compose up` of it,
  * two containers of the same stack.

It is a FILE lock rather than a Postgres advisory lock on purpose: it needs no
database credentials and no live connection, so a seed that cannot reach the meta
DB still cannot interleave with one that can. `flock` is released by the kernel
when the holder exits *however* it exits (panic, SIGKILL, container stop), so a
crashed seed can never leave the lock stuck — there is no stale-lock recovery to
get wrong.

ACQUISITION IS BOUNDED. A second seed waits (`SUPERSET_SEED_LOCK_TIMEOUT`
seconds, default 900 — the seed chain takes ~5 min on test/107) and then FAILS
instead of proceeding: two writers is the defect this module exists to remove,
so running through is never the right answer. Re-run the second seed once the
first has exited.

UNLOCKS ARE HONEST. If the lock file cannot even be OPENED (a conf dir whose
ownership is wrong, a read-only mount), the seed prints one `WARNING` naming the
path and the defect, and proceeds. A container that cannot write its own conf
directory is a provisioning bug to fix there; bricking the seed over it would
hide every dashboard behind it. The line is in the seed log, and
`superset/verify_seed.sh` asserts the invariant the lock protects, either way.

The lock does NOT cover the ZIP import (infra step 8b): that writer is another
repo's lane (kanban t_7c61b262) and is ordered by the deploy, not by this file.
What makes an overlapping *import* survivable is `_superset_reconcile.reconcile()`
— the seed unlinks and deletes whatever a second writer left behind, so the
instance converges on the next seed run instead of keeping the duplicate for ever.
"""

import contextlib
import fcntl
import os
import sys
import time

#: Name of the lock file inside the shared Superset conf directory.
LOCK_NAME = ".superset-seed.lock"

#: How long a second seed waits for the first, in seconds.
DEFAULT_TIMEOUT_S = float(os.environ.get("SUPERSET_SEED_LOCK_TIMEOUT", "900"))

#: Poll interval while waiting.
POLL_S = 0.5

#: Paths this PROCESS already holds, so a nested `with seed_lock()` (a seed
#: calling another seed's helper) cannot deadlock against itself: flock is per
#: open file description, so a second open in the same process blocks.
_HELD = set()


class SeedLockTimeout(RuntimeError):
    """Another seed held the lock for longer than the caller was willing to wait."""


def lock_candidates():
    """The paths the lock may live at, in the order they are tried.

    1. `SUPERSET_SEED_LOCK` — an operator override (the tests use it).
    2. `<this module's dir>/.superset-seed.lock` — the shared Superset conf
       directory: init.sh copies these scripts into `${CONF}/superset/`, which
       every Superset service mounts at `/app/superset_home`, and `seed_conf()`
       creates the lock file there owned by the container's uid 1000. This is the
       path every writer on a normally provisioned slot agrees on.
    3. `<module dir>/pip-extra/.superset-seed.lock` — the one directory under the
       conf root that is ALREADY owned by the container uid (init.sh chowns it so
       psycopg2 can be installed at start-up). A slot provisioned before this
       change has no lock file at (2) and cannot create one (the conf root is
       root-owned, 0755), so the mutex has to move rather than disappear —
       `superset-setup` and a hand re-run both pick (3), in this order, so they
       still agree.

    The order is deterministic, so two processes on the same tree always land on
    the same file. Nothing here is created until `seed_lock()` opens it.
    """
    override = os.environ.get("SUPERSET_SEED_LOCK")
    if override:
        return [override]
    here = os.path.dirname(os.path.abspath(__file__))
    return [os.path.join(here, LOCK_NAME),
            os.path.join(here, "pip-extra", LOCK_NAME)]


def lock_path():
    """The first lock path (kept for callers that just want to name it)."""
    return lock_candidates()[0]


@contextlib.contextmanager
def seed_lock(path=None, timeout=None, label=None):
    """Hold the one-seed-at-a-time lock for the duration of the block.

    Raises `SeedLockTimeout` when another seed holds it past `timeout`; the
    caller (`run_locked`) turns that into exit 1.
    """
    candidates = [os.path.abspath(path)] if path else lock_candidates()
    timeout = DEFAULT_TIMEOUT_S if timeout is None else float(timeout)
    who = f" ({label})" if label else ""

    handle = None
    chosen = None
    last_error = None
    for candidate in candidates:
        if candidate in _HELD:
            yield                  # nested call in the same process
            return
        try:
            handle = open(candidate, "a+")
        except OSError as exc:
            last_error = exc
            continue
        chosen = candidate
        break
    if handle is None:
        print(f"  WARNING: could not open the seed lock at any of "
              f"{candidates} ({last_error}) — running WITHOUT it. Two seeds that "
              f"overlap can duplicate charts and leave the dashboard rendering "
              f"extra tiles (kanban t_59b72ef4). Fix the ownership of the Superset "
              f"conf directory if this is a slot.")
        yield
        return

    waited_from = None
    try:
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if waited_from is None:
                    waited_from = time.time()
                    print(f"  ⏳ another Superset seed is running{who} — it holds "
                          f"{chosen}; waiting up to {timeout:.0f}s. Two seeds that "
                          f"overlap both see a chart as absent and both create it "
                          f"(t_59b72ef4).")
                if time.time() - waited_from >= timeout:
                    raise SeedLockTimeout(
                        f"another Superset seed has held {chosen} for "
                        f"{timeout:.0f}s{who} — not starting a second writer. "
                        f"Re-run this seed once that one has exited.")
                time.sleep(POLL_S)
        if waited_from is not None:
            print(f"  ✓ seed lock acquired after {time.time() - waited_from:.0f}s "
                  f"— the other seed has exited")
        _HELD.add(chosen)
        try:
            yield
        finally:
            _HELD.discard(chosen)
    finally:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        handle.close()


def run_locked(main_fn, label):
    """Run a seed's `main()` under the lock; exit 1 if it cannot get it.

    Every seed script's entry point is this three-liner, so the failure message
    and the exit code live in ONE place:
        def main():
            run_locked(_main, "create_missing_dashboards.py")
    """
    try:
        with seed_lock(label=label):
            main_fn()
    except SeedLockTimeout as exc:
        print(f"  ✗ {exc}", file=sys.stderr)
        sys.exit(1)
