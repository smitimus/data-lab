#!/usr/bin/env python3
"""
Raw-vs-source invariant tests for grocery_ingest_api.py
=======================================================
Run INSIDE the airflow-worker container (needs airflow, psycopg2, requests,
network reach to `postgres`, and the source reachable at VERISIM_API_URL /
VERISIM_DB_HOST — the service-name path the DAG ships with):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_verify_raw_vs_source.py

No pytest required — plain asserts, exit code 0 = pass.

Tests:
  1. _reconcile classifies the decision table: excess, equal, shortfall, absent
     raw table, unreadable source relation.
  2. _excess_message names both counts and totals — the message a human reads at
     3am must say which table and by how much.
  3. The 2026-09-21 regression (t_05b48b69), numerically: 1,136,360 raw rows
     against a 98,112-row source must be flagged, and the 11.6x ratio reported.
  4. _assert_api_is_this_source fails when the API and the source DB disagree,
     and _source_counts reports an unreadable relation instead of raising.
  5. End-to-end against the live source: a raw table matching hr.locations
     passes verify_raw_vs_source, one extra row makes it raise, and a mapping
     pointing at a relation the source does not have fails as a contract break.
  6. t_fff49913 SKEW — counts agree, keys do not. The 495-vs-495 products case
     that a count-only check calls reconciled forever, plus the tolerance gate
     that decides which tables are key-checked at all.
  7. t_fff49913 GAP 2 — a `missing` relation must no longer mask the `excess`
     tables: one message, every channel. The measured run
     manual__tc_wm_20261004T111537Z is replayed numerically.
  8. The key comparison END-TO-END against the live source: a raw table whose
     keys are all different from the source's, at the SAME row count, must fail
     with the skew message and name a key. This is the case no count can catch.
  9. t_17137bf4 RUN STATE: a sibling task that is `failed`/`upstream_failed` fails
     this leaf even when every data channel passes — because this leaf is the
     DAG's only one and Airflow 3.3.0 derives run state from leaves, so a partial
     load used to report `success`. Also: an unreadable task-instance list fails
     CLOSED, and a failed load plus an excess row arrive in ONE message. 9j/9k cover
     the shape the production context actually hands over: the task SDK's DagRun
     (no `get_task_instances`) plus `ti.get_task_states(run_ids=[...])`, the only
     read Airflow 3 permits from inside a task — and the fail-closed arm when
     neither path is available.
"""
from __future__ import annotations

import importlib.util
import logging
import os
import sys

import psycopg2

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

# Overridable so the suite can be pointed at an un-deployed revision, e.g.
#   docker exec -e GIA_DAG_PATH=/tmp/gia.py airflow-worker python .../this_file.py
DAG_PATH = os.environ.get("GIA_DAG_PATH", "/opt/airflow/dags/grocery_ingest_api.py")
spec = importlib.util.spec_from_file_location("gia", DAG_PATH)
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

SCHEMA = "raw_verify_test"
PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def psql(sql, fetch=False):
    conn = psycopg2.connect(**gia.EDW_CONN)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            if fetch:
                try:
                    return cur.fetchall()
                except Exception:
                    return None
    finally:
        conn.close()


def row(task_id, raw_table, relation, raw_n):
    return (task_id, SCHEMA, raw_table, relation, raw_n)


def main():
    # ------------------------------------------------------------------
    # 1. decision table
    # ------------------------------------------------------------------
    src = {"pos.transactions": 100, "hr.locations": 5, "pos.products": 90, "pos.coupons": 42}
    excess, missing, skew = gia._reconcile(
        [
            row("pos_transactions", "transactions", "pos.transactions", 300),  # excess
            row("hr_locations", "locations", "hr.locations", 5),               # equal
            row("pos_products", "products", "pos.products", 5),                # shortfall
            row("pos_coupons", "coupons", "pos.coupons", None),                # absent
            row("inv_products", "inv_products", "inv.products", 7),            # unreadable
        ],
        src,
    )
    check("1a excess detected",
          [e[0] for e in excess] == ["pos_transactions"], str(excess))
    check("1b excess carries both counts", excess[0][3:] == (300, 100), str(excess[0]))
    check("1c equal / shortfall / absent tolerated", len(excess) == 1, str(excess))
    check("1d unreadable source relation reported", missing == ["inv.products"], str(missing))
    check("1e no key evidence, no skew verdict", skew == [], str(skew))

    # ------------------------------------------------------------------
    # 2. the failure message a human actually reads
    # ------------------------------------------------------------------
    msg = gia._excess_message(excess, rows_checked=32)
    check("2a message names the offending table",
          "pos.transactions" in msg and "raw_verify_test.transactions" in msg, msg)
    check("2b message reports the ratio and the denominators",
          "300" in msg and "100" in msg and "3.0x" in msg and "32" in msg, msg)

    # ------------------------------------------------------------------
    # 3. the t_05b48b69 regression, numerically
    # ------------------------------------------------------------------
    inc_excess, _, _ = gia._reconcile(
        [row("pos_transactions", "transactions", "pos.transactions", 1136360)],
        {"pos.transactions": 98112},
    )
    check("3a foreign-instance load is flagged", len(inc_excess) == 1, str(inc_excess))
    check("3b ratio reported as 11.6x",
          "11.6x" in gia._excess_message(inc_excess, rows_checked=32),
          gia._excess_message(inc_excess, rows_checked=32))
    ok_excess, _, _ = gia._reconcile(
        [row("pos_transactions", "transactions", "pos.transactions", 98112)],
        {"pos.transactions": 98200},  # source grew during the load
    )
    check("3c a faithful load of the same table passes", not ok_excess, str(ok_excess))

    # ------------------------------------------------------------------
    # 4. split-horizon source address (API and DB are different instances)
    # ------------------------------------------------------------------
    real_source_counts = gia._source_counts
    try:
        gia._source_counts = lambda rels: ({r: 999 for r in rels}, {})
        raised = None
        try:
            gia._assert_api_is_this_source()
        except RuntimeError as e:
            raised = str(e)
        check("4a mismatched API/DB raises", raised is not None and "999" in raised,
              raised or "no raise")
        check("4b mismatch message names both addresses",
              raised is not None
              and gia.VERISIM_API_URL in raised
              and gia.VERISIM_DB["host"] in raised,
              raised or "no raise")
    finally:
        gia._source_counts = real_source_counts

    counts, errors = gia._source_counts(["hr.locations", "pos.no_such_table"])
    check("4c unreadable relation reported, not raised",
          counts["hr.locations"] is not None
          and counts["pos.no_such_table"] is None
          and "pos.no_such_table" in errors,
          str(errors))
    check("4d connection still usable after a failed count",
          counts["hr.locations"] == gia._source_counts(["hr.locations"])[0]["hr.locations"],
          str(counts))

    # ------------------------------------------------------------------
    # 6. t_fff49913 Gap 1 — SKEW: counts agree, keys do not
    # ------------------------------------------------------------------
    # The measured case: raw_pos.products held 495 rows against a 495-row source
    # and shared NOT ONE product_id. A count-only check calls that reconciled
    # forever. `keys` is {relation: (raw_only, src_only, raw_distinct, src_distinct)}.
    # Here 3 of 495 raw keys are foreign and the source has 2 keys raw has not —
    # what a live source grows while a run is in flight.
    keys = {"pos.products": ({"f-a", "f-b", "f-c"}, {"s-x", "s-y"}, 495, 495)}
    ex, miss, sk = gia._reconcile(
        [row("pos_products", "products", "pos.products", 495)],  # counts EQUAL
        {"pos.products": 495},
        keys,
    )
    check("6a equal counts + disjoint keys = skew, not a pass",
          not ex and len(sk) == 1 and sk[0][0] == "pos_products", f"ex={ex} sk={sk}")
    check("6b skew carries both key sets and both sizes",
          sk and sk[0][3:] == (495, 495, {"f-a", "f-b", "f-c"}, {"s-x", "s-y"}), str(sk))

    sk_msg = gia._skew_message(sk, rows_checked=41)
    check("6c skew message names the table, a foreign key, and says the counts agreed",
          "raw_verify_test.products" in sk_msg and "f-a" in sk_msg
          and "matching row COUNT" in sk_msg and "pos.products" in sk_msg, sk_msg)

    # Identical key sets must NOT be skew — this is the steady state.
    ex, miss, sk = gia._reconcile(
        [row("pos_products", "products", "pos.products", 495)],
        {"pos.products": 495},
        {"pos.products": (set(), set(), 495, 495)},
    )
    check("6d identical keys are clean (no false positive on the happy path)",
          not ex and not sk, f"ex={ex} sk={sk}")

    # THE FALSE-POSITIVE THIS RULE EXISTS TO AVOID (found by running the patched
    # task against the real 41-table registry on the test slot, 2026-10-04):
    # all 12 tables whose key sets differed had raw_only EMPTY and src_only
    # holding 1-243 rows — the source simply grew while the run was in flight.
    # Failing on src_only fails EVERY run, which is how a guard gets switched off.
    ex, miss, sk = gia._reconcile(
        [row("pos_transactions", "transactions", "pos.transactions", 86049)],
        {"pos.transactions": 86086},
        {"pos.transactions": (set(), {"n1", "n2"}, 86049, 86086)},
    )
    check("6e' the source growing mid-run is NOT a skew verdict",
          not ex and not sk, f"ex={ex} sk={sk}")

    # ... and the direction that IS a verdict, on the same shape of data.
    ex, miss, sk = gia._reconcile(
        [row("pos_transactions", "transactions", "pos.transactions", 86049)],
        {"pos.transactions": 86049},
        {"pos.transactions": ({"foreign"}, set(), 86049, 86049)},
    )
    check("6f' a raw-only key IS a skew verdict at the same row count",
          len(sk) == 1 and sk[0][0] == "pos_transactions", f"sk={sk}")

    # A shortfall INSIDE tolerance still gets its keys compared: the gate is
    # |delta| <= tolerance, not "delta > 0". 10 rows short of a 495-row source.
    ex, miss, sk = gia._reconcile(
        [row("pos_products", "products", "pos.products", 485)],
        {"pos.products": 495},
        {"pos.products": ({"f-a"}, set(), 485, 485)},
    )
    check("6e a tolerated shortfall is still key-checked",
          not ex and len(sk) == 1, f"ex={ex} sk={sk}")

    # The gate itself. max(2% of source, 50): honest tables are inside it, the
    # reseeded 495-vs-495 case is inside it (that is the point), and a table
    # that is already an obvious excess is NOT re-checked (the count channel
    # owns it, and _compare_keys skips it to avoid paying for a 7M-row pull).
    def gated(raw_n, src_n):
        limit = max(int(src_n * gia.KEY_SKEW_TOLERANCE_FRACTION), gia.KEY_SKEW_TOLERANCE_FLOOR)
        return abs(raw_n - src_n) <= limit

    check("6f gate admits equal counts (the live 495/495 case)", gated(495, 495))
    check("6g gate admits a 1-row shortfall on 495 rows", gated(494, 495))
    check("6h gate admits the measured honest deltas (0-160 rows)",
          all(gated(r, s) for r, s in
              [(4127, 4128), (5499, 5500), (7290, 7380), (45100, 45260),
               (86049, 86069), (109808, 109848)]),
          "measured on the test slot 2026-10-04")
    check("6i gate excludes a table that is already a gross excess",
          not gated(1225500, 86028))
    # The floor does NOT widen the gate, it stops a SMALL source from being
    # judged at a fraction of itself: at source=300 the fraction alone would be
    # 6 rows, and a 195-row gap is not "2% skew" at any reading.
    check("6j a 195-row gap on a 300-row source is outside the gate",
          not gated(495, 300), f"limit={max(int(300 * gia.KEY_SKEW_TOLERANCE_FRACTION), gia.KEY_SKEW_TOLERANCE_FLOOR)}")
    # ... and what it does buy: on a 4-row source the fraction alone is 0, so
    # without the floor nothing small could ever be key-checked.
    check("6k the floor admits the tiny tables a percentage cannot",
          gated(4, 4) and gated(11, 11) and gated(20, 4),
          f"limit on a 4-row source = {max(int(4 * gia.KEY_SKEW_TOLERANCE_FRACTION), gia.KEY_SKEW_TOLERANCE_FLOOR)}")

    # ------------------------------------------------------------------
    # 7. t_fff49913 Gap 2 — `missing` must not mask `excess`
    # ------------------------------------------------------------------
    # The live run manual__tc_wm_20261004T111537Z: 6 unreadable inv.* relations
    # and FIVE excess tables, of which the old code reported none. Replayed at
    # the measured counts.
    live_rows = [
        row("pos_price_history", "price_history", "pos.price_history", 70545),
        row("pos_transactions", "transactions", "pos.transactions", 1225500),
        row("pos_transaction_items", "transaction_items", "pos.transaction_items", 7041183),
        row("pos_returns", "returns", "pos.returns", 118400),
        row("pos_return_items", "return_items", "pos.return_items", 173952),
        row("inv_products", "inv_products", "inv.products", 495),
        row("inv_stock_levels", "inv_stock_levels", "inv.stock_levels", 1485),
    ]
    live_src = {
        "pos.price_history": 7205, "pos.transactions": 86028,
        "pos.transaction_items": 422821, "pos.returns": 2124,
        "pos.return_items": 3107,
    }
    ex, miss, sk = gia._reconcile(live_rows, live_src)
    check("7a all five excess tables found while relations are unreadable",
          len(ex) == 5, f"{len(ex)} excess: {[e[0] for e in ex]}")
    check("7b both unreadable relations reported alongside them",
          sorted(set(miss)) == ["inv.products", "inv.stock_levels"], str(miss))

    combined = gia._combined_message(ex, sk, miss, {}, rows_checked=41)
    check("7c ONE message carries the excess detail", "5 of 41 table(s)" in combined, combined)
    check("7d the 14.2x transactions ratio is in the message (was never reported)",
          "14.2x" in combined and "pos.transactions" in combined, combined)
    check("7e the 56.0x return_items ratio is in the message",
          "56.0x" in combined, combined)
    check("7f the contract break is still reported", "contract broken" in combined
          and "inv.products" in combined, combined)
    check("7g the message warns that missing BLINDS the other channels",
          "blind" in combined.lower(), combined)
    # The old ordering raised `missing` and never reached excess — prove the new
    # message is a strict superset of both single-channel messages.
    check("7h combined contains the excess message verbatim",
          gia._excess_message(ex, 41) in combined, combined)
    check("7i combined contains the missing message verbatim",
          gia._missing_message(miss, {}, 41) in combined, combined)
    # skew leads: it is the one that silently corrupts everything downstream.
    # The order phrases must be UNAMBIGUOUS — both the skew and the excess
    # message open "raw tables hold rows...", so matching on that prefix would
    # find index 0 in either case and prove nothing.
    both = gia._combined_message(
        ex, [("pos_products", "raw_pos.products", "pos.products", 495, 495,
              {"f-a"}, set())],
        miss, {}, 41,
    )
    check("7j skew is reported FIRST, before excess and missing",
          both.index("at a matching row COUNT")
          < both.index("not in the source (5 of 41")
          < both.index("contract broken"), both)

    check("7k a clean run produces no message at all",
          gia._combined_message([], [], [], {}, 41) == "", "empty")

    # ------------------------------------------------------------------
    # 5. end-to-end against the live source
    # ------------------------------------------------------------------
    source_counts, source_errors = gia._source_counts(["hr.locations"])
    source_n = source_counts["hr.locations"]
    check("5a live source reachable", not source_errors and source_n > 0,
          f"hr.locations={source_n} errors={source_errors}")

    gia.TABLE_CONFIGS = [
        ("hr_locations", "/grocery/hr/locations", SCHEMA, "locations", "location_id",
         "full", None, None, None)
    ]
    gia.SOURCE_RELATIONS = {"hr_locations": "hr.locations"}

    psql(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
    psql(f'CREATE SCHEMA "{SCHEMA}"')
    psql(f'CREATE TABLE "{SCHEMA}"."locations" ("location_id" TEXT, '
         f'"_sdc_extracted_at" TEXT, "_sdc_batched_at" TEXT, "_sdc_deleted_at" TEXT, '
         f'PRIMARY KEY ("location_id"))')
    # The source's REAL keys, not synthetic ones (t_fff49913). This fixture used
    # to insert 'loc-1'..'loc-N' and pass on the row COUNT alone; with the key
    # comparison live that is exactly the generation skew it must now catch, so a
    # faithful load has to be faithful in its keys too. `::text` mirrors what the
    # ingest does — the API serialises the uuid and the raw column is TEXT.
    src_conn = psycopg2.connect(**gia.VERISIM_DB)
    with src_conn.cursor() as cur:
        cur.execute("SELECT location_id::text FROM hr.locations ORDER BY location_id")
        real_keys = [r[0] for r in cur.fetchall()]
    src_conn.close()
    check("5a' source keys are read as text", all(k and len(k) == 36 for k in real_keys),
          f"{len(real_keys)} keys, e.g. {real_keys[:1]}")
    for k in real_keys:
        psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) VALUES (\'{k}\')')

    passed = True
    try:
        gia.verify_raw_vs_source()
    except Exception as e:
        passed = False
        print("  unexpected:", e)
    check("5b matching raw/source passes the invariant", passed)

    psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) VALUES (\'loc-extra\')')
    raised5 = None
    try:
        gia.verify_raw_vs_source()
    except RuntimeError as e:
        raised5 = str(e)
    check("5c one excess row fails the invariant",
          raised5 is not None and f"{SCHEMA}.locations" in raised5,
          raised5 or "no raise")

    psql(f'DELETE FROM "{SCHEMA}"."locations" WHERE location_id = \'loc-extra\'')

    # ------------------------------------------------------------------
    # 5e/5f t_fff49913 END-TO-END: the row counts are EQUAL and the keys are
    # not. The invariant used to pass this with "ok — no raw table exceeds its
    # source relation". This is the live raw_pos.products case (495 vs 495, zero
    # shared product_id) reproduced on a table whose size is known.
    # ------------------------------------------------------------------
    psql(f'DELETE FROM "{SCHEMA}"."locations"')
    n_raw = len(real_keys)
    # Same row count, keys that are valid uuids but NOT the source's — the
    # generation-skew signature. 'f' prefix guarantees no collision with a real
    # key, and lpad(12) makes each one a well-formed 36-char uuid so the
    # comparison fails on CONTENT rather than on a malformed key.
    psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) '
         f"SELECT 'ffffffff-ffff-ffff-ffff-' || lpad(g::text, 12, '0') "
         f"FROM generate_series(1, {n_raw}) g")
    same_n = psql(f'SELECT COUNT(*) FROM "{SCHEMA}"."locations"', fetch=True)[0][0]
    check("5e skew fixture holds the SAME row count as the source",
          same_n == n_raw, f"raw={same_n} source={n_raw}")

    raised_skew = None
    try:
        gia.verify_raw_vs_source()
    except RuntimeError as e:
        raised_skew = str(e)
    check("5f equal counts + foreign keys FAILS the invariant (the gap-1 case)",
          raised_skew is not None, "no raise — the count check passed it")
    check("5g the skew message names the table and says the counts agreed",
          raised_skew is not None and f"{SCHEMA}.locations" in raised_skew
          and "matching row COUNT" in raised_skew, raised_skew or "no raise")
    check("5h the skew message names a key an operator can paste into a WHERE",
          raised_skew is not None
          and any(k in raised_skew for k in real_keys[:3] + ["ffffffff"]),
          raised_skew or "no raise")

    psql(f'DELETE FROM "{SCHEMA}"."locations"')
    for k in real_keys:
        psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) VALUES (\'{k}\')')
    recovered = True
    try:
        gia.verify_raw_vs_source()
    except Exception as e:
        recovered = False
        print("  unexpected:", e)
    check("5i restoring the source's own keys clears the skew verdict", recovered)

    # a mapping pointing at a relation the source does not have is a contract
    # break, and must read as one instead of bubbling a psycopg2 error
    gia.SOURCE_RELATIONS = {"hr_locations": "pos.no_such_table"}
    raised6 = None
    try:
        gia.verify_raw_vs_source()
    except RuntimeError as e:
        raised6 = str(e)
    check("5d relation missing from the source is a named contract break",
          raised6 is not None and "pos.no_such_table" in raised6
          and "contract broken" in raised6,
          raised6 or "no raise")

    psql(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')

    # ------------------------------------------------------------------
    # 9. t_17137bf4 RUN STATE — a failed load must not leave the DAG run green
    #
    # `verify_raw_vs_source` is the only leaf and carries trigger_rule=all_done,
    # and Airflow 3.3.0 derives a run's terminal state from its leaf task
    # instances ONLY. So when a sibling fails, `all_done` still runs this task,
    # its own checks pass (a shortfall is not its failure condition), and the run
    # reports `success` over a short table. Measured on CT107 2026-10-25
    # (manual__2026-10-25T21:01:59.854076+00:00: 1 failed + 6 upstream_failed,
    # dag_run.state = success, raw_inv.dsd_deliveries 46/52).
    #
    # This section pins the guard that closes it. The `all_done` property itself
    # is pinned structurally in test_load_order.py 7a/7b, because it is a DAG
    # attribute, not a behaviour of this callable.
    # ------------------------------------------------------------------
    class _FakeTI:
        def __init__(self, task_id, state):
            self.task_id = task_id
            self.state = state

    class _FakeDagRun:
        """Just enough DagRun for the guard: run_id + get_task_instances()."""

        run_id = "manual__probe_t_17137bf4"

        def __init__(self, tis):
            self._tis = tis

        def get_task_instances(self):
            return list(self._tis)

    # 9a: the direct-callable escape hatch. Every real execution context carries a
    # dag_run; the rest of this suite calls the callable with no context at all, so
    # "no dag_run" has to stay a non-fatal, loud warning rather than a raise.
    no_ctx = gia._run_task_failures({}, gia._VERIFY_TASK_ID)
    check("9a no dag_run in the context is tolerated (direct call, not a task run)",
          no_ctx == [], str(no_ctx))

    # 9b: the shape measured on CT107 — one task failed, six upstream_failed, the
    # rest success. The guard names the failures and nothing else, and never its
    # own (running) task instance.
    failures = gia._run_task_failures(
        {"dag_run": _FakeDagRun([
            _FakeTI("ingest_inv.inv_dsd_delivery_items", "failed"),
            _FakeTI("ingest_inv.inv_dsd_deliveries", "upstream_failed"),
            _FakeTI("ingest_inv.inv_short_ship_events", "success"),
            _FakeTI("ingest_inv.inv_supplier_credit_memos", "success"),
            _FakeTI(gia._VERIFY_TASK_ID, "running"),
        ])},
        gia._VERIFY_TASK_ID,
    )
    check("9b the guard names failed and upstream_failed tasks, and not itself",
          failures == [("ingest_inv.inv_dsd_deliveries", "upstream_failed"),
                       ("ingest_inv.inv_dsd_delivery_items", "failed")],
          str(failures))

    # 9c: the state arrives as Airflow's TaskInstanceState enum, whose str() is not
    # the bare value on 3.3 — the same trap test_freshness_history.py hits on
    # trigger_rule. Compare on the value, or the guard silently sees nothing.
    from airflow.utils.state import TaskInstanceState
    enum_failures = gia._run_task_failures(
        {"dag_run": _FakeDagRun([_FakeTI("ingest_pos.pos_transactions",
                                         TaskInstanceState.FAILED)])},
        gia._VERIFY_TASK_ID,
    )
    check("9c TaskInstanceState.FAILED is recognised (state enum, not a string)",
          enum_failures == [("ingest_pos.pos_transactions", "failed")],
          f"{enum_failures} — state normalised via .value")

    # 9d: a run whose task instances cannot be read must FAIL CLOSED. "I could not
    # check" is not "everything was fine", and this is the one arm where a silent
    # return would recreate the very bug (a green run knowing nothing).
    class _BrokenDagRun:
        run_id = "manual__probe_unreadable"

        def get_task_instances(self):
            raise RuntimeError("connection already closed")

    broken = None
    try:
        gia._run_task_failures({"dag_run": _BrokenDagRun()}, gia._VERIFY_TASK_ID)
    except RuntimeError as e:
        broken = str(e)
    check("9d an unreadable task-instance list fails closed, naming the run",
          broken is not None and "cannot read the task instances" in broken
          and "manual__probe_unreadable" in broken, broken or "no raise")

    # 9e-9g: end-to-end through the callable. `raw` and the source MATCH, so every
    # data channel passes — the run is failed by the load alone. This is exactly
    # the CT107 shape (a short/absent table, green reconciliation).
    psql(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
    psql(f'CREATE SCHEMA "{SCHEMA}"')
    psql(f'CREATE TABLE "{SCHEMA}"."locations" ("location_id" TEXT, '
         f'"synthetic" TEXT, '
         f'PRIMARY KEY ("location_id"))')
    src_conn = psycopg2.connect(**gia.VERISIM_DB)
    with src_conn.cursor() as cur:
        cur.execute("SELECT location_id::text FROM hr.locations ORDER BY location_id")
        keys9 = [r[0] for r in cur.fetchall()]
    src_conn.close()
    for k in keys9:
        psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) VALUES (\'{k}\')')

    gia.TABLE_CONFIGS = [
        ("hr_locations", "/grocery/hr/locations", SCHEMA, "locations", "location_id",
         "full", None, None, None)
    ]
    gia.SOURCE_RELATIONS = {"hr_locations": "hr.locations"}

    def _probe(tis):
        try:
            gia.verify_raw_vs_source(dag_run=_FakeDagRun(tis), ti=None)
            return None
        except RuntimeError as e:
            return str(e)

    clean = _probe([_FakeTI("hr_locations", "success"),
                    _FakeTI(gia._VERIFY_TASK_ID, "running")])
    check("9e all-siblings-success is unchanged: the clean path still passes",
          clean is None, clean or "no raise")

    one_failed = _probe([_FakeTI("ingest_inv.inv_dsd_delivery_items", "failed"),
                         _FakeTI("ingest_inv.inv_dsd_deliveries", "upstream_failed"),
                         _FakeTI("hr_locations", "success"),
                         _FakeTI(gia._VERIFY_TASK_ID, "running")])
    check("9f a failed sibling fails the leaf even though every data check passed",
          one_failed is not None
          and "ingest_inv.inv_dsd_delivery_items" in one_failed
          and "FAILED" in one_failed, one_failed or "no raise")
    check("9g the failure says the run failed by the load, not the reconciliation",
          one_failed is not None and "failed by the load" in one_failed,
          one_failed or "no raise")

    # 9h: a task whose route HAS a registry entry gets its `raw` counts attached, so
    # the message carries evidence (`raw_verify_test.locations 4/4`) and not just a
    # task name. The fixture matches the source, so this is the "load left the table
    # short" reading an operator needs at 3am.
    with_evidence = _probe([_FakeTI("ingest_hr.hr_locations", "failed"),
                            _FakeTI(gia._VERIFY_TASK_ID, "running")])
    check("9h the run-state channel carries the table evidence (raw rows / source rows) "
          "for the tables it names",
          with_evidence is not None and f"{SCHEMA}.locations {len(keys9)}/{len(keys9)}"
          in with_evidence, with_evidence or "no raise")

    # 9i: both channels in ONE message. An excess row (a real data finding) plus a
    # failed sibling must not mask each other — the class t_fff49913 fixed for the
    # data channels, applied to the new one.
    psql(f'INSERT INTO "{SCHEMA}"."locations" (location_id) VALUES (\'loc-extra\')')
    both = _probe([_FakeTI("ingest_inv.inv_dsd_delivery_items", "failed"),
                   _FakeTI(gia._VERIFY_TASK_ID, "running")])
    check("9i a failed load AND an excess row are reported in the same failure",
          both is not None and "ingest_inv.inv_dsd_delivery_items" in both
          and f"{SCHEMA}.locations" in both
          and "rows that are not in the source" in both,
          both or "no raise")

    psql(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')

    # 9j: THE PRODUCTION SHAPE. A task's execution context carries the task SDK's
    # DagRun (no get_task_instances) and an SDK task instance, whose only sanctioned
    # read is `get_task_states(dag_id=..., run_ids=[...])` -> {run_id: {task_id:
    # state}} — the call ExternalTaskSensor itself makes on Airflow 3. Measured
    # 3.3.0: the ORM is refused inside a task ("Direct database access via the ORM
    # is not allowed in Airflow 3.0"), so this is the shape that must work. The
    # states here are the ENUM, so the normalisation is exercised on this path too.
    class _SdkShapedDagRun:
        def __init__(self, run_id):
            self.run_id = run_id

    class _SdkShapedTI:
        def __init__(self, dag_id, run_id, payload):
            self.dag_id = dag_id
            self.run_id = run_id
            self._payload = payload
            self.calls = []

        def get_task_states(self, dag_id, run_ids):
            self.calls.append((dag_id, run_ids))
            return self._payload

    sdk_ti = _SdkShapedTI(
        "grocery_ingest_api", "manual__probe_sdk",
        {"manual__probe_sdk": {
            "ingest_inv.inv_dsd_delivery_items": TaskInstanceState.FAILED,
            "ingest_inv.inv_dsd_deliveries": TaskInstanceState.UPSTREAM_FAILED,
            "ingest_inv.inv_short_ship_events": TaskInstanceState.SUCCESS,
            gia._VERIFY_TASK_ID: TaskInstanceState.RUNNING,
        }},
    )
    sdk_failures = gia._run_task_failures(
        {"dag_run": _SdkShapedDagRun("manual__probe_sdk"), "ti": sdk_ti},
        gia._VERIFY_TASK_ID,
    )
    check("9j the SDK-shaped context is read through ti.get_task_states(run_ids=[...])",
          sdk_failures == [("ingest_inv.inv_dsd_deliveries", "upstream_failed"),
                           ("ingest_inv.inv_dsd_delivery_items", "failed")]
          and sdk_ti.calls == [("grocery_ingest_api", ["manual__probe_sdk"])],
          f"{sdk_failures} calls={sdk_ti.calls}")

    # 9k: a context offering NEITHER read path must fail closed, not report green.
    class _NoPathTI:
        dag_id = "grocery_ingest_api"
        run_id = "manual__probe_nopath"

    nopath = None
    try:
        gia._run_task_failures(
            {"dag_run": _SdkShapedDagRun("manual__probe_nopath"), "ti": _NoPathTI()},
            gia._VERIFY_TASK_ID,
        )
    except RuntimeError as e:
        nopath = str(e)
    check("9k a context with no way to list its task instances fails closed",
          nopath is not None and "cannot list this run's task instances" in nopath,
          nopath or "no raise")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
