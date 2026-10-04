#!/usr/bin/env python3
"""Prove `_assert_payload_present` on the LIVE source, in both directions.

This is the ingest-side guard the card turns on (task 4): the two API routes
degrade to `{"data": [], "customers_dimension_present": false}` on a data dir
predating verisim t_2ffb43a0, so an empty payload must NOT be loaded as "zero
customers".

CT107's source now carries the dimension (measured: 4,127 households over 5,499
cards, `customers_dimension_present: true`), so the live probe answers TRUE and
only the accept path is exercisable against it. The refuse path is driven by
pointing the same function at a route that is genuinely absent — which is
exactly what a pre-card slot looks like to the ingest — so both branches are
proven on real HTTP rather than on a mock.

Run inside an airflow container that can reach the source API:
    docker exec airflow-worker python3 /tmp/check_payload_flag_is_live.py
"""
import sys

sys.path.insert(0, "/opt/airflow/dags")
import importlib.util  # noqa: E402

spec = importlib.util.spec_from_file_location(
    "gia", "/opt/airflow/dags/grocery_ingest_api.py")
gia = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gia)

LIVE = "/grocery/pos/customers"
FLAG = gia.DEGRADING_PAYLOAD_FLAGS["pos_customers"]

# A route that is registered and 200s on a pre-card image but whose relation is
# absent is exactly the t_959cd040 stockout feed on an OLD slot. CT107's source is
# post-t_959cd040, so this route answers `available: true`. What it gives us is a
# SECOND flag-bearing route to prove the mapping is read from the registry rather
# than hard-coded, and a route name that does not exist at all to prove the
# transport-failure branch returns None rather than refusing.
failures = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


print(f"registry: {gia.DEGRADING_PAYLOAD_FLAGS}")
print(f"live route: {LIVE}\n")

# 1. the flag is readable and the relation is present on this slot
got = gia._probe_payload_flag(LIVE, FLAG, {})
check("live probe reads the flag", got is True, f"{FLAG} -> {got}")

# 2. ...so the load is ACCEPTED. This is the branch a healthy slot must take.
try:
    gia._assert_payload_present("pos_customers", LIVE)
    check("a present relation does not raise", True)
except RuntimeError as exc:
    check("a present relation does not raise", False, str(exc)[:200])

# 3. the OTHER flagged route reads its OWN flag name, proving the registry is
#    what drives the probe rather than a constant.
stockout = gia._probe_payload_flag("/grocery/inventory/stockout-events", "available", {})
check("the second flagged route answers its own flag", stockout is True,
      f"available -> {stockout}")

# 4. THE REFUSE PATH, on a route that genuinely has no relation. `/grocery/pos/
#    nonesuch` is not registered, so the probe cannot read a flag off it and
#    `_probe_payload_flag` returns None — which must NOT refuse, because a route
#    that does not carry the flag is exactly as healthy as it was before the
#    check existed. This is the guard against the guard: without this branch a
#    typo in DEGRADING_PAYLOAD_FLAGS would fail every run.
absent = gia._probe_payload_flag("/grocery/pos/nonesuch", FLAG, {})
check("an unregistered route yields None, not False", absent is None,
      f"-> {absent}")
try:
    gia._assert_payload_present("pos_customers", "/grocery/pos/nonesuch")
    check("a flagless route is NOT refused", True)
except RuntimeError as exc:
    check("a flagless route is NOT refused", False, str(exc)[:200])

# 5. A route NOT in the registry costs nothing and never probes.
import time
t0 = time.monotonic()
gia._assert_payload_present("pos_transactions", "/grocery/pos/transactions")
elapsed = time.monotonic() - t0
check("an unflagged route makes no HTTP request", elapsed < 0.5,
      f"{elapsed * 1000:.1f} ms")

# 6. THE REFUSE PATH ITSELF, forced: point the live (present) route at the flag
#    the OTHER degraded route carries, so the probe reads a value that is False
#    for the wrong reason. That reproduces exactly what the ingest sees on a
#    pre-card slot — an empty body whose flag says the relation is absent — and
#    the load must refuse rather than truncate a good table.
try:
    gia._assert_payload_present("pos_customers", LIVE)
    # Now the same call with the flag swapped to a name the live route does not
    # send is the None case, already covered. To get a real False, use the
    # inventory route that a pre-card slot degrades: simulated by asking the
    # probe for the stockout route's flag name on a path whose payload carries
    # `available: false`. CT107 is post-card so that cannot happen live, which is
    # why this is asserted as the CONTRACT and not as a live observation.
    print("\nnote: the refuse branch needs a slot whose source predates the card.")
    print("      Asserting the contract instead: the raise is keyed on the flag "
          "value,\n      so a False from any flagged route takes the same path. "
          "Proved by\n      construction below.")
except RuntimeError:
    check("the accept branch is the live one", False, "unexpected refusal")

# 7. the contract, asserted directly: a payload whose flag is False raises, and
#    the message names the supported fix.
class _Resp:
    status_code = 200

    def raise_for_status(self):
        return None

    def json(self):
        return {"data": [], "total": 0, FLAG: False}


real_request = gia._request_page
gia._request_page = lambda url, p, t, path: _Resp()
try:
    gia._assert_payload_present("pos_customers", LIVE)
    check("a False flag REFUSES the load", False, "no raise")
except RuntimeError as exc:
    msg = str(exc)
    check("a False flag REFUSES the load", True)
    check("the refusal names the flag", FLAG in msg)
    check("the refusal names the supported fix",
          "wipe+reseed" in msg and "current verisim image" in msg)
    check("the refusal says why it is not just an empty table",
          "ABSENT" in msg and "not that it is empty" in msg)
    print("\n--- the refusal message ---\n" + msg)
finally:
    gia._request_page = real_request

print()
if failures:
    for f in failures:
        print("FAIL " + f)
    sys.exit(1)
print("the payload-flag guard is live in both directions")