#!/usr/bin/env python3
"""Prove superset/superset_config.py actually ENFORCES CSRF, in the real image.

Runs inside apache/superset:4.1.2 against a throwaway postgres. Nothing on the
slot is touched: the metadata DB used here is created and destroyed by the
caller (test-superset-csrf.sh), and the committed config is mounted read-only.

Why this exists rather than a grep for `WTF_CSRF_ENABLED = True`: the flag being
present in a file proves nothing. It is read off the constructed app object, and
then it is proven to change behaviour — an authenticated cookie session with no
token is REJECTED, the same request with the session's real token is accepted,
and the Bearer-JWT automation path stays exempt.

Two traps this deliberately avoids, both of which produce a false PASS:

1. An *unauthenticated* POST to /api/v1/security/login returns 401 from FAB's own
   guard, so CSRF is never reached and the result says nothing. The test
   therefore creates a real admin and logs in through the real browser form,
   because a cookie session is the only thing CSRF protects.

2. The session stores the RAW token; a request must carry the SIGNED value that
   generate_csrf() renders. Sending the raw session value is (correctly) rejected
   as "invalid", which would look like enforcement failing on a good token. So the
   signed value is minted from the session the way the login form does.

The endpoint is enumerated from the app's own url_map rather than hardcoded, so
a version bump cannot silently turn the negative test into a 404.
"""

import re
import sys
import traceback

FAILED = []
PASSES = []


def check(label, ok, detail=""):
    (PASSES if ok else FAILED).append(label)
    print("  %-56s %s" % (label, "PASS" if ok else "FAIL"))
    if detail:
        print("      %s" % detail[:200].replace("\n", " "))


def main():
    from superset.app import create_app

    app = create_app()
    c = app.config

    print("== 1. the flag, read off the live app object (not the file) ==")
    for key, want in (
        ("WTF_CSRF_ENABLED", True),
        ("WTF_CSRF_CHECK_DEFAULT", True),
        ("SESSION_COOKIE_HTTPONLY", True),
        ("SESSION_COOKIE_SAMESITE", "Lax"),
    ):
        check("%s == %r" % (key, want), c.get(key) == want, "got %r" % (c.get(key),))

    methods = c.get("WTF_CSRF_METHODS") or set()
    check("POST is in WTF_CSRF_METHODS", "POST" in methods, "methods=%r" % (methods,))

    # A handler that is registered but does not reject is the failure mode this
    # test exists to catch, so confirm the CSRF hook is actually installed.
    hooks = [
        fn
        for fns in (app.before_request_funcs or {}).get(None, [])
        for fn in [fns]
        if "csrf" in (getattr(fn, "__qualname__", "") or "").lower()
    ]
    check("a CSRF before_request hook is registered", bool(hooks),
          "%d hook(s)" % len(hooks))

    print("\n== 2. create a real admin in the throwaway DB ==")
    ctx = app.app_context()
    ctx.push()
    sm = app.appbuilder.sm
    if sm.find_user(username="proofadmin") is None:
        sm.add_register_user(
            username="proofadmin",
            first_name="Proof",
            last_name="Admin",
            email="proof@example.invalid",
            password="proofpass123",
        )
        # add_user's signature in this FAB build is
        # (username, first_name, last_name, email, role, password).
        admin_role = sm.find_role("Admin")
        sm.add_user(
            username="proofadmin",
            first_name="Proof",
            last_name="Admin",
            email="proof@example.invalid",
            role=admin_role,
            password="proofpass123",
        )
        print("  created proofadmin (role=%s)" % admin_role)
    else:
        print("  proofadmin already present")

    client = app.test_client()

    print("\n== 3. log in through the real browser form (session cookie) ==")
    page = client.get("/login/")
    m = re.search(r'name="csrf_token"[^>]*value="([^"]+)"', page.get_data(as_text=True))
    r = client.post(
        "/login/",
        data={
            "csrf_token": m.group(1) if m else "",
            "username": "proofadmin",
            "password": "proofpass123",
        },
    )
    print("  POST /login/ -> HTTP %s" % r.status_code)
    with client.session_transaction() as sess:
        # Flask-Login uses _user_id in this FAB build.
        user_id = sess.get("_user_id") or sess.get("user_id")
        raw_token = sess.get("csrf_token")
    print("  session user_id=%r raw_token_present=%s" % (user_id, bool(raw_token)))
    if not user_id:
        check("authenticated session established", False,
              "login produced no session -- cookie CSRF cannot be tested")
        return 1
    check("authenticated session established", True)

    print("\n== 4. THE NEGATIVE TEST: tokenless state-changing request ==")
    # Enumerate a real state-changing endpoint. A 404 would mean the request never
    # reached the CSRF check, which would make the test pass for the wrong reason.
    delete_targets = sorted(
        str(r.rule)
        for r in app.url_map.iter_rules()
        if "DELETE" in (r.methods or set()) and "/dataset/" in str(r.rule)
    )
    if not delete_targets:
        check("a state-changing endpoint to test against", False,
              "no DELETE /dataset rule in the url_map")
        return 1
    url = delete_targets[0].replace("<int:pk>", "999999").replace("<pk>", "999999")
    print("  target: %s  (from %s)" % (url, delete_targets[0]))

    def call(headers=None, label="", want_reject=True):
        rr = client.open(url, method="DELETE", json={}, headers=headers or {})
        body = (rr.get_data(as_text=True) or "").replace("\n", " ")
        rejected = rr.status_code == 400 and "csrf" in body.lower()
        print("  %-56s HTTP %s" % (label, rr.status_code))
        print("      %s" % body[:150])
        if want_reject:
            check(label, rejected, "expected 400 mentioning csrf")
        else:
            check(label, not rejected, "CSRF must not reject a valid request")
        return rr

    call({}, "(1) authed cookie session, NO token  [MUST 400]")
    call({"X-CSRFToken": "obviously-not-the-token"},
         "(2) authed session, WRONG token         [MUST 400]")

    print("\n== 5. THE POSITIVE PATH: the session's real token is accepted ==")
    # /api/v1/security/csrf_token/ requires a JWT (403 for a cookie session), so
    # mint the signed token from the session the way the login form renders it.
    from flask import session as flask_session
    from flask_wtf.csrf import generate_csrf

    signed = None
    if raw_token:
        with app.test_request_context():
            flask_session["csrf_token"] = raw_token
            signed = generate_csrf()
    print("  signed token minted: %s" % bool(signed))
    if signed:
        call({"X-CSRFToken": signed},
             "(3) authed session, VALID token       [MUST pass]",
             want_reject=False)
    else:
        check("valid token path", False, "could not mint a signed token")

    print("\n== 6. the Bearer-JWT automation path stays exempt ==")
    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln"
    rr = client.open(url, method="DELETE", json={},
                     headers={"Authorization": "Bearer " + jwt})
    check("(4) Bearer JWT exempt from CSRF", rr.status_code != 400,
          "HTTP %s -- must not be a 400 csrf rejection" % rr.status_code)

    print("\n== verdict ==")
    print("  %d passed, %d failed" % (len(PASSES), len(FAILED)))
    if FAILED:
        print("  FAILED: %s" % ", ".join(FAILED))
        return 1
    print("  CSRF is enforced on cookie sessions, the Bearer-JWT automation path")
    print("  is exempt, and a valid token is accepted.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(3)
