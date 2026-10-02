#!/usr/bin/env python3
"""Render a runnable copy of the committed superset config for the CSRF proof.

Why: superset/superset_config.py points SQLALCHEMY_DATABASE_URI at postgres with
`sslmode=verify-full&sslrootcert=/etc/pg/tls/ca.crt` (t_2cecee9b). That is correct
on the real stack, where postgres has TLS on, and it is not what CSRF enforcement
depends on. The throwaway postgres used by test-superset-csrf.sh has no server
certificate, so app init fails before any CSRF code runs — which would make the
proof vacuous rather than proving anything.

So this strips ONLY the TLS query params. To stop that shortcut from quietly
neutering the test, it asserts that every CSRF-relevant line is byte-identical
before and after, and that WTF_CSRF_ENABLED is True. If either check fails it
exits non-zero rather than producing a config.

Usage:
    PROOF_SRC=<committed.py> PROOF_DST=<rendered.py> python3 prove_superset_csrf_config.py
"""

import os
import re
import sys

SRC = os.environ.get("PROOF_SRC") or sys.argv[1]
DST = os.environ.get("PROOF_DST") or sys.argv[2]

# Lines that decide whether CSRF is enforced. None of these may change.
MARKERS = ("WTF_CSRF_ENABLED", "CSRFProtect", "def _protect", "SESSION_COOKIE")


def csrf_lines(text):
    return [ln for ln in text.splitlines() if any(m in ln for m in MARKERS)]


src = open(SRC).read()
patched, removed = re.subn(r"\?sslmode=[^\"')]*", "", src)
if removed == 0:
    print("  NOTE: no sslmode= found; using the file unchanged")

before, after = csrf_lines(src), csrf_lines(patched)
if before != after:
    print("  FAIL: stripping TLS altered CSRF-relevant lines; proof would be void")
    for b, a in zip(before, after):
        if b != a:
            print("    was: %s" % b)
            print("    now: %s" % a)
    sys.exit(4)

if not any("WTF_CSRF_ENABLED = True" in ln for ln in after):
    print("  FAIL: 'WTF_CSRF_ENABLED = True' absent; refusing to claim a pass")
    sys.exit(4)

with open(DST, "w") as fh:
    fh.write(patched)
print("  CSRF-relevant lines unchanged by the TLS strip: %d line(s)" % len(after))
print("  wrote %s (sslmode occurrences removed: %d)" % (DST, removed))
