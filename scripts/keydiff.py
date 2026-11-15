#!/usr/bin/env python3
"""Per-key sha256 diff between a slot's live global.env and a refresh snapshot.

Read-only. Usage: keydiff.py <snapshot> [key ...]
Prints key, both 12-char sha256 prefixes and SAME/DIFFERENT -- never a value.
"""
import hashlib
import sys

snap_path = sys.argv[1]
want = sys.argv[2:]
sha = lambda s: hashlib.sha256(s.encode()).hexdigest()[:12]


def load(p):
    d = {}
    for raw in open(p):
        ln = raw.strip()
        if not ln or ln.startswith("#") or "=" not in ln:
            continue
        k, v = ln.split("=", 1)
        d[k.strip()] = v.strip()
    return d


live = load("/opt/data-lab/global.env")
snap = load(snap_path)
keys = want or sorted(set(live) | set(snap))
for k in keys:
    a, b = snap.get(k), live.get(k)
    if a is None:
        print("%-24s NOT-IN-SNAPSHOT" % k)
    elif b is None:
        print("%-24s ABSENT-LIVE snap=%s" % (k, sha(a)))
    else:
        print("%-24s snap=%s live=%s %s" % (k, sha(a), sha(b),
                                            "SAME" if a == b else "DIFFERENT"))
print("snap_keys=%d live_keys=%d" % (len(snap), len(live)))