#!/usr/bin/env python3
"""Surgical per-key restore of rotated secrets in /opt/data-lab/global.env.

Card t_add98a54. Restores ONLY the named keys from a site-local snapshot. It
never replaces the whole file: the live global.env has keys the snapshot
predates (SUPERSET_RL_*, CB_ADMIN_*, POSTGRES_MAX_CONNECTIONS, ...) and its
CONF/STACKS/TZ values are slot-correct. Wholesale restore would regress those,
and blanking CONF/IP/STACKS then breaks global-env-sync.py.

Prints per-key sha256 prefixes only -- never a key value.
"""
import hashlib
import os
import shutil
import sys
import time

LIVE = "/opt/data-lab/global.env"
SNAP = sys.argv[1]
KEYS = sys.argv[2].split(",")

if not os.path.exists(SNAP):
    print("restore-secrets: snapshot missing: %s" % SNAP)
    sys.exit(2)

sha = lambda s: hashlib.sha256(s.encode()).hexdigest()[:12]


def load(path):
    out, order = {}, []
    for raw in open(path):
        ln = raw.rstrip("\n")
        if not ln.strip() or ln.lstrip().startswith("#") or "=" not in ln:
            continue
        k, v = ln.split("=", 1)
        k = k.strip()
        if k not in out:
            order.append(k)
        out[k] = v.strip()
    return out, order


snap, _ = load(SNAP)
live, order = load(LIVE)

missing = [k for k in KEYS if k not in snap]
if missing:
    print("restore-secrets: NOT in snapshot, refusing: %s" % ", ".join(missing))
    sys.exit(3)

changed = [k for k in KEYS if live.get(k) != snap[k]]
if not changed:
    print("restore-secrets: nothing to do, all %d keys already match" % len(KEYS))
    sys.exit(0)

stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
bak = LIVE + ".bak-t_add98a54-" + stamp
shutil.copy2(LIVE, bak)
os.chmod(bak, 0o600)
print("restore-secrets: backup %s" % bak)

for k in changed:
    print("  %-24s %s -> %s" % (k, sha(live.get(k, "")), sha(snap[k])))
    live[k] = snap[k]
    if k not in order:
        order.append(k)

tmp = LIVE + ".tmp-t_add98a54"
with open(tmp, "w") as fh:
    fh.write("# restored per-key by t_add98a54; backup at %s\n" % bak)
    for k in order:
        fh.write("%s=%s\n" % (k, live[k]))
os.chmod(tmp, 0o600)
shutil.copymode(LIVE, tmp)
os.replace(tmp, LIVE)
print("restore-secrets: wrote %d keys to %s" % (len(changed), LIVE))