#!/usr/bin/env python3
"""
Bulk-adopt all compose stacks into Dockhand.
Run after first start: python3 adopt.py [--password PASSWORD]

Credentials come from the environment (DOCKHAND_USERNAME / DOCKHAND_PASSWORD) and
fall back to the flags; the flags fall back to "admin" because Dockhand ships
with auth DISABLED on this stack, so there is usually nothing to authenticate
with at all. That fallback is a default for a service with no admin credential
to leak — not a published secret. Dockhand is a different card's subject
(t_a5d61edf / H6); what matters here is that nothing here is a silent
overridable-only path (t_29683062 fixed that shape in cloudbeaver).

Since t_8bfb10c8's review round, setup.sh passes the ENVIRONMENT's values
through instead of hardcoding the literal in front of them, so a host that has
turned Dockhand's auth on is not driven onto the pair the installer used to
print. The installer banner and README no longer advertise `admin / admin`
either; the app's own no-auth default is the only place that string still sits.
"""

import argparse
import json
import os
import sys
import urllib.request
import urllib.error

DOCKHAND_URL = "http://localhost:3000"
SCAN_DIRS = [os.environ.get("STACKS", "/opt/stacks"), "/opt/server", "/opt/dockge"]


def find_stacks():
    stacks = []
    for base in SCAN_DIRS:
        if not os.path.isdir(base):
            continue
        for entry in sorted(os.listdir(base)):
            compose = os.path.join(base, entry, "compose.yaml")
            if os.path.isfile(compose):
                stacks.append({"name": entry, "composePath": compose})
    return stacks


def request(method, path, data=None, headers=None):
    url = DOCKHAND_URL + path
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Content-Type", "application/json")
    if headers:
        for k, v in headers.items():
            req.add_header(k, v)
    with urllib.request.urlopen(req) as resp:
        return resp.read().decode(), dict(resp.headers)


def main():
    # Env first, then flags: adopt.py is called by install.sh without credentials
    # on a stack where Dockhand's auth is off, and by a human who may have set
    # DOCKHAND_PASSWORD in the environment. Flags last so an explicit
    # --password on the command line still wins over the environment.
    parser = argparse.ArgumentParser()
    parser.add_argument("--password",
                        default=os.environ.get("DOCKHAND_PASSWORD", "admin"))
    parser.add_argument("--username",
                        default=os.environ.get("DOCKHAND_USERNAME", "admin"))
    args = parser.parse_args()

    # Login (optional — Dockhand may have auth disabled)
    cookie = None
    print(f"Logging in to {DOCKHAND_URL} as {args.username}...")
    try:
        body, headers = request(
            "POST", "/api/auth/login",
            {"username": args.username, "password": args.password},
        )
        for header, value in headers.items():
            if header.lower() == "set-cookie":
                cookie = value.split(";")[0]
                break
        if cookie:
            print("Authenticated.")
        else:
            print("Login returned no cookie — proceeding without auth.")
    except urllib.error.HTTPError as e:
        body = e.read()
        if e.code == 400 and b"not enabled" in body:
            print("Auth not enabled — proceeding without login.")
        else:
            print(f"ERROR: Login failed ({e.code}) — check credentials")
            sys.exit(1)
    except urllib.error.URLError as e:
        print(f"ERROR: Could not connect to Dockhand — {e}")
        sys.exit(1)

    # Ensure an environment exists; create "local" if none do
    auth_headers = {"Cookie": cookie} if cookie else None
    body, _ = request("GET", "/api/environments", headers=auth_headers)
    envs = json.loads(body)
    if envs:
        env_id = envs[0]["id"]
        print(f"Using existing environment: {envs[0]['name']} (id={env_id})")
    else:
        print("No environments found — creating 'local'...")
        body, _ = request("POST", "/api/environments",
                          {"name": "local"}, headers=auth_headers)
        env_id = json.loads(body)["id"]
        print(f"Created environment id={env_id}")

    # Discover stacks
    stacks = find_stacks()
    print(f"Found {len(stacks)} stacks:")
    for s in stacks:
        print(f"  {s['name']:35s}  {s['composePath']}")

    # Adopt
    print("\nAdopting stacks...")
    payload = {"stacks": stacks, "environmentId": env_id}
    try:
        body, _ = request(
            "POST", "/api/stacks/adopt", payload,
            headers=auth_headers,
        )
    except urllib.error.HTTPError as e:
        print(f"ERROR: Adopt request failed ({e.code}): {e.read().decode()}")
        sys.exit(1)

    result = json.loads(body)
    adopted = result.get("adopted", [])
    failed = result.get("failed", [])
    print(f"\nAdopted: {len(adopted)}  Failed: {len(failed)}")
    if failed:
        print("Failed stacks:")
        for f in failed:
            print(f"  {f}")
    else:
        print("All stacks adopted successfully.")


if __name__ == "__main__":
    main()
