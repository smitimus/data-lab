#!/usr/bin/env python3
"""
check_profile_credential.py — the tracked dbt profile may not carry the EDW
credential either
================================================================================
WHY THIS EXISTS (t_e80cce98, round 3)

`audit_python_credentials.py` scans `*.py`. The credential the python consumers
resolve does not come from python, though — `airflow/dags/tools/edw.py` renders it
out of `airflow/dbt/profiles.yml`, and dbt renders the same file for its own runs.
So a literal in that profile defeats the one-owner contract while every python
file stays clean: the owner would faithfully hand the published literal to every
consumer it has.

Measured, twice:

  * `t_521f96b2` fixed `grocery`'s output in `airflow/dbt/profiles.yml` and left
    python consumers holding the value (that is this card's original finding);
  * the support pipeline (`bba24bf`, `b036b18`) added the `support` output with
    `password: postgres` — the pre-rotation shape, in a tracked file — and
    `support_ingest_api.py` built an `EDW_CONN` dict beside it. The python half
    was caught by the sibling engine; the profile half was not, because nothing
    looked at yaml.

On a slot that rotated `POSTGRES_PASSWORD`, that profile authenticates with
`postgres` and the support dbt project fails at connect — the same symptom as
t_f4bd4e9b, one layer down.

WHAT IT FLAGS

  profile-password-literal   a `password:` value in `airflow/dbt/profiles.yml`
                             that is not exactly
                             `{{ env_var('POSTGRES_PASSWORD', '') }}` (or the
                             no-default form). An `env_var` with a NON-empty
                             default is the same defect spelled as a fallback.

`#` comments and blank lines are ignored; the check is line-based on purpose, so
the finding can name `file:line` and so it needs no yaml module (the guards run on
a plain python, like the sibling engine).

SCOPE

  <tree>/airflow/dbt/profiles.yml, `<tree>` = the root this script lives in, or
  `--root`. A tree with no profile, or a profile with no `password:` line, is
  exit 2 — never a silent pass: "nothing to check" is exactly how a guard goes
  green over the tree it was written for.

usage: python3 check_profile_credential.py [--root <tree>]
exit 0 = every password line is the env_var template, 1 = at least one is not,
      2 = bad usage / nothing scanned
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

REL = Path("airflow") / "dbt" / "profiles.yml"

# The only accepted value: env_var POSTGRES_PASSWORD, with no default or an empty
# one. Anything else — a literal, a different variable, a published fallback — is
# a finding.
_OK = re.compile(
    r"""^\{\{\s*env_var\(\s*['"]POSTGRES_PASSWORD['"]"""
    r"""\s*(?:,\s*['"]\s*['"]\s*)?\)\s*\}\}$"""
)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--root")
    args, rest = ap.parse_known_args(argv)
    if rest:
        print(f"check_profile_credential: unknown argument: {rest[0]}", file=sys.stderr)
        return 2

    root = Path(args.root).resolve() if args.root else Path(__file__).resolve().parents[2]
    path = root / REL
    if not path.is_file():
        print(f"check_profile_credential: no {REL} under {root} — nothing to scan",
              file=sys.stderr)
        return 2

    findings = []
    seen = 0
    for n, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.split("#", 1)[0].rstrip()
        m = re.match(r"^\s*password\s*:\s*(.*)$", line)
        if not m:
            continue
        seen += 1
        value = m.group(1).strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if _OK.match(value.strip()):
            continue
        findings.append(
            f"{REL}:{n}: profile-password-literal: the EDW password is "
            f"{value.strip()!r}; the tracked profile must carry only "
            "\"{{ env_var('POSTGRES_PASSWORD', '') }}\" so one source (global.env) "
            "supplies it (t_e80cce98)")
    if not seen:
        print(f"check_profile_credential: {REL} has no `password:` line — nothing to "
              "scan, refusing to report a pass", file=sys.stderr)
        return 2

    for f in findings:
        print(f)
    if findings:
        print(f"check_profile_credential: {seen} password line(s), "
              f"{len(findings)} finding(s)")
        return 1
    print(f"check_profile_credential: PASS {seen} password line(s) in {REL} are "
          "env_var-driven")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
