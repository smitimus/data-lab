#!/usr/bin/env python3
"""
check_profile_credential.py — no tracked dbt profile may carry the EDW
credential either
================================================================================
WHY THIS EXISTS (t_e80cce98, round 3; widened in t_bca11a62)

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

WHY IT SCANS A GLOB AND NOT A PATH (t_bca11a62)

The first version hardcoded `airflow/dbt/profiles.yml`. At main 179516a that
reported `PASS 2 password line(s)` while `dbt-docs/profiles.yml:9` carried
`password: "{{ env_var('POSTGRES_PASSWORD', 'postgres') }}"` — the published
fallback, in the same tree, one directory over, and **working** on any slot whose
EDW role still uses `postgres` (dev/106 did: with that file as the profiles dir
and `POSTGRES_PASSWORD` unset, `dbt debug` connected, rc=0). A guard that only
sees the file it was written for is how the same defect class survived its own
fix. So: every `profiles.yml` under the root, no list to keep in sync.

WHAT IT FLAGS

  profile-password-literal   any `password:` value that is not exactly
                             `{{ env_var('POSTGRES_PASSWORD', '') }}` (or the
                             no-default form). An `env_var` with a NON-empty
                             default is the same defect spelled as a fallback.

`#` comments and blank lines are ignored; the check is line-based on purpose, so
the finding can name `file:line` and so it needs no yaml module (the guards run on
a plain python, like the sibling engine).

SCOPE

  <tree>/**/profiles.yml, `<tree>` = the root this script lives in, or `--root`.
  Skipped, because they are not the published contract: .git, dependency and
  artifact directories (dbt_packages, node_modules, target, logs, __pycache__,
  .venv, .meltano) and the gitignored agent scratch copies (`_base_*`,
  `_parse_*`, `_staging_*`, `_t_<8hex>` — a stale copy on a slot would redden the
  guard over a file that is never published, and a guard that cries wolf is a
  guard that gets switched off).

  A tree with no `profiles.yml`, or with files but no `password:` line at all, is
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

PROFILE_NAME = "profiles.yml"

# See SCOPE. Directory names, compared per path component.
_SKIP_DIRS = {
    ".git", "__pycache__", "dbt_packages", "node_modules", "target", "logs",
    ".venv", "venv", ".meltano",
}
# The gitignored agent scratch trees (see .gitignore): a copy of the dbt tree,
# profiles.yml included.
_SKIP_PREFIXES = ("_base_", "_parse_", "_staging_", "_t_")

# The only accepted value: env_var POSTGRES_PASSWORD, with no default or an empty
# one. Anything else — a literal, a different variable, a published fallback — is
# a finding.
_OK = re.compile(
    r"""^\{\{\s*env_var\(\s*['"]POSTGRES_PASSWORD['"]"""
    r"""\s*(?:,\s*['"]\s*['"]\s*)?\)\s*\}\}$"""
)


def _skip(rel: Path) -> bool:
    for part in rel.parts[:-1]:  # the file itself is profiles.yml, never skipped
        if part in _SKIP_DIRS or part.startswith(_SKIP_PREFIXES):
            return True
    return False


def profile_files(root: Path) -> list[Path]:
    """Every profiles.yml under root that is part of the published tree."""
    return sorted(
        (p for p in root.rglob(PROFILE_NAME) if p.is_file() and not _skip(p.relative_to(root))),
        key=lambda p: str(p.relative_to(root)),
    )


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument("--root")
    args, rest = ap.parse_known_args(argv)
    if rest:
        print(f"check_profile_credential: unknown argument: {rest[0]}", file=sys.stderr)
        return 2

    root = Path(args.root).resolve() if args.root else Path(__file__).resolve().parents[2]
    paths = profile_files(root)
    if not paths:
        print(f"check_profile_credential: no {PROFILE_NAME} under {root} — nothing to scan",
              file=sys.stderr)
        return 2

    findings = []
    per_file: list[tuple[str, int]] = []
    seen = 0
    for path in paths:
        rel = path.relative_to(root)
        count = 0
        for n, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            line = raw.split("#", 1)[0].rstrip()
            m = re.match(r"^\s*password\s*:\s*(.*)$", line)
            if not m:
                continue
            count += 1
            seen += 1
            value = m.group(1).strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            if _OK.match(value.strip()):
                continue
            findings.append(
                f"{rel}:{n}: profile-password-literal: the EDW password is "
                f"{value.strip()!r}; the tracked profile must carry only "
                "\"{{ env_var('POSTGRES_PASSWORD', '') }}\" so one source (global.env) "
                "supplies it (t_e80cce98)")
        if count:
            per_file.append((rel.as_posix(), count))
    if not seen:
        names = ", ".join(p.relative_to(root).as_posix() for p in paths)
        print(f"check_profile_credential: {names} have no `password:` line — nothing to "
              "scan, refusing to report a pass", file=sys.stderr)
        return 2

    for f in findings:
        print(f)
    scope = ", ".join(f"{rel} ({n})" for rel, n in per_file)
    if findings:
        print(f"check_profile_credential: {seen} password line(s) in "
              f"{len(per_file)} file(s), {len(findings)} finding(s)")
        return 1
    print(f"check_profile_credential: PASS {seen} password line(s) in "
          f"{len(per_file)} file(s) are env_var-driven: {scope}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
