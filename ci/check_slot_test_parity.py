#!/usr/bin/env python3
"""
check_slot_test_parity.py — is the dbt test set this slot RUNS the one on main?
===============================================================================

    python3 ci/check_slot_test_parity.py --repo /opt/data-lab --expect-main <sha>
    python3 ci/check_slot_test_parity.py --repo /opt/data-lab          # uses origin/main

Exit 0 = parity: every singular test on main is on this slot's disk.
Exit 1 = a test on main is missing here, so `dbt test` never selects it.
        Every missing path is named.
Exit 2 = the check could not be run. Deliberately DISTINCT from exit 1 and from
        exit 0: a guard that cannot establish what main is must not report the
        same verdict as one that found a problem, or "we could not check" reads
        as "we checked and it was fine".

WHAT IT GUARDS — a guard that is on main and does not run
---------------------------------------------------------
`assert_loyalty_marts_reconcile.sql` was committed on main (a3d614b, t_05fa0b73)
and did not exist on the CT107 slot tree, so `dbt test` on the slot never
selected it. The protection was real and inert: the mart layer could have been
holding a pre-purge generation (68,576 phantom members) with every other band
test green, and nothing on the slot would have said so. Its six invariants
verified 0 breaches by SQL — which is exactly why this had to be a finding
rather than a waiting row count: the layer happened to be right while the
guard that proves it was absent.

THE DRIFT IS STRUCTURAL, NOT AN ACCIDENT
    Deploys land individual FILES and never move HEAD, so the slot's tree falls
    behind main by a whole commit count per deploy while running a mix of
    main's old tests, newly-landed files, and other sessions' untracked work.
    Two guards had already gone inactive this way. `check_manifest_matches_files.py`
    (t_d6becfa5) is the sibling idea one level down — it asks "does the manifest
    describe THIS tree?"; this asks "is THIS tree's test set main's?".

WHY THIS REFUSES RATHER THAN TRUSTS THE SLOT'S OWN REF
------------------------------------------------------
The obvious implementation is `git ls-tree origin/main`. On CT107 that returns
the WRONG ANSWER, and it returns it confidently:

    HEAD        = 54a8520d
    origin/main = 54a8520d     <- the slot's own HEAD
    behind HEAD..origin/main  = 0

The slot cannot reach Gitea (no credentials for the push URL), so its remote
ref never moves, so the tree cannot tell "I am up to date" from "I am 43
commits behind". A ref-equal-to-HEAD comparison is not a weak check, it is a
VACUOUS one — and it is exactly the condition that let this defect hide. So:

  * `--expect-main <sha>` is the authority. The caller states which main it
    believes is current; if the slot cannot resolve that commit it exits 2 and
    says it is behind, rather than silently comparing against something else.
  * With no `--expect-main`, the ref defaults to `origin/main` but is checked
    against HEAD first. ref == HEAD => exit 2, "this comparison cannot detect
    the defect it exists for", which on CT107 is the correct and only verdict.

WHY THE CALLER MUST KNOW MAIN, AND WHY THAT IS CORRECT
    main moves. A slot cannot learn a moving target from inside itself, and the
    only honest source of "what main is right now" is whoever just deployed it.
    That makes the deploy path the caller, not the DAG: this check belongs
    where a sha is known, which is the refresh/land tooling and the release
    gate. Wiring it into `run_marts` would be worse than nothing — the DAG
    cannot supply the sha, so it would exit 2 on every run and be switched off.

CASES (each covered by ci/tests/test_check_slot_test_parity.py)
  1  a slot with main's full test set passes, rc=0
  2  a test on main missing from the slot fails, NAMED (the incident)
  3  a test on the slot that main does not have is reported but does not fail
     — other sessions' untracked work is normal on a live slot and failing on it
     would cry wolf; `--strict-extra` opts into failing on it
  4  the slot's ref pointing at its own HEAD refuses (rc=2), never passes —
     the vacuous case, which is the state CT107 is in
  5  an --expect-main the slot cannot resolve refuses (rc=2), naming the sha
  6  a missing/corrupt repo or project refuses (rc=2)
  7  the check is content-agnostic: it globs the directory, holds no name list
     (the repo-wide rule ci/check_manifest_vs_dag_docs.py 12a/12d enforce)
"""
from __future__ import annotations

import argparse
import glob
import os
import subprocess
import sys

# Refused, printed with the reason. Distinct from "the tree disagrees" so a
# deploy that could not be checked never reads as a deploy that was checked.
UNVERIFIABLE = 2


def git(repo: str, *args: str) -> tuple[int, str]:
    """Run a read-only git command in `repo`. Returns (rc, combined output).

    Read-only by construction: every call site passes ls-tree / rev-parse /
    cat-file. Nothing here writes to the tree or moves a ref — a guard must
    never be the thing that mutates the state it is guarding.
    """
    proc = subprocess.run(
        ("git", "-C", repo) + args,
        capture_output=True, text=True, check=False,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def resolve_commit(repo: str, rev: str) -> tuple[str | None, str]:
    """Resolve `rev` to a full commit sha, or (None, why).

    `rev` may be a sha, a branch, or a remote-tracking ref: the caller is
    whoever knows main, and all three appear in practice.
    """
    rc, out = git(repo, "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}")
    if rc != 0:
        return None, f"cannot resolve {rev} to a commit in this repository"
    return out.strip(), ""


def head_sha(repo: str) -> tuple[str | None, str]:
    rc, out = git(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    if rc != 0:
        return None, "this directory has no HEAD commit (not a checkout?)"
    return out.strip(), ""


def sql_files_under(tests_dir: str) -> dict[str, str]:
    """{relpath_under_tests_dir: abspath} for every .sql in the test dir.

    Globbed from the DIRECTORY, not from a name list and not from the
    manifest: a guard that enumerates the tests it knows about cannot notice a
    test it has never heard of, which is this whole defect.
    """
    found: dict[str, str] = {}
    if not os.path.isdir(tests_dir):
        return found
    for dirpath, _dirs, files in os.walk(tests_dir):
        for fn in sorted(files):
            if fn.endswith(".sql"):
                full = os.path.join(dirpath, fn)
                found[os.path.relpath(full, tests_dir)] = full
    return found


def main_tests(repo: str, tests_rel: str, rev: str) -> tuple[set[str], str]:
    """{basename: repo-relative path} for every .sql under tests_rel at `rev`."""
    rc, out = git(repo, "ls-tree", "-r", "--name-only", rev, "--", tests_rel)
    if rc != 0:
        return set(), f"cannot read {tests_rel} at {rev[:12]}: {out.strip()}"
    paths = set()
    for line in out.splitlines():
        line = line.strip()
        if not line or not line.endswith(".sql"):
            continue
        if os.path.basename(os.path.dirname(line)) != "tests":
            # Only the singular test dir counts. A .sql elsewhere under the
            # project is a model, not a test, and comparing it here would
            # report every model as a missing "test".
            continue
        paths.add(os.path.basename(line))
    return paths, ""


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Assert the slot's singular dbt tests match main's.",
    )
    p.add_argument("--repo", default=os.getcwd(),
                   help="root of the data-lab checkout (default: cwd)")
    p.add_argument("--project", default=None,
                   help="dbt project dir, relative to --repo "
                        "(default: <repo>/airflow/dbt/grocery)")
    p.add_argument("--expect-main", default=None,
                   help="the commit the caller believes origin/main is at. "
                        "The authority for this comparison; if the slot cannot "
                        "resolve it the check refuses rather than guessing.")
    p.add_argument("--strict-extra", action="store_true",
                   help="also fail on tests present here but absent on main "
                        "(off by default: untracked work from other sessions is "
                        "normal on a live slot)")
    p.add_argument("--quiet", action="store_true",
                   help="print only the verdict, not the per-file breakdown")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo = os.path.abspath(args.repo)

    if not os.path.isdir(os.path.join(repo, ".git")) and \
       not os.path.isfile(os.path.join(repo, ".git")):
        print(f"check_slot_test_parity: {repo} is not a git checkout", file=sys.stderr)
        return UNVERIFIABLE

    project = args.project or os.path.join(repo, "airflow", "dbt", "grocery")
    if not os.path.isdir(project):
        print(f"check_slot_test_parity: no dbt project at {project}", file=sys.stderr)
        return UNVERIFIABLE

    tests_abs = os.path.join(project, "tests")
    tests_rel = os.path.relpath(tests_abs, repo)

    head, why = head_sha(repo)
    if head is None:
        print(f"check_slot_test_parity: {why}", file=sys.stderr)
        return UNVERIFIABLE

    # ---- establish what main is, and refuse if that cannot be established --
    if args.expect_main:
        rev, why = resolve_commit(repo, args.expect_main)
        if rev is None:
            print(f"check_slot_test_parity: REFUSED — {why}.", file=sys.stderr)
            print("  The slot does not hold the commit the deploy believes is "
                  "main, so main's test set is unknown here. This is the state "
                  "that let an on-main guard go inactive without anything "
                  "noticing. Refresh the slot's ref, then re-run.", file=sys.stderr)
            return UNVERIFIABLE
        authority = f"--expect-main {args.expect_main} ({rev[:12]})"
    else:
        ref_rev, why = resolve_commit(repo, "origin/main")
        if ref_rev is None:
            print(f"check_slot_test_parity: REFUSED — {why}, and no "
                  "--expect-main was given.", file=sys.stderr)
            print("  Pass --expect-main <sha> to state which main this slot is "
                  "meant to match.", file=sys.stderr)
            return UNVERIFIABLE
        if ref_rev == head:
            print(f"check_slot_test_parity: REFUSED — origin/main is this slot's "
                  f"own HEAD ({head[:12]}).", file=sys.stderr)
            print("  Comparing a tree against its own HEAD cannot detect a "
                  "missing test, because a ref that never moves makes every "
                  "slot look current. This slot cannot reach Gitea, so its "
                  "remote ref is stale and 'behind main' is indistinguishable "
                  "from 'up to date'. Pass --expect-main <sha> to compare "
                  "against a commit this tree actually holds.", file=sys.stderr)
            return UNVERIFIABLE
        rev = ref_rev
        authority = f"origin/main ({rev[:12]})"

    main_names, why = main_tests(repo, tests_rel, rev)
    if not main_names and why:
        print(f"check_slot_test_parity: REFUSED — {why}", file=sys.stderr)
        return UNVERIFIABLE
    if not main_names:
        print(f"check_slot_test_parity: REFUSED — {rev[:12]} holds no .sql under "
                  f"{tests_rel}/, which is not a dbt project.", file=sys.stderr)
        return UNVERIFIABLE

    disk = sql_files_under(tests_abs)
    disk_names = set(disk)

    missing = sorted(main_names - disk_names)
    extra = sorted(disk_names - main_names)

    if not args.quiet:
        print(f"repo        : {repo}")
        print(f"HEAD        : {head[:12]}")
        print(f"main        : {authority}")
        print(f"tests dir   : {tests_rel}")
        print(f"on main     : {len(main_names)}")
        print(f"on this slot: {len(disk_names)}")
        if extra:
            print(f"only here ({len(extra)}, not on main — other sessions' work "
                  f"is normal and does not fail):")
            for name in extra:
                print(f"    {name}")
        if missing:
            print(f"MISSING FROM THIS SLOT ({len(missing)}): "
                  f"on main, never selected by dbt test here:")
            for name in missing:
                print(f"    {tests_rel}/{name}")

    if missing:
        print(f"\nSLOT TEST PARITY: FAIL — {len(missing)} test(s) on main do not "
              f"run on this slot.", file=sys.stderr)
        print("  Each one is a guard that is committed and inert here. dbt test "
              "cannot select a file that is not on disk.", file=sys.stderr)
        return 1

    if extra and args.strict_extra:
        print(f"\nSLOT TEST PARITY: FAIL — {len(extra)} test(s) here are not on "
              f"main (--strict-extra).", file=sys.stderr)
        return 1

    print("\nSLOT TEST PARITY: PASS — every singular test on main is present "
          "and selectable on this slot.")
    return 0


if __name__ == "__main__":
    sys.exit(main())