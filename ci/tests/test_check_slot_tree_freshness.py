#!/usr/bin/env python3
"""
ci/tests/test_check_slot_tree_freshness.py — hermetic suite.

No guest, no Gitea, no network, no dbt. Every case builds throwaway repos in a
temp dir. Two of them exist to pin claims that would otherwise be folklore:

  case 2  a MODEL main has is missing from the slot -> FAIL. The sibling guard
          check_slot_test_parity.py returns PASS on this exact tree, and that
          contrast is asserted HERE so the blind spot cannot be re-forgotten.
  case 9  the loose-vs-packed ref-storage mismatch: main's files are all on disk
          while the tree's ref still resolves to an older commit. This is the
          state CT107 was actually in.
"""
from __future__ import annotations

import contextlib
import io
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CI = os.path.dirname(HERE)
FRESH = os.path.join(CI, "check_slot_tree_freshness.py")
PARITY = os.path.join(CI, "check_slot_test_parity.py")

sys.path.insert(0, CI)
import importlib.util  # noqa: E402

_spec = importlib.util.spec_from_file_location("_fresh", FRESH)
fresh = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fresh)

PASSED = 0
FAILED: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASSED
    if cond:
        PASSED += 1
        print(f"  ok   {name}")
    else:
        FAILED.append(name)
        print(f"  FAIL {name}" + (f" — {detail}" if detail else ""))


def git(repo: str, *args: str) -> str:
    return subprocess.run(("git", "-C", repo) + args, capture_output=True,
                          text=True, check=True).stdout.strip()


def seed(root: str, name: str, marts: int = 2, tests: int = 2) -> str:
    d = os.path.join(root, name)
    os.makedirs(os.path.join(d, "airflow/dbt/grocery/models/marts"))
    os.makedirs(os.path.join(d, "airflow/dbt/grocery/tests"))
    git_init(d)
    for i in range(marts):
        w(os.path.join(d, f"airflow/dbt/grocery/models/marts/mart_{i}.sql"),
          "select 1\n")
    for i in range(tests):
        w(os.path.join(d, f"airflow/dbt/grocery/tests/test_{i}.sql"), "select 1\n")
    git(d, "add", "-A")
    git(d, "commit", "-qm", "seed")
    return d


def git_init(d: str) -> None:
    subprocess.run(["git", "init", "-q", "-b", "main", d], check=True,
                   capture_output=True)
    git(d, "config", "user.email", "test@invalid")
    git(d, "config", "user.name", "freshness suite")
    git(d, "config", "commit.gpgsign", "false")


def w(path: str, content: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content)


def main() -> int:
    root = tempfile.mkdtemp(prefix="slot-freshness.")
    try:
        run_cases(root)
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print()
    if FAILED:
        print(f"{len(FAILED)} FAILED, {PASSED} passed")
        for f in FAILED:
            print(f"   - {f}")
        return 1
    print(f"ALL {PASSED} ASSERTIONS PASSED")
    return 0


def run_guard(args: list[str]) -> tuple[int, str]:
    """Run the guard capturing BOTH streams.

    Captured because a negative case that triggers two findings can still
    return 1 with only one of them broken — which is how mutation M1 (the
    missing-model check deleted) survived the first version of this suite. The
    output is what lets a case assert WHICH finding fired, so each negative case
    isolates exactly one defect.
    """
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
        rc = fresh.main(args)
    return rc, buf.getvalue()


def run_cases(root: str) -> None:
    print("=== case 1: tree at the shipped commit, layer complete -> 0 ===")
    d = seed(root, "c1", marts=3, tests=2)
    sha = git(d, "rev-parse", "HEAD")
    rc, _ = run_guard(["--repo", d, "--expect-main", sha,
                       "--check-layer", "marts", "--quiet"])
    check("case 1 rc=0", rc == 0, f"got {rc}")

    print("\n=== case 2: a MODEL main has is missing -> 1 (the incident) ===")
    d = seed(root, "c2", marts=2, tests=2)
    w(os.path.join(d, "airflow/dbt/grocery/models/marts/lost_sales.sql"), "select 1\n")
    git(d, "add", "-A")
    git(d, "commit", "-qm", "main gains a mart")
    main_sha = git(d, "rev-parse", "HEAD")
    # ISOLATE the finding: the mart is deleted from the WORKING TREE and the
    # index, but HEAD stays AT the shipped commit (update-ref to the same sha),
    # so the missing-model check is the single thing under test. A commit here
    # would move HEAD and the ref check would legitimately co-fire — and then
    # deleting the missing-model check entirely would go unnoticed, which is
    # exactly how mutation M1 survived the first version of this suite.
    os.remove(os.path.join(d, "airflow/dbt/grocery/models/marts/lost_sales.sql"))
    git(d, "add", "-A")
    git(d, "update-ref", "refs/heads/main", main_sha)   # HEAD unmoved
    check("case 2 setup: HEAD still resolves to the shipped commit",
          git(d, "rev-parse", "HEAD") == main_sha,
          "fixture is wrong: HEAD moved, so the ref check would co-fire")

    rc, out = run_guard(["--repo", d, "--expect-main", main_sha,
                         "--check-layer", "marts", "--quiet"])
    check("case 2 rc=1 FAIL", rc == 1, f"got {rc}")
    check("case 2 names the missing model",
          "lost_sales.sql" in out, "the finding did not name the model")
    check("case 2 the MISSING-MODEL finding is what fired",
          "cannot select them" in out,
          "expected the missing-model finding; the ref check co-fired instead")
    check("case 2 did NOT co-fire the ref finding",
          "its ref was never moved" not in out,
          "the ref check also fired, so this case does not isolate the blind spot")

    # The contrast that makes this guard necessary: the sibling guard is
    # test-set-only, so on this identical tree it reports agreement.
    if os.path.exists(PARITY):
        p = importlib.util.spec_from_file_location("_par", PARITY)
        parity = importlib.util.module_from_spec(p)
        p.loader.exec_module(parity)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            prc = parity.main(["--repo", d, "--expect-main", main_sha, "--quiet"])
        check("case 2 sibling guard is BLIND to the missing model (rc=0)",
              prc == 0,
              f"check_slot_test_parity returned {prc}; if it is now 1 the "
              f"blind-spot rationale for this guard needs re-measuring")
    else:
        check("case 2 sibling guard present to compare against", False,
              f"{PARITY} not found")

    print("\n=== case 3: ref resolves to a DIFFERENT commit than shipped -> 1 ===")
    d = seed(root, "c3", marts=2, tests=2)
    old = git(d, "rev-parse", "HEAD")
    w(os.path.join(d, "airflow/dbt/grocery/models/marts/mart_9.sql"), "select 1\n")
    git(d, "add", "-A")
    git(d, "commit", "-qm", "shipped commit")
    new = git(d, "rev-parse", "HEAD")
    git(d, "reset", "-q", "--hard", old)               # files stay, ref rewinds
    rc, _ = run_guard(["--repo", d, "--expect-main", new,
                       "--check-layer", "marts", "--quiet"])
    check("case 3 rc=1", rc == 1, f"got {rc}")
    rc, _ = run_guard(["--repo", d, "--expect-main", old,
                       "--check-layer", "marts", "--quiet"])
    check("case 3 rc=0 when the ref matches the shipped commit", rc == 0,
          f"got {rc}")

    print("\n=== case 4: --max-behind bounds drift, and 'behind' points the right way ===")
    d = seed(root, "c4", marts=2, tests=2)
    base = git(d, "rev-parse", "HEAD")
    for i in range(4):
        w(os.path.join(d, "airflow/dbt/grocery/models/marts/x.sql"), f"-- {i}\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", f"main moves on {i}")
    shipped = git(d, "rev-parse", "HEAD")
    # HEAD is REWOUND, so the tree is an ANCESTOR of the shipped commit — the
    # direction the card's incident had (slot 51 behind main, 0 ahead). The
    # first version of this case built commits ON TOP of tip and called that
    # "behind", which pinned the inverted arithmetic: `shipped..head` counts
    # what HEAD has and shipped lacks, i.e. AHEAD. With that, the card's own
    # shas reported "behind: 0" for a slot 51 commits behind.
    git(d, "reset", "-q", "--hard", base)
    behind = int(git(d, "rev-list", "--count", f"{base}..{shipped}"))
    check("case 4 fixture: HEAD is an ANCESTOR of the shipped commit",
          behind == 4, f"fixture is wrong: {behind} commits behind, expected 4")
    check("case 4 fixture: the INVERTED count is 0 — so direction is the only variable",
          git(d, "rev-list", "--count", f"{shipped}..{base}") == "0",
          "fixture does not discriminate the two directions")
    # ISOLATE the bound: the layer stays complete, so the only finding available
    # is the behind-count. Deleting the bound must therefore turn this red.
    rc, out = run_guard(["--repo", d, "--expect-main", shipped, "--max-behind", "10"])
    check(f"case 4 within bound (behind={behind} <= 10) -> 0", rc == 0, f"got {rc}")
    check("case 4 a tolerated mismatch does not claim the tree IS the shipped commit",
          "within --max-behind" in out and "this tree is the shipped commit" not in out,
          f"verdict wording is dishonest: {out!r}")
    # Not --quiet: the printed count is the assertion. A guard counting the
    # other direction would print "behind: 0" here and still fail the bound,
    # so the bound alone cannot catch the inversion.
    rc, out = run_guard(["--repo", d, "--expect-main", shipped, "--max-behind", "1"])
    check("case 4 beyond bound -> 1", rc == 1, f"got {rc}")
    check("case 4 reports the real behind count (4), not the ahead count (0)",
          "behind      : 4 commit(s)" in out,
          f"output did not print the behind count: {out!r}")
    check("case 4 the BEHIND finding is what fired",
          "commits behind the shipped commit" in out,
          "expected the behind-count finding")
    check("case 4 did NOT co-fire a missing-model finding",
          "cannot select them" not in out,
          "a missing-model finding also fired, so the bound is not isolated")
    # No bound at all: a tree that is behind must still be refused by the exact
    # ref check — --max-behind is an opt-in tolerance, not the gate.
    rc, out = run_guard(["--repo", d, "--expect-main", shipped, "--quiet"])
    check("case 4 with no --max-behind the unmoved-ref finding fires", rc == 1,
          f"got {rc}")

    print("\n=== case 5: unresolvable authority -> 2, never a verdict ===")
    d = seed(root, "c5")
    rc = fresh.main(["--repo", d, "--expect-main", "0" * 40, "--quiet"])
    check("case 5 unknown sha -> rc=2", rc == 2, f"got {rc}")
    rc = fresh.main(["--repo", d, "--quiet"])
    check("case 5 no authority at all -> rc=2", rc == 2, f"got {rc}")

    print("\n=== case 6: not a checkout / no project -> 2 ===")
    empty = os.path.join(root, "not-a-repo")
    os.makedirs(empty, exist_ok=True)
    rc = fresh.main(["--repo", empty, "--expect-main", "HEAD", "--quiet"])
    check("case 6 non-checkout -> rc=2", rc == 2, f"got {rc}")

    print("\n=== case 7: a layer with no tracked .sql -> 2 ===")
    d = seed(root, "c7")
    sha = git(d, "rev-parse", "HEAD")
    rc = fresh.main(["--repo", d, "--expect-main", sha,
                     "--check-layer", "intermediate", "--quiet"])
    check("case 7 empty layer -> rc=2", rc == 2, f"got {rc}")

    print("\n=== case 8: untracked model on the slot counts as present ===")
    d = seed(root, "c8", marts=2, tests=2)
    sha = git(d, "rev-parse", "HEAD")
    w(os.path.join(d, "airflow/dbt/grocery/models/marts/session_work.sql"),
      "select 1\n")                      # untracked, other session's work
    rc = fresh.main(["--repo", d, "--expect-main", sha,
                     "--check-layer", "marts", "--quiet"])
    check("case 8 untracked work does not invent a defect -> 0", rc == 0,
          f"got {rc}")

    print("\n=== case 9: the loose-ref mismatch, as CT107 was ===")
    d = seed(root, "c9", marts=2, tests=2)
    stale = git(d, "rev-parse", "HEAD")
    w(os.path.join(d, "airflow/dbt/grocery/models/marts/late.sql"), "select 1\n")
    git(d, "add", "-A")
    git(d, "commit", "-qm", "main moves on")
    shipped = git(d, "rev-parse", "HEAD")
    # The tree's files are all main's; its ref was never moved.
    git(d, "update-ref", "refs/heads/main", stale)
    rc = fresh.main(["--repo", d, "--expect-main", shipped,
                     "--check-layer", "marts", "--quiet"])
    check("case 9 unmoved ref with main's files on disk -> 1", rc == 1, f"got {rc}")

    print("\n=== case 10: --deployed is accepted as the authority ===")
    d = seed(root, "c10", marts=2, tests=2)
    sha = git(d, "rev-parse", "HEAD")
    rc, _ = run_guard(["--repo", d, "--deployed", sha,
                       "--check-layer", "marts", "--quiet"])
    check("case 10 --deployed -> rc=0", rc == 0, f"got {rc}")

    # ---- the two-host mode: the case that makes this usable on CT107 --------
    print("\n=== case 11: --manifest-from checks a tree that cannot hold the sha ===")
    main_repo = seed(root, "c11-main", marts=3, tests=2)
    w(os.path.join(main_repo, "airflow/dbt/grocery/models/marts/late.sql"),
      "select 1\n")
    git(main_repo, "add", "-A")
    git(main_repo, "commit", "-qm", "main gains a mart")
    far_sha = git(main_repo, "rev-parse", "HEAD")

    # A slot that has never seen that commit: disjoint history.
    slot = seed(root, "c11-slot", marts=2, tests=2)

    rc, out = run_guard(["--repo", slot, "--deployed", far_sha,
                         "--check-layer", "marts", "--quiet"])
    check("case 11 without the flags it refuses (rc=2)", rc == 2, f"got {rc}")

    # Not --quiet here: the point of this assertion is that the verdict STATES
    # the ref half was skipped, and --quiet suppresses the block that says so.
    rc, out = run_guard(["--repo", slot, "--deployed", far_sha,
                         "--check-layer", "marts", "--allow-unresolvable",
                         "--manifest-from", main_repo])
    check("case 11 --manifest-from finds the missing model -> 1", rc == 1,
          f"got {rc}")
    check("case 11 names the model main has and the slot lacks",
          "late.sql" in out, f"output did not name it: {out!r}")
    check("case 11 states the ref half was NOT checked",
          "NOT CHECKED" in out,
          "the verdict must not imply the ref was verified")

    print("\n=== case 12: --allow-unresolvable alone still refuses ===")
    rc, _ = run_guard(["--repo", slot, "--deployed", far_sha,
                       "--check-layer", "marts", "--allow-unresolvable",
                       "--quiet"])
    check("case 12 allow-unresolvable with no manifest -> 2", rc == 2, f"got {rc}")

    print("\n=== case 13: the two-host mode agrees with the single-host mode ===")
    # Same fact, both ways: fetch the object into the slot, then the ordinary
    # --expect-main path must reach the same verdict the manifest path gave.
    subprocess.run(["git", "-C", slot, "fetch", "-q", main_repo, far_sha],
                   check=True, capture_output=True)
    rc_a, _ = run_guard(["--repo", slot, "--deployed", far_sha,
                         "--check-layer", "marts", "--quiet"])
    rc_b, _ = run_guard(["--repo", slot, "--deployed", far_sha,
                         "--check-layer", "marts", "--allow-unresolvable",
                         "--manifest-from", main_repo, "--quiet"])
    check(f"case 13 both modes agree (single-host={rc_a}, manifest={rc_b})",
          rc_a == rc_b, f"{rc_a} != {rc_b}")

    print("\n=== case 14: a slot fully matching main passes the two-host mode ===")
    ok_slot = os.path.join(root, "c14-slot")
    subprocess.run(["git", "clone", "-q", main_repo, ok_slot], check=True,
                   capture_output=True)
    rc, _ = run_guard(["--repo", ok_slot, "--deployed", far_sha,
                       "--check-layer", "marts", "--allow-unresolvable",
                       "--manifest-from", main_repo, "--quiet"])
    check("case 14 matching slot -> rc=0", rc == 0, f"got {rc}")


if __name__ == "__main__":
    sys.exit(main())
