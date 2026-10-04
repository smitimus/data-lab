#!/usr/bin/env python3
"""
test_check_slot_test_parity.py — self-test for the slot/main test-set parity guard
===============================================================================
No pytest, no dbt, no warehouse, no network, no Gitea: plain asserts, exit 0 =
pass, in the style of ci/tests/test_check_manifest_matches_files.py. Every case
builds a SYNTHETIC git repo in a tmpdir with a real two-commit graph, so the
suite is deterministic and cannot be affected by a live slot.

    python3 ci/tests/test_check_slot_test_parity.py

WHY THE FIXTURE MUST REPRODUCE THE REAL STATE, NOT AN ABSTRACTION
    The defect is not "a file is missing". It is "a guard committed on main is
    absent from the slot that BUILDS THE MART, so nothing here can notice".
    Two properties of the real CT107 state are therefore reproduced exactly:

      * the slot's `origin/main` ref equals its OWN HEAD (it cannot reach
        Gitea, so the remote ref never moves). Case 4 pins that this must
        REFUSE (rc=2) rather than pass, because a ref-equal-to-HEAD comparison
        is vacuous and vacuous-green is how this hid.
      * the slot's disk holds tests main does not have (other sessions'
        untracked work) at the same time as missing main's. Case 3 pins that
        this is reported and does NOT fail — failing here would cry wolf on a
        normal live slot and the guard would be switched off within a day.

THE RULE THESE TESTS ENFORCE ON THE CHECK ITSELF
    A guard that has never been seen failing is not a guard (t_9d5620f9), and
    one that fails on a healthy tree is a guard that gets disabled. Both
    directions are pinned:

      * it must FAIL on every shape of main-vs-slot test-set drift;
      * it must STAY SILENT on a slot whose test set matches main;
      * it must REFUSE (rc=2, never 0 and never 1) whenever "what main is" is
        unknowable or self-referential.

    The wiring is pinned structurally too (case 8): a helper nothing invokes
    leaves every other case green while the gate has stopped checking.

CASES
  1  a slot whose test set equals main's passes (rc=0), even though the two
     commits differ — a healthy slot is NOT ref==HEAD
  2  a test on main missing from the slot FAILS, NAMED (the incident, carried
     by the real file name so this cannot stop covering its own reason)
  3  a test on the slot that main lacks is reported but does NOT fail;
     --strict-extra makes it fail
  4  the slot's origin/main pointing at its own HEAD refuses (rc=2), never
     passes — the vacuous case, i.e. the state CT107 is actually in
  5  an --expect-main the slot cannot resolve refuses (rc=2) and names the sha;
     a resolvable one reaches a real verdict
  6  a non-repo and a missing project dir both refuse (rc=2)
  7  the check holds no inventory of test names (repo-wide rule, 7a-7d)
  8  the check is named in the repo's docs, so it is findable and not an
     orphan helper
  9  the check never WRITES to the tree or refs it inspects (9a AST, 9b/9c on
     a real repo: HEAD and the working tree are byte-identical after a run)
"""
from __future__ import annotations

import ast
import importlib.util
import io
import os
import subprocess
import sys
import tempfile
import tokenize
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
CHECK_PATH = REPO / "ci" / "check_slot_test_parity.py"

PASS: list[str] = []
FAIL: list[str] = []

# Fixture names ODD and invented, so a name appearing in the check's own source
# can only mean the check hardcoded it (same rule as the sibling suite).
T_ODD = "assert_zzz_oddness_holds.sql"
T_EVEN = "assert_zzz_evenness_holds.sql"
T_WIP = "assert_zzz_other_session_wip.sql"

# The real file from the real defect, asserted verbatim so this suite cannot
# quietly stop covering the case it was written for.
INCIDENT_FILE = "assert_loyalty_marts_reconcile.sql"


def check(name: str, cond: bool, detail: str = "") -> bool:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))
    return bool(cond)


def load_check_module():
    spec = importlib.util.spec_from_file_location("t_3f6c848f_check", CHECK_PATH)
    assert spec and spec.loader, f"cannot load {CHECK_PATH}"
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def run_check(*argv: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(CHECK_PATH), *argv],
        capture_output=True, text=True, check=False,
    )


GIT_ENV = {
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@e",
    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@e",
    "HOME": "/tmp",
}


def git(repo: Path, *args: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.update(GIT_ENV)
    return subprocess.run(("git", "-C", str(repo)) + args,
                          capture_output=True, text=True, check=False, env=env)


def rev(repo: Path, r: str) -> str:
    return git(repo, "rev-parse", r).stdout.strip()


def set_origin_main(repo: Path, rev_: str) -> None:
    """Point the remote-tracking ref at `rev_` without a remote.

    `git update-ref` on a remote-tracking ref is what a fetched ref looks like
    locally, and it is the only way to build the fixture this guard exists for:
    a ref pointing at a commit that is NOT the slot's own tip. A fixture built
    with `git clone` could not produce the stale, self-equal ref of case 4.
    """
    git(repo, "update-ref", "refs/remotes/origin/main", rev_)


def build_slot(root: Path, name: str, main_tests: list[str],
               slot_missing: list[str], extra_untracked: list[str] | None = None,
               touch_model: bool = False, allow_same_commit: bool = False,
               ) -> tuple[Path, str]:
    """A repo whose HEAD (the slot) and origin/main are DIFFERENT commits.

    Built as main-then-delete rather than two independent states, because the
    two commits must share a history: `origin/main` has to be an ANCESTOR of
    the slot's HEAD, exactly as a real slot sits behind main. (A fixture whose
    second commit is empty makes HEAD == origin/main, which is case 4's
    VACUOUS shape — the fixture bug this shape caught while writing it.)

    `main_tests`    what main holds.
    `slot_missing`  tests main holds that the slot's tree does NOT — removed
                    in the second commit, so the slot genuinely lacks them.
    `extra_untracked` tests written on disk and never committed: another
                    session's work, which is the real shape on a live slot.
    `touch_model`   make the second commit differ without touching the test
                    dir, i.e. a healthy slot that is merely behind.
    `allow_same_commit`  permit a second commit that changes nothing, so the
                    fixture can be the one case that NEEDS ref == HEAD. Only
                    case 4 uses it, and it then re-points the ref itself.

    Returns (repo, main_sha).
    """
    repo = root / name
    proj = repo / "airflow" / "dbt" / "grocery"
    (proj / "tests").mkdir(parents=True)
    (proj / "models" / "staging").mkdir(parents=True)
    git(repo.parent, "init", "-q", "-b", "main", str(repo))

    for t in main_tests:
        (proj / "tests" / t).write_text(f"-- {t}\nselect 1\n")
    (proj / "models" / "staging" / "stg_zzz.sql").write_text("select 1 as id\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "main state")
    main_sha = rev(repo, "HEAD")

    for t in slot_missing:
        (proj / "tests" / t).unlink()
    if touch_model:
        (proj / "models" / "staging" / "stg_zzz.sql").write_text(
            "select 1 as id, 2 as j\n")
    for t in (extra_untracked or []):
        (proj / "tests" / t).write_text(f"-- {t}\nselect 1\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "--allow-empty", "-m", "slot state")
    slot_sha = rev(repo, "HEAD")

    # Sanity of the fixture itself: a slot that equals main is case 4's shape
    # and would silently retarget every other case at the vacuous branch.
    assert slot_sha != main_sha or allow_same_commit, \
        "fixture bug: slot and main are the same commit"

    git(repo, "checkout", "-q", "-B", "slot_state", slot_sha)
    set_origin_main(repo, main_sha)
    return repo, main_sha


def build_bare_repo(root: Path, name: str) -> Path:
    """A checkout with a dbt project that has NO tests/ dir at all."""
    repo = root / name
    proj = repo / "airflow" / "dbt" / "grocery" / "models" / "staging"
    proj.mkdir(parents=True)
    git(repo.parent, "init", "-q", "-b", "main", str(repo))
    (proj / "stg_zzz.sql").write_text("select 1 as id\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "models only")
    return repo


def code_lines_only(src: str) -> str:
    """Source with every comment line and every string literal blanked out.

    Prose MAY name the incident file — that is the documented reason the guard
    exists — and case 2f needs the check to print a real name. What must not
    exist is a name in EXECUTABLE code. Blanking whole lines is crude but
    total: it cannot crash, and it errs toward hiding, so a leak still fails.
    """
    blank: set[int] = set()
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type in (tokenize.COMMENT, tokenize.STRING):
            blank.update(range(tok.start[0], tok.end[0] + 1))
    return "\n".join("" if i in blank else line
                     for i, line in enumerate(src.splitlines(), 1))


def main() -> int:
    load_check_module()
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)

        # -- case 1: parity, on two genuinely different commits -----------
        # The slot is one commit BEHIND main (a model changed), and holds
        # main's full test set. Healthy-but-behind is the common case and must
        # be silent — this is the shape that keeps a guard switched on.
        r1, m1 = build_slot(root, "c1", [T_ODD, T_EVEN], [], touch_model=True)
        p1 = run_check("--repo", str(r1), "--quiet")
        check("1  a slot whose test set equals main's passes rc=0",
              p1.returncode == 0, f"rc={p1.returncode} {p1.stderr.strip()[:80]}")
        check("1b ...and says PASS", "PARITY: PASS" in p1.stdout,
              p1.stdout.strip()[-70:])
        check("1c ...on commits that DIFFER (a healthy slot is not ref==HEAD)",
              rev(r1, "HEAD") != m1, "fixture bug: HEAD == main")
        p1e = run_check("--repo", str(r1), "--expect-main", m1, "--quiet")
        check("1d ...and --expect-main agrees rc=0", p1e.returncode == 0,
              f"rc={p1e.returncode}")

        # -- case 2: the incident ------------------------------------------
        r2, m2 = build_slot(root, "c2", [T_ODD, T_EVEN], [T_EVEN])
        p2 = run_check("--repo", str(r2))
        check("2  a test on main missing from the slot FAILS rc=1",
              p2.returncode == 1, f"rc={p2.returncode}")
        check("2b ...and NAMES the missing test",
              T_EVEN in p2.stdout + p2.stderr, f"wanted {T_EVEN}")
        tail = p2.stdout.split("MISSING")[1] if "MISSING" in p2.stdout else ""
        check("2c ...and does NOT name the test that IS present",
              T_ODD not in tail, "present test wrongly reported missing")
        p2e = run_check("--repo", str(r2), "--expect-main", m2, "--quiet")
        check("2d --expect-main reaches the same FAIL as the ref does",
              p2e.returncode == 1, f"rc={p2e.returncode}")
        check("2e ...and says why the missing guard does not run",
              "never selected" in p2.stdout, p2.stdout.strip()[-90:])

        # Same shape carrying the REAL filename, so this suite cannot stop
        # covering the case it exists for.
        r2b, m2b = build_slot(root, "c2b", [T_ODD, INCIDENT_FILE], [INCIDENT_FILE])
        p2b = run_check("--repo", str(r2b))
        check("2f ...and names the REAL incident file verbatim",
              INCIDENT_FILE in p2b.stdout, f"wanted {INCIDENT_FILE}")

        # -- case 3: extra work on the slot does not fail ------------------
        # Slot holds T_WIP (another session, never committed) and is otherwise
        # level with main: the difference must be reported, not failed.
        r3, m3 = build_slot(root, "c3", [T_ODD, T_EVEN], [],
                            extra_untracked=[T_WIP])
        p3 = run_check("--repo", str(r3))
        check("3  a slot whose ONLY difference is extra work PASSES rc=0",
              p3.returncode == 0, f"rc={p3.returncode} {p3.stderr.strip()[:80]}")
        check("3b ...and the extra test IS reported",
              T_WIP in p3.stdout, "extra work not reported")
        check("3c ...labelled as not-a-failure",
              "only here" in p3.stdout, p3.stdout.strip()[:90])
        p3s = run_check("--repo", str(r3), "--strict-extra")
        check("3d ...and --strict-extra makes it fail rc=1",
              p3s.returncode == 1, f"rc={p3s.returncode}")

        # Both at once — the real CT107 shape: an untracked extra test AND a
        # missing main test. Must fail for the missing one, naming only it.
        r3e, m3e = build_slot(root, "c3e", [T_ODD, T_EVEN], [T_EVEN],
                              extra_untracked=[T_WIP])
        p3e = run_check("--repo", str(r3e))
        missing_part = p3e.stdout.split("MISSING")[1] if "MISSING" in p3e.stdout else ""
        check("3e ...but a missing main test still fails with extras present",
              p3e.returncode == 1, f"rc={p3e.returncode}")
        check("3f ...naming only the missing one, not the extra",
              T_EVEN in missing_part and T_WIP not in missing_part,
              "extra test wrongly reported as missing")

        # -- case 4: THE VACUOUS CASE (CT107's real state) -----------------
        # A REAL two-commit graph (main is a genuine ancestor, one commit back),
        # then the ref is pointed at the slot's own HEAD — reproducing a remote
        # ref that never moved because the slot cannot reach Gitea.
        r4, m4 = build_slot(root, "c4", [T_ODD], [], touch_model=True)
        set_origin_main(r4, rev(r4, "HEAD"))          # ref == own HEAD
        check("4f ...and the fixture really is behind (main is an ancestor)",
              git(r4, "merge-base", "--is-ancestor", m4, "HEAD").returncode == 0,
              "fixture bug: main is not behind the slot")
        p4 = run_check("--repo", str(r4))
        check("4  a slot whose origin/main is its own HEAD REFUSES rc=2",
              p4.returncode == 2, f"rc={p4.returncode} — must not be 0")
        check("4b ...and never reports PASS on it",
              "PARITY: PASS" not in p4.stdout, p4.stdout.strip()[-70:])
        check("4c ...and explains WHY it is vacuous",
              "own HEAD" in p4.stderr, p4.stderr.strip()[:90])
        check("4d ...and points at the fix (--expect-main)",
              "--expect-main" in p4.stderr, p4.stderr.strip()[-90:])
        # And the ref path must still work when the caller supplies the sha.
        p4b = run_check("--repo", str(r4), "--expect-main", m4, "--quiet")
        check("4e ...--expect-main works on that same tree rc=0",
              p4b.returncode == 0, f"rc={p4b.returncode}")

        # -- case 5: unresolvable --expect-main ----------------------------
        r5, m5 = build_slot(root, "c5", [T_ODD], [])
        p5 = run_check("--repo", str(r5), "--expect-main", "deadbeefdeadbeef")
        check("5  an --expect-main the slot cannot resolve REFUSES rc=2",
              p5.returncode == 2, f"rc={p5.returncode} — must not be 0 or 1")
        check("5b ...and NAMES the sha it could not resolve",
              "deadbeefdeadbeef" in p5.stderr, p5.stderr.strip()[:90])
        check("5c ...and never reports the tree as agreeing or disagreeing",
              "PARITY: PASS" not in p5.stdout and "PARITY: FAIL" not in p5.stdout,
              p5.stdout.strip()[:70])
        # A commit that exists in the repo but is not main is a real authority.
        p5b = run_check("--repo", str(r5), "--expect-main", rev(r5, "main"),
                        "--quiet")
        check("5d ...and any resolvable sha reaches a real verdict",
              p5b.returncode in (0, 1), f"rc={p5b.returncode}")

        # -- case 6: unrunnable --------------------------------------------
        notrepo = root / "notarepo"
        notrepo.mkdir()
        p6 = run_check("--repo", str(notrepo))
        check("6  a directory that is not a git checkout REFUSES rc=2",
              p6.returncode == 2, f"rc={p6.returncode}")
        r6, m6 = build_slot(root, "c6", [T_ODD], [])
        p6b = run_check("--repo", str(r6), "--project", "no/such/project")
        check("6b ...a missing dbt project dir REFUSES rc=2",
              p6b.returncode == 2, f"rc={p6b.returncode}")
        # A project with no tests/ dir at all is refused, not read as "0 tests
        # on both sides, therefore parity".
        r6c = build_bare_repo(root, "c6c")
        p6c = run_check("--repo", str(r6c))
        check("6c ...a project with no tests dir REFUSES rc=2, not read as parity",
              p6c.returncode == 2, f"rc={p6c.returncode}")
        p6d = run_check("--repo", str(r6c), "--expect-main", rev(r6c, "HEAD"))
        check("6d ...and refuses even when handed the sha directly",
              p6d.returncode == 2, f"rc={p6d.returncode}")

        # -- case 7: content-agnostic, no inventory ------------------------
        src = CHECK_PATH.read_text()
        code = code_lines_only(src)
        tree = ast.parse(src)
        fixtures = {T_ODD, T_EVEN, T_WIP}
        leaked = sorted(f for f in fixtures if f in code)
        check("7a the check's CODE holds no test-name inventory",
              not leaked, f"found {leaked}")
        check("7b ...no model-name inventory either",
              "stg_zzz" not in code, "a model name is hardcoded")
        check("7c ...it discovers tests by walking the directory",
              any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                  and n.func.attr == "walk" for n in ast.walk(tree)),
              "no os.walk call found")
        reads_text = [n.lineno for n in ast.walk(tree)
                      if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                      and n.func.id in ("read", "readlines")]
        check("7d ...and never reads a test file's body",
              not reads_text, f"found {reads_text}")
        scans = [n.lineno for n in ast.walk(tree)
                 if isinstance(n, ast.Compare) and isinstance(n.ops[0], ast.In)
                 and isinstance(n.comparators[0], ast.Constant)
                 and isinstance(n.comparators[0].value, str)
                 and len(n.comparators[0].value) > 12]
        check("7e ...no long literal on the right of `in` (a search pattern)",
              not scans, f"found {scans}")

        # -- case 8: reachable, not an orphan helper -----------------------
        # A guard nothing invokes leaves every other case green while the gate
        # has stopped checking — the exact vacuity trap case 18j exists for.
        docs = ""
        for cand in ("ci/README.md", "AGENTS.md", "airflow/README.md",
                     "docs/stale-manifest-guard.md"):
            p = REPO / cand
            if p.is_file():
                docs += p.read_text()
        check("8  the check is named in the repo's docs (so it is findable)",
              "check_slot_test_parity" in docs,
              "not named in ci/README.md, AGENTS.md, airflow/README.md or docs/")

        # -- case 9: read-only ---------------------------------------------
        # It runs against a SHARED working copy; a guard that writes would
        # destroy the state of whoever is mid-deploy.
        mutators = [n.func.id for n in ast.walk(tree)
                    if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                    and n.func.id in ("checkout", "reset", "clean", "restore",
                                      "pull", "fetch", "merge", "rebase", "commit",
                                      "write_text", "write_bytes", "mkdir",
                                      "unlink", "rmtree", "chmod", "remove")]
        check("9a the check never mutates the tree or the refs it inspects",
              not mutators, f"found {mutators}")
        r9, m9 = build_slot(root, "c9", [T_ODD, T_EVEN], [T_ODD])
        tdir = r9 / "airflow" / "dbt" / "grocery" / "tests"
        before = (rev(r9, "HEAD"), git(r9, "status", "--porcelain").stdout,
                  sorted(p.name for p in tdir.iterdir()),
                  rev(r9, "refs/remotes/origin/main"))
        run_check("--repo", str(r9))
        run_check("--repo", str(r9), "--expect-main", m9)
        after = (rev(r9, "HEAD"), git(r9, "status", "--porcelain").stdout,
                 sorted(p.name for p in tdir.iterdir()),
                 rev(r9, "refs/remotes/origin/main"))
        check("9b ...a real run leaves HEAD, the tree and the ref unchanged",
              before == after, f"{before} -> {after}")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())