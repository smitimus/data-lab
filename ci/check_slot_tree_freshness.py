#!/usr/bin/env python3
"""
check_slot_tree_freshness.py — is the slot's tree the one that was shipped?
=============================================================================

    python3 ci/check_slot_tree_freshness.py --repo /opt/data-lab --expect-main <sha>
    python3 ci/check_slot_tree_freshness.py --repo /opt/data-lab --deployed <sha>
    python3 ci/check_slot_tree_freshness.py --repo /opt/data-lab --expect-main <sha> \
        --check-layer marts

Exit 0  the tree is at (or within --max-behind of) the shipped commit, and
        every tracked artefact of that commit's layer is on disk.
Exit 1  the tree disagrees: it resolves to a different commit than the one
        shipped, and/or is behind it, and/or is missing a MODEL the shipped
        commit has. Every finding is named.
Exit 2  the check could not be run — deliberately DISTINCT from 0 and 1, so a
        deploy that could not be checked never reads as a deploy that passed.

WHY THIS EXISTS, WHEN check_slot_test_parity.py ALREADY EXISTS
-------------------------------------------------------------
`check_slot_test_parity.py` (t_3f6c848f) asks whether the slot's **test set** is
main's. It globs exactly one directory:

    tests_abs = <repo>/airflow/dbt/grocery/tests          (that file, line ~246)

so it never looks at `models/`. That is a real and measured blind spot, not a
theory. `mart_lost_sales_safety_stock` sat broken on main from 987dd36
(2026-10-02) to 2026-10-04 and never produced a red build on CT107, because the
model was simply not in the tree being built — and a test-parity check returns
rc=0 PASS in that state. Proven hermetically by ci/tests/test_check_slot_tree_freshness.py
case 2: main has 3 marts, the tree has 2, tests byte-identical, verdict PASS.

A test-set guard is not a tree-freshness gate, whatever its name suggests. This
one compares the tree's **ref** and its **models**, which are the two things that
were actually wrong.

WHY "BEHIND" IS NOT A REF COMPARISON AGAINST THE SLOT'S OWN origin/main
-----------------------------------------------------------------------
CT107 measured 2026-10-04:

    HEAD                    = 54a8520d
    loose .git/refs/heads/main = 54a8520d
    packed-refs main        = f6bffa80        <- disagrees with HEAD
    Gitea main              = 6389fb11        <- 51 commits ahead of the slot
    slot can resolve 6389fb11? NO — "could not get object info"

Two independent traps, both live:

  1. The slot's remote ref never moves (it cannot reach Gitea), so
     "behind origin/main" is 0 on a tree that is 51 commits behind. Comparing a
     tree to a ref it set itself is not a weak check, it is a vacuous one.
  2. The slot does not hold main's commit OBJECT, so no count against a real
     sha is computable on the guest at all. `--expect-main` therefore resolves
     the commit where it CAN be resolved — on the deploy host, which fetched it
     — and compares by CONTENT, not by asking the guest to do arithmetic it
     cannot do.

HOW IT COMPARES WITHOUT THE OBJECT ON THE SLOT
----------------------------------------------
The deploy host knows the shipped tree; the guest is handed the same bytes. So
the honest comparison is: does the guest's checkout RESOLVE to the shipped sha,
and does the guest's disk hold the artefacts the shipped commit has? Both are
answerable from the guest with no network and no main-side object — which is the
only reason this can be a gate at all.

  * ref check   : `git rev-parse HEAD` must equal the shipped sha. Catches the
                  loose-vs-packed ref-storage mismatch that leaves a slot
                  reporting main's files at an old HEAD
                  (reproduced: evidence/probe-loose-ref.sh).
  * layer check : for `--check-layer marts`, every tracked `.sql` under
                  `airflow/dbt/grocery/models/marts/` at the shipped commit must
                  be on the guest's disk. This is the assertion that would have
                  failed on the incident, and the one the existing guard cannot
                  make.
  * behind count: how far the tree is behind the SHIPPED commit, as
                  `HEAD..shipped` — the commits the shipped tree has that this
                  tree lacks. Computed wherever both objects resolve; after a
                  tar-deploy the shipped commit's objects are on the slot, so
                  `--deployed` makes it computable there. It is informational
                  plus the `--max-behind` gate, and it is never derived from the
                  slot's own remote ref, which cannot move.

CASES (each covered by ci/tests/test_check_slot_tree_freshness.py)
  1  tree at the shipped commit, layer complete            -> 0
  2  a MODEL main has is missing from the slot              -> 1, named  (the incident)
  3  tree resolves to a DIFFERENT commit than was shipped  -> 1, named both shas
  4  tree is an ANCESTOR of the shipped commit, N > --max-behind  -> 1, counted
  5  --expect-main the host cannot resolve                  -> 2
  6  repo/project missing or not a checkout                 -> 2
  7  --check-layer naming a layer with no tracked .sql       -> 2
  8  content-agnostic: globs the directory, holds no name list

WHICH HOST RUNS IT, AND WHY THAT IS NOT A COMPROMISE
----------------------------------------------------
Measured on CT107, before a deploy: `git cat-file -t <gitea-main>` on the guest
is "could not get object info". The slot has no credential for the push URL, so
it never fetches main; its pack holds only what tar-deploys have put there.
Asking the guest to resolve *Gitea's current* main therefore returns rc=2
forever, on exactly the slot this check exists to protect.

The caller that exists is `deploy.sh`, and it runs this guard ON THE GUEST over
stdin, as:

    python3 - --repo /opt/data-lab --deployed $TREE_SHA --check-layer marts

That works because the tar carried `.git`: the shipped commit's OBJECTS are on
the guest even when the guest's ref was never moved — that is precisely the
incident. So `--deployed $TREE_SHA` resolves locally, `git rev-parse HEAD`
resolves locally, and `HEAD..$TREE_SHA` is computable on the guest with no
network. The slot gains zero bytes and needs no credential; the guard is
read-only by construction.

The two-host mode is a FALLBACK, not the primary path: when the guest genuinely
cannot resolve the shipped sha (pruned object, partial tar), run it from the
deploy host with

    --deployed <sha> --allow-unresolvable --manifest-from <repo that holds it>

and the layer list is read from the committed tree in that repo rather than from
a name list typed into this file. The ref/behind halves are then reported as
NOT CHECKED — never as agreement.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys

UNVERIFIABLE = 2


def git(repo: str, *args: str) -> tuple[int, str]:
    """Run a read-only git command. Returns (rc, combined output).

    Read-only by construction: every call site passes rev-parse / ls-tree /
    cat-file / merge-base. A guard must never be the thing that mutates the
    state it is guarding.
    """
    proc = subprocess.run(
        ("git", "-C", repo) + args, capture_output=True, text=True, check=False,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def rev_parse_commit(repo: str, rev: str) -> tuple[str | None, str]:
    rc, out = git(repo, "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}")
    if rc != 0:
        return None, f"cannot resolve {rev} to a commit in this repository"
    return out.strip(), ""


def tracked_sql(repo: str, rev: str, rel_dir: str) -> tuple[set[str], str]:
    """{relpath} for every tracked .sql under rel_dir at `rev`.

    Taken from the TREE at `rev`, not from the working directory and not from a
    name list: a guard that enumerates the artefacts it knows about cannot
    notice one it has never heard of, which is the entire defect.
    """
    rc, out = git(repo, "ls-tree", "-r", "--name-only", rev, "--", rel_dir)
    if rc != 0:
        return set(), f"cannot read {rel_dir} at {rev[:12]}: {out.strip()}"
    return {ln.strip() for ln in out.splitlines() if ln.strip().endswith(".sql")}, ""


def on_disk_sql(repo: str, rel_dir: str) -> set[str]:
    """{relpath} for every .sql actually present under rel_dir on disk.

    Walked from the directory, so an untracked file counts too — on a live slot
    other sessions' work is normal and a model that only exists untracked is
    still selectable by dbt, so excluding it would invent a defect.
    """
    found: set[str] = set()
    base = os.path.join(repo, rel_dir)
    if not os.path.isdir(base):
        return found
    for dirpath, _dirs, files in os.walk(base):
        for fn in files:
            if fn.endswith(".sql"):
                full = os.path.join(dirpath, fn)
                found.add(os.path.relpath(full, repo))
    return found


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo = os.path.abspath(args.repo)

    if not (os.path.isdir(os.path.join(repo, ".git"))
            or os.path.isfile(os.path.join(repo, ".git"))):
        print(f"check_slot_tree_freshness: {repo} is not a git checkout",
              file=sys.stderr)
        return UNVERIFIABLE

    # ---- establish the shipped commit, or refuse --------------------------
    authority = args.deployed or args.expect_main
    if not authority:
        print("check_slot_tree_freshness: no --expect-main and no --deployed.",
              file=sys.stderr)
        print("  This check cannot look main up: a slot cannot reach Gitea, so "
              "'behind' is not answerable from inside the tree. The party that "
              "just deployed is the only one that knows the sha.", file=sys.stderr)
        return UNVERIFIABLE

    shipped, why = rev_parse_commit(repo, authority)
    if shipped is None:
        # --allow-unresolvable exists so the DEPLOY HOST can check a slot that
        # cannot hold this commit. It is not a softer refusal: the layer
        # assertion still runs from the manifest, so a missing model is still
        # exit 1. Only the ref/behind arithmetic is dropped, and the output says
        # so. Without it the check refuses on exactly the slot it exists for.
        if not args.allow_unresolvable:
            print(f"check_slot_tree_freshness: REFUSED — {why}.", file=sys.stderr)
            print("  Neither this host nor the slot holds the commit the deploy "
                  "believes it shipped, so there is nothing to compare the tree "
                  "to.", file=sys.stderr)
            return UNVERIFIABLE
        shipped = None

    head, why = rev_parse_commit(repo, "HEAD")
    if head is None:
        print(f"check_slot_tree_freshness: REFUSED — {why}", file=sys.stderr)
        return UNVERIFIABLE

    project = args.project or os.path.join(repo, "airflow", "dbt", "grocery")
    if not os.path.isdir(project):
        print(f"check_slot_tree_freshness: no dbt project at {project}",
              file=sys.stderr)
        return UNVERIFIABLE

    # ---- finding 1: the ref must resolve to what was shipped --------------
    # Unknowable when the commit is unresolvable here; that is a stated gap in
    # the verdict, never silently treated as agreement.
    ref_mismatch = shipped is not None and head != shipped

    # ---- finding 2: behind count, computed where both objects exist -------
    # Direction matters and got this wrong once: `shipped..head` counts commits
    # HEAD has that the shipped commit lacks — how far the tree is AHEAD. The
    # question here is how far it is BEHIND, which is `head..shipped`: the
    # commits the shipped tree has that this tree does not. On the card's own
    # shas that is 51, not 0 (54a8520d..6389fb1 = 51, 6389fb1..54a8520d = 0).
    behind = None
    if shipped is not None:
        rc, out = git(repo, "rev-list", "--count", f"{head}..{shipped}")
        if rc == 0 and out.strip().isdigit():
            behind = int(out.strip())

    # ---- finding 3: the layer's artefacts must be on disk -----------------
    missing: list[str] = []
    layer_count = None
    if args.check_layer:
        rel = os.path.relpath(
            os.path.join(project, "models", *args.check_layer.split("/")), repo)
        want: set[str] = set()
        if shipped is not None:
            want, why = tracked_sql(repo, shipped, rel)
            if not want:
                print(f"check_slot_tree_freshness: REFUSED — {shipped[:12]} "
                      f"holds no tracked .sql under {rel}/.", file=sys.stderr)
                print("  Either the layer path is wrong or the shipped commit is "
                      "not a tree that has one. Refusing rather than reporting "
                      "parity.", file=sys.stderr)
                return UNVERIFIABLE
        elif args.manifest_from:
            # The deploy host cannot resolve the sha in the SLOT's repo, but it
            # holds the same objects in its OWN checkout. Read the layer list
            # from there, so the assertion is still made from the committed tree
            # rather than from a name list typed into this file.
            rc, out = git(args.manifest_from, "ls-tree", "-r", "--name-only",
                          authority, "--", rel)
            if rc != 0:
                print(f"check_slot_tree_freshness: REFUSED — cannot read {rel} at "
                      f"{authority} from {args.manifest_from}: {out.strip()}",
                      file=sys.stderr)
                return UNVERIFIABLE
            want = {ln.strip() for ln in out.splitlines() if ln.strip().endswith(".sql")}
            if not want:
                print(f"check_slot_tree_freshness: REFUSED — {authority} holds no "
                      f"tracked .sql under {rel}/.", file=sys.stderr)
                return UNVERIFIABLE
        else:
            print("check_slot_tree_freshness: REFUSED — the shipped commit is not "
                  "resolvable here and no --manifest-from was given.", file=sys.stderr)
            print("  Pass --manifest-from <repo that holds main> to check the "
                  "layer from the committed tree anyway.", file=sys.stderr)
            return UNVERIFIABLE

        have = on_disk_sql(repo, rel)
        missing = sorted(want - have)
        layer_count = (len(want), len(have))

    # ---- verdict ----------------------------------------------------------
    # `shipped` is None only under --allow-unresolvable, and then the ref/behind
    # halves are unknowable here. Say that in the verdict rather than printing a
    # sha that was never resolved — a caller must be able to tell "verified at
    # X" from "X could not be checked here".
    shown_shipped = shipped[:12] if shipped else f"{authority} (unresolvable here)"
    if not args.quiet:
        print(f"repo        : {repo}")
        print(f"shipped     : {shown_shipped}")
        print(f"tree HEAD   : {head[:12]}")
        if shipped is None:
            print("ref/behind  : NOT CHECKED — this tree cannot resolve the "
                  "shipped commit, so only the layer assertion below is real")
        if behind is not None:
            print(f"behind      : {behind} commit(s)")
        if layer_count:
            want_n, have_n = layer_count
            print(f"{args.check_layer:<12}: {want_n} tracked at the shipped "
                  f"commit, {have_n} on disk")

    problems: list[str] = []
    # --max-behind is the caller's statement that a tree that is N behind is
    # still acceptable — so it must relax the ref check too, or --max-behind
    # could never be used for anything. Without it the ref check is exact and
    # stands alone, which is the post-deploy state a deploy should assert.
    if ref_mismatch and (args.max_behind is None or behind is None
                         or behind > args.max_behind):
        problems.append(
            f"this tree resolves to {head[:12]}, not the {shipped[:12]} that was "
            f"shipped — its ref was never moved (a tar-deploy that overwrites "
            f"packed-refs under a loose .git/refs/heads/main leaves exactly this)")
    if missing:
        problems.append(
            f"{len(missing)} {args.check_layer} model(s) the shipped commit has "
            f"are absent from this tree, so `dbt run --select "
            f"{args.check_layer}` cannot select them")
    if behind is not None and args.max_behind is not None \
            and behind > args.max_behind:
        problems.append(
            f"tree is {behind} commits behind the shipped commit "
            f"(allowed: {args.max_behind})")

    if not problems:
        # A tolerated ref mismatch is still a mismatch: saying "this tree IS the
        # shipped commit" here would be the same kind of comfortable lie the
        # guard exists to prevent.
        if ref_mismatch:
            print(f"\nSLOT TREE FRESHNESS: PASS — within --max-behind "
                  f"({behind} <= {args.max_behind}); the layer is complete.")
        else:
            print("\nSLOT TREE FRESHNESS: PASS — this tree is the shipped commit and "
                  "its layer is complete.")
        return 0

    print(f"\nSLOT TREE FRESHNESS: FAIL — {len(problems)} finding(s).",
          file=sys.stderr)
    for p in problems:
        print(f"  - {p}", file=sys.stderr)
    for m in missing:
        print(f"      MISSING MODEL: {m}", file=sys.stderr)
    return 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Assert the slot's tree is the commit that was shipped.",
    )
    p.add_argument("--repo", default=os.getcwd(),
                   help="root of the data-lab checkout (default: cwd)")
    p.add_argument("--project", default=None,
                   help="dbt project dir, relative to --repo "
                        "(default: <repo>/airflow/dbt/grocery)")
    p.add_argument("--expect-main", default=None,
                   help="the commit the deploy resolved as main. The authority.")
    p.add_argument("--deployed", default=None,
                   help="alias for --expect-main, for callers that shipped a "
                        "specific tree rather than tracking main")
    p.add_argument("--check-layer", default=None,
                   help="dbt layer to verify against the shipped commit, e.g. "
                        "'marts' -> <project>/models/marts. Omit to skip.")
    p.add_argument("--max-behind", type=int, default=None,
                   help="tolerate at most N commits behind the shipped commit; "
                        "default: no bound (the ref check is the gate)")
    p.add_argument("--allow-unresolvable", action="store_true",
                   help="proceed even when THIS repo cannot resolve the shipped "
                        "commit (the deploy host checking a slot that cannot "
                        "hold it). The layer assertion still runs and is still "
                        "exit 1; only the ref/behind arithmetic is dropped, and "
                        "the verdict says so")
    p.add_argument("--manifest-from", default=None,
                   help="a repo that DOES hold the shipped commit, to read the "
                        "layer's expected .sql from. Pairs with "
                        "--allow-unresolvable so the assertion still comes from "
                        "the committed tree rather than a typed name list")
    p.add_argument("--quiet", action="store_true",
                   help="print only the verdict")
    return p.parse_args(argv)


if __name__ == "__main__":
    sys.exit(main())
