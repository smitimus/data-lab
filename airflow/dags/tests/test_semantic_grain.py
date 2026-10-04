#!/usr/bin/env python3
"""
semantic-grain guard for the grocery dbt project's MetricFlow layer
==================================================================
Twenty-eight semantic models named their primary entity after *themselves*
(`daily_revenue`, `department_shrinkage`, …) instead of the grain they share.
MetricFlow matches entity NAMES and cannot infer a shared grain, so the join
graph was empty: every query was confined to one semantic model. Four queries
were verified rejected before the fix, e.g.
    mf query --metrics total_revenue --group-by shrink_analysis__category
    -> "does not match any of the available group-by-items"
Nothing failed and nothing warned — the layer parsed cleanly, and 49 of 70
metrics were single-model pass-throughs that worked anyway, so 28 models sat
unjoinable for as long as they existed.

WHAT THIS GUARDS, AND WHY IT IS NOT "no self-named primaries"
A self-named primary is NOT itself a defect. After the fix, sixteen models
still name their primary after themselves and must keep doing so: MetricFlow
allows one primary entity per semantic model, so the sixteen joiners cannot
each name the shared grain `location` primary, and making them all primary on
it fails to parse. What makes a model joinable is that it ALSO declares the
shared grain as an entity — that declaration is the join edge. So the defect
was never "a model is named after itself"; it was "no model declares the grain
they have in common". This guard asserts the edge exists.

The three properties whose absence produced the empty graph:

  1. EVERY SEMANTIC MODEL DECLARES A PRIMARY ENTITY. dbt rejects a model with
     dimensions and no primary, so this is the one hard parse-time constraint
     on the shape.

  2. AN ENTITY NAME RESOLVES TO THE SAME EXPR EVERYWHERE. MetricFlow joins on
     the NAME, so two models calling different columns `location` would join
     on values that are not comparable and return wrong numbers with no
     error raised.

  3. EVERY SHARED GRAIN IS DECLARED ON BOTH SIDES OF THE EDGE. For each grain
     in OWNERS, the owner declares it `primary` and every other model keyed on
     that grain's expr declares it `foreign`. The edge is foreign -> primary,
     so a foreign with no primary is not an edge (MetricFlow answers "does not
     match any of the available group-by-items") and a second primary is
     "Duplicate dimension + primary entity pairing detected". Exactly one
     owner per grain.

  4. THE OWNER MUST BE UNIQUE ON ITS EXPR. This is the one that bites
     SILENTLY. MetricFlow 0.15 says so in its own error text — "fan-out join
     support is pending" — so a cross-model join is a plain SQL join. If the
     primary side is NOT unique on the join key, every measure is multiplied
     by the other side's rows-per-key and NO error is raised. Measured on
     CT107: joining mart_daily_revenue to mart_inventory_turnover (495 rows
     per location, not unique) turned 132 rows into 65340 — a 495x inflation
     of every measure. mart_location_performance is the only location-keyed
     mart unique on location_id, which is why it owns the grain.

Uniqueness is a property of the built mart, not of the project files, so this
guard asserts the CONFIGURATION that keeps joins safe and records the measured
evidence in OWNERS. Re-measure against a live warehouse with
`--verify-uniqueness` — that is the check that catches a mart rebuilt at a
different grain, which no amount of YAML reading can.

Assertions 1-3 need no database: they read the semantic YAMLs, so this runs in
a PR-level CI job and a pre-commit hook.

This guard FAILS on the pre-fix shape: with the original YAMLs no model
declared `location`, so assertion 3 fails on the owner and every joiner.

Run it:
    python airflow/dags/tests/test_semantic_grain.py

or against a deployed project (no repo checkout needed):
    python test_semantic_grain.py --project /opt/airflow/dbt/grocery

To re-prove each owner is still unique in its mart (needs a warehouse):
    python airflow/dags/tests/test_semantic_grain.py --verify-uniqueness

Exit code 0 = pass, 1 = a violation (each named, with the model and grain).
"""
from __future__ import annotations

import argparse
import glob
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def find_repo_root(start: str) -> str:
    """Locate the repo root, or "" when run from outside a checkout."""
    d = start
    for _ in range(6):
        if os.path.isfile(os.path.join(d, "AGENTS.md")) and \
                os.path.isdir(os.path.join(d, "airflow", "dbt", "grocery")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return ""


REPO = find_repo_root(HERE)
DEFAULT_PROJECT = os.path.join(REPO, "airflow", "dbt", "grocery") if REPO \
    else "/opt/airflow/dbt/grocery"

# --------------------------------------------------------------------------
# The shared-grain vocabulary: the one entity name per grain, the single model
# allowed to own it, and the expr it resolves to.
#
# `measured` is the evidence that the owner is unique on that expr, taken on
# CT107 against the built marts. Re-measure with --verify-uniqueness.
# --------------------------------------------------------------------------
OWNERS = {
    "location": {
        "owner": "location_performance",
        "expr": "location_id",
        "measured": "3 rows / 3 distinct location_id (UNIQUE)",
    },
    "fulfillment": {
        "owner": "fulfillment_operations",
        "expr": "fulfillment_id",
        "measured": "4377 rows / 4377 distinct fulfillment_id (UNIQUE)",
    },
    "order": {
        "owner": "order_fulfillment_funnel",
        "expr": "order_id",
        "measured": "4377 rows / 4377 distinct order_id (UNIQUE)",
    },
}
# STEP 1 DEFERRED GRAINS -- measured, and deliberately NOT wired.
#
# A shared grain is only safe when the OWNER side is unique on the join key.
# These four were measured on CT107 and none has a unique side, so naming any
# of them a grain would inflate every measure with NO error raised -- strictly
# worse than a query that fails to resolve. Each is recorded with its counts so
# the deferral is a measurement, not an omission, and so re-running
# --verify-uniqueness after a rebuild can overturn it.
#
#   employee_id           4 models, 120 / 99 / 120 / 120 distinct -> no owner
#   warehouse_location_id 5 models, exactly 1 distinct value     -> degenerate:
#                         one warehouse, so it cannot distinguish anything
#   department_id         2 models, 11 distinct over 1452 rows   -> 132 rows
#                         per department on BOTH sides, no owner
#   product_id            4 models, 225-495 distinct             -> no owner;
#                         the models are at location x product vs
#                         location x day, the fan-out case the card warned
#                         about
#
# To adopt any of them: make one model UNIQUE on the expr (or add a true
# dimension table that is), re-measure with --verify-uniqueness, then add an
# entry above naming that model as owner.

# A shared entity name may legitimately resolve to differently NAMED columns in
# different models, when those columns hold the same value domain. MetricFlow
# joins on the NAME and the compiled SQL joins the two columns, so this is only
# safe if the domains were measured to match. `exprs` is the exact set the
# entity must resolve to, so a THIRD model resolving it some other way still
# fails.
ALIASES = {
    "order": {
        "exprs": {"order_id", "store_order_id"},
        "evidence": "mart_fulfillment_operations.store_order_id and "
                    "mart_order_fulfillment_funnel.order_id both hold 4377 "
                    "distinct values with a 4377 intersection on CT107, so "
                    "the join is 1:1 and cannot fan out",
    },
}

DEFERRED = {
    "employee_id":
        "4 models, 120/99/120/120 distinct employee_id - no unique side, so "
        "no owner can be named; wiring this would multiply measures silently",
    "warehouse_location_id":
        "5 models, exactly 1 distinct value in all of them - a degenerate "
        "grain (one warehouse), it cannot distinguish anything",
    "department_id":
        "2 models, 1452 rows over 11 departments = 132 rows per department on "
        "BOTH sides, so neither can own it",
    "product_id":
        "4 models, 225-495 distinct values at location x product vs "
        "location x day grains - the fan-out case: no unique side",
}

PASS, FAIL = [], []


def check(label: str, ok: bool, detail: str = "") -> bool:
    (PASS if ok else FAIL).append(label)
    print(f"  {'PASS' if ok else 'FAIL'}  {label}"
          + (f"\n          {detail}" if detail and not ok else ""))
    return ok


def marts_schema(project_dir: str) -> str:
    """The marts schema name from dbt_project.yml, defaulting to 'mart'.

    Read once per parse rather than per model. `dbt show --inline` issues raw
    SQL and does not resolve a model ref to its schema, so the uniqueness
    probe has to qualify the relation itself.
    """
    path = os.path.join(project_dir, "dbt_project.yml")
    try:
        import yaml
        with open(path) as f:
            proj = yaml.safe_load(f) or {}
        return ((proj.get("models") or {}).get("grocery") or {}).get(
            "+schema", "mart")
    except Exception:
        return "mart"


def parse_semantic_models(sem_dir: str) -> dict:
    """-> {model: {"primary": (name, expr) | None,
                   "entities": [(name, type, expr), ...],
                   "table": ref-name}}

    Parsed with PyYAML, not a regex. A hand-rolled regex over this shape has
    two silent failure modes that both look like a correct parse: a `#`
    comment between entity entries shifts every following match, and an
    optional `expr:` line loses its terminating newline when the block is
    truncated at `measures:`, so a present expr reads as absent. Both produce
    "this model does not declare the grain" for a model that does — the exact
    false negative a guard must not have. PyYAML comes in with Airflow 3.x
    (PyYAML 6.0.3 on CT107), and it is imported here rather than assumed so a
    bare checkout gets a clear message instead of a stack trace.
    """
    try:
        import yaml
    except ImportError:                                   # pragma: no cover
        print("FAIL PyYAML is not installed. This guard parses the semantic "
              "YAMLs with it; install it (pip install pyyaml) or run inside the "
              "airflow container, which always has it.")
        raise

    models = {}
    for path in sorted(glob.glob(os.path.join(sem_dir, "sm_*.yml"))):
        with open(path) as f:
            doc = yaml.safe_load(f) or {}
        for sm in doc.get("semantic_models") or []:
            name = sm.get("name")
            if not name:
                continue
            ref = re.search(r"ref\('(\w+)'\)", str(sm.get("model", "")))
            # The mart schema, so the uniqueness probe can schema-qualify the
            # relation; `dbt show --inline` does not resolve model names.
            schema = marts_schema(os.path.dirname(sem_dir))
            entities, primary = [], None
            for ent in sm.get("entities") or []:
                ename = ent.get("name")
                etype = ent.get("type")
                # An entity with no `expr` resolves to a column of the same
                # name, which is what MetricFlow does; mirror it here so the
                # checks compare resolved columns, not raw text.
                eexpr = ent.get("expr") or ename
                entities.append((ename, etype, eexpr))
                if etype == "primary":
                    primary = (ename, eexpr)
            models[name] = {"primary": primary, "entities": entities,
                            "table": ref.group(1) if ref else "?",
                            "schema": schema, "file": path}
    return models


def check_grain_shape(models: dict, sem_dir: str) -> None:
    if not models:
        check("semantic models were found", False, f"no sm_*.yml under {sem_dir}")
        return
    check(f"semantic models parsed ({len(models)})", True)

    print("\n[1] every semantic model declares a primary entity")
    for name, info in sorted(models.items()):
        check(f"{name} has a primary entity", info["primary"] is not None,
              "a semantic model with dimensions must have a primary entity; "
              "dbt rejects it at parse time")

    print("\n[2] an entity NAME resolves to the same expr in every model")
    by_name: dict = {}
    for mname, info in sorted(models.items()):
        for ename, _etype, eexpr in info["entities"]:
            # parse_semantic_models already resolved a missing expr to the
            # entity's own name, which is MetricFlow's rule.
            by_name.setdefault(ename, {}).setdefault(eexpr, []).append(mname)
    for ename, exprs in sorted(by_name.items()):
        if len(exprs) > 1:
            listing = ", ".join(f"{e} in {sorted(m)}"
                                for e, m in sorted(exprs.items()))
            # A joiner may legitimately reach the grain through a differently
            # NAMED column of the same domain (e.g. `order` resolves to
            # order_id on the owner and to store_order_id on
            # fulfillment_operations, measured as the same 4377-value domain).
            # MetricFlow joins on the NAME and the compiled SQL joins the two
            # columns, so this is correct -- as long as it was measured and
            # declared, not guessed.
            alias = ALIASES.get(ename)
            if alias and alias["exprs"] == set(exprs):
                check(f"entity '{ename}' resolves to one expr", True)
                print(f"        alias: {listing}")
                print(f"        measured: {alias['evidence']}")
                continue
            check(f"entity '{ename}' resolves to one expr", False,
                  f"MetricFlow joins on the NAME, so disagreeing exprs join "
                  f"incomparable values and return wrong numbers with no "
                  f"error: {listing}. If one column is an alias of the "
                  f"grain's own column in the same domain, measure the two "
                  f"value domains against each other and record it in "
                  f"ALIASES")
        else:
            check(f"entity '{ename}' resolves to one expr", True)

    print("\n[3] every shared grain is declared on both sides of the edge")
    for grain, spec in sorted(OWNERS.items()):
        owner, expr = spec["owner"], spec["expr"]
        if owner not in models:
            check(f"owner '{owner}' for grain '{grain}' exists", False,
                  f"OWNERS names it but no sm_{owner}.yml was found under "
                  f"{sem_dir}")
            continue
        op = models[owner]["primary"]
        check(f"grain '{grain}' is primary on its owner {owner}",
              bool(op) and op[0] == grain and (op[1] or "") == expr,
              f"OWNERS says '{grain}' on {expr}, the model says {op}")
        # A joiner may reach the grain through a measured alias column, so the
        # edge is any `location`-style declaration on one of the accepted
        # columns -- not only on the owner's own column.
        alias = ALIASES.get(grain)
        join_exprs = {expr} | (alias["exprs"] if alias else set())
        wired, missing, second = [], [], []
        for n, info in sorted(models.items()):
            declares = [t for ename, t, e in info["entities"]
                        if ename == grain and e in join_exprs]
            # A model that neither declares the grain nor keys on its column is
            # simply not a joiner (e.g. fleet_utilization, keyed on truck_id),
            # so there is nothing to require of it.
            keys_on_it = bool(info["primary"]) and \
                info["primary"][1] in join_exprs
            if not declares and not keys_on_it:
                continue
            if n == owner:
                continue
            if "foreign" in declares:
                wired.append(n)
            elif "primary" in declares:
                second.append(n)
            else:
                missing.append(n)
        check(f"grain '{grain}' is foreign on all {len(wired) + len(missing) + len(second)} "
              f"other model(s) keyed on it", not missing and not second,
              f"no join edge from {missing} (a foreign with no primary is not "
              f"an edge); a second primary on {second} makes the join "
              f"direction ambiguous")
        check(f"grain '{grain}' reaches {len(wired)} model(s)", True)
        for n in wired:
            check(f"{n} still declares its own primary entity",
                  models[n]["primary"] is not None, "see [1]")

    print("\n[4] an expr shared by 2+ models is either a registered grain or a "
          "recorded deferral")
    registered = {spec["expr"] for spec in OWNERS.values()}
    primaries: dict = {}
    for name, info in sorted(models.items()):
        if info["primary"]:
            # primary[1] is already the resolved column (see the parser).
            primaries.setdefault(info["primary"][1], []).append(name)
    deferred = DEFERRED
    for expr, holders in sorted(primaries.items(), key=lambda z: str(z[0])):
        if len(holders) < 2:
            continue
        if expr in registered:
            check(f"expr '{expr}' shared by {len(holders)} model(s) is a "
                  f"registered grain", True)
            continue
        if expr in deferred:
            check(f"expr '{expr}' shared by {sorted(holders)} is a recorded "
                  f"deferral", True)
            print(f"        {deferred[expr]}")
            continue
        check(f"expr '{expr}' shared by {sorted(holders)} is accounted for",
              False,
              f"two models key on {expr} but no OWNERS entry names it a "
              f"grain and DEFERRED does not mention it, so the decision to "
              f"leave it un-joined was never recorded. Prove an owner is "
              f"UNIQUE on {expr} against the built marts "
              f"(--verify-uniqueness) and add an OWNERS entry, or add a "
              f"DEFERRED entry with the counts that rule it out")


def verify_uniqueness(project: str) -> int:
    """Re-measure each owner's uniqueness against the built marts."""
    import subprocess
    profiles = os.path.dirname(os.path.abspath(project))
    env = dict(os.environ, DBT_PROFILES_DIR=profiles)

    def show(sql: str):
        return subprocess.run(
            ["dbt", "show", "--inline", sql, "--project-dir", project],
            capture_output=True, text=True, env=env)

    if show("select 1 as ok").returncode != 0:
        print("dbt show failed — cannot measure uniqueness; run this against "
              "a slot whose dbt profile points at a live warehouse.")
        return 1

    models = parse_semantic_models(os.path.join(project, "models", "semantics"))
    ok = True
    for grain, spec in sorted(OWNERS.items()):
        owner = spec["owner"]
        info = models.get(owner)
        if not info or not info["primary"]:
            print(f"  SKIP {grain}: owner {owner} has no primary entity")
            continue
        expr = info["primary"][1]
        # Schema-qualify and quote: `dbt show --inline` runs raw SQL through the
        # adapter, and these are real relations in the mart schema, not models
        # in the search path. Verified: an unqualified name fails with
        # `relation "mart_order_fulfillment_funnel" does not exist`.
        table = f'"{info["schema"]}"."{info["table"]}"'
        r = show(f"select count(*) as n_rows, count(distinct {expr}) as "
                 f"n_keys from {table}")
        if r.returncode != 0:
            print(f"  SKIP {grain}: measurement failed\n" + (r.stdout or "")[-800:])
            ok = False
            continue
        # dbt show prints a markdown table, e.g.
        #   | n_rows | n_keys |
        #   | ------ | ------ |
        #   |   4377 |   4377 |
        # so read the first data row after the separator, not every pair of
        # digits (the dashes match `[\d]+` fragments and shift the result).
        nums = re.search(r'\|\s*-+\s*\|[\s\S]*?\|\s*(\d+)\s*\|\s*(\d+)\s*\|',
                         r.stdout or "")
        if not nums:
            print(f"  SKIP {grain}: could not read counts from:\n"
                  + (r.stdout or "")[-400:])
            ok = False
            continue
        rows, distinct = nums.group(1), nums.group(2)
        good = rows == distinct
        check(f"{grain}: {info['table']} is unique on {expr} "
              f"({rows} rows / {distinct} distinct)", good,
              "a non-unique owner makes every cross-model join multiply "
              "measures by rows-per-key, and no error is raised")
        if not good:
            ok = False
    return 0 if ok else 1


def main() -> int:
    ap = argparse.ArgumentParser(
        description="assert the MetricFlow semantic layer's shared grains are "
                    "joinable: models declare a primary, names agree, each "
                    "grain is declared on both sides, owners are unique")
    ap.add_argument("--project", default=DEFAULT_PROJECT,
                    help="dbt project dir (default: the checkout, or "
                         "/opt/airflow/dbt/grocery)")
    ap.add_argument("--verify-uniqueness", action="store_true",
                    help="needs a warehouse: re-measure each owner's "
                         "uniqueness against the built marts")
    args = ap.parse_args()

    sem_dir = os.path.join(args.project, "models", "semantics")
    print(f"semantic models from {sem_dir}")
    print(f"shared grains under guard: {sorted(OWNERS)}\n")

    if args.verify_uniqueness:
        rc = verify_uniqueness(args.project)
        print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
        return rc

    models = parse_semantic_models(sem_dir)
    check_grain_shape(models, sem_dir)

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())