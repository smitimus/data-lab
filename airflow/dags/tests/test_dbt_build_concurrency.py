#!/usr/bin/env python3
"""Concurrency-hazard guards for the grocery dbt project (t_916f349c).

Run INSIDE the airflow-worker container (needs only the project on disk, plus
`yaml`; no dbt, no database):

    docker exec airflow-worker python /opt/airflow/dags/tests/test_dbt_build_concurrency.py

Paths are overridable (DBT_PROJECT) so it can be pointed at a candidate tree.

WHAT THIS GUARDS, AND WHY IT IS NOT "CHECK THE SELECTOR"
---------------------------------------------------------
The card this test comes from (t_916f349c) reported that
`dbt build --select staging mart` self-deadlocks between
`mart_product_price_elasticity` and `stg_pos_price_history`, and asked for a
guard "that would fail on the sibling-scheduling shape".

Measurement contradicts both halves of that premise, and a guard built on it
would be a guard on nothing:

  * `mart` is not a valid selector. `dbt ls --select staging mart --resource-type
    model` prints "The selection criterion 'mart' does not match any enabled
    nodes" and selects only staging models, zero marts. The command in the
    report could not have run the mart at all. (No count is written here on
    purpose: the staging layer grows, this docstring has no gate, and the number
    had already drifted — 40 models when this line landed, 41 now. See
    t_dbfe21ce.)
  * nothing refs `stg_pos_price_history` on main. It is a leaf. The direct ref
    was removed in c412577 (t_75b61c1a), which moved the elasticity mart's x-axis
    onto the realised paid price. The report was measured against a slot whose
    checkout still carried the PRE-c412577 tree — that checkout had the ref.

And the shape itself cannot occur through dbt's own graph: dbt never runs a node
concurrently with an ancestor it reads. Check 1 asserts that invariant directly,
so if a future model ever breaks it, this fails rather than the build hanging.

The real, still-present hazard is different and is what checks 2-4 cover: dbt
rebuilds a VIEW by renaming the old one out of the way and then dropping the
backup with CASCADE. That takes AccessExclusiveLock and, against a concurrent
reader, WAITS FOREVER (Postgres defaults lock_timeout to 0). Check 2 keeps the
bound in place; checks 3 and 4 keep the two ways that bound silently stops
working from coming back.

CASES
  1  every model's refs are declared and resolvable, and there is NO ref cycle
     (a cycle means dbt has no topological order, and no thread count helps)
  2  every layer carries +pre_hook bound_lock_wait()
  3  the bound is actually a lock_timeout on staging, the layer exposed to the
     rename (a mart table swap drops no dependent, so a mart needs no bound)
  4  the lock_timeout macro is not self-sabotaging: a Jinja comment block inside
     it whose prose contains a Jinja marker breaks it at RUN time while
     `dbt parse` stays clean (measured — see the macro's README)
"""
from __future__ import annotations

import os
import re
import sys

import yaml

DBT_PROJECT = os.environ.get("DBT_PROJECT", "/opt/airflow/dbt/grocery")
PROJECT_YML = os.path.join(DBT_PROJECT, "dbt_project.yml")
MODELS_DIR = os.path.join(DBT_PROJECT, "models")
SNAPSHOTS_DIR = os.path.join(DBT_PROJECT, "snapshots")
MACRO = os.path.join(DBT_PROJECT, "macros", "bound_lock_wait.sql")

REF_RE = re.compile(r"\b(?:dbt\.)?ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)")
SRC_RE = re.compile(r"\b(?:dbt\.)?source\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*,")
# a bare, schema-qualified relation in SQL: the way a ref edge goes missing and a
# node ends up reading a relation dbt does not know it depends on
QUALIFIED_RE = re.compile(
    r"(?<![\w.)\"'])(staging|mart|marts|intermediate|snapshot)\.[a-z_][a-z_0-9]*")

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def strip_comments(text: str) -> str:
    return "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))


def sql_models() -> dict[str, str]:
    """Every ref()-able node on disk: models AND snapshots.

    Snapshots live in snapshots/, not models/, but they are ordinary ref targets
    -- `mart_labor_cost_as_of` refs `snap_employees`. Scanning models/ alone made
    check 1a report that as an unresolved ref, i.e. a false positive on a
    correct project.
    """
    out = {}
    for dirpath, _dirs, files in os.walk(MODELS_DIR):
        for fn in files:
            if fn.endswith(".sql"):
                out[fn[:-4]] = os.path.join(dirpath, fn)
    for dirpath, _dirs, files in os.walk(SNAPSHOTS_DIR):
        for fn in files:
            if fn.endswith(".sql"):
                out[fn[:-4]] = os.path.join(dirpath, fn)
    return out


def main() -> int:
    models = sql_models()
    print(f"project: {DBT_PROJECT}")
    print(f"models on disk: {len(models)}\n")

    project = yaml.safe_load(open(PROJECT_YML))
    layer_cfg = (project.get("models") or {}).get("grocery") or {}

    # ------------------------------------------------------------------
    # 1. the DAG is well-formed: declared refs, resolvable refs, no cycle
    # ------------------------------------------------------------------
    edges: dict[str, set[str]] = {}
    unknown: list[str] = []
    self_refs: list[str] = []
    for name, path in models.items():
        body = strip_comments(open(path).read())
        refs = set(REF_RE.findall(body))
        edges[name] = {r for r in refs if r in models}
        unknown += [f"{name} -> {r}" for r in sorted(refs - set(models))]
        if name in refs:
            self_refs.append(name)

    check("1a every ref() resolves to a model on disk", not unknown,
          f"unresolved: {unknown[:6]}")
    check("1b no model refs itself", not self_refs, str(self_refs))

    # a cycle means dbt has no topological order at all: every thread count fails
    cyclic = []
    colour: dict[str, int] = {}

    def visit(n: str) -> None:
        colour[n] = 1
        for m in sorted(edges.get(n, ())):
            if colour.get(m) == 1:
                cyclic.append(f"{n} -> {m}")
            elif colour.get(m, 0) == 0:
                visit(m)
        colour[n] = 2

    for n in sorted(edges):
        if colour.get(n, 0) == 0:
            visit(n)
    check("1c the ref graph is acyclic (dbt needs a topological order)",
          not cyclic, str(sorted(set(cyclic))[:6]))

    # the invariant the whole card turned on: no node may read a relation it is
    # not ordered after. With a resolvable, acyclic ref graph dbt guarantees
    # this; a bare schema-qualified relation is the only way to break it.
    bare: dict[str, list[str]] = {}
    for name, path in models.items():
        body = strip_comments(open(path).read())
        hits = sorted(set(QUALIFIED_RE.findall(body)))
        if hits:
            bare[name] = hits
    check("1d no model reads a hardcoded schema-qualified relation "
          "(the only way a DAG edge goes missing)",
          not bare, f"{ {k: v for k, v in list(bare.items())[:5]} }")

    # ------------------------------------------------------------------
    # 2. the lock bound is present on the layer that needs it
    # ------------------------------------------------------------------
    check("2a macros/bound_lock_wait.sql exists",
          os.path.isfile(MACRO), MACRO)
    if os.path.isfile(MACRO):
        mtext = open(MACRO).read()
        check("2b the macro emits `set lock_timeout`",
              "set lock_timeout" in mtext,
              "the rename needs AccessExclusiveLock; without this it waits forever")

    for layer in ("staging", "marts", "intermediate"):
        cfg = layer_cfg.get(layer) or {}
        hook = str(cfg.get("+pre_hook", ""))
        check(f"2c {layer} carries +pre_hook bound_lock_wait()",
              "bound_lock_wait" in hook, hook or "<no +pre_hook>")

    # ------------------------------------------------------------------
    # 3. the bound is on the layer that is actually exposed
    # ------------------------------------------------------------------
    staging_mat = (layer_cfg.get("staging") or {}).get("+materialized", "view")
    check("3a staging is still a view (the swap is the hazard)",
          staging_mat == "view",
          f"+materialized={staging_mat!r} — if this becomes a table there is no "
          f"rename, no CASCADE, and check 2c's staging bound is redundant "
          f"(not harmful, but say so in the PR rather than leaving it unexplained)")
    check("3b marts/intermediate are tables (a table swap drops no dependent)",
          (layer_cfg.get("marts") or {}).get("+materialized", "table") == "table"
          and (layer_cfg.get("intermediate") or {}).get("+materialized", "table")
          == "table",
          f"marts={(layer_cfg.get('marts') or {}).get('+materialized')} "
          f"intermediate={(layer_cfg.get('intermediate') or {}).get('+materialized')}")

    # ------------------------------------------------------------------
    # 4. the bound is not self-sabotaging
    # ------------------------------------------------------------------
    if os.path.isfile(MACRO):
        mtext = open(MACRO).read()
        blocks = re.findall(r"\{#-?(.*?)-?#\}", mtext, re.S)
        offenders = []
        for b in blocks:
            # a Jinja marker in the comment's own prose terminates it early, and
            # the remaining prose leaks into the emitted SQL as a syntax error
            if re.search(r"\{#-?|-?#\}|\{%-?|-?%\}", b):
                offenders.append(b.strip()[:60])
        check("4a no Jinja comment block inside the macro contains a Jinja marker",
              not offenders, str(offenders[:2]))
        check("4b the macro is a plain statement, not Jinja `set local ...`",
              "set local" not in mtext,
              "`set local lock_timeout` is not valid Jinja: dbt reports "
              "\"expected token ',', got 'local'\" (measured)")

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("failed:", FAIL)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())