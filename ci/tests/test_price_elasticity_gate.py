#!/usr/bin/env python3
"""Prove `assert_price_elasticity_is_measurable` still has teeth — and that it
lets a legitimate fitted slope through.

Why this exists (t_5385e909): the test's absolute ceiling was 20, which turned out
to be the largest slope the estimator had produced so far rather than the
signature of the defect it was written for. Product 462f0447 published -20.8921
on dev — a stable fit (leave-one-day-out -24.21 .. -13.53) — and reddened
`grocery_complete_pipeline`, which also suppressed every `semantic.*` table
because `serve` is a TriggerDagRunOperator after `transform`. Any change to that
ceiling, to an arm, or to the mart's formula can re-create the same failure
silently, and a live-data test can only show you the single row that happens to
exist today. So the arms are exercised against a FIXED fixture instead:

  * the original defect's signature (|e| = 495) must FAIL;
  * the one-day-share defect (max_day_share 0.92) must FAIL;
  * a formatter-free estimator substitution must FAIL the identity arm;
  * a published row with no panel row must FAIL the identity arm;
  * a missing standard error and a lying `is_reliable` must FAIL;
  * the real row 462f0447 / 2026-11-01 (-20.8921, t = -2.2434) must PASS, and so
    must a row sitting exactly ON the ceiling — while 100.0001 must fail, which
    is what pins `> 100` as a strict boundary and not `>= 200` or `> 500`;
  * the FLAG boundary must hold from both sides (t_876908f7): aaaa0011
    (t = 1.9999, is_reliable false) fails if the cut drops to <= 1.9999 and
    aaaa0012 (t = 2.0000, is_reliable true) fails if it rises above 2.0, so
    `elasticity_reliability_t` is pinned to (1.9999, 2.0000]. The threshold now
    lives in dbt_project.yml and is read by BOTH the mart and the test; the
    harness additionally refuses to run if the test's inline default and the
    project's var disagree, because dbt would use the project's value and the
    pin would then cover a number nothing applies.
  * a statistic that outlives its estimate must FAIL (t_948c53ff): aaaa0013 is
    the real test/107 shape — elasticity NULL, t = 8.6e15 at df = 1, the gate
    refusing a month whose variation one day carried 93% of. aaaa0010 (elasticity
    NULL, t NULL) is the control that must stay quiet, so the arm rejects the
    orphan t and not the suppressed row.

The test SQL is read from the repo, not copied, so this harness fails when the
file changes shape under it (fixture drift) instead of passing vacuously. It
needs a postgres it can create a throwaway schema in — the same DB the dbt gate
builds into (`grocery_ci` in CI, a slot's EDW by explicit --psql-cmd).

usage:
    python3 ci/tests/test_price_elasticity_gate.py                     # psql + PG* env
    python3 ci/tests/test_price_elasticity_gate.py \
        --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery'

Exit codes: 0 all arms behave · 1 an arm behaved differently · 2 fixture drift /
    unreachable database (never reported as a pass).
"""

from __future__ import annotations

import argparse
import re
import shlex
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TEST_FILE = REPO_ROOT / "airflow/dbt/grocery/tests/assert_price_elasticity_is_measurable.sql"
CANONICAL_TEST_FILE = TEST_FILE

SCHEMA = "zz_elasticity_gate_tmp"
MART = f"{SCHEMA}.mart_product_price_elasticity"
PANEL = f"{SCHEMA}.int_price_elasticity_panel"

MART_DDL = f"""
create table {MART} (
    product_id                       text,
    sale_month                       date,
    price_elasticity                 numeric,
    price_elasticity_se              numeric,
    price_elasticity_t               numeric,
    obs_days                         integer,
    price_variation_sxx              numeric,
    price_variation_max_day_share    numeric,
    is_reliable                      boolean
);
"""

PANEL_DDL = f"""
create table {PANEL} (
    product_id   text,
    sale_month   date,
    dx_price     numeric,
    dy_units     numeric
);
"""

# (product_id, sale_month, elasticity, se, t, obs_days, sxx, max_day_share, reliable)
MART_ROWS = [
    # the defect's signature: |e| = 495, a ratio of two noisy numbers
    ("aaaa0001-0000-0000-0000-000000000001", "2026-11-01", 495.0, 41.0, 12.073, 26, 0.01, 0.20, True),
    # exactly ON the ceiling: strict `>` means this is published, not a failure
    ("aaaa0002-0000-0000-0000-000000000002", "2026-11-01", 100.0, 20.0, 5.000, 26, 0.01, 0.20, True),
    # one ten-thousandth past it
    ("aaaa0003-0000-0000-0000-000000000003", "2026-11-01", 100.0001, 20.0, 5.000, 26, 0.01, 0.20, True),
    # THE REGRESSION CASE: the row that reddened the pipeline, at the boundary
    ("462f0447-b67f-43d5-bae2-e7b20f8fbc76", "2026-11-01", -20.8921, 9.3128, -2.2434, 26, 0.006358, 0.1294, True),
    # the one-day defect: 92% of the identifying variation in a single day
    ("aaaa0005-0000-0000-0000-000000000005", "2026-11-01", -1.5, 0.4, -3.750, 26, 0.010, 0.920, True),
    # no standard error
    ("aaaa0006-0000-0000-0000-000000000006", "2026-11-01", -1.2, None, None, 26, 0.010, 0.200, False),
    # is_reliable says true, |t| = 1.1
    ("aaaa0007-0000-0000-0000-000000000007", "2026-11-01", -1.2, 1.0, 1.100, 26, 0.010, 0.200, True),
    # in range, gates pass, flag agrees — but the panel slope is 2.5, not 7.5:
    # a different estimator substituted into the mart
    ("aaaa0008-0000-0000-0000-000000000008", "2026-11-01", 7.5, 1.0, 7.500, 26, 0.010, 0.200, True),
    # published with no panel row behind it at all
    ("aaaa0009-0000-0000-0000-000000000009", "2026-11-01", -2.0, 1.0, -2.000, 26, 0.010, 0.200, True),
    # not published: every other arm must ignore it
    ("aaaa0010-0000-0000-0000-000000000010", "2026-11-01", None, None, None, 26, 0.010, 0.900, False),
    # THE FLAG BOUNDARY, pinned from both sides (t_876908f7). One ten-thousandth
    # under the cut and flagged false: fails if the constant drops to <= 1.9999.
    ("aaaa0011-0000-0000-0000-000000000011", "2026-11-01", 1.9999, 1.0, 1.9999, 26, 0.010, 0.200, False),
    # exactly ON the cut and flagged true: fails if the constant rises above 2.0.
    # Together with aaaa0011 this pins elasticity_reliability_t to (1.9999, 2.0000].
    ("aaaa0012-0000-0000-0000-000000000012", "2026-11-01", 2.0000, 1.0, 2.0000, 26, 0.010, 0.200, True),
    # t_948c53ff: a statistic on a row the identifiability gate REFUSED. This is
    # the real shape measured on test/107 — 2 observed dates, 93% of the price
    # variation in one day, a near-zero residual, so the t is a rounding remnant
    # (8.6e15, the largest seen on either slot) on a slope the mart never
    # published. The arm must reject it; aaaa0010 is the same row with the
    # statistic nulled and must stay quiet.
    ("aaaa0013-0000-0000-0000-000000000013", "2026-10-01", None, 0.0001, 8626658219886574.5263, 2, 0.0001725, 0.9308, False),
]

# (product_id, sale_month, dx_price, dy_units) — the panel each published row's
# slope must equal. Slope = sum(dx*dy) / sum(dx*dx); two symmetric points give an
# exact value, which keeps the fixture readable and independent of the top row's
# 26-day shape.
PANEL_ROWS = [
    ("aaaa0001-0000-0000-0000-000000000001", "2026-11-01", 1.0000, 495.0),
    ("aaaa0001-0000-0000-0000-000000000001", "2026-11-01", -1.0000, -495.0),
    ("aaaa0002-0000-0000-0000-000000000002", "2026-11-01", 1.0000, 100.0),
    ("aaaa0002-0000-0000-0000-000000000002", "2026-11-01", -1.0000, -100.0),
    ("aaaa0003-0000-0000-0000-000000000003", "2026-11-01", 1.0000, 100.0001),
    ("aaaa0003-0000-0000-0000-000000000003", "2026-11-01", -1.0000, -100.0001),
    ("462f0447-b67f-43d5-bae2-e7b20f8fbc76", "2026-11-01", 1.0000, -20.8921),
    ("462f0447-b67f-43d5-bae2-e7b20f8fbc76", "2026-11-01", -1.0000, 20.8921),
    ("aaaa0005-0000-0000-0000-000000000005", "2026-11-01", 1.0000, -1.5),
    ("aaaa0005-0000-0000-0000-000000000005", "2026-11-01", -1.0000, 1.5),
    ("aaaa0006-0000-0000-0000-000000000006", "2026-11-01", 1.0000, -1.2),
    ("aaaa0006-0000-0000-0000-000000000006", "2026-11-01", -1.0000, 1.2),
    ("aaaa0007-0000-0000-0000-000000000007", "2026-11-01", 1.0000, -1.2),
    ("aaaa0007-0000-0000-0000-000000000007", "2026-11-01", -1.0000, 1.2),
    ("aaaa0008-0000-0000-0000-000000000008", "2026-11-01", 1.0000, 2.5),
    ("aaaa0008-0000-0000-0000-000000000008", "2026-11-01", -1.0000, -2.5),
    # aaaa0009 deliberately has no panel row
    ("aaaa0010-0000-0000-0000-000000000010", "2026-11-01", 1.0000, -2.0),
    ("aaaa0010-0000-0000-0000-000000000010", "2026-11-01", -1.0000, 2.0),
    # the two flag-boundary rows: published slope must equal the panel slope
    ("aaaa0011-0000-0000-0000-000000000011", "2026-11-01", 1.0000, 1.9999),
    ("aaaa0011-0000-0000-0000-000000000011", "2026-11-01", -1.0000, -1.9999),
    ("aaaa0012-0000-0000-0000-000000000012", "2026-11-01", 1.0000, 2.0),
    ("aaaa0012-0000-0000-0000-000000000012", "2026-11-01", -1.0000, -2.0),
]

CEILING_FAILURE = "published elasticity beyond the absolute ceiling"

# product_id -> the exact failure labels the rendered test must return for it.
EXPECTED = {
    "aaaa0001-0000-0000-0000-000000000001": {CEILING_FAILURE},
    "aaaa0002-0000-0000-0000-000000000002": set(),
    "aaaa0003-0000-0000-0000-000000000003": {CEILING_FAILURE},
    "462f0447-b67f-43d5-bae2-e7b20f8fbc76": set(),
    "aaaa0005-0000-0000-0000-000000000005": {
        "published without meeting the model own identifiability gate"
    },
    "aaaa0006-0000-0000-0000-000000000006": {
        "published elasticity without a standard error"
    },
    "aaaa0007-0000-0000-0000-000000000007": {
        "is_reliable disagrees with the t statistic"
    },
    "aaaa0008-0000-0000-0000-000000000008": {
        "published elasticity is not the panel OLS slope"
    },
    "aaaa0009-0000-0000-0000-000000000009": {
        "published elasticity is not the panel OLS slope"
    },
    "aaaa0010-0000-0000-0000-000000000010": set(),
    "aaaa0011-0000-0000-0000-000000000011": set(),
    "aaaa0012-0000-0000-0000-000000000012": set(),
    # t_948c53ff: the t exists but the estimate the gate declined to publish
    # does not — the arm rejects the orphan statistic.
    "aaaa0013-0000-0000-0000-000000000013": {
        "statistic published without its estimate"
    },
}

REF_PATTERN = re.compile(r"\{\{\s*ref\(\s*'([a-z_]+)'\s*\)\s*\}\}")
REFS = {
    "mart_product_price_elasticity": MART,
    "int_price_elasticity_panel": PANEL,
}

DBT_PROJECT = REPO_ROOT / "airflow/dbt/grocery/dbt_project.yml"
MODEL_FILE = REPO_ROOT / "airflow/dbt/grocery/models/marts/mart_product_price_elasticity.sql"

# `{% set x = var('name', default) %}` — the repo's pattern for a constant shared
# by a model and its singular test (t_876908f7 moved the flag threshold onto it).
SET_VAR_PATTERN = re.compile(
    r"\{%\s*set\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*var\(\s*'([a-z_]+)'\s*,\s*([^)]+?)\s*\)\s*%\}"
)
INLINE_VAR_PATTERN = re.compile(
    r"\{\{\s*var\(\s*'([a-z_]+)'\s*,\s*([^)]+?)\s*\)\s*\}\}"
)
PROJECT_VAR_PATTERN = re.compile(
    r"^[ \t]*elasticity_reliability_t:[ \t]*([0-9]+(?:\.[0-9]+)?)[ \t]*$", re.M
)


class Drift(RuntimeError):
    pass


def resolve_vars(text: str) -> tuple[str, dict[str, str]]:
    """Resolve `{% set x = var('name', default) %}` and `{{ var('name', default) }}`.

    The default is what the harness pins, but only if it is the value dbt will
    actually see: a var set in dbt_project.yml OVERRIDES the inline default, so a
    test whose inline 2.0 disagreed with the project's value would pin a number
    the mart never uses. Both are checked against each other, and against the
    only other place the model could have hardcoded it.
    """
    pinned: dict[str, str] = {}

    def _set(m: re.Match) -> str:
        pinned[m.group(1)] = m.group(3).strip()
        return ""

    text = SET_VAR_PATTERN.sub(_set, text)
    text = INLINE_VAR_PATTERN.sub(lambda m: m.group(2).strip(), text)
    for name, value in pinned.items():
        text = re.sub(r"\{\{\s*" + re.escape(name) + r"\s*\}\}", value, text)

    if "reliability_t_threshold" in pinned:
        inline = pinned["reliability_t_threshold"]
        # Only the SHIPPING file is cross-checked: --file is how the CI negative
        # controls hand in a deliberately mutated copy, and a copy's inline
        # default is supposed to differ from the project's.
        shipping = TEST_FILE.resolve() == CANONICAL_TEST_FILE.resolve()
        if not shipping:
            return text, pinned
        try:
            project_text = DBT_PROJECT.read_text()
        except OSError as exc:
            raise Drift(f"could not read {DBT_PROJECT}: {exc}") from exc
        found = PROJECT_VAR_PATTERN.search(project_text)
        if not found:
            raise Drift(
                "elasticity_reliability_t is no longer a var in dbt_project.yml — "
                "the test's inline default would be the only value, which is the "
                "two-places-to-drift defect this pin exists for"
            )
        project_value = found.group(1)
        if float(project_value) != float(inline):
            raise Drift(
                f"the test's inline default for elasticity_reliability_t is {inline} "
                f"but dbt_project.yml sets {project_value}; dbt uses the project "
                "value, so the harness would pin a number the mart never applies"
            )
        try:
            model_text = MODEL_FILE.read_text()
        except OSError as exc:
            raise Drift(f"could not read {MODEL_FILE}: {exc}") from exc
        if "var('elasticity_reliability_t'" not in model_text:
            raise Drift(
                "the mart no longer reads elasticity_reliability_t from the var, "
                "so the test and the model can disagree about the threshold"
            )
    return text, pinned


def render_test_sql() -> str:
    """The singular test, Jinja resolved against the fixture schema.

    Deliberately strict: a new ref, a `{% set %}` this harness cannot resolve, or
    any other Jinja left in the file is fixture drift and stops the run, because
    the alternative is a harness that quietly tests something other than what dbt
    runs.
    """
    text = TEST_FILE.read_text()
    if not text.startswith("{{ config("):
        raise Drift("the file no longer starts with its {{ config(...) }} line")
    text = text.split("\n", 1)[1]

    text, pinned = resolve_vars(text)
    for name, value in pinned.items():
        print(f"  ..   resolved {{% set {name} %}} = {value} (a var this harness pins)")

    seen = set(REF_PATTERN.findall(text))
    unknown = seen - REFS.keys()
    if not seen:
        raise Drift("the test no longer refs any model this harness knows")
    if unknown:
        raise Drift(f"unknown ref(s) in the test: {sorted(unknown)}")
    # replace per-name so an unrelated ref is never rewritten
    for name, target in REFS.items():
        text = re.sub(
            r"\{\{\s*ref\(\s*'" + re.escape(name) + r"'\s*\)\s*\}\}", target, text
        )

    leftovers = re.findall(r"\{\{.*?\}\}|\{%.*?%\}", text, flags=re.S)
    if leftovers:
        raise Drift(f"unresolved Jinja left in the rendered test: {leftovers}")
    if "mart_product_price_elasticity" in text and MART not in text:
        raise Drift("the mart ref did not render")
    return text


def psql(cmd: list[str], sql: str) -> str:
    proc = subprocess.run(
        cmd + ["-X", "-v", "ON_ERROR_STOP=1", "-tA", "-F", "\t", "-f", "-"],
        input=sql,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"psql failed (rc={proc.returncode}):\n{proc.stderr.strip() or proc.stdout.strip()}"
        )
    return proc.stdout


def fixture_sql() -> str:
    def lit(v):
        if v is None:
            return "null"
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, str):
            # fixture literals are ours, but a quote would be a silent SQL injection
            return "'" + v.replace("'", "''") + "'"
        return str(v)

    mart = ",\n".join(
        "  (" + ", ".join(lit(v) for v in row) + ")" for row in MART_ROWS
    )
    panel = ",\n".join(
        "  (" + ", ".join(lit(v) for v in row) + ")" for row in PANEL_ROWS
    )
    return (
        f"drop schema if exists {SCHEMA} cascade;\n"
        f"create schema {SCHEMA};\n"
        + MART_DDL
        + PANEL_DDL
        + f"insert into {MART} (product_id, sale_month, price_elasticity, price_elasticity_se,\n"
        "       price_elasticity_t, obs_days, price_variation_sxx,\n"
        "       price_variation_max_day_share, is_reliable) values\n"
        + mart
        + ";\n"
        + f"insert into {PANEL} (product_id, sale_month, dx_price, dy_units) values\n"
        + panel
        + ";\n"
    )


def run(psql_cmd: str) -> int:
    cmd = shlex.split(psql_cmd)
    try:
        sql = render_test_sql()
    except Drift as exc:
        print(f"FIXTURE DRIFT: {exc}", file=sys.stderr)
        return 2

    try:
        psql(cmd, fixture_sql())
    except RuntimeError as exc:
        print(f"could not build the fixture: {exc}", file=sys.stderr)
        return 2

    try:
        out = psql(cmd, sql)
    except RuntimeError as exc:
        print(f"the rendered test SQL did not run: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            psql(cmd, f"drop schema if exists {SCHEMA} cascade;")
        except RuntimeError:
            print(f"warning: could not drop {SCHEMA}", file=sys.stderr)

    got: dict[str, set[str]] = {pid: set() for pid in EXPECTED}
    for line in out.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) < 3:
            print(f"unparseable result row: {line!r}", file=sys.stderr)
            return 1
        pid, _month, failure = parts[0], parts[1], parts[2]
        if pid not in got:
            got[pid] = set()
        got[pid].add(failure)

    failures = 0
    for pid, want in EXPECTED.items():
        have = got.get(pid, set())
        if have == want:
            label = ", ".join(sorted(want)) if want else "no failure (publishable)"
            print(f"  ok   {pid}: {label}")
        else:
            failures += 1
            print(f"  BAD  {pid}")
            print(f"       want: {sorted(want)}")
            print(f"       got:  {sorted(have)}")

    extra = set(got) - set(EXPECTED)
    if extra:
        failures += 1
        print(f"  BAD  unexpected product(s) flagged: {sorted(extra)}")

    total = len(EXPECTED)
    print(f"{total - failures}/{total} fixture expectations held")
    if failures:
        print("the elasticity gate no longer behaves as documented", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    global TEST_FILE
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument(
        "--psql-cmd",
        default="psql",
        help="psql invocation to reuse (default: 'psql' with PG* env vars)",
    )
    ap.add_argument(
        "--file",
        default=str(TEST_FILE),
        help="singular test to exercise (default: the repo's)",
    )
    args = ap.parse_args()
    TEST_FILE = Path(args.file).resolve()
    if not TEST_FILE.is_file():
        print(f"no such test file: {TEST_FILE}", file=sys.stderr)
        return 2
    return run(args.psql_cmd)


if __name__ == "__main__":
    raise SystemExit(main())
