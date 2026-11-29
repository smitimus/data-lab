#!/usr/bin/env python3
"""Prove `assert_promo_lift_is_measurable` still has teeth — and that the
`is_reliable` flag boundary is pinned from both sides.

Why this exists (t_af72c6c5): `mart_promotion_effectiveness.is_reliable` is an
unadjusted per-row `abs(promo_lift_t) >= 2` predicate that the card asked about
because nothing had measured its false-discovery rate. The measurement (in the
mart's header, marts.yml and dbt_project.yml) said keep the cut and publish the
rate. A live-data test can only show the rows that happen to exist today, so the
arms are exercised against a FIXED fixture instead:

  * a lift published with fewer than 3 off-ad days must FAIL;
  * a published lift with no standard error must FAIL;
  * a lift below -100% must FAIL;
  * a published lift with no baseline must FAIL;
  * a lying `is_reliable` must FAIL in BOTH directions (false where |t| clears
    the cut, true where it does not);
  * the FLAG boundary must hold from both sides: aaaa0021 (t = 1.9999,
    is_reliable false) fails if the cut drops to <= 1.9999 and aaaa0022
    (t = 2.0000, is_reliable true) fails if it rises above 2.0, so
    `promotion_reliability_t` is pinned to (1.9999, 2.0000];
  * aaaa0025 is the shape the OLD arm got wrong: a product with only 2 off-ad
    days carries a t (the mart computes it before the off_ad_days gate) but no
    published lift, so `is_reliable = false` is correct even though |t| = 2.5.
    The arm must stay quiet; an arm written as `is_reliable <> (abs(t) >= 2)`
    reports it as a model failure.

The threshold now lives in dbt_project.yml (`promotion_reliability_t`) and is
read by BOTH the mart and the test, so the harness additionally refuses to run
if the test's inline default and the project's var disagree, or if the mart
stops reading the var — dbt would use the project's value and the pin would then
cover a number nothing applies.

The test SQL is read from the repo, not copied, so this harness fails when the
file changes shape under it (fixture drift) instead of passing vacuously. It
needs a postgres it can create a throwaway schema in — the same DB the dbt gate
builds into (`grocery_ci` in CI, a slot's EDW by explicit --psql-cmd).

usage:
    python3 ci/tests/test_promotion_gate.py                      # psql + PG* env
    python3 ci/tests/test_promotion_gate.py \\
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
TEST_FILE = REPO_ROOT / "airflow/dbt/grocery/tests/assert_promo_lift_is_measurable.sql"
CANONICAL_TEST_FILE = TEST_FILE

SCHEMA = "zz_promotion_gate_tmp"
MART = f"{SCHEMA}.mart_promotion_effectiveness"

MART_DDL = f"""
create table {MART} (
    product_id                    text,
    is_ad_item                    boolean,
    promo_lift_vs_baseline_pct    numeric,
    promo_lift_se                 numeric,
    promo_lift_t                  numeric,
    off_ad_days                   integer,
    on_ad_days                    integer,
    baseline_units_per_day        numeric,
    is_reliable                   boolean
);
"""

# (product_id, is_ad_item, lift_pct, se, t, off_ad_days, on_ad_days,
#  baseline_units_per_day, is_reliable)
MART_ROWS = [
    # THE FLAG BOUNDARY, pinned from both sides (t_af72c6c5). One ten-thousandth
    # under the cut and flagged false: fails if the constant drops to <= 1.9999.
    ("aaaa0021-0000-0000-0000-000000000021", False, 5.0, 0.5, 1.9999, 10, 5, 100.0, False),
    # exactly ON the cut and flagged true: fails if the constant rises above 2.0.
    # Together with aaaa0021 this pins promotion_reliability_t to (1.9999, 2.0000].
    ("aaaa0022-0000-0000-0000-000000000022", False, 6.0, 0.6, 2.0000, 10, 5, 100.0, True),
    # is_reliable says false but |t| = 2.5 clears the cut and the lift is
    # published — a flag that does not track its own input.
    ("aaaa0023-0000-0000-0000-000000000023", False, 12.0, 0.4, 2.5000, 10, 5, 100.0, False),
    # is_reliable says true while |t| = 0.5 does not clear it.
    ("aaaa0024-0000-0000-0000-000000000024", False, 1.0, 0.4, 0.5000, 10, 5, 100.0, True),
    # THE FALSE-RED SHAPE THE OLD ARM WOULD HAVE PRODUCED: the t exists (the mart
    # computes it before the off-ad gate) but fewer than 3 off-ad days mean no
    # published lift, so is_reliable = false is CORRECT. Must stay quiet.
    ("aaaa0025-0000-0000-0000-000000000025", False, None, 0.9, 2.5000, 2, 5, 100.0, False),
    # a lift published with only 1 off-ad day to compare against. t is NULL so
    # exactly one arm (the baseline precondition) can fire on it.
    ("aaaa0026-0000-0000-0000-000000000026", False, 40.0, 4.0, None, 1, 5, 100.0, False),
    # a published lift with no standard error
    ("aaaa0027-0000-0000-0000-000000000027", False, 5.0, None, None, 10, 5, 100.0, False),
    # a "multiplicative lift" below -100%: arithmetic damage, not a promotion.
    # |t| = 15 and the flag agrees, so only the ceiling arm fires.
    ("aaaa0028-0000-0000-0000-000000000028", False, -150.0, 10.0, -15.0000, 10, 5, 100.0, True),
    # a published lift whose off-ad baseline is NULL: the comparison was never
    # made. The flag agrees with the t, so only the baseline arm fires.
    ("aaaa0029-0000-0000-0000-000000000029", False, 5.0, 0.5, 10.0000, 10, 5, None, True),
    # a row with no lift, no t and a short off-ad window: every arm must ignore
    # it (the vacuity control).
    ("aaaa0030-0000-0000-0000-000000000030", False, None, None, None, 1, 2, None, False),
]

# product_id -> the exact failure labels the rendered test must return for it.
FAIL_PUBLISHED_WITHOUT_BASELINE = (
    "lift published with no off-ad days to compare against"
)
FAIL_MISSING_SE = "published lift without a standard error"
FAIL_BELOW_MINUS_100 = "lift below -100% is not a multiplicative lift"
FAIL_FLAG = "is_reliable disagrees with the t statistic"
FAIL_LIFT_WITHOUT_BASELINE = "lift published while baseline_units_per_day is null"

EXPECTED = {
    "aaaa0021-0000-0000-0000-000000000021": set(),
    "aaaa0022-0000-0000-0000-000000000022": set(),
    "aaaa0023-0000-0000-0000-000000000023": {FAIL_FLAG},
    "aaaa0024-0000-0000-0000-000000000024": {FAIL_FLAG},
    "aaaa0025-0000-0000-0000-000000000025": set(),
    "aaaa0026-0000-0000-0000-000000000026": {FAIL_PUBLISHED_WITHOUT_BASELINE},
    "aaaa0027-0000-0000-0000-000000000027": {FAIL_MISSING_SE},
    "aaaa0028-0000-0000-0000-000000000028": {FAIL_BELOW_MINUS_100},
    "aaaa0029-0000-0000-0000-000000000029": {FAIL_LIFT_WITHOUT_BASELINE},
    "aaaa0030-0000-0000-0000-000000000030": set(),
}

REF_PATTERN = re.compile(r"\{\{\s*ref\(\s*'([a-z_]+)'\s*\)\s*\}\}")
REFS = {"mart_promotion_effectiveness": MART}

DBT_PROJECT = REPO_ROOT / "airflow/dbt/grocery/dbt_project.yml"
MODEL_FILE = REPO_ROOT / "airflow/dbt/grocery/models/marts/mart_promotion_effectiveness.sql"

VAR_NAME = "promotion_reliability_t"

# `{% set x = var('name', default) %}` — the repo's pattern for a constant shared
# by a model and its singular test (t_876908f7, applied here by t_af72c6c5).
SET_VAR_PATTERN = re.compile(
    r"\{%\s*set\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*var\(\s*'([a-z_]+)'\s*,\s*([^)]+?)\s*\)\s*%\}"
)
INLINE_VAR_PATTERN = re.compile(
    r"\{\{\s*var\(\s*'([a-z_]+)'\s*,\s*([^)]+?)\s*\)\s*\}\}"
)
PROJECT_VAR_PATTERN = re.compile(
    r"^[ \t]*" + re.escape(VAR_NAME) + r":[ \t]*([0-9]+(?:\.[0-9]+)?)[ \t]*$", re.M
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
        # Only the SHIPPING file is cross-checked: --file is how the negative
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
                f"{VAR_NAME} is no longer a var in dbt_project.yml — the test's "
                "inline default would be the only value, which is the "
                "two-places-to-drift defect this pin exists for"
            )
        project_value = found.group(1)
        if float(project_value) != float(inline):
            raise Drift(
                f"the test's inline default for {VAR_NAME} is {inline} but "
                f"dbt_project.yml sets {project_value}; dbt uses the project "
                "value, so the harness would pin a number the mart never applies"
            )
        try:
            model_text = MODEL_FILE.read_text()
        except OSError as exc:
            raise Drift(f"could not read {MODEL_FILE}: {exc}") from exc
        if f"var('{VAR_NAME}'" not in model_text:
            raise Drift(
                f"the mart no longer reads {VAR_NAME} from the var, so the test "
                "and the model can disagree about the threshold"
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
    if "mart_promotion_effectiveness" in text and MART not in text:
        raise Drift("the mart ref did not render")
    return text


def psql(cmd: list[str], sql: str) -> str:
    # No -F: psql's unaligned default separator is '|', which survives the ssh /
    # `docker exec` argument round-trip that a `\t` does not.
    proc = subprocess.run(
        cmd + ["-X", "-v", "ON_ERROR_STOP=1", "-tA", "-f", "-"],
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
    return (
        f"drop schema if exists {SCHEMA} cascade;\n"
        f"create schema {SCHEMA};\n"
        + MART_DDL
        + f"insert into {MART} (product_id, is_ad_item, promo_lift_vs_baseline_pct,\n"
        "       promo_lift_se, promo_lift_t, off_ad_days, on_ad_days,\n"
        "       baseline_units_per_day, is_reliable) values\n"
        + mart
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
        # product_id | failure | detail — the detail may legitimately contain
        # the separator, so split from the LEFT only as far as needed.
        parts = line.split("|", 2)
        if len(parts) < 2:
            print(f"unparseable result row: {line!r}", file=sys.stderr)
            return 1
        pid, failure = parts[0], parts[1]
        if pid not in got:
            got[pid] = set()
        got[pid].add(failure)

    failures = 0
    for pid, want in EXPECTED.items():
        have = got.get(pid, set())
        if have == want:
            label = ", ".join(sorted(want)) if want else "no failure (acceptable row)"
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
        print("the promotion gate no longer behaves as documented", file=sys.stderr)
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
