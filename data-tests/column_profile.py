#!/usr/bin/env python3
"""column_profile.py — field-level data suite for the data-lab EDW.

Profiles every column of every table and reports the classes of degeneracy that
key/reference tests cannot see: all-NULL, all-zero, constant, negative measures,
impossible future dates, and empty tables.

  python3 data-tests/column_profile.py --host 192.168.3.7
  python3 data-tests/column_profile.py --host 192.168.3.6 --json /tmp/dev.json
  python3 data-tests/column_profile.py --host 192.168.3.7 --baseline data-tests/baseline/test.json

On the slot itself (what e2e-testing/full-cycle.sh phase 8b-iii does) — no ssh:

  python3 data-tests/column_profile.py --host "$IP" --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery'

Validating the rules file alone (no database, no network; what scripts/verify-all.sh runs):

  python3 data-tests/column_profile.py --validate-rules

Exit: 0 clean | 1 findings | 2 bad invocation / unreachable | 3 harness failure.
For --validate-rules: 0 valid | 1 contract findings | 2 bad invocation (or a
missing/unreadable/malformed rules file).
"""
from __future__ import annotations

import argparse
import fnmatch
import json
import os
import shlex
import subprocess
import sys
from typing import NoReturn

NUMERIC = {"integer", "bigint", "smallint", "numeric", "double precision", "real", "decimal"}
DATEISH = {"date", "timestamp without time zone", "timestamp with time zone"}
TEXTISH = {"text", "character varying", "character"}

# Transport override, set from --psql-cmd: an argv prefix that runs psql on THIS
# host instead of over ssh (the e2e cycle runs on the slot; the rule-fire test
# runs against a throwaway cluster). None = the ssh + docker exec default.
PSQL_ARGV: list[str] | None = None

# a column whose name matches MEASURE_HINT and whose min < 0 is a finding,
# unless it also matches EXEMPT_NEGATIVE (variance/delta/lift-style columns).
MEASURE_HINT = (
    "qty", "quantity", "units", "count", "price", "cost", "revenue", "spend",
    "amount", "total", "hours", "points", "stock", "on_hand", "margin_pct",
)
EXEMPT_NEGATIVE = (
    "variance", "delta", "change", "lift", "elasticity", "gap", "diff", "net",
    "balance", "adjust", "correction", "restatement", "shift", "offset", "spread",
    "margin", "rate_of_change",
)

DEFAULT_RULES = {
    "sample_above_rows": 2_000_000,
    "sample_percent": 10,
    "constant_min_rows": 100,
    "future_tolerance_ratio": 0.001,
    "allow": [],
    "must_not_regress": [],
}


def die(code: int, msg: str) -> NoReturn:
    print(f"column_profile: {msg}", file=sys.stderr)
    sys.exit(code)


def validate_rules(rules: dict) -> list[str]:
    """The rules file's own contract — offline, no database.

    `rules.json` says what a finding is allowed to be and which findings must
    never be swallowed by a baseline. Both lists are judgements about a
    specific column, so both carry a `column` glob and a non-empty `why`; a
    reasonless entry is a finding in itself (README, "Rules"). The three
    sampling/cap knobs must be positive after DEFAULT_RULES is merged and
    `future_tolerance_ratio` must be non-negative. Returns one message per
    problem; an empty list means the contract holds.
    """
    errors: list[str] = []
    for section in ("allow", "must_not_regress"):
        entries = rules.get(section)
        if not isinstance(entries, list):
            errors.append(f"{section} must be a list, got {type(entries).__name__}")
            continue
        for entry in entries:
            if not isinstance(entry, dict):
                errors.append(f"{section} entry is not an object: {entry!r}")
                continue
            col = entry.get("column")
            if not isinstance(col, str) or not col.strip() or any(c.isspace() for c in col):
                errors.append(f"{section} entry has no column pattern: {entry!r}")
            why = entry.get("why")
            if not isinstance(why, str) or not why.strip():
                errors.append(f"{section} entry without a why: {col!r}")
    for key in ("sample_above_rows", "sample_percent", "constant_min_rows"):
        val = rules.get(key)
        if not isinstance(val, (int, float)) or isinstance(val, bool) or val <= 0:
            errors.append(f"{key} must be a positive number (got {val!r})")
    val = rules.get("future_tolerance_ratio")
    if not isinstance(val, (int, float)) or isinstance(val, bool) or val < 0:
        errors.append(f"future_tolerance_ratio must be a non-negative number (got {val!r})")
    return errors


def psql(host: str, key: str, sql: str, timeout: int = 900) -> str:
    """Run SQL through ssh + docker exec, feeding it on stdin (no quoting hell).

    `--psql-cmd` replaces the ssh hop with a command run on THIS host (the e2e
    cycle runs on the slot and must not ssh to itself; the rule-fire test runs
    against a throwaway cluster). The output format flags stay here, in one
    place, so a transport cannot change how the profile is parsed.
    """
    if PSQL_ARGV:
        cmd = list(PSQL_ARGV) + ["-At", "-F|", "-v", "ON_ERROR_STOP=0"]
        what = f"psql ({' '.join(PSQL_ARGV)})"
    else:
        cmd = ["ssh", "-i", key, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
               "-o", "ConnectTimeout=10", f"root@{host}",
               "docker exec -i postgres psql -U postgres -d grocery -At -F'|' -v ON_ERROR_STOP=0"]
        what = f"ssh/psql on {host}"
    try:
        p = subprocess.run(cmd, input=sql, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        die(3, f"{what} timed out after {timeout}s")
    except OSError as exc:
        die(2, f"cannot run {what}: {exc}")
    if p.returncode != 0:
        die(2, f"{what} failed (rc={p.returncode}): {p.stderr.strip()[:400]}")
    if "ERROR:" in p.stderr:
        # psql -f keeps going after a failed statement and still exits 0, so a
        # silent error is exactly how a partial profile gets reported as clean.
        first = [l for l in p.stderr.splitlines() if l.startswith("ERROR:")]
        die(3, f"SQL error on {host}: {first[:3]}")
    return p.stdout


def fetch_columns(host: str, key: str):
    sql = ("select table_schema||'.'||table_name, column_name, data_type "
           "from information_schema.columns "
           "where table_schema not in ('pg_catalog','information_schema') "
           "order by 1, ordinal_position;\n")
    cols, order = {}, []
    for line in psql(host, key, sql).splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            continue
        rel, col, typ = parts
        if rel not in cols:
            cols[rel] = []
            order.append(rel)
        cols[rel].append((col, typ))
    if not cols:
        die(3, f"no columns found on {host} — wrong database or empty EDW")
    return cols, order


def fetch_samplable(host: str, key: str) -> set:
    """Relations TABLESAMPLE may be applied to: ordinary and partitioned tables only.

    data-lab materializes `staging` as VIEWS; `... tablesample system (10)` on a view is
    `ERROR: TABLESAMPLE clause can only be applied to tables and materialized views`, and
    psql -f keeps going, so an unguarded sampler reports a partial profile.
    """
    sql = ("select n.nspname||'.'||c.relname from pg_class c "
           "join pg_namespace n on n.oid = c.relnamespace "
           "where c.relkind in ('r','p') and n.nspname not in ('pg_catalog','information_schema');\n")
    return {line for line in psql(host, key, sql).splitlines() if '.' in line}


def build_profile_sql(cols, order, counts, rules, big_rels) -> str:
    pct = rules["sample_percent"]
    out = ['set statement_timeout = \'240s\';', "\\pset border 0", "\\pset tuples_only on"]
    for rel in order:
        sch, tbl = rel.split(".", 1)
        if sch == "ops" and tbl == "schema_version":
            continue
        parts = []
        for col, typ in cols[rel]:
            c = f'"{col}"'
            agg = [f"count(*) filter (where {c} is null)", f"count(distinct {c})"]
            if typ in NUMERIC:
                agg += [f"min({c})::text", f"max({c})::text"]
            elif typ in DATEISH:
                agg += [f"min({c})::text", f"max({c})::text",
                        f"count(*) filter (where {c} > (current_date + interval '1 day'))"]
            elif typ == "boolean":
                agg += [f"count(*) filter (where {c})"]
            else:
                agg += [f"min({c}::text)", f"max({c}::text)"]
            parts.append(f"'{col}', jsonb_build_array({', '.join(agg)})")
        chunks, n = [], 40  # jsonb_build_object caps at 100 args
        for i in range(0, len(parts), n):
            chunks.append("jsonb_build_object(\n  " + ",\n  ".join(parts[i:i + n]) + "\n)")
        body = " || ".join(chunks)
        src = f'"{sch}"."{tbl}"'
        mode = big_rels.get(rel)
        if mode == "sample":
            src = f'(select * from "{sch}"."{tbl}" tablesample system ({pct})) s'
        elif mode == "limit":
            # a view cannot be TABLESAMPLed; bound it deterministically instead and say so
            src = f'(select * from "{sch}"."{tbl}" limit {rules["sample_above_rows"]}) s'
        out.append(f"select '{rel}' as rel, count(*) as n, (\n  {body}\n) as prof from {src};")
    return "\n".join(out) + "\n"


def profile(host: str, key: str, rules: dict):
    cols, order = fetch_columns(host, key)

    # one cheap pass for exact row counts, so sampling decisions use real numbers
    counts = {}
    count_sql = "".join(
        f"select '{rel}', count(*) from \"{rel.split('.',1)[0]}\".\"{rel.split('.',1)[1]}\";\n"
        for rel in order
    )
    for line in psql(host, key, "set statement_timeout='240s';\n" + count_sql).splitlines():
        if "|" in line:
            rel, n = line.rsplit("|", 1)
            try:
                counts[rel] = int(n)
            except ValueError:
                pass

    samplable = fetch_samplable(host, key)
    big = {r: ("sample" if r in samplable else "limit")
           for r, n in counts.items() if n > rules["sample_above_rows"]}
    sql = build_profile_sql(cols, order, counts, rules, big)
    raw = psql(host, key, sql)

    rows = []
    for line in raw.splitlines():
        if line.count("|") < 2:
            continue
        rel, n, blob = line.split("|", 2)
        try:
            n = int(n)
            prof = json.loads(blob)
        except (ValueError, json.JSONDecodeError):
            continue
        rows.append({"rel": rel, "n": n, "sampled": big.get(rel, False) or False,
                     "columns": prof})
    if not rows:
        die(3, f"profile returned no rows on {host}")
    data = {"host": host, "relations": rows,
            "columns": sum(len(r["columns"]) for r in rows),
            "tables": len(rows)}
    return data, cols


def allowed(rules: dict, rel: str, col: str) -> bool:
    key = f"{rel}.{col}"
    for entry in rules.get("allow", []):
        pat = entry["column"] if isinstance(entry, dict) else entry
        if fnmatch.fnmatch(key, pat):
            return True
    return False


def must_not_regress(rules: dict, finding: dict) -> str | None:
    """The `why` for a finding whose column is on the must-not-regress list.

    The list is the inverse of `allow`: an `allow` entry says "this degeneracy is
    by design, do not report it", a `must_not_regress` entry says "this degeneracy
    is a defect, report it even if a recorded baseline has seen it". That second
    half is the point — this suite's own baseline still carries 150-odd
    pre-existing findings, and a regression that arrives after the baseline was
    recorded would otherwise be filed as noise on the very first run.
    """
    key = f"{finding['table']}.{finding['column']}"
    for entry in rules.get("must_not_regress", []):
        pat = entry["column"] if isinstance(entry, dict) else entry
        if fnmatch.fnmatch(key, pat):
            return entry.get("why", "") if isinstance(entry, dict) else ""
    return None


def evaluate(profile_data: dict, rules: dict):
    findings = []
    types = {(r["rel"], c): t for r in profile_data["relations"]
             for c, t in profile_data.get("types", {}).get(r["rel"], [])}
    constant_min = rules["constant_min_rows"]
    future_ratio = rules["future_tolerance_ratio"]

    for rel in profile_data["relations"]:
        name, n = rel["rel"], rel["n"]
        if n == 0 and not allowed(rules, name, "*"):
            findings.append({"rule": "empty_table", "table": name, "column": "*",
                             "detail": "0 rows", "n": 0})
            continue
        for col, v in rel["columns"].items():
            if not isinstance(v, list) or allowed(rules, name, col):
                continue
            typ = types.get((name, col))
            nulls = v[0] if v else 0
            distinct = v[1] if len(v) > 1 else None
            base = {"table": name, "column": col, "n": n}
            if n and nulls == n:
                findings.append({**base, "rule": "all_null", "detail": "100% NULL"})
                continue
            if typ in NUMERIC and len(v) >= 4:
                mn, mx = v[2], v[3]
                try:
                    mnf = float(mn)
                    mxf = float(mx)
                except (TypeError, ValueError):
                    mnf = mxf = None
                if mnf == 0.0 and mxf == 0.0 and n > 0 and distinct is not None:
                    findings.append({**base, "rule": "all_zero", "detail": "every value is 0"})
                elif mnf is not None and mnf < 0:
                    lc = col.lower()
                    if any(k in lc for k in MEASURE_HINT) and not any(k in lc for k in EXEMPT_NEGATIVE):
                        findings.append({**base, "rule": "negative_measure",
                                         "detail": f"min={mn} max={mx}"})
            if typ in DATEISH and len(v) >= 5:
                fut = v[4] or 0
                if n and fut / n > future_ratio:
                    findings.append({**base, "rule": "future_dates",
                                     "detail": f"{fut}/{n} after tomorrow, max={v[3]}"})
            if distinct == 1 and n >= constant_min:
                findings.append({**base, "rule": "constant", "detail": f"single value {v[2]!r}"})
    return findings


def load_json(path: str, default):
    try:
        with open(path) as fh:
            return json.load(fh)
    except FileNotFoundError:
        return default
    except (OSError, json.JSONDecodeError) as exc:
        die(2, f"cannot read JSON file {path}: {exc}")


def main() -> int:
    global PSQL_ARGV
    ap = argparse.ArgumentParser(description="field-level data suite for the data-lab EDW")
    ap.add_argument("--host", help="slot IP, e.g. 192.168.3.7 (label; needed unless --psql-cmd)")
    ap.add_argument("--ssh-key", default=os.path.expanduser("~/.ssh/hermes_migration"))
    ap.add_argument("--psql-cmd",
                    help="run psql on THIS host instead of ssh'ing to --host, e.g. "
                         "'docker exec -i postgres psql -U postgres -d grocery'. The output "
                         "format flags are added by this tool.")
    ap.add_argument("--rules", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "rules.json"))
    ap.add_argument("--json", dest="json_out", help="write the raw profile here")
    ap.add_argument("--baseline", help="compare against a recorded profile, fail on NEW findings only")
    ap.add_argument("--record-baseline", help="write this profile as the accepted baseline")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--validate-rules", action="store_true",
                    help="check the rules file's contract only (no database, no network) and exit")
    args = ap.parse_args()

    raw_rules = load_json(args.rules, None)
    if raw_rules is None:
        die(2, f"rules file not found or unreadable: {args.rules}")
    if not isinstance(raw_rules, dict):
        die(2, f"rules file is not a JSON object: {args.rules}")
    rules = {**DEFAULT_RULES, **raw_rules}
    rule_errors = validate_rules(rules)
    if args.validate_rules:
        if rule_errors:
            print(f"DATA RULES CONTRACT: FAIL ({len(rule_errors)} problem(s) in {args.rules})")
            for e in rule_errors:
                print(f"  {e}")
            return 1
        print(f"DATA RULES CONTRACT: PASS ({len(rules['allow'])} allow, "
              f"{len(rules['must_not_regress'])} must_not_regress entries — every entry "
              f"carries a column and a why)")
        return 0
    if rule_errors:
        die(2, "rules.json invalid: " + "; ".join(rule_errors[:5]))

    if args.psql_cmd:
        PSQL_ARGV = shlex.split(args.psql_cmd)
        if not PSQL_ARGV:
            die(2, "--psql-cmd is empty")
    elif not args.host:
        die(2, "--host is required (or pass --psql-cmd to run psql on this host)")
    elif not os.path.exists(args.ssh_key):
        die(2, f"ssh key not found: {args.ssh_key}")
    host = args.host or "local"

    data, cols = profile(host, args.ssh_key, rules)
    data["types"] = cols
    findings = evaluate(data, rules)
    findings.sort(key=lambda f: (f["rule"], f["table"], f["column"]))

    # MUST-NOT-REGRESS: tag before anything is written or filtered, so the JSON,
    # the recorded baseline and the report all name the same set. validate_rules()
    # above already refused a reasonless entry (for both allow and must_not_regress).
    for f in findings:
        why = must_not_regress(rules, f)
        if why is not None:
            f["must_not_regress"] = why
    regressions = [f for f in findings if "must_not_regress" in f]

    if args.json_out:
        os.makedirs(os.path.dirname(os.path.abspath(args.json_out)), exist_ok=True)
        with open(args.json_out, "w") as fh:
            json.dump({"host": host, "tables": data["tables"],
                       "columns": data["columns"], "findings": findings}, fh, indent=1)
    if args.record_baseline:
        os.makedirs(os.path.dirname(os.path.abspath(args.record_baseline)), exist_ok=True)
        with open(args.record_baseline, "w") as fh:
            json.dump({"host": host, "findings": findings}, fh, indent=1)
        if not args.quiet:
            print(f"recorded baseline: {args.record_baseline} ({len(findings)} findings)")

    baseline = None
    if args.baseline:
        baseline = load_json(args.baseline, None)
        if not baseline or "findings" not in baseline:
            die(2, f"baseline not found or malformed: {args.baseline}")
        known = {(f["rule"], f["table"], f["column"]) for f in baseline["findings"]}
        new = [f for f in findings if (f["rule"], f["table"], f["column"]) not in known]
        resolved = sorted(known - {(f["rule"], f["table"], f["column"]) for f in findings})
        if not args.quiet:
            print(f"baseline: {baseline['host']} — {len(known)} known, "
                  f"{len(new)} new, {len(resolved)} resolved")
            for rule, table, column in resolved[:20]:
                print(f"  RESOLVED {rule:16} {table}.{column}")
        findings = new
        # A must-not-regress finding is NEVER suppressed by a recorded baseline.
        # The baseline exists for the ~160 findings that predate the current suite;
        # these columns are the ones whose failure mode is invisible (a literal
        # NULL that compiles), and being able to record them as known is exactly
        # how the next occurrence would hide again (t_dbc7656c).
        escaped = [f for f in regressions if f not in findings]
        if escaped:
            findings.extend(escaped)
            if not args.quiet:
                print(f"  {len(escaped)} must-not-regress finding(s) were in the baseline "
                      "— re-reported, not suppressed")

    by_rule: dict[str, list] = {}
    for f in findings:
        by_rule.setdefault(f["rule"], []).append(f)

    if not args.quiet:
        print(f"\nprofiled {data['tables']} relations / {data['columns']} columns on {host}")
        print(f"findings: {len(findings)}")
        if regressions:
            print(f"\n## MUST-NOT-REGRESS  ({len(regressions)}) — not suppressible by --baseline")
            for f in regressions:
                print(f"   REGRESSION {f['rule']:16} {f['table']}.{f['column']}  ({f['detail']})")
                print(f"      guarded: {f['must_not_regress']}")
        for rule in sorted(by_rule):
            items = by_rule[rule]
            print(f"\n## {rule}  ({len(items)})")
            for f in items[:40]:
                print(f"   {f['table']}.{f['column']}  ({f['detail']}; n={f.get('n', '-')})")
            if len(items) > 40:
                print(f"   ... {len(items) - 40} more")

    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
