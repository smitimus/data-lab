#!/usr/bin/env python3
"""
audit_python_credentials.py — no python consumer may carry or re-resolve the EDW
credential
==============================================================================
WHY THIS EXISTS (t_e80cce98)
----------------------------
t_521f96b2 rotated `POSTGRES_PASSWORD` off the published literal `postgres`. Four
python consumers still carried it in their own way, and nothing in the repo said a
python consumer must not. The failure was found by a full cycle dying at four
different layers (t_f4bd4e9b, measured on test/107):

  * `tools/record_source_freshness.load_profile_dsn()` sent the *Jinja template
    text* as the password (retention's at-rest sensor died in 5 s);
  * `semantic_serve.profile_connection_kwargs()` did the same on `serve`;
  * `grocery_ingest_api.EDW_CONN` read `os.getenv("POSTGRES_PASSWORD", "")`;
  * `airflow/dbt/grocery/tools/check_customer_tests_are_live.py` built a fourth
    connection dict.

`airflow/dags/tools/edw.py` is now the ONE owner: it yaml-loads dbt's own
`profiles.yml`, renders the `env_var(...)` password, refuses an empty credential
and opens the connection. Every consumer imports it. This audit is the rule that
keeps it that way, offline and without a database.

WHAT IT FLAGS (each finding is `<file>:<line>: <rule>: <why>`)
--------------------------------------------------------------
  password-literal       a string literal assigned to a `password` key (dict entry
                         or `password=` kwarg) — e.g. `{"password": "…"}`.
  published-default      `getenv`/`environ.get` of POSTGRES_PASSWORD with a
                         non-empty default, i.e. a fallback to a value the repo
                         publishes.
  url-literal            an EDW connection URL whose password segment is a literal
                         (user or host `postgres`, or the published literal),
                         instead of an interpolation or `edw.dsn()`.
  pgpassword-literal     `PGPASSWORD=<value>` baked into a string (pass it by NAME
                         from the environment instead).
  template-no-renderer   a `{{ env_var(...) }}` template plus a `psycopg2.connect`
                         call in a file that never imports the renderer
                         (`edw.resolve_profile_value`) — the exact t_f4bd4e9b bug:
                         yaml-loaded template text handed to libpq as a password.
  profile-yaml-no-owner  a file that yaml-loads dbt's own `profiles.yml` (or reads a
                         `password` key out of a yaml document) AND reaches
                         `psycopg2.connect` without importing the owner. This is the
                         shape the template rule CANNOT see — there is no
                         `{{ env_var(` literal in the file, the template arrives from
                         the profile. It is exactly what
                         `record_source_freshness.load_profile_dsn()` and
                         `semantic_serve.profile_connection_kwargs()` shipped, and
                         `yaml.safe_load` renders nothing, so libpq was handed the
                         template text (t_f4bd4e9b; review round 1 on t_e80cce98).
  credential-env-read    under `airflow/` only: POSTGRES_PASSWORD read straight
                         from the environment anywhere but `tools/edw.py`.

Docstrings and comments are not code: a docstring that QUOTES the old defect (the
guard suite is full of them) is never a finding. The scan is AST-based for exactly
that reason.

SCOPE
-----
Every `*.py` under `airflow/` and `superset/` of the tree the script lives in, by
layout (`<tree>/e2e-testing/lib/this_file` -> `<tree>`), NOT by the nearest `.git`
— the worktree and the deployed slot tree both have to scan themselves. `--root`
overrides it.

usage: python3 audit_python_credentials.py [--root <tree>] [--list-files]
exit 0 = no findings, 1 = at least one finding, 2 = bad usage
"""
from __future__ import annotations

import argparse
import ast
import re
import sys
from pathlib import Path

TREES = ("airflow", "superset")

# The one module allowed to resolve the credential itself.
OWNER = "airflow/dags/tools/edw.py"

# A literal password in a URL: scheme://user:PASSWORD@host — the password segment
# must be non-empty and contain no interpolation/format marker.
# Scoped to the EDW by identity — user `postgres` (the superuser), host `postgres`
# (the service name), or the published literal itself — because the source
# database's DSN is a different credential with a different policy, and the
# URL-quoting fixtures in the guard suite use literals on purpose.
_URL_LITERAL = re.compile(
    r"(?i)\bpostgres(?:ql)?(?:\+[a-z0-9_]+)?://"
    r"(?P<user>[^/\s:@]+):(?P<pw>[^@/\s]+)@(?P<host>[^/\s:]+)")
# Values the repo publishes; a password equal to one of them is not a credential.
_PUBLISHED_PASSWORDS = {"postgres"}
# Anything that shows the value comes from somewhere else.
_INTERPOLATED = re.compile(r"[{}%$]")
# PGPASSWORD=<something> inside a string.
_PGPASSWORD = re.compile(r"(?<![A-Za-z0-9_])PGPASSWORD=(?P<v>[^\s'\";]+)")
_SHELL_REFERENCE = re.compile(r"^(\$|`|\"|'|%)")
_ENV_VAR_TEMPLATE = re.compile(r"\{\{\s*env_var\(")
_PASSWORD_KEYS = {"password", "passwd", "pwd", "pgpassword"}
_ENV_GETTERS = {"os.getenv", "getenv", "os.environ.get", "environ.get"}
# yaml entry points. `load` alone is NOT enough (json.load shares the name), so a
# bare `load`/`load_all` only counts when the receiver is called something like yaml.
_YAML_LOAD_ATTRS = {"safe_load", "full_load", "safe_load_all"}
# What a dbt profile document is called on disk; the shape that shipped yaml-loaded
# exactly this file.
_PROFILE_DOC_NAMES = ("profiles.yml", "profiles.yaml")


def dotted(node: ast.AST) -> str:
    """`os.environ.get(...)` -> 'os.environ.get'; a bare name -> 'getenv'."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return ""


def docstring_ids(tree: ast.AST) -> set[int]:
    """id() of every docstring Constant, so a quoted defect is not a finding."""
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef,
                             ast.AsyncFunctionDef)):
            body = getattr(node, "body", None) or []
            if body and isinstance(body[0], ast.Expr) \
                    and isinstance(body[0].value, ast.Constant) \
                    and isinstance(body[0].value.value, str):
                ids.add(id(body[0].value))
    return ids


def _const_str(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _call_arg(node: ast.Call, index: int, keyword: str) -> ast.AST | None:
    if len(node.args) > index:
        return node.args[index]
    for kw in node.keywords:
        if kw.arg == keyword:
            return kw.value
    return None


def _is_yaml_loader(node: ast.AST) -> bool:
    """`yaml.safe_load(...)` / `y.safe_load(...)` / `yaml.load(...)`, not `json.load`."""
    if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
        return False
    attr = node.func.attr
    if attr in _YAML_LOAD_ATTRS:
        return True
    if attr in ("load", "load_all"):
        return "yaml" in dotted(node.func.value).lower()
    return False


def _password_key_read(node: ast.AST) -> bool:
    """`doc["password"]` / `doc.get("password")` — a credential pulled out of a doc."""
    if isinstance(node, ast.Subscript):
        key = _const_str(node.slice)
        return bool(key) and key.lower() in _PASSWORD_KEYS
    if isinstance(node, ast.Call) and dotted(node.func).endswith(".get"):
        first = _call_arg(node, 0, "key")
        key = _const_str(first) if first is not None else None
        return bool(key) and key.lower() in _PASSWORD_KEYS
    return False


def scan_file(path: Path, rel: str) -> list[tuple[str, int, str, str]]:
    """All findings in one file, as (rel, lineno, rule, message)."""
    try:
        source = path.read_text(encoding="utf-8", errors="replace")
        tree = ast.parse(source, filename=str(path))
    except SyntaxError as exc:
        return [(rel, exc.lineno or 0, "unparseable",
                 f"cannot parse this file ({exc.msg}) — the credential audit "
                 f"cannot clear it")]

    findings: list[tuple[str, int, str, str]] = []
    docs = docstring_ids(tree)
    is_owner = rel == OWNER

    def add(node: ast.AST, rule: str, message: str) -> None:
        findings.append((rel, getattr(node, "lineno", 0), rule, message))

    # Does this file reach libpq directly, and does it know the renderer?
    psycopg2_connect = False
    uses_renderer = False
    yaml_loads: list[ast.Call] = []
    connect_lines: list[int] = []
    reads_password_key = False
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and dotted(node.func) == "psycopg2.connect":
            psycopg2_connect = True
            connect_lines.append(node.lineno)
        if isinstance(node, ast.Name) and node.id in ("resolve_profile_value",
                                                      "edw", "profile_params"):
            uses_renderer = True
        if isinstance(node, ast.Import):
            if any(a.name == "edw" or a.name.endswith(".edw") for a in node.names):
                uses_renderer = True
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[-1] == "edw":
            uses_renderer = True
        if isinstance(node, ast.Call) and _is_yaml_loader(node):
            yaml_loads.append(node)
        if _password_key_read(node):
            reads_password_key = True

    # ---- the shape the template rule cannot see ---------------------------
    # dbt's own profile yaml-loaded in-file, and the resulting document handed to
    # libpq: no `{{ env_var(` literal exists here (the template arrives from the
    # profile), which is precisely why record_source_freshness and semantic_serve
    # passed the old rule while sending the template text as the password.
    if yaml_loads and connect_lines and not uses_renderer and not is_owner:
        names_profile = any(
            isinstance(n, ast.Constant) and isinstance(n.value, str)
            and any(doc in n.value for doc in _PROFILE_DOC_NAMES)
            for n in ast.walk(tree) if id(n) not in docs)
        if names_profile or reads_password_key:
            # Anchor on the yaml load that feeds the connection, so `here` is the
            # line a reader has to change.
            anchor = yaml_loads[0]
            earlier = [y for y in yaml_loads if y.lineno < min(connect_lines)]
            if earlier:
                anchor = earlier[-1]
            add(anchor, "profile-yaml-no-owner",
                "dbt's own profile is yaml-loaded here and this file reaches "
                "psycopg2.connect at line " + ", ".join(str(x) for x in connect_lines)
                + " without importing the owner. yaml renders nothing, so the "
                  "{{ env_var(...) }} text is sent as the password (t_f4bd4e9b, "
                  "where retention died in 5 s). Use edw.profile_params() / "
                  "edw.connect()")

    for node in ast.walk(tree):
        # ---- a string literal in the file --------------------------------
        if isinstance(node, ast.Constant) and id(node) not in docs:
            value = _const_str(node)
            if value is None:
                continue
            match = _URL_LITERAL.search(value)
            if match and not _INTERPOLATED.search(match.group("pw")):
                is_edw = (match.group("user").lower() == "postgres"
                          or match.group("host").lower() == "postgres"
                          or match.group("pw") in _PUBLISHED_PASSWORDS)
                if is_edw:
                    add(node, "url-literal",
                        "an EDW connection URL carries a literal password; build "
                        "it from edw.dsn() or read it from the environment")
            for pg in _PGPASSWORD.finditer(value):
                if not _SHELL_REFERENCE.match(pg.group("v")):
                    add(node, "pgpassword-literal",
                        "PGPASSWORD=<value> is baked into a string; pass the "
                        "variable by NAME and let the environment supply it")
                    break
            if _ENV_VAR_TEMPLATE.search(value) and psycopg2_connect and not uses_renderer:
                add(node, "template-no-renderer",
                    "a dbt env_var() template reaches psycopg2.connect in a file "
                    "that never imports the renderer; this sends the template text "
                    "as the password (t_f4bd4e9b). Use edw.connect()")

        # ---- a password key holding a literal ----------------------------
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values):
                name = _const_str(key) if key is not None else None
                if name and name.lower() in _PASSWORD_KEYS:
                    literal = _const_str(value)
                    if literal:
                        add(value, "password-literal",
                            f'"{name}" is a hard-coded password; resolve the EDW '
                            f"credential through {OWNER}")
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg and kw.arg.lower() in _PASSWORD_KEYS and _const_str(kw.value):
                    add(kw.value, "password-literal",
                        f"{kw.arg}= is a hard-coded password; resolve the EDW "
                        f"credential through {OWNER}")

        # ---- a credential read with a published fallback ------------------
        if isinstance(node, ast.Call):
            name = dotted(node.func)
            if name in _ENV_GETTERS:
                first = _call_arg(node, 0, "")
                var = _const_str(first) if first is not None else None
                if var == "POSTGRES_PASSWORD":
                    default = _call_arg(node, 1, "default")
                    fallback = _const_str(default) if default is not None else None
                    if fallback:
                        add(node, "published-default",
                            "POSTGRES_PASSWORD falls back to a published literal "
                            "when it is unset; require the variable instead")
                    if not is_owner and rel.startswith("airflow/"):
                        add(node, "credential-env-read",
                            f"POSTGRES_PASSWORD is read here; {OWNER} is its one "
                            f"owner — import connect()/profile_params() from it")
        # os.environ["POSTGRES_PASSWORD"]
        if isinstance(node, ast.Subscript):
            if dotted(node.value) in ("os.environ", "environ") \
                    and _const_str(node.slice) == "POSTGRES_PASSWORD" \
                    and not is_owner and rel.startswith("airflow/"):
                add(node, "credential-env-read",
                    f"POSTGRES_PASSWORD is read here; {OWNER} is its one owner")

    return findings


def python_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for tree in TREES:
        base = root / tree
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            files.append(path)
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fail on a hard-coded or locally-resolved EDW credential in "
                    "python (t_e80cce98).")
    parser.add_argument("--root", help="tree to scan (default: by layout)")
    parser.add_argument("--list-files", action="store_true",
                        help="print every scanned file, one per line")
    args = parser.parse_args(argv)

    if args.root:
        root = Path(args.root).resolve()
    else:
        # by layout: <tree>/e2e-testing/lib/this_file -> <tree>
        root = Path(__file__).resolve().parents[2]
    if not root.is_dir():
        print(f"audit_python_credentials: not a tree: {root}", file=sys.stderr)
        return 2

    files = python_files(root)
    if not files:
        print(f"audit_python_credentials: no *.py under "
              f"{', '.join(str(root / t) for t in TREES)}", file=sys.stderr)
        return 2

    findings: list[tuple[str, int, str, str]] = []
    for path in files:
        rel = path.relative_to(root).as_posix()
        if args.list_files:
            print(rel)
        findings.extend(scan_file(path, rel))

    for rel, line, rule, message in findings:
        print(f"{rel}:{line}: {rule}: {message}")

    print(f"audit_python_credentials: scanned {len(files)} python files under "
          f"{'/'.join(TREES)}/ — {len(findings)} finding(s)")
    if findings:
        print("FAIL the EDW credential must be resolved by "
              f"{OWNER}; these files bypass it")
        return 1
    print("PASS no python consumer carries or re-resolves the EDW credential")
    return 0


if __name__ == "__main__":
    sys.exit(main())
