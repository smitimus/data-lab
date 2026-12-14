#!/usr/bin/env python3
"""
audit_superset_logins.py — no Superset login consumer may carry a published
password default
==========================================================================
WHY THIS EXISTS (t_3431ab85)
----------------------------
`generate-secrets.sh` rotates `SUPERSET_ADMIN_PASSWORD` into `global.env` on every
fresh install, and `superset-init` creates the admin user with it. Three families of
consumer still authenticated with the published `admin` pair, and NOTHING in the
tree would have failed on any of them (card t_f1603425 measured all three on the
first fresh sandbox, pr-1/140):

  * `superset/create_{grocery_ops,missing,data_quality,support_ops}_dashboard.py`
    carried module-level `USERNAME`/`PASSWORD` literals — `superset-setup` exited 1
    and **0 of 10+ dashboards were seeded**;
  * `superset/verify_dashboard_charts.py` defaulted `--password` to the published
    literal — the chart-data gate answered 401 and turned `verify_seed.sh` red;
  * `e2e-testing/dom-scan.js` fell back with `env.SUPERSET_PASSWORD || '<published>'`
    — the DOM gate could not log in and reported a platform failure.

The fixes are in the tree (c4f9545, 017764a, 56b9b9f). This audit is the RULE that
keeps them there; `e2e-testing/test-superset-login-credential.sh` is the suite that
runs it with red controls in both directions, and covers the JavaScript half too.

WHAT IT FLAGS (each finding is `<file>:<line>: <rule>: <why>`)
--------------------------------------------------------------
  login-password-literal    a string literal written into a password-shaped name
                            (`PASSWORD = "<literal>"`, `self.password = "<literal>"`).
  login-password-default    a string literal — or a module constant bound to one —
                            used as the DEFAULT of the login password: a function
                            parameter default (`password="<literal>"`), an argparse
                            `--password` default (`default=PASSWORD`), or any
                            password-shaped keyword argument.
  login-published-fallback  `os.environ.get("<KEY>", "<literal>")` / `os.getenv` for a
                            password-shaped key: the value the repo publishes is the
                            fallback, which authenticates exactly where the rotation
                            happened.
  login-credential-source   the login call's password resolves from nowhere
                            identifiable: not the environment
                            (`SUPERSET_ADMIN_PASSWORD`), not `--pw-stdin`, not the
                            owner helper (`setup.admin_password()`), and not a
                            parameter of the function that logs in.

An EMPTY (or whitespace-only) literal is not a credential and is not a finding of
rules 1-3 — `password=""` cannot authenticate. A file whose only password is empty
still fails `login-credential-source`, so the exemption costs no coverage.

Only files that POST `/api/v1/security/login` are judged: detection is per module
(the endpoint literal AND a `post`/`request("POST")` call in the same file), so a
module with no login is not a finding here. `audit_python_credentials.py` owns the
libpq shapes, and a literal that is neither is nobody's credential (see its part 4d
negative control). Docstrings and comments are never findings: the scan is
AST-based for exactly that reason.

SCOPE
-----
Every `*.py` under `<tree>/superset/` (recursively). The tree comes from the
script's own layout (`<tree>/e2e-testing/lib/this_file` -> `<tree>`), not from the
nearest `.git` — a worktree and a deployed slot both have to scan themselves.
`--root` overrides it.

usage: python3 audit_superset_logins.py [--root <tree>] [--list-files]
                                        [--only <rel[,rel...]>]
exit 0 = every login consumer resolves the credential and carries no literal default
exit 1 = at least one finding
exit 2 = bad usage, or a tree with no login consumer to judge (a vacuous pass)
"""
from __future__ import annotations

import argparse
import ast
import sys
from pathlib import Path

TREE = "superset"
LOGIN_PATH = "/api/v1/security/login"
# The credential's owner: the module that reads the environment variable and
# refuses when it is absent. Consumers import its helper; they never re-spell the
# literal.
OWNER = "superset/setup.py"
OWNER_HELPER = "admin_password"
# Environment names a login may resolve from. `SUPERSET_ADMIN_PASSWORD` is the one
# generate-secrets.sh rotates; the shorter name is the e2e harness's.
ENV_KEYS = ("SUPERSET_ADMIN_PASSWORD", "SUPERSET_PASSWORD")
STDIN_FLAG = "--pw-stdin"
# A name holding the login password. Matched case-insensitively; the `_PASSWORD`
# / `_PASS` suffixes cover SUPERSET_ADMIN_PASSWORD and friends.
PASSWORD_NAMES = {
    "password", "passwd", "pwd", "pw", "pass",
    "superset_password", "superset_pass", "superset_admin_password",
    "admin_password", "admin_pass",
}
PASSWORD_SUFFIXES = ("_PASSWORD", "_PASSWD", "_PASS", "_PWD")
_ENV_GETTERS = {"os.getenv", "getenv", "os.environ.get", "environ.get"}


def is_password_name(name: str) -> bool:
    if not name:
        return False
    if name.lower() in PASSWORD_NAMES:
        return True
    return name.upper().endswith(PASSWORD_SUFFIXES)


def dotted(node: ast.AST) -> str:
    """`os.environ.get(...)` -> 'os.environ.get'; a bare name -> 'getenv'."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def call_name(node: ast.Call) -> str:
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    if isinstance(node.func, ast.Name):
        return node.func.id
    return ""


def const_str(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def credential_text(node: ast.AST | None) -> str | None:
    """The literal a password slot carries, or None when it carries no credential.

    An empty/whitespace-only literal cannot authenticate, so it is not the
    published-pair defect these rules are about (rule 4 still requires a source).
    """
    text = const_str(node)
    if text is None or not text.strip():
        return None
    return text


def _is_login_post(call: ast.Call) -> bool:
    """A call that POSTs the login endpoint — the URL literal is in the call."""
    name = call_name(call)
    if name not in ("post", "request"):
        return False
    if name == "request":
        first = const_str(call.args[0]) if call.args else None
        if not first or first.upper() != "POST":
            return False
    return any(const_str(n) is not None and LOGIN_PATH in (const_str(n) or "")
               for n in ast.walk(call))


def _login_password_exprs(call: ast.Call) -> list[ast.AST]:
    """The expressions a login post sends as the password (kwarg or json dict)."""
    out: list[ast.AST] = []
    for kw in call.keywords:
        if kw.arg and is_password_name(kw.arg):
            out.append(kw.value)
        elif kw.arg in ("json", "data") and isinstance(kw.value, ast.Dict):
            for key, value in zip(kw.value.keys, kw.value.values):
                if const_str(key) is not None and is_password_name(const_str(key) or ""):
                    out.append(value)
    return out


def _enclosing_params(tree: ast.AST) -> dict[int, set[str]]:
    """Map every node's id() to the parameter names of its enclosing functions."""
    params: dict[int, set[str]] = {}

    def visit(node: ast.AST, current: set[str]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names = {a.arg for a in node.args.args + node.args.kwonlyargs}
            names |= {a.arg for a in (node.args.posonlyargs or [])}
            for extra in (node.args.kwarg, node.args.vararg):
                if extra is not None:
                    names.add(extra.arg)
            current = current | names
        params[id(node)] = current
        for child in ast.iter_child_nodes(node):
            visit(child, current)

    visit(tree, set())
    return params


def _literal_module_constants(tree: ast.Module) -> dict[str, tuple[int, str]]:
    """Module-level `NAME = "<literal>"` assignments: name -> (line, value)."""
    out: dict[str, tuple[int, str]] = {}
    for node in tree.body:
        targets: list = []
        value: ast.AST | None = None
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        text = credential_text(value)
        if text is None:
            continue
        for target in targets:
            if isinstance(target, ast.Name):
                out[target.id] = (node.lineno, text)
    return out


class Findings:
    def __init__(self) -> None:
        self.rows: list[tuple[str, int, str, str]] = []

    def add(self, rel: str, line: int, rule: str, why: str) -> None:
        self.rows.append((rel, line, rule, why))

    def __len__(self) -> int:
        return len(self.rows)


def scan_module(rel: str, src: str) -> tuple[list[int] | None, list[str], Findings] | None:
    """(login lines, credential sources, findings) for one module, or None.

    `login lines` is None when the module could not be parsed: it may or may not
    be a login consumer, so it is reported (fail closed) but never counted as one.
    """
    try:
        tree = ast.parse(src, filename=rel)
    except SyntaxError as e:
        f = Findings()
        f.add(rel, e.lineno or 0, "unparseable",
              f"the module does not parse ({e.msg}); the scan cannot judge it")
        return None, [], f

    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
    login_calls = [c for c in calls if _is_login_post(c)]
    mentions_login = any(const_str(n) is not None and LOGIN_PATH in (const_str(n) or "")
                         for n in ast.walk(tree))
    if not login_calls and not mentions_login:
        return None
    if not login_calls:
        # The endpoint is named but no POST was found: either the call is assembled
        # beyond recognition, or it is prose. Either way the file cannot be judged
        # as a consumer, so it is not counted.
        return None

    findings = Findings()
    login_lines = sorted({c.lineno for c in login_calls})

    # --- rule 1: a literal bound to a password-shaped name -------------------
    for node in ast.walk(tree):
        pairs: list[tuple[str, ast.AST, int]] = []
        if isinstance(node, ast.Assign):
            text = credential_text(node.value)
            if text is None:
                continue
            for target in node.targets:
                if isinstance(target, ast.Name):
                    pairs.append((target.id, node.value, node.lineno))
                elif isinstance(target, ast.Attribute):
                    pairs.append((target.attr, node.value, node.lineno))
                elif isinstance(target, ast.Subscript):
                    key = const_str(target.slice)
                    if key:
                        pairs.append((key, node.value, node.lineno))
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            if credential_text(node.value) is None:
                continue
            if isinstance(node.target, ast.Name):
                pairs.append((node.target.id, node.value, node.lineno))
        for name, _value, line in pairs:
            if is_password_name(name):
                findings.add(rel, line, "login-password-literal",
                             f"`{name}` is bound to a string literal; the slot's "
                             f"credential is SUPERSET_ADMIN_PASSWORD "
                             f"(rotate per host, resolve at use)")

    # --- rule 2: a literal as the DEFAULT of the login password --------------
    consts = _literal_module_constants(tree)

    def literal_default(value: ast.AST) -> str | None:
        text = credential_text(value)
        if text is not None:
            return text
        if isinstance(value, ast.Name) and value.id in consts:
            return consts[value.id][1]
        return None

    # ...and the same literal written straight into the login's own payload.
    for call in login_calls:
        for expr in _login_password_exprs(call):
            if credential_text(expr) is not None:
                findings.add(rel, getattr(expr, "lineno", 0), "login-password-literal",
                             "the login call sends a string literal as the password")

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            args = node.args
            positional = list(getattr(args, "posonlyargs", [])) + list(args.args)
            for arg, default in zip(positional[len(positional) - len(args.defaults):],
                                    args.defaults):
                if is_password_name(arg.arg) and literal_default(default) is not None:
                    findings.add(rel, default.lineno, "login-password-default",
                                 f"`{arg.arg}` (parameter of `{node.name}`) defaults to a "
                                 f"published literal")
            for arg, default in zip(args.kwonlyargs, args.kw_defaults):
                if default is not None and is_password_name(arg.arg) \
                        and literal_default(default) is not None:
                    findings.add(rel, default.lineno, "login-password-default",
                                 f"`{arg.arg}` (parameter of `{node.name}`) defaults to a "
                                 f"published literal")
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg and is_password_name(kw.arg) \
                        and literal_default(kw.value) is not None:
                    findings.add(rel, kw.value.lineno, "login-password-default",
                                 f"`{kw.arg}=` carries a published literal")
            # argparse: the flag name is the password slot, `default=` its value.
            if call_name(node) == "add_argument" and node.args:
                flag = const_str(node.args[0]) or ""
                if is_password_name(flag.lstrip("-")):
                    for kw in node.keywords:
                        if kw.arg != "default":
                            continue
                        if literal_default(kw.value) is not None:
                            how = ("the module constant "
                                   f"`{kw.value.id}`" if isinstance(kw.value, ast.Name)
                                   and kw.value.id in consts else "a published literal")
                            findings.add(rel, kw.value.lineno, "login-password-default",
                                         f"`{flag}` defaults to {how}; it must come from "
                                         f"the environment or stdin")

    # --- rule 3: an environment read with a published fallback ---------------
    for node in calls:
        if dotted(node.func) not in _ENV_GETTERS or not node.args:
            continue
        key = const_str(node.args[0])
        if not key or not is_password_name(key):
            continue
        if len(node.args) >= 2 and literal_default(node.args[1]) is not None:
            findings.add(rel, node.lineno, "login-published-fallback",
                         f"`{key}` falls back to a string literal — a host that did "
                         f"not rotate it authenticates with a published value")

    # --- rule 4: the password has to come from SOMEWHERE ---------------------
    params = _enclosing_params(tree)
    sources: list[str] = []
    for node in calls:
        if dotted(node.func) in _ENV_GETTERS and node.args:
            key = const_str(node.args[0])
            if key in ENV_KEYS:
                sources.append(f"env {key}")
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id == OWNER_HELPER \
                and isinstance(node.ctx, ast.Load):
            sources.append(f"owner helper {OWNER_HELPER}()")
        elif isinstance(node, ast.Attribute) and node.attr == OWNER_HELPER \
                and isinstance(node.ctx, ast.Load):
            # `setup.admin_password()` — the module-qualified spelling of the same
            # owner call, and the one the estate's pre-push scan accepts: a bare
            # `=` followed by the unqualified 14-character identifier is a
            # `secret-assignment` finding; a dotted receiver is not.
            sources.append(f"owner helper {dotted(node.value)}.{OWNER_HELPER}()")
        elif const_str(node) == STDIN_FLAG:
            sources.append(f"stdin {STDIN_FLAG}")
    enclosing = set()
    for call in login_calls:
        enclosing |= params.get(id(call), set())
    for expr in (e for call in login_calls for e in _login_password_exprs(call)):
        if isinstance(expr, ast.Name) and expr.id in enclosing:
            sources.append(f"explicit argument `{expr.id}`")
    sources = sorted(set(sources))
    if not sources:
        findings.add(rel, login_lines[0], "login-credential-source",
                     "the login password resolves from no environment variable, no "
                     "stdin flag, no owner helper and no parameter — it can only be "
                     "a value the file carries")

    return login_lines, sources, findings


def login_consumers(root: Path) -> list[Path]:
    base = root / TREE
    if not base.is_dir():
        return []
    return sorted(p for p in base.rglob("*.py")
                  if "__pycache__" not in p.parts)


def main(argv: list[str]) -> int:
    here = Path(__file__).resolve()
    default_root = here.parents[2]
    ap = argparse.ArgumentParser(description="Superset login credential audit")
    ap.add_argument("--root", default=str(default_root))
    ap.add_argument("--list-files", action="store_true")
    ap.add_argument("--only", default=None,
                    help="restrict the scan to these repo-relative paths (comma separated)")
    args = ap.parse_args(argv)

    root = Path(args.root).resolve()
    if not (root / TREE).is_dir():
        print(f"audit_superset_logins: no {TREE}/ under {root} — nothing to judge",
              file=sys.stderr)
        return 2

    files = login_consumers(root)
    if args.only:
        wanted = {p.strip() for p in args.only.split(",") if p.strip()}
        picked = [p for p in files if p.relative_to(root).as_posix() in wanted]
        if not picked:
            print(f"audit_superset_logins: --only matched no scanned file "
                  f"({', '.join(sorted(wanted))})", file=sys.stderr)
            return 2
        files = picked

    consumers: list[tuple[str, list[int], list[str]]] = []
    all_findings = Findings()
    for path in files:
        rel = path.relative_to(root).as_posix()
        try:
            src = path.read_text(encoding="utf-8")
        except OSError as e:
            print(f"audit_superset_logins: cannot read {rel}: {e}", file=sys.stderr)
            return 2
        scanned = scan_module(rel, src)
        if scanned is None:
            continue
        lines, sources, findings = scanned
        if lines is not None:
            consumers.append((rel, lines, sources))
        all_findings.rows.extend(findings.rows)

    if not consumers and not all_findings:
        print(f"audit_superset_logins: no file under {root}/{TREE} posts "
              f"{LOGIN_PATH} — the scan judged nothing", file=sys.stderr)
        return 2

    if args.list_files:
        for rel, lines, sources in consumers:
            site = ",".join(str(n) for n in lines)
            print(f"    {rel}: login at {site}; resolves: {', '.join(sources) or 'NOTHING'}")
    else:
        for rel, lines, sources in consumers:
            site = ",".join(str(n) for n in lines)
            print(f"  {rel}:{site}  <- {', '.join(sources) or 'NOTHING'}")

    for rel, line, rule, why in all_findings.rows:
        print(f"{rel}:{line}: {rule}: {why}")

    offenders = {rel for rel, _line, _rule, _why in all_findings.rows}
    if all_findings:
        scope = (f"{len(offenders)} of {len(consumers)} login consumer(s)"
                 if consumers else "a file the scan could not judge")
        print(f"audit_superset_logins: FAIL {len(all_findings)} finding(s) in "
              f"{scope} under {TREE}/ "
              f"— the Superset admin credential is per host (SUPERSET_ADMIN_PASSWORD, "
              f"rotated by generate-secrets.sh) and its owner is {OWNER}")
        return 1
    print(f"audit_superset_logins: PASS {len(consumers)} login consumer(s) under "
          f"{TREE}/ resolve the admin credential and carry no literal default")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
