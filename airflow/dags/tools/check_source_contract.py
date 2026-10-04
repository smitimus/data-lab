"""Definitive SOURCE_RELATIONS <-> verisim schema.sql contract check.

Reads BOTH sides from committed/committed-equivalent bytes:
  - data-lab registry:  git show <rev>:airflow/dags/grocery_ingest_api.py  (ast-parsed)
  - verisim schema:     the published image's schema.sql, or the repo checkout

Usage: contract_check.py <data-lab-repo> <dag-rev> <schema.sql path> [--json out.json]
"""
import ast, json, re, subprocess, sys

CONTROL_PREFIX = 'control.'


def git_show(repo, rev, path):
    r = subprocess.run(['git', '-C', repo, 'show', '%s:%s' % (rev, path)],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit("cannot read %s:%s\n%s" % (rev, path, r.stderr))
    return r.stdout


def parse_registry(src):
    """ast-parse SOURCE_RELATIONS and TABLE_CONFIGS. Never regex the keys:
    a regex over the whole file also matches unrelated tables in data-lab's own
    dbt project (that produced 6 phantom 'source relations' once already)."""
    tree = ast.parse(src)
    out = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for t in node.targets:
                name = getattr(t, 'id', None)
                if name in ('SOURCE_RELATIONS', 'TABLE_CONFIGS'):
                    try:
                        out[name] = ast.literal_eval(node.value)
                    except (ValueError, SyntaxError):
                        pass
    return out


def parse_schema(sql):
    return set(re.findall(
        r'CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z_]+\.[a-z_]+)', sql, re.I))


def parse_api_routes(sql):
    """Every path an ``@app.get`` declares in verisim's ``base/api/main.py``.

    ast-parsed rather than regexed, for the same reason as ``parse_registry``: a
    regex over the file also matches route strings inside docstrings and comments.
    Only a decorator whose *call* is ``.get(<string literal>)`` counts.
    """
    tree = ast.parse(sql)
    routes = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for dec in node.decorator_list:
            if not isinstance(dec, ast.Call) or not dec.args:
                continue
            fn = dec.func
            name = getattr(fn, 'attr', None) or getattr(fn, 'id', None)
            if name != 'get' or not isinstance(dec.args[0], ast.Constant):
                continue
            lit = dec.args[0].value
            if isinstance(lit, str) and lit.startswith('/'):
                routes.add(lit)
    return routes


def route_spellings(api_path):
    """Every verisim spelling this data-lab path could legitimately be declared as.

    verisim's api declares industry-scoped routes under TWO conventions and BOTH
    appear on origin/main: parameterised (``@{industry}/hr/locations``) and literal
    (``/grocery/pos/departments``), the literal form carrying the grocery-only
    routes. A data-lab path must therefore match either, and the check has to
    compare against the union.

    Measured 2026-10-04: normalising every path to the parameterised form alone
    reported 28 of 41 live routes as absent, which is noise. Comparing raw strings
    in the other direction reports all 41. Only the union yields the real count.

    The query string is dropped first: ``/grocery/pos/coupons?active_only=false``
    carries a parameter, not part of the path.
    """
    bare = api_path.split('?', 1)[0]
    segs = bare.strip('/').split('/', 1)
    if len(segs) == 2:
        return {'/{industry}/' + segs[1], '/' + segs[0] + '/' + segs[1]}
    return {bare}


def main():
    repo, rev = sys.argv[1], sys.argv[2]
    # every schema_path after the rev is one verisim schema.sql. verisim has
    # several (grocery/, support/, gas-station/): the DAG ingests relations from
    # more than one, and comparing the registry against grocery/schema.sql
    # alone reports the support routes as phantom entries that break a load.
    schema_paths = [p for p in sys.argv[3:] if p.endswith('.sql')]
    # verisim's base/api/main.py, if given. The routes are the OTHER half of the
    # contract: a relation can be declared in schema.sql and still be unservable,
    # because the API exposes it under no @app.get. That is not hypothetical —
    # it is the t_28b047b8 stall, where six relations existed in every schema.sql
    # yet answered HTTP 404 for two hours a run.
    api_path = None
    if '--api' in sys.argv:
        api_path = sys.argv[sys.argv.index('--api') + 1]
    out_json = None
    if '--json' in sys.argv:
        out_json = sys.argv[sys.argv.index('--json') + 1]

    src = git_show(repo, rev, 'airflow/dags/grocery_ingest_api.py')
    reg = parse_registry(src)
    sr, tc = reg.get('SOURCE_RELATIONS', {}), reg.get('TABLE_CONFIGS', [])

    ingested = set(sr.values())
    # cross-check: every configured table must have a relation, and vice versa
    cfg_names = {c[0] for c in tc}

    tables = set()
    for sp in schema_paths:
        tables |= parse_schema(open(sp).read())

    unjoined = sorted(cfg_names - set(sr))
    not_cfg = sorted(set(sr) - cfg_names)

    control = sorted(t for t in tables if t.startswith(CONTROL_PREFIX))
    uningested = sorted(tables - ingested)
    uningested_business = [t for t in uningested if not t.startswith(CONTROL_PREFIX)]
    phantom = sorted(ingested - tables)   # THE direction that breaks a load

    # The route half. Reported separately from `phantom` because the two mean
    # different things to whoever reads it: a phantom entry is a relation verisim
    # has never heard of, while an unrouted entry is a relation verisim HAS and
    # does not expose. The second is the more common failure, because building a
    # source feature and merging it are separate acts (t_57b1a1ab shipped the
    # generator + the DDL + the routes together and only ever got merged here).
    unrouted = []
    api_routes = set()
    if api_path:
        api_routes = parse_api_routes(open(api_path).read())
        for row in tc:
            task_id, api_entry = row[0], row[1]
            if not (route_spellings(api_entry) & api_routes):
                unrouted.append({'task_id': task_id, 'api_path': api_entry,
                                 'relation': sr.get(task_id)})
    unrouted.sort(key=lambda d: d['task_id'])

    result = {
        'dag_rev': rev,
        'registry_entries': len(sr),
        'distinct_relations': len(ingested),
        'table_configs': len(tc),
        'source_create_tables': len(tables),
        'registry_entries_with_no_source_table': phantom,
        'table_configs_without_relation': unjoined,
        'relations_without_table_config': not_cfg,
        'source_tables_not_ingested_all': uningested,
        'source_tables_not_ingested_business': uningested_business,
        'control_tables_intentionally_skipped': control,
        'source_api_routes_parsed': len(api_routes),
        'registry_entries_with_no_api_route': unrouted,
    }

    print("registry entries                    : %d" % result['registry_entries'])
    print("CREATE TABLE in source schema      : %d" % result['source_create_tables'])
    print("registry entries with NO table     : %d %s" % (
        len(phantom), '<- breaks a load if > 0' if phantom else '(sound)'))
    print("TABLE_CONFIGS w/o SOURCE_RELATIONS : %d %s" % (
        len(unjoined), unjoined if unjoined else ''))
    print("source tables NOT ingested (biz)   : %d %s" % (
        len(uningested_business), uningested_business))
    print("control.* intentionally skipped    : %d %s" % (len(control), control))

    if api_path:
        print("@app.get routes parsed in API     : %d" % len(api_routes))
        print("registry entries with NO route     : %d %s" % (
            len(unrouted), '<- 404s at the readiness sensor' if unrouted
            else '(sound)'))
        for row in unrouted:
            print("    %-32s %s  (%s)" % (
                row['task_id'], row['api_path'], row['relation']))

    if out_json:
        with open(out_json, 'w') as f:
            json.dump(result, f, indent=2)
        print("wrote %s" % out_json)
    return result


if __name__ == '__main__':
    main()