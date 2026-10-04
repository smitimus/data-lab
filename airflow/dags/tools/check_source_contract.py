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


def main():
    repo, rev = sys.argv[1], sys.argv[2]
    # every schema_path after the rev is one verisim schema.sql. verisim has
    # several (grocery/, support/, gas-station/): the DAG ingests relations from
    # more than one, and comparing the registry against grocery/schema.sql
    # alone reports the support routes as phantom entries that break a load.
    schema_paths = [p for p in sys.argv[3:] if p.endswith('.sql')]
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

    if out_json:
        with open(out_json, 'w') as f:
            json.dump(result, f, indent=2)
        print("wrote %s" % out_json)
    return result


if __name__ == '__main__':
    main()