# run_marts must fail loudly on a stale manifest, not hang on one

CT107, 2026-10-04. Card `t_d6becfa5`. Follow-up to `t_01f26fcf`
(`docs/run-marts-timeout-and-the-five-mart-errors.md`), whose diagnosis this
card verified and then partly corrected.

## What shipped

`airflow/dags/tools/check_manifest_matches_files.py`, run inside the
`run_marts` task ahead of `dbt run` and chained with `&&`:

```python
bash_command=(
    "python /opt/airflow/dags/tools/check_manifest_matches_files.py"
    f" --project /opt/airflow/dbt/grocery && {DBT.format(cmd='run --select marts')}"
)
```

It asserts one invariant:

> for every enabled SQL node in this package,
> `manifest node['checksum']['checksum'] == sha256(<model file>, trailing newline stripped)`

and fails `rc=1` naming the node, the file, and both checksums. A manifest it
cannot read is `rc=2` — never `0`, and never reported as a disagreement.

Verified on the deployed 101-node project: **0 disagreements**, so it does not
cry wolf; **63 ms median** over 10 runs (3.1% of one ~2 s `dbt parse`), against
a task pinned at 30 minutes.

## The card's premise was wrong, and it changes the fix

`t_d6becfa5` and the doc it inherits both say dbt executed SQL reachable "only
via a leftover `target/run/` artifact left by a checkout that landed while a dbt
invocation was in flight". **That is falsified on evidence.** Four measurements,
all read-only on CT107:

**1. The checkout is 69 minutes late.** The artifact is dated from the reset
stamped `2026-10-04 07:51:10` UTC = **03:51:10 EDT**. The hang began at
**02:13:59 EDT** and was SIGTERMed at 03:11:45 EDT. The run that executed the
stale SQL had started 1h38m before that reset landed.

**2. HEAD at run time did not contain the stale SQL.** `git reflog` puts HEAD at
`41e72b6c` during both hangs (the reset to `54a8520d` was 05:42–05:50 EDT, again
after). `c4125774` — the commit that removed the subquery — **is** an ancestor of
`41e72b6c`:

```
$ git merge-base --is-ancestor c4125774 41e72b6c && echo YES
YES
$ git show 41e72b6c:.../mart_product_price_elasticity.sql | grep -c 'select ph.new_price'
0
```

So the model file on disk at run time was already clean.

**3. dbt skipped its parse and reused the cache.** For both hangs:

```
02:13:59  On model.grocery.mart_product_price_elasticity: /* {"app": "dbt", ...
02:16:36  Partial parsing enabled: 0 files deleted, 0 files added, 0 files changed.
02:16:36  Partial parsing enabled, no changes found, skipping parsing
02:42:34  On model.grocery.mart_product_price_elasticity: /* {"app": "dbt", ...
02:41:57  Partial parsing enabled: 0 files deleted, 0 files added, 0 files changed.
02:47:53  Partial parsing enabled: 0 files deleted, 4 files added, 1 files changed.
```

The parse that finally noticed the checkout is at **02:47:53** — after both
hangs.

**4. `target/` is gitignored** (`airflow/dbt/.gitignore:5`), so no checkout can
write into it. It changes only when dbt runs, and dbt writes it.

## What the mechanism actually is

**dbt executes each node's `raw_code` as held in `target/partial_parse.msgpack`.**
`target/run/` is an *output* artifact: dbt writes it and never reads it back to
execute anything. With partial parsing skipping, that cache holds a previous
generation's body — the only thing in the tree still disagreeing with the
checkout. It is why the hang was invisible: nothing in the log names the node as
wrong, so from the outside it read as "the mart layer got slower".

This kills approach 1 of the card. `rm -rf target/run`, or invalidating
`target/`, targets a directory dbt does not execute from.

## Why the checksum and not a compiled-SQL comparison

The card's approach 2 ("assert `target/run/<node>.sql` disagrees with the `.sql`
file it came from") targets the same wrong artifact. Asserting against the
manifest instead keeps the intent and drops the machinery:

`raw_code` is the file's bytes minus the trailing newline dbt strips, and
`node['checksum']` is the sha256 of exactly that. Measured across the deployed
project:

```
sql nodes checked : 101
checksum == sha256(rstrip-newline file) : 101
mismatches        : 0
```

So the guard needs no Jinja render, no dbt, and no database — it is a file hash,
which is why it costs 63 ms rather than a re-parse. The trailing-newline strip
is not cosmetic: hashing raw bytes instead reports **every** model in the project
as changed, and a guard that cries wolf on all 101 nodes is a guard that gets
disabled within a day.

It also catches the sibling defect from the same run — 5 marts never selected
(43 planned vs 48 on disk) — as `file-unknown`, because a model on disk with no
manifest node is the same disagreement read in the other direction.

## Test coverage, including the negative controls

`ci/tests/test_check_manifest_matches_files.py`, 43 cases, all green. It is the
part that makes the guard trustworthy, because most of it asserts the guard
**stays silent**:

- **The incident, reproduced.** Case 2's fixture carries the retired correlated
  subquery **verbatim from CT107's `dbt.log.3`** in the manifest while the file on
  disk holds the post-`c4125774` body. Asserted: `rc=1`, the node named, both
  checksums printed, and exactly one node reported.
- **Cry-wolf controls** (these are what keep it enabled): a healthy tree with no
  trailing newline is `rc=0`; a trailing-newline-only difference is not a change;
  a `enabled: false` model whose body moved is not a failure; a `dbt_date` package
  model is not this project's model.
- **Two distinct failure modes for the file side**, so neither can pass for the
  other: `body-changed` and `file-unknown`.
- **Exit 2 is a third verdict**, distinct from pass and from disagreement: a
  missing manifest, corrupt JSON, and a JSON file with no `nodes` map all exit 2
  and say `UNVERIFIABLE`.
- **The guard is content-agnostic** (13b/13c): it must never read a model file as
  text or scan for known SQL. The tempting "fix" — grep for the retired subquery
  — would pass every happy path in this suite while catching nothing, being a
  guard on one model that would have missed the five-never-selected sibling
  outright.
- **The wiring is read off the constructed DAG, not the source text** (9a–9h).
  `bash_command` is an f-string over a `DBT` template, so `dbt run` is not in the
  file as a literal; the test executes the module under `ci/lint_dags.py`'s stubs
  with a recording `BashOperator` and asserts the real string Airflow would run:
  the guard is present, aimed at `/opt/airflow/dbt/grocery`, **before** `dbt run`,
  chained with `&&`, and not a separate task.

That last one is load-bearing in a way worth stating: `dbt run` parses first and
rewrites the manifest from the files on disk, so a guard placed *after* it would
compare the manifest against itself, agree, and pass. The ordering is the guard.

## End-to-end verification on the real project

Not only synthetic fixtures. Run on CT107 against a copy of the deployed project
(`/tmp`; nothing under `/opt` opened for writing):

```
[1] unmodified copy         -> rc=0  disagreements: 0
[2] one model edited        -> rc=1
    [body-changed] model.grocery.mart_product_price_elasticity:
      models/marts/mart_product_price_elasticity.sql on disk is 1fb5b1fd78c5
      but the manifest holds 9fb7935bd2a6 — dbt would execute the manifest's
      copy, not this file; re-parse before running
[3] + a file dbt cannot see -> rc=1
    [file-unknown] mart_ghost_probe: models/marts/mart_ghost_probe.sql is on
      disk but absent from the manifest — dbt would not build it at all
```

Both defects the 2026-10-04 run had, caught in 63 ms instead of 30 minutes.

## Not done here, deliberately

- **The deploy path.** A checkout landing mid-invocation is the upstream cause
  and belongs to Infra Dev / the deploy owner. This makes the symptom impossible
  to mistake for normality; it does not make checkouts safe. CT107 is still
  single-writer for this reason.
- **`execution_timeout`.** Unchanged, and it remains the wrong lever: the shipped
  model materialises in 38.7 ms against the 988.68 s the stale body took.
- **No edit to CT107.** All measurements were reads; the three probe scripts went
  to `/tmp` and the repro ran against a copy. Landing this on the slot needs the
  reserved single-writer window the card requires.

## Repository state at time of writing

- `ci/lint_dags.py`: 10/10 compile, 9 import clean, `grocery_dbt` import-clean.
- `ci/tests/test_check_manifest_vs_dag_docs.py`: 74/74.
- `airflow/dags/tests/test_dbt_build_concurrency.py`: 13/13.
- New CI steps added to `.github/workflows/data-lab-ci.yml` (both blocking,
  ordered after the `dbt parse` that produces the manifest they read).

Per `.github/workflows/data-lab-ci.yml`'s own header, that workflow is **INERT**
until a real PR run is observed green — Gitea has no Actions runner registered and
the GitHub mirror push needs explicit approval. `e2e-testing/full-cycle.sh`
remains the release gate.