# data-tests/ — field-level data suite

`column_profile.py` profiles **every column of every table** in the data-lab EDW
(`grocery`) and fails on the classes of defect that a `not_null`/`unique`/`relationships`
test cannot see: a column that is entirely NULL, entirely zero, stuck on one value, or
carrying a value the business rule forbids.

It exists because the 2026-11-15 audit found 65 all-NULL columns and 31 all-zero columns
across 2,200 columns while 785 dbt tests were green on the same data: the dbt suite proves
*keys and references*, nothing proved *the fields were generated at all*.

## Run it

```bash
python3 data-tests/column_profile.py --host 192.168.3.7                  # test slot
python3 data-tests/column_profile.py --host 192.168.3.6 --json /tmp/dev.json
python3 data-tests/column_profile.py --host 192.168.3.7 --baseline data-tests/baseline/test.json
```

`--host` is reached over ssh (`root@<host>` → `docker exec -i postgres psql`). On a slot
itself — where ssh'ing to your own address is silly — pass `--psql-cmd` instead, which runs
psql on the local host and keeps the output format flags in the harness:

```bash
python3 data-tests/column_profile.py --host "$IP" \
    --psql-cmd 'docker exec -i postgres psql -U postgres -d grocery' --json /tmp/profile.json
```

Validate the rules file alone — no database, no network, no `--host`:

```bash
python3 data-tests/column_profile.py --validate-rules
```

Exit codes: **0** clean (or no new findings vs baseline) · **1** findings · **2** bad
invocation / unreachable slot / invalid rules · **3** harness failure (SQL error, empty
profile). For `--validate-rules`: **0** valid · **1** contract findings · **2** bad
invocation, or a missing/unreadable/malformed rules file (a corrupt JSON file exits 2,
not a traceback). `scripts/verify-all.sh` runs `--validate-rules` as
the `data-rules-contract` check, and the same validation runs before every profile, so a
reasonless `allow`/`must_not_regress` entry (or a non-object entry) is refused at load
time rather than silently accepted.

## Where it runs

`e2e-testing/full-cycle.sh` **phase 8b-iii** runs it on the slot under test and writes the
JSON to the cycle's log directory (`$LOG_DIR/column-profile-<run-tag>.json`), logging one
line:

```
  column-profile: 141 relations / 2125 columns / 188 findings (all_null=25,all_zero=40,constant=107,empty_table=7,negative_measure=9) rc=1 json=/tmp/e2e-full-cycle/column-profile-<run-tag>.json
```

(measured on dev CT106, 2026-11-15; `paste -sd,` joins the per-rule counts with no spaces)

It is **report-only** there today: the known findings are still open, and a gate that is
permanently red is a gate nobody reads. It becomes the hard gate once the verisim/dbt cards
clear them and `rules.json` holds only by-design entries — flip it deliberately.

`e2e-testing/test-column-profile.sh` proves the rules FIRE: it builds a throwaway postgres
cluster, one fixture per rule plus 51/67/120-column wide tables, and asserts the exact
finding set, then mutates each detector (and the pre-fix wide-table / view-sampling shapes,
which must exit 3 rather than report a clean profile). Run it after any change here.

`--baseline` compares against a recorded run and exits 1 only on findings that are **new**
(so a known, accepted degeneracy is recorded once instead of failing every run).
`--record-baseline PATH` writes the current profile as the accepted state. A column listed
under `must_not_regress` in `rules.json` is reported even when the baseline knows it — the
list is for defects whose failure mode is invisible (a literal NULL that compiles) and
must not be able to hide inside the pre-existing finding count.

## Rules

| rule | fires when |
|---|---|
| `empty_table` | relation has 0 rows |
| `all_null` | 100% NULL |
| `all_zero` | every numeric value is 0 (and n > 0) |
| `constant` | exactly 1 distinct value over ≥100 rows |
| `negative_measure` | min < 0 on a quantity/price/cost/hours/points-style column (variance, delta, lift, elasticity, margin, gap columns excluded) |
| `future_dates` | >0.1% of a date column lies after `current_date + 1 day` |

Every rule is suppressible per column in `rules.json` (`allow` list of
`schema.table.column` or `schema.table.*` globs, each with a `why`). **An allow entry
without a reason is a finding in itself** — the point of this suite is that degeneracy is
either fixed or explicitly accepted, never silently tolerated.

## Notes that cost time to learn

- The raw layer is **all `text`** (Fivetran-style `_sdc_*` columns): `transaction_dt`,
  `quantity`, `unit_price` are text. Type-aware checks belong on `staging`/`mart`, and
  raw comparisons need explicit casts.
- `n_live_tup` is an estimate; the suite uses `count(*)` (sampled with `TABLESAMPLE
  SYSTEM (10)` above 2M estimated rows, and says so in the output) because a stale
  `n_live_tup` is exactly the kind of thing this suite is meant to catch.
- `jsonb_build_object` accepts at most 100 arguments → wide tables are chunked and
  concatenated with `||`. A single-object version silently fails on `mart_vendor_performance`
  (67 columns) with *"cannot pass more than 100 arguments"*.
- **`TABLESAMPLE` cannot be applied to a view.** data-lab materializes `staging` as views, so
  the sampler must consult `pg_class.relkind` first; an unguarded version errored on every
  staging relation on dev while still exiting 0. Large views are bounded with
  `limit sample_above_rows` instead, and the run marks them `sampled: "limit"`.
- psql `-f` continues after a failed statement and still exits 0; the harness greps stderr
  for `ERROR` and treats any as exit 3 rather than reporting a partial profile as clean.
