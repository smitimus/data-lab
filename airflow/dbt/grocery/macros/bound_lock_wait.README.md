# `bound_lock_wait` — why every layer pre_hooks a lock timeout

**Card:** data-lab t_916f349c. **Wired in:** `dbt_project.yml`, as
`+pre_hook: "{{ bound_lock_wait() }}"` on `staging`, `marts` and `intermediate`.

The macro itself is deliberately three lines with no comment block — see the
last section, which is a measurement, not a style preference.

## The defect

dbt-postgres rebuilds a VIEW as three statements
(`dbt/include/global_project/macros/materializations/models/view.sql` plus the
adapter's `relations/view/{rename,replace,drop}.sql`):

```sql
alter view staging.x rename to x__dbt_backup;   -- needs AccessExclusiveLock on x
create view staging.x as ...;                   -- only reaches sql_header
drop view staging.x__dbt_backup cascade;        -- the t_b48af51f cascade
```

The **rename** is the one that needs `AccessExclusiveLock`. Any concurrent
reader holding `AccessShareLock` on that view blocks it — and the dominant
holder is a long-running mart CTAS, which holds `AccessShareLock` for its entire
duration:

```sql
create table mart.mart_product_price_elasticity__dbt_tmp as
select ... from staging.stg_pos_price_history;
```

Postgres defaults `lock_timeout` to `0`, which means *wait forever*. So the
rename waits indefinitely and the build **hangs**: no error, no failure, and a
`pg_stat_activity` row that looks like a slow query.

Measured on CT107, 2026-10-04, reproducing the two-backend shape on a scratch
schema with two concurrent invocations:

```
pid 27436  create table mart_tmp as select ... from v
           wait_event=Timeout/PgSleep                     <- "running_for 18:09, no wait_event"
pid 27442  alter view v rename to v__dbt_backup
           wait_event_type=Lock, wait_event=relation      <- AccessExclusiveLock NOT granted
```

Control, same two statements, nothing configured: exit **124** at the harness
timeout — still waiting. With `lock_timeout` set: **rc=1 in 4.11s**,
`Database Error ... canceling statement due to lock timeout`.

## Why a hook and not `sql_header`

The obvious fix is wrong, and specifically so. `config(sql_header=...)` is
prepended **only** by `postgres__get_replace_view_sql`, i.e. it reaches the
`create view` and nothing else. The blocking statement is the rename, so
`sql_header` leaves it unguarded.

Verified, not assumed — the same contended rebuild with
`sql_header="set lock_timeout = '5s'"` in place:

```
rc=124  elapsed=20.0s     <- still hung to the harness cap
```

A `pre_hook` runs inside the node's own transaction, which is the transaction
that then performs the rename. Same contended rebuild with the pre_hook:

```
rc=1  elapsed=15.1s  (the node's statement failed in 4.11s)
Database Error ... canceling statement due to lock timeout
```

One subtlety, recorded because it looks like a contradiction if you test it
naively: the GUC is session-scoped, but a model's *own* SQL runs on a different
connection, so a probe model calling `current_setting('lock_timeout')` inside
the model reports `0` even with the pre_hook set. The rename is issued in the
**hook's** transaction, so the bound applies to exactly the statement that needs
it. Do not "fix" that by reading the GUC from a model's SQL.

## What this is and is not

It does **not** make a contended build succeed. It converts an unexplained hang
into a fast, named, retryable error:

```
canceling statement due to lock timeout
```

That is the whole value. An operator watching a hung build sees a CTAS with no
`wait_event` and a blocked rename with nothing attributing them to each other and
no deadline. A contention that lasts longer than 5s is not waiting for useful
work — it is waiting on someone else's uncommitted transaction.

5s is deliberately short, and the value is the macro's parameter
(`bound_lock_wait('30s')`) rather than a constant, so a caller that legitimately
expects to queue can say so in its own config.

**This is a floor, not a fix for concurrency.** Running one dbt invocation per
EDW at a time is still the fix. `e2e-testing/full-cycle.sh` and
`test-full-cycle-drain.sh` already drain the slot before triggering, because
`grocery_dbt` carries `retries=1` with `retry_delay=2m`: a failed dbt task comes
back while its predecessor may still be in flight, and two runs then drop and
recreate staging relations under each other (t_0f50c0ab, CT107 2026-09-21).

## Why the macro uses `--` comments and not a Jinja comment block

Measured, and it cost two probe runs to isolate. A `{#- ... -#}` block *inside*
the macro is fine as long as its own prose contains no Jinja marker. Bisected on
CT107, one construct at a time, each as a real `dbt run` of a scratch model:

```
ok    no comment
ok    prose, no jinja constructs
ok    prose containing {{ }}
ok    prose containing a lone {  or  }
ok    prose containing backticks and dashes
ok    multi-line prose, no jinja constructs
BAD   prose containing {#- -#}   -> syntax error at or near "inside"
BAD   prose containing {% %}
```

The inner marker terminates the outer block early, so the *rest of the prose*
leaks into the emitted SQL and Postgres rejects it. `dbt parse` stays **clean** in
every one of these cases, so the failure only appears at run time and points at
the hook rather than at the macro. An earlier version of this file had exactly
that bug, and an earlier probe wrongly concluded "any comment block breaks it" —
the bisect above is the real result.

The macro therefore uses `--` SQL comments, which are inert to the Jinja parser,
so no amount of prose can terminate anything early.

## Reproducing it

`e2e-testing/test-staging-view-swap.sh` already runs real dbt against a scratch
schema and asserts the *ordering* property of the layer build. The lock-timeout
half of this fix is a second case in that file's idiom:

1. build one staging view in a scratch schema;
2. hold a real `AccessShareLock` on it from a separate connection;
3. rebuild the view with a 20s cap — expect `rc=124` without the pre_hook,
   and a `lock timeout` error with it;
4. assert no backend is left waiting.