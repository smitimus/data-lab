-- Employee SCD2 history (t_0c0e5528).
--
-- WHY THIS EXISTS: the ingest loads hr.employees with strategy "full"
-- (TRUNCATE + reload, grocery_ingest_api.py TABLE_CONFIGS "hr_employees"), so the
-- EDW holds exactly ONE version of every employee at all times. A rate change, a
-- transfer, a promotion or a termination overwrites the old values with no trace.
-- That matters because the labor marts price history with TODAY's attributes:
-- `mart_employee_cost` joins `stg_employees` on employee_id alone and computes
-- `actual_hours * e.hourly_rate` for every scheduled_date in the row, so when a
-- rate moves, every historical labor row silently restates. This snapshot is the
-- record that makes the restatement measurable instead of invisible.
--
-- WHY `check` AND NOT `updated_at` — read this before "simplifying" it:
-- raw_hr.employees has NO business timestamp. Its only clock is
-- `_sdc_extracted_at`, and because the load is TRUNCATE + full reload that
-- column carries ONE stamp for the whole table (measured on the test slot:
-- `count(distinct _sdc_extracted_at)` = 1 across all 145 rows) which changes on
-- every ingest. An `updated_at` snapshot would therefore see all 145 rows as
-- changed on every single run and append a full duplicate generation of the
-- table per cycle — 145 rows/day of history that encodes nothing but "a load
-- happened", while the rate moves that actually matter stay invisible. The
-- `check` strategy compares only the business attributes below, so a version is
-- written when and only when the employee record itself means something
-- different.
--
-- WHY THESE COLUMNS: the attributes a labor or headcount analysis asks "as of
-- date X". Deliberately NOT tracked: first_name/last_name/email (a name change is
-- real but is not what any mart joins, and tracking it would add churn without
-- adding an answer) and every `_sdc_*` bookkeeping column (see above).
--
-- `hard_deletes = 'invalidate'` is explicit rather than defaulted. The generator
-- never removes an employee row — it sets status='terminated' and writes
-- termination_date, keeping the row so history stays resolvable (measured:
-- 9 terminated of 145, and 47 schedule rows exist for employees whose
-- scheduled_date is AFTER their termination_date). So a vanished employee_id
-- means the LOAD broke, not that the person left; invalidating closes the open
-- version and the matching test (`assert_snapshots_one_current_row_per_key`)
-- fails loudly instead of the history quietly rewriting itself. See the macro
-- scd2_guard_source_rows for the guard that keeps a truncated load from
-- invalidating every version at once.
{% snapshot snap_employees %}

{{
    config(
        unique_key='employee_id',
        strategy='check',
        check_cols=[
            'location_id',
            'department',
            'job_title',
            'hourly_rate',
            'status',
            'termination_date',
        ],
        hard_deletes='invalidate',
        pre_hook="{{ scd2_guard_source_rows('snapshot.snap_employees', 'staging.stg_employees') }}",
    )
}}

select
    employee_id,
    location_id,
    full_name,
    department,
    job_title,
    hourly_rate,
    status,
    hire_date,
    termination_date,
    is_active
from {{ ref('stg_employees') }}

{% endsnapshot %}