-- SEMA-20 / SEMA-21: a claim's TIMELINE is coherent.
--     submitted_dt::date <= claim_deadline      (SEMA-20)
--     resolved_dt      >= submitted_dt          (SEMA-21)
--
-- plus the source's own terminal-state rule, restated because it is the one a
-- claims-aging mart most easily breaks:
--     credit_terminal_has_no_vendor_resolution
--       — memo_status IN ('expired','written_off')
--         => submitted_dt IS NULL AND resolved_dt IS NULL
--
-- WHY TIMELINE COHERENCE IS A SINGULAR TEST. Each of these is a relation BETWEEN
-- two timestamps, or between a status and two timestamps. No per-column expectation
-- can express one: `submitted_dt` is legitimately NULL on an open memo (so not_null
-- would be wrong), and it is ILLEGITIMELY NULL on a submitted one (so not_null
-- would also be right). Only the pair tells you which. This is the same lesson as
-- assert_short_ship_quantities_balance: one fact, several columns, one assertion.
--
-- WHY IT IS WORTH ASSERTING RATHER THAN TRUSTING. `mart_vendor_performance` reports
-- avg_days_to_pay from (resolved_dt - submitted_dt). A memo resolved before it was
-- submitted produces a NEGATIVE days-to-pay, and averaging that in makes a vendor
-- look faster than physically possible — a flattering, silent, entirely wrong
-- number in the one column a procurement analyst uses to judge a vendor.
--
-- VACUOUS on a slot predating t_57b1a1ab (the memo model degrades to zero rows).

with memos as (
    select * from {{ ref('stg_inv_supplier_credit_memos') }}
)

-- Filed after the vendor's window closed. The source forbids this with
-- `credit_claim_before_deadline`; restated here because the EDW is where a claim
-- actually ages, and a late-filed claim is what turns into an unpaid one.
select
    'filed_after_deadline'                     as failure_kind,
    credit_memo_id                             as offending_id,
    credit_memo_number                         as context_a,
    submitted_dt::text                          as context_b,
    'submitted_dt::date is after claim_deadline' as detail
from memos
where submitted_dt is not null
  and submitted_dt::date > claim_deadline

union all

-- Paid before it was filed.
select
    'resolved_before_submitted',
    credit_memo_id,
    credit_memo_number,
    resolved_dt::text,
    'resolved_dt is before submitted_dt'
from memos
where submitted_dt is not null
  and resolved_dt is not null
  and resolved_dt < submitted_dt

union all

-- A submitted claim with no filing date. The source CHECKs
-- `memo_status <> 'submitted' OR submitted_dt IS NOT NULL`; this is the same
-- fact from the EDW, and it is the row that would silently drop out of a
-- days-to-submit average.
select
    'submitted_without_submitted_dt',
    credit_memo_id,
    credit_memo_number,
    memo_status,
    'memo_status = ''submitted'' but submitted_dt is null'
from memos
where memo_status = 'submitted'
  and submitted_dt is null

union all

-- A settled-by-payment claim with no resolution date — paid or rejected with no
-- date. Makes days_to_resolve NULL for a claim that supposedly settled.
select
    'resolved_status_without_resolved_dt',
    credit_memo_id,
    credit_memo_number,
    memo_status,
    'memo_status is paid/rejected but resolved_dt is null'
from memos
where memo_status in ('paid', 'rejected')
  and resolved_dt is null

union all

-- The terminal-state rule: expired / written_off are settled by NOT paying, so
-- they must not also claim a vendor resolution. A `written_off` memo carrying a
-- submitted_dt is claiming the vendor paid it and we gave up on it.
select
    'terminal_status_with_resolution',
    credit_memo_id,
    credit_memo_number,
    memo_status,
    'expired/written_off must carry neither submitted_dt nor resolved_dt'
from memos
where memo_status in ('expired', 'written_off')
  and (submitted_dt is not null or resolved_dt is not null)

union all

-- The mirror image: a claim resolved by the vendor but never filed. There is no
-- clock to age a claim that was never submitted.
select
    'resolved_without_submitted_dt',
    credit_memo_id,
    credit_memo_number,
    memo_status,
    'resolved_dt is set but submitted_dt is null — nothing was ever filed'
from memos
where resolved_dt is not null
  and submitted_dt is null

union all

-- A rejection with no stated reason. `rejection_reason` is what turns "the vendor
-- said no" into an actionable finding, and a claims-aging report that cannot say
-- WHY a claim was refused is not a finding at all.
select
    'rejected_without_reason',
    credit_memo_id,
    credit_memo_number,
    memo_status,
    'memo_status = ''rejected'' but rejection_reason is null'
from memos
where memo_status = 'rejected'
  and nullif(btrim(rejection_reason), '') is null
