-- Audit trail of ticket actions: one row per action.
--
-- This is where reassignment, escalation, queue moves and SLA breaches live.
-- None of it can be reconstructed from support.tickets, whose assigned_agent_id
-- holds only the FINAL assignee — so an agent scorecard that measures handled
-- volume from tickets alone under-reports every agent who inherited a ticket, and
-- that is precisely the population a scorecard is most often used to rank. The
-- assignment edges in mart_support_agent_scorecard come from here.
--
-- from_value/to_value are free text (VARCHAR(120)) rather than enums, so they are
-- cast to text and left uninterpreted. Their content is route-specific (a
-- status_change carries status names, a `moved` carries queue codes), so a mart
-- that needs one meaning must filter on action_type first rather than assuming a
-- shared vocabulary.

with source as (
    select * from {{ source('raw_support', 'ticket_actions') }}
),

renamed as (
    select
        action_id::uuid                         as action_id,
        ticket_id::uuid                         as ticket_id,
        action_type,
        from_value,
        to_value,
        performed_by::uuid                      as performed_by,
        created_dt::timestamp                   as created_dt,
        (action_type in ('reassigned', 'escalated'))      as is_handoff,
        (action_type = 'sla_breached')                     as is_sla_breach,
        (action_type = 'reopened')                         as is_reopen,
        _sdc_extracted_at::timestamp            as _extracted_at
    from source
)

select * from renamed