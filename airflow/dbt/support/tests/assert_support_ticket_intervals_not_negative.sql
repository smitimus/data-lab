-- No ticket may carry a NEGATIVE interval.
--
-- The staging model floors every interval at 0 with greatest(0, ...), so this can
-- only fire if a floor is removed or a new un-floored interval is added. It is
-- here because "the staging layer cannot produce a negative duration" is a claim
-- about the pipeline that should be checked rather than assumed — a negative SLA is
-- not a small number, it is a wrong answer that reads as a fast ticket.

select
    ticket_id,
    first_response_seconds,
    resolve_seconds,
    close_seconds
from {{ ref('stg_support_tickets') }}
where (first_response_seconds is not null and first_response_seconds < 0)
   or (resolve_seconds is not null and resolve_seconds < 0)
   or (close_seconds is not null and close_seconds < 0)