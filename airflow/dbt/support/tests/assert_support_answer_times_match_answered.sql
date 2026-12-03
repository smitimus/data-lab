-- Every answered call must have an answer time, and no UNANSWERED call may have one.
--
-- This is the boundary that a good ACD report gets wrong in the flattering
-- direction. `speed_of_answer_seconds` is NULL when connect_dt IS NULL, and if
-- anything ever coalesces that to 0 the mistake is invisible in the data: an
-- abandoned call would be averaged in as an instant answer, and average speed of
-- answer would IMPROVE as abandonment got worse. The same trap exists for chat
-- sessions and is checked in the next test.
--
-- It also asserts the converse, which catches the opposite error: an answered call
-- with no answer time would silently drop out of the ASA average while still
-- counting as answered, so ASA would describe only the easy calls.

select
    call_id,
    connect_dt,
    speed_of_answer_seconds
from {{ ref('stg_support_voice_calls') }}
where (was_connected and speed_of_answer_seconds is null)
   or (not was_connected and speed_of_answer_seconds is not null)