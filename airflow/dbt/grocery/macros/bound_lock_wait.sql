{% macro bound_lock_wait(seconds='5s') %}
-- Bound how long a dbt node waits for a relation lock (data-lab t_916f349c).
-- Keep this macro BARE: a Jinja comment block in the hook's rendered SQL can
-- terminate early if its own prose contains a marker, which surfaces as
-- `syntax error at or near ...` at RUN time while `dbt parse` stays clean.
-- A `--` SQL comment is inert to the Jinja parser, so this is the safe shape.
-- The reasoning and the measurements: macros/bound_lock_wait.README.md
set lock_timeout = '{{ seconds }}'
{% endmacro %}