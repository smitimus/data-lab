{% macro freshness_observation_now() %}
{#-
  One clock reading for the whole freshness observation (t_ff8b1f28).

  WHY NOT `now()`. It would work — Postgres `now()` is the TRANSACTION start
  time, so it is already one reading per run, not per row. What it costs is
  reproducibility: the compiled SQL would carry no trace of the instant it
  measured at, so two runs of the same compiled file are indistinguishable and
  a reader diffing `target/compiled/` cannot tell what was compared against
  what. Rendering the instant as a literal keeps each run's observation time
  visible in the build artifacts.

  WHY `run_started_at` AND NOT THE MANIFEST'S COPY OF IT. The obvious route is
  `graph.metadata.run_started_at`, and it does not exist: `graph` carries only
  exposures, functions, groups, metrics, nodes, saved_queries, semantic_models
  and sources (verified by printing `graph.keys()` on this project) — the
  manifest's `metadata` block is not part of the render context. Worse, the
  `metadata` block IS in `target/manifest.json` on disk, so a macro that read
  the file, or that trusted a cached manifest, would happily render a STALE
  instant: CT107's manifest on disk carried `run_started_at` of
  2026-09-21T05:45:39 — thirteen days before the run that was compiling it.

  `run_started_at` is instead a top-level Jinja context variable that dbt binds
  for the invocation (the same family as `invocation_id`), and its value is
  fresh on every command — verified on CT107: it read 2026-10-04T04:56:24 on a
  command whose on-disk manifest still said 2026-09-21.

  WHY NOT `invocation_started_at`/`invocation_id`. `invocation_id` changes on
  every internal throwaway parse, so it is not the instant the mart was built.

  A missing/undefined context value falls back to `current_timestamp`, which
  keeps the model buildable under a caller that renders it outside a normal dbt
  invocation. The fallback is visible in the compiled SQL, which is the point of
  emitting a literal either way — it is the difference between "the instant this
  measured at" and "some instant", visible without running anything.
-#}
{%- set started = run_started_at | default(none) -%}
{%- if started is none -%}
  {%- do log('freshness_observation_now: no run_started_at in the render context; falling back to current_timestamp', info=True) -%}
  {{ "current_timestamp" }}
{%- else -%}
  {%- do log('freshness_observation_now: run_started_at=' ~ started, info=True) -%}
  {{ "cast('" ~ started ~ "' as timestamp)" }}
{%- endif -%}
{%- endmacro %}