"""
Failure alerting for the data-lab pipeline — one webhook, every DAG
=================================================================

Why this exists
---------------
``grocery_freshness.py`` carried ``email_on_failure: True`` while the stack
configured **no SMTP at all** — no ``AIRFLOW__SMTP_*`` in ``airflow/compose.yaml``,
no SMTP connection, and the other three DAGs explicitly set the flag ``False``.
So the one DAG that asked to be emailed could not be: a stale source or a dead
pipeline was invisible until a human happened to open the Airflow UI. The
4-times-daily self-driving cadence in ``airflow/README.md`` » "The 6-hourly
cadence" means nothing is watching this stack but this stack.

This module replaces the dead email flag with a real one: a DAG-level
``on_failure_callback`` that POSTs a message to a webhook URL taken from the
environment (``DATA_LAB_ALERT_WEBHOOK_URL``, set per host in ``global.env`` and
propagated by ``global-env-sync.py``). ``pipeline_dag.build_dag`` wires it into
every DAG in this deployment, so a new DAG is alerted on by construction.

Why DAG-level and not task-level
--------------------------------
A task callback executes **in the worker that ran the task**. The failure this
module exists to catch is precisely "a container died mid-pipeline" — and the
callback that would report it dies with it. A DAG-level callback is executed by
``airflow-dag-processor`` (see ``airflow.models.dagrun.produce_dag_callback`` →
``SchedulerJobRunner._send_dag_callbacks_to_processor`` →
``dag_processing.processor._execute_dag_callbacks``), a component the ingest
does not take down. It is also one message per failed *run* rather than one per
failed task, which for the 31-task ``grocery_ingest_api`` DAG is the difference
between one alert and thirty-one.

What the message says about the layer, not just the DAG
------------------------------------------------------
``reason`` alone cannot distinguish "a check ran and said no" from "a layer was
never checked", because Airflow reports both as ``task_failure``. On Airflow 3.3
the DAG-callback context carries the dag, the run_id and (when the scheduler
supplied one) the failing task's runtime instance — so
``build_message`` asks ``layer_verdict`` for the run's per-task states and, when
a dbt layer gate never executed, says so in words: a dbt test only fires when
its task runs, so an ``upstream_failed`` gate leaves the layer **unverified**
while saying nothing. ``layer_verdict`` reads those states through the Task SDK
(``ti.get_task_states``, the Execution API call ``ExternalTaskSensor`` makes),
because the ORM is deliberately blocked in the dag-processor process that runs
the callback; it degrades to an explicit ``unknown`` rather than to silence.
Details, the measurement and the ORM trap: ``docs/mart-unverified-alert.md``.

The known cost of DAG-level: when ``grocery_complete_pipeline`` fails, both it
and the child DAG it triggered (``grocery_ingest_api`` or ``grocery_dbt``, both
``schedule=None``) report separately — two messages for one incident. That is
deliberate. Suppressing the child would make a hand-triggered child run
(``airflow dags trigger grocery_dbt``) fail silently, which is the exact
blindness this module is here to remove. Every message names its ``dag_id``, so
the overlap is readable.

Payload shapes
--------------
The URL is a generic endpoint; two wire formats are supported, chosen by host:

* **ntfy** (``*.ntfy.sh`` or ``ntfy.*``) — JSON body with ``message`` / ``title``
  / ``priority`` / ``tags``, high priority so it is not silently buried.
* **anything else** (Slack, generic) — ``{"text": ...}``, which is what Slack
  incoming webhooks and most generic receivers accept.

Secret hygiene: the URL is a credential (an ntfy topic is unguessable-only-because
it-is-secret; a Slack webhook URL is a bearer token). It is never logged, never
included in a message, and never committed — ``global.env`` ships the variable
**empty** and each host fills it in. Only the URL's *host* is ever printed, so an
operator can tell which receiver fired without the log becoming a secret
inventory (the same rule ``e2e-testing/test-secret-defaults.sh`` enforces for
the other five).

Unconfigured is loud, not silent
-------------------------------
An unset webhook must not fail quietly — that would restore the exact invisibility
this module was written to remove. The first failure on a stack with no URL logs
one ``ERROR`` naming the variable, and then stops repeating that line for the
process (a 4x/day DAG that fails every run would otherwise write it forever).

CLI (used by the e2e harness and by a human who wants to test a receiver):

    docker exec airflow-dag-processor python /opt/airflow/dags/pipeline_alerts.py --test
    docker exec airflow-dag-processor python /opt/airflow/dags/pipeline_alerts.py --url https://ntfy.sh/topic

Exit 0 = a notification was accepted by the receiver, 1 = not.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import sys
from datetime import datetime, timezone
from typing import Any, Mapping
from urllib.parse import urlsplit

try:  # requests is in the Airflow image; the fallback keeps the module importable
    import requests  # noqa: PLC0415 — optional at import time so tests can stub it
except ImportError:  # pragma: no cover - only outside the container
    requests = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

URL_ENV = "DATA_LAB_ALERT_WEBHOOK_URL"
TIMEOUT_ENV = "DATA_LAB_ALERT_TIMEOUT_S"
DEFAULT_TIMEOUT_S = 10.0

# ntfy caps a message at 4096 bytes. Cap well under it so a long task list is
# truncated rather than rejected outright (a rejected alert is a missing alert).
MESSAGE_MAX_CHARS = 3000

# Slack rejects an attachment larger than ~8000 chars and ntfy at 4096 bytes;
# MESSAGE_MAX_CHARS is the binding constraint for both.
_PRIORITY_HIGH = 5
_TAGS = ["warning"]


# ---------------------------------------------------------------------------
# Configuration (read at CALL time, not import time)
# ---------------------------------------------------------------------------

def webhook_url() -> str:
    """The configured receiver URL, or ``""``. Read fresh on every call.

    Not read at import time: a DAG file is imported once per DAG-processor
    parse, and an operator who sets the URL in ``global.env`` and re-runs
    ``start.sh`` should not also have to think about import caching. It also
    keeps this module unit-testable without mutating module globals.
    """
    return (os.getenv(URL_ENV) or "").strip()


def timeout_s() -> float:
    try:
        return float(os.getenv(TIMEOUT_ENV) or DEFAULT_TIMEOUT_S)
    except (TypeError, ValueError):
        return DEFAULT_TIMEOUT_S


def is_configured() -> bool:
    return bool(webhook_url())


def receiver_label(url: str) -> str:
    """Host of the receiver URL — never the URL itself (it is a credential)."""
    if not url:
        return "(unset)"
    try:
        return urlsplit(url).netloc or "(unparseable)"
    except Exception:  # noqa: BLE001 — a label must never raise
        return "(unparseable)"


# ---------------------------------------------------------------------------
# Message construction (pure — no I/O, unit-testable)
# ---------------------------------------------------------------------------

def _env(name: str) -> str:
    return (os.getenv(name) or "").strip()


def _base_url() -> str:
    """The Airflow UI base URL, from the container env compose already sets.

    Read from the environment rather than ``airflow.conf`` so this module
    imports (and its tests run) outside a configured Airflow process.
    """
    base = _env("AIRFLOW__WEBSERVER__BASE_URL")
    if base:
        return base.rstrip("/")
    ip = _env("IP")
    port = _env("AIRFLOW_PORT") or "8080"
    return f"http://{ip}:{port}" if ip else ""


def _host_label() -> str:
    """Which slot sent this, without a reverse lookup: the UI URL's host.

    The container's own hostname is the airflow-dag-processor container, which
    names nothing an operator recognises, so the base URL host (compose sets it
    to this slot's ``${IP}``) is the useful identity.
    """
    return urlsplit(_base_url()).netloc or socket.gethostname() or "unknown"


def _component() -> str:
    """Which Airflow component ran the callback (useful when a DAG fails twice)."""
    return _env("HOSTNAME") or "unknown"


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _task_line(context: Mapping[str, Any]) -> str:
    """Name the task that failed, when the callback context carries one.

    The context does carry one on Airflow 3.3 — in the branch that matters.
    The production path is ``airflow/dag_processing/processor.py::
    _execute_dag_callbacks`` (the scheduler hands the callback to the executor's
    callback sink and the dag processor runs it in its parse child). When the
    scheduler supplied ``ctx_from_server.last_ti``, that function builds the
    context from ``RuntimeTaskInstance.get_template_context()``, which contains
    ``task_instance`` and ``ti`` — measured on dev/106 2026-12-05: every
    delivered message carried ``failing task: <task>, attempt <n>``.

    Only the other branch — no ``last_ti`` on the request — assembles the
    three-key literal ``{dag, run_id, reason}``. ``DagRun.execute_dag_callbacks``
    in ``airflow/models/dagrun.py`` still builds that literal, but it is used
    only by ``dag.test``; reading it and concluding "the context never has a
    task instance" is what made this docstring wrong before (tests/test_layer_verdict.py
    case 9 pinned the wrong function). Hence both keys are honoured and an
    absent one is simply no line, never a crash.
    """
    ti = context.get("task_instance")
    task_id = getattr(ti, "task_id", None) or context.get("task_id")
    if not task_id:
        return ""
    try_number = getattr(ti, "try_number", None) or context.get("try_number")
    attempt = f", attempt {try_number}" if try_number else ""
    return f"failing task: {task_id}{attempt}\n"


def _verdict_line(context: Mapping[str, Any]) -> tuple[str, ...]:
    """The layer-verdict lines for one failed run (empty when not applicable).

    Answers the question a bare "DAG run failed" cannot: **did a layer go
    unchecked, or did a check run and say no?** A dbt test only fires when its
    task executes, so ``upstream_failed`` on a layer's test task means the layer
    was never verified — a materially different incident from a test failing,
    and previously indistinguishable in the alert text.

    ``layer_verdict`` is imported lazily and defensively: this is a failure
    callback, and an alerting module that raises because an optional import is
    missing has replaced the alert with a traceback. A module that cannot be
    loaded leaves the original alert intact — degraded, never silently wrong.
    """
    try:
        import layer_verdict  # noqa: PLC0415
    except Exception:  # noqa: BLE001
        log.error("[alert] layer_verdict could not be imported, so this alert "
                  "does NOT say whether a layer went unchecked. The DAG run is "
                  "still reported as failed.")
        return ()

    try:
        verdict = layer_verdict.explain(context)
    except Exception:  # noqa: BLE001
        log.exception("[alert] classifying the failed run raised; the alert "
                      "below therefore does not name the layer condition")
        return ()

    if not verdict.is_problem:
        return ()

    return (f"layer condition: {verdict.headline()}", *verdict.lines())


def build_message(context: Mapping[str, Any] | None = None) -> str:
    """The human-readable alert body for one failed DAG run."""
    context = context or {}
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or context.get("dag_id") or "(unknown)"
    run_id = context.get("run_id") or "(unknown)"
    logical_date = _as_text(context.get("logical_date") or context.get("execution_date"))
    reason = _as_text(context.get("reason")) or "(none reported)"

    run_link = ""
    base = _base_url()
    if base:
        run_link = f"\nrun: {base}/dags/{dag_id}/{run_id}"

    lines = [
        f"DAG run failed: {dag_id}",
        f"run_id: {run_id}",
    ]
    if logical_date:
        lines.append(f"logical date: {logical_date}")
    lines.append(f"reason: {reason}")
    task_line = _task_line(context)
    if task_line:
        lines.append(task_line.rstrip("\n"))
    lines.extend(_verdict_line(context))
    lines.append(f"slot: {_host_label()} (from {_component()})")
    if run_link:
        lines.append(run_link.lstrip("\n"))

    return "\n".join(lines)[:MESSAGE_MAX_CHARS]


def is_ntfy(url: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return host == "ntfy.sh" or host.startswith("ntfy.") or ".ntfy." in host


def build_payload(url: str, message: str) -> tuple[bytes, dict[str, str]]:
    """``(body, headers)`` for ``url`` — ntfy shape or the generic one.

    ntfy takes its metadata in **headers**, never in a JSON body: probed against
    ntfy.sh on 2026-10-01, posting ``{"message": ..., "priority": ...}`` with
    ``Content-Type: application/json`` returns HTTP 200 and delivers the body
    **verbatim as the message text** — the operator would have been paged with a
    wall of raw JSON. The body is plain text and the title/priority/tags ride
    in ``X-Title``/``X-Priority``/``X-Tags``, which ntfy does honour. Only the
    JSON shape is used for non-ntfy receivers, where ``{"text": ...}`` is what
    Slack and the common webhook sinks accept.
    """
    if is_ntfy(url):
        return (
            message.encode("utf-8"),
            {
                "Content-Type": "text/plain; charset=utf-8",
                "X-Title": "data-lab: DAG run failed",
                "X-Priority": str(_PRIORITY_HIGH),
                "X-Tags": ",".join(_TAGS),
            },
        )
    return (
        json.dumps({"text": message}).encode("utf-8"),
        {"Content-Type": "application/json"},
    )


# ---------------------------------------------------------------------------
# Delivery
# ---------------------------------------------------------------------------

_warned_unconfigured = False


def _reset_unconfigured_warning() -> None:
    """Test seam: forget that the 'no receiver' ERROR was already logged."""
    global _warned_unconfigured
    _warned_unconfigured = False


def notify(context: Mapping[str, Any] | None = None, url: str | None = None,
           message: str | None = None) -> bool:
    """POST the alert. Returns True only when the receiver accepted it.

    Never raises: this runs inside Airflow's callback path, where an exception
    is at best noise and at worst a traceback in place of the alert.
    """
    target = (url if url is not None else webhook_url()).strip()
    if not target:
        global _warned_unconfigured
        if not _warned_unconfigured:
            log.error(
                "[alert] a DAG run failed but %s is empty, so the failure was NOT "
                "reported anywhere. Set it in global.env and re-run "
                "'python3 global-env-sync.py' (this message is logged once per "
                "process, not once per failure).", URL_ENV,
            )
            _warned_unconfigured = True
        return False

    text = message if message is not None else build_message(context)
    body, headers = build_payload(target, text)

    if requests is None:
        log.error("[alert] cannot send the alert to %s: the requests package is "
                  "not importable in this process", receiver_label(target))
        return False

    try:
        response = requests.post(
            target,
            data=body,
            headers=headers,
            timeout=timeout_s(),
        )
    except Exception as exc:  # noqa: BLE001 — a failed POST must not raise here
        log.error("[alert] could not reach the alert receiver at %s: %s: %s",
                  receiver_label(target), type(exc).__name__, exc)
        return False

    ok = 200 <= getattr(response, "status_code", 0) < 300
    if ok:
        log.warning("[alert] notified %s for %s",
                    receiver_label(target),
                    (context or {}).get("dag_id")
                    or getattr((context or {}).get("dag"), "dag_id", "?"))
    else:
        log.error("[alert] the receiver at %s rejected the alert: HTTP %s %s",
                  receiver_label(target),
                  getattr(response, "status_code", "?"),
                  (getattr(response, "text", "") or "")[:200])
    return ok


def alert_on_failure(context: Mapping[str, Any] | None = None) -> None:
    """``on_failure_callback`` for every DAG built by ``pipeline_dag.build_dag``.

    Airflow calls this with the callback context. The signature takes a default
    so the same function is directly callable from a CLI or a test.
    """
    try:
        notify(context)
    except Exception:  # noqa: BLE001 — belt and braces: a callback never raises
        log.exception("[alert] the failure callback itself raised; "
                      "the DAG run it was reporting on is still failed")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Send (or test) a data-lab pipeline alert webhook."
    )
    parser.add_argument("--url", help=f"receiver URL; defaults to ${URL_ENV}")
    parser.add_argument("--message", help="message body; defaults to a test alert")
    parser.add_argument("--test", action="store_true",
                        help="send a synthetic 'this is a test' alert")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")

    message = args.message
    if message is None:
        message = (
            f"TEST alert from data-lab — {datetime.now(timezone.utc).isoformat()}\n"
            f"slot: {_host_label()}\n"
            "If you can read this, failure alerting is wired end to end."
        )

    delivered = notify({"dag_id": "(test)" if args.test else None}, url=args.url,
                       message=message)
    if delivered:
        print(f"OK — the receiver at {receiver_label(args.url or webhook_url())} accepted it")
        return 0
    print("NOT DELIVERED — see the ERROR above", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
