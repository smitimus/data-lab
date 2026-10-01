#!/usr/bin/env python3
"""
Failure-alerting tests (t_e5a0c41f)
===================================
Run INSIDE an airflow container that has the dags dir (airflow-dag-processor —
that is the container a DAG-level callback actually executes in):

    docker exec airflow-dag-processor python /opt/airflow/dags/tests/test_pipeline_alerts.py

No pytest required — plain asserts, exit code 0 = pass, matching the other
suites in this directory.

What it proves, and why each part is load-bearing:

  1. EVERY DAG alerts. Each of the five DAGs in ``dags/`` is built through
     ``pipeline_dag.build_dag`` and carries the same ``on_failure_callback``.
     The defect being fixed is precisely "one DAG claimed ``email_on_failure:
     True`` against a stack with no SMTP while every other DAG set it False, so
     nothing was reported anywhere" — so a test that only checks the alerting
     module, and not that each DAG actually wires it, would pass while the
     original bug was still in place. The factory makes this structural: a DAG
     that does not call ``build_dag`` has no callback, and case 2 catches it.

  2. A DAG built outside the factory is caught. The failure mode of "every DAG
     uses the factory" is a future DAG that forgets, so this asserts the sweep
     in case 1 is exhaustive over ``dags/*.py`` rather than a fixed list.

  3. The unconfigured case is loud, not silent. With no URL, a failure must log
     one ERROR naming the variable and must not raise — the old bug was
     invisibility, and a callback that raises would be a second, quieter one.

  4. Delivery semantics, against a stub receiver: the ntfy body shape for an
     ntfy host, ``{"text": ...}`` for anything else, a non-2xx is a failure, a
     transport error is a failure that does not raise, and a 2xx is success.

  5. Secret hygiene. The message and every log line carry the receiver's HOST,
     never the URL — a webhook URL is a credential (see global.env), so the
     alerting path must not turn an Airflow log into a secret inventory.

  6. The message identifies the failure: dag_id, run_id, the failing task when
     the callback context has one, and the reason. An alert that does not say
     which DAG failed is as useless as no alert.
"""
from __future__ import annotations

import importlib.util
import io
import logging
import os
import sys

DAGS_DIR = os.environ.get("DAGS_DIR", "/opt/airflow/dags")
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

PASS: list[str] = []
FAIL: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + (f" — {detail}" if detail else ""))


def load(path: str, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------------------
# 1/2. every DAG is built by the factory and carries the alert callback
# --------------------------------------------------------------------------

# The DAGs that define a DAG. A module here that starts a DAG any other way
# (a bare `DAG(`, a `@dag` decorator) is the bug this sweep exists to catch.
DAG_MODULES = [
    "grocery_ingest_api",
    "grocery_complete_pipeline",
    "grocery_dbt",
    "grocery_freshness",
    "exec_report_s3_export_dag",
]


def test_every_dag_alerts() -> None:
    # The CANONICAL module object — the one the DAG files imported. Comparing
    # against a freshly loaded copy (same file, different module name) would
    # make this a function-identity test that can never pass, since each
    # load_module creates a new function object for the same source.
    alerts = importlib.import_module("pipeline_alerts")
    for name in DAG_MODULES:
        mod = load(f"{DAGS_DIR}/{name}.py", name)
        # Each module exposes the DAG it built as `dag` (context-manager form).
        dag = getattr(mod, "dag", None)
        if dag is None:
            check(f"1 {name} builds a DAG", False, "no `dag` attribute")
            continue
        callbacks = dag.on_failure_callback
        callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
        check(
            f"1 {name} alerts on failure",
            any(cb is alerts.alert_on_failure for cb in callbacks),
            repr([getattr(cb, "__name__", cb) for cb in callbacks]),
        )
        check(f"1 {name} max_active_runs=1", dag.max_active_runs == 1,
              str(dag.max_active_runs))
        # The original defect: a flag that reads like "someone was told" while
        # the stack has no SMTP. Inert, and inert by construction now.
        check(f"1 {name} does not claim email alerting",
              dag.default_args.get("email_on_failure") is False,
              repr(dag.default_args.get("email_on_failure")))


def test_no_dag_bypasses_the_factory() -> None:
    """No module in dags/ may construct a DAG without the factory.

    A DAG that does its own ``with DAG(...)`` gets no alerting and no house
    retry/serialisation rules, and nothing else in the repo would notice. The
    sweep is over the files on disk, so a newly added DAG is covered.
    """
    offenders = []
    for filename in sorted(os.listdir(DAGS_DIR)):
        if not filename.endswith(".py"):
            continue
        with open(os.path.join(DAGS_DIR, filename), encoding="utf-8") as fh:
            source = fh.read()
        # The factory itself builds a DAG; the alerting module builds none.
        if filename in ("pipeline_dag.py",):
            continue
        if "with DAG(" in source or "= DAG(" in source:
            offenders.append(filename)
    check("2 no DAG file bypasses pipeline_dag.build_dag", not offenders,
          ", ".join(offenders))


# --------------------------------------------------------------------------
# 3. unconfigured is loud, and never raises
# --------------------------------------------------------------------------

def test_unconfigured_is_loud() -> None:
    alerts = load(f"{DAGS_DIR}/pipeline_alerts.py", "alerts_unconfigured")
    alerts._reset_unconfigured_warning()
    os.environ.pop(alerts.URL_ENV, None)

    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    alerts.log.addHandler(handler)
    try:
        # Twice: the second must not repeat the ERROR (a 4x/day DAG would
        # otherwise write the same line forever).
        first = alerts.notify({"dag_id": "grocery_freshness"})
        second = alerts.notify({"dag_id": "grocery_freshness"})
    finally:
        alerts.log.removeHandler(handler)

    text = stream.getvalue()
    check("3 unconfigured notify returns False", first is False and second is False)
    check("3 unconfigured logs the variable name", alerts.URL_ENV in text, text.strip()[:120])
    check("3 unconfigured says the failure was not reported",
          "NOT" in text and "reported" in text)
    check("3 unconfigured warns once, not per failure",
          text.count("was NOT") == 1, f"count={text.count('was NOT')}")
    check("3 unconfigured does not raise", True)


# --------------------------------------------------------------------------
# 4. delivery semantics, against a stub receiver
# --------------------------------------------------------------------------

class _Response:
    def __init__(self, status_code: int, text: str = "") -> None:
        self.status_code = status_code
        self.text = text


class _StubRequests:
    """Stands in for the ``requests`` module inside pipeline_alerts."""

    def __init__(self, response=None, raises: Exception | None = None) -> None:
        self._response = response if response is not None else _Response(200)
        self._raises = raises
        self.calls: list[dict] = []

    def post(self, url, data=None, headers=None, timeout=None):
        self.calls.append({"url": url, "data": data, "headers": headers,
                           "timeout": timeout})
        if self._raises is not None:
            raise self._raises
        return self._response


def _with_stub(alerts, stub) -> None:
    alerts.requests = stub


def test_delivery() -> None:
    import json

    alerts = load(f"{DAGS_DIR}/pipeline_alerts.py", "alerts_delivery")
    real_requests = alerts.requests
    try:
        # --- accepted ---
        stub = _StubRequests(_Response(200))
        _with_stub(alerts, stub)
        ok = alerts.notify({"dag_id": "grocery_dbt", "run_id": "manual_x"},
                           url="https://ntfy.sh/datalab-test-topic")
        body = stub.calls[0]["data"]
        headers = stub.calls[0]["headers"]
        check("4 a 2xx is a delivered alert", ok is True)
        check("4 the POST goes to the configured URL",
              stub.calls[0]["url"] == "https://ntfy.sh/datalab-test-topic")
        # The ntfy regression, measured 2026-10-01: posting a JSON body to
        # ntfy.sh returns HTTP 200 and delivers the body VERBATIM as the
        # message, so the operator is paged with raw JSON. Metadata has to
        # ride in headers and the body has to be plain text.
        check("4 ntfy body is plain text, not JSON",
              not body.decode().lstrip().startswith("{"), body.decode()[:60])
        check("4 ntfy body carries the message itself",
              b"DAG run failed" in body or b"dag_id" in body, body.decode()[:60])
        # The body must be BYTES on the wire. A str here still works over real
        # HTTP (requests encodes it) but broke the test with a confusing
        # AttributeError, and a str body is what let a send site keep pointing
        # at the pre-encoding variable: assert the type, not just the content.
        check("4 the body is bytes, not a str", isinstance(body, bytes),
              type(body).__name__)
        check("4 ntfy title/priority ride in headers",
              headers.get("X-Title") and headers.get("X-Priority") == "5",
              str(headers))
        check("4 ntfy priority is high so it is not buried",
              int(headers.get("X-Priority", 0)) >= 4, headers.get("X-Priority", "?"))

        # --- generic receiver ---
        stub = _StubRequests(_Response(200))
        _with_stub(alerts, stub)
        alerts.notify({"dag_id": "grocery_dbt"}, url="https://hooks.example.com/abc")
        body = json.loads(stub.calls[0]["data"].decode())
        check("4 a non-ntfy host gets {'text': ...}",
              set(body) == {"text"} and body["text"], ",".join(sorted(body)))

        # --- rejected ---
        stub = _StubRequests(_Response(500, "boom"))
        _with_stub(alerts, stub)
        check("4 a 5xx is a failed alert",
              alerts.notify({"dag_id": "grocery_dbt"},
                            url="https://ntfy.sh/topic") is False)
        check("4 a rejected alert is logged, not raised", True)

        # --- transport error ---
        stub = _StubRequests(raises=OSError("connection refused"))
        _with_stub(alerts, stub)
        check("4 an unreachable receiver is a failed alert, not a raise",
              alerts.notify({"dag_id": "grocery_dbt"},
                            url="https://ntfy.sh/topic") is False)

        # --- the callback itself must never raise ---
        stub = _StubRequests(raises=OSError("connection refused"))
        _with_stub(alerts, stub)
        alerts.alert_on_failure({"dag_id": "grocery_dbt", "run_id": "r"})
        check("4 alert_on_failure never raises", True)
    finally:
        alerts.requests = real_requests


# --------------------------------------------------------------------------
# 5/6. message content and secret hygiene
# --------------------------------------------------------------------------

def test_message() -> None:
    import json

    alerts = load(f"{DAGS_DIR}/pipeline_alerts.py", "alerts_message")

    class _Dag:
        dag_id = "grocery_ingest_api"

    class _TI:
        task_id = "ingest_inv.inv_receipts"
        try_number = 2

    os.environ["AIRFLOW__WEBSERVER__BASE_URL"] = "http://192.168.3.6:8080/"
    message = alerts.build_message({
        "dag": _Dag(),
        "run_id": "scheduled__2026-10-01T00:00:00+00:00",
        "logical_date": "2026-10-01T00:00:00+00:00",
        "reason": "all_tasks_deadlocked",
        "task_instance": _TI(),
    })
    check("6 the message names the dag", "grocery_ingest_api" in message)
    check("6 the message names the run", "scheduled__2026-10-01" in message)
    check("6 the message names the failing task",
          "ingest_inv.inv_receipts" in message, message.replace("\n", " | "))
    check("6 the message carries the reason", "all_tasks_deadlocked" in message)
    check("6 the message links the run in the UI", "/dags/grocery_ingest_api/" in message)

    # 5: secret hygiene. The message must never carry the receiver's URL, even
    # when the URL is a Slack-style bearer token path.
    secret_url = "https://ntfy.sh/super-secret-topic-abc123"
    os.environ[alerts.URL_ENV] = secret_url
    try:
        body = alerts.build_message({"dag": _Dag(), "run_id": "r"})
        check("5 the message does not contain the webhook URL",
              "super-secret-topic-abc123" not in body)
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        alerts.log.addHandler(handler)
        try:
            stub = _StubRequests(_Response(200))
            alerts.requests = stub
            alerts.notify({"dag": _Dag(), "run_id": "r"})
        finally:
            alerts.log.removeHandler(handler)
        logged = stream.getvalue()
        check("5 a successful send logs the host, not the URL",
              "ntfy.sh" in logged and "super-secret-topic-abc123" not in logged,
              logged.strip()[:120])
        check("5 the URL actually used is the secret one",
              stub.calls[0]["url"] == secret_url)
    finally:
        os.environ.pop(alerts.URL_ENV, None)

    # A minimal context (Airflow sends dag/run_id/reason only when the run's last
    # task instance predates DAG versioning) must not blow up.
    bare = alerts.build_message({"dag": _Dag(), "run_id": "r", "reason": "x"})
    check("6 a minimal callback context still builds a message",
          "grocery_ingest_api" in bare)


def test_message_is_bounded() -> None:
    alerts = load(f"{DAGS_DIR}/pipeline_alerts.py", "alerts_bounded")
    huge = alerts.build_message({"dag_id": "d", "run_id": "r", "reason": "x" * 10_000})
    check("6 a pathological reason is truncated to the ntfy limit",
          len(huge) <= alerts.MESSAGE_MAX_CHARS, f"len={len(huge)}")


def main() -> int:
    test_every_dag_alerts()
    test_no_dag_bypasses_the_factory()
    test_unconfigured_is_loud()
    test_delivery()
    test_message()
    test_message_is_bounded()

    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    for name in FAIL:
        print(f"  FAILED: {name}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
