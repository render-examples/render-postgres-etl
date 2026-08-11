"""Render Cron Job: start `run_sync` and watch it to completion.

This exists because Workflows do not yet support native scheduling. It is a thin
trigger-and-watch script and nothing else — no business logic belongs here.

Staying alive for the duration of the run is not incidental. Render will not start
a second scheduled instance of a cron job while the previous one is still
running. Dashboard, API, and backfill starts are serialized separately by the
Postgres lease claimed in `tasks/state.py`.

Required env vars:
  RENDER_API_KEY        Render API key with permission to start task runs
  WORKFLOW_TASK_SLUG    full task slug, e.g. "api-sync/run_sync"

Optional:
  WORKFLOW_INPUT_JSON   JSON object passed as the task input (default: {})
  POLL_INTERVAL_SECONDS how often to check run status (default: 30)
  MAX_WAIT_SECONDS      stop *watching* after this long (default: 5400). The run
                        continues under its own task timeout; giving up watching
                        is not a sync failure and is not reported as one.
  LOG_LEVEL             default INFO
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
    force=True,
)
logger = logging.getLogger("sync_trigger")

# Literals rather than the SDK enum so this module stays importable (and unit
# testable) without the SDK installed. "completed" is the deprecated success alias
# for "succeeded" that the API still returns. Anything not listed here — pending,
# running, paused — is in progress and keeps the poller waiting.
SUCCESS_STATUSES = {"succeeded", "completed"}
TERMINAL_STATUSES = SUCCESS_STATUSES | {"failed", "canceled"}

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))
MAX_WAIT_SECONDS = int(os.getenv("MAX_WAIT_SECONDS", "5400"))
POLL_ERROR_MAX_ATTEMPTS = int(os.getenv("POLL_ERROR_MAX_ATTEMPTS", "3"))
POLL_ERROR_BACKOFF_SECONDS = int(os.getenv("POLL_ERROR_BACKOFF_SECONDS", "5"))


def status_value(run) -> str:
    """The SDK returns an enum; normalize it for comparison against the sets above."""
    status = getattr(run, "status", None)
    return str(getattr(status, "value", status))


def task_input_from_env() -> dict:
    raw = os.getenv("WORKFLOW_INPUT_JSON")
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("WORKFLOW_INPUT_JSON must be a JSON object")
    return parsed


def make_client():
    # Imported lazily so the pure helpers above can be imported without the SDK.
    from render_sdk import Render

    return Render(token=os.environ["RENDER_API_KEY"])


def get_task_run_with_retries(client, run_id: str):
    """Fetch a run's status, tolerating transient API errors within one poll cycle.

    Returns None once attempts are exhausted rather than raising: a failed *poll*
    is not a failed *run*, and crashing the watcher here would report a false
    failure for a sync that is still perfectly healthy. The broad `except` is
    deliberate and scoped to this one call — the SDK wraps HTTP, network, and
    parsing errors in its own types, so there is no single precise class to catch.
    """
    for attempt in range(1, POLL_ERROR_MAX_ATTEMPTS + 1):
        try:
            return client.workflows.get_task_run(run_id)
        except Exception as exc:
            logger.warning(
                f"transient error polling run_id={run_id} (attempt {attempt}/{POLL_ERROR_MAX_ATTEMPTS}): {exc}"
            )
            if attempt < POLL_ERROR_MAX_ATTEMPTS:
                time.sleep(POLL_ERROR_BACKOFF_SECONDS)
    return None


def watch_task_run(client, run):
    """Poll one run to a terminal state, or return None after the watch timeout."""
    elapsed = 0
    while status_value(run) not in TERMINAL_STATUSES:
        if elapsed >= MAX_WAIT_SECONDS:
            logger.warning(
                f"stopped watching run_id={run.id} after {elapsed}s (max_wait={MAX_WAIT_SECONDS}s) — "
                "the run continues under its own task timeout"
            )
            return None

        time.sleep(POLL_INTERVAL_SECONDS)
        elapsed += POLL_INTERVAL_SECONDS

        refreshed = get_task_run_with_retries(client, run.id)
        if refreshed is None:
            logger.warning(
                f"could not refresh run_id={run.id} this cycle — keeping last known status"
            )
            continue
        run = refreshed
        logger.info(
            f"polling run_id={run.id} status={status_value(run)} elapsed={elapsed}s"
        )

    logger.info(
        f"run finished run_id={run.id} status={status_value(run)} elapsed={elapsed}s"
    )
    return run


def main() -> None:
    client = make_client()
    task_slug = os.environ["WORKFLOW_TASK_SLUG"]
    task_input = task_input_from_env()

    logger.info(f"starting task={task_slug} input_keys={sorted(task_input.keys())}")
    run = client.workflows.start_task(task_slug, task_input)
    logger.info(f"run started run_id={run.id} status={status_value(run)}")

    run = watch_task_run(client, run)
    if run is None:
        return
    if status_value(run) not in SUCCESS_STATUSES:
        sys.exit(1)


if __name__ == "__main__":
    main()
