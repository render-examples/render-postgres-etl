"""The cron trigger's pure helpers.

`cron/trigger.py` hardcodes task-run status strings so it stays importable without
the Render SDK. That is a deliberate tradeoff with a real failure mode: if the SDK
renames or adds a terminal status, the watcher would poll a finished run forever or
report a false failure. The drift test below is what makes the tradeoff safe.
"""

from __future__ import annotations

import importlib.util
import os
from enum import Enum

import pytest

_TRIGGER_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cron", "trigger.py"
)
_spec = importlib.util.spec_from_file_location("sync_trigger", _TRIGGER_PATH)
trigger = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(trigger)


def test_terminal_statuses_match_the_sdk():
    """Fails loudly if the SDK's status vocabulary ever moves."""
    from render_sdk.client.types import TaskRunStatusValues

    sdk_statuses = {
        value
        for name, value in vars(TaskRunStatusValues).items()
        if not name.startswith("_") and isinstance(value, str)
    }
    in_progress = {"pending", "running"}

    # Every status the SDK knows is either terminal to us or a reason to keep
    # waiting — never silently unhandled.
    assert trigger.TERMINAL_STATUSES | in_progress >= sdk_statuses
    assert trigger.SUCCESS_STATUSES <= trigger.TERMINAL_STATUSES
    assert "succeeded" in trigger.SUCCESS_STATUSES
    assert not trigger.TERMINAL_STATUSES & in_progress


def test_status_value_unwraps_an_enum():
    class Status(Enum):
        SUCCEEDED = "succeeded"

    class Run:
        status = Status.SUCCEEDED

    assert trigger.status_value(Run()) == "succeeded"
    assert trigger.status_value(Run()) in trigger.SUCCESS_STATUSES


def test_status_value_passes_a_plain_string_through():
    class Run:
        status = "failed"

    assert trigger.status_value(Run()) == "failed"


def test_task_input_defaults_to_empty(monkeypatch):
    monkeypatch.delenv("WORKFLOW_INPUT_JSON", raising=False)
    assert trigger.task_input_from_env() == {}


def test_task_input_is_parsed(monkeypatch):
    monkeypatch.setenv("WORKFLOW_INPUT_JSON", '{"connector": "stripe"}')
    assert trigger.task_input_from_env() == {"connector": "stripe"}


def test_task_input_must_be_an_object(monkeypatch):
    monkeypatch.setenv("WORKFLOW_INPUT_JSON", '["stripe"]')
    with pytest.raises(ValueError, match="must be a JSON object"):
        trigger.task_input_from_env()
