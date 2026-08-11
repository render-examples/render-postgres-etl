"""Unsafe environment values fail before a run can acknowledge data."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from config import sync_config
from connectors.fake import fail_on_page, interval_seconds
from tasks.state import initial_watermark, next_watermark


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("SYNC_SLICE_COUNT", "0", "at least 1"),
        ("SYNC_PAGE_SIZE", "0", "at least 1"),
        ("SYNC_OVERLAP_SECONDS", "-1", "at least 0"),
        ("SYNC_STATEMENT_TIMEOUT_MS", "0", "at least 1"),
        ("SYNC_LEASE_SECONDS", "60", "at least 7500"),
    ],
)
def test_unsafe_sync_integer_is_rejected(monkeypatch, name, value, message):
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=message):
        sync_config()


def test_negative_explicit_overlap_is_rejected():
    with pytest.raises(ValueError, match="non-negative"):
        next_watermark(datetime(2026, 1, 1, tzinfo=UTC), overlap=-1)


def test_future_initial_watermark_is_rejected(monkeypatch):
    monkeypatch.setenv("SYNC_INITIAL_WATERMARK", "2027-01-01T00:00:00Z")

    with pytest.raises(ValueError, match="after the run time"):
        initial_watermark(now=datetime(2026, 1, 1, tzinfo=UTC))


@pytest.mark.parametrize("value", ["0", "-1", "not-a-number"])
def test_fake_interval_must_be_positive(monkeypatch, value):
    monkeypatch.setenv("FAKE_INTERVAL_SECONDS", value)

    with pytest.raises(ValueError, match="FAKE_INTERVAL_SECONDS"):
        interval_seconds()


@pytest.mark.parametrize("value", ["0", "-1", "not-a-number"])
def test_fake_failure_page_must_be_positive(monkeypatch, value):
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", value)

    with pytest.raises(ValueError, match="FAKE_FAIL_ON_PAGE"):
        fail_on_page()
