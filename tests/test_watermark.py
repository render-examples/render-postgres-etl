"""The watermark never advances past a failed load.

If it did, the window whose rows never landed would be skipped forever — the
failure mode that turns a "successful" sync into silent, permanent data loss. It
is guarded in two places: `advance_watermark` refuses to run for a run that is not
`loaded`, and the update itself is `greatest(...)` so it can only move forward.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from db import transaction
from tasks.load import load_batch
from tasks.sql import stage_page_sql
from tasks.state import (
    RUN_COMMITTED,
    RUN_LOADED,
    SLICE_COMPLETE,
    advance_watermark,
    fail_run,
    get_run,
    initial_watermark,
    next_watermark,
    read_watermark,
)

WINDOW_END = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
WINDOW_START = WINDOW_END - timedelta(hours=6)


def test_watermark_lags_the_window_by_the_overlap():
    assert next_watermark(WINDOW_END, overlap=300) == WINDOW_END - timedelta(
        seconds=300
    )


def test_overlap_is_configurable(monkeypatch):
    monkeypatch.setenv("SYNC_OVERLAP_SECONDS", "900")
    assert next_watermark(WINDOW_END) == WINDOW_END - timedelta(seconds=900)


def test_zero_overlap_is_honored():
    assert next_watermark(WINDOW_END, overlap=0) == WINDOW_END


def test_initial_watermark_defaults_to_seven_days_ago():
    now = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
    assert initial_watermark(now=now) == now - timedelta(days=7)


def test_initial_watermark_accepts_a_relative_age(monkeypatch):
    monkeypatch.setenv("SYNC_INITIAL_WATERMARK", "12h")
    now = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
    assert initial_watermark(now=now) == now - timedelta(hours=12)


def test_initial_watermark_accepts_an_absolute_timestamp(monkeypatch):
    monkeypatch.setenv("SYNC_INITIAL_WATERMARK", "2026-01-01T00:00:00Z")
    assert initial_watermark(now=datetime(2026, 3, 2, tzinfo=UTC)) == datetime(
        2026, 1, 1, tzinfo=UTC
    )


# --- Integration ----------------------------------------------------------


def _run_row(run_id: str, connector, status: str) -> None:
    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (
                run_id, connector, stream, kind, window_start, window_end, status
            )
            values (%s, %s, %s, 'sync', %s, %s, %s)
            """,
            (
                run_id,
                connector.name,
                connector.stream,
                WINDOW_START,
                WINDOW_END,
                status,
            ),
        )
        cur.execute(
            """
            insert into sync_slice (run_id, slice_index, window_start, window_end, status)
            values (%s, 0, %s, %s, %s)
            """,
            (run_id, WINDOW_START, WINDOW_END, SLICE_COMPLETE),
        )
        if status in ("running", RUN_LOADED):
            cur.execute(
                """
                insert into sync_lease (connector, stream, run_id, expires_at)
                values (%s, %s, %s, now() + interval '3 hours')
                """,
                (connector.name, connector.stream, run_id),
            )


@pytest.mark.parametrize("status", ["running", "failed"])
def test_advance_refuses_a_run_that_did_not_load(pg, status):
    _run_row("run_1", pg, status)

    with pytest.raises(RuntimeError, match="refusing to advance watermark"):
        advance_watermark("run_1")

    # Unmoved, so the next run re-covers the same window.
    assert read_watermark(pg) is None


def test_advance_after_a_successful_load(pg, monkeypatch):
    monkeypatch.setenv("SYNC_OVERLAP_SECONDS", "300")
    _run_row("run_1", pg, "running")
    with transaction() as cur:
        cur.execute(
            stage_page_sql(pg),
            (
                "run_1",
                "chg_1",
                100,
                "usd",
                "succeeded",
                WINDOW_END - timedelta(minutes=5),
            ),
        )

    load = load_batch(pg, "run_1")
    assert load["status"] == RUN_LOADED

    result = advance_watermark("run_1")

    assert result["status"] == RUN_COMMITTED
    assert read_watermark(pg) == WINDOW_END - timedelta(seconds=300)


def test_watermark_only_moves_forward(pg, monkeypatch):
    """A late-finishing run for an older window must not drag it backwards."""
    monkeypatch.setenv("SYNC_OVERLAP_SECONDS", "0")
    _run_row("run_recent", pg, RUN_LOADED)
    advance_watermark("run_recent")
    assert read_watermark(pg) == WINDOW_END

    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (
                run_id, connector, stream, kind, window_start, window_end, status
            )
            values ('run_stale', %s, %s, 'sync', %s, %s, %s)
            """,
            (
                pg.name,
                pg.stream,
                WINDOW_START - timedelta(days=1),
                WINDOW_END - timedelta(days=1),
                RUN_LOADED,
            ),
        )
        cur.execute(
            """
            insert into sync_lease (connector, stream, run_id, expires_at)
            values (%s, %s, 'run_stale', now() + interval '3 hours')
            """,
            (pg.name, pg.stream),
        )

    advance_watermark("run_stale")

    assert read_watermark(pg) == WINDOW_END


def test_advance_retry_returns_the_committed_result(pg, monkeypatch):
    """A lost task response must turn the configured retry into a success."""
    monkeypatch.setenv("SYNC_OVERLAP_SECONDS", "300")
    _run_row("run_1", pg, RUN_LOADED)

    advance_watermark("run_1")
    first = read_watermark(pg)

    retried = advance_watermark("run_1")

    assert read_watermark(pg) == first
    assert retried["status"] == RUN_COMMITTED
    assert retried["already_committed"] is True


def test_parent_cancellation_cannot_downgrade_a_committed_run(pg):
    _run_row("run_1", pg, RUN_LOADED)
    advance_watermark("run_1")

    assert fail_run("run_1") is False
    assert get_run("run_1")["status"] == RUN_COMMITTED


def test_unknown_run_is_an_error(pg):
    with pytest.raises(ValueError, match="unknown run_id"):
        advance_watermark("run_does_not_exist")
