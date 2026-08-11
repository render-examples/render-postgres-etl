"""Slices cover `[since, until)` exactly once — no gaps, no overlaps.

Time-slice fan-out is only correct if the slices partition the window. A gap
means records that no task ever fetches and that the watermark then skips past
forever; an overlap means the same record fetched twice, which the upsert absorbs
but which quietly doubles the work.

The interesting case is an unaligned window, because `until` is whatever `now`
happened to be — never a round number.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connectors.base import Window, even_windows
from connectors.fake import CONNECTOR

INTERVAL = 15


@pytest.fixture(autouse=True)
def _fake_source(monkeypatch):
    monkeypatch.setenv("FAKE_INTERVAL_SECONDS", str(INTERVAL))
    monkeypatch.setenv("SYNC_PAGE_SIZE", "100")
    monkeypatch.setenv("SYNC_SLICE_COUNT", "8")


def drain(window: Window) -> tuple[list[str], int]:
    ids: list[str] = []
    cursor, pages = None, 0
    while True:
        page = CONNECTOR.fetch_page(window, cursor)
        pages += 1
        ids.extend(row["id"] for row in page.rows)
        cursor = page.next_cursor
        if not page.has_more:
            return ids, pages


def grid_ids(since: datetime, until: datetime) -> set[str]:
    """Every grid point passing direct datetime bounds.

    The deliberately wider candidate range keeps this oracle independent from
    the connector's ceiling-division implementation.
    """
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    low = int((since - epoch).total_seconds() // INTERVAL) - 1
    high = int((until - epoch).total_seconds() // INTERVAL) + 1
    return {
        f"chg_{index}"
        for index in range(low, high + 1)
        if since <= epoch + timedelta(seconds=index * INTERVAL) < until
    }


def test_even_windows_partition_the_range():
    since = datetime(2026, 3, 2, tzinfo=UTC)
    until = since + timedelta(hours=7)
    windows = even_windows(since, until, 4)

    assert windows[0].start == since
    assert windows[-1].end == until
    # Each window starts exactly where the previous one ended.
    for earlier, later in zip(windows, windows[1:]):
        assert earlier.end == later.start


def test_even_windows_absorbs_a_rounding_remainder():
    """The last window takes the remainder, so `until` is covered exactly."""
    since = datetime(2026, 3, 2, tzinfo=UTC)
    until = since + timedelta(seconds=1000)
    windows = even_windows(since, until, 3)

    assert len(windows) == 3
    assert windows[-1].end == until


def test_empty_and_inverted_ranges_yield_no_windows():
    now = datetime(2026, 3, 2, tzinfo=UTC)
    assert even_windows(now, now, 8) == []
    assert even_windows(now, now - timedelta(hours=1), 8) == []


def test_slices_cover_an_unaligned_window_exactly_once():
    # A realistic `until`: sub-second precision, aligned to nothing.
    until = datetime(2026, 3, 2, 12, 34, 56, 789_000, tzinfo=UTC)
    since = until - timedelta(days=7)

    fetched: list[str] = []
    for window in CONNECTOR.plan_windows(since, until):
        ids, _ = drain(window)
        fetched.extend(ids)

    assert len(fetched) == len(set(fetched)), "a record was fetched by two slices"
    assert set(fetched) == grid_ids(since, until), (
        "slices do not cover the window exactly"
    )


def test_fractional_bounds_neither_include_before_start_nor_drop_before_end():
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    window = Window(
        index=0,
        start=epoch + timedelta(seconds=15, milliseconds=100),
        end=epoch + timedelta(seconds=30, milliseconds=100),
    )

    ids, _ = drain(window)

    assert ids == ["chg_2"]


def test_default_fan_out_reaches_the_demo_failure_page():
    """`FAKE_FAIL_ON_PAGE=47` has to name a page that actually exists.

    With the shipped defaults each slice is 51 pages, so page 47 is real and is
    not the last page. If a default changes and this fails, fix the README demo
    rather than the assertion.
    """
    until = datetime(2026, 3, 2, 12, 34, 56, tzinfo=UTC)
    since = until - timedelta(days=7)

    windows = CONNECTOR.plan_windows(since, until)
    assert len(windows) == 8
    for window in windows:
        _, pages = drain(window)
        assert pages > 47


def test_a_slice_boundary_record_belongs_to_exactly_one_slice():
    """A record landing exactly on a boundary must not be claimed twice."""
    since = datetime(2026, 3, 2, tzinfo=UTC)
    until = since + timedelta(seconds=INTERVAL * 200)
    windows = even_windows(since, until, 2)
    boundary = windows[0].end
    assert int(boundary.timestamp()) % INTERVAL == 0

    first, _ = drain(windows[0])
    second, _ = drain(windows[1])
    boundary_id = f"chg_{int(boundary.timestamp()) // INTERVAL}"

    assert boundary_id not in first
    assert boundary_id == second[0]
