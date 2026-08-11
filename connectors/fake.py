"""A deterministic synthetic source. The zero-credentials default.

Two jobs:

1. Let the template run end to end with no external account, so `SYNC_CONNECTOR`
   never has to be changed before the first successful run.
2. Make the crash-and-resume behavior *demonstrable*. `FAKE_FAIL_ON_PAGE=47`
   raises partway through a slice, and because the failure only fires on the
   first attempt, Render's retry then resumes from the checkpoint and completes.
   That is the demo in the README and the assertion in tests/test_resume.py.

Records live on a fixed grid: one record every `FAKE_INTERVAL_SECONDS` since the
Unix epoch, with every field derived from the grid index. The grid is absolute
rather than relative to "now", which is what makes a re-run of the same window
produce byte-identical rows — the property tests/test_upsert.py relies on.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime

from connectors.base import (
    Column,
    Connector,
    Page,
    Window,
    even_windows,
    page_size,
    to_utc,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_STATUSES = ("succeeded", "pending", "failed")


def interval_seconds() -> int:
    raw = os.getenv("FAKE_INTERVAL_SECONDS", "15")
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"FAKE_INTERVAL_SECONDS must be an integer, got {raw!r}"
        ) from exc
    if value < 1:
        raise ValueError(f"FAKE_INTERVAL_SECONDS must be at least 1, got {value}")
    return value


def fail_on_page() -> int | None:
    raw = os.getenv("FAKE_FAIL_ON_PAGE")
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"FAKE_FAIL_ON_PAGE must be an integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"FAKE_FAIL_ON_PAGE must be at least 1, got {value}")
    return value


def fail_on_slice() -> str:
    """Which slice injects the failure. `*` means every slice.

    Defaults to slice 0 so the README demo fails once, in one slice, and the run
    still completes after that slice's retry. Failing in every slice would
    exhaust `fetch_slice`'s retries and fail the whole run, which demonstrates
    the opposite of the point.
    """
    return os.getenv("FAKE_FAIL_ON_SLICE", "0")


class InjectedFailure(RuntimeError):
    """Raised by the fake source instead of a real API/network error."""


def _grid_index(moment: datetime, interval: int) -> int:
    """The first grid index at or after `moment`."""
    delta = to_utc(moment) - _EPOCH
    microseconds = (
        delta.days * 86_400 + delta.seconds
    ) * 1_000_000 + delta.microseconds
    if microseconds <= 0:
        return 0
    interval_microseconds = interval * 1_000_000
    return -(-microseconds // interval_microseconds)


def _record(index: int, interval: int) -> dict:
    return {
        "id": f"chg_{index}",
        "amount": (index * 37) % 100_000 + 100,
        "currency": "usd",
        "status": _STATUSES[index % len(_STATUSES)],
        "updated_at": datetime.fromtimestamp(index * interval, tz=UTC).isoformat(),
    }


class FakeConnector:
    name = "fake"
    stream = "charges"
    # Keep demo rows physically separate from a real connector's destination.
    # A reader can run the credential-free tour, switch to Stripe, and never
    # mix synthetic `chg_*` records into production-shaped `charges`.
    target_table = "fake_charges"
    primary_key = ("id",)
    columns = (
        Column("id", "text"),
        Column("amount", "bigint"),
        Column("currency", "text"),
        Column("status", "text"),
        Column("source_updated_at", "timestamptz"),
    )

    def plan_windows(self, since: datetime, until: datetime) -> list[Window]:
        from config import sync_config

        return even_windows(since, until, sync_config().slice_count)

    def fetch_page(self, window: Window, cursor: str | None) -> Page:
        interval = interval_seconds()
        limit = page_size()

        # The cursor is just the next page number. Real cursors are opaque
        # strings; this one is legible on purpose so a checkpointed value in
        # sync_slice.cursor is readable in the Dashboard and in psql.
        page_number = int(cursor) if cursor else 1
        self._maybe_fail(window, page_number)

        first = _grid_index(window.start, interval)
        # Exclusive upper bound: a record landing exactly on window.end belongs
        # to the next slice, so adjacent slices can never both claim it.
        last = _grid_index(window.end, interval) - 1

        start_index = first + (page_number - 1) * limit
        end_index = min(start_index + limit - 1, last)
        rows = [_record(index, interval) for index in range(start_index, end_index + 1)]
        has_more = end_index < last

        return Page(
            rows=rows,
            next_cursor=str(page_number + 1) if has_more else None,
            has_more=has_more,
        )

    def _maybe_fail(self, window: Window, page_number: int) -> None:
        target_page = fail_on_page()
        if target_page is None or page_number != target_page:
            return
        # Only on the first attempt: the retry has to be able to get past it,
        # otherwise the slice just fails permanently.
        if window.attempt > 1:
            return
        selector = fail_on_slice()
        if selector != "*" and str(window.index) != selector:
            return
        raise InjectedFailure(
            f"injected failure on page {page_number} of slice {window.index} "
            "(FAKE_FAIL_ON_PAGE); the retry will resume from the last checkpoint"
        )

    def normalize(self, record: dict) -> dict:
        return {
            "id": record["id"],
            "amount": int(record["amount"]),
            "currency": record["currency"],
            "status": record["status"],
            "source_updated_at": datetime.fromisoformat(record["updated_at"]),
        }


CONNECTOR: Connector = FakeConnector()
