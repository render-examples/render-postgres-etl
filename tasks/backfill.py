"""Checkpointed historical backfill helpers.

Backfill remains a separate top-level graph because it traverses a source's
object endpoint rather than its change feed. Its page loop is deliberately the
same `run_slice` implementation as incremental sync, so automatic task retries
resume from the last committed cursor instead of re-pulling the full history.

Backfill shares the connector/stream lease with incremental sync and therefore
cannot overlap it. It commits its run without touching `sync_state`.
"""

from __future__ import annotations

from datetime import UTC, datetime

from connectors.base import Connector, parse_iso, to_utc
from db import connect
from tasks.fetch import run_slice
from tasks.state import SliceStore, open_backfill_run


def backfill_window(since: str, until: str | None = None) -> tuple[datetime, datetime]:
    window_start = parse_iso(since)
    window_end = to_utc(parse_iso(until)) if until else datetime.now(UTC)
    if window_end <= window_start:
        raise ValueError(
            f"empty backfill window: {window_start.isoformat()} .. {window_end.isoformat()}"
        )
    return window_start, window_end


def open_backfill(
    connector: Connector,
    *,
    run_id: str,
    since: str,
    until: str,
) -> dict:
    window_start, window_end = backfill_window(since, until)
    if getattr(connector, "fetch_backfill_page", None) is None:
        raise ValueError(
            f"connector {connector.name!r} does not implement fetch_backfill_page; "
            "its change feed already covers all history"
        )
    return open_backfill_run(
        connector,
        since=window_start,
        until=window_end,
        run_id=run_id,
    )


class BackfillConnector:
    """Adapter that swaps only the pagination strategy used by `run_slice`."""

    def __init__(self, connector: Connector):
        fetch = getattr(connector, "fetch_backfill_page", None)
        if fetch is None:
            raise ValueError(
                f"connector {connector.name!r} has no backfill pagination method"
            )
        self._connector = connector
        self._fetch = fetch
        self.name = connector.name
        self.stream = connector.stream
        self.target_table = connector.target_table
        self.primary_key = connector.primary_key
        self.columns = connector.columns

    def fetch_page(self, window, cursor):
        return self._fetch(window, cursor)

    def normalize(self, record):
        return self._connector.normalize(record)


def fetch_backfill_slice(connector: Connector, run_id: str) -> dict:
    adapter = BackfillConnector(connector)
    with connect() as conn:
        return run_slice(adapter, SliceStore(conn, adapter), run_id, 0)
