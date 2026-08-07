"""One-shot historical backfill, for history older than a source's change feed.

Deliberately separate from `run_sync`: it uses a different traversal (paging the
object endpoint by creation time) and it runs once, so folding it into the normal
path as a branch would complicate the graph everyone reads for something almost
nobody runs twice.

It reuses the same staging table and the same guarded upsert as the incremental
path, so a backfill that overlaps live data cannot clobber a newer row — the
`where source_updated_at <` guard sorts that out regardless of which task staged
the row.

Never touches the watermark. `run_sync` owns that, and a backfill covering old
history says nothing about how current the sync is.
"""
from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime

from connectors.base import Connector, Window, parse_iso, to_utc
from db import connect, log_event, transaction
from tasks.load import load_batch, stage_page_sql
from tasks.migrate import migrate
from tasks.state import RUN_RUNNING, SLICE_COMPLETE


def backfill(connector: Connector, *, since: str, until: str | None = None) -> dict:
    """Page `[since, until)` through the connector's backfill seam into the target."""
    fetch_backfill_page = getattr(connector, "fetch_backfill_page", None)
    if fetch_backfill_page is None:
        raise ValueError(
            f"connector {connector.name!r} does not implement fetch_backfill_page; "
            "its change feed already covers all history, so run_sync is enough"
        )

    migrate(connector)

    window_start = parse_iso(since)
    window_end = to_utc(parse_iso(until)) if until else datetime.now(UTC)
    if window_end <= window_start:
        raise ValueError(f"empty backfill window: {window_start.isoformat()} .. {window_end.isoformat()}")

    run_id = f"backfill_{uuid.uuid4().hex[:16]}"

    # A backfill is one sequential window, not a fan-out: the object endpoints it
    # pages are exactly the ones that cannot be sliced by change time.
    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (run_id, connector, stream, window_start, window_end, status)
            values (%s, %s, %s, %s, %s, %s)
            """,
            (run_id, connector.name, connector.stream, window_start, window_end, RUN_RUNNING),
        )
        cur.execute(
            """
            insert into sync_slice (run_id, slice_index, window_start, window_end, status)
            values (%s, 0, %s, %s, %s)
            """,
            (run_id, window_start, window_end, SLICE_COMPLETE),
        )

    window = Window(index=0, start=window_start, end=window_end)
    cursor: str | None = None
    pages = 0
    staged = 0

    with connect() as conn:
        while True:
            page = fetch_backfill_page(window, cursor)
            rows = [connector.normalize(record) for record in page.rows]
            pages += 1
            staged += len(rows)

            with conn.transaction():
                with conn.cursor() as cur:
                    if rows:
                        cur.executemany(
                            stage_page_sql(connector),
                            [(run_id, *(row[column.name] for column in connector.columns)) for row in rows],
                        )

            log_event(logging.INFO, "backfill_page", run_id=run_id, page=pages, rows=len(rows))

            cursor = page.next_cursor
            if not page.has_more:
                break

    result = load_batch(connector, run_id)
    result["pages_fetched"] = pages
    result["rows_fetched"] = staged
    log_event(logging.INFO, "backfill_complete", run_id=run_id, pages=pages, rows=staged)
    return result
