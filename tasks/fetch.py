"""`fetch_slice`: paginate one time window, checkpointing after every page.

Rows never travel through task return values. Task arguments and results are JSON
moving through the Render API, and every task run gets a fresh instance with a
fresh filesystem, so nothing one task writes to disk is visible to another.
Returning a page of records so the orchestrator can hand it to a loader is the
obvious first design, and it falls over as soon as the payload is real. This
writes rows straight into staging and returns only counts and cursors.
"""

from __future__ import annotations

import logging

from connectors.base import Connector, Window
from db import connect, log_event
from tasks.state import SLICE_COMPLETE, SliceState, SliceStore


def fetch_slice(connector: Connector, run_id: str, slice_index: int) -> dict:
    """Fetch one slice to completion, resuming from its checkpoint if it has one."""
    with connect() as conn:
        return run_slice(connector, SliceStore(conn, connector), run_id, slice_index)


def run_slice(connector: Connector, store, run_id: str, slice_index: int) -> dict:
    """The pagination loop, with the checkpoint store injected.

    `store` is a `SliceStore` in production and an in-memory double in tests,
    which is what lets the resume behavior be asserted without a database.
    """
    state: SliceState | None = store.load(run_id, slice_index)
    if state is None:
        raise ValueError(f"no sync_slice row for run {run_id!r} slice {slice_index}")

    if state.status == SLICE_COMPLETE:
        # A retry of an already-finished slice, or a re-triggered run. Re-fetching
        # the window would be harmless but pointless.
        log_event(
            logging.INFO,
            "slice_already_complete",
            run_id=run_id,
            slice_index=slice_index,
        )
        return _result(state, resumed=False, pages_this_attempt=0, skipped=True)

    attempt = store.begin_attempt(run_id, slice_index)
    resumed = state.cursor is not None

    window = Window(
        index=slice_index,
        start=state.window_start,
        end=state.window_end,
        attempt=attempt,
    )

    if resumed:
        log_event(
            logging.INFO,
            "slice_resumed",
            run_id=run_id,
            slice_index=slice_index,
            attempt=attempt,
            cursor=state.cursor,
            pages_already_fetched=state.pages_fetched,
        )

    cursor = state.cursor
    pages_fetched = state.pages_fetched
    rows_staged = state.rows_staged
    pages_this_attempt = 0

    while True:
        page = connector.fetch_page(window, cursor)
        if page.has_more and page.next_cursor is None:
            # Persisting this page would leave no way to request the next one.
            raise RuntimeError(
                f"connector {connector.name!r} returned has_more=True with no next_cursor "
                f"on page {pages_fetched + 1} of slice {slice_index}"
            )

        rows = [connector.normalize(record) for record in page.rows]

        pages_fetched += 1
        pages_this_attempt += 1
        rows_staged += len(rows)

        # One transaction: these rows and the cursor that says they are durable.
        store.stage_page(
            run_id,
            slice_index,
            rows=rows,
            cursor=page.next_cursor,
            pages_fetched=pages_fetched,
            rows_staged=rows_staged,
            complete=not page.has_more,
        )

        cursor = page.next_cursor
        if not page.has_more:
            break

    state.cursor = cursor
    state.pages_fetched = pages_fetched
    state.rows_staged = rows_staged
    state.status = SLICE_COMPLETE

    log_event(
        logging.INFO,
        "slice_complete",
        run_id=run_id,
        slice_index=slice_index,
        attempt=attempt,
        resumed=resumed,
        pages_fetched=pages_fetched,
        pages_this_attempt=pages_this_attempt,
        rows_staged=rows_staged,
    )
    return _result(
        state, resumed=resumed, pages_this_attempt=pages_this_attempt, skipped=False
    )


def _result(
    state: SliceState, *, resumed: bool, pages_this_attempt: int, skipped: bool
) -> dict:
    return {
        "run_id": state.run_id,
        "slice_index": state.slice_index,
        "status": state.status,
        "resumed": resumed,
        "skipped": skipped,
        "pages_fetched": state.pages_fetched,
        "pages_this_attempt": pages_this_attempt,
        "rows_staged": state.rows_staged,
    }
