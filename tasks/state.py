"""Watermark, run, and slice bookkeeping — the durable part of the sync.

The checkpoint that matters is `sync_slice.cursor`. It is written in the same
transaction as the rows for the page it describes, which is the whole reason a
crash on page 47 costs page 47 and nothing else.
"""
from __future__ import annotations

import logging
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from psycopg import sql

from connectors.base import Connector, relative_or_iso, staging_table, to_utc
from db import log_event, transaction
from tasks.load import stage_page_sql

RUN_RUNNING = "running"
RUN_LOADED = "loaded"
RUN_COMMITTED = "committed"
RUN_FAILED = "failed"

SLICE_PENDING = "pending"
SLICE_COMPLETE = "complete"


def slice_count() -> int:
    """Fan-out width.

    Kept modest by default: a workspace has a maximum number of concurrent task
    runs, and one sync should not starve everything else in it.
    """
    return int(os.getenv("SYNC_SLICE_COUNT", "8"))


def overlap_seconds() -> int:
    return int(os.getenv("SYNC_OVERLAP_SECONDS", "300"))


def initial_watermark(*, now: datetime | None = None) -> datetime:
    now = to_utc(now or datetime.now(UTC))
    return relative_or_iso(os.getenv("SYNC_INITIAL_WATERMARK", "7d"), now=now)


def next_watermark(window_end: datetime, *, overlap: int | None = None) -> datetime:
    """Where the watermark lands after a successful load.

    `window_end` minus a lateness buffer — deliberately *not* the maximum
    timestamp observed in the data. Deriving it from observed rows means an empty
    slice, or clock skew between this host and the source API, silently opens a
    gap that nothing will ever go back and fill. Re-covering a few seconds on
    every run costs a handful of redundant upserts, which the `on conflict` guard
    in tasks/load.py already makes free.
    """
    overlap = overlap_seconds() if overlap is None else overlap
    return to_utc(window_end) - timedelta(seconds=overlap)


@dataclass
class SliceState:
    run_id: str
    slice_index: int
    window_start: datetime
    window_end: datetime
    cursor: str | None
    pages_fetched: int
    rows_staged: int
    attempts: int
    status: str


class SliceStore:
    """Postgres-backed checkpoint store for one slice.

    Holds a single connection for the life of the slice and commits once per
    page. `fetch_slice` talks to this rather than to psycopg directly, so the
    fetch loop can be unit-tested against an in-memory store without a database
    or the Render SDK (see tests/test_resume.py).
    """

    def __init__(self, conn, connector: Connector):
        self.conn = conn
        self.connector = connector

    def load(self, run_id: str, slice_index: int) -> SliceState | None:
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    select run_id, slice_index, window_start, window_end, cursor,
                           pages_fetched, rows_staged, attempts, status
                      from sync_slice
                     where run_id = %s and slice_index = %s
                    """,
                    (run_id, slice_index),
                )
                row = cur.fetchone()
        return SliceState(**row) if row else None

    def begin_attempt(self, run_id: str, slice_index: int) -> int:
        """Record that another try is starting, and return which one it is."""
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    update sync_slice
                       set attempts = attempts + 1, updated_at = now()
                     where run_id = %s and slice_index = %s
                    returning attempts
                    """,
                    (run_id, slice_index),
                )
                return cur.fetchone()["attempts"]

    def stage_page(
        self,
        run_id: str,
        slice_index: int,
        *,
        rows: list[dict],
        cursor: str | None,
        pages_fetched: int,
        rows_staged: int,
    ) -> None:
        """Persist one page's rows and its checkpoint atomically.

        Both statements are in one transaction on purpose. If the rows committed
        but the cursor did not, a retry would re-fetch and re-stage that page; if
        the cursor committed but the rows did not, the page would be skipped
        entirely and its records silently lost.
        """
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                if rows:
                    cur.executemany(
                        stage_page_sql(self.connector),
                        [self._staged_values(run_id, row) for row in rows],
                    )
                cur.execute(
                    """
                    update sync_slice
                       set cursor = %s, pages_fetched = %s, rows_staged = %s, updated_at = now()
                     where run_id = %s and slice_index = %s
                    """,
                    (cursor, pages_fetched, rows_staged, run_id, slice_index),
                )

    def _staged_values(self, run_id: str, row: dict) -> tuple:
        return (run_id, *(row[column.name] for column in self.connector.columns))

    def mark_complete(self, run_id: str, slice_index: int) -> None:
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    update sync_slice
                       set status = %s, updated_at = now()
                     where run_id = %s and slice_index = %s
                    """,
                    (SLICE_COMPLETE, run_id, slice_index),
                )


def read_watermark(connector: Connector) -> datetime | None:
    with transaction() as cur:
        cur.execute(
            "select watermark from sync_state where connector = %s and stream = %s",
            (connector.name, connector.stream),
        )
        row = cur.fetchone()
    return row["watermark"] if row else None


def abandon_stale_runs(connector: Connector, *, keep_run_id: str) -> int:
    """Drop staged rows belonging to earlier runs that never committed.

    Staging is keyed by `run_id` and `load_batch` only ever reads its own run's
    rows, so a run that failed permanently leaves its partial rows behind where
    nothing will collect them. Left alone they accumulate forever.

    Safe because the cron trigger stays alive for the whole run, and Render will
    not start a second instance of a cron job while the first is still going —
    so any earlier non-committed run is definitionally finished, not racing this
    one. A run that got as far as `loaded` has already cleared its own staging;
    its window simply gets re-covered because the watermark never moved.
    """
    with transaction() as cur:
        cur.execute(
            sql.SQL(
                """
                delete from {staging}
                 where run_id in (
                       select run_id from sync_run
                        where connector = %s and stream = %s
                          and status <> %s and run_id <> %s
                 )
                """
            ).format(staging=sql.Identifier(staging_table(connector))),
            (connector.name, connector.stream, RUN_COMMITTED, keep_run_id),
        )
        orphaned = cur.rowcount
        cur.execute(
            """
            update sync_run set status = %s, updated_at = now()
             where connector = %s and stream = %s and status = %s and run_id <> %s
            """,
            (RUN_FAILED, connector.name, connector.stream, RUN_RUNNING, keep_run_id),
        )

    if orphaned:
        log_event(
            logging.WARNING,
            "abandoned_stale_staging_rows",
            connector=connector.name,
            stream=connector.stream,
            rows_deleted=orphaned,
        )
    return orphaned


def open_run(connector: Connector, *, now: datetime | None = None, run_id: str | None = None) -> dict:
    """Claim a run row, compute `[since, until)`, and lay down its slice rows.

    `since` is the stored watermark, or `SYNC_INITIAL_WATERMARK` on a cold start.
    The slice rows are written here, before any fetching, so that every slice has
    a checkpoint row to resume against even if it crashes on its very first page.
    """
    now = to_utc(now or datetime.now(UTC))
    run_id = run_id or f"run_{uuid.uuid4().hex[:16]}"

    stored = read_watermark(connector)
    since = stored if stored is not None else initial_watermark(now=now)
    until = now

    windows = connector.plan_windows(since, until)

    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (run_id, connector, stream, window_start, window_end, status)
            values (%s, %s, %s, %s, %s, %s)
            on conflict (run_id) do nothing
            """,
            (run_id, connector.name, connector.stream, since, until, RUN_RUNNING),
        )
        for window in windows:
            cur.execute(
                """
                insert into sync_slice (run_id, slice_index, window_start, window_end)
                values (%s, %s, %s, %s)
                on conflict (run_id, slice_index) do nothing
                """,
                (run_id, window.index, window.start, window.end),
            )

    orphaned = abandon_stale_runs(connector, keep_run_id=run_id)

    log_event(
        logging.INFO,
        "run_opened",
        run_id=run_id,
        connector=connector.name,
        stream=connector.stream,
        window_start=since,
        window_end=until,
        slices=len(windows),
        cold_start=stored is None,
        orphaned_rows_cleared=orphaned,
    )
    return {
        "run_id": run_id,
        "connector": connector.name,
        "stream": connector.stream,
        "window_start": since.isoformat(),
        "window_end": until.isoformat(),
        "slice_indexes": [window.index for window in windows],
    }


def get_run(run_id: str) -> dict | None:
    with transaction() as cur:
        cur.execute(
            """
            select run_id, connector, stream, window_start, window_end, status, rows_loaded
              from sync_run where run_id = %s
            """,
            (run_id,),
        )
        return cur.fetchone()


def mark_run_status(run_id: str, status: str, *, rows_loaded: int | None = None) -> None:
    with transaction() as cur:
        cur.execute(
            """
            update sync_run
               set status = %s,
                   rows_loaded = coalesce(%s, rows_loaded),
                   updated_at = now()
             where run_id = %s
            """,
            (status, rows_loaded, run_id),
        )


def incomplete_slices(run_id: str) -> list[int]:
    with transaction() as cur:
        cur.execute(
            "select slice_index from sync_slice where run_id = %s and status <> %s order by slice_index",
            (run_id, SLICE_COMPLETE),
        )
        return [row["slice_index"] for row in cur.fetchall()]


def advance_watermark(run_id: str) -> dict:
    """Move the watermark forward, but only for a run whose load has committed.

    This is the guard that keeps a failed load from being forgotten: if
    `load_batch` did not finish, the run is not `loaded`, the watermark does not
    move, and the next run re-covers the same window.
    """
    run = get_run(run_id)
    if run is None:
        raise ValueError(f"unknown run_id {run_id!r}")

    if run["status"] != RUN_LOADED:
        raise RuntimeError(
            f"refusing to advance watermark for run {run_id!r} with status {run['status']!r}: "
            f"only a {RUN_LOADED!r} run has durably landed its rows"
        )

    watermark = next_watermark(run["window_end"])

    with transaction() as cur:
        # greatest(...) keeps the watermark monotonic. Without it, a late-finishing
        # run for an older window could drag it backwards and cause every
        # subsequent run to re-sync ground already covered.
        cur.execute(
            """
            insert into sync_state (connector, stream, watermark, updated_at)
            values (%s, %s, %s, now())
            on conflict (connector, stream) do update
               set watermark = greatest(sync_state.watermark, excluded.watermark),
                   updated_at = now()
            returning watermark
            """,
            (run["connector"], run["stream"], watermark),
        )
        stored = cur.fetchone()["watermark"]
        cur.execute(
            "update sync_run set status = %s, updated_at = now() where run_id = %s",
            (RUN_COMMITTED, run_id),
        )

    log_event(
        logging.INFO,
        "watermark_advanced",
        run_id=run_id,
        window_end=run["window_end"],
        watermark=stored,
        overlap_seconds=overlap_seconds(),
    )
    return {"run_id": run_id, "watermark": stored.isoformat(), "status": RUN_COMMITTED}
