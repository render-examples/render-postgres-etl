"""Watermark, run, and slice bookkeeping — the durable part of the sync.

The checkpoint that matters is `sync_slice.cursor`. It is written in the same
transaction as the rows for the page it describes, which is the whole reason a
crash on page 47 costs page 47 and nothing else.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from psycopg import sql

from config import sync_config
from connectors.base import Connector, relative_or_iso, staging_table, to_utc
from db import log_event, transaction
from tasks.sql import stage_page_sql

RUN_RUNNING = "running"
RUN_LOADED = "loaded"
RUN_COMMITTED = "committed"
RUN_FAILED = "failed"

SLICE_PENDING = "pending"
SLICE_COMPLETE = "complete"


class ConcurrentRunError(RuntimeError):
    """Raised when a connector/stream already has a live owner."""


def overlap_seconds() -> int:
    return sync_config().overlap_seconds


def initial_watermark(*, now: datetime | None = None) -> datetime:
    now = to_utc(now or datetime.now(UTC))
    watermark = relative_or_iso(sync_config().initial_watermark, now=now)
    if watermark > now:
        raise ValueError(
            f"SYNC_INITIAL_WATERMARK resolves to {watermark.isoformat()}, "
            f"which is after the run time {now.isoformat()}"
        )
    return watermark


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
    if overlap < 0:
        raise ValueError(f"overlap must be non-negative, got {overlap}")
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


def renew_lease(cur, run_id: str) -> None:
    """Extend the lease only when this run still owns it."""
    cur.execute(
        """
        update sync_lease
           set expires_at = now() + (%s * interval '1 second'),
               updated_at = now()
         where run_id = %s
        returning run_id
        """,
        (sync_config().lease_seconds, run_id),
    )
    if cur.fetchone() is None:
        raise ConcurrentRunError(
            f"run {run_id!r} no longer owns its connector/stream lease; "
            "refusing to write more staged data"
        )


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
                renew_lease(cur, run_id)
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
        complete: bool,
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
                renew_lease(cur, run_id)
                cur.execute(
                    """
                    update sync_slice
                       set cursor = %s,
                           pages_fetched = %s,
                           rows_staged = %s,
                           status = case when %s then %s else status end,
                           updated_at = now()
                     where run_id = %s and slice_index = %s
                    """,
                    (
                        cursor,
                        pages_fetched,
                        rows_staged,
                        complete,
                        SLICE_COMPLETE,
                        run_id,
                        slice_index,
                    ),
                )

    def _staged_values(self, run_id: str, row: dict) -> tuple:
        return (run_id, *(row[column.name] for column in self.connector.columns))


def read_watermark(connector: Connector) -> datetime | None:
    with transaction() as cur:
        cur.execute(
            "select watermark from sync_state where connector = %s and stream = %s",
            (connector.name, connector.stream),
        )
        row = cur.fetchone()
    return row["watermark"] if row else None


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def _acquire_lease(cur, connector: Connector, run_id: str) -> None:
    """Atomically claim the one active slot for this connector and stream.

    Cron serialization only covers cron instances; Dashboard/API starts and
    backfills can still overlap. The database lease is therefore the actual
    correctness boundary. Its expiry is longer than every task timeout, so an
    expired owner cannot still be writing.
    """
    cur.execute(
        """
        insert into sync_lease (connector, stream, run_id, expires_at, updated_at)
        values (%s, %s, %s, now() + (%s * interval '1 second'), now())
        on conflict (connector, stream) do update
           set run_id = excluded.run_id,
               expires_at = excluded.expires_at,
               updated_at = now()
         where sync_lease.run_id = excluded.run_id
            or sync_lease.expires_at <= now()
        returning run_id
        """,
        (
            connector.name,
            connector.stream,
            run_id,
            sync_config().lease_seconds,
        ),
    )
    if cur.fetchone() is not None:
        return

    cur.execute(
        "select run_id, expires_at from sync_lease where connector = %s and stream = %s",
        (connector.name, connector.stream),
    )
    owner = cur.fetchone()
    raise ConcurrentRunError(
        f"{connector.name}/{connector.stream} is already owned by run "
        f"{owner['run_id']!r} until {owner['expires_at'].isoformat()}"
    )


def _cleanup_abandoned_runs(cur, connector: Connector, *, keep_run_id: str) -> int:
    """Clean only after the caller has acquired the connector/stream lease."""
    cur.execute(
        sql.SQL(
            """
            delete from {staging}
             where run_id in (
                   select run_id
                     from sync_run
                    where connector = %s
                      and stream = %s
                      and status <> %s
                      and run_id <> %s
             )
            """
        ).format(staging=sql.Identifier(staging_table(connector))),
        (connector.name, connector.stream, RUN_COMMITTED, keep_run_id),
    )
    orphaned = cur.rowcount
    cur.execute(
        """
        update sync_run
           set status = %s, updated_at = now()
         where connector = %s
           and stream = %s
           and status in (%s, %s)
           and run_id <> %s
        """,
        (
            RUN_FAILED,
            connector.name,
            connector.stream,
            RUN_RUNNING,
            RUN_LOADED,
            keep_run_id,
        ),
    )
    return orphaned


def _claim_window_run(
    connector: Connector,
    *,
    run_id: str,
    kind: str,
    since: datetime,
    until: datetime,
    windows,
) -> dict:
    """Create or idempotently reopen a run and claim its lease."""
    with transaction() as cur:
        cur.execute(
            """
            select run_id, connector, stream, kind, window_start, window_end, status
              from sync_run
             where run_id = %s
             for update
            """,
            (run_id,),
        )
        existing = cur.fetchone()
        if existing:
            identity = (existing["connector"], existing["stream"], existing["kind"])
            expected = (connector.name, connector.stream, kind)
            if identity != expected:
                raise RuntimeError(
                    f"run {run_id!r} belongs to {identity}, not requested {expected}"
                )
            since = existing["window_start"]
            until = existing["window_end"]
            if existing["status"] == RUN_COMMITTED:
                cur.execute(
                    "select slice_index from sync_slice where run_id = %s order by slice_index",
                    (run_id,),
                )
                return {
                    "run_id": run_id,
                    "connector": connector.name,
                    "stream": connector.stream,
                    "kind": kind,
                    "window_start": since.isoformat(),
                    "window_end": until.isoformat(),
                    "slice_indexes": [row["slice_index"] for row in cur.fetchall()],
                    "status": RUN_COMMITTED,
                    "orphaned_rows_cleared": 0,
                }
            if existing["status"] != RUN_RUNNING:
                raise RuntimeError(
                    f"cannot reopen run {run_id!r} from status {existing['status']!r}"
                )
        else:
            cur.execute(
                """
                insert into sync_run (
                    run_id, connector, stream, kind, window_start, window_end, status
                )
                values (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    connector.name,
                    connector.stream,
                    kind,
                    since,
                    until,
                    RUN_RUNNING,
                ),
            )

        _acquire_lease(cur, connector, run_id)
        orphaned = _cleanup_abandoned_runs(cur, connector, keep_run_id=run_id)

        if not existing:
            for window in windows:
                cur.execute(
                    """
                    insert into sync_slice (
                        run_id, slice_index, window_start, window_end
                    )
                    values (%s, %s, %s, %s)
                    """,
                    (run_id, window.index, window.start, window.end),
                )

        cur.execute(
            "select slice_index from sync_slice where run_id = %s order by slice_index",
            (run_id,),
        )
        slice_indexes = [row["slice_index"] for row in cur.fetchall()]
        status = RUN_RUNNING
        if not slice_indexes:
            # A successful no-op is terminal. Leaving it as `running` makes the
            # next run incorrectly relabel a successful task as failed.
            cur.execute(
                "update sync_run set status = %s, updated_at = now() where run_id = %s",
                (RUN_COMMITTED, run_id),
            )
            cur.execute("delete from sync_lease where run_id = %s", (run_id,))
            status = RUN_COMMITTED

    return {
        "run_id": run_id,
        "connector": connector.name,
        "stream": connector.stream,
        "kind": kind,
        "window_start": since.isoformat(),
        "window_end": until.isoformat(),
        "slice_indexes": slice_indexes,
        "status": status,
        "orphaned_rows_cleared": orphaned,
    }


def open_run(
    connector: Connector,
    *,
    now: datetime | None = None,
    run_id: str | None = None,
) -> dict:
    """Claim a sync run and lay down all checkpoint rows before fan-out."""
    now = to_utc(now or datetime.now(UTC))
    run_id = run_id or new_run_id()

    stored = read_watermark(connector)
    since = stored if stored is not None else initial_watermark(now=now)
    windows = connector.plan_windows(since, now)
    result = _claim_window_run(
        connector,
        run_id=run_id,
        kind="sync",
        since=since,
        until=now,
        windows=windows,
    )

    log_event(
        logging.INFO,
        "run_opened",
        run_id=run_id,
        connector=connector.name,
        stream=connector.stream,
        window_start=result["window_start"],
        window_end=result["window_end"],
        slices=len(result["slice_indexes"]),
        cold_start=stored is None,
        orphaned_rows_cleared=result["orphaned_rows_cleared"],
        status=result["status"],
    )
    return result


def open_backfill_run(
    connector: Connector,
    *,
    since: datetime,
    until: datetime,
    run_id: str,
) -> dict:
    """Claim one checkpointed window without changing incremental state."""
    from connectors.base import Window

    result = _claim_window_run(
        connector,
        run_id=run_id,
        kind="backfill",
        since=to_utc(since),
        until=to_utc(until),
        windows=[Window(index=0, start=to_utc(since), end=to_utc(until))],
    )
    log_event(
        logging.INFO,
        "backfill_opened",
        run_id=run_id,
        connector=connector.name,
        window_start=result["window_start"],
        window_end=result["window_end"],
    )
    return result


def get_run(run_id: str) -> dict | None:
    with transaction() as cur:
        cur.execute(
            """
            select run_id, connector, stream, kind, window_start, window_end,
                   status, rows_loaded
              from sync_run where run_id = %s
            """,
            (run_id,),
        )
        return cur.fetchone()


def fail_run(run_id: str) -> bool:
    """Fail and release a run unless it already committed.

    The parent can be canceled after `advance_watermark` committed but before the
    result reached it. Never let that cancellation downgrade durable success.
    """
    with transaction() as cur:
        cur.execute(
            """
            update sync_run
               set status = %s, updated_at = now()
             where run_id = %s
               and status <> %s
            returning run_id
            """,
            (RUN_FAILED, run_id, RUN_COMMITTED),
        )
        changed = cur.fetchone() is not None
        if changed:
            cur.execute("delete from sync_lease where run_id = %s", (run_id,))
        return changed


def advance_watermark(run_id: str) -> dict:
    """Move the watermark forward, but only for a run whose load has committed.

    This is the guard that keeps a failed load from being forgotten: if
    `load_batch` did not finish, the run is not `loaded`, the watermark does not
    move, and the next run re-covers the same window.
    """
    with transaction() as cur:
        cur.execute(
            """
            select run_id, connector, stream, kind, window_end, status
              from sync_run
             where run_id = %s
             for update
            """,
            (run_id,),
        )
        run = cur.fetchone()
        if run is None:
            raise ValueError(f"unknown run_id {run_id!r}")
        if run["kind"] != "sync":
            raise RuntimeError(
                f"run {run_id!r} is a {run['kind']!r} run and has no incremental watermark"
            )

        if run["status"] == RUN_COMMITTED:
            # A task response can be lost after the transaction commits. Returning
            # the durable result makes the configured task retries idempotent.
            cur.execute(
                "select watermark from sync_state where connector = %s and stream = %s",
                (run["connector"], run["stream"]),
            )
            state = cur.fetchone()
            if state is None:
                raise RuntimeError(f"committed run {run_id!r} has no sync_state row")
            stored = state["watermark"]
            return {
                "run_id": run_id,
                "watermark": stored.isoformat(),
                "status": RUN_COMMITTED,
                "already_committed": True,
            }

        if run["status"] != RUN_LOADED:
            raise RuntimeError(
                f"refusing to advance watermark for run {run_id!r} with status "
                f"{run['status']!r}: only a {RUN_LOADED!r} run has durably landed its rows"
            )

        renew_lease(cur, run_id)
        watermark = next_watermark(run["window_end"])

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
        cur.execute("delete from sync_lease where run_id = %s", (run_id,))

    log_event(
        logging.INFO,
        "watermark_advanced",
        run_id=run_id,
        window_end=run["window_end"],
        watermark=stored,
        overlap_seconds=overlap_seconds(),
    )
    return {
        "run_id": run_id,
        "watermark": stored.isoformat(),
        "status": RUN_COMMITTED,
        "already_committed": False,
    }


def complete_without_watermark(run_id: str) -> dict:
    """Commit a loaded backfill and release its lease without touching sync_state."""
    with transaction() as cur:
        cur.execute(
            """
            select kind, status
              from sync_run
             where run_id = %s
             for update
            """,
            (run_id,),
        )
        run = cur.fetchone()
        if run is None:
            raise ValueError(f"unknown run_id {run_id!r}")
        if run["kind"] != "backfill":
            raise RuntimeError(f"run {run_id!r} is not a backfill")
        if run["status"] == RUN_COMMITTED:
            return {
                "run_id": run_id,
                "status": RUN_COMMITTED,
                "already_committed": True,
            }
        if run["status"] != RUN_LOADED:
            raise RuntimeError(
                f"refusing to complete backfill {run_id!r} from status {run['status']!r}"
            )

        renew_lease(cur, run_id)
        cur.execute(
            "update sync_run set status = %s, updated_at = now() where run_id = %s",
            (RUN_COMMITTED, run_id),
        )
        cur.execute("delete from sync_lease where run_id = %s", (run_id,))

    return {"run_id": run_id, "status": RUN_COMMITTED, "already_committed": False}
