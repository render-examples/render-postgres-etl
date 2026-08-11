"""Staging → target: the idempotent upsert.

Render retries a failed task run automatically, so delivery is at-least-once by
construction. Every write here is `insert … on conflict do update`, guarded so a
replayed older row can never overwrite a newer one.
"""

from __future__ import annotations

import logging

from psycopg import sql

from connectors.base import Connector, staging_table
from db import log_event, transaction
from tasks.sql import upsert_sql
from tasks.state import (
    RUN_COMMITTED,
    RUN_LOADED,
    RUN_RUNNING,
    SLICE_COMPLETE,
    renew_lease,
)


def load_batch(connector: Connector, run_id: str) -> dict:
    """Move everything staged for `run_id` into the target, then clear staging.

    The upsert and the staging cleanup share one transaction, so a crash here
    leaves staging intact and the run un-loaded. A retry then redoes the whole
    batch, which is safe precisely because the upsert is idempotent.
    """
    with transaction() as cur:
        cur.execute(
            """
            select connector, stream, status, rows_loaded
              from sync_run
             where run_id = %s
             for update
            """,
            (run_id,),
        )
        run = cur.fetchone()
        if run is None:
            raise ValueError(f"unknown run_id {run_id!r}")
        if (run["connector"], run["stream"]) != (connector.name, connector.stream):
            raise RuntimeError(
                f"run {run_id!r} belongs to {run['connector']!r}/{run['stream']!r}, "
                f"not connector {connector.name!r}/{connector.stream!r}"
            )
        if run["status"] in (RUN_LOADED, RUN_COMMITTED):
            # A response can be lost after the load transaction commits. The
            # durable row count makes the task retry return the original result
            # instead of reporting zero after staging was cleared.
            upserted = run["rows_loaded"] or 0
            return {
                "run_id": run_id,
                "target_table": connector.target_table,
                "rows_staged": 0,
                "rows_upserted": upserted,
                "status": run["status"],
                "already_loaded": True,
            }
        if run["status"] != RUN_RUNNING:
            raise RuntimeError(
                f"refusing to load run {run_id!r} from status {run['status']!r}"
            )

        cur.execute(
            """
            select slice_index
              from sync_slice
             where run_id = %s and status <> %s
             order by slice_index
            """,
            (run_id, SLICE_COMPLETE),
        )
        pending = [row["slice_index"] for row in cur.fetchall()]
        if pending:
            # Loading a partial window would advance the watermark past records
            # that were never fetched.
            raise RuntimeError(
                f"run {run_id!r} has incomplete slices {pending}; "
                "refusing to load a partial window"
            )

        renew_lease(cur, run_id)
        cur.execute(upsert_sql(connector), (run_id,))
        upserted = cur.rowcount

        cur.execute(
            sql.SQL("delete from {staging} where run_id = %s").format(
                staging=sql.Identifier(staging_table(connector))
            ),
            (run_id,),
        )
        staged = cur.rowcount
        cur.execute(
            """
            update sync_run
               set status = %s, rows_loaded = %s, updated_at = now()
             where run_id = %s
            """,
            (RUN_LOADED, upserted, run_id),
        )

    log_event(
        logging.INFO,
        "batch_loaded",
        run_id=run_id,
        target_table=connector.target_table,
        rows_staged=staged,
        rows_upserted=upserted,
    )
    return {
        "run_id": run_id,
        "target_table": connector.target_table,
        "rows_staged": staged,
        "rows_upserted": upserted,
        "status": RUN_LOADED,
        "already_loaded": False,
    }
