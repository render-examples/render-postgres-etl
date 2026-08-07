"""Staging → target: the idempotent upsert.

Render retries a failed task run automatically, so delivery is at-least-once by
construction. Every write here is `insert … on conflict do update`, guarded so a
replayed older row can never overwrite a newer one.
"""
from __future__ import annotations

import logging

from psycopg import sql

from connectors.base import SOURCE_UPDATED_AT, Connector, column_names, staging_table
from db import identifiers, log_event, transaction


def stage_page_sql(connector: Connector) -> sql.Composed:
    """Insert one staged row, keyed by `(run_id, primary key)`.

    Upsert rather than plain insert because a retried page re-stages rows it
    already wrote. The re-fetched copy is either identical or newer, so last
    write wins is correct here; the guarded upsert into the target below is where
    ordering actually has to be enforced.
    """
    columns = column_names(connector)
    updatable = [name for name in columns if name not in connector.primary_key]

    return sql.SQL(
        """
        insert into {table} ({columns})
        values ({placeholders})
        on conflict (run_id, {conflict}) do update set {assignments}
        """
    ).format(
        table=sql.Identifier(staging_table(connector)),
        columns=identifiers(("run_id", *columns)),
        placeholders=sql.SQL(", ").join(sql.Placeholder() * (len(columns) + 1)),
        conflict=identifiers(connector.primary_key),
        assignments=sql.SQL(", ").join(
            sql.SQL("{col} = excluded.{col}").format(col=sql.Identifier(name)) for name in updatable
        ),
    )


def upsert_sql(connector: Connector) -> sql.Composed:
    """The idempotent upsert, staging → target.

    Two details carry the whole design:

    `distinct on (primary key) … order by primary key, source_updated_at desc`
    picks the newest staged version of each record. Necessary because two slices
    can legitimately stage different rows that map to the same target key — a
    Stripe charge updated twice lands as two events in two different time
    windows — and Postgres rejects an `on conflict do update` that would touch
    the same row twice in one statement.

    The `where` clause on the update is the part people leave out. Without it, a
    replayed older page silently reverts a row that a later page already
    corrected. With it, at-least-once delivery is safe and so is out-of-order
    replay: an older row simply matches nothing and is skipped.
    """
    columns = column_names(connector)
    updatable = [name for name in columns if name not in connector.primary_key]
    target = sql.Identifier(connector.target_table)

    return sql.SQL(
        """
        insert into {target} ({columns})
        select distinct on ({conflict}) {columns}
          from {staging}
         where run_id = %s
         order by {conflict}, {updated_at} desc
        on conflict ({conflict}) do update set {assignments}
         where {target}.{updated_at} < excluded.{updated_at}
        """
    ).format(
        target=target,
        staging=sql.Identifier(staging_table(connector)),
        columns=identifiers(columns),
        conflict=identifiers(connector.primary_key),
        updated_at=sql.Identifier(SOURCE_UPDATED_AT),
        assignments=sql.SQL(", ").join(
            sql.SQL("{col} = excluded.{col}").format(col=sql.Identifier(name)) for name in updatable
        ),
    )


def load_batch(connector: Connector, run_id: str) -> dict:
    """Move everything staged for `run_id` into the target, then clear staging.

    The upsert and the staging cleanup share one transaction, so a crash here
    leaves staging intact and the run un-loaded. A retry then redoes the whole
    batch, which is safe precisely because the upsert is idempotent.
    """
    from tasks.state import RUN_LOADED, incomplete_slices, mark_run_status

    pending = incomplete_slices(run_id)
    if pending:
        # Loading a partial window would advance the watermark past records that
        # were never fetched, and nothing would ever come back for them.
        raise RuntimeError(f"run {run_id!r} has incomplete slices {pending}; refusing to load a partial window")

    with transaction() as cur:
        cur.execute(upsert_sql(connector), (run_id,))
        upserted = cur.rowcount

        cur.execute(
            sql.SQL("delete from {staging} where run_id = %s").format(
                staging=sql.Identifier(staging_table(connector))
            ),
            (run_id,),
        )
        staged = cur.rowcount

    mark_run_status(run_id, RUN_LOADED, rows_loaded=upserted)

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
    }
