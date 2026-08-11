"""Composable SQL for the two version-aware write boundaries."""

from __future__ import annotations

from psycopg import sql

from connectors.base import (
    SOURCE_UPDATED_AT,
    Connector,
    column_names,
    staging_table,
)
from db import identifiers


def stage_page_sql(connector: Connector) -> sql.Composed:
    """Keep the newest staged source version for `(run_id, primary key)`.

    Stripe returns newest-first. The strict guard therefore keeps the first row
    when timestamps tie and prevents an older event later in the stream from
    replacing it.
    """
    columns = column_names(connector)
    updatable = [name for name in columns if name not in connector.primary_key]

    return sql.SQL(
        """
        insert into {table} ({columns})
        values ({placeholders})
        on conflict (run_id, {conflict}) do update set {assignments}
         where {table}.{updated_at} is null
            or {table}.{updated_at} < excluded.{updated_at}
        """
    ).format(
        table=sql.Identifier(staging_table(connector)),
        columns=identifiers(("run_id", *columns)),
        placeholders=sql.SQL(", ").join(sql.Placeholder() * (len(columns) + 1)),
        conflict=identifiers(connector.primary_key),
        assignments=sql.SQL(", ").join(
            sql.SQL("{col} = excluded.{col}").format(col=sql.Identifier(name))
            for name in updatable
        ),
        updated_at=sql.Identifier(SOURCE_UPDATED_AT),
    )


def upsert_sql(connector: Connector) -> sql.Composed:
    """Move staged winners into the target without applying stale replays."""
    columns = column_names(connector)
    updatable = [name for name in columns if name not in connector.primary_key]
    target = sql.Identifier(connector.target_table)

    return sql.SQL(
        """
        insert into {target} ({columns})
        select {columns}
          from {staging}
         where run_id = %s
        on conflict ({conflict}) do update set {assignments}
         where {target}.{updated_at} is null
            or {target}.{updated_at} <= excluded.{updated_at}
        """
    ).format(
        target=target,
        staging=sql.Identifier(staging_table(connector)),
        columns=identifiers(columns),
        conflict=identifiers(connector.primary_key),
        updated_at=sql.Identifier(SOURCE_UPDATED_AT),
        assignments=sql.SQL(", ").join(
            sql.SQL("{col} = excluded.{col}").format(col=sql.Identifier(name))
            for name in updatable
        ),
    )
