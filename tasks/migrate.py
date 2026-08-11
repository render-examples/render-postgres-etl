"""Idempotent DDL, run at the top of every `run_sync`.

There is no separate migration service to deploy and no ordering to get wrong:
the sync creates what it needs, and creating it again is a no-op.
"""

from __future__ import annotations

import logging

from psycopg import sql

from connectors.base import SOURCE_UPDATED_AT, Connector, staging_table, validate
from db import identifiers, log_event, transaction

# Bookkeeping tables. Shared by every connector, so this is plain SQL rather than
# anything generated. `cursor` is an unreserved keyword in Postgres and legal as a
# column name; every reference to it elsewhere goes through sql.Identifier anyway.
_STATE_DDL = """
create table if not exists sync_state (
    connector  text        not null,
    stream     text        not null,
    watermark  timestamptz not null,
    updated_at timestamptz not null default now(),
    primary key (connector, stream)
);

create table if not exists sync_run (
    run_id       text        primary key,
    connector    text        not null,
    stream       text        not null,
    kind         text        not null default 'sync',
    window_start timestamptz not null,
    window_end   timestamptz not null,
    status       text        not null default 'running',
    rows_loaded  bigint,
    created_at   timestamptz not null default now(),
    updated_at   timestamptz not null default now()
);

create table if not exists sync_slice (
    run_id        text        not null references sync_run (run_id) on delete cascade,
    slice_index   int         not null,
    window_start  timestamptz not null,
    window_end    timestamptz not null,
    cursor        text,
    pages_fetched int         not null default 0,
    rows_staged   bigint      not null default 0,
    attempts      int         not null default 0,
    status        text        not null default 'pending',
    updated_at    timestamptz not null default now(),
    primary key (run_id, slice_index)
);

create table if not exists sync_lease (
    connector  text        not null,
    stream     text        not null,
    run_id     text        not null references sync_run (run_id) on delete cascade,
    expires_at timestamptz not null,
    updated_at timestamptz not null default now(),
    primary key (connector, stream)
);

create table if not exists sync_table_owner (
    table_name text primary key,
    connector  text not null,
    stream     text not null
);

create index if not exists sync_run_stream_idx on sync_run (connector, stream, window_end desc);
"""


def _column_definition(column, connector: Connector) -> sql.Composed:
    not_null = column.name in connector.primary_key or column.name == SOURCE_UPDATED_AT
    return sql.SQL("{name} {type}{nullability}").format(
        name=sql.Identifier(column.name),
        type=sql.SQL(column.type),
        nullability=sql.SQL(" not null" if not_null else ""),
    )


def target_ddl(connector: Connector) -> sql.Composed:
    """`create table if not exists` for the target, from the connector's columns.

    Declared, never inferred from an API response. An explicit target table is
    what makes `normalize` a real contract instead of a guess.
    """
    return sql.SQL(
        "create table if not exists {table} ({columns}, primary key ({pk}))"
    ).format(
        table=sql.Identifier(connector.target_table),
        columns=sql.SQL(", ").join(
            _column_definition(column, connector) for column in connector.columns
        ),
        pk=identifiers(connector.primary_key),
    )


def staging_ddl(connector: Connector) -> sql.Composed:
    """`create table if not exists` for staging: the target's shape plus `run_id`.

    Keyed by `(run_id, primary key)` so concurrent slices of the same run never
    collide on each other's rows, and so a retried page can upsert over the copy
    it staged before it failed.
    """
    return sql.SQL(
        "create table if not exists {table} (run_id text not null, {columns}, primary key (run_id, {pk}))"
    ).format(
        table=sql.Identifier(staging_table(connector)),
        columns=sql.SQL(", ").join(
            _column_definition(column, connector) for column in connector.columns
        ),
        pk=identifiers(connector.primary_key),
    )


def target_index_ddl(connector: Connector) -> sql.Composed:
    return sql.SQL("create index if not exists {name} on {table} ({column})").format(
        name=sql.Identifier(f"{connector.target_table}_{SOURCE_UPDATED_AT}_idx"),
        table=sql.Identifier(connector.target_table),
        column=sql.Identifier(SOURCE_UPDATED_AT),
    )


def _add_missing_columns(cur, table: str, connector: Connector) -> None:
    """Apply additive connector schema changes without inferring any types."""
    for column in connector.columns:
        cur.execute(
            sql.SQL(
                "alter table {table} add column if not exists {name} {type}"
            ).format(
                table=sql.Identifier(table),
                name=sql.Identifier(column.name),
                type=sql.SQL(column.type),
            )
        )


def _primary_key_columns(cur, table: str) -> tuple[str, ...]:
    cur.execute(
        """
        select array_agg(attribute.attname order by key.ordinality) as columns
          from pg_index idx
          join lateral unnest(idx.indkey)
               with ordinality as key(attnum, ordinality) on true
          join pg_attribute attribute
            on attribute.attrelid = idx.indrelid
           and attribute.attnum = key.attnum
         where idx.indrelid = %s::regclass
           and idx.indisprimary
        """,
        (table,),
    )
    row = cur.fetchone()
    return tuple(row["columns"] or ())


def _validate_table(cur, table: str, connector: Connector, *, staging: bool) -> None:
    """Fail with a connector-level error instead of a later insert failure."""
    for column in connector.columns:
        cur.execute("select to_regtype(%s)::oid as oid", (column.type,))
        expected_oid = cur.fetchone()["oid"]
        if expected_oid is None:
            raise ValueError(
                f"connector {connector.name!r} declares unknown Postgres type {column.type!r}"
            )

        cur.execute(
            """
            select atttypid as oid, attnotnull as not_null
              from pg_attribute
             where attrelid = %s::regclass
               and attname = %s
               and attnum > 0
               and not attisdropped
            """,
            (table, column.name),
        )
        actual = cur.fetchone()
        if actual is None or actual["oid"] != expected_oid:
            raise RuntimeError(
                f"{table}.{column.name} does not match connector {connector.name!r} type {column.type!r}"
            )

        requires_not_null = (
            column.name in connector.primary_key or column.name == SOURCE_UPDATED_AT
        )
        if requires_not_null and not actual["not_null"]:
            cur.execute(
                sql.SQL(
                    "select count(*) as count from {table} where {column} is null"
                ).format(
                    table=sql.Identifier(table),
                    column=sql.Identifier(column.name),
                )
            )
            null_count = cur.fetchone()["count"]
            if null_count:
                raise RuntimeError(
                    f"cannot make {table}.{column.name} not null: {null_count} existing rows are null"
                )
            cur.execute(
                sql.SQL(
                    "alter table {table} alter column {column} set not null"
                ).format(
                    table=sql.Identifier(table),
                    column=sql.Identifier(column.name),
                )
            )

    expected_pk = (
        ("run_id", *connector.primary_key) if staging else connector.primary_key
    )
    actual_pk = _primary_key_columns(cur, table)
    if actual_pk != expected_pk:
        raise RuntimeError(
            f"{table} primary key is {actual_pk}, expected {expected_pk} for connector {connector.name!r}"
        )


def _claim_target_table(cur, connector: Connector) -> None:
    """Prevent two connectors from silently sharing one physical target."""
    cur.execute(
        """
        insert into sync_table_owner (table_name, connector, stream)
        values (%s, %s, %s)
        on conflict (table_name) do nothing
        """,
        (connector.target_table, connector.name, connector.stream),
    )
    cur.execute(
        "select connector, stream from sync_table_owner where table_name = %s",
        (connector.target_table,),
    )
    owner = cur.fetchone()
    if (owner["connector"], owner["stream"]) != (connector.name, connector.stream):
        raise RuntimeError(
            f"target table {connector.target_table!r} is already owned by "
            f"{owner['connector']!r}/{owner['stream']!r}; connector "
            f"{connector.name!r}/{connector.stream!r} must use a different table"
        )


def migrate(connector: Connector) -> dict:
    validate(connector)

    with transaction() as cur:
        cur.execute(_STATE_DDL)
        # Upgrade databases created by an earlier template revision.
        cur.execute(
            "alter table sync_run add column if not exists kind text not null default 'sync'"
        )
        _claim_target_table(cur, connector)
        cur.execute(target_ddl(connector))
        cur.execute(staging_ddl(connector))
        _add_missing_columns(cur, connector.target_table, connector)
        _add_missing_columns(cur, staging_table(connector), connector)
        _validate_table(cur, connector.target_table, connector, staging=False)
        _validate_table(cur, staging_table(connector), connector, staging=True)
        cur.execute(target_index_ddl(connector))

    log_event(
        logging.INFO,
        "migrated",
        connector=connector.name,
        target_table=connector.target_table,
        staging_table=staging_table(connector),
    )
    return {
        "connector": connector.name,
        "target_table": connector.target_table,
        "staging_table": staging_table(connector),
    }
