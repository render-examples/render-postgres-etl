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

create index if not exists sync_run_stream_idx on sync_run (connector, stream, window_end desc);
"""


def target_ddl(connector: Connector) -> sql.Composed:
    """`create table if not exists` for the target, from the connector's columns.

    Declared, never inferred from an API response. An explicit target table is
    what makes `normalize` a real contract instead of a guess.
    """
    return sql.SQL("create table if not exists {table} ({columns}, primary key ({pk}))").format(
        table=sql.Identifier(connector.target_table),
        columns=sql.SQL(", ").join(
            sql.SQL("{name} {type}").format(name=sql.Identifier(column.name), type=sql.SQL(column.type))
            for column in connector.columns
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
            sql.SQL("{name} {type}").format(name=sql.Identifier(column.name), type=sql.SQL(column.type))
            for column in connector.columns
        ),
        pk=identifiers(connector.primary_key),
    )


def target_index_ddl(connector: Connector) -> sql.Composed:
    return sql.SQL("create index if not exists {name} on {table} ({column})").format(
        name=sql.Identifier(f"{connector.target_table}_{SOURCE_UPDATED_AT}_idx"),
        table=sql.Identifier(connector.target_table),
        column=sql.Identifier(SOURCE_UPDATED_AT),
    )


def migrate(connector: Connector) -> dict:
    validate(connector)

    with transaction() as cur:
        cur.execute(_STATE_DDL)
        cur.execute(target_ddl(connector))
        cur.execute(staging_ddl(connector))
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
