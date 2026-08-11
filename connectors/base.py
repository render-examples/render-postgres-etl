"""The connector seam: the only place a new data source has to touch.

A connector describes *where* records come from and *what shape* they land in.
It knows nothing about checkpointing, staging, upserts, or Render Workflows —
those are the same for every source, and live in `tasks/`.

To add a source, add one file next to this one implementing `Connector`, then
set `SYNC_CONNECTOR` to its module name.
"""

from __future__ import annotations

import importlib
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol, runtime_checkable

from config import sync_config

# The column every target table must carry: the source's change-ordering field,
# normalized to a timestamptz. The upsert guard in tasks/load.py compares it to
# decide whether an incoming row is newer than the one already stored, so a
# connector that cannot supply a monotonic value for it cannot be synced safely.
SOURCE_UPDATED_AT = "source_updated_at"

# Column types go into DDL as literal SQL (there is no placeholder for a type),
# so they are matched against this instead of being interpolated blindly.
_TYPE_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9 _()\[\],]*$")


@dataclass(frozen=True)
class Column:
    """One column of the target (and staging) table.

    `type` is emitted verbatim into `create table`. Targets are declared, never
    inferred from an API response — see the non-goals in the README.
    """

    name: str
    type: str

    def __post_init__(self) -> None:
        if not _TYPE_PATTERN.match(self.type):
            raise ValueError(
                f"unsupported column type for {self.name!r}: {self.type!r}"
            )


@dataclass(frozen=True)
class Window:
    """One slice of `[since, until)`, and the unit of parallelism.

    Windows are independent, so each one gets its own `fetch_slice` task run.
    `attempt` is which try this is (1 on the first run, 2 after a retry); real
    connectors ignore it, and `fake` uses it to inject a one-shot failure.
    """

    index: int
    start: datetime
    end: datetime
    attempt: int = 1


@dataclass(frozen=True)
class Page:
    """One page of raw records, plus how to ask for the next one.

    `next_cursor` is opaque to everything except the connector that produced it.
    It is what gets checkpointed, so it must be enough on its own to resume.

    If two records have the same primary key and `source_updated_at`, their order
    must be newest-first across the paginated stream. Staging intentionally keeps
    the first row for a timestamp tie. This gives second-resolution APIs such as
    Stripe a deterministic replay rule without pretending their timestamps form
    a strict total order.
    """

    rows: list[dict]
    next_cursor: str | None
    has_more: bool


@runtime_checkable
class Connector(Protocol):
    name: str
    stream: str
    target_table: str
    primary_key: tuple[str, ...]
    columns: tuple[Column, ...]

    def plan_windows(self, since: datetime, until: datetime) -> list[Window]: ...

    def fetch_page(self, window: Window, cursor: str | None) -> Page: ...

    def normalize(self, record: dict) -> dict: ...


def staging_table(connector: Connector) -> str:
    # Include the connector name so two sources exposing the same stream cannot
    # accidentally share an incompatible staging schema.
    return f"stg_{connector.name}_{connector.stream}"


def column_names(connector: Connector) -> tuple[str, ...]:
    return tuple(column.name for column in connector.columns)


def validate(connector: Connector) -> None:
    """Fail fast on a connector that cannot be loaded or upserted correctly.

    Called by the migration at the top of every run, so a malformed connector
    surfaces as an immediate, readable error instead of a confusing SQL error
    several tasks later.
    """
    names = column_names(connector)
    identifiers = {
        "connector name": connector.name,
        "stream": connector.stream,
        "target table": connector.target_table,
        "staging table": staging_table(connector),
        **{f"column {name!r}": name for name in names},
    }
    for label, identifier in identifiers.items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
            raise ValueError(
                f"connector {connector.name!r} has an invalid {label}: {identifier!r}"
            )
        if len(identifier.encode()) > 63:
            raise ValueError(
                f"connector {connector.name!r} {label} exceeds Postgres's 63-byte identifier limit"
            )

    if len(set(names)) != len(names):
        raise ValueError(
            f"connector {connector.name!r} declares duplicate columns: {names}"
        )
    if SOURCE_UPDATED_AT not in names:
        raise ValueError(
            f"connector {connector.name!r} must declare a {SOURCE_UPDATED_AT!r} column; "
            "it is what makes the upsert safe to replay"
        )
    if not connector.primary_key:
        raise ValueError(f"connector {connector.name!r} must declare a primary_key")
    missing = [key for key in connector.primary_key if key not in names]
    if missing:
        raise ValueError(
            f"connector {connector.name!r} primary_key references unknown columns: {missing}"
        )
    if SOURCE_UPDATED_AT in connector.primary_key:
        raise ValueError(
            f"connector {connector.name!r} cannot use {SOURCE_UPDATED_AT!r} in its primary_key: "
            "an updated record would insert a second row instead of replacing the first"
        )


def even_windows(since: datetime, until: datetime, count: int) -> list[Window]:
    """Split `[since, until)` into `count` contiguous, equal windows.

    The default `plan_windows` for any source with a filterable change-ordering
    field. Returns `[]` when there is nothing to cover, which `run_sync` treats
    as an empty (but still successful) run.
    """
    if until <= since:
        return []

    count = max(1, count)
    span = (until - since) / count
    windows = []
    for index in range(count):
        start = since + span * index
        end = until if index == count - 1 else since + span * (index + 1)
        if start >= end:
            continue
        windows.append(Window(index=index, start=start, end=end))
    return windows


def page_size() -> int:
    return sync_config().page_size


def load_connector(name: str | None = None) -> Connector:
    """Import the configured connector module and return its `CONNECTOR`.

    Adding a source therefore requires touching exactly one new file: there is
    no registry here to also remember to update.
    """
    name = name or os.getenv("SYNC_CONNECTOR", "fake")
    if not re.fullmatch(r"[a-z0-9_]+", name):
        raise ValueError(f"invalid connector name: {name!r}")

    try:
        module = importlib.import_module(f"connectors.{name}")
    except ModuleNotFoundError as exc:
        # Only translate a missing connector module. A connector's own missing
        # dependency is a setup error and must retain its original traceback.
        if exc.name == f"connectors.{name}":
            raise ValueError(
                f"unknown connector {name!r}: no connectors/{name}.py"
            ) from exc
        raise

    connector = getattr(module, "CONNECTOR", None)
    if connector is None:
        raise ValueError(f"connectors/{name}.py must define a module-level CONNECTOR")
    return connector


def to_utc(value: datetime) -> datetime:
    """Normalize to an aware UTC datetime.

    Every timestamp crossing the connector seam is compared against a
    `timestamptz` read back from Postgres, so a naive datetime here would raise
    at comparison time rather than being silently treated as UTC.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def parse_iso(value: str) -> datetime:
    return to_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def relative_or_iso(value: str, *, now: datetime) -> datetime:
    """Parse either an absolute ISO 8601 timestamp or a relative age like `7d`.

    Relative forms exist so `SYNC_INITIAL_WATERMARK` can stay meaningful across
    redeploys instead of pinning a cold start to one fixed instant.
    """
    value = value.strip()
    match = re.fullmatch(r"(\d+)([smhd])", value)
    if match:
        amount = int(match.group(1))
        unit = match.group(2)
        delta = {
            "s": timedelta(seconds=amount),
            "m": timedelta(minutes=amount),
            "h": timedelta(hours=amount),
            "d": timedelta(days=amount),
        }[unit]
        return to_utc(now) - delta
    return parse_iso(value)
