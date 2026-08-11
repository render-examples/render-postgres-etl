"""Stripe charges, synced from `/v1/events` rather than `/v1/charges`.

That choice is the lesson, so it is worth stating plainly:

Stripe's object list endpoints only filter on `created`. A sync built on
`GET /v1/charges?created[gte]=…` looks correct and quietly misses every *update* —
refunds, disputes, status transitions, captures — because the charge changes but
its `created` never does. You end up with a table that is complete in row count
and wrong in almost every column that matters.

`GET /v1/events` is the only Stripe surface with a monotonic change-ordering
field (`event.created`). It supports the `created[gte]` / `created[lt]` window
filtering that `plan_windows` needs. Charge events carry the full Charge in
`data.object`; dispute events carry a Dispute, so this connector retrieves their
related Charge before normalization.

Its one real limitation: Stripe retains events for 30 days. An initial backfill
older than that has to page `/v1/charges` by `created`, which is what
`fetch_backfill_page` below is for — see the `backfill` task in main.py.

Contrast with Shopify, whose object endpoints *do* expose a change-ordering field
(`updated_at_min`). There, `plan_windows` and `fetch_page` collapse to paging the
object endpoint directly and no events detour is needed. Two sources with
different shapes, one unchanged pipeline.
"""

from __future__ import annotations

import atexit
import os
from datetime import UTC, datetime, timedelta

import httpx

from connectors.base import (
    Column,
    Connector,
    Page,
    Window,
    even_windows,
    page_size,
    to_utc,
)

DEFAULT_API_BASE = "https://api.stripe.com/v1"

# Every event type that mutates a charge. `charge.succeeded` alone would reproduce
# exactly the bug this connector exists to avoid.
DEFAULT_EVENT_TYPES = (
    "charge.succeeded",
    "charge.failed",
    "charge.pending",
    "charge.updated",
    "charge.captured",
    "charge.expired",
    "charge.refunded",
    "charge.dispute.created",
    "charge.dispute.updated",
    "charge.dispute.closed",
)


def api_key() -> str:
    key = os.getenv("STRIPE_API_KEY")
    if not key:
        raise RuntimeError("STRIPE_API_KEY is not set (a test-mode key is enough)")
    return key


def event_types() -> tuple[str, ...]:
    raw = os.getenv("STRIPE_EVENT_TYPES")
    if not raw:
        return DEFAULT_EVENT_TYPES
    configured = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not configured:
        raise ValueError("STRIPE_EVENT_TYPES must contain at least one event type")
    return configured


def event_retention_days() -> int:
    raw = os.getenv("STRIPE_EVENT_RETENTION_DAYS", "30")
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"STRIPE_EVENT_RETENTION_DAYS must be an integer, got {raw!r}"
        ) from exc
    if value < 1:
        raise ValueError(f"STRIPE_EVENT_RETENTION_DAYS must be at least 1, got {value}")
    return value


def request_timeout_seconds() -> float:
    raw = os.getenv("STRIPE_REQUEST_TIMEOUT_SECONDS", "30")
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(
            f"STRIPE_REQUEST_TIMEOUT_SECONDS must be numeric, got {raw!r}"
        ) from exc
    if value <= 0:
        raise ValueError(
            f"STRIPE_REQUEST_TIMEOUT_SECONDS must be positive, got {value}"
        )
    return value


def expandable_id(value) -> str | None:
    """Normalize Stripe's `string | expanded object | null` fields."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("id"), str):
        return value["id"]
    raise ValueError(f"unexpected Stripe expandable value: {value!r}")


class StripeConnector:
    name = "stripe"
    stream = "charges"
    target_table = "charges"
    primary_key = ("id",)
    columns = (
        Column("id", "text"),
        Column("amount", "bigint"),
        Column("amount_refunded", "bigint"),
        Column("currency", "text"),
        Column("status", "text"),
        Column("captured", "boolean"),
        Column("disputed", "boolean"),
        Column("customer_id", "text"),
        Column("created_at", "timestamptz"),
        Column("source_updated_at", "timestamptz"),
    )

    def __init__(self, client: httpx.Client | None = None):
        self._client = client
        self._owns_client = client is None
        if self._owns_client:
            atexit.register(self.close)

    def close(self) -> None:
        if self._client is not None and self._owns_client:
            self._client.close()
            self._client = None

    def _http(self) -> httpx.Client:
        if self._client is None:
            self._client = httpx.Client(
                base_url=os.getenv("STRIPE_API_BASE", DEFAULT_API_BASE),
                auth=(api_key(), ""),
                timeout=request_timeout_seconds(),
            )
        return self._client

    def _get(self, path: str, params: list[tuple[str, str]]) -> dict:
        response = self._http().get(path, params=params)
        # Raising on 429/5xx hands control to Render's retry engine. The page
        # checkpoint means that retry resumes instead of restarting the window.
        response.raise_for_status()
        return response.json()

    def plan_windows(self, since: datetime, until: datetime) -> list[Window]:
        from config import sync_config

        since = to_utc(since)
        until = to_utc(until)
        earliest = until - timedelta(days=event_retention_days())
        if since < earliest:
            raise ValueError(
                f"Stripe only exposes {event_retention_days()} days of events, but this "
                f"window starts at {since.isoformat()}. Run the backfill task first, then "
                "set SYNC_INITIAL_WATERMARK inside the retained event window."
            )
        return even_windows(since, until, sync_config().slice_count)

    def fetch_page(self, window: Window, cursor: str | None) -> Page:
        """One page of events inside this slice's window.

        `created[gte]`/`created[lt]` scope the page to the window; `starting_after`
        is the cursor. Stripe's cursor is the id of the last event on the previous
        page, which is exactly what gets checkpointed.
        """
        params: list[tuple[str, str]] = [
            ("limit", str(min(page_size(), 100))),
            ("created[gte]", str(int(to_utc(window.start).timestamp()))),
            ("created[lt]", str(int(to_utc(window.end).timestamp()))),
        ]
        params.extend(("types[]", event_type) for event_type in event_types())
        if cursor:
            params.append(("starting_after", cursor))

        payload = self._get("/events", params)
        events = [
            self._hydrate_charge_event(event) for event in payload.get("data", [])
        ]
        has_more = bool(payload.get("has_more")) and bool(events)

        return Page(
            rows=events,
            next_cursor=events[-1]["id"] if events and has_more else None,
            has_more=has_more,
        )

    def _hydrate_charge_event(self, event: dict) -> dict:
        """Normalize every configured event to a full Charge snapshot.

        Stripe's event-type reference defines `charge.dispute.*` data.object as
        a Dispute, not a Charge. A dispute only carries a charge reference, so
        those rare events require one extra retrieval before the common
        normalizer can safely run.
        """
        data = event.get("data") or {}
        resource = data.get("object") or {}
        object_type = resource.get("object")
        if object_type == "charge":
            return event
        if object_type == "dispute":
            charge = resource.get("charge")
            if isinstance(charge, dict):
                charge_object = charge
            elif isinstance(charge, str) and charge.startswith("ch_"):
                charge_object = self._get(f"/charges/{charge}", [])
            else:
                raise ValueError(
                    f"Stripe dispute event {event.get('id')!r} has no usable charge reference"
                )
            return {
                **event,
                "data": {
                    **data,
                    "object": charge_object,
                },
            }
        raise ValueError(
            f"Stripe event {event.get('id')!r} ({event.get('type')!r}) contains "
            f"data.object={object_type!r}, not a charge or dispute"
        )

    def fetch_backfill_page(self, window: Window, cursor: str | None) -> Page:
        """History older than the 30-day event retention window, by `created`.

        The list endpoint returns each charge's current snapshot, but it exposes
        no update timestamp; `source_updated_at` is therefore conservatively set
        to the charge's creation time. A later event always outranks that
        snapshot, while an equal-timestamp repeated backfill refreshes it from
        Stripe's current object.
        """
        params: list[tuple[str, str]] = [
            ("limit", str(min(page_size(), 100))),
            ("created[gte]", str(int(to_utc(window.start).timestamp()))),
            ("created[lt]", str(int(to_utc(window.end).timestamp()))),
        ]
        if cursor:
            params.append(("starting_after", cursor))

        payload = self._get("/charges", params)
        charges = payload.get("data", [])
        has_more = bool(payload.get("has_more")) and bool(charges)

        return Page(
            rows=[
                {
                    "type": "backfill",
                    "created": charge["created"],
                    "data": {"object": charge},
                }
                for charge in charges
            ],
            next_cursor=charges[-1]["id"] if charges and has_more else None,
            has_more=has_more,
        )

    def normalize(self, record: dict) -> dict:
        """Event → one target row.

        `source_updated_at` comes from `event.created`, not from the charge's own
        `created`. That substitution is the entire reason this connector reads
        events: the event timestamp is the moment the object changed, and it is
        what the upsert guard compares to decide which version wins.
        """
        charge = record["data"]["object"]
        if charge.get("object") != "charge":
            raise ValueError(
                f"cannot normalize Stripe {charge.get('object')!r} object as a charge"
            )
        return {
            "id": charge["id"],
            "amount": int(charge.get("amount") or 0),
            "amount_refunded": int(charge.get("amount_refunded") or 0),
            "currency": charge.get("currency"),
            "status": charge.get("status"),
            "captured": bool(charge.get("captured")),
            "disputed": bool(charge.get("disputed")),
            "customer_id": expandable_id(charge.get("customer")),
            "created_at": datetime.fromtimestamp(int(charge["created"]), tz=UTC),
            "source_updated_at": datetime.fromtimestamp(int(record["created"]), tz=UTC),
        }


CONNECTOR: Connector = StripeConnector()
