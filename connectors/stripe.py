"""Stripe charges, synced from `/v1/events` rather than `/v1/charges`.

That choice is the lesson, so it is worth stating plainly:

Stripe's object list endpoints only filter on `created`. A sync built on
`GET /v1/charges?created[gte]=…` looks correct and quietly misses every *update* —
refunds, disputes, status transitions, captures — because the charge changes but
its `created` never does. You end up with a table that is complete in row count
and wrong in almost every column that matters.

`GET /v1/events` is the only Stripe surface with a monotonic change-ordering
field (`event.created`). It supports the `created[gte]` / `created[lt]` window
filtering that `plan_windows` needs, and it carries the full object in
`data.object`, so `normalize` has everything it needs without a second request
per record.

Its one real limitation: Stripe retains events for 30 days. An initial backfill
older than that has to page `/v1/charges` by `created`, which is what
`fetch_backfill_page` below is for — see the `backfill` task in main.py.

Contrast with Shopify, whose object endpoints *do* expose a change-ordering field
(`updated_at_min`). There, `plan_windows` and `fetch_page` collapse to paging the
object endpoint directly and no events detour is needed. Two sources with
different shapes, one unchanged pipeline.
"""
from __future__ import annotations

import os
from datetime import UTC, datetime

import httpx

from connectors.base import Column, Connector, Page, Window, even_windows, page_size, to_utc

API_BASE = os.getenv("STRIPE_API_BASE", "https://api.stripe.com/v1")
REQUEST_TIMEOUT_SECONDS = float(os.getenv("STRIPE_REQUEST_TIMEOUT_SECONDS", "30"))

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
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _get(path: str, params: list[tuple[str, str]]) -> dict:
    response = httpx.get(
        f"{API_BASE}{path}",
        params=params,
        auth=(api_key(), ""),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    # Raising on 429/5xx is what hands control back to Render's retry engine, and
    # the checkpoint means that retry resumes rather than restarts.
    response.raise_for_status()
    return response.json()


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

    def plan_windows(self, since: datetime, until: datetime) -> list[Window]:
        from tasks.state import slice_count

        return even_windows(since, until, slice_count())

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

        payload = _get("/events", params)
        events = payload.get("data", [])
        has_more = bool(payload.get("has_more")) and bool(events)

        return Page(
            rows=events,
            next_cursor=events[-1]["id"] if events and has_more else None,
            has_more=has_more,
        )

    def fetch_backfill_page(self, window: Window, cursor: str | None) -> Page:
        """History older than the 30-day event retention window, by `created`.

        Only correct for records that have not changed since they were created,
        which is the accepted tradeoff for old history. Anything still actively
        changing is inside the events window and will be corrected by `run_sync`.
        """
        params: list[tuple[str, str]] = [
            ("limit", str(min(page_size(), 100))),
            ("created[gte]", str(int(to_utc(window.start).timestamp()))),
            ("created[lt]", str(int(to_utc(window.end).timestamp()))),
        ]
        if cursor:
            params.append(("starting_after", cursor))

        payload = _get("/charges", params)
        charges = payload.get("data", [])
        has_more = bool(payload.get("has_more")) and bool(charges)

        return Page(
            rows=[{"type": "backfill", "created": charge["created"], "data": {"object": charge}} for charge in charges],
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
        return {
            "id": charge["id"],
            "amount": int(charge.get("amount") or 0),
            "amount_refunded": int(charge.get("amount_refunded") or 0),
            "currency": charge.get("currency"),
            "status": charge.get("status"),
            "captured": bool(charge.get("captured")),
            "disputed": bool(charge.get("disputed")),
            "customer_id": charge.get("customer"),
            "created_at": datetime.fromtimestamp(int(charge["created"]), tz=UTC),
            "source_updated_at": datetime.fromtimestamp(int(record["created"]), tz=UTC),
        }


CONNECTOR: Connector = StripeConnector()
