"""The connector seam, and the Stripe connector's central choice.

The Stripe tests pin the thing this template is trying to teach: that
`source_updated_at` comes from `event.created` and not from the object's own
`created`. If that ever silently regresses, the sync keeps working and starts
missing every update, which is exactly the failure mode the connector exists to
avoid — so it gets an assertion rather than only a paragraph in the README.

No network: `httpx.get` is replaced with a mock transport.
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

import connectors.stripe as stripe_connector
from connectors.base import Column, Page, Window, load_connector, validate

EVENT_CREATED = 1_767_225_600  # 2026-01-01T00:00:00Z — when the charge *changed*
CHARGE_CREATED = 1_767_200_000  # earlier — when the charge was first created

WINDOW = Window(
    index=0,
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
)


def _event(event_id: str = "evt_1") -> dict:
    return {
        "id": event_id,
        "type": "charge.refunded",
        "created": EVENT_CREATED,
        "data": {
            "object": {
                "id": "ch_1",
                "object": "charge",
                "amount": 2000,
                "amount_refunded": 2000,
                "currency": "usd",
                "status": "succeeded",
                "captured": True,
                "disputed": False,
                "customer": "cus_1",
                "created": CHARGE_CREATED,
            }
        },
    }


@pytest.fixture
def stripe_api(monkeypatch):
    """Serve a canned Stripe response and record the request that asked for it."""
    monkeypatch.setenv("STRIPE_API_KEY", "sk_test_x")
    monkeypatch.setenv("SYNC_PAGE_SIZE", "100")
    requests: list[httpx.Request] = []
    body: dict = {"object": "list", "has_more": True, "data": [_event()]}

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/charges/ch_1"):
            return httpx.Response(200, json=_event()["data"]["object"])
        return httpx.Response(200, json=body)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(
        base_url="https://api.stripe.com/v1",
        transport=transport,
        auth=("sk_test_x", ""),
    )
    connector = stripe_connector.StripeConnector(client=client)
    yield connector, requests, body
    client.close()


def test_source_updated_at_is_the_event_time_not_the_object_created_time():
    """The whole reason this connector reads /v1/events.

    A charge's `created` never changes when the charge does, so using it would
    make every refund, dispute, and status transition invisible to the sync.
    """
    row = stripe_connector.CONNECTOR.normalize(_event())

    assert row["source_updated_at"] == datetime.fromtimestamp(EVENT_CREATED, tz=UTC)
    assert row["created_at"] == datetime.fromtimestamp(CHARGE_CREATED, tz=UTC)
    assert row["source_updated_at"] != row["created_at"]


def test_normalize_fills_every_declared_column():
    """A missing key would fail much later, as a confusing staging insert error."""
    row = stripe_connector.CONNECTOR.normalize(_event())

    assert set(row) == {column.name for column in stripe_connector.CONNECTOR.columns}


def test_fetch_page_filters_to_the_window(stripe_api):
    connector, requests, _ = stripe_api

    connector.fetch_page(WINDOW, None)

    params = requests[-1].url.params
    assert params["created[gte]"] == str(int(WINDOW.start.timestamp()))
    assert params["created[lt]"] == str(int(WINDOW.end.timestamp()))
    assert params["limit"] == "100"
    assert "charge.refunded" in requests[-1].url.query.decode()
    assert requests[-1].headers.get("authorization") is not None


def test_fetch_page_returns_the_last_event_id_as_the_cursor(stripe_api):
    connector, _, _ = stripe_api
    page = connector.fetch_page(WINDOW, None)

    assert page.has_more is True
    assert page.next_cursor == "evt_1"


def test_cursor_is_sent_as_starting_after(stripe_api):
    connector, requests, _ = stripe_api

    connector.fetch_page(WINDOW, "evt_1")

    assert requests[-1].url.params["starting_after"] == "evt_1"


def test_last_page_has_no_cursor(stripe_api):
    connector, _, body = stripe_api
    body["has_more"] = False

    page = connector.fetch_page(WINDOW, None)

    assert page.has_more is False
    assert page.next_cursor is None


def test_an_empty_page_terminates(stripe_api):
    """has_more with no rows must not leave the fetch loop asking forever."""
    connector, _, body = stripe_api
    body["data"] = []

    page = connector.fetch_page(WINDOW, None)

    assert page.has_more is False
    assert page.next_cursor is None


def test_api_errors_propagate():
    """A 429 or 5xx has to raise, so Render retries and the checkpoint resumes."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"error": {"message": "rate limited"}})

    transport = httpx.MockTransport(handler)
    with httpx.Client(
        base_url="https://api.stripe.com/v1",
        transport=transport,
        auth=("sk_test_x", ""),
    ) as client:
        connector = stripe_connector.StripeConnector(client=client)
        with pytest.raises(httpx.HTTPStatusError):
            connector.fetch_page(WINDOW, None)


def test_missing_api_key_is_a_clear_error(monkeypatch):
    monkeypatch.delenv("STRIPE_API_KEY", raising=False)
    connector = stripe_connector.StripeConnector()

    with pytest.raises(RuntimeError, match="STRIPE_API_KEY"):
        connector.fetch_page(WINDOW, None)


def test_backfill_pages_the_object_endpoint(stripe_api):
    """Older than the 30-day event retention: page /v1/charges by `created`."""
    connector, requests, body = stripe_api
    body["data"] = [_event()["data"]["object"]]

    page = connector.fetch_backfill_page(WINDOW, None)

    assert requests[-1].url.path.endswith("/charges")
    # Wrapped into the event shape so `normalize` works unchanged for both paths.
    row = connector.normalize(page.rows[0])
    assert row["id"] == "ch_1"


def test_dispute_event_retrieves_and_normalizes_the_related_charge(stripe_api):
    connector, requests, body = stripe_api
    body["data"] = [
        {
            "id": "evt_dispute",
            "type": "charge.dispute.created",
            "created": EVENT_CREATED,
            "data": {
                "object": {
                    "id": "du_1",
                    "object": "dispute",
                    "amount": 2000,
                    "currency": "usd",
                    "status": "needs_response",
                    "created": EVENT_CREATED,
                    "charge": "ch_1",
                }
            },
        }
    ]

    page = connector.fetch_page(WINDOW, None)
    row = connector.normalize(page.rows[0])

    assert row["id"] == "ch_1"
    assert row["status"] == "succeeded"
    assert any(request.url.path.endswith("/charges/ch_1") for request in requests)


def test_unexpected_event_object_fails_instead_of_creating_a_bogus_charge(stripe_api):
    connector, _, body = stripe_api
    body["data"] = [
        {
            "id": "evt_customer",
            "type": "customer.updated",
            "created": EVENT_CREATED,
            "data": {"object": {"id": "cus_1", "object": "customer"}},
        }
    ]

    with pytest.raises(ValueError, match="not a charge or dispute"):
        connector.fetch_page(WINDOW, None)


def test_event_window_outside_stripe_retention_fails_fast(monkeypatch):
    monkeypatch.setenv("STRIPE_EVENT_RETENTION_DAYS", "30")
    connector = stripe_connector.StripeConnector(
        client=httpx.Client(base_url="https://api.stripe.com/v1")
    )
    until = datetime(2026, 2, 1, tzinfo=UTC)
    try:
        with pytest.raises(ValueError, match="backfill"):
            connector.plan_windows(until.replace(year=2025), until)
    finally:
        connector._client.close()


# --- The seam itself ------------------------------------------------------


def test_shipped_connectors_are_valid():
    for name in ("fake", "stripe"):
        validate(load_connector(name))


def test_load_connector_reads_the_env(monkeypatch):
    monkeypatch.setenv("SYNC_CONNECTOR", "stripe")
    assert load_connector().name == "stripe"


def test_load_connector_defaults_to_the_credential_free_source():
    assert load_connector().name == "fake"


def test_unknown_connector_is_a_clear_error():
    with pytest.raises(ValueError, match="unknown connector"):
        load_connector("nope")


def test_nested_connector_import_error_keeps_the_real_dependency_name(monkeypatch):
    import connectors.base as base

    error = ModuleNotFoundError("No module named 'vendor_sdk'")
    error.name = "vendor_sdk"
    monkeypatch.setattr(
        base.importlib, "import_module", lambda _: (_ for _ in ()).throw(error)
    )

    with pytest.raises(ModuleNotFoundError) as raised:
        load_connector("custom")

    assert raised.value.name == "vendor_sdk"


def test_connector_names_are_not_arbitrary_import_paths():
    """`SYNC_CONNECTOR` reaches importlib, so it is constrained."""
    with pytest.raises(ValueError, match="invalid connector name"):
        load_connector("../../etc/passwd")


class _Bad:
    name = "bad"
    stream = "things"
    target_table = "things"
    primary_key = ("id",)
    columns = (Column("id", "text"), Column("source_updated_at", "timestamptz"))

    def plan_windows(self, since, until):
        return []

    def fetch_page(self, window, cursor):
        return Page([], None, False)

    def normalize(self, record):
        return record


def test_validate_requires_a_change_ordering_column():
    bad = _Bad()
    bad.columns = (Column("id", "text"),)

    with pytest.raises(ValueError, match="source_updated_at"):
        validate(bad)


def test_validate_rejects_source_updated_at_in_the_primary_key():
    """It would make each update a new row instead of replacing the old one."""
    bad = _Bad()
    bad.primary_key = ("id", "source_updated_at")

    with pytest.raises(ValueError, match="cannot use"):
        validate(bad)


def test_validate_rejects_a_primary_key_that_is_not_a_column():
    bad = _Bad()
    bad.primary_key = ("nonexistent",)

    with pytest.raises(ValueError, match="unknown columns"):
        validate(bad)


def test_column_types_are_constrained():
    """Types go into DDL as literal SQL, so they are not free-form."""
    with pytest.raises(ValueError, match="unsupported column type"):
        Column("id", "text; drop table charges")


# --- Schema integration ---------------------------------------------------


def test_fake_demo_and_stripe_use_isolated_physical_tables(pg):
    from connectors.base import staging_table
    from connectors.stripe import CONNECTOR as stripe
    from db import transaction
    from tasks.migrate import migrate

    migrate(stripe)

    assert pg.target_table != stripe.target_table
    assert staging_table(pg) != staging_table(stripe)
    with transaction() as cur:
        cur.execute(
            """
            select table_name, column_name
              from information_schema.columns
             where table_name in (%s, %s)
            """,
            (pg.target_table, stripe.target_table),
        )
        columns = {(row["table_name"], row["column_name"]) for row in cur.fetchall()}
    assert (pg.target_table, "amount_refunded") not in columns
    assert (stripe.target_table, "amount_refunded") in columns


def test_target_table_cannot_be_claimed_by_two_connectors(pg):
    from tasks.migrate import migrate

    conflicting = _Bad()
    conflicting.name = "other"
    conflicting.stream = pg.stream
    conflicting.target_table = pg.target_table
    conflicting.columns = pg.columns
    conflicting.primary_key = pg.primary_key

    with pytest.raises(RuntimeError, match="already owned"):
        migrate(conflicting)


def test_additive_connector_column_is_migrated(pg):
    from db import transaction
    from tasks.migrate import migrate

    extended = _Bad()
    extended.name = pg.name
    extended.stream = pg.stream
    extended.target_table = pg.target_table
    extended.primary_key = pg.primary_key
    extended.columns = (*pg.columns, Column("description", "text"))

    migrate(extended)

    with transaction() as cur:
        cur.execute(
            """
            select 1
              from information_schema.columns
             where table_name = %s and column_name = 'description'
            """,
            (pg.target_table,),
        )
        assert cur.fetchone() is not None
