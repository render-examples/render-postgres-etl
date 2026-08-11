"""Backfill uses the same page-level checkpoint and lease guarantees as sync."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connectors.base import staging_table
from connectors.fake import CONNECTOR as fake
from connectors.fake import InjectedFailure
from db import transaction
from tasks.backfill import fetch_backfill_slice, open_backfill
from tasks.load import load_batch
from tasks.migrate import migrate
from tasks.state import (
    ConcurrentRunError,
    complete_without_watermark,
    open_run,
    read_watermark,
)


class BackfillableFake:
    name = "backfill_fake"
    stream = fake.stream
    target_table = "backfill_fake_charges"
    primary_key = fake.primary_key
    columns = fake.columns

    def plan_windows(self, since, until):
        return fake.plan_windows(since, until)

    def fetch_page(self, window, cursor):
        return fake.fetch_page(window, cursor)

    def fetch_backfill_page(self, window, cursor):
        return fake.fetch_page(window, cursor)

    def normalize(self, record):
        return fake.normalize(record)


CONNECTOR = BackfillableFake()
START = datetime(2026, 1, 1, tzinfo=UTC)
END = START + timedelta(seconds=15 * 500)


@pytest.fixture
def backfill_connector(pg, monkeypatch):
    monkeypatch.setenv("SYNC_PAGE_SIZE", "25")
    monkeypatch.setenv("SYNC_SLICE_COUNT", "1")
    monkeypatch.setenv("FAKE_INTERVAL_SECONDS", "15")
    migrate(CONNECTOR)
    with transaction() as cur:
        from psycopg import sql

        cur.execute(
            sql.SQL("truncate {}, {}").format(
                sql.Identifier(CONNECTOR.target_table),
                sql.Identifier(staging_table(CONNECTOR)),
            )
        )
    return CONNECTOR


def test_backfill_retry_resumes_the_same_run(backfill_connector, monkeypatch):
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", "3")
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    run_id = "backfill_resume"
    open_backfill(
        backfill_connector,
        run_id=run_id,
        since=START.isoformat(),
        until=END.isoformat(),
    )

    with pytest.raises(InjectedFailure):
        fetch_backfill_slice(backfill_connector, run_id)

    with transaction() as cur:
        cur.execute(
            "select cursor, pages_fetched, status from sync_slice where run_id = %s",
            (run_id,),
        )
        checkpoint = cur.fetchone()
    assert checkpoint == {"cursor": "3", "pages_fetched": 2, "status": "pending"}

    result = fetch_backfill_slice(backfill_connector, run_id)
    assert result["resumed"] is True
    assert result["pages_fetched"] == 20

    load_batch(backfill_connector, run_id)
    completion = complete_without_watermark(run_id)
    assert completion["status"] == "committed"
    assert read_watermark(backfill_connector) is None


def test_backfill_and_incremental_sync_cannot_overlap(backfill_connector):
    active = open_run(backfill_connector, now=END)

    with pytest.raises(ConcurrentRunError, match="already owned"):
        open_backfill(
            backfill_connector,
            run_id="backfill_overlap",
            since=START.isoformat(),
            until=END.isoformat(),
        )

    with transaction() as cur:
        cur.execute(
            "select status from sync_run where run_id = %s", (active["run_id"],)
        )
        assert cur.fetchone()["status"] == "running"
