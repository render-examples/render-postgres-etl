"""The whole pipeline against a real Postgres, minus the Render SDK.

The other tests substitute an in-memory store for the checkpoint layer so they can
run anywhere. These run the production path — real connection, real per-page
transactions, real upsert — in the order `run_sync` runs it, which is the only way
to check the acceptance criteria that are about the pipeline as a whole:

* an interrupted run and a clean run reach the same final row count
* running the same sync twice back to back leaves the target unchanged
* a failed load leaves the watermark unmoved
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connectors.base import staging_table
from db import transaction
from tasks.fetch import fetch_slice
from tasks.load import load_batch
from tasks.state import (
    ConcurrentRunError,
    advance_watermark,
    fail_run,
    open_run,
    read_watermark,
)

# One hour of a 15s grid is 240 records; 2 slices of 25-per-page is 5 pages each,
# small enough to stay fast and still leave room to fail partway through.
NOW = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
EXPECTED_ROWS = 240


@pytest.fixture(autouse=True)
def _small_sync(monkeypatch):
    monkeypatch.setenv("SYNC_INITIAL_WATERMARK", "1h")
    monkeypatch.setenv("SYNC_SLICE_COUNT", "2")
    monkeypatch.setenv("SYNC_PAGE_SIZE", "25")
    monkeypatch.setenv("SYNC_OVERLAP_SECONDS", "300")
    monkeypatch.setenv("FAKE_INTERVAL_SECONDS", "15")


def run_sync(
    connector, *, now: datetime = NOW, allow_slice_failure: bool = False
) -> dict:
    """`run_sync`'s graph, sequentially and without the SDK.

    Mirrors main.run_sync: open the run, fetch every slice, load, then advance the
    watermark — in that order, because the order is what makes the watermark
    trustworthy.
    """
    run = open_run(connector, now=now)
    failures = []
    for index in run["slice_indexes"]:
        try:
            fetch_slice(connector, run["run_id"], index)
        except Exception as exc:
            if not allow_slice_failure:
                raise
            failures.append((index, exc))

    if failures:
        return {"run_id": run["run_id"], "failed_slices": failures}

    load = load_batch(connector, run["run_id"])
    watermark = advance_watermark(run["run_id"])
    return {"run_id": run["run_id"], "load": load, "watermark": watermark}


def _charges() -> list[dict]:
    with transaction() as cur:
        from psycopg import sql

        cur.execute(
            sql.SQL("select * from {table} order by id").format(
                table=sql.Identifier("fake_charges")
            )
        )
        return cur.fetchall()


def _count(table: str) -> int:
    with transaction() as cur:
        cur.execute(f"select count(*) as n from {table}")
        return cur.fetchone()["n"]


def test_clean_run_lands_every_record(pg):
    result = run_sync(pg)

    assert result["load"]["rows_upserted"] == EXPECTED_ROWS
    assert _count("fake_charges") == EXPECTED_ROWS
    # Staging is transient: it holds in-flight rows, never the record of truth.
    assert _count(staging_table(pg)) == 0
    assert read_watermark(pg) == NOW - timedelta(seconds=300)


def test_interrupted_run_reaches_the_same_row_count(pg, monkeypatch):
    """Acceptance criterion: kill a slice mid-flight, retry, same final count."""
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", "3")
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")

    interrupted = run_sync(pg, allow_slice_failure=True)
    assert len(interrupted["failed_slices"]) == 1
    # Slice 0 stopped after two committed pages; slice 1 finished untouched.
    with transaction() as cur:
        cur.execute(
            "select slice_index, cursor, pages_fetched, status from sync_slice where run_id = %s order by slice_index",
            (interrupted["run_id"],),
        )
        slices = cur.fetchall()
    assert slices[0]["pages_fetched"] == 2
    assert slices[0]["cursor"] == "3"
    assert slices[0]["status"] == "pending"
    assert slices[1]["status"] == "complete"

    # The watermark did not move, so the window is still owed either way.
    assert read_watermark(pg) is None

    # What Render's retry engine actually does: re-run the failed task, which is
    # the same slice of the same run. It resumes at page 3 rather than page 1.
    resumed = fetch_slice(pg, interrupted["run_id"], 0)
    assert resumed["resumed"] is True
    assert resumed["pages_this_attempt"] == 3
    assert resumed["pages_fetched"] == 5

    load = load_batch(pg, interrupted["run_id"])
    advance_watermark(interrupted["run_id"])

    # Identical to an uninterrupted run: the crash cost one page, not the window.
    assert load["rows_upserted"] == EXPECTED_ROWS
    assert _count("fake_charges") == EXPECTED_ROWS


def test_a_new_run_clears_an_abandoned_runs_staging(pg, monkeypatch):
    """A permanently failed run must not leak its partial rows into staging.

    Staging is keyed by run_id and `load_batch` only reads its own run's rows, so
    without this cleanup an abandoned run's pages would sit there forever.
    """
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", "3")
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    abandoned = run_sync(pg, allow_slice_failure=True)
    # Slice 0 committed two pages before dying; slice 1 staged its whole window.
    assert _count(staging_table(pg)) == 2 * 25 + 120

    # The top-level orchestrator records terminal failure and releases ownership
    # after a child exhausts its retries.
    fail_run(abandoned["run_id"])
    monkeypatch.delenv("FAKE_FAIL_ON_PAGE")
    result = run_sync(pg)

    assert _count("fake_charges") == EXPECTED_ROWS
    assert _count(staging_table(pg)) == 0
    with transaction() as cur:
        cur.execute(
            "select status from sync_run where run_id = %s", (abandoned["run_id"],)
        )
        assert cur.fetchone()["status"] == "failed"
    assert result["load"]["rows_upserted"] == EXPECTED_ROWS


def test_running_twice_back_to_back_changes_nothing(pg):
    run_sync(pg)
    first = _charges()

    run_sync(pg)

    assert _charges() == first
    assert _count("fake_charges") == EXPECTED_ROWS


def test_a_failed_load_leaves_the_watermark_unmoved(pg):
    """The load fails, so the window stays un-acknowledged and gets re-covered."""
    run = open_run(pg, now=NOW)
    for index in run["slice_indexes"]:
        fetch_slice(pg, run["run_id"], index)

    # Simulate load_batch dying after staging but before it could commit. Scoped
    # to its own context so undoing it cannot also revert the pg fixture's own
    # DATABASE_URL patch.
    def boom(*args, **kwargs):
        raise RuntimeError("load exploded")

    with pytest.MonkeyPatch.context() as patcher:
        patcher.setattr("tasks.load.upsert_sql", boom)
        with pytest.raises(RuntimeError, match="load exploded"):
            load_batch(pg, run["run_id"])

    with pytest.raises(RuntimeError, match="refusing to advance watermark"):
        advance_watermark(run["run_id"])
    assert read_watermark(pg) is None

    # Staging still holds every row, so the retried load is a plain replay.
    assert _count(staging_table(pg)) == EXPECTED_ROWS
    load_batch(pg, run["run_id"])
    advance_watermark(run["run_id"])
    assert _count("fake_charges") == EXPECTED_ROWS


def test_a_later_run_advances_the_watermark_forward(pg):
    run_sync(pg, now=NOW)
    first_watermark = read_watermark(pg)

    later = NOW + timedelta(minutes=30)
    run_sync(pg, now=later)

    assert read_watermark(pg) == later - timedelta(seconds=300)
    assert read_watermark(pg) > first_watermark
    # The second run only had to cover from the first watermark forward, so it
    # re-fetched the 300s overlap and nothing more.
    with transaction() as cur:
        cur.execute(
            "select window_start, window_end from sync_run order by created_at desc limit 1"
        )
        window = cur.fetchone()
    assert window["window_start"] == first_watermark
    assert window["window_end"] == later


def test_an_empty_window_is_not_a_failure(pg):
    run_sync(pg, now=NOW)

    # A schedule firing faster than the overlap buffer: the watermark is already
    # ahead of `now`, so there is no window left to cover.
    run = open_run(pg, now=NOW - timedelta(minutes=10))

    assert run["slice_indexes"] == []
    assert run["status"] == "committed"
    with transaction() as cur:
        cur.execute("select status from sync_run where run_id = %s", (run["run_id"],))
        assert cur.fetchone()["status"] == "committed"


def test_a_second_active_run_is_rejected_without_deleting_the_first(pg):
    first = open_run(pg, now=NOW)
    fetch_slice(pg, first["run_id"], 0)
    staged_before = _count(staging_table(pg))

    with pytest.raises(ConcurrentRunError, match="already owned"):
        open_run(pg, now=NOW + timedelta(minutes=1))

    assert _count(staging_table(pg)) == staged_before
    with transaction() as cur:
        cur.execute("select status from sync_run where run_id = %s", (first["run_id"],))
        assert cur.fetchone()["status"] == "running"


def test_expired_owner_is_failed_and_its_staging_is_cleaned(pg):
    first = open_run(pg, now=NOW)
    fetch_slice(pg, first["run_id"], 0)
    assert _count(staging_table(pg)) > 0
    with transaction() as cur:
        cur.execute(
            "update sync_lease set expires_at = now() - interval '1 second' where run_id = %s",
            (first["run_id"],),
        )

    second = open_run(pg, now=NOW + timedelta(minutes=1))

    assert second["orphaned_rows_cleared"] > 0
    assert _count(staging_table(pg)) == 0
    with transaction() as cur:
        cur.execute("select status from sync_run where run_id = %s", (first["run_id"],))
        assert cur.fetchone()["status"] == "failed"
