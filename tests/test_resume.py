"""A crash on page 47 resumes at page 47.

The single most transferable idea in this template, so it gets the most direct
test: run a slice until an injected failure, run it again the way Render's retry
engine would, and assert that the second attempt starts at the page that failed
and that the end state matches an uninterrupted run exactly.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from conftest import InMemorySliceStore, RecordingConnector, pending_slice
from connectors.fake import CONNECTOR, InjectedFailure
from tasks.fetch import run_slice
from tasks.state import SLICE_COMPLETE

RUN_ID = "run_test"
FAIL_PAGE = 47

# 5,000 records at one per 15s, 100 per page: exactly 50 pages, so page 47 is real
# and is not the last page. Both bounds land on the fake source's 15s grid, which
# makes the record set an exact function of the window.
WINDOW_START = datetime(2026, 1, 1, tzinfo=UTC)
WINDOW_END = datetime(2026, 1, 1, 20, 50, tzinfo=UTC)
EXPECTED_PAGES = 50
EXPECTED_ROWS = 5_000


@pytest.fixture(autouse=True)
def _fake_source(monkeypatch):
    monkeypatch.setenv("FAKE_INTERVAL_SECONDS", "15")
    monkeypatch.setenv("SYNC_PAGE_SIZE", "100")


def _store() -> InMemorySliceStore:
    return InMemorySliceStore({0: pending_slice(RUN_ID, 0, WINDOW_START, WINDOW_END)})


def test_clean_run_covers_the_whole_window():
    store = _store()
    result = run_slice(CONNECTOR, store, RUN_ID, 0)

    assert result["status"] == SLICE_COMPLETE
    assert result["pages_fetched"] == EXPECTED_PAGES
    assert result["rows_staged"] == EXPECTED_ROWS
    assert len(store.staged) == EXPECTED_ROWS
    assert store.states[0].cursor is None


def test_crash_checkpoints_at_the_failing_page(monkeypatch):
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", str(FAIL_PAGE))
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    store = _store()

    with pytest.raises(InjectedFailure):
        run_slice(CONNECTOR, store, RUN_ID, 0)

    state = store.states[0]
    # 46 pages committed, and the cursor names the page that has not been fetched
    # yet. Nothing about page 47 was persisted, because its transaction never ran.
    assert state.pages_fetched == FAIL_PAGE - 1
    assert state.cursor == str(FAIL_PAGE)
    assert state.status != SLICE_COMPLETE
    assert len(store.staged) == (FAIL_PAGE - 1) * 100


def test_retry_resumes_at_the_failing_page_and_refetches_nothing(monkeypatch):
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", str(FAIL_PAGE))
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    store = _store()
    connector = RecordingConnector(CONNECTOR)

    with pytest.raises(InjectedFailure):
        run_slice(connector, store, RUN_ID, 0)

    first_attempt_pages = list(connector.requested_pages)
    assert first_attempt_pages == list(range(1, FAIL_PAGE + 1))

    connector.requested_pages.clear()
    result = run_slice(connector, store, RUN_ID, 0)

    # The whole point: the retry's very first request is page 47, not page 1.
    assert connector.requested_pages[0] == FAIL_PAGE
    assert connector.requested_pages == list(range(FAIL_PAGE, EXPECTED_PAGES + 1))
    assert result["resumed"] is True
    assert result["pages_this_attempt"] == EXPECTED_PAGES - FAIL_PAGE + 1
    assert result["status"] == SLICE_COMPLETE


def test_interrupted_run_ends_identical_to_a_clean_run(monkeypatch):
    clean_store = _store()
    run_slice(CONNECTOR, clean_store, RUN_ID, 0)

    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", str(FAIL_PAGE))
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    crashed_store = _store()
    with pytest.raises(InjectedFailure):
        run_slice(CONNECTOR, crashed_store, RUN_ID, 0)
    resumed = run_slice(CONNECTOR, crashed_store, RUN_ID, 0)

    assert resumed["pages_fetched"] == EXPECTED_PAGES
    assert resumed["rows_staged"] == EXPECTED_ROWS
    # Not just the same count — the same rows.
    assert crashed_store.staged == clean_store.staged


def test_completed_slice_is_not_refetched():
    store = _store()
    run_slice(CONNECTOR, store, RUN_ID, 0)
    connector = RecordingConnector(CONNECTOR)

    result = run_slice(connector, store, RUN_ID, 0)

    assert result["skipped"] is True
    assert connector.requested_pages == []


def test_lost_response_after_final_page_does_not_restart_the_slice():
    """Final rows and terminal status are one durable commit."""

    class LoseFinalResponse(InMemorySliceStore):
        lost = False

        def stage_page(self, *args, complete, **kwargs):
            super().stage_page(*args, complete=complete, **kwargs)
            if complete and not self.lost:
                self.lost = True
                raise ConnectionError("task response was lost after commit")

    store = LoseFinalResponse({0: pending_slice(RUN_ID, 0, WINDOW_START, WINDOW_END)})
    with pytest.raises(ConnectionError, match="lost after commit"):
        run_slice(CONNECTOR, store, RUN_ID, 0)

    assert store.states[0].status == SLICE_COMPLETE
    connector = RecordingConnector(CONNECTOR)
    retried = run_slice(connector, store, RUN_ID, 0)

    assert retried["skipped"] is True
    assert connector.requested_pages == []


def test_failure_only_fires_on_the_first_attempt(monkeypatch):
    """The injected failure is one-shot, so a retry can actually get past it.

    Failing on every attempt would exhaust `fetch_slice`'s retries and fail the
    run, demonstrating the opposite of what the README demo claims.
    """
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", str(FAIL_PAGE))
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    store = _store()

    with pytest.raises(InjectedFailure):
        run_slice(CONNECTOR, store, RUN_ID, 0)
    run_slice(CONNECTOR, store, RUN_ID, 0)

    assert store.states[0].attempts == 2
    assert store.states[0].status == SLICE_COMPLETE


def test_failure_is_scoped_to_one_slice(monkeypatch):
    monkeypatch.setenv("FAKE_FAIL_ON_PAGE", str(FAIL_PAGE))
    monkeypatch.setenv("FAKE_FAIL_ON_SLICE", "0")
    store = InMemorySliceStore({1: pending_slice(RUN_ID, 1, WINDOW_START, WINDOW_END)})

    result = run_slice(CONNECTOR, store, RUN_ID, 1)

    assert result["status"] == SLICE_COMPLETE
    assert result["pages_fetched"] == EXPECTED_PAGES
