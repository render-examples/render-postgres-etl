"""Shared pytest setup.

Two kinds of test live here:

* Logic tests, which always run. They use `InMemorySliceStore` in place of
  Postgres, so the fetch loop, the resume path, and the watermark arithmetic are
  all assertable with no database and no Render SDK.
* Integration tests, which need a real Postgres and are skipped without one.
  Point `TEST_DATABASE_URL` at a scratch database to run them:

      createdb api_sync_test
      TEST_DATABASE_URL=postgresql:///api_sync_test pytest

  They are the only place the actual SQL — the guarded upsert especially — is
  executed rather than inspected, so run them before trusting a change to it.
"""

from __future__ import annotations

import copy
import os
import sys
from dataclasses import replace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from connectors.base import Page, Window  # noqa: E402
from tasks.state import SLICE_COMPLETE, SLICE_PENDING, SliceState  # noqa: E402

# Cleared before every test so one test's FAKE_FAIL_ON_PAGE (etc.) cannot leak
# into the next, and so a developer shell's own settings never change a result.
_MANAGED_PREFIXES = (
    "SYNC_",
    "FAKE_",
    "STRIPE_",
    "WORKFLOW_",
    "POLL_",
    "MAX_WAIT_",
    "DATABASE_URL",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in list(os.environ):
        if key.startswith(_MANAGED_PREFIXES):
            monkeypatch.delenv(key, raising=False)
    yield


class InMemorySliceStore:
    """A `SliceStore` that keeps everything in memory.

    Mirrors the two properties of the Postgres implementation that the tests are
    actually about: `stage_page` applies the rows *and* the cursor as one atomic
    step, and staged rows are keyed by `(run_id, primary key)` so a replayed page
    overwrites rather than duplicates.
    """

    def __init__(
        self, states: dict[int, SliceState], *, primary_key: tuple[str, ...] = ("id",)
    ):
        self.states = states
        self.primary_key = primary_key
        self.staged: dict[tuple, dict] = {}
        self.commits = 0

    def load(self, run_id: str, slice_index: int) -> SliceState | None:
        state = self.states.get(slice_index)
        # A copy, because the real store re-reads the row from Postgres: the
        # caller must not be able to mutate stored state by accident.
        return replace(state) if state else None

    def begin_attempt(self, run_id: str, slice_index: int) -> int:
        self.states[slice_index].attempts += 1
        return self.states[slice_index].attempts

    def stage_page(
        self,
        run_id,
        slice_index,
        *,
        rows,
        cursor,
        pages_fetched,
        rows_staged,
        complete,
    ) -> None:
        for row in rows:
            key = (run_id, tuple(row[column] for column in self.primary_key))
            current = self.staged.get(key)
            if (
                current is None
                or current["source_updated_at"] < row["source_updated_at"]
            ):
                self.staged[key] = copy.deepcopy(row)
        state = self.states[slice_index]
        state.cursor = cursor
        state.pages_fetched = pages_fetched
        state.rows_staged = rows_staged
        if complete:
            state.status = SLICE_COMPLETE
        self.commits += 1


class RecordingConnector:
    """Wraps a connector and records which page each `fetch_page` call asked for.

    This is how "pages before the failure were not re-fetched" becomes an
    assertion instead of a claim about the logs.
    """

    def __init__(self, inner):
        self.inner = inner
        self.name = inner.name
        self.stream = inner.stream
        self.target_table = inner.target_table
        self.primary_key = inner.primary_key
        self.columns = inner.columns
        self.requested_pages: list[int] = []

    def plan_windows(self, since, until) -> list[Window]:
        return self.inner.plan_windows(since, until)

    def fetch_page(self, window: Window, cursor: str | None) -> Page:
        self.requested_pages.append(int(cursor) if cursor else 1)
        return self.inner.fetch_page(window, cursor)

    def normalize(self, record: dict) -> dict:
        return self.inner.normalize(record)


def pending_slice(run_id: str, index: int, start, end) -> SliceState:
    return SliceState(
        run_id=run_id,
        slice_index=index,
        window_start=start,
        window_end=end,
        cursor=None,
        pages_fetched=0,
        rows_staged=0,
        attempts=0,
        status=SLICE_PENDING,
    )


# --- Integration fixtures -------------------------------------------------


def _test_database_url() -> str | None:
    return os.getenv("TEST_DATABASE_URL")


@pytest.fixture
def pg(monkeypatch):
    """A migrated, empty scratch database, or a skip when none is configured."""
    url = _test_database_url()
    if not url:
        pytest.skip("set TEST_DATABASE_URL to run the Postgres integration tests")

    monkeypatch.setenv("DATABASE_URL", url)

    from connectors.base import staging_table
    from connectors.fake import CONNECTOR
    from db import transaction
    from psycopg import sql
    from tasks.migrate import migrate

    migrate(CONNECTOR)
    with transaction() as cur:
        cur.execute(
            sql.SQL(
                "truncate {}, {}, sync_lease, sync_slice, sync_run, sync_state"
            ).format(
                sql.Identifier(CONNECTOR.target_table),
                sql.Identifier(staging_table(CONNECTOR)),
            )
        )
    return CONNECTOR
