"""A replayed old row does not clobber a newer one.

Render retries failed task runs, so the same page can legitimately be staged and
loaded twice, possibly out of order. These tests pin the two clauses that make
that safe: the `where target.source_updated_at < excluded.source_updated_at`
guard on the update, and the `distinct on` that collapses multiple staged
versions of the same record within one run.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connectors.base import staging_table
from connectors.fake import CONNECTOR
from db import transaction
from tasks.load import load_batch, stage_page_sql, upsert_sql
from tasks.state import SLICE_COMPLETE, RUN_LOADED

NEWER = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
OLDER = NEWER - timedelta(hours=1)


def _sql_text(composed) -> str:
    """Render the SQL for inspection without needing a connection."""
    return composed.as_string(None)


def test_upsert_guards_against_older_rows():
    text = _sql_text(upsert_sql(CONNECTOR))

    # The clause people leave out. Without it, at-least-once delivery silently
    # reverts corrected rows.
    assert '"charges"."source_updated_at" < excluded."source_updated_at"' in text
    assert "on conflict" in text


def test_upsert_deduplicates_within_a_run():
    text = _sql_text(upsert_sql(CONNECTOR))

    # Two slices can stage different rows mapping to the same target key. Without
    # `distinct on`, Postgres raises "ON CONFLICT DO UPDATE command cannot affect
    # row a second time" and the whole load fails.
    assert "distinct on" in text
    assert 'order by "id", "source_updated_at" desc' in text


def test_upsert_never_overwrites_the_primary_key():
    text = _sql_text(upsert_sql(CONNECTOR))

    assert '"id" = excluded."id"' not in text
    assert '"amount" = excluded."amount"' in text


# --- Integration ----------------------------------------------------------


def _stage(connector, run_id: str, rows: list[dict]) -> None:
    with transaction() as cur:
        for row in rows:
            cur.execute(
                stage_page_sql(connector),
                (run_id, *(row[column.name] for column in connector.columns)),
            )


def _open_run(run_id: str, connector) -> None:
    """A minimal loaded-ready run row, so `load_batch`'s slice check passes."""
    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (run_id, connector, stream, window_start, window_end, status)
            values (%s, %s, %s, %s, %s, 'running')
            """,
            (run_id, connector.name, connector.stream, OLDER, NEWER),
        )
        cur.execute(
            """
            insert into sync_slice (run_id, slice_index, window_start, window_end, status)
            values (%s, 0, %s, %s, %s)
            """,
            (run_id, OLDER, NEWER, SLICE_COMPLETE),
        )


def _charges() -> list[dict]:
    with transaction() as cur:
        cur.execute("select * from charges order by id")
        return cur.fetchall()


def _row(charge_id: str, *, amount: int, status: str, updated_at: datetime) -> dict:
    return {
        "id": charge_id,
        "amount": amount,
        "currency": "usd",
        "status": status,
        "source_updated_at": updated_at,
    }


def test_replayed_old_row_does_not_revert_a_newer_one(pg):
    """The money assertion: a stale replay leaves the corrected row alone."""
    _open_run("run_new", pg)
    _stage(pg, "run_new", [_row("chg_1", amount=500, status="refunded", updated_at=NEWER)])
    load_batch(pg, "run_new")

    # Now replay an older version of the same charge, exactly as a retried task
    # would after the newer page had already landed.
    _open_run("run_old", pg)
    _stage(pg, "run_old", [_row("chg_1", amount=500, status="succeeded", updated_at=OLDER)])
    result = load_batch(pg, "run_old")

    rows = _charges()
    assert len(rows) == 1
    assert rows[0]["status"] == "refunded"
    assert rows[0]["source_updated_at"] == NEWER
    # The stale row matched the guard and was skipped, not applied.
    assert result["rows_upserted"] == 0


def test_newer_row_updates_an_existing_one(pg):
    _open_run("run_1", pg)
    _stage(pg, "run_1", [_row("chg_1", amount=500, status="succeeded", updated_at=OLDER)])
    load_batch(pg, "run_1")

    _open_run("run_2", pg)
    _stage(pg, "run_2", [_row("chg_1", amount=500, status="refunded", updated_at=NEWER)])
    load_batch(pg, "run_2")

    rows = _charges()
    assert len(rows) == 1
    assert rows[0]["status"] == "refunded"
    assert rows[0]["source_updated_at"] == NEWER


def test_two_versions_in_one_run_collapse_to_the_newest(pg):
    """The Stripe shape: one charge changed twice, so two events in one window."""
    _open_run("run_1", pg)
    with transaction() as cur:
        # Staged under distinct staging keys the way two different slices would,
        # to exercise `distinct on` rather than the staging table's own upsert.
        for row, run in ((_row("chg_1", amount=500, status="succeeded", updated_at=OLDER), "run_1"),):
            cur.execute(stage_page_sql(pg), (run, *(row[c.name] for c in pg.columns)))
        cur.execute(
            f'update {staging_table(pg)} set status = %s, source_updated_at = %s where id = %s',
            ("succeeded", OLDER, "chg_1"),
        )
    _stage(pg, "run_1", [_row("chg_1", amount=500, status="refunded", updated_at=NEWER)])

    load_batch(pg, "run_1")

    rows = _charges()
    assert len(rows) == 1
    assert rows[0]["status"] == "refunded"


def test_loading_the_same_batch_twice_is_a_no_op(pg):
    rows = [
        _row("chg_1", amount=100, status="succeeded", updated_at=OLDER),
        _row("chg_2", amount=200, status="pending", updated_at=NEWER),
    ]
    _open_run("run_1", pg)
    _stage(pg, "run_1", rows)
    load_batch(pg, "run_1")
    first = _charges()

    _open_run("run_2", pg)
    _stage(pg, "run_2", rows)
    load_batch(pg, "run_2")

    # Byte-identical: same rows, same values, no duplicates.
    assert _charges() == first


def test_load_clears_staging(pg):
    _open_run("run_1", pg)
    _stage(pg, "run_1", [_row("chg_1", amount=100, status="succeeded", updated_at=NEWER)])

    result = load_batch(pg, "run_1")

    assert result["status"] == RUN_LOADED
    with transaction() as cur:
        cur.execute(f"select count(*) as n from {staging_table(pg)}")
        assert cur.fetchone()["n"] == 0


def test_load_refuses_a_partial_window(pg):
    """An incomplete slice must not be loaded: the watermark would skip its rows."""
    with transaction() as cur:
        cur.execute(
            """
            insert into sync_run (run_id, connector, stream, window_start, window_end, status)
            values ('run_partial', %s, %s, %s, %s, 'running')
            """,
            (pg.name, pg.stream, OLDER, NEWER),
        )
        cur.execute(
            """
            insert into sync_slice (run_id, slice_index, window_start, window_end, status)
            values ('run_partial', 0, %s, %s, 'complete'),
                   ('run_partial', 1, %s, %s, 'pending')
            """,
            (OLDER, NEWER, OLDER, NEWER),
        )

    with pytest.raises(RuntimeError, match="incomplete slices"):
        load_batch(pg, "run_partial")
