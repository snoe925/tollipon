"""Rollback and clean retry after a real destination write.

T007 wraps the real writer with pytest monkeypatch, performs a real write,
then raises before commit. No production fault flags.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import psycopg
import pytest
from psycopg.pq import TransactionStatus

from tests.integration.user_cases import AFTER_CHANGE, SEED, UserRow, mutate, seed
from tollipon import users
from tollipon.users import SyncResult, sync_users

pytestmark = pytest.mark.integration

_SEED_BY_ID: tuple[UserRow, ...] = tuple(sorted(SEED, key=lambda row: row[0]))
_AFTER_CHANGE_BY_ID: tuple[UserRow, ...] = AFTER_CHANGE

_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)
_SELECT_SOURCE_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)


class InducedWriteFailure(RuntimeError):
    """Test-only failure raised after a real writer call and before commit."""


def _reopen_target_rows(path: Path) -> tuple[tuple[object, ...], ...]:
    """Reopen the DuckDB file independently and read ordered typed rows."""
    conn = duckdb.connect(str(path), read_only=True)
    try:
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
    finally:
        conn.close()
    return tuple(tuple(row) for row in fetched)


def _source_rows(conn: psycopg.Connection) -> tuple[tuple[object, ...], ...]:
    with conn.cursor() as cur:
        cur.execute(_SELECT_SOURCE_SQL)
        fetched = cur.fetchall()
    conn.rollback()
    return tuple(tuple(row) for row in fetched)


def _assert_typed_rows(rows: tuple[tuple[object, ...], ...]) -> None:
    for row in rows:
        assert len(row) == 4
        assert type(row[0]) is int
        assert type(row[1]) is str
        assert row[2] is None or type(row[2]) is str
        assert type(row[3]) is bool


def _assert_idle_source(conn: psycopg.Connection) -> None:
    assert conn.info.transaction_status == TransactionStatus.IDLE


def test_user_retry_rolls_back_then_retries_cleanly(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    _assert_idle_source(pg_source)

    initial = sync_users(pg_source, target)
    assert initial == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    committed = _reopen_target_rows(target)
    _assert_typed_rows(committed)
    assert committed == _SEED_BY_ID
    assert committed == _source_rows(pg_source)
    _assert_idle_source(pg_source)

    mutate(pg_source)
    _assert_idle_source(pg_source)
    source_after_mutate = _source_rows(pg_source)
    assert source_after_mutate == _AFTER_CHANGE_BY_ID

    real_writer = users._write_user_rows
    write_calls: list[tuple[tuple[UserRow, ...], tuple[UserRow, ...]]] = []
    uncommitted_rows: list[tuple[tuple[object, ...], ...]] = []

    def write_then_fail(
        conn: duckdb.DuckDBPyConnection,
        inserts: list[UserRow],
        updates: list[UserRow],
    ) -> None:
        real_writer(conn, inserts, updates)
        write_calls.append((tuple(inserts), tuple(updates)))
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
        uncommitted_rows.append(tuple(tuple(row) for row in fetched))
        raise InducedWriteFailure("induced failure after real write before commit")

    monkeypatch.setattr(users, "_write_user_rows", write_then_fail)

    with pytest.raises(
        InducedWriteFailure,
        match="induced failure after real write before commit",
    ):
        sync_users(pg_source, target)

    assert write_calls == [
        (
            ((9, "zoe@example.test", "Zoë", False),),
            ((-7, "lin@example.test", "", True),),
        )
    ]
    assert uncommitted_rows == [_AFTER_CHANGE_BY_ID]
    _assert_idle_source(pg_source)
    assert _source_rows(pg_source) == _AFTER_CHANGE_BY_ID

    rolled_back = _reopen_target_rows(target)
    _assert_typed_rows(rolled_back)
    assert rolled_back == _SEED_BY_ID
    assert rolled_back == committed

    monkeypatch.undo()

    retry = sync_users(pg_source, target)
    assert retry == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    after_retry = _reopen_target_rows(target)
    _assert_typed_rows(after_retry)
    assert after_retry == _AFTER_CHANGE_BY_ID
    assert after_retry == _source_rows(pg_source)
    _assert_idle_source(pg_source)

    # Repeat the induced failure once when the apply would write zero rows.
    zero_write_calls: list[tuple[tuple[UserRow, ...], tuple[UserRow, ...]]] = []
    zero_uncommitted: list[tuple[tuple[object, ...], ...]] = []

    def write_zero_then_fail(
        conn: duckdb.DuckDBPyConnection,
        inserts: list[UserRow],
        updates: list[UserRow],
    ) -> None:
        real_writer(conn, inserts, updates)
        zero_write_calls.append((tuple(inserts), tuple(updates)))
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
        zero_uncommitted.append(tuple(tuple(row) for row in fetched))
        raise InducedWriteFailure("induced failure after real write before commit")

    monkeypatch.setattr(users, "_write_user_rows", write_zero_then_fail)

    with pytest.raises(
        InducedWriteFailure,
        match="induced failure after real write before commit",
    ):
        sync_users(pg_source, target)

    assert zero_write_calls == [((), ())]
    assert zero_uncommitted == [_AFTER_CHANGE_BY_ID]
    _assert_idle_source(pg_source)
    assert _source_rows(pg_source) == _AFTER_CHANGE_BY_ID

    still_committed = _reopen_target_rows(target)
    _assert_typed_rows(still_committed)
    assert still_committed == _AFTER_CHANGE_BY_ID

    monkeypatch.undo()

    zero_retry = sync_users(pg_source, target)
    assert zero_retry == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    after_zero_retry = _reopen_target_rows(target)
    _assert_typed_rows(after_zero_retry)
    assert after_zero_retry == _AFTER_CHANGE_BY_ID
    assert after_zero_retry == _source_rows(pg_source)
    _assert_idle_source(pg_source)
