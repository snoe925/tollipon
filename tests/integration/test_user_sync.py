"""Full-scan user replica acceptance: steps 1–4 from docs/user-sync.md."""

from __future__ import annotations

from pathlib import Path

import duckdb
import psycopg
import pytest

from tests.integration.user_cases import AFTER_CHANGE, SEED, mutate, seed
from tollipon.users import SyncResult, sync_users

pytestmark = pytest.mark.integration

# Independent expected rows from T002, ordered by numeric id for comparison.
_SEED_BY_ID: tuple[tuple[int, str, str | None, bool], ...] = tuple(
    sorted(SEED, key=lambda row: row[0])
)
_AFTER_CHANGE_BY_ID: tuple[tuple[int, str, str | None, bool], ...] = AFTER_CHANGE


def _reopen_target_rows(path: Path) -> tuple[tuple[object, ...], ...]:
    """Reopen the DuckDB file independently and read ordered typed rows."""
    conn = duckdb.connect(str(path), read_only=True)
    try:
        fetched = conn.execute(
            'SELECT id, email, display_name, active FROM "user" ORDER BY id'
        ).fetchall()
    finally:
        conn.close()
    return tuple(tuple(row) for row in fetched)


def _source_rows(conn: psycopg.Connection) -> tuple[tuple[object, ...], ...]:
    with conn.cursor() as cur:
        cur.execute(
            'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
        )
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


def test_user_sync(pg_source: psycopg.Connection, tmp_path: Path) -> None:
    target = tmp_path / "replica.duckdb"
    assert not target.exists()

    seed(pg_source)

    # Step 1: seed source, target file absent.
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _SEED_BY_ID
    assert rows == _source_rows(pg_source)
    assert len(rows) == 4

    # Step 2: no source changes.
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=0
    )
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _SEED_BY_ID
    assert rows == _source_rows(pg_source)
    assert len(rows) == 4

    # Step 3: update id -7 and insert id 9.
    mutate(pg_source)
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _AFTER_CHANGE_BY_ID
    assert rows == _source_rows(pg_source)
    assert len(rows) == 5

    # Step 4: no source changes.
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _AFTER_CHANGE_BY_ID
    assert rows == _source_rows(pg_source)
    assert len(rows) == 5
