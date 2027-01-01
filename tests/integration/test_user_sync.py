"""Full-scan user replica acceptance: steps 1–5 from docs/user-sync.md."""

from __future__ import annotations

from pathlib import Path

import duckdb
import psycopg
import pytest
from psycopg.pq import TransactionStatus

from tests.integration.user_cases import AFTER_CHANGE, SEED, mutate, seed
from tollipon.users import IdleSourceRequired, SyncResult, sync_users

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
    step4_snapshot = rows

    # Step 5: delete id 42 from source. Destination preserves Ada exactly.
    _delete_source_user(pg_source, 42)
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=1
    )
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _AFTER_CHANGE_BY_ID
    assert rows == step4_snapshot
    assert len(rows) == 5
    ada = next(row for row in rows if row[0] == 42)
    assert ada == (42, "ada@example.test", "Ada O'Neil", True)
    source_after_delete = _source_rows(pg_source)
    assert all(row[0] != 42 for row in source_after_delete)
    assert len(source_after_delete) == 4


def _delete_source_user(conn: psycopg.Connection, user_id: int) -> None:
    """Commit a source delete. Destination extras are intentional drift."""
    with conn.cursor() as cur:
        cur.execute('DELETE FROM public."user" WHERE id = %s', (user_id,))
    conn.commit()


def _uncommitted_caller_rows(
    conn: psycopg.Connection,
) -> tuple[tuple[object, ...], ...]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, email, display_name, active
            FROM public."user"
            WHERE id IN (%s, %s)
            ORDER BY id
            """,
            (42, 99),
        )
        fetched = cur.fetchall()
    return tuple(tuple(row) for row in fetched)


def test_sync_users_rejects_non_idle_source(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    """A caller transaction must survive rejection; destination stays untouched."""
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    assert pg_source.info.transaction_status == TransactionStatus.IDLE

    with pg_source.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public."user" (id, email, display_name, active)
            VALUES (%s, %s, %s, %s)
            """,
            (99, "sentinel@example.test", "uncommitted", True),
        )
        cur.execute(
            """
            UPDATE public."user"
            SET display_name = %s
            WHERE id = %s
            """,
            ("changed-uncommitted", 42),
        )
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS

    with pytest.raises(IdleSourceRequired, match="idle source connection"):
        sync_users(pg_source, target)

    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    assert _uncommitted_caller_rows(pg_source) == (
        (42, "ada@example.test", "changed-uncommitted", True),
        (99, "sentinel@example.test", "uncommitted", True),
    )
    assert not target.exists()

    pg_source.rollback()
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert _source_rows(pg_source) == _SEED_BY_ID

    idle_result = sync_users(pg_source, target)
    assert idle_result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    assert _reopen_target_rows(target) == _SEED_BY_ID

    with pg_source.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public."user" (id, email, display_name, active)
            VALUES (%s, %s, %s, %s)
            """,
            (99, "sentinel@example.test", "uncommitted", True),
        )
    with pytest.raises(IdleSourceRequired, match="idle source connection"):
        sync_users(pg_source, target)
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    assert _reopen_target_rows(target) == _SEED_BY_ID
    pg_source.rollback()


def test_sync_users_idle_source_is_read_only_and_left_idle(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    assert pg_source.info.transaction_status == TransactionStatus.IDLE

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert pg_source.read_only is None
    assert _reopen_target_rows(target) == _SEED_BY_ID
    assert _source_rows(pg_source) == _SEED_BY_ID

    with pg_source.cursor() as cur:
        cur.execute(
            'UPDATE public."user" SET active = %s WHERE id = %s',
            (False, 0),
        )
    pg_source.commit()
    source_after_write = _source_rows(pg_source)
    sam = next(row for row in source_after_write if row[0] == 0)
    assert sam == (0, "sam@example.test", "", False)

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=1, unchanged=3, destination_only=0
    )
    reopened = _reopen_target_rows(target)
    assert next(row for row in reopened if row[0] == 0) == (
        0,
        "sam@example.test",
        "",
        False,
    )
