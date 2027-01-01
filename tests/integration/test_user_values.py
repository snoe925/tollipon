"""Independent value-boundary cases for PostgreSQL to DuckDB user replication.

Each case uses a fresh source table and DuckDB file. Expected rows are literal
Python tuples from this module, not production conversion or T002 seed data.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import psycopg
import pytest

from tollipon.users import SyncResult, sync_users

pytestmark = pytest.mark.integration

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

# Same logical DDL as docs/user-sync.md, qualified for the PostgreSQL source.
_CREATE_SOURCE_SQL = """
CREATE TABLE public."user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()
_INSERT_SQL = (
    'INSERT INTO public."user" (id, email, display_name, active) '
    "VALUES (%s, %s, %s, %s)"
)
_SELECT_SOURCE_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)
_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)

BIGINT_MIN = -9223372036854775808
BIGINT_MAX = 9223372036854775807

# NFC U+00E9 versus NFD e + combining acute. These must stay distinct.
_UNICODE_NFC = "caf\u00e9"
_UNICODE_NFD = "cafe\u0301"

_NULL_TO_EMPTY_BEFORE: UserRow = (
    11,
    "null-empty@example.test",
    None,
    True,
)
_NULL_TO_EMPTY_AFTER: UserRow = (
    11,
    "null-empty@example.test",
    "",
    True,
)
_BIGINT_ROWS: tuple[UserRow, ...] = (
    (BIGINT_MIN, "min-bigint@example.test", "signed min", False),
    (BIGINT_MAX, "max-bigint@example.test", "signed max", True),
)
_TRAILING_SPACE_ROWS: tuple[UserRow, ...] = (
    (1, "trail@example.test ", "padded  ", True),
    (2, "spaces@example.test", "   ", False),
)
_UNICODE_ROWS: tuple[UserRow, ...] = (
    (3, "nfc@example.test", _UNICODE_NFC, True),
    (4, "nfd@example.test", _UNICODE_NFD, True),
    (5, "cjk@example.test", "日本語", False),
)
_QUOTE_ROWS: tuple[UserRow, ...] = (
    (6, "quote@example.test", "O'Reilly \"quoted\"", True),
    (7, "d'arcy@example.test", "back\\slash", False),
)


def _execute(
    conn: psycopg.Connection,
    sql: str,
    parameters: tuple[object, ...] | None = None,
) -> None:
    with conn.cursor() as cur:
        if parameters is None:
            cur.execute(sql)
        else:
            cur.execute(sql, parameters)


def _create_empty_source(conn: psycopg.Connection) -> None:
    _execute(conn, _CREATE_SOURCE_SQL)
    conn.commit()


def _insert_rows(conn: psycopg.Connection, rows: tuple[UserRow, ...]) -> None:
    for row in rows:
        _execute(conn, _INSERT_SQL, row)
    conn.commit()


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


def _assert_reopened_matches(
    target: Path,
    source: psycopg.Connection,
    expected: tuple[UserRow, ...],
) -> tuple[tuple[object, ...], ...]:
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == expected
    assert rows == _source_rows(source)
    assert len(rows) == len(expected)
    return rows


def test_empty_source_persists_empty_table(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    assert not target.exists()
    _create_empty_source(pg_source)
    assert _source_rows(pg_source) == ()

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=0, destination_only=0
    )
    assert target.exists()
    rows = _assert_reopened_matches(target, pg_source, ())
    assert rows == ()
    assert len(rows) == 0

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=0, destination_only=0
    )
    _assert_reopened_matches(target, pg_source, ())


def test_null_to_empty_updates_only_display_name(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    _create_empty_source(pg_source)
    _insert_rows(pg_source, (_NULL_TO_EMPTY_BEFORE,))

    first = sync_users(pg_source, target)
    assert first == SyncResult(
        inserted=1, updated=0, unchanged=0, destination_only=0
    )
    before = _assert_reopened_matches(
        target, pg_source, (_NULL_TO_EMPTY_BEFORE,)
    )
    assert before[0][2] is None
    assert before[0][1] == "null-empty@example.test"
    assert before[0][3] is True

    _execute(
        pg_source,
        'UPDATE public."user" SET display_name = %s WHERE id = %s',
        ("", 11),
    )
    pg_source.commit()
    source_after = _source_rows(pg_source)
    assert source_after == (_NULL_TO_EMPTY_AFTER,)
    assert source_after[0][1] == _NULL_TO_EMPTY_BEFORE[1]
    assert source_after[0][3] is _NULL_TO_EMPTY_BEFORE[3]

    second = sync_users(pg_source, target)
    assert second == SyncResult(
        inserted=0, updated=1, unchanged=0, destination_only=0
    )
    after = _assert_reopened_matches(
        target, pg_source, (_NULL_TO_EMPTY_AFTER,)
    )
    assert after[0][2] == ""
    assert after[0][2] is not None
    assert after[0][1] == "null-empty@example.test"
    assert after[0][3] is True
    assert after[0] != before[0]


def test_signed_bigint_limits_are_preserved(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    expected = tuple(sorted(_BIGINT_ROWS, key=lambda row: row[0]))
    _create_empty_source(pg_source)
    _insert_rows(pg_source, _BIGINT_ROWS)

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=2, updated=0, unchanged=0, destination_only=0
    )
    rows = _assert_reopened_matches(target, pg_source, expected)
    assert [row[0] for row in rows] == [BIGINT_MIN, BIGINT_MAX]
    assert rows[0][0] == -9223372036854775808
    assert rows[1][0] == 9223372036854775807
    assert type(rows[0][0]) is int
    assert type(rows[1][0]) is int
    # IEEE-754 float64 cannot represent signed BIGINT max exactly.
    assert rows[1][0] != int(float(rows[1][0]))

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=2, destination_only=0
    )
    _assert_reopened_matches(target, pg_source, expected)


def test_trailing_spaces_are_preserved(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    expected = tuple(sorted(_TRAILING_SPACE_ROWS, key=lambda row: row[0]))
    _create_empty_source(pg_source)
    _insert_rows(pg_source, _TRAILING_SPACE_ROWS)

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=2, updated=0, unchanged=0, destination_only=0
    )
    rows = _assert_reopened_matches(target, pg_source, expected)
    assert rows[0][1] == "trail@example.test "
    assert rows[0][1].endswith(" ")
    assert rows[0][2] == "padded  "
    assert rows[0][2] != "padded"
    assert rows[1][2] == "   "
    assert rows[1][2] != ""
    assert rows[1][2] is not None

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=2, destination_only=0
    )
    _assert_reopened_matches(target, pg_source, expected)


def test_unicode_is_preserved_without_normalization(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    expected = tuple(sorted(_UNICODE_ROWS, key=lambda row: row[0]))
    assert _UNICODE_NFC != _UNICODE_NFD
    _create_empty_source(pg_source)
    _insert_rows(pg_source, _UNICODE_ROWS)

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=3, updated=0, unchanged=0, destination_only=0
    )
    rows = _assert_reopened_matches(target, pg_source, expected)
    nfc = next(row for row in rows if row[0] == 3)
    nfd = next(row for row in rows if row[0] == 4)
    cjk = next(row for row in rows if row[0] == 5)
    assert nfc[2] == "caf\u00e9"
    assert nfd[2] == "cafe\u0301"
    assert nfc[2] != nfd[2]
    assert [ord(ch) for ch in nfc[2]] == [0x63, 0x61, 0x66, 0x00E9]
    assert [ord(ch) for ch in nfd[2]] == [0x63, 0x61, 0x66, 0x65, 0x0301]
    assert cjk[2] == "日本語"

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=3, destination_only=0
    )
    _assert_reopened_matches(target, pg_source, expected)


def test_quotes_are_preserved(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    expected = tuple(sorted(_QUOTE_ROWS, key=lambda row: row[0]))
    _create_empty_source(pg_source)
    _insert_rows(pg_source, _QUOTE_ROWS)

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=2, updated=0, unchanged=0, destination_only=0
    )
    rows = _assert_reopened_matches(target, pg_source, expected)
    quoted = next(row for row in rows if row[0] == 6)
    apostrophe_email = next(row for row in rows if row[0] == 7)
    assert quoted[2] == "O'Reilly \"quoted\""
    assert "'" in quoted[2]
    assert '"' in quoted[2]
    assert apostrophe_email[1] == "d'arcy@example.test"
    assert apostrophe_email[2] == "back\\slash"

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=2, destination_only=0
    )
    _assert_reopened_matches(target, pg_source, expected)
