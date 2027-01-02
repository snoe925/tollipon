"""SQL Server to PostgreSQL full-scan acceptance for T004."""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any, Self

import psycopg
import pytest

from tests.integration.conftest import PostgresHandle
from tests.integration.mssql_fixture import MssqlHandle
from tests.integration.sqlserver_user_cases import (
    AFTER_CHANGE,
    CREATE_USER_TABLE_SQL,
    SEED,
    delete_user,
    drop_user_table,
    mutate,
    seed,
    source_rows,
    source_text_bytes,
    utf16le,
)
from tollipon.sqlserver_users import (
    IncompatibleSchema,
    TargetWriterBusy,
    UnsupportedSourceValue,
    sync_sqlserver_users,
)
from tollipon.users import SyncResult

pytestmark = [pytest.mark.integration, pytest.mark.mssql]

UserRow = tuple[int, str, str | None, bool]

_SEED_BY_ID: tuple[UserRow, ...] = tuple(sorted(SEED, key=lambda row: row[0]))
_AFTER_CHANGE_BY_ID: tuple[UserRow, ...] = AFTER_CHANGE
_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)
_TARGET_EXISTS_SQL = """
SELECT 1
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname = 'user'
  AND c.relkind = 'r'
""".strip()

BIGINT_MIN = -9223372036854775808
BIGINT_MAX = 9223372036854775807
_UNICODE_NFC = "caf\u00e9"
_UNICODE_NFD = "cafe\u0301"
_LONG_ASCII = "L" * 4001
_LONG_SUPPLEMENTARY = "😀" * 2001
_VALUE_ROWS: tuple[UserRow, ...] = (
    (BIGINT_MIN, "min-bigint@example.test", "signed min", False),
    (BIGINT_MAX, "max-bigint@example.test", "signed max", True),
    (11, "null-empty@example.test", None, True),
    (12, "empty@example.test", "", False),
    (1, "trail@example.test ", "padded  ", True),
    (2, "spaces@example.test", "   ", False),
    (3, "nfc@example.test", _UNICODE_NFC, True),
    (4, "nfd@example.test", _UNICODE_NFD, True),
    (5, "cjk@example.test", "日本語", False),
    (6, "emoji@example.test", "emoji 😀", True),
    (7, "quote@example.test", "O'Reilly \"quoted\"", True),
    (8, "d'arcy@example.test", "back\\slash", False),
    (13, "long-ascii@example.test", _LONG_ASCII, True),
    (14, "long-emoji@example.test", _LONG_SUPPLEMENTARY, False),
    (15, "same-len@example.test", "abcd", True),
)


class InducedWriteFailure(RuntimeError):
    """Test-only failure raised after a real writer call and before commit."""


class UnexpectedDestinationMutation(AssertionError):
    """Raised when replay executes destination DML."""


def _factories(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> tuple[Callable[[], Any], Callable[[], psycopg.Connection]]:
    return mssql_handle.connect_replication, pg_handle.connect


def _reopen_target_rows(
    pg_handle: PostgresHandle,
) -> tuple[tuple[object, ...], ...] | None:
    conn = pg_handle.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(_TARGET_EXISTS_SQL)
            if cur.fetchone() is None:
                conn.rollback()
                return None
            cur.execute(_SELECT_TARGET_SQL)
            fetched = cur.fetchall()
        conn.rollback()
        return tuple(tuple(row) for row in fetched)
    finally:
        conn.close()


def _assert_typed_rows(rows: tuple[tuple[object, ...], ...]) -> None:
    for row in rows:
        assert len(row) == 4
        assert type(row[0]) is int
        assert type(row[1]) is str
        assert row[2] is None or type(row[2]) is str
        assert type(row[3]) is bool


def _independent_source_rows(
    mssql_handle: MssqlHandle,
) -> tuple[tuple[object, ...], ...]:
    conn = mssql_handle.connect_mutation()
    try:
        return source_rows(conn)
    finally:
        conn.close()


def _assert_source_bytes(
    mssql_handle: MssqlHandle, expected: tuple[UserRow, ...]
) -> None:
    conn = mssql_handle.connect_mutation()
    try:
        observed = source_text_bytes(conn)
    finally:
        conn.close()
    expected_by_id = {row[0]: row for row in expected}
    assert [row[0] for row in observed] == [row[0] for row in expected]
    for user_id, email_len, email_bytes, name_len, name_bytes in observed:
        row = expected_by_id[user_id]
        email = row[1]
        display_name = row[2]
        assert email_len == len(utf16le(email))
        assert email_bytes == utf16le(email)
        if display_name is None:
            assert name_len is None
            assert name_bytes is None
        else:
            assert name_len == len(utf16le(display_name))
            assert name_bytes == utf16le(display_name)


def _logical_source_rows(
    rows: tuple[tuple[object, ...], ...],
) -> tuple[UserRow, ...]:
    logical: list[UserRow] = []
    for user_id, email, display_name, active in rows:
        assert type(user_id) is int
        assert type(email) is str
        assert display_name is None or type(display_name) is str
        if active is True or active == 1:
            bit = True
        elif active is False or active == 0:
            bit = False
        else:
            raise AssertionError(f"unsupported BIT driver value: {active!r}")
        logical.append((user_id, email, display_name, bit))
    return tuple(logical)


def test_sqlserver_user_sync_five_steps(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    source_before = _logical_source_rows(_independent_source_rows(mssql_handle))
    assert source_before == _SEED_BY_ID
    _assert_source_bytes(mssql_handle, _SEED_BY_ID)
    assert _reopen_target_rows(pg_handle) is None

    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows is not None
    _assert_typed_rows(rows)
    assert rows == _SEED_BY_ID
    assert _logical_source_rows(_independent_source_rows(mssql_handle)) == (
        _SEED_BY_ID
    )

    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows == _SEED_BY_ID

    mutation = mssql_handle.connect_mutation()
    try:
        mutate(mutation)
    finally:
        mutation.close()
    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows is not None
    _assert_typed_rows(rows)
    assert rows == _AFTER_CHANGE_BY_ID
    _assert_source_bytes(mssql_handle, _AFTER_CHANGE_BY_ID)

    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows == _AFTER_CHANGE_BY_ID
    step4_snapshot = rows

    mutation = mssql_handle.connect_mutation()
    try:
        delete_user(mutation, 42)
    finally:
        mutation.close()
    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=1
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows == _AFTER_CHANGE_BY_ID
    assert rows == step4_snapshot
    ada = next(row for row in rows if row[0] == 42)
    assert ada == (42, "ada@example.test", "Ada O'Neil", True)
    source_after_delete = _logical_source_rows(
        _independent_source_rows(mssql_handle)
    )
    assert all(row[0] != 42 for row in source_after_delete)
    assert len(source_after_delete) == 4


def test_sqlserver_value_boundaries_and_bytes(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    expected = tuple(sorted(_VALUE_ROWS, key=lambda row: row[0]))
    mutation = mssql_handle.connect_mutation()
    try:
        cursor = mutation.cursor()
        cursor.execute(CREATE_USER_TABLE_SQL)
        cursor.close()
        for row in _VALUE_ROWS:
            cursor = mutation.cursor()
            cursor.execute(
                "INSERT INTO dbo.[user] (id, email, display_name, active) "
                "VALUES (%s, %s, %s, %s)",
                row,
            )
            cursor.close()
    finally:
        mutation.close()

    _assert_source_bytes(mssql_handle, expected)
    long_ascii = next(row for row in expected if row[0] == 13)
    long_emoji = next(row for row in expected if row[0] == 14)
    assert long_ascii[2] is not None and len(utf16le(long_ascii[2])) > 8000
    assert long_emoji[2] is not None and len(utf16le(long_emoji[2])) > 8000
    nfc = next(row for row in expected if row[0] == 3)
    nfd = next(row for row in expected if row[0] == 4)
    assert nfc[2] != nfd[2]
    assert utf16le(nfc[2] or "") != utf16le(nfd[2] or "")

    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=len(expected), updated=0, unchanged=0, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows is not None
    _assert_typed_rows(rows)
    assert rows == expected
    assert next(row[0] for row in rows) == BIGINT_MIN
    assert rows[-1][0] == BIGINT_MAX
    assert next(row for row in rows if row[0] == 11)[2] is None
    assert next(row for row in rows if row[0] == 12)[2] == ""
    assert next(row for row in rows if row[0] == 1)[2] == "padded  "
    assert next(row for row in rows if row[0] == 2)[2] == "   "
    assert next(row for row in rows if row[0] == 13)[2] == _LONG_ASCII
    assert next(row for row in rows if row[0] == 14)[2] == _LONG_SUPPLEMENTARY
    source_after = _logical_source_rows(_independent_source_rows(mssql_handle))
    assert source_after == expected

    mutation = mssql_handle.connect_mutation()
    try:
        cursor = mutation.cursor()
        cursor.execute(
            "UPDATE dbo.[user] SET display_name = %s WHERE id = %s",
            ("", 11),
        )
        cursor.close()
        cursor = mutation.cursor()
        cursor.execute(
            "UPDATE dbo.[user] SET display_name = %s WHERE id = %s",
            ("padded   ", 1),
        )
        cursor.close()
        cursor = mutation.cursor()
        cursor.execute(
            "UPDATE dbo.[user] SET display_name = %s WHERE id = %s",
            ("abce", 15),
        )
        cursor.close()
    finally:
        mutation.close()

    changed = sync_sqlserver_users(source_factory, target_factory)
    assert changed == SyncResult(
        inserted=0, updated=3, unchanged=len(expected) - 3, destination_only=0
    )
    expected_after = tuple(
        (
            row[0],
            row[1],
            (
                ""
                if row[0] == 11
                else "padded   "
                if row[0] == 1
                else "abce"
                if row[0] == 15
                else row[2]
            ),
            row[3],
        )
        for row in expected
    )
    after = _reopen_target_rows(pg_handle)
    assert after is not None
    _assert_typed_rows(after)
    assert after == expected_after
    _assert_source_bytes(mssql_handle, expected_after)

    replay = sync_sqlserver_users(source_factory, target_factory)
    assert replay.inserted == 0
    assert replay.updated == 0
    assert replay.unchanged == len(expected)


def test_sqlserver_sync_compatibility_level_150(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    admin = mssql_handle.connect_admin()
    try:
        cursor = admin.cursor()
        cursor.execute(
            "ALTER DATABASE [tollipon] SET COMPATIBILITY_LEVEL = 150"
        )
        cursor.close()
    finally:
        admin.close()

    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()
    result = sync_sqlserver_users(source_factory, target_factory)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    rows = _reopen_target_rows(pg_handle)
    assert rows == _SEED_BY_ID
    _assert_source_bytes(mssql_handle, _SEED_BY_ID)


def _normalize_sql(sql: str) -> str:
    return " ".join(sql.split())


_ALLOWED_REPLAY_SQL = frozenset(
    {
        _normalize_sql("SELECT pg_try_advisory_xact_lock(%s, %s)"),
        _normalize_sql('LOCK TABLE public."user" IN SHARE ROW EXCLUSIVE MODE'),
        _normalize_sql("SELECT pg_catalog.to_regclass('tollipon.sqlserver_binding')"),
        _normalize_sql(_TARGET_EXISTS_SQL),
        _normalize_sql(
            """
SELECT a.attname,
       pg_catalog.format_type(a.atttypid, a.atttypmod),
       a.attnotnull
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname = 'user'
  AND c.relkind = 'r'
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
""".strip()
        ),
        _normalize_sql(
            """
SELECT a.attname
FROM pg_catalog.pg_index AS i
JOIN pg_catalog.pg_attribute AS a
  ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
WHERE i.indrelid = 'public."user"'::regclass
  AND i.indisprimary
ORDER BY a.attnum
""".strip()
        ),
        _normalize_sql(_SELECT_TARGET_SQL),
    }
)


class _RecordingCursor:
    def __init__(self, cursor: Any, owner: _RecordingConnection) -> None:
        self._cursor = cursor
        self._owner = owner

    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> Any:
        normalized = _normalize_sql(sql)
        head = normalized.split(None, 1)[0].upper()
        if self._owner.replay_guard and (
            head in {"INSERT", "UPDATE", "DELETE", "TRUNCATE", "MERGE", "CREATE"}
            or normalized not in _ALLOWED_REPLAY_SQL
        ):
            self._owner.unexpected.append((sql, parameters))
            raise UnexpectedDestinationMutation(
                f"unexpected destination SQL during replay: {sql!r}"
            )
        if head in {"INSERT", "UPDATE", "DELETE", "TRUNCATE", "MERGE"}:
            self._owner.dml.append((sql, parameters))
        if parameters is None:
            return self._cursor.execute(sql)
        return self._cursor.execute(sql, parameters)

    def fetchall(self) -> Any:
        return self._cursor.fetchall()

    def fetchone(self) -> Any:
        return self._cursor.fetchone()

    def close(self) -> None:
        self._cursor.close()

    def __enter__(self) -> Self:
        self._cursor.__enter__()
        return self

    def __exit__(self, *args: object) -> object:
        return self._cursor.__exit__(*args)


class _RecordingConnection:
    def __init__(self, conn: psycopg.Connection, *, replay_guard: bool) -> None:
        self._conn = conn
        self.replay_guard = replay_guard
        self.dml: list[tuple[str, object]] = []
        self.unexpected: list[tuple[str, object]] = []

    def cursor(self) -> _RecordingCursor:
        return _RecordingCursor(self._conn.cursor(), self)

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        self._conn.close()

    @property
    def autocommit(self) -> bool:
        return self._conn.autocommit

    @property
    def info(self) -> Any:
        return self._conn.info


def test_unchanged_replay_executes_zero_dml(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, raw_target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
        mutate(mutation)
    finally:
        mutation.close()

    sync_sqlserver_users(source_factory, raw_target_factory)
    snapshot = _reopen_target_rows(pg_handle)
    assert snapshot == _AFTER_CHANGE_BY_ID

    recorded: list[_RecordingConnection] = []

    def recording_factory() -> Any:
        wrapped = _RecordingConnection(
            raw_target_factory(), replay_guard=True
        )
        recorded.append(wrapped)
        return wrapped

    result = sync_sqlserver_users(source_factory, recording_factory)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    assert recorded
    assert recorded[0].dml == []
    assert recorded[0].unexpected == []
    assert _reopen_target_rows(pg_handle) == snapshot


def test_write_failure_rolls_back_then_retries(
    mssql_handle: MssqlHandle,
    pg_handle: PostgresHandle,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tollipon import sqlserver_users

    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    initial = sync_sqlserver_users(source_factory, target_factory)
    assert initial.inserted == 4
    committed = _reopen_target_rows(pg_handle)
    assert committed == _SEED_BY_ID
    source_before_failure = _independent_source_rows(mssql_handle)

    mutation = mssql_handle.connect_mutation()
    try:
        mutate(mutation)
    finally:
        mutation.close()
    source_after_mutate = _logical_source_rows(
        _independent_source_rows(mssql_handle)
    )
    assert source_after_mutate == _AFTER_CHANGE_BY_ID

    real_writer = sqlserver_users._write_sqlserver_user_rows
    write_calls: list[tuple[tuple[UserRow, ...], tuple[UserRow, ...]]] = []

    def write_then_fail(
        conn: psycopg.Connection,
        inserts: list[UserRow],
        updates: list[UserRow],
    ) -> None:
        real_writer(conn, inserts, updates)
        write_calls.append((tuple(inserts), tuple(updates)))
        raise InducedWriteFailure(
            "induced failure after real write before commit"
        )

    monkeypatch.setattr(
        sqlserver_users, "_write_sqlserver_user_rows", write_then_fail
    )
    with pytest.raises(
        InducedWriteFailure,
        match="induced failure after real write before commit",
    ):
        sync_sqlserver_users(source_factory, target_factory)

    assert write_calls == [
        (
            ((9, "zoe@example.test", "Zoë", False),),
            ((-7, "lin@example.test", "", True),),
        )
    ]
    rolled_back = _reopen_target_rows(pg_handle)
    assert rolled_back == _SEED_BY_ID
    assert rolled_back == committed
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _AFTER_CHANGE_BY_ID
    )
    assert source_before_failure != _independent_source_rows(mssql_handle)

    monkeypatch.undo()
    retry = sync_sqlserver_users(source_factory, target_factory)
    assert retry == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    after_retry = _reopen_target_rows(pg_handle)
    assert after_retry == _AFTER_CHANGE_BY_ID
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _AFTER_CHANGE_BY_ID
    )


def test_source_read_failure_leaves_destination_untouched(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    first = sync_sqlserver_users(source_factory, target_factory)
    assert first.inserted == 4
    snapshot = _reopen_target_rows(pg_handle)
    assert snapshot == _SEED_BY_ID
    source_snapshot = _independent_source_rows(mssql_handle)

    mutation = mssql_handle.connect_mutation()
    try:
        drop_user_table(mutation)
    finally:
        mutation.close()

    pymssql = pytest.importorskip("pymssql")
    with pytest.raises((pymssql.Error, IncompatibleSchema)):
        sync_sqlserver_users(source_factory, target_factory)

    assert _reopen_target_rows(pg_handle) == snapshot

    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()
    restored = _independent_source_rows(mssql_handle)
    assert _logical_source_rows(restored) == _SEED_BY_ID
    assert source_snapshot  # original snapshot captured before drop

    def failing_source() -> Any:
        raise RuntimeError("source factory failed before read")

    with pytest.raises(RuntimeError, match="source factory failed before read"):
        sync_sqlserver_users(failing_source, target_factory)
    assert _reopen_target_rows(pg_handle) == snapshot
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _SEED_BY_ID
    )


def test_incompatible_target_schema_is_rejected(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    conn = pg_handle.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE public."user" (
                    id BIGINT PRIMARY KEY,
                    email VARCHAR NOT NULL,
                    display_name VARCHAR,
                    active BOOLEAN NOT NULL
                )
                """
            )
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(IncompatibleSchema, match="PostgreSQL"):
        sync_sqlserver_users(source_factory, target_factory)

    conn = pg_handle.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
                FROM pg_catalog.pg_attribute AS a
                JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relname = 'user'
                  AND a.attnum > 0 AND NOT a.attisdropped
                ORDER BY a.attnum
                """
            )
            columns = tuple(tuple(row) for row in cur.fetchall())
            cur.execute('SELECT COUNT(*) FROM public."user"')
            count = cur.fetchone()
        conn.rollback()
    finally:
        conn.close()
    assert columns[1][1] == "character varying"
    assert count == (0,)
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _SEED_BY_ID
    )


def test_first_source_read_failure_does_not_create_target(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    assert _reopen_target_rows(pg_handle) is None
    pymssql = pytest.importorskip("pymssql")
    with pytest.raises((pymssql.Error, IncompatibleSchema)):
        sync_sqlserver_users(source_factory, target_factory)
    assert _reopen_target_rows(pg_handle) is None


def test_sync_closes_only_factory_connections(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    opened_source: list[Any] = []
    opened_target: list[psycopg.Connection] = []

    def source_factory() -> Any:
        conn = mssql_handle.connect_replication()
        opened_source.append(conn)
        return conn

    def target_factory() -> psycopg.Connection:
        conn = pg_handle.connect()
        opened_target.append(conn)
        return conn

    fixture_replication = mssql_handle.replication
    fixture_pg = pg_handle.connection
    result = sync_sqlserver_users(source_factory, target_factory)
    assert result.inserted == 4
    assert opened_source and opened_target
    pymssql = pytest.importorskip("pymssql")
    with pytest.raises(pymssql.Error):
        cursor = opened_source[0].cursor()
        cursor.execute("SELECT 1")
    assert opened_target[0].closed
    fixture_cursor = fixture_replication.cursor()
    fixture_cursor.execute("SELECT 1")
    assert fixture_cursor.fetchone() == (1,)
    fixture_cursor.close()
    with fixture_pg.cursor() as cur:
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)
    fixture_pg.rollback()


_HOLD_LOCK_SQL = "SELECT pg_advisory_xact_lock(%s, %s)"
_LOCK_KEYS = (84001, 1)
_SESSION_MODE_SQL = """
SELECT @@TRANCOUNT, isolation.transaction_isolation_level
FROM sys.dm_exec_sessions AS isolation
WHERE isolation.session_id = @@SPID
""".strip()
_PAYLOAD_SQL_MARK = "CONVERT(varbinary(max), email)"


class InducedPayloadFailure(RuntimeError):
    """Test-only failure after a real source payload fetch of at least one row."""


def _open_reader_with_settings(
    mssql_handle: MssqlHandle, *, autocommit: bool, isolation_sql: str
) -> Any:
    pymssql = pytest.importorskip("pymssql")
    conn = pymssql.connect(
        server="127.0.0.1",
        port=str(mssql_handle.port),
        user="tollipon_reader",
        password=mssql_handle.replication_password,
        database=mssql_handle.database,
        login_timeout=5,
        timeout=15,
        charset="UTF-8",
        autocommit=autocommit,
    )
    cursor = conn.cursor()
    cursor.execute(isolation_sql)
    cursor.close()
    return conn


def _session_mode(conn: Any) -> tuple[object, object]:
    cursor = conn.cursor()
    try:
        cursor.execute(_SESSION_MODE_SQL)
        row = cursor.fetchone()
    finally:
        cursor.close()
    assert row is not None
    return row[0], row[1]


class _ModeObservingCursor:
    def __init__(self, cursor: Any, owner: _ModeObservingConnection) -> None:
        self._cursor = cursor
        self._owner = owner
        self._saw_prepare = False

    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> Any:
        if "SET TRANSACTION ISOLATION LEVEL READ COMMITTED" in sql:
            self._saw_prepare = True
        if parameters is None:
            return self._cursor.execute(sql)
        return self._cursor.execute(sql, parameters)

    def fetchall(self) -> Any:
        return self._cursor.fetchall()

    def fetchone(self) -> Any:
        return self._cursor.fetchone()

    def close(self) -> None:
        self._cursor.close()

    def __enter__(self) -> Self:
        self._cursor.__enter__()
        return self

    def __exit__(self, *args: object) -> object:
        result = self._cursor.__exit__(*args)
        if self._saw_prepare:
            self._owner.mode_after_prepare = _session_mode(self._owner._conn)
        return result


class _ModeObservingConnection:
    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.mode_after_prepare: tuple[object, object] | None = None
        self.closed_by_sync = False

    def autocommit(self, status: bool) -> Any:
        return self._conn.autocommit(status)

    def cursor(self) -> _ModeObservingCursor:
        return _ModeObservingCursor(self._conn.cursor(), self)

    def close(self) -> None:
        self.closed_by_sync = True
        self._conn.close()


def test_source_session_establishes_autocommit_read_committed(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    observed: list[_ModeObservingConnection] = []

    def source_factory() -> Any:
        raw = _open_reader_with_settings(
            mssql_handle,
            autocommit=False,
            isolation_sql="SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
        )
        initial = _session_mode(raw)
        assert int(initial[0]) >= 1
        assert int(initial[1]) == 1
        wrapped = _ModeObservingConnection(raw)
        observed.append(wrapped)
        return wrapped

    result = sync_sqlserver_users(source_factory, pg_handle.connect)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    assert observed
    assert observed[0].mode_after_prepare is not None
    trancount, isolation = observed[0].mode_after_prepare
    assert int(trancount) == 0
    assert int(isolation) == 2
    assert observed[0].closed_by_sync
    assert _reopen_target_rows(pg_handle) == _SEED_BY_ID


def test_overlapping_writer_is_rejected(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    holder = pg_handle.connect()
    try:
        with holder.cursor() as cur:
            cur.execute(_HOLD_LOCK_SQL, _LOCK_KEYS)
            held = cur.fetchone()
        assert held is not None
        with pytest.raises(TargetWriterBusy, match="public.\"user\" lock"):
            sync_sqlserver_users(source_factory, target_factory)
        assert _reopen_target_rows(pg_handle) is None
        holder.rollback()
    finally:
        holder.close()

    retry = sync_sqlserver_users(source_factory, target_factory)
    assert retry == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    assert _reopen_target_rows(pg_handle) == _SEED_BY_ID


class _PayloadFailCursor:
    def __init__(self, cursor: Any, owner: _PayloadFailConnection) -> None:
        self._cursor = cursor
        self._owner = owner
        self._sql = ""

    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> Any:
        self._sql = sql
        if parameters is None:
            return self._cursor.execute(sql)
        return self._cursor.execute(sql, parameters)

    def fetchall(self) -> Any:
        rows = self._cursor.fetchall()
        if _PAYLOAD_SQL_MARK in self._sql:
            assert rows, "payload fetch must read at least one source row"
            self._owner.fetched_payload_rows = len(rows)
            raise InducedPayloadFailure(
                "induced payload fetch failure after reading source rows"
            )
        return rows

    def fetchone(self) -> Any:
        return self._cursor.fetchone()

    def close(self) -> None:
        self._cursor.close()

    def __enter__(self) -> Self:
        self._cursor.__enter__()
        return self

    def __exit__(self, *args: object) -> object:
        return self._cursor.__exit__(*args)


class _PayloadFailConnection:
    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.fetched_payload_rows = 0
        self.closed_by_sync = False

    def autocommit(self, status: bool) -> Any:
        return self._conn.autocommit(status)

    def cursor(self) -> _PayloadFailCursor:
        return _PayloadFailCursor(self._conn.cursor(), self)

    def close(self) -> None:
        self.closed_by_sync = True
        self._conn.close()


def test_payload_fetch_failure_after_source_row_leaves_target(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    opened: list[_PayloadFailConnection] = []

    def failing_source() -> Any:
        wrapped = _PayloadFailConnection(mssql_handle.connect_replication())
        opened.append(wrapped)
        return wrapped

    with pytest.raises(
        InducedPayloadFailure,
        match="induced payload fetch failure after reading source rows",
    ):
        sync_sqlserver_users(failing_source, pg_handle.connect)

    assert opened and opened[0].fetched_payload_rows >= 1
    assert opened[0].closed_by_sync
    assert _reopen_target_rows(pg_handle) is None
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _SEED_BY_ID
    )

    first = sync_sqlserver_users(
        mssql_handle.connect_replication, pg_handle.connect
    )
    assert first.inserted == 4
    snapshot = _reopen_target_rows(pg_handle)
    assert snapshot == _SEED_BY_ID

    mutation = mssql_handle.connect_mutation()
    try:
        mutate(mutation)
    finally:
        mutation.close()

    opened.clear()
    with pytest.raises(InducedPayloadFailure):
        sync_sqlserver_users(failing_source, pg_handle.connect)
    assert opened and opened[0].fetched_payload_rows >= 1
    assert opened[0].closed_by_sync
    assert _reopen_target_rows(pg_handle) == snapshot
    assert (
        _logical_source_rows(_independent_source_rows(mssql_handle))
        == _AFTER_CHANGE_BY_ID
    )

    retry = sync_sqlserver_users(
        mssql_handle.connect_replication, pg_handle.connect
    )
    assert retry == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    assert _reopen_target_rows(pg_handle) == _AFTER_CHANGE_BY_ID


def test_unpaired_utf16_surrogate_fails_closed(
    mssql_handle: MssqlHandle, pg_handle: PostgresHandle
) -> None:
    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()
    first = sync_sqlserver_users(source_factory, target_factory)
    assert first.inserted == 4
    snapshot = _reopen_target_rows(pg_handle)
    assert snapshot == _SEED_BY_ID

    mutation = mssql_handle.connect_mutation()
    try:
        cursor = mutation.cursor()
        cursor.execute(
            "UPDATE dbo.[user] SET display_name = NCHAR(0xD800) WHERE id = %s",
            (42,),
        )
        cursor.close()
        cursor = mutation.cursor()
        cursor.execute(
            """
            SELECT CONVERT(varbinary(max), display_name)
            FROM dbo.[user]
            WHERE id = %s
            """,
            (42,),
        )
        raw = cursor.fetchone()
        cursor.close()
    finally:
        mutation.close()
    assert raw is not None
    assert bytes(raw[0]) == b"\x00\xd8"

    pymssql = pytest.importorskip("pymssql")
    with pytest.raises((UnsupportedSourceValue, pymssql.Error, UnicodeError)):
        sync_sqlserver_users(source_factory, target_factory)

    assert _reopen_target_rows(pg_handle) == snapshot
    mutation = mssql_handle.connect_mutation()
    try:
        cursor = mutation.cursor()
        cursor.execute(
            """
            SELECT CONVERT(varbinary(max), display_name)
            FROM dbo.[user]
            WHERE id = %s
            """,
            (42,),
        )
        still_raw = cursor.fetchone()
        cursor.close()
    finally:
        mutation.close()
    assert still_raw is not None
    assert bytes(still_raw[0]) == b"\x00\xd8"


_ALTER_EMAIL_SQL = (
    'ALTER TABLE public."user" ALTER COLUMN email TYPE VARCHAR'
)


def test_relation_lock_blocks_alter_and_next_run_rejects_schema(
    mssql_handle: MssqlHandle,
    pg_handle: PostgresHandle,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tollipon import sqlserver_users

    source_factory, target_factory = _factories(mssql_handle, pg_handle)
    mutation = mssql_handle.connect_mutation()
    try:
        seed(mutation)
    finally:
        mutation.close()

    first = sync_sqlserver_users(source_factory, target_factory)
    assert first.inserted == 4
    snapshot = _reopen_target_rows(pg_handle)
    assert snapshot == _SEED_BY_ID

    hold = threading.Event()
    release = threading.Event()
    real_writer = sqlserver_users._write_sqlserver_user_rows

    def pausing_writer(
        conn: psycopg.Connection,
        inserts: list[UserRow],
        updates: list[UserRow],
    ) -> None:
        hold.set()
        assert release.wait(15)
        real_writer(conn, inserts, updates)

    monkeypatch.setattr(
        sqlserver_users, "_write_sqlserver_user_rows", pausing_writer
    )

    errors: list[BaseException] = []

    def run_sync() -> None:
        try:
            sync_sqlserver_users(source_factory, target_factory)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    worker = threading.Thread(target=run_sync)
    worker.start()
    assert hold.wait(15)

    alter = pg_handle.connect()
    try:
        with alter.cursor() as cur:
            cur.execute("SET lock_timeout = '500ms'")
            with pytest.raises(psycopg.errors.LockNotAvailable):
                cur.execute(_ALTER_EMAIL_SQL)
        alter.rollback()
    finally:
        alter.close()

    release.set()
    worker.join(15)
    assert not worker.is_alive()
    assert errors == []
    assert _reopen_target_rows(pg_handle) == snapshot

    monkeypatch.undo()
    alter = pg_handle.connect()
    try:
        with alter.cursor() as cur:
            cur.execute(_ALTER_EMAIL_SQL)
        alter.commit()
    finally:
        alter.close()

    with pytest.raises(IncompatibleSchema, match="PostgreSQL"):
        sync_sqlserver_users(source_factory, target_factory)
    assert _reopen_target_rows(pg_handle) == snapshot
