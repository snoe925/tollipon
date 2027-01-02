"""Writer-boundary spy: actual row writes, replay no-ops, and destination-only keys."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import psycopg
import pytest

import tollipon.users as users_mod
from tests.integration.user_cases import AFTER_CHANGE, SEED, mutate, seed
from tollipon.users import SyncResult, sync_users

pytestmark = pytest.mark.integration

_SEED_BY_ID: tuple[tuple[int, str, str | None, bool], ...] = tuple(
    sorted(SEED, key=lambda row: row[0])
)
_AFTER_CHANGE_BY_ID: tuple[tuple[int, str, str | None, bool], ...] = AFTER_CHANGE
# Source scan is numeric key order, so first-apply inserts follow that order.
_SEED_IDS_BY_KEY: tuple[int, ...] = tuple(row[0] for row in _SEED_BY_ID)
_ADA: tuple[int, str, str | None, bool] = (
    42,
    "ada@example.test",
    "Ada O'Neil",
    True,
)
_SAME_DATA_REWRITE_SQL = (
    'CREATE OR REPLACE TABLE "user" AS '
    'SELECT id, email, display_name, active FROM "user"'
)

# Independent baseline SQL. These literals are the test oracle, not production constants.
_BASELINE_CREATE_SQL = """
CREATE TABLE IF NOT EXISTS "user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()
_BASELINE_SELECT_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)
_BASELINE_INSERT_SQL = (
    'INSERT INTO "user" (id, email, display_name, active) VALUES (?, ?, ?, ?)'
)
_BASELINE_UPDATE_SQL = (
    'UPDATE "user" SET email = ?, display_name = ?, active = ? WHERE id = ?'
)


def _normalize_sql(sql: str) -> str:
    return " ".join(sql.split())


_ALLOWED_NON_MUTATING_SQL = frozenset(
    {
        _normalize_sql("""
SELECT 1 FROM duckdb_tables()
WHERE database_name = current_database() AND lower(schema_name) = 'tollipon'
AND lower(table_name) IN ('target_bindings', 'source_ranges', 'history_binding', 'history_dates', 'event_binding',
                      'change_binding', 'change_dates')
LIMIT 1
        """),
        _normalize_sql(_BASELINE_CREATE_SQL),
        _normalize_sql(_BASELINE_SELECT_SQL),
    }
)
_ALLOWED_ROW_WRITE_SQL = frozenset(
    {
        _normalize_sql(_BASELINE_INSERT_SQL),
        _normalize_sql(_BASELINE_UPDATE_SQL),
    }
)
_ALLOWED_CONNECTION_METHODS = frozenset({"begin", "commit", "rollback", "close"})


def _reopen_target_rows(path: Path) -> tuple[tuple[object, ...], ...]:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        fetched = conn.execute(
            'SELECT id, email, display_name, active FROM "user" ORDER BY id'
        ).fetchall()
    finally:
        conn.close()
    return tuple(tuple(row) for row in fetched)


def _assert_typed_rows(rows: tuple[tuple[object, ...], ...]) -> None:
    for row in rows:
        assert len(row) == 4
        assert type(row[0]) is int
        assert type(row[1]) is str
        assert row[2] is None or type(row[2]) is str
        assert type(row[3]) is bool


def _delete_source_user(conn: psycopg.Connection, user_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute('DELETE FROM public."user" WHERE id = %s', (user_id,))
    conn.commit()


def _written_ids(statements: list[tuple[str, object]]) -> tuple[int, ...]:
    ids: list[int] = []
    for sql, params in statements:
        head = sql.lstrip().split(None, 1)[0].upper()
        assert isinstance(params, (tuple, list)), f"row write used unbound SQL: {sql!r}"
        if head == "INSERT":
            ids.append(int(params[0]))
        elif head == "UPDATE":
            ids.append(int(params[-1]))
        else:
            raise AssertionError(f"unexpected recorded write SQL: {sql!r}")
    return tuple(ids)


class UnexpectedDestinationMutation(AssertionError):
    """Raised when the destination spy sees SQL or an API outside the baseline."""


class _RecordingConnection:
    """Fail closed on unexpected destination mutation APIs and SQL."""

    def __init__(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        replay_guard: bool = False,
    ) -> None:
        self._conn = conn
        self.replay_guard = replay_guard
        self.row_writes: list[tuple[str, object]] = []
        self.unexpected_mutations: list[tuple[str, object]] = []
        self._result: object | None = None

    def execute(self, query: str, parameters: object = None) -> _RecordingConnection:
        normalized = _normalize_sql(query)
        if normalized in _ALLOWED_NON_MUTATING_SQL:
            self._result = (
                self._conn.execute(query)
                if parameters is None
                else self._conn.execute(query, parameters)
            )
            return self
        if self.replay_guard or normalized not in _ALLOWED_ROW_WRITE_SQL:
            self.unexpected_mutations.append((query, parameters))
            raise UnexpectedDestinationMutation(
                f"unexpected destination SQL during sync: {query!r}"
            )
        self.row_writes.append((query, parameters))
        self._result = (
            self._conn.execute(query)
            if parameters is None
            else self._conn.execute(query, parameters)
        )
        return self

    def fetchall(self) -> object:
        if self._result is None:
            raise UnexpectedDestinationMutation(
                "fetchall called before an allowed destination execute"
            )
        fetchall = getattr(self._result, "fetchall", None)
        if not callable(fetchall):
            raise UnexpectedDestinationMutation(
                "destination execute result does not expose fetchall"
            )
        return fetchall()

    def executemany(self, query: str, parameters: object = None) -> object:
        self.unexpected_mutations.append((query, parameters))
        raise UnexpectedDestinationMutation(
            f"unexpected destination executemany during sync: {query!r}"
        )

    def begin(self) -> _RecordingConnection:
        self._conn.begin()
        return self

    def commit(self) -> _RecordingConnection:
        self._conn.commit()
        return self

    def rollback(self) -> _RecordingConnection:
        self._conn.rollback()
        return self

    def close(self) -> object:
        return self._conn.close()

    def __getattr__(self, name: str) -> object:
        if name in _ALLOWED_CONNECTION_METHODS:
            return getattr(self._conn, name)
        raise UnexpectedDestinationMutation(
            f"unexpected destination connection API during sync: {name}"
        )


@dataclass
class _WriterCall:
    insert_ids: tuple[int, ...]
    update_ids: tuple[int, ...]
    executed_writes: tuple[tuple[str, object], ...]


@dataclass
class WriterSpy:
    """Delegate to the real writer and record IDs plus executed row writes."""

    real_writer: object
    calls: list[_WriterCall] = field(default_factory=list)
    connections: list[_RecordingConnection] = field(default_factory=list)
    replay_guard: bool = False

    def arm_replay_guard(self) -> None:
        """Reject every destination statement except the baseline read/DDL/txn set."""
        self.replay_guard = True

    def wrap_connect(self, real_connect: object):
        def connect(*args: object, **kwargs: object) -> _RecordingConnection:
            wrapped = _RecordingConnection(
                real_connect(*args, **kwargs),
                replay_guard=self.replay_guard,
            )
            self.connections.append(wrapped)
            return wrapped

        return connect

    def __call__(
        self,
        conn: duckdb.DuckDBPyConnection,
        inserts: list[users_mod.UserRow],
        updates: list[users_mod.UserRow],
    ) -> None:
        before = 0
        recording = conn if isinstance(conn, _RecordingConnection) else None
        if recording is not None:
            before = len(recording.row_writes)
        self.real_writer(conn, inserts, updates)
        executed: tuple[tuple[str, object], ...] = ()
        if recording is not None:
            executed = tuple(recording.row_writes[before:])
        self.calls.append(
            _WriterCall(
                insert_ids=tuple(row[0] for row in inserts),
                update_ids=tuple(row[0] for row in updates),
                executed_writes=executed,
            )
        )

    def last(self) -> _WriterCall:
        assert self.calls, "sync_users did not call the writer"
        return self.calls[-1]

    def destination_writes(self) -> list[tuple[str, object]]:
        writes: list[tuple[str, object]] = []
        for conn in self.connections:
            writes.extend(conn.row_writes)
        return writes

    def unexpected_mutations(self) -> list[tuple[str, object]]:
        mutations: list[tuple[str, object]] = []
        for conn in self.connections:
            mutations.extend(conn.unexpected_mutations)
        return mutations


@pytest.fixture
def writer_spy(monkeypatch: pytest.MonkeyPatch) -> Iterator[WriterSpy]:
    spy = WriterSpy(real_writer=users_mod._write_user_rows)
    monkeypatch.setattr(users_mod, "_write_user_rows", spy)
    monkeypatch.setattr(users_mod.duckdb, "connect", spy.wrap_connect(duckdb.connect))
    yield spy


def test_writer_records_inserted_ids_on_initial_sync(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=4, updated=0, unchanged=0, destination_only=0
    )
    call = writer_spy.last()
    assert call.insert_ids == _SEED_IDS_BY_KEY
    assert call.update_ids == ()
    assert _written_ids(list(call.executed_writes)) == _SEED_IDS_BY_KEY
    assert all(
        sql.lstrip().upper().startswith("INSERT")
        for sql, _ in call.executed_writes
    )
    assert writer_spy.unexpected_mutations() == []
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _SEED_BY_ID


def test_writer_records_inserted_and_updated_ids_on_mutation(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    sync_users(pg_source, target)

    mutate(pg_source)
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=1, updated=1, unchanged=3, destination_only=0
    )
    call = writer_spy.last()
    assert call.insert_ids == (9,)
    assert call.update_ids == (-7,)
    written = _written_ids(list(call.executed_writes))
    assert written == (9, -7)
    heads = [sql.lstrip().split(None, 1)[0].upper() for sql, _ in call.executed_writes]
    assert heads == ["INSERT", "UPDATE"]
    assert writer_spy.unexpected_mutations() == []
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == _AFTER_CHANGE_BY_ID


def test_unchanged_replay_executes_zero_row_writes(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    sync_users(pg_source, target)
    mutate(pg_source)
    sync_users(pg_source, target)
    writes_before_replay = list(writer_spy.destination_writes())
    snapshot = _reopen_target_rows(target)
    assert snapshot == _AFTER_CHANGE_BY_ID

    writer_spy.arm_replay_guard()
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    call = writer_spy.last()
    assert call.insert_ids == ()
    assert call.update_ids == ()
    assert call.executed_writes == ()
    assert writer_spy.destination_writes() == writes_before_replay
    assert writer_spy.unexpected_mutations() == []
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == snapshot


def test_destination_only_key_remains_untouched(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    sync_users(pg_source, target)
    mutate(pg_source)
    sync_users(pg_source, target)
    snapshot = _reopen_target_rows(target)
    assert snapshot == _AFTER_CHANGE_BY_ID

    _delete_source_user(pg_source, 42)
    writes_before_drift = list(writer_spy.destination_writes())
    writer_spy.arm_replay_guard()
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=1
    )
    call = writer_spy.last()
    assert call.insert_ids == ()
    assert call.update_ids == ()
    assert call.executed_writes == ()
    assert writer_spy.destination_writes() == writes_before_drift
    assert writer_spy.unexpected_mutations() == []
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == snapshot
    assert next(row for row in rows if row[0] == 42) == _ADA

    replay = sync_users(pg_source, target)
    assert replay == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=1
    )
    replay_call = writer_spy.last()
    assert replay_call.insert_ids == ()
    assert replay_call.update_ids == ()
    assert replay_call.executed_writes == ()
    replay_rows = _reopen_target_rows(target)
    _assert_typed_rows(replay_rows)
    assert replay_rows == snapshot
    assert next(row for row in replay_rows if row[0] == 42) == _ADA


def test_spy_rejects_same_data_table_rewrite_on_replay(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A same-data CREATE OR REPLACE rewrite must fail even if counts stay zero."""
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    sync_users(pg_source, target)
    mutate(pg_source)
    sync_users(pg_source, target)
    snapshot = _reopen_target_rows(target)
    assert snapshot == _AFTER_CHANGE_BY_ID

    writer_spy.arm_replay_guard()

    def rewriting_writer(
        conn: duckdb.DuckDBPyConnection,
        inserts: list[users_mod.UserRow],
        updates: list[users_mod.UserRow],
    ) -> None:
        conn.execute(_SAME_DATA_REWRITE_SQL)
        writer_spy(conn, inserts, updates)

    monkeypatch.setattr(users_mod, "_write_user_rows", rewriting_writer)

    with pytest.raises(
        UnexpectedDestinationMutation, match="CREATE OR REPLACE TABLE"
    ):
        sync_users(pg_source, target)

    assert writer_spy.unexpected_mutations() == [(_SAME_DATA_REWRITE_SQL, None)]
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == snapshot


def test_spy_rejects_chained_execute_rewrite_on_replay(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    writer_spy: WriterSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chaining execute(allowed).execute(rewrite) must not escape the proxy."""
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    sync_users(pg_source, target)
    mutate(pg_source)
    sync_users(pg_source, target)
    snapshot = _reopen_target_rows(target)
    assert snapshot == _AFTER_CHANGE_BY_ID

    writer_spy.arm_replay_guard()

    def chained_rewrite_writer(
        conn: duckdb.DuckDBPyConnection,
        inserts: list[users_mod.UserRow],
        updates: list[users_mod.UserRow],
    ) -> None:
        conn.execute(_BASELINE_SELECT_SQL).execute(_SAME_DATA_REWRITE_SQL)
        writer_spy(conn, inserts, updates)

    monkeypatch.setattr(users_mod, "_write_user_rows", chained_rewrite_writer)

    with pytest.raises(
        UnexpectedDestinationMutation, match="CREATE OR REPLACE TABLE"
    ):
        sync_users(pg_source, target)

    assert writer_spy.unexpected_mutations() == [(_SAME_DATA_REWRITE_SQL, None)]
    rows = _reopen_target_rows(target)
    _assert_typed_rows(rows)
    assert rows == snapshot
