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


def _is_row_write(sql: str) -> bool:
    head = sql.lstrip().split(None, 1)[0].upper()
    return head in {"INSERT", "UPDATE", "DELETE"}


def _written_ids(statements: list[tuple[str, object]]) -> tuple[int, ...]:
    ids: list[int] = []
    for sql, params in statements:
        head = sql.lstrip().split(None, 1)[0].upper()
        assert isinstance(params, (tuple, list)), f"row write used unbound SQL: {sql!r}"
        if head == "INSERT":
            ids.append(int(params[0]))
        elif head == "UPDATE":
            ids.append(int(params[-1]))
        elif head == "DELETE":
            ids.append(int(params[0] if params else -1))
    return tuple(ids)


class _RecordingConnection:
    """Forward DuckDB calls and record destination INSERT/UPDATE/DELETE."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self.row_writes: list[tuple[str, object]] = []

    def execute(self, query: str, parameters: object = None) -> object:
        if _is_row_write(query):
            self.row_writes.append((query, parameters))
        if parameters is None:
            return self._conn.execute(query)
        return self._conn.execute(query, parameters)

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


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

    def wrap_connect(self, real_connect: object):
        def connect(*args: object, **kwargs: object) -> _RecordingConnection:
            wrapped = _RecordingConnection(real_connect(*args, **kwargs))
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

    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=5, destination_only=0
    )
    call = writer_spy.last()
    assert call.insert_ids == ()
    assert call.update_ids == ()
    assert call.executed_writes == ()
    assert writer_spy.destination_writes() == writes_before_replay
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
    result = sync_users(pg_source, target)
    assert result == SyncResult(
        inserted=0, updated=0, unchanged=4, destination_only=1
    )
    call = writer_spy.last()
    assert call.insert_ids == ()
    assert call.update_ids == ()
    assert call.executed_writes == ()
    assert writer_spy.destination_writes() == writes_before_drift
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
