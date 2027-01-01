"""Incremental user-range apply against PostgreSQL and file-backed DuckDB."""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import threading
from collections.abc import Iterator
from pathlib import Path

import duckdb
import psycopg
import pytest
from psycopg.pq import TransactionStatus

import tollipon.users as users_mod
from tests.integration.user_cases import AFTER_CHANGE, SEED, mutate, seed
from tollipon.checkpoints import canonical_source_table
from tollipon.postgres_user_ranges import SOURCE_TABLE, PostgresUserRangeReader
from tollipon.users import (
    AmbiguousTargetPath,
    DestinationWriterBusy,
    IdleSourceRequired,
    IncompleteSummaryError,
    InvalidSyncIdentity,
    PayloadMismatchError,
    RangeSyncResult,
    SyncResult,
    UnsupportedSchemaError,
    derive_scope_version,
    sync_user_ranges,
    sync_users,
)

pytestmark = pytest.mark.integration

UserRow = tuple[int, str, str | None, bool]

_JOB = "users-replica"
_SOURCE_ID = "fixture-postgres-users"
_OTHER_SOURCE_ID = "other-logical-source"
_SEED_BY_ID: tuple[UserRow, ...] = tuple(sorted(SEED, key=lambda row: row[0]))
_AFTER_CHANGE_BY_ID: tuple[UserRow, ...] = AFTER_CHANGE
_AFTER_REMOVE_42: tuple[UserRow, ...] = _AFTER_CHANGE_BY_ID
_LIN: UserRow = (-7, "lin@example.test", None, False)
_ADA: UserRow = (42, "ada@example.test", "Ada O'Neil", True)

_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)
_SELECT_SOURCE_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)
_SELECT_RANGES_SQL = """
SELECT range_id, source_count, octet_length(source_sha256)
FROM tollipon.source_ranges
ORDER BY range_id
"""
_SELECT_BINDING_SQL = """
SELECT job_id, source_table, scope_version
FROM tollipon.target_bindings
"""


def _sync(
    source: psycopg.Connection,
    target: Path,
    *,
    job_id: str = _JOB,
    source_id: str = _SOURCE_ID,
) -> RangeSyncResult:
    return sync_user_ranges(source, target, job_id=job_id, source_id=source_id)


def _reopen_target_rows(path: Path) -> tuple[UserRow, ...]:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
    finally:
        conn.close()
    rows = tuple(
        (int(row[0]), str(row[1]), row[2], bool(row[3])) for row in fetched
    )
    for row in rows:
        assert type(row[0]) is int
        assert type(row[1]) is str
        assert row[2] is None or type(row[2]) is str
        assert type(row[3]) is bool
    return rows


def _source_rows(conn: psycopg.Connection) -> tuple[UserRow, ...]:
    with conn.cursor() as cur:
        cur.execute(_SELECT_SOURCE_SQL)
        fetched = cur.fetchall()
    conn.rollback()
    return tuple(
        (int(row[0]), str(row[1]), row[2], bool(row[3])) for row in fetched
    )


def _checkpoint_state(
    path: Path,
) -> tuple[tuple[object, ...] | None, tuple[tuple[object, ...], ...]]:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        binding_rows = conn.execute(_SELECT_BINDING_SQL).fetchall()
        range_rows = conn.execute(_SELECT_RANGES_SQL).fetchall()
    finally:
        conn.close()
    binding = tuple(binding_rows[0]) if binding_rows else None
    ranges = tuple(tuple(row) for row in range_rows)
    return binding, ranges


def _range_ids(path: Path) -> tuple[int, ...]:
    _binding, ranges = _checkpoint_state(path)
    return tuple(int(row[0]) for row in ranges)


def _delete_source_user(conn: psycopg.Connection, user_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute('DELETE FROM public."user" WHERE id = %s', (user_id,))
    conn.commit()


def _insert_source_user(conn: psycopg.Connection, row: UserRow) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public."user" (id, email, display_name, active)
            VALUES (%s, %s, %s, %s)
            """,
            row,
        )
    conn.commit()


def _assert_idle(conn: psycopg.Connection) -> None:
    assert conn.info.transaction_status == TransactionStatus.IDLE


def _second_connection(source: psycopg.Connection) -> psycopg.Connection:
    info = source.info
    password = info.password
    if not password:
        raise AssertionError("fixture connection did not expose a password")
    return psycopg.connect(
        host=info.host,
        port=info.port,
        user=info.user,
        password=password,
        dbname=info.dbname,
        connect_timeout=2,
    )


def _user_table_scans(statements: list[str]) -> list[str]:
    scans: list[str] = []
    for sql in statements:
        normalized = " ".join(sql.split()).lower()
        if normalized.startswith("select") and 'from "user"' in normalized:
            scans.append(sql)
    return scans


def _data_writes(statements: list[str]) -> list[str]:
    writes: list[str] = []
    for sql in statements:
        head = sql.lstrip().split(None, 1)[0].upper()
        normalized = " ".join(sql.split()).lower()
        if head in {"INSERT", "UPDATE", "DELETE"} and (
            'into "user"' in normalized
            or 'update "user"' in normalized
            or 'from "user"' in normalized
        ):
            writes.append(sql)
    return writes


def _checkpoint_writes(statements: list[str]) -> list[str]:
    writes: list[str] = []
    for sql in statements:
        head = sql.lstrip().split(None, 1)[0].upper()
        normalized = " ".join(sql.split()).lower()
        if head in {"INSERT", "UPDATE", "DELETE"} and (
            "source_ranges" in normalized or "target_bindings" in normalized
        ):
            writes.append(sql)
    return writes


class _DestinationSpy:
    """Record destination SQL issued by incremental apply."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.payload_fetches: list[int] = []
        self.summary_calls = 0
        self.snapshot_opens = 0
        self.connects = 0

    def wrap_connect(self, real_connect: object):
        spy = self

        class _Conn:
            def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
                self._conn = conn

            def execute(
                self, query: str, parameters: object = None
            ) -> object:
                spy.statements.append(query)
                if parameters is None:
                    return self._conn.execute(query)
                return self._conn.execute(query, parameters)

            def begin(self) -> object:
                return self._conn.begin()

            def commit(self) -> object:
                return self._conn.commit()

            def rollback(self) -> object:
                return self._conn.rollback()

            def close(self) -> object:
                return self._conn.close()

            def __getattr__(self, name: str) -> object:
                return getattr(self._conn, name)

        def connect(*args: object, **kwargs: object) -> _Conn:
            spy.connects += 1
            return _Conn(real_connect(*args, **kwargs))

        return connect

    def user_table_scans(self) -> list[str]:
        scans: list[str] = []
        for sql in self.statements:
            normalized = " ".join(sql.split()).lower()
            if normalized.startswith("select") and 'from "user"' in normalized:
                scans.append(sql)
        return scans

    def data_writes(self) -> list[str]:
        writes: list[str] = []
        for sql in self.statements:
            head = sql.lstrip().split(None, 1)[0].upper()
            normalized = " ".join(sql.split()).lower()
            if head in {"INSERT", "UPDATE", "DELETE"} and (
                'into "user"' in normalized
                or 'update "user"' in normalized
                or 'from "user"' in normalized
            ):
                writes.append(sql)
        return writes

    def checkpoint_writes(self) -> list[str]:
        writes: list[str] = []
        for sql in self.statements:
            head = sql.lstrip().split(None, 1)[0].upper()
            normalized = " ".join(sql.split()).lower()
            if head in {"INSERT", "UPDATE", "DELETE"} and (
                "source_ranges" in normalized or "target_bindings" in normalized
            ):
                writes.append(sql)
        return writes

    def mark(self) -> int:
        return len(self.statements)

    def statements_since(self, mark: int) -> list[str]:
        return self.statements[mark:]


@pytest.fixture
def dest_spy(monkeypatch: pytest.MonkeyPatch) -> Iterator[_DestinationSpy]:
    spy = _DestinationSpy()
    real_fetch = PostgresUserRangeReader.fetch_range
    real_summaries = PostgresUserRangeReader.summaries
    real_open = PostgresUserRangeReader.open

    def fetch_range(
        self: PostgresUserRangeReader, range_id: int
    ) -> tuple[UserRow, ...]:
        spy.payload_fetches.append(range_id)
        return real_fetch(self, range_id)

    def summaries(self: PostgresUserRangeReader):
        spy.summary_calls += 1
        return real_summaries(self)

    def open_reader(self: PostgresUserRangeReader) -> None:
        spy.snapshot_opens += 1
        return real_open(self)

    monkeypatch.setattr(users_mod.duckdb, "connect", spy.wrap_connect(duckdb.connect))
    monkeypatch.setattr(PostgresUserRangeReader, "fetch_range", fetch_range)
    monkeypatch.setattr(PostgresUserRangeReader, "summaries", summaries)
    monkeypatch.setattr(PostgresUserRangeReader, "open", open_reader)
    yield spy


def test_checkpoint_example_counts_including_empty_and_restore(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    dest_spy: _DestinationSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)

    seed_result = _sync(pg_source, target)
    assert seed_result == RangeSyncResult(0, 3, 0, 4)
    assert dest_spy.payload_fetches == [-1, 0, 900719925474]
    assert dest_spy.summary_calls == 1
    assert _reopen_target_rows(target) == _SEED_BY_ID
    assert _range_ids(target) == (-1, 0, 900719925474)
    _assert_idle(pg_source)

    dest_spy.payload_fetches.clear()
    replay_mark = dest_spy.mark()
    replay = _sync(pg_source, target)
    replay_sql = dest_spy.statements_since(replay_mark)
    assert replay == RangeSyncResult(3, 0, 0, 0)
    assert dest_spy.payload_fetches == []
    assert _user_table_scans(replay_sql) == []
    assert _data_writes(replay_sql) == []
    assert _checkpoint_writes(replay_sql) == []
    assert _reopen_target_rows(target) == _SEED_BY_ID

    mutate(pg_source)
    dest_spy.payload_fetches.clear()
    changed = _sync(pg_source, target)
    assert changed == RangeSyncResult(1, 2, 0, 4)
    assert dest_spy.payload_fetches == [-1, 0]
    assert _reopen_target_rows(target) == _AFTER_CHANGE_BY_ID
    assert len(_reopen_target_rows(target)) == 5

    dest_spy.payload_fetches.clear()
    replay_mark = dest_spy.mark()
    replay_changed = _sync(pg_source, target)
    replay_sql = dest_spy.statements_since(replay_mark)
    assert replay_changed == RangeSyncResult(3, 0, 0, 0)
    assert dest_spy.payload_fetches == []
    assert _user_table_scans(replay_sql) == []
    assert _data_writes(replay_sql) == []
    assert _checkpoint_writes(replay_sql) == []
    assert _reopen_target_rows(target) == _AFTER_CHANGE_BY_ID

    _delete_source_user(pg_source, 42)
    dest_spy.payload_fetches.clear()
    removed = _sync(pg_source, target)
    assert removed == RangeSyncResult(2, 1, 0, 2)
    assert dest_spy.payload_fetches == [0]
    rows = _reopen_target_rows(target)
    assert rows == _AFTER_REMOVE_42
    assert next(row for row in rows if row[0] == 42) == _ADA
    assert len(rows) == 5

    _delete_source_user(pg_source, -7)
    dest_spy.payload_fetches.clear()
    emptied = _sync(pg_source, target)
    assert emptied == RangeSyncResult(2, 0, 1, 0)
    assert dest_spy.payload_fetches == []
    rows = _reopen_target_rows(target)
    assert rows == _AFTER_REMOVE_42
    assert next(row for row in rows if row[0] == -7) == (
        -7,
        "lin@example.test",
        "",
        True,
    )
    assert _range_ids(target) == (0, 900719925474)
    assert len(rows) == 5

    _insert_source_user(pg_source, _LIN)
    dest_spy.payload_fetches.clear()
    restored = _sync(pg_source, target)
    assert restored == RangeSyncResult(2, 1, 0, 1)
    assert dest_spy.payload_fetches == [-1]
    rows = _reopen_target_rows(target)
    assert next(row for row in rows if row[0] == -7) == _LIN
    assert _range_ids(target) == (-1, 0, 900719925474)
    _assert_idle(pg_source)


def test_replay_does_not_hash_destination(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    _sync(pg_source, target)

    def _forbidden_sha256(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("incremental replay must not hash destination rows")

    monkeypatch.setattr(hashlib, "sha256", _forbidden_sha256)
    replay = _sync(pg_source, target)
    assert replay == RangeSyncResult(3, 0, 0, 0)
    source = Path(users_mod.__file__).read_text(encoding="utf-8")
    assert "hashlib" not in source


def test_second_fresh_destination_bootstraps_independently(
    pg_source: psycopg.Connection, tmp_path: Path, dest_spy: _DestinationSpy
) -> None:
    first = tmp_path / "replica-a.duckdb"
    second = tmp_path / "replica-b.duckdb"
    baseline = tmp_path / "replica-full.duckdb"
    seed(pg_source)

    full = sync_users(pg_source, baseline)
    assert full == SyncResult(4, 0, 0, 0)
    dest_spy.payload_fetches.clear()
    first_mark = dest_spy.mark()
    first_summaries_before = dest_spy.summary_calls
    first_result = _sync(pg_source, first)
    assert first_result == RangeSyncResult(0, 3, 0, 4)
    first_fetches = list(dest_spy.payload_fetches)
    first_writes = _data_writes(dest_spy.statements_since(first_mark))
    summary_rows = dest_spy.summary_calls - first_summaries_before

    dest_spy.payload_fetches.clear()
    second_result = _sync(pg_source, second)
    assert second_result == RangeSyncResult(0, 3, 0, 4)
    assert dest_spy.payload_fetches == [-1, 0, 900719925474]
    assert _reopen_target_rows(first) == _SEED_BY_ID
    assert _reopen_target_rows(second) == _SEED_BY_ID
    assert _range_ids(first) == _range_ids(second) == (-1, 0, 900719925474)

    # Baseline full scan writes 4 rows; incremental bootstrap reports 3
    # summary rows, 4 payload rows and 4 destination upserts. A source scan
    # may remain for summaries.
    assert first_fetches == [-1, 0, 900719925474]
    assert len(first_writes) == 4
    assert summary_rows == 1
    assert first_result.rows_fetched == 4
    assert full.inserted == 4


def test_payload_count_mismatch_saves_no_progress_for_failed_range(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    real_fetch = PostgresUserRangeReader.fetch_range

    def short_fetch(
        self: PostgresUserRangeReader, range_id: int
    ) -> tuple[UserRow, ...]:
        rows = real_fetch(self, range_id)
        if range_id == 0:
            return rows[:1]
        return rows

    monkeypatch.setattr(PostgresUserRangeReader, "fetch_range", short_fetch)
    with pytest.raises(PayloadMismatchError, match="payload count"):
        _sync(pg_source, target)
    _assert_idle(pg_source)
    assert target.exists()
    _binding, ranges = _checkpoint_state(target)
    assert _binding is not None
    assert 0 not in {int(row[0]) for row in ranges}
    rows = _reopen_target_rows(target)
    assert all(row[0] not in {0, 42} for row in rows)

    monkeypatch.setattr(PostgresUserRangeReader, "fetch_range", real_fetch)
    retry = _sync(pg_source, target)
    assert retry == RangeSyncResult(1, 2, 0, 3)
    assert _reopen_target_rows(target) == _SEED_BY_ID
    assert _range_ids(target) == (-1, 0, 900719925474)


def test_payload_bounds_mismatch_saves_no_progress(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    real_fetch = PostgresUserRangeReader.fetch_range

    def shifted_fetch(
        self: PostgresUserRangeReader, range_id: int
    ) -> tuple[UserRow, ...]:
        rows = real_fetch(self, range_id)
        if range_id == -1:
            return ((42, "ada@example.test", "Ada O'Neil", True),)
        return rows

    monkeypatch.setattr(PostgresUserRangeReader, "fetch_range", shifted_fetch)
    with pytest.raises(PayloadMismatchError, match="outside range"):
        _sync(pg_source, target)
    _binding, ranges = _checkpoint_state(target)
    assert ranges == ()
    assert _reopen_target_rows(target) == ()


def test_incomplete_summary_enumeration_fails_closed(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    real_summaries = PostgresUserRangeReader.summaries

    def truncated(self: PostgresUserRangeReader):
        summaries = real_summaries(self)
        return summaries[:-1]

    monkeypatch.setattr(PostgresUserRangeReader, "summaries", truncated)
    with pytest.raises(IncompleteSummaryError, match="incomplete"):
        _sync(pg_source, target)
    _assert_idle(pg_source)
    _binding, ranges = _checkpoint_state(target)
    assert ranges == ()
    assert _reopen_target_rows(target) == ()


def test_source_id_change_rebootstraps_and_does_not_reuse_stale_progress(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    dest_spy: _DestinationSpy,
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    first = _sync(pg_source, target, source_id=_SOURCE_ID)
    assert first == RangeSyncResult(0, 3, 0, 4)
    first_binding, _first_ranges = _checkpoint_state(target)
    assert first_binding is not None
    first_scope = first_binding[2]

    dest_spy.payload_fetches.clear()
    switched = _sync(pg_source, target, source_id=_OTHER_SOURCE_ID)
    assert switched == RangeSyncResult(0, 3, 0, 4)
    assert dest_spy.payload_fetches == [-1, 0, 900719925474]
    switched_binding, switched_ranges = _checkpoint_state(target)
    assert switched_binding is not None
    assert switched_binding[2] != first_scope
    assert switched_binding[2] == derive_scope_version(
        source_id=_OTHER_SOURCE_ID, database="postgres"
    )
    assert tuple(int(row[0]) for row in switched_ranges) == (-1, 0, 900719925474)

    dest_spy.payload_fetches.clear()
    restored = _sync(pg_source, target, source_id=_SOURCE_ID)
    assert restored == RangeSyncResult(0, 3, 0, 4)
    assert dest_spy.payload_fetches == [-1, 0, 900719925474]
    restored_binding, _restored_ranges = _checkpoint_state(target)
    assert restored_binding is not None
    assert restored_binding[2] == first_scope
    assert _reopen_target_rows(target) == _SEED_BY_ID


def test_unsupported_schema_and_non_idle_source_fail_before_progress(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    with pg_source.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public."user" (id, email, display_name, active)
            VALUES (%s, %s, %s, %s)
            """,
            (99, "sentinel@example.test", "uncommitted", True),
        )
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    with pytest.raises(IdleSourceRequired, match="idle source connection"):
        _sync(pg_source, target)
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    assert not target.exists()
    pg_source.rollback()

    with pg_source.cursor() as cur:
        cur.execute('ALTER TABLE public."user" ADD COLUMN extra TEXT')
    pg_source.commit()
    with pytest.raises(UnsupportedSchemaError, match="source schema"):
        _sync(pg_source, target)
    assert not target.exists()
    _assert_idle(pg_source)

    with pg_source.cursor() as cur:
        cur.execute('ALTER TABLE public."user" DROP COLUMN extra')
    pg_source.commit()
    _sync(pg_source, target)
    snapshot = _reopen_target_rows(target)
    binding, ranges = _checkpoint_state(target)

    conn = duckdb.connect(str(target))
    try:
        conn.execute('ALTER TABLE "user" ADD COLUMN extra VARCHAR')
    finally:
        conn.close()
    with pytest.raises(UnsupportedSchemaError, match="destination schema"):
        _sync(pg_source, target)
    assert _reopen_target_rows_with_extra(target) == tuple(
        (*row, None) for row in snapshot
    )
    after_binding, after_ranges = _checkpoint_state(target)
    assert after_binding == binding
    assert after_ranges == ranges


def _reopen_target_rows_with_extra(
    path: Path,
) -> tuple[tuple[object, ...], ...]:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        fetched = conn.execute(
            'SELECT id, email, display_name, active, extra FROM "user" ORDER BY id'
        ).fetchall()
    finally:
        conn.close()
    return tuple(tuple(row) for row in fetched)


def test_missing_target_creates_fresh_state_atomically(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    assert not target.exists()
    result = _sync(pg_source, target)
    assert result == RangeSyncResult(0, 3, 0, 4)
    binding, ranges = _checkpoint_state(target)
    assert binding == (
        _JOB,
        canonical_source_table(SOURCE_TABLE),
        derive_scope_version(source_id=_SOURCE_ID, database="postgres"),
    )
    assert tuple(int(row[0]) for row in ranges) == (-1, 0, 900719925474)
    assert all(int(row[2]) == 32 for row in ranges)
    assert _reopen_target_rows(target) == _SEED_BY_ID


def test_missing_source_id_is_rejected(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    with pytest.raises(InvalidSyncIdentity, match="source_id"):
        sync_user_ranges(pg_source, target, job_id=_JOB, source_id="  ")
    with pytest.raises(InvalidSyncIdentity, match="non-secret"):
        sync_user_ranges(
            pg_source,
            target,
            job_id=_JOB,
            source_id="postgresql://user:password@localhost/db",
        )
    assert not target.exists()


def test_writer_ownership_precedes_snapshot_and_rejects_overlap(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    alias = tmp_path / "alias.duckdb"
    seed(pg_source)
    order: list[str] = []
    snapshot_opens = 0
    real_hold = users_mod._hold_destination_writer
    real_open = PostgresUserRangeReader.open

    def hold(path: Path):
        order.append("writer")
        return real_hold(path)

    def open_reader(self: PostgresUserRangeReader) -> None:
        nonlocal snapshot_opens
        snapshot_opens += 1
        order.append("snapshot")
        return real_open(self)

    monkeypatch.setattr(users_mod, "_hold_destination_writer", hold)
    monkeypatch.setattr(PostgresUserRangeReader, "open", open_reader)
    _sync(pg_source, target)
    assert order[:2] == ["writer", "snapshot"]

    started = threading.Event()
    release = threading.Event()
    real_summaries = PostgresUserRangeReader.summaries
    errors: list[BaseException] = []
    results: list[RangeSyncResult] = []

    def blocking_summaries(self: PostgresUserRangeReader):
        started.set()
        assert release.wait(timeout=10)
        return real_summaries(self)

    monkeypatch.setattr(PostgresUserRangeReader, "summaries", blocking_summaries)

    def owner() -> None:
        try:
            results.append(_sync(pg_source, target))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=owner)
    thread.start()
    assert started.wait(timeout=10)
    opens_before = snapshot_opens
    contender = _second_connection(pg_source)
    try:
        with pytest.raises(DestinationWriterBusy, match="exclusive writer"):
            _sync(contender, target)
        alias.symlink_to(target)
        with pytest.raises(DestinationWriterBusy, match="exclusive writer"):
            _sync(contender, alias)
        relative = Path(os.path.relpath(target))
        with pytest.raises(DestinationWriterBusy, match="exclusive writer"):
            _sync(contender, relative)
        assert snapshot_opens == opens_before
    finally:
        contender.close()
    release.set()
    thread.join(timeout=10)
    assert errors == []
    assert results == [RangeSyncResult(3, 0, 0, 0)]
    alias.unlink()

    hardlink = tmp_path / "hardlink.duckdb"
    os.link(target, hardlink)
    with pytest.raises(AmbiguousTargetPath, match="hardlink"):
        _sync(pg_source, target)
    hardlink.unlink()
    replay = _sync(pg_source, target)
    assert replay == RangeSyncResult(3, 0, 0, 0)


def test_cross_process_duckdb_lock_rejects_second_writer(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    _sync(pg_source, target)
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import duckdb, sys, time\n"
                f"conn = duckdb.connect({str(target)!r})\n"
                "sys.stdout.write('locked\\n')\n"
                "sys.stdout.flush()\n"
                "time.sleep(30)\n"
            ),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        assert holder.stdout.readline().strip() == "locked"
        with pytest.raises(DestinationWriterBusy, match="locked"):
            _sync(pg_source, target)
    finally:
        holder.kill()
        holder.wait(timeout=10)
    assert _reopen_target_rows(target) == _SEED_BY_ID
    replay = _sync(pg_source, target)
    assert replay == RangeSyncResult(3, 0, 0, 0)


def test_different_replica_files_remain_independent(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    first = tmp_path / "replica-a.duckdb"
    second = tmp_path / "replica-b.duckdb"
    seed(pg_source)
    other = _second_connection(pg_source)
    errors: list[BaseException] = []
    results: dict[str, RangeSyncResult] = {}

    def run(name: str, source: psycopg.Connection, path: Path) -> None:
        try:
            results[name] = _sync(source, path)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    try:
        threads = [
            threading.Thread(target=run, args=("a", pg_source, first)),
            threading.Thread(target=run, args=("b", other, second)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert errors == []
        assert results["a"] == RangeSyncResult(0, 3, 0, 4)
        assert results["b"] == RangeSyncResult(0, 3, 0, 4)
        assert _reopen_target_rows(first) == _SEED_BY_ID
        assert _reopen_target_rows(second) == _SEED_BY_ID
    finally:
        other.close()


def test_empty_source_retires_checkpoints_and_keeps_rows(
    pg_source: psycopg.Connection, tmp_path: Path
) -> None:
    target = tmp_path / "replica.duckdb"
    seed(pg_source)
    _sync(pg_source, target)
    with pg_source.cursor() as cur:
        cur.execute('DELETE FROM public."user"')
    pg_source.commit()
    result = _sync(pg_source, target)
    assert result == RangeSyncResult(0, 0, 3, 0)
    assert _range_ids(target) == ()
    binding, _ranges = _checkpoint_state(target)
    assert binding is not None
    assert _reopen_target_rows(target) == _SEED_BY_ID
