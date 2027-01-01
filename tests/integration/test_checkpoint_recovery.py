"""Interrupted apply and restart recovery for incremental user ranges.

T013 injects faults on the real destination writer. Every recovery path
closes the DuckDB file, reopens it independently, and asserts persisted
rows and checkpoint state. Truncated summaries must never look like an
empty source. A finished recovery is followed by a no-op replay.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import duckdb
import psycopg
import pytest
from psycopg.pq import TransactionStatus

_REAL_DUCKDB_CONNECT = duckdb.connect

import tollipon.users as users_mod
from tests.integration.user_cases import AFTER_CHANGE, SEED, mutate, seed
from tollipon.checkpoints import RangeCheckpoint
from tollipon.postgres_user_ranges import PostgresUserRangeReader
from tollipon.users import (
    IncompleteSummaryError,
    RangeSyncResult,
    derive_scope_version,
    sync_user_ranges,
)

pytestmark = pytest.mark.integration

UserRow = tuple[int, str, str | None, bool]

_JOB = "users-replica"
_SOURCE_ID = "fixture-postgres-users"
_OTHER_SOURCE_ID = "other-logical-source"
_SEED_BY_ID: tuple[UserRow, ...] = tuple(sorted(SEED, key=lambda row: row[0]))
_AFTER_CHANGE_BY_ID: tuple[UserRow, ...] = AFTER_CHANGE
_AFTER_RESTART_BY_ID: tuple[UserRow, ...] = (
    (-7, "lin@example.test", "restart", False),
    (0, "sam@example.test", "", True),
    (9, "zoe@example.test", "Zoë", False),
    (42, "ada@example.test", "Ada O'Neil", True),
    (9007199254740993, "mei@example.test", "李梅", True),
)
_SEED_RANGE_IDS = (-1, 0, 900719925474)
_REMAINING_AFTER_EMPTY_LIN = (0, 900719925474)
_LIN_CHANGED: UserRow = (-7, "lin@example.test", "", True)

_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)
_SELECT_RANGES_SQL = """
SELECT range_id, source_count, source_sha256
FROM tollipon.source_ranges
ORDER BY range_id
"""
_SELECT_BINDING_SQL = """
SELECT job_id, source_table, scope_version
FROM tollipon.target_bindings
"""


class InducedApplyFailure(RuntimeError):
    """Test-only failure injected at a real destination boundary."""


class LostCommitAcknowledgement(RuntimeError):
    """Raised after a destination commit actually succeeded."""


def _sync(
    source: psycopg.Connection,
    target: Path,
    *,
    job_id: str = _JOB,
    source_id: str = _SOURCE_ID,
) -> RangeSyncResult:
    return sync_user_ranges(source, target, job_id=job_id, source_id=source_id)


def _as_user_row(row: tuple[object, ...]) -> UserRow:
    user_id, email, display_name, active = row
    assert type(user_id) is int
    assert type(email) is str
    assert display_name is None or type(display_name) is str
    assert type(active) is bool
    return (user_id, email, display_name, active)


def _reopen_target_rows(path: Path) -> tuple[UserRow, ...]:
    conn = _REAL_DUCKDB_CONNECT(str(path), read_only=True)
    try:
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
    finally:
        conn.close()
    return tuple(_as_user_row(tuple(row)) for row in fetched)


def _as_digest(value: object) -> bytes:
    if isinstance(value, memoryview):
        digest = value.tobytes()
    elif isinstance(value, bytearray):
        digest = bytes(value)
    elif type(value) is bytes:
        digest = value
    else:
        raise AssertionError(f"digest must be bytes, got {type(value).__name__}")
    assert len(digest) == 32
    return digest


def _checkpoint_state(
    path: Path,
) -> tuple[tuple[object, ...] | None, tuple[tuple[int, int, bytes], ...]]:
    conn = _REAL_DUCKDB_CONNECT(str(path), read_only=True)
    try:
        binding_rows = conn.execute(_SELECT_BINDING_SQL).fetchall()
        range_rows = conn.execute(_SELECT_RANGES_SQL).fetchall()
    finally:
        conn.close()
    binding = tuple(binding_rows[0]) if binding_rows else None
    ranges = tuple(
        (int(range_id), int(source_count), _as_digest(digest))
        for range_id, source_count, digest in range_rows
    )
    return binding, ranges


def _assert_idle(conn: psycopg.Connection) -> None:
    assert conn.info.transaction_status == TransactionStatus.IDLE


def _assert_persisted(
    path: Path,
    rows: tuple[UserRow, ...],
    range_ids: tuple[int, ...],
) -> tuple[tuple[object, ...] | None, tuple[tuple[int, int, bytes], ...]]:
    binding, ranges = _checkpoint_state(path)
    assert binding is not None
    assert _reopen_target_rows(path) == rows
    assert tuple(item[0] for item in ranges) == range_ids
    return binding, ranges


def _assert_noop_replay(
    source: psycopg.Connection,
    target: Path,
    fetches: list[int],
    expected_rows: tuple[UserRow, ...],
    expected_ranges: tuple[int, ...],
) -> None:
    fetches.clear()
    before = _checkpoint_state(target)
    replay = _sync(source, target)
    assert replay.ranges_applied == 0
    assert replay.ranges_emptied == 0
    assert replay.rows_fetched == 0
    assert fetches == []
    assert _checkpoint_state(target) == before
    _assert_persisted(target, expected_rows, expected_ranges)
    _assert_idle(source)


class _CommitFaultConnection:
    """Proxy a real DuckDB connection and lose selected commit acks."""

    def __init__(
        self,
        conn: duckdb.DuckDBPyConnection,
        injector: _CommitFaultInjector,
    ) -> None:
        self._conn = conn
        self._injector = injector
        self._result: object | None = None

    def execute(
        self, query: str, parameters: object = None
    ) -> _CommitFaultConnection:
        self._result = (
            self._conn.execute(query)
            if parameters is None
            else self._conn.execute(query, parameters)
        )
        return self

    def fetchall(self) -> object:
        if self._result is None:
            raise AssertionError("fetchall called before execute")
        fetchall = getattr(self._result, "fetchall", None)
        if not callable(fetchall):
            raise TypeError("execute result does not expose fetchall")
        return fetchall()

    def fetchone(self) -> object:
        if self._result is None:
            raise AssertionError("fetchone called before execute")
        fetchone = getattr(self._result, "fetchone", None)
        if not callable(fetchone):
            raise TypeError("execute result does not expose fetchone")
        return fetchone()

    def begin(self) -> _CommitFaultConnection:
        self._conn.begin()
        return self

    def commit(self) -> _CommitFaultConnection:
        self._conn.commit()
        self._injector.commits += 1
        if self._injector.lose_ack_on_commit == self._injector.commits:
            raise LostCommitAcknowledgement(
                "destination commit succeeded but acknowledgement was lost"
            )
        return self

    def rollback(self) -> _CommitFaultConnection:
        self._conn.rollback()
        return self

    def close(self) -> object:
        return self._conn.close()

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class _CommitFaultInjector:
    def __init__(self) -> None:
        self.commits = 0
        self.lose_ack_on_commit: int | None = None

    def wrap_connect(self, real_connect: object):
        injector = self

        def connect(*args: object, **kwargs: object) -> _CommitFaultConnection:
            return _CommitFaultConnection(real_connect(*args, **kwargs), injector)

        return connect


@pytest.fixture
def payload_fetches(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[int]]:
    fetches: list[int] = []
    real_fetch = PostgresUserRangeReader.fetch_range

    def fetch_range(
        self: PostgresUserRangeReader, range_id: int
    ) -> tuple[UserRow, ...]:
        fetches.append(range_id)
        return real_fetch(self, range_id)

    monkeypatch.setattr(PostgresUserRangeReader, "fetch_range", fetch_range)
    yield fetches


def _seeded_replica(
    source: psycopg.Connection, target: Path
) -> tuple[tuple[object, ...] | None, tuple[tuple[int, int, bytes], ...]]:
    seed(source)
    result = _sync(source, target)
    assert result == RangeSyncResult(0, 3, 0, 4)
    return _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)


def test_fail_after_data_write_restores_prior_rows_and_progress(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    prior_state = _seeded_replica(pg_source, target)
    mutate(pg_source)
    uncommitted_rows: list[tuple[UserRow, ...]] = []
    real_replace = users_mod.replace_checkpoint

    def fail_before_replace(
        conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
    ) -> None:
        fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
        uncommitted_rows.append(tuple(_as_user_row(tuple(row)) for row in fetched))
        raise InducedApplyFailure("induced failure after data write before commit")

    monkeypatch.setattr(users_mod, "replace_checkpoint", fail_before_replace)
    with pytest.raises(InducedApplyFailure, match="after data write"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod, "replace_checkpoint", real_replace)
    _assert_idle(pg_source)

    assert uncommitted_rows
    assert _LIN_CHANGED in uncommitted_rows[0]
    assert _checkpoint_state(target) == prior_state
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry == RangeSyncResult(1, 2, 0, 4)
    assert payload_fetches == [-1, 0]
    _assert_persisted(target, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS
    )


def test_fail_after_checkpoint_replacement_restores_prior_rows_and_progress(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    prior_state = _seeded_replica(pg_source, target)
    prior_ranges = {
        range_id: (source_count, digest)
        for range_id, source_count, digest in prior_state[1]
    }
    mutate(pg_source)
    uncommitted: list[
        tuple[tuple[UserRow, ...], int, int, bytes, int, bytes]
    ] = []
    real_replace = users_mod.replace_checkpoint

    def replace_then_fail(
        conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
    ) -> None:
        real_replace(conn, checkpoint)
        fetched_rows = conn.execute(_SELECT_TARGET_SQL).fetchall()
        replaced = conn.execute(
            """
            SELECT source_count, source_sha256
            FROM tollipon.source_ranges
            WHERE range_id = ?
            """,
            [checkpoint.range_id],
        ).fetchone()
        assert replaced is not None
        uncommitted.append(
            (
                tuple(_as_user_row(tuple(row)) for row in fetched_rows),
                checkpoint.range_id,
                int(replaced[0]),
                _as_digest(replaced[1]),
                checkpoint.source_count,
                checkpoint.source_sha256,
            )
        )
        raise InducedApplyFailure(
            "induced failure after checkpoint replacement before commit"
        )

    monkeypatch.setattr(users_mod, "replace_checkpoint", replace_then_fail)
    with pytest.raises(InducedApplyFailure, match="after checkpoint replacement"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod, "replace_checkpoint", real_replace)
    _assert_idle(pg_source)

    assert uncommitted
    (
        written_rows,
        replaced_range_id,
        written_count,
        written_digest,
        input_count,
        input_digest,
    ) = uncommitted[0]
    assert replaced_range_id == -1
    assert _LIN_CHANGED in written_rows
    old_count, old_digest = prior_ranges[replaced_range_id]
    assert (written_count, written_digest) != (old_count, old_digest)
    assert written_count == input_count
    assert written_digest == input_digest
    assert _checkpoint_state(target) == prior_state
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry == RangeSyncResult(1, 2, 0, 4)
    assert payload_fetches == [-1, 0]
    _assert_persisted(target, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS
    )


def test_interrupt_after_one_range_commits_skips_current_range(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _prior_binding, prior_ranges = _seeded_replica(pg_source, target)
    mutate(pg_source)
    committed: list[int] = []
    real_commit_range = users_mod._commit_applied_range

    def commit_then_crash(
        conn: duckdb.DuckDBPyConnection,
        payload: tuple[UserRow, ...],
        checkpoint: RangeCheckpoint,
    ) -> None:
        real_commit_range(conn, payload, checkpoint)
        committed.append(checkpoint.range_id)
        if len(committed) == 1:
            raise InducedApplyFailure("induced crash after one range committed")

    monkeypatch.setattr(users_mod, "_commit_applied_range", commit_then_crash)
    with pytest.raises(InducedApplyFailure, match="after one range committed"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod, "_commit_applied_range", real_commit_range)
    _assert_idle(pg_source)

    assert committed == [-1]
    interrupted_rows = _reopen_target_rows(target)
    assert _LIN_CHANGED in interrupted_rows
    assert (9, "zoe@example.test", "Zoë", False) not in interrupted_rows
    interrupted_binding, interrupted_ranges = _checkpoint_state(target)
    assert interrupted_binding is not None
    assert tuple(item[0] for item in interrupted_ranges) == _SEED_RANGE_IDS
    assert interrupted_ranges[0] != prior_ranges[0]
    assert interrupted_ranges[1:] == prior_ranges[1:]

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry.ranges_skipped == 2
    assert retry.ranges_applied == 1
    assert retry.ranges_emptied == 0
    assert retry.rows_fetched == 3
    assert payload_fetches == [0]
    _assert_persisted(target, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS
    )


def test_interrupt_after_one_range_reapplies_when_source_changed(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _seeded_replica(pg_source, target)
    mutate(pg_source)
    real_commit_range = users_mod._commit_applied_range

    def commit_then_crash(
        conn: duckdb.DuckDBPyConnection,
        payload: tuple[UserRow, ...],
        checkpoint: RangeCheckpoint,
    ) -> None:
        real_commit_range(conn, payload, checkpoint)
        if checkpoint.range_id == -1:
            raise InducedApplyFailure("induced crash after one range committed")

    monkeypatch.setattr(users_mod, "_commit_applied_range", commit_then_crash)
    with pytest.raises(InducedApplyFailure, match="after one range committed"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod, "_commit_applied_range", real_commit_range)
    _assert_idle(pg_source)
    after_crash = _checkpoint_state(target)
    assert _LIN_CHANGED in _reopen_target_rows(target)

    with pg_source.cursor() as cur:
        cur.execute(
            """
            UPDATE public."user"
            SET display_name = %s, active = %s
            WHERE id = %s
            """,
            ("restart", False, -7),
        )
    pg_source.commit()

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry.ranges_applied == 2
    assert retry.ranges_emptied == 0
    assert payload_fetches == [-1, 0]
    recovered = _reopen_target_rows(target)
    assert recovered == _AFTER_RESTART_BY_ID
    recovered_state = _checkpoint_state(target)
    assert recovered_state[1][0] != after_crash[1][0]
    _assert_noop_replay(
        pg_source,
        target,
        payload_fetches,
        _AFTER_RESTART_BY_ID,
        _SEED_RANGE_IDS,
    )


def test_lost_commit_acknowledgement_reads_persisted_progress(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _prior_binding, prior_ranges = _seeded_replica(pg_source, target)
    mutate(pg_source)
    injector = _CommitFaultInjector()
    # First commit is destination prepare; the next is the first range.
    injector.lose_ack_on_commit = 2
    monkeypatch.setattr(
        users_mod.duckdb, "connect", injector.wrap_connect(_REAL_DUCKDB_CONNECT)
    )
    with pytest.raises(LostCommitAcknowledgement, match="acknowledgement was lost"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod.duckdb, "connect", _REAL_DUCKDB_CONNECT)
    _assert_idle(pg_source)

    interrupted_rows = _reopen_target_rows(target)
    assert _LIN_CHANGED in interrupted_rows
    assert (9, "zoe@example.test", "Zoë", False) not in interrupted_rows
    interrupted_binding, interrupted_ranges = _checkpoint_state(target)
    assert interrupted_binding is not None
    assert tuple(item[0] for item in interrupted_ranges) == _SEED_RANGE_IDS
    assert interrupted_ranges[0] != prior_ranges[0]
    assert interrupted_ranges[1:] == prior_ranges[1:]

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry.ranges_skipped == 2
    assert retry.ranges_applied == 1
    assert payload_fetches == [0]
    _assert_persisted(target, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS
    )


def test_lost_commit_ack_reapplies_range_when_source_changed(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _seeded_replica(pg_source, target)
    mutate(pg_source)
    injector = _CommitFaultInjector()
    injector.lose_ack_on_commit = 2
    monkeypatch.setattr(
        users_mod.duckdb, "connect", injector.wrap_connect(_REAL_DUCKDB_CONNECT)
    )
    with pytest.raises(LostCommitAcknowledgement, match="acknowledgement was lost"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod.duckdb, "connect", _REAL_DUCKDB_CONNECT)
    _assert_idle(pg_source)
    after_ack_loss = _checkpoint_state(target)
    assert _LIN_CHANGED in _reopen_target_rows(target)

    with pg_source.cursor() as cur:
        cur.execute(
            """
            UPDATE public."user"
            SET display_name = %s, active = %s
            WHERE id = %s
            """,
            ("restart", False, -7),
        )
    pg_source.commit()

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry.ranges_applied == 2
    assert payload_fetches == [-1, 0]
    recovered = _reopen_target_rows(target)
    assert recovered == _AFTER_RESTART_BY_ID
    recovered_state = _checkpoint_state(target)
    assert recovered_state[1][0] != after_ack_loss[1][0]
    _assert_noop_replay(
        pg_source,
        target,
        payload_fetches,
        _AFTER_RESTART_BY_ID,
        _SEED_RANGE_IDS,
    )


def test_aborted_summary_enumeration_is_not_treated_as_empty(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    prior_state = _seeded_replica(pg_source, target)
    payload_fetches.clear()
    real_fetchall = psycopg.Cursor.fetchall

    def truncated_fetchall(self: psycopg.Cursor) -> list[object]:
        rows = real_fetchall(self)
        if rows and len(rows[0]) == 4:
            return rows[:-1]
        return rows

    monkeypatch.setattr(psycopg.Cursor, "fetchall", truncated_fetchall)
    with pytest.raises(IncompleteSummaryError, match="incomplete"):
        _sync(pg_source, target)
    monkeypatch.setattr(psycopg.Cursor, "fetchall", real_fetchall)
    _assert_idle(pg_source)
    assert payload_fetches == []
    assert _checkpoint_state(target) == prior_state
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    payload_fetches.clear()
    replay = _sync(pg_source, target)
    assert replay == RangeSyncResult(3, 0, 0, 0)
    assert payload_fetches == []
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    with pg_source.cursor() as cur:
        cur.execute('DELETE FROM public."user"')
    pg_source.commit()
    emptied = _sync(pg_source, target)
    assert emptied == RangeSyncResult(0, 0, 3, 0)
    binding, ranges = _checkpoint_state(target)
    assert binding is not None
    assert ranges == ()
    assert _reopen_target_rows(target) == _SEED_BY_ID
    _assert_noop_replay(pg_source, target, payload_fetches, _SEED_BY_ID, ())


def test_fully_truncated_summaries_do_not_retire_checkpoints(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    prior_state = _seeded_replica(pg_source, target)
    payload_fetches.clear()
    real_fetchall = psycopg.Cursor.fetchall

    def empty_fetchall(self: psycopg.Cursor) -> list[object]:
        rows = real_fetchall(self)
        if rows and len(rows[0]) == 4:
            return []
        return rows

    monkeypatch.setattr(psycopg.Cursor, "fetchall", empty_fetchall)
    with pytest.raises(IncompleteSummaryError, match="incomplete"):
        _sync(pg_source, target)
    monkeypatch.setattr(psycopg.Cursor, "fetchall", real_fetchall)
    _assert_idle(pg_source)
    assert payload_fetches == []
    assert _checkpoint_state(target) == prior_state
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _SEED_BY_ID, _SEED_RANGE_IDS
    )


def test_clean_retry_then_second_run_transfers_zero_payload_rows(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _seeded_replica(pg_source, target)
    mutate(pg_source)
    real_replace = users_mod.replace_checkpoint

    def fail_before_replace(
        conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
    ) -> None:
        raise InducedApplyFailure("induced failure after data write before commit")

    monkeypatch.setattr(users_mod, "replace_checkpoint", fail_before_replace)
    with pytest.raises(InducedApplyFailure, match="after data write"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod, "replace_checkpoint", real_replace)
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry.rows_fetched > 0
    assert retry.ranges_applied > 0
    assert payload_fetches
    _assert_persisted(target, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS)
    _assert_noop_replay(
        pg_source, target, payload_fetches, _AFTER_CHANGE_BY_ID, _SEED_RANGE_IDS
    )


def test_lost_binding_commit_ack_cannot_reuse_old_checkpoints(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    prior_binding, _prior_ranges = _seeded_replica(pg_source, target)
    assert prior_binding is not None
    payload_fetches.clear()
    injector = _CommitFaultInjector()
    injector.lose_ack_on_commit = 1
    monkeypatch.setattr(
        users_mod.duckdb, "connect", injector.wrap_connect(_REAL_DUCKDB_CONNECT)
    )
    with pytest.raises(LostCommitAcknowledgement, match="acknowledgement was lost"):
        _sync(pg_source, target, source_id=_OTHER_SOURCE_ID)
    monkeypatch.setattr(users_mod.duckdb, "connect", _REAL_DUCKDB_CONNECT)
    _assert_idle(pg_source)
    assert payload_fetches == []

    switched_binding, switched_ranges = _checkpoint_state(target)
    assert switched_binding is not None
    assert switched_binding[2] == derive_scope_version(
        source_id=_OTHER_SOURCE_ID, database="postgres"
    )
    assert switched_binding[2] != prior_binding[2]
    assert switched_ranges == ()
    assert _reopen_target_rows(target) == _SEED_BY_ID

    payload_fetches.clear()
    bootstrap_b = _sync(pg_source, target, source_id=_OTHER_SOURCE_ID)
    assert bootstrap_b == RangeSyncResult(0, 3, 0, 4)
    assert payload_fetches == [-1, 0, 900719925474]
    binding_b, ranges_b = _checkpoint_state(target)
    assert binding_b is not None
    assert binding_b[2] == switched_binding[2]
    assert tuple(item[0] for item in ranges_b) == _SEED_RANGE_IDS
    _assert_persisted(target, _SEED_BY_ID, _SEED_RANGE_IDS)

    payload_fetches.clear()
    bootstrap_a = _sync(pg_source, target, source_id=_SOURCE_ID)
    assert bootstrap_a == RangeSyncResult(0, 3, 0, 4)
    assert payload_fetches == [-1, 0, 900719925474]
    restored_binding, restored_ranges = _checkpoint_state(target)
    assert restored_binding is not None
    assert restored_binding[2] == prior_binding[2]
    assert tuple(item[0] for item in restored_ranges) == _SEED_RANGE_IDS
    _assert_noop_replay(
        pg_source, target, payload_fetches, _SEED_BY_ID, _SEED_RANGE_IDS
    )


def test_lost_retire_commit_ack_keeps_rows_and_retries_without_writes(
    pg_source: psycopg.Connection,
    tmp_path: Path,
    payload_fetches: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "replica.duckdb"
    _seeded_replica(pg_source, target)
    with pg_source.cursor() as cur:
        cur.execute('DELETE FROM public."user" WHERE id = %s', (-7,))
    pg_source.commit()
    payload_fetches.clear()
    injector = _CommitFaultInjector()
    # First commit is destination prepare; the next is emptied-range retirement.
    injector.lose_ack_on_commit = 2
    monkeypatch.setattr(
        users_mod.duckdb, "connect", injector.wrap_connect(_REAL_DUCKDB_CONNECT)
    )
    with pytest.raises(LostCommitAcknowledgement, match="acknowledgement was lost"):
        _sync(pg_source, target)
    monkeypatch.setattr(users_mod.duckdb, "connect", _REAL_DUCKDB_CONNECT)
    _assert_idle(pg_source)
    assert payload_fetches == []

    binding, ranges = _checkpoint_state(target)
    assert binding is not None
    assert tuple(item[0] for item in ranges) == _REMAINING_AFTER_EMPTY_LIN
    assert _reopen_target_rows(target) == _SEED_BY_ID

    writes: list[str] = []
    real_replace = users_mod.replace_checkpoint
    real_retire = users_mod.retire_range

    def tracking_replace(
        conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
    ) -> None:
        writes.append("replace")
        real_replace(conn, checkpoint)

    def tracking_retire(
        conn: duckdb.DuckDBPyConnection, *, target_table: str, range_id: int
    ) -> None:
        writes.append("retire")
        real_retire(conn, target_table=target_table, range_id=range_id)

    monkeypatch.setattr(users_mod, "replace_checkpoint", tracking_replace)
    monkeypatch.setattr(users_mod, "retire_range", tracking_retire)
    payload_fetches.clear()
    retry = _sync(pg_source, target)
    assert retry == RangeSyncResult(2, 0, 0, 0)
    assert payload_fetches == []
    assert writes == []
    binding_after, ranges_after = _checkpoint_state(target)
    assert binding_after == binding
    assert ranges_after == ranges
    assert _reopen_target_rows(target) == _SEED_BY_ID
    _assert_noop_replay(
        pg_source,
        target,
        payload_fetches,
        _SEED_BY_ID,
        _REMAINING_AFTER_EMPTY_LIN,
    )
