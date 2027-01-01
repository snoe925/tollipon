"""File-backed DuckDB checkpoint store acceptance for T010."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from tollipon.checkpoints import (
    DIGEST_SIZE,
    InvalidCheckpointValue,
    MalformedCheckpointState,
    MissingBindingError,
    MissingTargetError,
    RangeCheckpoint,
    TargetBinding,
    canonical_source_table,
    ensure_target_table,
    initialize_schema,
    invalidate_job,
    invalidate_progress,
    invalidate_range,
    invalidate_table,
    load_binding,
    load_checkpoints,
    replace_checkpoint,
    resolve_target_table,
    retire_range,
    target_table_exists,
    transition_binding,
)

_CREATE_USER_SQL = """
CREATE TABLE "user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()
_CREATE_OTHER_SQL = """
CREATE TABLE other_users (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL
)
""".strip()

_JOB_A = "job-a"
_JOB_B = "job-b"
_JOB_OTHER = "job-other"
_SOURCE_USER = 'public."user"'
_SOURCE_OTHER = "public.other_users"
_TARGET_USER = 'main."user"'
_TARGET_OTHER = "main.other_users"
_SCOPE_A = "scope-a"
_SCOPE_B = "scope-b"
_SCOPE_OTHER = "scope-other"


def _digest(seed: int) -> bytes:
    return bytes((seed + offset) % 256 for offset in range(DIGEST_SIZE))


def _open(path: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(path))


def _reopen_readonly(path: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(path), read_only=True)


def _checkpoint(
    *,
    job_id: str = _JOB_A,
    source_table: str = _SOURCE_USER,
    target_table: str = _TARGET_USER,
    scope_version: str = _SCOPE_A,
    range_id: int = -1,
    digest_seed: int = 1,
    source_count: int = 2,
) -> RangeCheckpoint:
    return RangeCheckpoint(
        job_id=job_id,
        source_table=source_table,
        target_table=target_table,
        scope_version=scope_version,
        range_id=range_id,
        source_sha256=_digest(digest_seed),
        source_count=source_count,
    )


def _bootstrap_file(path: Path) -> None:
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.execute(_CREATE_USER_SQL)
        conn.commit()
    finally:
        conn.close()


def _bind_and_store(
    path: Path,
    *,
    job_id: str = _JOB_A,
    source_table: str = _SOURCE_USER,
    target_table: str = _TARGET_USER,
    scope_version: str = _SCOPE_A,
    checkpoints: tuple[RangeCheckpoint, ...] = (),
) -> None:
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        transition_binding(
            conn,
            target_table=target_table,
            job_id=job_id,
            source_table=source_table,
            scope_version=scope_version,
        )
        for checkpoint in checkpoints:
            replace_checkpoint(conn, checkpoint)
        conn.commit()
    finally:
        conn.close()


def _resolved(path: Path, target_table: str = _TARGET_USER) -> str:
    conn = _reopen_readonly(path)
    try:
        return resolve_target_table(conn, target_table)
    finally:
        conn.close()


def _read_binding(path: Path, target_table: str = _TARGET_USER) -> TargetBinding | None:
    conn = _reopen_readonly(path)
    try:
        return load_binding(conn, target_table)
    finally:
        conn.close()


def _read_checkpoints(
    path: Path, target_table: str = _TARGET_USER
) -> tuple[RangeCheckpoint, ...]:
    conn = _reopen_readonly(path)
    try:
        return load_checkpoints(conn, target_table)
    finally:
        conn.close()


def _metadata_dump(path: Path) -> str:
    conn = _reopen_readonly(path)
    try:
        bindings = conn.execute(
            "SELECT * FROM tollipon.target_bindings ORDER BY target_table"
        ).fetchall()
        ranges = conn.execute(
            """
            SELECT job_id, source_table, target_table, scope_version,
                   range_id, source_sha256, source_count
            FROM tollipon.source_ranges
            ORDER BY target_table, range_id
            """
        ).fetchall()
        columns = conn.execute(
            """
            SELECT table_name, column_name
            FROM information_schema.columns
            WHERE table_schema = 'tollipon'
            ORDER BY table_name, ordinal_position
            """
        ).fetchall()
    finally:
        conn.close()
    return repr((bindings, ranges, columns))


def test_reopen_round_trip_digest_count_and_signed_bucket(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    stored = (
        _checkpoint(range_id=-1, digest_seed=11, source_count=1),
        _checkpoint(range_id=0, digest_seed=22, source_count=3),
        _checkpoint(range_id=900719925474, digest_seed=33, source_count=1),
    )
    _bind_and_store(path, checkpoints=stored)

    binding = _read_binding(path)
    loaded = _read_checkpoints(path)
    assert binding == TargetBinding(
        target_table=_resolved(path),
        job_id=_JOB_A,
        source_table=canonical_source_table(_SOURCE_USER),
        scope_version=_SCOPE_A,
    )
    assert loaded == tuple(
        RangeCheckpoint(
            job_id=_JOB_A,
            source_table=canonical_source_table(_SOURCE_USER),
            target_table=_resolved(path),
            scope_version=_SCOPE_A,
            range_id=item.range_id,
            source_sha256=item.source_sha256,
            source_count=item.source_count,
        )
        for item in stored
    )
    assert all(type(item.source_sha256) is bytes for item in loaded)
    assert all(len(item.source_sha256) == 32 for item in loaded)
    assert loaded[0].range_id == -1


def test_two_replica_files_are_isolated(tmp_path: Path) -> None:
    first = tmp_path / "replica-a.duckdb"
    second = tmp_path / "replica-b.duckdb"
    _bootstrap_file(first)
    _bootstrap_file(second)
    _bind_and_store(
        first,
        checkpoints=(_checkpoint(digest_seed=1, source_count=4),),
    )
    _bind_and_store(
        second,
        job_id=_JOB_B,
        scope_version=_SCOPE_B,
        checkpoints=(
            _checkpoint(
                job_id=_JOB_B,
                scope_version=_SCOPE_B,
                digest_seed=9,
                source_count=7,
            ),
        ),
    )

    first_rows = _read_checkpoints(first)
    second_rows = _read_checkpoints(second)
    assert first_rows[0].source_sha256 == _digest(1)
    assert first_rows[0].source_count == 4
    assert first_rows[0].job_id == _JOB_A
    assert second_rows[0].source_sha256 == _digest(9)
    assert second_rows[0].source_count == 7
    assert second_rows[0].job_id == _JOB_B
    assert _read_binding(first) != _read_binding(second)


def test_two_table_mappings_are_isolated(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.execute(_CREATE_USER_SQL)
        conn.execute(_CREATE_OTHER_SQL)
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        transition_binding(
            conn,
            target_table=_TARGET_OTHER,
            job_id=_JOB_OTHER,
            source_table=_SOURCE_OTHER,
            scope_version=_SCOPE_OTHER,
        )
        replace_checkpoint(conn, _checkpoint(range_id=-1, digest_seed=4))
        replace_checkpoint(
            conn,
            _checkpoint(
                job_id=_JOB_OTHER,
                source_table=_SOURCE_OTHER,
                target_table=_TARGET_OTHER,
                scope_version=_SCOPE_OTHER,
                range_id=5,
                digest_seed=8,
                source_count=9,
            ),
        )
        conn.commit()
    finally:
        conn.close()

    user_rows = _read_checkpoints(path, _TARGET_USER)
    other_rows = _read_checkpoints(path, _TARGET_OTHER)
    assert [row.range_id for row in user_rows] == [-1]
    assert user_rows[0].source_sha256 == _digest(4)
    assert [row.range_id for row in other_rows] == [5]
    assert other_rows[0].job_id == _JOB_OTHER
    assert _read_binding(path, _TARGET_USER) != _read_binding(path, _TARGET_OTHER)


def test_metadata_contains_no_credentials(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=(_checkpoint(),))
    dumped = _metadata_dump(path).lower()
    for marker in (
        "password",
        "passwd",
        "secret",
        "token",
        "dsn",
        "postgres://",
        "postgresql://",
        "host=",
        "credential",
    ):
        assert marker not in dumped

    conn = _open(path)
    try:
        conn.begin()
        with pytest.raises(InvalidCheckpointValue, match="credentials"):
            transition_binding(
                conn,
                target_table=_TARGET_USER,
                job_id="postgresql://user:secret@localhost/db",
                source_table=_SOURCE_USER,
                scope_version=_SCOPE_A,
            )
        conn.rollback()
    finally:
        conn.close()


def test_rollback_replacement_restores_old_checkpoint(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    original = _checkpoint(digest_seed=1, source_count=2)
    _bind_and_store(path, checkpoints=(original,))

    conn = _open(path)
    try:
        conn.begin()
        replace_checkpoint(
            conn, _checkpoint(digest_seed=99, source_count=8)
        )
        conn.rollback()
    finally:
        conn.close()

    loaded = _read_checkpoints(path)
    assert len(loaded) == 1
    assert loaded[0].source_sha256 == original.source_sha256
    assert loaded[0].source_count == 2


def test_drop_and_recreate_target_clears_stale_progress(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(
        path,
        checkpoints=(
            _checkpoint(range_id=-1, digest_seed=1),
            _checkpoint(range_id=0, digest_seed=2),
        ),
    )

    conn = _open(path)
    try:
        conn.begin()
        conn.execute('DROP TABLE "user"')
        conn.commit()
    finally:
        conn.close()

    conn = _open(path)
    try:
        assert not target_table_exists(conn, _TARGET_USER)
        conn.begin()
        created = ensure_target_table(conn, _TARGET_USER, _CREATE_USER_SQL)
        conn.commit()
    finally:
        conn.close()

    assert created is True
    conn = _reopen_readonly(path)
    try:
        assert target_table_exists(conn, _TARGET_USER)
        assert load_binding(conn, _TARGET_USER) is None
        with pytest.raises(MissingBindingError):
            load_checkpoints(conn, _TARGET_USER)
        leftover = conn.execute(
            "SELECT COUNT(*) FROM tollipon.source_ranges"
        ).fetchone()
        assert leftover == (0,)
    finally:
        conn.close()


def test_scope_change_interrupt_then_return_does_not_reuse_obsolete_ranges(
    tmp_path: Path,
) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    obsolete = (
        _checkpoint(range_id=-1, digest_seed=1, source_count=1),
        _checkpoint(range_id=0, digest_seed=2, source_count=2),
    )
    _bind_and_store(path, checkpoints=obsolete)

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_B,
        )
        conn.commit()
    finally:
        conn.close()

    # Interrupted bootstrap: new binding is durable and scope A ranges are gone.
    interrupted_binding = _read_binding(path)
    assert interrupted_binding is not None
    assert interrupted_binding.scope_version == _SCOPE_B
    assert _read_checkpoints(path) == ()

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    restored = _read_binding(path)
    assert restored is not None
    assert restored.scope_version == _SCOPE_A
    loaded = _read_checkpoints(path)
    assert loaded == ()
    obsolete_ids = {item.range_id for item in obsolete}
    assert obsolete_ids.isdisjoint({item.range_id for item in loaded})


def test_rollback_binding_transition_restores_prior_state(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    original = _checkpoint(digest_seed=5, source_count=4)
    _bind_and_store(path, checkpoints=(original,))
    prior_binding = _read_binding(path)
    prior_checkpoints = _read_checkpoints(path)

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_B,
        )
        replace_checkpoint(
            conn,
            _checkpoint(scope_version=_SCOPE_B, digest_seed=7, source_count=1),
        )
        conn.rollback()
    finally:
        conn.close()

    assert _read_binding(path) == prior_binding
    assert _read_checkpoints(path) == prior_checkpoints


def test_uncommitted_transition_is_not_independently_committed(
    tmp_path: Path,
) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    original = _checkpoint(digest_seed=3, source_count=2)
    _bind_and_store(path, checkpoints=(original,))

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_B,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_B,
        )
        # Close without commit: the store must not have committed on its own.
    finally:
        conn.close()

    binding = _read_binding(path)
    assert binding is not None
    assert binding.job_id == _JOB_A
    assert binding.scope_version == _SCOPE_A
    loaded = _read_checkpoints(path)
    assert loaded[0].source_sha256 == original.source_sha256


def test_job_switch_then_back_preserves_unrelated_mapping(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.execute(_CREATE_USER_SQL)
        conn.execute(_CREATE_OTHER_SQL)
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        transition_binding(
            conn,
            target_table=_TARGET_OTHER,
            job_id=_JOB_OTHER,
            source_table=_SOURCE_OTHER,
            scope_version=_SCOPE_OTHER,
        )
        replace_checkpoint(conn, _checkpoint(digest_seed=1, source_count=2))
        replace_checkpoint(
            conn,
            _checkpoint(
                job_id=_JOB_OTHER,
                source_table=_SOURCE_OTHER,
                target_table=_TARGET_OTHER,
                scope_version=_SCOPE_OTHER,
                range_id=3,
                digest_seed=6,
                source_count=1,
            ),
        )
        conn.commit()
    finally:
        conn.close()

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_B,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    switched = _read_binding(path, _TARGET_USER)
    assert switched is not None
    assert switched.job_id == _JOB_B
    assert _read_checkpoints(path, _TARGET_USER) == ()
    other_binding = _read_binding(path, _TARGET_OTHER)
    other_rows = _read_checkpoints(path, _TARGET_OTHER)
    assert other_binding is not None
    assert other_binding.job_id == _JOB_OTHER
    assert other_rows[0].source_sha256 == _digest(6)

    conn = _open(path)
    try:
        conn.begin()
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    restored = _read_binding(path, _TARGET_USER)
    assert restored is not None
    assert restored.job_id == _JOB_A
    assert _read_checkpoints(path, _TARGET_USER) == ()
    assert _read_binding(path, _TARGET_OTHER) == other_binding
    assert _read_checkpoints(path, _TARGET_OTHER) == other_rows


def test_empty_source_binding_persists_with_zero_ranges(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=())

    binding = _read_binding(path)
    assert binding == TargetBinding(
        target_table=_resolved(path),
        job_id=_JOB_A,
        source_table=canonical_source_table(_SOURCE_USER),
        scope_version=_SCOPE_A,
    )
    assert _read_checkpoints(path) == ()


def test_missing_binding_recovery_does_not_reuse_leftover_checkpoints(
    tmp_path: Path,
) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    leftover = _checkpoint(digest_seed=4, source_count=2)
    _bind_and_store(path, checkpoints=(leftover,))

    conn = _open(path)
    try:
        conn.begin()
        conn.execute(
            "DELETE FROM tollipon.target_bindings WHERE target_table = ?",
            [resolve_target_table(conn, _TARGET_USER)],
        )
        conn.commit()
    finally:
        conn.close()

    conn = _reopen_readonly(path)
    try:
        assert load_binding(conn, _TARGET_USER) is None
        with pytest.raises(MalformedCheckpointState, match="without an active binding"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()

    conn = _open(path)
    try:
        conn.begin()
        recovered = transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    assert recovered.job_id == _JOB_A
    assert _read_binding(path) == recovered
    assert _read_checkpoints(path) == ()


def test_missing_binding_without_leftovers_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.commit()
    finally:
        conn.close()

    conn = _reopen_readonly(path)
    try:
        assert load_binding(conn, _TARGET_USER) is None
        with pytest.raises(MissingBindingError, match="bootstrap"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()


def test_reject_digest_lengths_other_than_32_bytes(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path)

    conn = _open(path)
    try:
        conn.begin()
        for length in (0, 16, 31, 33, 64):
            bad = RangeCheckpoint(
                job_id=_JOB_A,
                source_table=_SOURCE_USER,
                target_table=_TARGET_USER,
                scope_version=_SCOPE_A,
                range_id=0,
                source_sha256=b"x" * length,
                source_count=1,
            )
            with pytest.raises(InvalidCheckpointValue, match="32 bytes"):
                replace_checkpoint(conn, bad)
        conn.rollback()
    finally:
        conn.close()
    assert _read_checkpoints(path) == ()


def test_reject_negative_counts(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path)

    conn = _open(path)
    try:
        conn.begin()
        with pytest.raises(InvalidCheckpointValue, match="negative"):
            replace_checkpoint(conn, _checkpoint(source_count=-1))
        conn.rollback()
    finally:
        conn.close()
    assert _read_checkpoints(path) == ()


def test_malformed_state_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=(_checkpoint(),))

    conn = _open(path)
    try:
        conn.begin()
        conn.execute(
            """
            UPDATE tollipon.source_ranges
            SET source_sha256 = ?
            WHERE range_id = ?
            """,
            [b"short-digest", -1],
        )
        conn.commit()
    finally:
        conn.close()

    conn = _reopen_readonly(path)
    try:
        with pytest.raises(MalformedCheckpointState, match="32 bytes"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()

    path_count = tmp_path / "replica-count.duckdb"
    _bootstrap_file(path_count)
    _bind_and_store(path_count, checkpoints=(_checkpoint(),))
    conn = _open(path_count)
    try:
        conn.begin()
        conn.execute(
            "UPDATE tollipon.source_ranges SET source_count = -4 WHERE range_id = -1"
        )
        conn.commit()
    finally:
        conn.close()
    conn = _reopen_readonly(path_count)
    try:
        with pytest.raises(MalformedCheckpointState, match="negative"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()

    path_scope = tmp_path / "replica-scope.duckdb"
    _bootstrap_file(path_scope)
    _bind_and_store(path_scope, checkpoints=(_checkpoint(),))
    conn = _open(path_scope)
    try:
        conn.begin()
        conn.execute(
            """
            UPDATE tollipon.source_ranges
            SET scope_version = ?
            WHERE range_id = ?
            """,
            [_SCOPE_B, -1],
        )
        conn.commit()
    finally:
        conn.close()
    conn = _reopen_readonly(path_scope)
    try:
        with pytest.raises(MalformedCheckpointState, match="does not match"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()


def test_store_never_commits_caller_transaction(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    original = _checkpoint(digest_seed=3, source_count=2)
    _bind_and_store(path, checkpoints=(original,))

    conn = _open(path)
    try:
        conn.begin()
        replace_checkpoint(conn, _checkpoint(digest_seed=77, source_count=9))
        invalidate_progress(conn, _TARGET_USER)
        # No commit: independent store commits would persist these mutations.
    finally:
        conn.close()

    loaded = _read_checkpoints(path)
    assert len(loaded) == 1
    assert loaded[0].source_sha256 == original.source_sha256
    assert loaded[0].source_count == 2


def test_replace_requires_matching_active_binding(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path)

    conn = _open(path)
    try:
        conn.begin()
        with pytest.raises(MalformedCheckpointState, match="does not match"):
            replace_checkpoint(
                conn, _checkpoint(scope_version=_SCOPE_B, digest_seed=8)
            )
        conn.rollback()
    finally:
        conn.close()
    assert _read_checkpoints(path) == ()


def test_retire_and_invalidate_by_range_table_and_job(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.execute(_CREATE_USER_SQL)
        conn.execute(_CREATE_OTHER_SQL)
        transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        transition_binding(
            conn,
            target_table=_TARGET_OTHER,
            job_id=_JOB_OTHER,
            source_table=_SOURCE_OTHER,
            scope_version=_SCOPE_OTHER,
        )
        replace_checkpoint(conn, _checkpoint(range_id=-1, digest_seed=1))
        replace_checkpoint(conn, _checkpoint(range_id=0, digest_seed=2))
        replace_checkpoint(
            conn,
            _checkpoint(
                job_id=_JOB_OTHER,
                source_table=_SOURCE_OTHER,
                target_table=_TARGET_OTHER,
                scope_version=_SCOPE_OTHER,
                range_id=4,
                digest_seed=3,
            ),
        )
        retire_range(conn, target_table=_TARGET_USER, range_id=-1)
        conn.commit()
    finally:
        conn.close()

    assert [row.range_id for row in _read_checkpoints(path)] == [0]

    conn = _open(path)
    try:
        conn.begin()
        invalidate_range(
            conn,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            target_table=_TARGET_USER,
            range_id=0,
        )
        conn.commit()
    finally:
        conn.close()
    assert _read_checkpoints(path) == ()
    assert _read_checkpoints(path, _TARGET_OTHER)[0].range_id == 4

    conn = _open(path)
    try:
        conn.begin()
        replace_checkpoint(conn, _checkpoint(range_id=1, digest_seed=9))
        invalidate_table(
            conn,
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            target_table=_TARGET_USER,
        )
        conn.commit()
    finally:
        conn.close()
    assert _read_checkpoints(path) == ()
    assert _read_binding(path) is not None
    assert _read_checkpoints(path, _TARGET_OTHER)[0].job_id == _JOB_OTHER

    conn = _open(path)
    try:
        conn.begin()
        invalidate_progress(conn, _TARGET_OTHER)
        conn.commit()
    finally:
        conn.close()
    assert _read_checkpoints(path, _TARGET_OTHER) == ()
    assert _read_binding(path, _TARGET_OTHER) is not None

    conn = _open(path)
    try:
        conn.begin()
        replace_checkpoint(
            conn,
            _checkpoint(
                job_id=_JOB_OTHER,
                source_table=_SOURCE_OTHER,
                target_table=_TARGET_OTHER,
                scope_version=_SCOPE_OTHER,
                range_id=4,
                digest_seed=3,
            ),
        )
        invalidate_job(conn, job_id=_JOB_OTHER)
        conn.commit()
    finally:
        conn.close()
    assert _read_binding(path, _TARGET_OTHER) is None
    with pytest.raises(MissingBindingError):
        _read_checkpoints(path, _TARGET_OTHER)
    assert _read_binding(path, _TARGET_USER) is not None


def test_case_and_quote_aliases_share_one_target_binding(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    original = _checkpoint(digest_seed=1, source_count=2)
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        first = transition_binding(
            conn,
            target_table="main.user",
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        replace_checkpoint(
            conn,
            _checkpoint(target_table="main.user", digest_seed=1, source_count=2),
        )
        conn.commit()
    finally:
        conn.close()

    aliases = ('MAIN.USER', '"main"."user"', '"MAIN"."USER"', "user")
    resolved = {_resolved(path, alias) for alias in ("main.user", *aliases)}
    assert len(resolved) == 1
    assert _read_checkpoints(path, "MAIN.USER")[0].source_sha256 == original.source_sha256

    conn = _open(path)
    try:
        conn.begin()
        switched = transition_binding(
            conn,
            target_table="MAIN.USER",
            job_id=_JOB_B,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    assert switched.target_table == first.target_table
    assert _read_binding(path, '"main"."USER"') == switched
    assert _read_checkpoints(path, "main.user") == ()

    conn = _open(path)
    try:
        conn.begin()
        restored = transition_binding(
            conn,
            target_table='"MAIN"."USER"',
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    assert restored.target_table == first.target_table
    assert restored.job_id == _JOB_A
    loaded = _read_checkpoints(path, "user")
    assert loaded == ()
    conn = _reopen_readonly(path)
    try:
        rows = conn.execute(
            "SELECT target_table, job_id FROM tollipon.target_bindings"
        ).fetchall()
        leftover = conn.execute(
            "SELECT COUNT(*) FROM tollipon.source_ranges"
        ).fetchone()
    finally:
        conn.close()
    assert rows == [(first.target_table, _JOB_A)]
    assert leftover == (0,)
    assert first.target_table == '"main"."user"'
    assert "replica" not in first.target_table


def test_quoted_source_names_are_not_case_folded(tmp_path: Path) -> None:
    assert canonical_source_table('public."User"') == '"public"."User"'
    assert canonical_source_table("public.User") == '"public"."user"'
    assert canonical_source_table('public."User"') != canonical_source_table(
        "public.User"
    )

    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        quoted = transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table='public."User"',
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()
    assert quoted.source_table == '"public"."User"'

    conn = _open(path)
    try:
        conn.begin()
        folded = transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_A,
            source_table="public.User",
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()
    assert folded.source_table == '"public"."user"'
    assert folded.source_table != quoted.source_table
    assert _read_checkpoints(path) == ()


def test_drop_reopen_does_not_return_reusable_progress(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=(_checkpoint(digest_seed=4),))

    conn = _open(path)
    try:
        conn.begin()
        conn.execute('DROP TABLE "user"')
        conn.commit()
    finally:
        conn.close()

    conn = _reopen_readonly(path)
    try:
        assert not target_table_exists(conn, _TARGET_USER)
        with pytest.raises(MissingTargetError, match="absent"):
            load_binding(conn, _TARGET_USER)
        with pytest.raises(MissingTargetError, match="cannot be reused"):
            load_checkpoints(conn, "MAIN.USER")
        leftover = conn.execute(
            "SELECT COUNT(*) FROM tollipon.source_ranges"
        ).fetchone()
        assert leftover == (1,)
    finally:
        conn.close()


def test_temp_and_attached_decoys_do_not_hide_absent_local_target(
    tmp_path: Path,
) -> None:
    path = tmp_path / "replica.duckdb"
    other = tmp_path / "other.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=(_checkpoint(digest_seed=5),))

    other_conn = _open(other)
    try:
        other_conn.execute(_CREATE_USER_SQL)
        other_conn.commit()
    finally:
        other_conn.close()

    conn = _open(path)
    try:
        conn.begin()
        conn.execute('DROP TABLE "user"')
        conn.execute('CREATE TEMP TABLE "user" (id BIGINT PRIMARY KEY)')
        conn.execute(f"ATTACH '{other}' AS otherdb")
        conn.commit()
    finally:
        conn.close()

    conn = _open(path)
    try:
        conn.execute(f"ATTACH '{other}' AS otherdb")
        conn.execute('CREATE TEMP TABLE "user" (id BIGINT PRIMARY KEY)')
        assert not target_table_exists(conn, _TARGET_USER)
        assert not target_table_exists(conn, "main.user")
        with pytest.raises(MissingTargetError):
            load_checkpoints(conn, _TARGET_USER)
        with pytest.raises(InvalidCheckpointValue, match="not the persistent local"):
            resolve_target_table(conn, 'otherdb.main."user"')
        decoys = conn.execute(
            """
            SELECT database_name, temporary
            FROM duckdb_tables()
            WHERE table_name = 'user' AND NOT internal
            ORDER BY database_name
            """
        ).fetchall()
        assert ("otherdb", False) in decoys
        assert ("temp", True) in decoys
        assert all(name != path.stem or temporary for name, temporary in decoys)
    finally:
        conn.close()


def test_other_schema_same_table_name_is_a_distinct_mapping(tmp_path: Path) -> None:
    path = tmp_path / "replica.duckdb"
    conn = _open(path)
    try:
        conn.begin()
        initialize_schema(conn)
        conn.execute(_CREATE_USER_SQL)
        conn.execute("CREATE SCHEMA other")
        conn.execute('CREATE TABLE other."user" (id BIGINT PRIMARY KEY)')
        transition_binding(
            conn,
            target_table='main."user"',
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        transition_binding(
            conn,
            target_table='other."user"',
            job_id=_JOB_B,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_B,
        )
        replace_checkpoint(conn, _checkpoint(target_table='main."user"', digest_seed=1))
        replace_checkpoint(
            conn,
            _checkpoint(
                job_id=_JOB_B,
                target_table='other."user"',
                scope_version=_SCOPE_B,
                digest_seed=8,
            ),
        )
        conn.commit()
    finally:
        conn.close()

    main_rows = _read_checkpoints(path, 'main."user"')
    other_rows = _read_checkpoints(path, 'other."user"')
    assert main_rows[0].source_sha256 == _digest(1)
    assert other_rows[0].source_sha256 == _digest(8)
    assert _resolved(path, 'main."user"') != _resolved(path, 'other."user"')


def test_malformed_schema_and_duplicate_range_ids_fail_closed(
    tmp_path: Path,
) -> None:
    path = tmp_path / "replica.duckdb"
    _bootstrap_file(path)
    _bind_and_store(path, checkpoints=(_checkpoint(),))
    canonical = _resolved(path)

    conn = _open(path)
    try:
        conn.begin()
        conn.execute("DROP TABLE tollipon.source_ranges")
        conn.execute(
            """
            CREATE TABLE tollipon.source_ranges (
                job_id VARCHAR NOT NULL,
                source_table VARCHAR NOT NULL,
                target_table VARCHAR NOT NULL,
                scope_version VARCHAR NOT NULL,
                range_id BIGINT NOT NULL,
                source_sha256 BLOB NOT NULL,
                source_count BIGINT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO tollipon.source_ranges
            VALUES (?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                _JOB_A,
                canonical_source_table(_SOURCE_USER),
                canonical,
                _SCOPE_A,
                -1,
                _digest(1),
                2,
                _JOB_A,
                canonical_source_table(_SOURCE_USER),
                canonical,
                _SCOPE_A,
                -1,
                _digest(2),
                3,
            ],
        )
        conn.commit()
    finally:
        conn.close()

    conn = _reopen_readonly(path)
    try:
        with pytest.raises(MalformedCheckpointState, match="primary key"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()

    path_types = tmp_path / "replica-types.duckdb"
    _bootstrap_file(path_types)
    _bind_and_store(path_types, checkpoints=(_checkpoint(),))
    conn = _open(path_types)
    try:
        conn.begin()
        conn.execute("DROP TABLE tollipon.source_ranges")
        conn.execute(
            """
            CREATE TABLE tollipon.source_ranges (
                job_id VARCHAR NOT NULL,
                source_table VARCHAR NOT NULL,
                target_table VARCHAR NOT NULL,
                scope_version VARCHAR NOT NULL,
                range_id BIGINT NOT NULL,
                source_sha256 BLOB NOT NULL,
                source_count VARCHAR NOT NULL,
                PRIMARY KEY (job_id, source_table, target_table, range_id)
            )
            """
        )
        conn.commit()
    finally:
        conn.close()
    conn = _reopen_readonly(path_types)
    try:
        with pytest.raises(MalformedCheckpointState, match="incompatible columns"):
            load_checkpoints(conn, _TARGET_USER)
    finally:
        conn.close()


def test_rename_job_switch_does_not_resurrect_old_progress(tmp_path: Path) -> None:
    original = tmp_path / "replica-a.duckdb"
    renamed = tmp_path / "replica-b.duckdb"
    _bootstrap_file(original)
    stale = _checkpoint(digest_seed=11, source_count=4)
    _bind_and_store(original, checkpoints=(stale,))
    assert _read_checkpoints(original)[0].source_sha256 == stale.source_sha256

    original.rename(renamed)
    conn = _open(renamed)
    try:
        conn.begin()
        switched = transition_binding(
            conn,
            target_table=_TARGET_USER,
            job_id=_JOB_B,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_B,
        )
        conn.commit()
    finally:
        conn.close()

    assert switched.job_id == _JOB_B
    assert switched.target_table == '"main"."user"'
    assert _read_checkpoints(renamed) == ()

    renamed.rename(original)
    conn = _open(original)
    try:
        conn.begin()
        restored = transition_binding(
            conn,
            target_table="MAIN.USER",
            job_id=_JOB_A,
            source_table=_SOURCE_USER,
            scope_version=_SCOPE_A,
        )
        conn.commit()
    finally:
        conn.close()

    assert restored.job_id == _JOB_A
    assert restored.target_table == switched.target_table
    loaded = _read_checkpoints(original, '"MAIN"."USER"')
    assert loaded == ()
    conn = _reopen_readonly(original)
    try:
        bindings = conn.execute(
            "SELECT target_table, job_id, scope_version FROM tollipon.target_bindings"
        ).fetchall()
        leftover = conn.execute(
            "SELECT COUNT(*) FROM tollipon.source_ranges"
        ).fetchone()
    finally:
        conn.close()
    assert bindings == [('"main"."user"', _JOB_A, _SCOPE_A)]
    assert leftover == (0,)


def test_same_scope_progress_survives_simple_rename(tmp_path: Path) -> None:
    original = tmp_path / "replica-a.duckdb"
    renamed = tmp_path / "replica-b.duckdb"
    _bootstrap_file(original)
    stored = (
        _checkpoint(range_id=-1, digest_seed=3, source_count=1),
        _checkpoint(range_id=0, digest_seed=6, source_count=2),
    )
    _bind_and_store(original, checkpoints=stored)
    before_binding = _read_binding(original)
    before_rows = _read_checkpoints(original)

    original.rename(renamed)
    after_binding = _read_binding(renamed, "MAIN.USER")
    after_rows = _read_checkpoints(renamed, '"main"."user"')
    assert after_binding == before_binding
    assert after_rows == before_rows
    assert after_binding is not None
    assert after_binding.target_table == '"main"."user"'
    assert [row.source_sha256 for row in after_rows] == [
        item.source_sha256 for item in stored
    ]


