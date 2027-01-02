"""Explicit read-only user comparison and separate, scoped invalidation."""

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import duckdb
import psycopg
from psycopg.rows import tuple_row

from .checkpoints import invalidate_range, load_binding
from .history import _transaction
from .postgres_user_ranges import (
    SOURCE_TABLE,
    PostgresUserRangeReader,
    range_id_for_key,
)
from .users import (
    _SELECT_SOURCE_SQL,
    _SELECT_TARGET_SQL,
    _TARGET_TABLE,
    _as_user_row,
    _canonical_destination_path,
    _hold_destination_writer,
    _open_destination,
    _validate_source_schema_in_snapshot,
    _validate_target_schema,
)


@dataclass(frozen=True, slots=True)
class AuditResult:
    missing: tuple[int, ...]
    mismatched: tuple[int, ...]
    extra: tuple[int, ...]


def _rows(cursor):
    while page := cursor.fetchmany(4096):
        for row in page:
            yield _as_user_row(row)


def _compare(source, replica):
    missing, mismatched, extra = [], [], []
    left, right = next(source, None), next(replica, None)
    while left is not None or right is not None:
        if right is None or (left is not None and left[0] < right[0]):
            missing.append(left[0])
            left = next(source, None)
        elif left is None or right[0] < left[0]:
            extra.append(right[0])
            right = next(replica, None)
        else:
            if left != right:
                mismatched.append(left[0])
            left, right = next(source, None), next(replica, None)
    return AuditResult(tuple(missing), tuple(mismatched), tuple(extra))


def audit_users(source: psycopg.Connection, target: Path) -> AuditResult:
    """Read two ordered snapshots. No progress reads, invalidation or repair."""
    path = _canonical_destination_path(target)
    if not path.is_file():
        raise FileNotFoundError(path)
    with (
        _hold_destination_writer(path),
        duckdb.connect(str(path), read_only=True) as db,
        PostgresUserRangeReader(source),
        source.cursor(name="audit_" + uuid4().hex, row_factory=tuple_row) as cur,
    ):
        _validate_source_schema_in_snapshot(source)
        _validate_target_schema(db)
        cur.execute(_SELECT_SOURCE_SQL)
        db.execute(_SELECT_TARGET_SQL)
        return _compare(_rows(cur), _rows(db))


def invalidate_user_keys(
    target: Path, *, job_id: str, keys: Iterable[int]
) -> tuple[int, ...]:
    """Forget just the selected user buckets. No payload changes."""
    ranges = tuple(sorted({range_id_for_key(k) for k in keys}))
    path = _canonical_destination_path(target)
    if not path.is_file():
        raise FileNotFoundError(path)
    with (
        _hold_destination_writer(path),
        _open_destination(path) as db,
        _transaction(db),
    ):
        _validate_target_schema(db)
        binding = load_binding(db, _TARGET_TABLE)
        if binding is None or binding.job_id != job_id:
            raise ValueError("expected the active user job")
        for bucket in ranges:
            invalidate_range(
                db,
                job_id=job_id,
                source_table=SOURCE_TABLE,
                target_table=_TARGET_TABLE,
                range_id=bucket,
            )
    return ranges
