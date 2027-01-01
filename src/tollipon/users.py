"""Full-scan PostgreSQL to DuckDB replication for the user table."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import psycopg
from psycopg.pq import TransactionStatus

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

_CREATE_TARGET_SQL = """
CREATE TABLE IF NOT EXISTS "user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()

_SELECT_SOURCE_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)
_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM "user" ORDER BY id'
)
_INSERT_SQL = (
    'INSERT INTO "user" (id, email, display_name, active) VALUES (?, ?, ?, ?)'
)
_UPDATE_SQL = (
    'UPDATE "user" SET email = ?, display_name = ?, active = ? WHERE id = ?'
)


class IdleSourceRequired(RuntimeError):
    """Raised when ``sync_users`` is called with a non-idle source connection."""


@dataclass(frozen=True, slots=True)
class SyncResult:
    """Integer counts from one full-scan apply."""

    inserted: int
    updated: int
    unchanged: int
    destination_only: int


def sync_users(source: psycopg.Connection, target: Path) -> SyncResult:
    """Copy public."user" into a DuckDB file at ``target``.

    The caller owns ``source`` and must present it idle: no open transaction.
    This function starts and ends only its own read-only source transaction.
    It owns the DuckDB connection, creates the destination table if needed,
    and applies inserts and updates in one destination transaction.
    Destination-only rows are preserved. Errors roll back destination work
    and propagate. The DuckDB connection is closed on every path.
    """
    _require_idle_source(source)
    source_rows = _read_source_rows(source)
    conn = duckdb.connect(str(target))
    try:
        conn.begin()
        try:
            conn.execute(_CREATE_TARGET_SQL)
            dest_rows = _read_target_rows(conn)
            inserts, updates, unchanged, destination_only = _diff(
                source_rows, dest_rows
            )
            _write_user_rows(conn, inserts, updates)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        conn.close()
    return SyncResult(
        inserted=len(inserts),
        updated=len(updates),
        unchanged=unchanged,
        destination_only=destination_only,
    )


def _require_idle_source(source: psycopg.Connection) -> None:
    """Reject a caller-owned source that already has a transaction."""
    status = source.info.transaction_status
    if status != TransactionStatus.IDLE:
        raise IdleSourceRequired(
            "sync_users requires an idle source connection with no open "
            f"transaction; current status is {status.name}"
        )


def _read_source_rows(source: psycopg.Connection) -> tuple[UserRow, ...]:
    """Read committed source rows in a transaction started by this call."""
    _require_idle_source(source)
    previous_read_only = source.read_only
    started_transaction = False
    try:
        source.read_only = True
        with source.cursor() as cur:
            cur.execute(_SELECT_SOURCE_SQL)
            started_transaction = not source.autocommit
            fetched = cur.fetchall()
        if started_transaction:
            source.rollback()
            started_transaction = False
    except Exception:
        if (
            started_transaction
            or source.info.transaction_status != TransactionStatus.IDLE
        ):
            source.rollback()
        raise
    finally:
        source.read_only = previous_read_only
    return tuple(_as_user_row(row) for row in fetched)


def _read_target_rows(conn: duckdb.DuckDBPyConnection) -> tuple[UserRow, ...]:
    fetched = conn.execute(_SELECT_TARGET_SQL).fetchall()
    return tuple(_as_user_row(row) for row in fetched)


def _as_user_row(row: tuple[object, ...]) -> UserRow:
    user_id, email, display_name, active = row
    if type(user_id) is not int:
        raise TypeError(f"id must be int, got {type(user_id).__name__}")
    if type(email) is not str:
        raise TypeError(f"email must be str, got {type(email).__name__}")
    if display_name is not None and type(display_name) is not str:
        raise TypeError(
            f"display_name must be str or None, got {type(display_name).__name__}"
        )
    if type(active) is not bool:
        raise TypeError(f"active must be bool, got {type(active).__name__}")
    return (user_id, email, display_name, active)


def _diff(
    source_rows: tuple[UserRow, ...],
    dest_rows: tuple[UserRow, ...],
) -> tuple[list[UserRow], list[UserRow], int, int]:
    dest_by_id = {row[0]: row for row in dest_rows}
    source_ids = {row[0] for row in source_rows}
    inserts: list[UserRow] = []
    updates: list[UserRow] = []
    unchanged = 0
    for row in source_rows:
        existing = dest_by_id.get(row[0])
        if existing is None:
            inserts.append(row)
        elif existing != row:
            updates.append(row)
        else:
            unchanged += 1
    destination_only = sum(1 for row in dest_rows if row[0] not in source_ids)
    return inserts, updates, unchanged, destination_only


def _write_user_rows(
    conn: duckdb.DuckDBPyConnection,
    inserts: list[UserRow],
    updates: list[UserRow],
) -> None:
    """Apply bound inserts and updates. Later tasks may instrument this writer."""
    for row in inserts:
        conn.execute(_INSERT_SQL, row)
    for user_id, email, display_name, active in updates:
        conn.execute(_UPDATE_SQL, (email, display_name, active, user_id))
