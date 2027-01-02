"""SQL Server to PostgreSQL full-scan replication for the user table.

``sync_sqlserver_users`` opens fresh source and target connections from
caller-supplied factories. Factories must return fresh connections that
use SELECT-only SQL Server credentials. The function establishes
autocommit and READ COMMITTED on the owned source; it does not borrow
caller transactions, hash rows, or provide a generic adapter layer.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import psycopg
from psycopg.pq import TransactionStatus

from tollipon.users import ManagedDestinationError, SyncResult, UserRow

SourceFactory = Callable[[], Any]
TargetFactory = Callable[[], psycopg.Connection]

# Fixed mapping lock for public."user". Not a generic lock service.
_TARGET_LOCK_KEY1 = 84001
_TARGET_LOCK_KEY2 = 1
_TARGET_LOCK_SQL = "SELECT pg_try_advisory_xact_lock(%s, %s)"
_TARGET_RELATION_LOCK_SQL = (
    'LOCK TABLE public."user" IN SHARE ROW EXCLUSIVE MODE'
)

_CREATE_TARGET_SQL = """
CREATE TABLE public."user" (
    id BIGINT PRIMARY KEY,
    email TEXT NOT NULL,
    display_name TEXT,
    active BOOLEAN NOT NULL
)
""".strip()

_SELECT_SOURCE_SQL = """
SELECT id,
       email,
       display_name,
       active,
       CONVERT(varbinary(max), email),
       CONVERT(varbinary(max), display_name)
FROM dbo.[user]
ORDER BY id
""".strip()
_SELECT_TARGET_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)
_INSERT_SQL = (
    'INSERT INTO public."user" (id, email, display_name, active) '
    "VALUES (%s, %s, %s, %s)"
)
_UPDATE_SQL = (
    'UPDATE public."user" SET email = %s, display_name = %s, active = %s '
    "WHERE id = %s"
)
_SOURCE_MODE_SQL = """
SELECT @@TRANCOUNT,
       isolation.transaction_isolation_level
FROM sys.dm_exec_sessions AS isolation
WHERE isolation.session_id = @@SPID
""".strip()
_SET_READ_COMMITTED_SQL = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
_READ_COMMITTED = 2
_TARGET_EXISTS_SQL = """
SELECT 1
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname = 'user'
  AND c.relkind = 'r'
""".strip()
_TARGET_COLUMNS_SQL = """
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
_TARGET_PK_SQL = """
SELECT a.attname
FROM pg_catalog.pg_index AS i
JOIN pg_catalog.pg_attribute AS a
  ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
WHERE i.indrelid = 'public."user"'::regclass
  AND i.indisprimary
ORDER BY a.attnum
""".strip()
_SOURCE_COLUMNS_SQL = """
SELECT c.name, t.name, c.max_length, c.is_nullable
FROM sys.columns AS c
JOIN sys.types AS t ON c.user_type_id = t.user_type_id
JOIN sys.tables AS tb ON c.object_id = tb.object_id
JOIN sys.schemas AS s ON tb.schema_id = s.schema_id
WHERE s.name = N'dbo' AND tb.name = N'user'
ORDER BY c.column_id
""".strip()
_SOURCE_PK_SQL = """
SELECT c.name
FROM sys.indexes AS i
JOIN sys.index_columns AS ic
  ON i.object_id = ic.object_id AND i.index_id = ic.index_id
JOIN sys.columns AS c
  ON ic.object_id = c.object_id AND ic.column_id = c.column_id
JOIN sys.tables AS tb ON i.object_id = tb.object_id
JOIN sys.schemas AS s ON tb.schema_id = s.schema_id
WHERE s.name = N'dbo' AND tb.name = N'user' AND i.is_primary_key = 1
ORDER BY ic.key_ordinal
""".strip()

_EXPECTED_SOURCE_COLUMNS = (
    ("id", "bigint", 8, False),
    ("email", "nvarchar", -1, False),
    ("display_name", "nvarchar", -1, True),
    ("active", "bit", 1, False),
)
_EXPECTED_TARGET_COLUMNS = (
    ("id", "bigint", True),
    ("email", "text", True),
    ("display_name", "text", False),
    ("active", "boolean", True),
)


class IncompatibleSchema(RuntimeError):
    """Raised when the source or target user table does not match the mapping."""


class TargetWriterBusy(RuntimeError):
    """Raised when another sync already holds the public."user" writer lock."""


class UnsupportedSourceValue(ValueError):
    """Raised when a SQL Server value cannot be preserved exactly."""


def sync_sqlserver_users(
    source_factory: SourceFactory,
    target_factory: TargetFactory,
) -> SyncResult:
    """Copy SQL Server ``dbo.[user]`` into PostgreSQL ``public."user"``.

    Each call opens a dedicated source connection and a dedicated target
    connection from the factories, then closes only those connections.
    Factories must supply fresh connections; the source login must be
    SELECT-only. The owned source is switched to autocommit and READ
    COMMITTED before metadata or payload reads. This baseline does not
    claim a multi-query snapshot.

    The target transaction takes a fixed advisory lock before the source
    read so only one writer applies ``public."user"``. If the table
    already exists, a SHARE ROW EXCLUSIVE relation lock is held from
    schema validation through commit so concurrent ALTER cannot change
    the mapping mid-run. Schema creation, inserts and updates share that
    transaction. Destination-only rows are preserved. A busy writer is
    rejected. Errors roll back destination work and propagate.

    External writers or DDL that do not follow this protocol remain
    outside the guarantee except while an active run holds the relation
    lock.
    """
    target = target_factory()
    try:
        _require_idle_target(target)
        _acquire_target_lock(target)
        with target.cursor() as cur:
            cur.execute("SELECT pg_catalog.to_regclass('tollipon.sqlserver_binding')")
            if cur.fetchone()[0] is not None:
                raise ManagedDestinationError("use a separate PostgreSQL database for the baseline")
        source_rows = _read_owned_source(source_factory)
        return _apply_target(target, source_rows)
    except Exception:
        target.rollback()
        raise
    finally:
        target.close()


def _acquire_target_lock(target: psycopg.Connection) -> None:
    with target.cursor() as cur:
        cur.execute(_TARGET_LOCK_SQL, (_TARGET_LOCK_KEY1, _TARGET_LOCK_KEY2))
        row = cur.fetchone()
    if row is None or row[0] is not True:
        raise TargetWriterBusy(
            'another writer already holds the public."user" lock'
        )


def _read_owned_source(source_factory: SourceFactory) -> tuple[UserRow, ...]:
    source = source_factory()
    try:
        _prepare_owned_source(source)
        _validate_source_schema(source)
        return _read_source_rows(source)
    finally:
        source.close()


def _prepare_owned_source(source: Any) -> None:
    autocommit = getattr(source, "autocommit", None)
    if not callable(autocommit):
        raise TypeError(
            "sync_sqlserver_users requires a pymssql source connection "
            "that can enable autocommit"
        )
    autocommit(True)
    with source.cursor() as cur:
        cur.execute(_SET_READ_COMMITTED_SQL)
        cur.execute(_SOURCE_MODE_SQL)
        row = cur.fetchone()
    if row is None:
        raise RuntimeError("SQL Server did not report session isolation")
    trancount, isolation = row
    if int(trancount) != 0:
        raise RuntimeError(
            "SQL Server source session is not in autocommit committed-read "
            f"mode; @@TRANCOUNT is {trancount!r}"
        )
    if int(isolation) != _READ_COMMITTED:
        raise RuntimeError(
            "SQL Server source session is not READ COMMITTED; "
            f"isolation level is {isolation!r}"
        )


def _require_idle_target(target: psycopg.Connection) -> None:
    if target.autocommit:
        raise RuntimeError(
            "sync_sqlserver_users requires a target connection with "
            "autocommit disabled so writes share one transaction"
        )
    status = target.info.transaction_status
    if status != TransactionStatus.IDLE:
        raise RuntimeError(
            "sync_sqlserver_users requires an idle target connection; "
            f"current status is {status.name}"
        )


def _apply_target(
    target: psycopg.Connection, source_rows: tuple[UserRow, ...]
) -> SyncResult:
    _ensure_target_schema(target)
    dest_rows = _read_target_rows(target)
    inserts, updates, unchanged, destination_only = _diff(
        source_rows, dest_rows
    )
    _write_sqlserver_user_rows(target, inserts, updates)
    target.commit()
    return SyncResult(
        inserted=len(inserts),
        updated=len(updates),
        unchanged=unchanged,
        destination_only=destination_only,
    )


def _validate_source_schema(source: Any) -> None:
    with source.cursor() as cur:
        cur.execute(_SOURCE_COLUMNS_SQL)
        columns = tuple(tuple(row) for row in cur.fetchall())
        cur.execute(_SOURCE_PK_SQL)
        primary_key = tuple(row[0] for row in cur.fetchall())
    normalized = tuple(
        (str(name), str(type_name), int(max_length), bool(is_nullable))
        for name, type_name, max_length, is_nullable in columns
    )
    if normalized != _EXPECTED_SOURCE_COLUMNS:
        raise IncompatibleSchema(
            "SQL Server dbo.[user] schema does not match the T004 mapping: "
            f"{normalized!r}"
        )
    if primary_key != ("id",):
        raise IncompatibleSchema(
            "SQL Server dbo.[user] primary key must be id, "
            f"got {primary_key!r}"
        )


def _ensure_target_schema(target: psycopg.Connection) -> None:
    with target.cursor() as cur:
        cur.execute(_TARGET_EXISTS_SQL)
        exists = cur.fetchone() is not None
        if not exists:
            cur.execute(_CREATE_TARGET_SQL)
            return
        cur.execute(_TARGET_RELATION_LOCK_SQL)
        cur.execute(_TARGET_COLUMNS_SQL)
        columns = tuple(
            (str(name), str(type_name), bool(not_null))
            for name, type_name, not_null in cur.fetchall()
        )
        cur.execute(_TARGET_PK_SQL)
        primary_key = tuple(row[0] for row in cur.fetchall())
    if columns != _EXPECTED_TARGET_COLUMNS:
        raise IncompatibleSchema(
            'PostgreSQL public."user" schema does not match the T004 mapping: '
            f"{columns!r}"
        )
    if primary_key != ("id",):
        raise IncompatibleSchema(
            'PostgreSQL public."user" primary key must be id, '
            f"got {primary_key!r}"
        )


def _read_source_rows(source: Any) -> tuple[UserRow, ...]:
    with source.cursor() as cur:
        cur.execute(_SELECT_SOURCE_SQL)
        fetched = cur.fetchall()
    return tuple(_as_sqlserver_user_row(row) for row in fetched)


def _read_target_rows(target: psycopg.Connection) -> tuple[UserRow, ...]:
    with target.cursor() as cur:
        cur.execute(_SELECT_TARGET_SQL)
        fetched = cur.fetchall()
    return tuple(_as_postgres_user_row(row) for row in fetched)


def _as_sqlserver_user_row(row: tuple[object, ...]) -> UserRow:
    if len(row) != 6:
        raise RuntimeError(
            "SQL Server user query must return values and UTF-16 bytes"
        )
    user_id, email, display_name, active, email_bytes, name_bytes = row
    return (
        _as_bigint(user_id),
        _as_required_nvarchar(email, email_bytes, "email"),
        _as_optional_nvarchar(display_name, name_bytes, "display_name"),
        _as_bit(active),
    )


def _as_postgres_user_row(row: tuple[object, ...]) -> UserRow:
    if len(row) != 4:
        raise RuntimeError("PostgreSQL user query must return four columns")
    user_id, email, display_name, active = row
    if type(user_id) is not int:
        raise TypeError(f"id must be int, got {type(user_id).__name__}")
    if type(email) is not str:
        raise TypeError(f"email must be str, got {type(email).__name__}")
    if display_name is not None and type(display_name) is not str:
        raise TypeError(
            "display_name must be str or None, "
            f"got {type(display_name).__name__}"
        )
    if type(active) is not bool:
        raise TypeError(f"active must be bool, got {type(active).__name__}")
    return (user_id, email, display_name, active)


def _as_bigint(value: object) -> int:
    if type(value) is not int:
        raise TypeError(f"id must be int, got {type(value).__name__}")
    return value


def _as_required_nvarchar(
    value: object, raw: object, field: str
) -> str:
    text = _decode_nvarchar(raw, field)
    if type(value) is not str:
        raise TypeError(f"{field} must be str, got {type(value).__name__}")
    if value != text:
        raise UnsupportedSourceValue(
            f"{field} driver text does not match source UTF-16 bytes"
        )
    return text


def _as_optional_nvarchar(
    value: object, raw: object, field: str
) -> str | None:
    if value is None and raw is None:
        return None
    if value is None or raw is None:
        raise UnsupportedSourceValue(
            f"{field} NULL does not match source UTF-16 bytes"
        )
    return _as_required_nvarchar(value, raw, field)


def _decode_nvarchar(raw: object, field: str) -> str:
    if not isinstance(raw, (bytes, bytearray, memoryview)):
        raise TypeError(
            f"{field} UTF-16 bytes must be bytes, got {type(raw).__name__}"
        )
    payload = bytes(raw)
    if len(payload) % 2:
        raise UnsupportedSourceValue(
            f"{field} UTF-16 byte length must be even, got {len(payload)}"
        )
    try:
        return payload.decode("utf-16-le")
    except UnicodeDecodeError as exc:
        raise UnsupportedSourceValue(
            f"{field} contains unsupported UTF-16: {exc}"
        ) from exc


def _as_bit(value: object) -> bool:
    if type(value) is bool:
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    raise TypeError(
        "active must be bool or exact 0/1 BIT, "
        f"got {type(value).__name__} {value!r}"
    )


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


def _write_sqlserver_user_rows(
    conn: psycopg.Connection,
    inserts: list[UserRow],
    updates: list[UserRow],
) -> None:
    """Apply bound inserts and updates. Tests may instrument this writer."""
    with conn.cursor() as cur:
        for row in inserts:
            cur.execute(_INSERT_SQL, row)
        for user_id, email, display_name, active in updates:
            cur.execute(_UPDATE_SQL, (email, display_name, active, user_id))
