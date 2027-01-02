"""PostgreSQL to DuckDB replication for the user table.

``sync_users`` is the full-scan baseline. ``sync_user_ranges`` applies
changed source ranges using saved source hashes. The incremental path
reuses the T010 checkpoint store and T011 PostgreSQL reader; it does not
reimplement storage or encoding.
"""

from __future__ import annotations

import json
import sys
import threading
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

import duckdb
import psycopg
from psycopg.pq import TransactionStatus

from tollipon.checkpoints import (
    MissingBindingError,
    RangeCheckpoint,
    canonical_source_table,
    ensure_target_table,
    initialize_schema,
    load_binding,
    load_checkpoints,
    replace_checkpoint,
    resolve_target_table,
    retire_range,
    target_table_exists,
    transition_binding,
)
from tollipon.postgres_user_ranges import (
    ENCODING_VERSION,
    PROJECTED_COLUMNS,
    RANGE_SCHEME,
    SOURCE_TABLE,
    PostgresUserRangeReader,
    RangeSummary,
    clipped_range_bounds,
    range_id_for_key,
)

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

_MANAGED_SQL = """
SELECT 1 FROM duckdb_tables()
WHERE database_name = current_database() AND lower(schema_name) = 'tollipon'
AND lower(table_name) IN ('target_bindings', 'source_ranges', 'history_binding', 'history_dates', 'event_binding',
                      'change_binding', 'change_dates')
LIMIT 1
""".strip()

_CREATE_TARGET_SQL = """
CREATE TABLE IF NOT EXISTS "user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()

_CREATE_INCREMENTAL_TARGET_SQL = """
CREATE TABLE "user" (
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
_UPSERT_SQL = """
INSERT INTO "user" (id, email, display_name, active)
VALUES (?, ?, ?, ?)
ON CONFLICT (id) DO UPDATE SET
    email = excluded.email,
    display_name = excluded.display_name,
    active = excluded.active
""".strip()

_TARGET_TABLE = '"user"'
_SOURCE_DATABASE_SQL = "SELECT current_database()"
_SOURCE_LOCK_SQL = 'LOCK TABLE public."user" IN ACCESS SHARE MODE'
_SOURCE_COLUMNS_SQL = """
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
_SOURCE_PK_SQL = """
SELECT a.attname
FROM pg_catalog.pg_index AS i
JOIN pg_catalog.pg_attribute AS a
  ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
WHERE i.indrelid = 'public."user"'::regclass
  AND i.indisprimary
ORDER BY a.attnum
""".strip()

_EXPECTED_SOURCE_COLUMNS = (
    ("id", "bigint", True),
    ("email", "character varying", True),
    ("display_name", "character varying", False),
    ("active", "boolean", True),
)
_EXPECTED_TARGET_COLUMNS = (
    ("id", "BIGINT", "NO"),
    ("email", "VARCHAR", "NO"),
    ("display_name", "VARCHAR", "YES"),
    ("active", "BOOLEAN", "NO"),
)

_PROCESS_LOCKS: dict[str, threading.Lock] = {}
_PROCESS_LOCKS_GUARD = threading.Lock()


class IdleSourceRequired(RuntimeError):
    """Raised when a sync call is given a non-idle source connection."""


class InvalidSyncIdentity(ValueError):
    """Raised when job_id or source_id is missing, empty or secret-bearing."""


class UnsupportedSchemaError(RuntimeError):
    """Raised when the source or target schema is not the supported user table."""


class ManagedDestinationError(RuntimeError):
    """The baseline cannot overwrite a checkpoint-managed file."""


class DestinationWriterBusy(RuntimeError):
    """Raised when another writer already owns the destination file."""


class AmbiguousTargetPath(ValueError):
    """Raised when the destination path is a hardlink alias."""


class IncompleteSummaryError(RuntimeError):
    """Raised when source range summaries are not a complete enumeration."""


class PayloadMismatchError(RuntimeError):
    """Raised when fetched payload rows do not match the range summary."""


@dataclass(frozen=True, slots=True)
class SyncResult:
    """Integer counts from one full-scan apply."""

    inserted: int
    updated: int
    unchanged: int
    destination_only: int


@dataclass(frozen=True, slots=True)
class RangeSyncResult:
    """Integer counts from one incremental range apply."""

    ranges_skipped: int
    ranges_applied: int
    ranges_emptied: int
    rows_fetched: int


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
    path = _canonical_destination_path(target)
    with _hold_destination_writer(path), closing(_open_destination(path)) as conn:
        conn.begin()
        try:
            if conn.execute(_MANAGED_SQL).fetchall():
                raise ManagedDestinationError("use a separate file for the full-scan baseline")
            source_rows = _read_source_rows(source)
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
    return SyncResult(
        inserted=len(inserts),
        updated=len(updates),
        unchanged=unchanged,
        destination_only=destination_only,
    )


def sync_user_ranges(
    source: psycopg.Connection,
    target: Path,
    *,
    job_id: str,
    source_id: str,
) -> RangeSyncResult:
    """Apply changed ``public."user"`` ranges into a DuckDB replica file.

    ``job_id`` is the stable source-to-replica binding. ``source_id`` is an
    explicit stable, non-secret operator identity for the logical source; it
    is never inferred from host, credentials or the connection string.

    The caller owns ``source`` and must present it idle. Exclusive destination
    writer ownership is acquired for the whole run before the source snapshot
    is opened. Schema and scope are validated before saved progress is
    trusted. Each changed range upserts payload rows and replaces its
    checkpoint in one destination transaction. Unchanged ranges are skipped
    without payload fetches, replica scans or metadata rewrites. Emptied
    ranges retire only checkpoint metadata and keep destination rows.
    On error the active destination transaction is rolled back and the run
    stops; earlier committed ranges remain valid. A retry takes a fresh
    source snapshot and reads persisted progress, including after a lost
    commit acknowledgement.
    """
    identity_job = _require_run_identity(job_id, "job_id")
    identity_source = _require_run_identity(source_id, "source_id")
    _require_idle_source(source, action="sync_user_ranges")
    destination = _canonical_destination_path(target)

    with _hold_destination_writer(destination):
        conn: duckdb.DuckDBPyConnection | None = None
        reader: PostgresUserRangeReader | None = None
        try:
            # Take the DuckDB file lock before the source snapshot. Opening a
            # missing file creates an empty database; table/progress mutation
            # still waits until the source schema is accepted.
            conn = _open_destination(destination)
            reader = PostgresUserRangeReader(source)
            reader.open()
            database = _validate_source_schema_in_snapshot(source)
            scope_version = derive_scope_version(
                source_id=identity_source, database=database
            )
            _prepare_destination(
                conn,
                job_id=identity_job,
                scope_version=scope_version,
            )
            return _apply_ranges(
                conn,
                reader,
                job_id=identity_job,
                scope_version=scope_version,
            )
        finally:
            _cleanup_run(reader, conn)


def derive_scope_version(*, source_id: str, database: str) -> str:
    """Return the deterministic scope identity for the fixed user mapping."""
    identity = _require_run_identity(source_id, "source_id")
    database_name = _require_run_identity(database, "database")
    payload = {
        "columns": [
            {"name": name, "nullable": not required, "type": data_type}
            for name, data_type, required in _EXPECTED_SOURCE_COLUMNS
        ],
        "database": database_name,
        "encoding": ENCODING_VERSION,
        "filter": None,
        "kind": "tollipon-user-scope-v1",
        "mapping": list(PROJECTED_COLUMNS),
        "range_scheme": RANGE_SCHEME,
        "source_id": identity,
        "source_table": SOURCE_TABLE,
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _require_idle_source(
    source: psycopg.Connection, *, action: str = "sync_users"
) -> None:
    """Reject a caller-owned source that already has a transaction."""
    status = source.info.transaction_status
    if status != TransactionStatus.IDLE:
        raise IdleSourceRequired(
            f"{action} requires an idle source connection with no open "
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


def _require_run_identity(value: object, field: str) -> str:
    if type(value) is not str:
        raise InvalidSyncIdentity(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidSyncIdentity(f"{field} must be a non-empty stable identity")
    lowered = text.lower()
    markers = ("://", "password=", "pwd=", "secret=", "token=")
    if any(marker in lowered for marker in markers) or "\n" in text:
        raise InvalidSyncIdentity(
            f"{field} must be a non-secret identity, not a credential "
            "or connection string"
        )
    return text


def _canonical_destination_path(target: Path) -> Path:
    path = Path(target).expanduser()
    resolved = path.resolve()
    if resolved.exists():
        if not resolved.is_file():
            raise AmbiguousTargetPath(
                f"destination {resolved} is not a regular file"
            )
        if resolved.stat().st_nlink > 1:
            raise AmbiguousTargetPath(
                "destination hardlink aliases are not supported; "
                f"{resolved} has multiple directory entries"
            )
    return resolved


@contextmanager
def _hold_destination_writer(path: Path) -> Iterator[None]:
    key = str(path)
    with _PROCESS_LOCKS_GUARD:
        lock = _PROCESS_LOCKS.setdefault(key, threading.Lock())
    if not lock.acquire(blocking=False):
        raise DestinationWriterBusy(
            f"destination {path} already has an exclusive writer"
        )
    try:
        yield
    finally:
        lock.release()


def _open_destination(path: Path) -> duckdb.DuckDBPyConnection:
    try:
        return duckdb.connect(str(path))
    except duckdb.Error as exc:
        message = str(exc).lower()
        if "lock" in message:
            raise DestinationWriterBusy(
                f"destination {path} is locked by another writer"
            ) from exc
        raise


def _cleanup_run(
    reader: PostgresUserRangeReader | None,
    conn: duckdb.DuckDBPyConnection | None,
) -> None:
    """Close source snapshot and destination, preserving every error."""
    primary = sys.exception()
    cleanup_errors: list[Exception] = []
    if reader is not None:
        try:
            reader.close()
        except Exception as exc:  # noqa: BLE001
            cleanup_errors.append(exc)
    if conn is not None:
        try:
            conn.close()
        except Exception as exc:  # noqa: BLE001
            cleanup_errors.append(exc)
    if not cleanup_errors:
        return
    errors: list[BaseException] = []
    if primary is not None:
        errors.append(primary)
    errors.extend(cleanup_errors)
    if len(errors) == 1:
        raise errors[0]
    raise BaseExceptionGroup(
        "incremental sync failed and cleanup also failed",
        errors,
    )


def _snapshot_query(
    source: psycopg.Connection, sql: str
) -> list[tuple[object, ...]]:
    if source.info.transaction_status != TransactionStatus.INTRANS:
        raise UnsupportedSchemaError(
            "source schema validation requires the open range snapshot"
        )
    with source.cursor() as cur:
        cur.execute(sql)
        if cur.description is None:
            return []
        rows = cur.fetchall()
    return [tuple(row) for row in rows]


def _validate_source_schema_in_snapshot(source: psycopg.Connection) -> str:
    """Validate relation, types, nullability and PK inside the owned snapshot."""
    try:
        _snapshot_query(source, _SOURCE_LOCK_SQL)
        database_rows = _snapshot_query(source, _SOURCE_DATABASE_SQL)
        columns = _snapshot_query(source, _SOURCE_COLUMNS_SQL)
        primary_key = _snapshot_query(source, _SOURCE_PK_SQL)
    except psycopg.Error as exc:
        raise UnsupportedSchemaError(
            'source table public."user" is missing or unreadable'
        ) from exc
    if len(database_rows) != 1 or type(database_rows[0][0]) is not str:
        raise UnsupportedSchemaError("source database identity is unavailable")
    actual_columns = tuple(
        (str(name), str(data_type), bool(not_null))
        for name, data_type, not_null in columns
    )
    if actual_columns != _EXPECTED_SOURCE_COLUMNS:
        raise UnsupportedSchemaError(
            "source schema does not match the supported public.\"user\" "
            f"columns and types: {actual_columns!r}"
        )
    pk_names = tuple(str(row[0]) for row in primary_key)
    if pk_names != ("id",):
        raise UnsupportedSchemaError(
            f'source table public."user" primary key must be id, got {pk_names!r}'
        )
    return database_rows[0][0]


def _validate_target_schema(conn: duckdb.DuckDBPyConnection) -> None:
    catalog = conn.execute("SELECT current_database()").fetchone()
    if catalog is None or type(catalog[0]) is not str:
        raise UnsupportedSchemaError("destination catalog is unavailable")
    rows = conn.execute(
        """
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_catalog = ? AND table_schema = 'main' AND table_name = 'user'
        ORDER BY ordinal_position
        """,
        [catalog[0]],
    ).fetchall()
    if not rows:
        rows = [
            row[1:]
            for row in conn.execute(
                """
                SELECT table_catalog, column_name, data_type, is_nullable,
                       table_schema, table_name
                FROM information_schema.columns
                ORDER BY ordinal_position
                """
            ).fetchall()
            if str(row[4]).lower() == "main" and str(row[5]).lower() == "user"
        ]
    actual = tuple(
        (str(name).lower(), str(data_type).upper(), str(nullable).upper())
        for name, data_type, nullable in rows
    )
    if actual != _EXPECTED_TARGET_COLUMNS:
        raise UnsupportedSchemaError(
            'destination schema does not match the supported "user" '
            f"columns and types: {actual!r}"
        )
    pk_rows = conn.execute(
        """
        SELECT constraint_column_names
        FROM duckdb_constraints()
        WHERE constraint_type = 'PRIMARY KEY'
          AND lower(schema_name) = 'main'
          AND lower(table_name) = 'user'
        """
    ).fetchall()
    pk_matches = [
        tuple(str(col).lower() for col in columns) for (columns,) in pk_rows
    ]
    if pk_matches != [("id",)]:
        raise UnsupportedSchemaError(
            f'destination table "user" primary key must be id, got {pk_matches!r}'
        )


def _prepare_destination(
    conn: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    scope_version: str,
) -> None:
    canonical = resolve_target_table(conn, _TARGET_TABLE)
    present = target_table_exists(conn, canonical)
    if present:
        _validate_target_schema(conn)
    conn.begin()
    try:
        initialize_schema(conn)
        created = ensure_target_table(
            conn, canonical, _CREATE_INCREMENTAL_TARGET_SQL
        )
        if created or not present:
            _validate_target_schema(conn)
        binding = load_binding(conn, canonical)
        desired = (job_id, canonical_source_table(SOURCE_TABLE), scope_version)
        current = None
        if binding is not None:
            current = (binding.job_id, binding.source_table, binding.scope_version)
        if current != desired:
            transition_binding(
                conn,
                target_table=canonical,
                job_id=job_id,
                source_table=SOURCE_TABLE,
                scope_version=scope_version,
            )
        conn.commit()
    except Exception:
        _rollback_destination_transaction(conn)
        raise


def _apply_ranges(
    conn: duckdb.DuckDBPyConnection,
    reader: PostgresUserRangeReader,
    *,
    job_id: str,
    scope_version: str,
) -> RangeSyncResult:
    summaries = _complete_summaries(reader)
    canonical = resolve_target_table(conn, _TARGET_TABLE)
    try:
        checkpoints = load_checkpoints(conn, canonical)
    except MissingBindingError:
        checkpoints = ()
    saved = {checkpoint.range_id: checkpoint for checkpoint in checkpoints}
    current = {summary.range_id: summary for summary in summaries}
    skipped = 0
    applied = 0
    emptied = 0
    rows_fetched = 0
    for range_id in sorted(set(saved) | set(current)):
        summary = current.get(range_id)
        checkpoint = saved.get(range_id)
        if summary is None:
            _retire_emptied_range(conn, canonical, range_id)
            emptied += 1
            continue
        if _checkpoint_matches(checkpoint, summary, scope_version):
            skipped += 1
            continue
        payload = reader.fetch_range(range_id)
        _assert_payload_matches(range_id, summary, payload)
        _commit_applied_range(
            conn,
            payload,
            RangeCheckpoint(
                job_id=job_id,
                source_table=SOURCE_TABLE,
                target_table=canonical,
                scope_version=scope_version,
                range_id=range_id,
                source_sha256=summary.source_sha256,
                source_count=summary.source_count,
            ),
        )
        applied += 1
        rows_fetched += len(payload)
    return RangeSyncResult(
        ranges_skipped=skipped,
        ranges_applied=applied,
        ranges_emptied=emptied,
        rows_fetched=rows_fetched,
    )


def _complete_summaries(
    reader: PostgresUserRangeReader,
) -> tuple[RangeSummary, ...]:
    try:
        summaries = reader.summaries()
    except RuntimeError as exc:
        if "incomplete" in str(exc) or "envelope" in str(exc):
            raise IncompleteSummaryError(str(exc)) from exc
        raise
    seen: set[int] = set()
    previous: int | None = None
    for summary in summaries:
        if type(summary.range_id) is not int:
            raise IncompleteSummaryError("summary range_id must be an integer")
        if summary.range_id in seen:
            raise IncompleteSummaryError(
                f"summary enumeration repeated range {summary.range_id}"
            )
        if previous is not None and summary.range_id < previous:
            raise IncompleteSummaryError(
                "summary enumeration is not in range order"
            )
        if (
            type(summary.source_sha256) is not bytes
            or len(summary.source_sha256) != 32
        ):
            raise IncompleteSummaryError(
                f"range {summary.range_id} digest is incomplete"
            )
        if type(summary.source_count) is not int or summary.source_count <= 0:
            raise IncompleteSummaryError(
                f"range {summary.range_id} count is incomplete"
            )
        seen.add(summary.range_id)
        previous = summary.range_id
    return summaries


def _checkpoint_matches(
    checkpoint: RangeCheckpoint | None,
    summary: RangeSummary,
    scope_version: str,
) -> bool:
    if checkpoint is None:
        return False
    return (
        checkpoint.scope_version == scope_version
        and checkpoint.source_count == summary.source_count
        and checkpoint.source_sha256 == summary.source_sha256
    )


def _assert_payload_matches(
    range_id: int,
    summary: RangeSummary,
    payload: tuple[UserRow, ...],
) -> None:
    if len(payload) != summary.source_count:
        raise PayloadMismatchError(
            f"range {range_id} payload count {len(payload)} "
            f"does not match summary count {summary.source_count}"
        )
    lower, upper = clipped_range_bounds(range_id)
    seen: set[int] = set()
    for row in payload:
        user_id = row[0]
        if user_id < lower or user_id > upper or range_id_for_key(user_id) != range_id:
            raise PayloadMismatchError(
                f"payload key {user_id} is outside range {range_id} "
                f"bounds [{lower}, {upper}]"
            )
        if user_id in seen:
            raise PayloadMismatchError(
                f"range {range_id} payload repeated key {user_id}"
            )
        seen.add(user_id)


def _commit_applied_range(
    conn: duckdb.DuckDBPyConnection,
    payload: tuple[UserRow, ...],
    checkpoint: RangeCheckpoint,
) -> None:
    conn.begin()
    try:
        for row in payload:
            conn.execute(_UPSERT_SQL, row)
        replace_checkpoint(conn, checkpoint)
        conn.commit()
    except Exception:
        _rollback_destination_transaction(conn)
        raise


def _retire_emptied_range(
    conn: duckdb.DuckDBPyConnection, target_table: str, range_id: int
) -> None:
    conn.begin()
    try:
        retire_range(conn, target_table=target_table, range_id=range_id)
        conn.commit()
    except Exception:
        _rollback_destination_transaction(conn)
        raise


def _rollback_destination_transaction(conn: duckdb.DuckDBPyConnection) -> None:
    """Undo an open destination transaction if one is still active.

    DuckDB raises when rollback is requested after a successful commit. A
    lost commit acknowledgement can surface as an error even though rows
    and progress already persisted; durable state is then left intact so
    the next run can read committed progress before deciding what to
    repeat.
    """
    try:
        conn.rollback()
    except duckdb.TransactionException as exc:
        if "no transaction is active" in str(exc).lower():
            return
        raise
