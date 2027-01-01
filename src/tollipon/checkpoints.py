"""Durable DuckDB storage for saved source-range checkpoints.

The replica table, ``tollipon.source_ranges`` and ``tollipon.target_bindings``
live in the same destination file. Mutations join the caller's transaction and
never commit or roll back independently. Missing or incompatible state fails
closed and never counts as a match.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

DIGEST_SIZE = 32
_MIN_INT64 = -(2**63)
_MAX_INT64 = 2**63 - 1
_SCHEMA = "tollipon"
_BINDINGS = "tollipon.target_bindings"
_RANGES = "tollipon.source_ranges"

_CREATE_SCHEMA_SQL = "CREATE SCHEMA IF NOT EXISTS tollipon"
_CREATE_BINDINGS_SQL = """
CREATE TABLE IF NOT EXISTS tollipon.target_bindings (
    target_table VARCHAR PRIMARY KEY,
    job_id VARCHAR NOT NULL,
    source_table VARCHAR NOT NULL,
    scope_version VARCHAR NOT NULL
)
""".strip()
_CREATE_RANGES_SQL = """
CREATE TABLE IF NOT EXISTS tollipon.source_ranges (
    job_id VARCHAR NOT NULL,
    source_table VARCHAR NOT NULL,
    target_table VARCHAR NOT NULL,
    scope_version VARCHAR NOT NULL,
    range_id BIGINT NOT NULL,
    source_sha256 BLOB NOT NULL,
    source_count BIGINT NOT NULL,
    PRIMARY KEY (job_id, source_table, target_table, range_id)
)
""".strip()

_BINDING_COLUMNS = ("target_table", "job_id", "source_table", "scope_version")
_RANGE_COLUMNS = (
    "job_id",
    "source_table",
    "target_table",
    "scope_version",
    "range_id",
    "source_sha256",
    "source_count",
)


class CheckpointStoreError(RuntimeError):
    """Base error for fail-closed checkpoint storage."""


class InvalidCheckpointValue(CheckpointStoreError):
    """Raised when a caller supplies an illegal checkpoint or identity value."""


class MissingBindingError(CheckpointStoreError):
    """Raised when progress is requested for a target with no active binding."""


class MalformedCheckpointState(CheckpointStoreError):
    """Raised when persisted metadata cannot be reused safely."""


@dataclass(frozen=True, slots=True)
class TargetBinding:
    """Active job and scope bound to one canonical destination table."""

    target_table: str
    job_id: str
    source_table: str
    scope_version: str


@dataclass(frozen=True, slots=True)
class RangeCheckpoint:
    """Saved source digest, count and signed bucket for one binding."""

    job_id: str
    source_table: str
    target_table: str
    scope_version: str
    range_id: int
    source_sha256: bytes
    source_count: int


def initialize_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create checkpoint metadata tables in the caller's transaction."""
    conn.execute(_CREATE_SCHEMA_SQL)
    conn.execute(_CREATE_BINDINGS_SQL)
    conn.execute(_CREATE_RANGES_SQL)
    _require_compatible_schema(conn)


def canonical_target_table(name: str) -> str:
    """Return the canonical fully qualified DuckDB destination identity."""
    schema, table = _split_table_name(name, default_schema="main")
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def canonical_source_table(name: str) -> str:
    """Return a canonical source table identity without credentials."""
    schema, table = _split_table_name(name, default_schema="public")
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def target_table_exists(conn: duckdb.DuckDBPyConnection, target_table: str) -> bool:
    """Return whether the canonical destination table is present."""
    schema_name, table_name = _unquote_canonical(canonical_target_table(target_table))
    row = conn.execute(
        """
        SELECT 1
        FROM duckdb_tables()
        WHERE schema_name = ? AND table_name = ? AND NOT internal
        """,
        [schema_name, table_name],
    ).fetchone()
    return row is not None


def ensure_target_table(
    conn: duckdb.DuckDBPyConnection,
    target_table: str,
    create_sql: str,
) -> bool:
    """Create an absent destination table and clear surviving checkpoints.

    Returns True when the table was missing and has been created. Existing
    tables are left unchanged. Binding and range rows for a recreated table
    are removed in the same caller transaction.
    """
    _require_compatible_schema(conn)
    canonical = canonical_target_table(target_table)
    if target_table_exists(conn, canonical):
        return False
    if type(create_sql) is not str or not create_sql.strip():
        raise InvalidCheckpointValue("create_sql must be a non-empty CREATE statement")
    conn.execute(create_sql)
    if not target_table_exists(conn, canonical):
        raise MalformedCheckpointState(
            f"recreating {canonical} did not produce the destination table"
        )
    _delete_target_metadata(conn, canonical)
    return True


def load_binding(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> TargetBinding | None:
    """Load the active binding, or None when the registry has no row."""
    _require_compatible_schema(conn)
    canonical = canonical_target_table(target_table)
    rows = conn.execute(
        f"""
        SELECT target_table, job_id, source_table, scope_version
        FROM {_BINDINGS}
        WHERE target_table = ?
        """,
        [canonical],
    ).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise MalformedCheckpointState(
            f"target {canonical} has {len(rows)} binding rows"
        )
    return _binding_from_row(rows[0], expected_target=canonical)


def transition_binding(
    conn: duckdb.DuckDBPyConnection,
    *,
    target_table: str,
    job_id: str,
    source_table: str,
    scope_version: str,
) -> TargetBinding:
    """Establish the active binding, invalidating prior target checkpoints.

    A job, source or scope change deletes every checkpoint for the canonical
    target before the new binding is written. The same active binding is a
    no-op. The caller commits or rolls back this transition.
    """
    _require_compatible_schema(conn)
    requested = TargetBinding(
        target_table=canonical_target_table(target_table),
        job_id=_require_identity(job_id, "job_id"),
        source_table=canonical_source_table(source_table),
        scope_version=_require_identity(scope_version, "scope_version"),
    )
    current = load_binding(conn, requested.target_table)
    if current == requested:
        _assert_ranges_match_binding(conn, requested)
        return current
    conn.execute(
        f"DELETE FROM {_RANGES} WHERE target_table = ?",
        [requested.target_table],
    )
    conn.execute(
        f"DELETE FROM {_BINDINGS} WHERE target_table = ?",
        [requested.target_table],
    )
    conn.execute(
        f"""
        INSERT INTO {_BINDINGS}
            (target_table, job_id, source_table, scope_version)
        VALUES (?, ?, ?, ?)
        """,
        [
            requested.target_table,
            requested.job_id,
            requested.source_table,
            requested.scope_version,
        ],
    )
    return requested


def load_checkpoints(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> tuple[RangeCheckpoint, ...]:
    """Load checkpoints for the active binding. Missing binding fails closed."""
    _require_compatible_schema(conn)
    canonical = canonical_target_table(target_table)
    binding = load_binding(conn, canonical)
    leftover = _load_range_rows(conn, canonical)
    if binding is None:
        if leftover:
            raise MalformedCheckpointState(
                f"target {canonical} has checkpoints without an active binding"
            )
        raise MissingBindingError(
            f"target {canonical} has no active binding; bootstrap from the source"
        )
    checkpoints = tuple(_checkpoint_from_row(row) for row in leftover)
    for checkpoint in checkpoints:
        _assert_checkpoint_matches_binding(checkpoint, binding)
    return checkpoints


def replace_checkpoint(
    conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
) -> None:
    """Insert or replace one range checkpoint for the active binding."""
    _require_compatible_schema(conn)
    validated = _validate_checkpoint(checkpoint)
    binding = _require_binding(conn, validated.target_table)
    _assert_checkpoint_matches_binding(validated, binding)
    conn.execute(
        f"""
        DELETE FROM {_RANGES}
        WHERE job_id = ? AND source_table = ? AND target_table = ? AND range_id = ?
        """,
        [
            validated.job_id,
            validated.source_table,
            validated.target_table,
            validated.range_id,
        ],
    )
    conn.execute(
        f"""
        INSERT INTO {_RANGES} (
            job_id, source_table, target_table, scope_version,
            range_id, source_sha256, source_count
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            validated.job_id,
            validated.source_table,
            validated.target_table,
            validated.scope_version,
            validated.range_id,
            validated.source_sha256,
            validated.source_count,
        ],
    )


def retire_range(
    conn: duckdb.DuckDBPyConnection, *, target_table: str, range_id: int
) -> None:
    """Retire one previously populated range for the active binding."""
    _require_compatible_schema(conn)
    binding = _require_binding(conn, canonical_target_table(target_table))
    bucket = _require_range_id(range_id)
    conn.execute(
        f"""
        DELETE FROM {_RANGES}
        WHERE job_id = ? AND source_table = ? AND target_table = ? AND range_id = ?
        """,
        [binding.job_id, binding.source_table, binding.target_table, bucket],
    )


def invalidate_range(
    conn: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    source_table: str,
    target_table: str,
    range_id: int,
) -> None:
    """Explicitly invalidate one job, table pair and range."""
    _require_compatible_schema(conn)
    conn.execute(
        f"""
        DELETE FROM {_RANGES}
        WHERE job_id = ? AND source_table = ? AND target_table = ? AND range_id = ?
        """,
        [
            _require_identity(job_id, "job_id"),
            canonical_source_table(source_table),
            canonical_target_table(target_table),
            _require_range_id(range_id),
        ],
    )


def invalidate_table(
    conn: duckdb.DuckDBPyConnection,
    *,
    job_id: str,
    source_table: str,
    target_table: str,
) -> None:
    """Explicitly invalidate every range for one job and table mapping."""
    _require_compatible_schema(conn)
    conn.execute(
        f"""
        DELETE FROM {_RANGES}
        WHERE job_id = ? AND source_table = ? AND target_table = ?
        """,
        [
            _require_identity(job_id, "job_id"),
            canonical_source_table(source_table),
            canonical_target_table(target_table),
        ],
    )


def invalidate_job(conn: duckdb.DuckDBPyConnection, *, job_id: str) -> None:
    """Explicitly invalidate every checkpoint and binding for one job."""
    _require_compatible_schema(conn)
    identity = _require_identity(job_id, "job_id")
    conn.execute(f"DELETE FROM {_RANGES} WHERE job_id = ?", [identity])
    conn.execute(f"DELETE FROM {_BINDINGS} WHERE job_id = ?", [identity])


def invalidate_progress(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> None:
    """Clear saved ranges after a target restore, truncation or replacement."""
    _require_compatible_schema(conn)
    canonical = canonical_target_table(target_table)
    conn.execute(f"DELETE FROM {_RANGES} WHERE target_table = ?", [canonical])


def _require_compatible_schema(conn: duckdb.DuckDBPyConnection) -> None:
    tables = {
        row[0]
        for row in conn.execute(
            """
            SELECT table_name
            FROM duckdb_tables()
            WHERE schema_name = ? AND NOT internal
            """,
            [_SCHEMA],
        ).fetchall()
    }
    if "target_bindings" not in tables or "source_ranges" not in tables:
        raise MalformedCheckpointState(
            "checkpoint schema is missing; initialize metadata before use"
        )
    _require_columns(conn, "target_bindings", _BINDING_COLUMNS)
    _require_columns(conn, "source_ranges", _RANGE_COLUMNS)


def _require_columns(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    expected: tuple[str, ...],
) -> None:
    rows = conn.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = ? AND table_name = ?
        ORDER BY ordinal_position
        """,
        [_SCHEMA, table_name],
    ).fetchall()
    actual = tuple(row[0] for row in rows)
    if actual != expected:
        raise MalformedCheckpointState(
            f"tollipon.{table_name} has incompatible columns {actual!r}"
        )


def _require_binding(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> TargetBinding:
    binding = load_binding(conn, target_table)
    if binding is None:
        leftover = _load_range_rows(conn, canonical_target_table(target_table))
        if leftover:
            raise MalformedCheckpointState(
                f"target {target_table} has checkpoints without an active binding"
            )
        raise MissingBindingError(
            f"target {canonical_target_table(target_table)} has no active binding"
        )
    return binding


def _assert_ranges_match_binding(
    conn: duckdb.DuckDBPyConnection, binding: TargetBinding
) -> None:
    for row in _load_range_rows(conn, binding.target_table):
        _assert_checkpoint_matches_binding(_checkpoint_from_row(row), binding)


def _assert_checkpoint_matches_binding(
    checkpoint: RangeCheckpoint, binding: TargetBinding
) -> None:
    if (
        checkpoint.job_id != binding.job_id
        or checkpoint.source_table != binding.source_table
        or checkpoint.target_table != binding.target_table
        or checkpoint.scope_version != binding.scope_version
    ):
        raise MalformedCheckpointState(
            "saved checkpoint does not match the active target binding"
        )


def _load_range_rows(
    conn: duckdb.DuckDBPyConnection, canonical_target: str
) -> list[tuple[object, ...]]:
    return conn.execute(
        f"""
        SELECT job_id, source_table, target_table, scope_version,
               range_id, source_sha256, source_count
        FROM {_RANGES}
        WHERE target_table = ?
        ORDER BY range_id
        """,
        [canonical_target],
    ).fetchall()


def _delete_target_metadata(
    conn: duckdb.DuckDBPyConnection, canonical_target: str
) -> None:
    conn.execute(
        f"DELETE FROM {_RANGES} WHERE target_table = ?",
        [canonical_target],
    )
    conn.execute(
        f"DELETE FROM {_BINDINGS} WHERE target_table = ?",
        [canonical_target],
    )


def _binding_from_row(
    row: tuple[object, ...], *, expected_target: str
) -> TargetBinding:
    if len(row) != 4:
        raise MalformedCheckpointState("binding row has an unexpected width")
    target_table, job_id, source_table, scope_version = row
    binding = TargetBinding(
        target_table=_require_stored_identity(target_table, "target_table"),
        job_id=_require_stored_identity(job_id, "job_id"),
        source_table=_require_stored_identity(source_table, "source_table"),
        scope_version=_require_stored_identity(scope_version, "scope_version"),
    )
    if binding.target_table != expected_target:
        raise MalformedCheckpointState("binding target identity is not canonical")
    if canonical_target_table(binding.target_table) != binding.target_table:
        raise MalformedCheckpointState("binding target identity is not canonical")
    if canonical_source_table(binding.source_table) != binding.source_table:
        raise MalformedCheckpointState("binding source identity is not canonical")
    return binding


def _checkpoint_from_row(row: tuple[object, ...]) -> RangeCheckpoint:
    if len(row) != 7:
        raise MalformedCheckpointState("checkpoint row has an unexpected width")
    (
        job_id,
        source_table,
        target_table,
        scope_version,
        range_id,
        source_sha256,
        source_count,
    ) = row
    try:
        return _validate_checkpoint(
            RangeCheckpoint(
                job_id=_require_stored_identity(job_id, "job_id"),
                source_table=_require_stored_identity(source_table, "source_table"),
                target_table=_require_stored_identity(target_table, "target_table"),
                scope_version=_require_stored_identity(
                    scope_version, "scope_version"
                ),
                range_id=_require_range_id(range_id),
                source_sha256=_require_digest(source_sha256),
                source_count=_require_count(source_count),
            )
        )
    except InvalidCheckpointValue as exc:
        raise MalformedCheckpointState(str(exc)) from exc


def _validate_checkpoint(checkpoint: RangeCheckpoint) -> RangeCheckpoint:
    if not isinstance(checkpoint, RangeCheckpoint):
        raise InvalidCheckpointValue("checkpoint must be a RangeCheckpoint")
    return RangeCheckpoint(
        job_id=_require_identity(checkpoint.job_id, "job_id"),
        source_table=canonical_source_table(checkpoint.source_table),
        target_table=canonical_target_table(checkpoint.target_table),
        scope_version=_require_identity(checkpoint.scope_version, "scope_version"),
        range_id=_require_range_id(checkpoint.range_id),
        source_sha256=_require_digest(checkpoint.source_sha256),
        source_count=_require_count(checkpoint.source_count),
    )


def _require_digest(value: object) -> bytes:
    if isinstance(value, memoryview):
        digest = value.tobytes()
    elif isinstance(value, bytearray):
        digest = bytes(value)
    elif type(value) is bytes:
        digest = value
    else:
        raise InvalidCheckpointValue(
            f"source_sha256 must be {DIGEST_SIZE} raw bytes, "
            f"got {type(value).__name__}"
        )
    if len(digest) != DIGEST_SIZE:
        raise InvalidCheckpointValue(
            f"source_sha256 must be {DIGEST_SIZE} bytes, got {len(digest)}"
        )
    return digest


def _require_count(value: object) -> int:
    if type(value) is not int:
        raise InvalidCheckpointValue(
            f"source_count must be an integer, got {type(value).__name__}"
        )
    if value < 0:
        raise InvalidCheckpointValue("source_count must not be negative")
    if value > _MAX_INT64:
        raise InvalidCheckpointValue("source_count exceeds signed 64-bit range")
    return value


def _require_range_id(value: object) -> int:
    if type(value) is not int:
        raise InvalidCheckpointValue(
            f"range_id must be an integer, got {type(value).__name__}"
        )
    if value < _MIN_INT64 or value > _MAX_INT64:
        raise InvalidCheckpointValue("range_id exceeds signed 64-bit range")
    return value


def _require_identity(value: object, field: str) -> str:
    if type(value) is not str:
        raise InvalidCheckpointValue(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidCheckpointValue(f"{field} must be non-empty")
    _reject_credentials(text, field)
    return text


def _require_stored_identity(value: object, field: str) -> str:
    try:
        return _require_identity(value, field)
    except InvalidCheckpointValue as exc:
        raise MalformedCheckpointState(str(exc)) from exc


def _reject_credentials(value: str, field: str) -> None:
    lowered = value.lower()
    markers = ("://", "password=", "pwd=", "secret=", "token=")
    if any(marker in lowered for marker in markers) or "\n" in value:
        raise InvalidCheckpointValue(
            f"{field} must not contain credentials or connection strings"
        )


def _split_table_name(name: str, *, default_schema: str) -> tuple[str, str]:
    text = _require_identity(name, "table name")
    parts = _parse_qualified_name(text)
    if len(parts) == 1:
        return default_schema, parts[0]
    if len(parts) == 2:
        return parts[0], parts[1]
    raise InvalidCheckpointValue(
        f"table name {name!r} must be schema-qualified or a single identifier"
    )


def _parse_qualified_name(name: str) -> list[str]:
    parts: list[str] = []
    index = 0
    length = len(name)
    while index < length:
        if name[index] == '"':
            index += 1
            chars: list[str] = []
            while index < length:
                if name[index] == '"':
                    if index + 1 < length and name[index + 1] == '"':
                        chars.append('"')
                        index += 2
                        continue
                    index += 1
                    break
                chars.append(name[index])
                index += 1
            else:
                raise InvalidCheckpointValue(f"unterminated quoted identifier in {name!r}")
            ident = "".join(chars)
            if not ident:
                raise InvalidCheckpointValue("quoted identifier must be non-empty")
            parts.append(ident)
        else:
            start = index
            while index < length and name[index] != ".":
                if name[index] in {'"', " ", "\t"}:
                    raise InvalidCheckpointValue(
                        f"invalid unquoted identifier in {name!r}"
                    )
                index += 1
            ident = name[start:index]
            if not ident:
                raise InvalidCheckpointValue(f"empty identifier in {name!r}")
            parts.append(ident)
        if index == length:
            break
        if name[index] != ".":
            raise InvalidCheckpointValue(f"invalid table name {name!r}")
        index += 1
        if index == length:
            raise InvalidCheckpointValue(f"invalid table name {name!r}")
    if not parts:
        raise InvalidCheckpointValue("table name must be non-empty")
    return parts


def _quote_ident(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _unquote_canonical(canonical: str) -> tuple[str, str]:
    schema, table = _parse_qualified_name(canonical)
    return schema, table
