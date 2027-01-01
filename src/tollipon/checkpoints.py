"""Durable DuckDB storage for saved source-range checkpoints.

The replica table, ``tollipon.source_ranges`` and ``tollipon.target_bindings``
live in the same destination file. Mutations join the caller's transaction and
never commit or roll back independently. Missing or incompatible state fails
closed and never counts as a match.

Destination identity follows DuckDB rules: identifiers are ASCII
case-insensitive even when quoted, and only a persistent table in the local
file catalog is a managed target. The durable key is the file-relative
schema and table; the current catalog name is used only to qualify SQL and
lookups, so renaming the replica file cannot resurrect old progress. Source
names follow PostgreSQL rules: unquoted identifiers fold to lowercase and
quoted identifiers keep their case.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

DIGEST_SIZE = 32
_MIN_INT64 = -(2**63)
_MAX_INT64 = 2**63 - 1
_SCHEMA = "tollipon"
_RESERVED_CATALOGS = frozenset({"temp", "system"})

_BINDING_COLUMNS = (
    ("target_table", "VARCHAR"),
    ("job_id", "VARCHAR"),
    ("source_table", "VARCHAR"),
    ("scope_version", "VARCHAR"),
)
_RANGE_COLUMNS = (
    ("job_id", "VARCHAR"),
    ("source_table", "VARCHAR"),
    ("target_table", "VARCHAR"),
    ("scope_version", "VARCHAR"),
    ("range_id", "BIGINT"),
    ("source_sha256", "BLOB"),
    ("source_count", "BIGINT"),
)
_BINDING_PK = ("target_table",)
_RANGE_PK = ("job_id", "source_table", "target_table", "range_id")


class CheckpointStoreError(RuntimeError):
    """Base error for fail-closed checkpoint storage."""


class InvalidCheckpointValue(CheckpointStoreError):
    """Raised when a caller supplies an illegal checkpoint or identity value."""


class MissingBindingError(CheckpointStoreError):
    """Raised when progress is requested for a target with no active binding."""


class MissingTargetError(CheckpointStoreError):
    """Raised when the persistent local destination table is absent."""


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
    catalog = _local_catalog(conn)
    schema = _qualify(catalog, _SCHEMA)
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.target_bindings (
            target_table VARCHAR PRIMARY KEY,
            job_id VARCHAR NOT NULL,
            source_table VARCHAR NOT NULL,
            scope_version VARCHAR NOT NULL
        )
        """.strip()
    )
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.source_ranges (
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
    )
    _require_compatible_schema(conn)


def resolve_target_table(conn: duckdb.DuckDBPyConnection, name: str) -> str:
    """Return the canonical file-relative destination identity."""
    _catalog, schema, table = _parse_target_name(conn, name)
    return _qualify(schema, table)


def canonical_source_table(name: str) -> str:
    """Return a PostgreSQL source identity without collapsing quoted names."""
    parts = _parse_qualified_name(name)
    if len(parts) == 1:
        schema_name, table_name = "public", _fold_pg_ident(parts[0][0], parts[0][1])
    elif len(parts) == 2:
        schema_name = _fold_pg_ident(parts[0][0], parts[0][1])
        table_name = _fold_pg_ident(parts[1][0], parts[1][1])
    else:
        raise InvalidCheckpointValue(
            f"source table {name!r} must be schema-qualified or a single identifier"
        )
    return f"{_quote_ident(schema_name)}.{_quote_ident(table_name)}"


def target_table_exists(conn: duckdb.DuckDBPyConnection, target_table: str) -> bool:
    """Return whether the persistent local destination table is present."""
    catalog = _local_catalog(conn)
    schema, table = _unquote_parts(resolve_target_table(conn, target_table))
    return _persistent_table(conn, catalog, schema, table) is not None


def ensure_target_table(
    conn: duckdb.DuckDBPyConnection,
    target_table: str,
    create_sql: str,
) -> bool:
    """Create an absent destination table and clear surviving checkpoints.

    Returns True when the persistent local table was missing and has been
    created. Temporary or attached same-name tables do not count as present.
    Binding and range rows for a recreated table are removed in the same
    caller transaction.
    """
    _require_compatible_schema(conn)
    canonical = resolve_target_table(conn, target_table)
    if target_table_exists(conn, canonical):
        return False
    if type(create_sql) is not str or not create_sql.strip():
        raise InvalidCheckpointValue("create_sql must be a non-empty CREATE statement")
    conn.execute(create_sql)
    if not target_table_exists(conn, canonical):
        raise MalformedCheckpointState(
            f"recreating {canonical} did not produce the persistent local table"
        )
    _delete_target_metadata(conn, canonical)
    return True


def load_binding(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> TargetBinding | None:
    """Load the active binding, or None when the registry has no row."""
    _require_compatible_schema(conn)
    canonical = _require_present_target(conn, target_table)
    rows = conn.execute(
        f"""
        SELECT target_table, job_id, source_table, scope_version
        FROM {_bindings_table(conn)}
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
        target_table=_require_present_target(conn, target_table),
        job_id=_require_identity(job_id, "job_id"),
        source_table=canonical_source_table(source_table),
        scope_version=_require_identity(scope_version, "scope_version"),
    )
    current = load_binding(conn, requested.target_table)
    if current == requested:
        _assert_ranges_match_binding(conn, requested)
        return current
    conn.execute(
        f"DELETE FROM {_ranges_table(conn)} WHERE target_table = ?",
        [requested.target_table],
    )
    conn.execute(
        f"DELETE FROM {_bindings_table(conn)} WHERE target_table = ?",
        [requested.target_table],
    )
    conn.execute(
        f"""
        INSERT INTO {_bindings_table(conn)}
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
    """Load checkpoints for the active binding. Missing state fails closed."""
    _require_compatible_schema(conn)
    canonical = _require_present_target(conn, target_table)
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
    checkpoints = tuple(_checkpoint_from_row(conn, row) for row in leftover)
    seen: set[int] = set()
    for checkpoint in checkpoints:
        _assert_checkpoint_matches_binding(checkpoint, binding)
        if checkpoint.range_id in seen:
            raise MalformedCheckpointState(
                f"target {canonical} has duplicate range_id {checkpoint.range_id}"
            )
        seen.add(checkpoint.range_id)
    return checkpoints


def replace_checkpoint(
    conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
) -> None:
    """Insert or replace one range checkpoint for the active binding."""
    _require_compatible_schema(conn)
    validated = _validate_checkpoint(conn, checkpoint)
    binding = _require_binding(conn, validated.target_table)
    _assert_checkpoint_matches_binding(validated, binding)
    conn.execute(
        f"""
        DELETE FROM {_ranges_table(conn)}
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
        INSERT INTO {_ranges_table(conn)} (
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
    binding = _require_binding(conn, target_table)
    bucket = _require_range_id(range_id)
    conn.execute(
        f"""
        DELETE FROM {_ranges_table(conn)}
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
        DELETE FROM {_ranges_table(conn)}
        WHERE job_id = ? AND source_table = ? AND target_table = ? AND range_id = ?
        """,
        [
            _require_identity(job_id, "job_id"),
            canonical_source_table(source_table),
            resolve_target_table(conn, target_table),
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
        DELETE FROM {_ranges_table(conn)}
        WHERE job_id = ? AND source_table = ? AND target_table = ?
        """,
        [
            _require_identity(job_id, "job_id"),
            canonical_source_table(source_table),
            resolve_target_table(conn, target_table),
        ],
    )


def invalidate_job(conn: duckdb.DuckDBPyConnection, *, job_id: str) -> None:
    """Explicitly invalidate every checkpoint and binding for one job."""
    _require_compatible_schema(conn)
    identity = _require_identity(job_id, "job_id")
    conn.execute(f"DELETE FROM {_ranges_table(conn)} WHERE job_id = ?", [identity])
    conn.execute(f"DELETE FROM {_bindings_table(conn)} WHERE job_id = ?", [identity])


def invalidate_progress(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> None:
    """Clear saved ranges after a target restore, truncation or replacement."""
    _require_compatible_schema(conn)
    canonical = resolve_target_table(conn, target_table)
    conn.execute(
        f"DELETE FROM {_ranges_table(conn)} WHERE target_table = ?",
        [canonical],
    )


def _local_catalog(conn: duckdb.DuckDBPyConnection) -> str:
    current = conn.execute("SELECT current_database()").fetchone()
    if current is None or type(current[0]) is not str or not current[0]:
        raise MalformedCheckpointState("destination catalog is unavailable")
    catalog = current[0]
    if _ascii_lower(catalog) in _RESERVED_CATALOGS:
        raise InvalidCheckpointValue(
            f"destination catalog {catalog!r} is not a persistent local file"
        )
    rows = conn.execute(
        """
        SELECT database_name, path, internal, type
        FROM duckdb_databases()
        WHERE database_name = ?
        """,
        [catalog],
    ).fetchall()
    if len(rows) != 1:
        raise MalformedCheckpointState(
            f"destination catalog {catalog!r} is not uniquely identifiable"
        )
    _name, path, internal, db_type = rows[0]
    if internal or db_type != "duckdb" or not path:
        raise InvalidCheckpointValue(
            "checkpoint storage requires one persistent local DuckDB file"
        )
    return _ascii_lower(catalog)


def _parse_target_name(
    conn: duckdb.DuckDBPyConnection, name: str
) -> tuple[str, str, str]:
    local = _local_catalog(conn)
    parts = _parse_qualified_name(name)
    if len(parts) == 1:
        catalog, schema, table = local, "main", parts[0][0]
    elif len(parts) == 2:
        catalog, schema, table = local, parts[0][0], parts[1][0]
    elif len(parts) == 3:
        catalog, schema, table = parts[0][0], parts[1][0], parts[2][0]
        if _ascii_lower(catalog) != local:
            raise InvalidCheckpointValue(
                f"target catalog {catalog!r} is not the persistent local catalog"
            )
        catalog = local
    else:
        raise InvalidCheckpointValue(
            f"target table {name!r} must be a local DuckDB table name"
        )
    schema_key = _ascii_lower(schema)
    table_key = _ascii_lower(table)
    if schema_key in _RESERVED_CATALOGS:
        raise InvalidCheckpointValue(
            f"target schema {schema!r} is not a persistent local schema"
        )
    return local, schema_key, table_key


def _require_present_target(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> str:
    canonical = resolve_target_table(conn, target_table)
    if not target_table_exists(conn, canonical):
        raise MissingTargetError(
            f"persistent local target {canonical} is absent; "
            "saved progress cannot be reused"
        )
    return canonical


def _persistent_table(
    conn: duckdb.DuckDBPyConnection,
    catalog: str,
    schema: str,
    table: str,
) -> tuple[str, str, str] | None:
    rows = conn.execute(
        """
        SELECT database_name, schema_name, table_name, temporary, internal
        FROM duckdb_tables()
        """
    ).fetchall()
    matches = [
        (database_name, schema_name, table_name)
        for database_name, schema_name, table_name, temporary, internal in rows
        if not internal
        and not temporary
        and _ascii_lower(str(database_name)) == catalog
        and _ascii_lower(str(schema_name)) == schema
        and _ascii_lower(str(table_name)) == table
    ]
    if len(matches) > 1:
        raise MalformedCheckpointState(
            f"target {catalog}.{schema}.{table} matches multiple persistent tables"
        )
    if not matches:
        return None
    return matches[0]


def _bindings_table(conn: duckdb.DuckDBPyConnection) -> str:
    return f"{_qualify(_local_catalog(conn), _SCHEMA)}.target_bindings"


def _ranges_table(conn: duckdb.DuckDBPyConnection) -> str:
    return f"{_qualify(_local_catalog(conn), _SCHEMA)}.source_ranges"


def _require_compatible_schema(conn: duckdb.DuckDBPyConnection) -> None:
    catalog = _local_catalog(conn)
    tables: dict[str, bool] = {}
    for name, temporary, has_pk, database_name, schema_name in conn.execute(
        """
        SELECT table_name, temporary, has_primary_key, database_name, schema_name
        FROM duckdb_tables()
        WHERE NOT internal
        """
    ).fetchall():
        if temporary:
            continue
        if _ascii_lower(str(database_name)) != catalog:
            continue
        if _ascii_lower(str(schema_name)) != _SCHEMA:
            continue
        tables[_ascii_lower(str(name))] = bool(has_pk)
    if "target_bindings" not in tables or "source_ranges" not in tables:
        raise MalformedCheckpointState(
            "checkpoint schema is missing; initialize metadata before use"
        )
    if not tables["target_bindings"] or not tables["source_ranges"]:
        raise MalformedCheckpointState(
            "checkpoint metadata tables must keep their primary keys"
        )
    _require_table_shape(
        conn,
        catalog,
        "target_bindings",
        _BINDING_COLUMNS,
        _BINDING_PK,
    )
    _require_table_shape(
        conn,
        catalog,
        "source_ranges",
        _RANGE_COLUMNS,
        _RANGE_PK,
    )


def _require_table_shape(
    conn: duckdb.DuckDBPyConnection,
    catalog: str,
    table_name: str,
    expected_columns: tuple[tuple[str, str], ...],
    expected_pk: tuple[str, ...],
) -> None:
    rows = conn.execute(
        """
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_catalog = ? AND table_schema = ? AND table_name = ?
        ORDER BY ordinal_position
        """,
        [catalog, _SCHEMA, table_name],
    ).fetchall()
    if not rows:
        # information_schema may preserve catalog case from creation.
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
            if _ascii_lower(str(row[0])) == catalog
            and _ascii_lower(str(row[4])) == _SCHEMA
            and _ascii_lower(str(row[5])) == table_name
        ]
    actual = tuple(
        (_ascii_lower(str(name)), str(data_type).upper(), str(nullable).upper())
        for name, data_type, nullable in rows
    )
    expected = tuple(
        (name, data_type, "NO") for name, data_type in expected_columns
    )
    if actual != expected:
        raise MalformedCheckpointState(
            f"tollipon.{table_name} has incompatible columns or types {actual!r}"
        )
    pk_rows = conn.execute(
        """
        SELECT constraint_column_names, database_name, schema_name, table_name
        FROM duckdb_constraints()
        WHERE constraint_type = 'PRIMARY KEY'
        """
    ).fetchall()
    pk_matches = [
        tuple(_ascii_lower(str(col)) for col in columns)
        for columns, database_name, schema_name, found_table in pk_rows
        if _ascii_lower(str(database_name)) == catalog
        and _ascii_lower(str(schema_name)) == _SCHEMA
        and _ascii_lower(str(found_table)) == table_name
    ]
    if pk_matches != [expected_pk]:
        raise MalformedCheckpointState(
            f"tollipon.{table_name} has incompatible primary key {pk_matches!r}"
        )


def _require_binding(
    conn: duckdb.DuckDBPyConnection, target_table: str
) -> TargetBinding:
    canonical = _require_present_target(conn, target_table)
    binding = load_binding(conn, canonical)
    if binding is None:
        leftover = _load_range_rows(conn, canonical)
        if leftover:
            raise MalformedCheckpointState(
                f"target {canonical} has checkpoints without an active binding"
            )
        raise MissingBindingError(f"target {canonical} has no active binding")
    return binding


def _assert_ranges_match_binding(
    conn: duckdb.DuckDBPyConnection, binding: TargetBinding
) -> None:
    seen: set[int] = set()
    for row in _load_range_rows(conn, binding.target_table):
        checkpoint = _checkpoint_from_row(conn, row)
        _assert_checkpoint_matches_binding(checkpoint, binding)
        if checkpoint.range_id in seen:
            raise MalformedCheckpointState(
                f"target {binding.target_table} has duplicate range_id "
                f"{checkpoint.range_id}"
            )
        seen.add(checkpoint.range_id)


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
        FROM {_ranges_table(conn)}
        WHERE target_table = ?
        ORDER BY range_id
        """,
        [canonical_target],
    ).fetchall()


def _delete_target_metadata(
    conn: duckdb.DuckDBPyConnection, canonical_target: str
) -> None:
    conn.execute(
        f"DELETE FROM {_ranges_table(conn)} WHERE target_table = ?",
        [canonical_target],
    )
    conn.execute(
        f"DELETE FROM {_bindings_table(conn)} WHERE target_table = ?",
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
    if _durable_target_key(binding.target_table) != binding.target_table:
        raise MalformedCheckpointState("binding target identity is not canonical")
    if canonical_source_table(binding.source_table) != binding.source_table:
        raise MalformedCheckpointState("binding source identity is not canonical")
    return binding


def _checkpoint_from_row(
    conn: duckdb.DuckDBPyConnection, row: tuple[object, ...]
) -> RangeCheckpoint:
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
            conn,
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
            ),
        )
    except InvalidCheckpointValue as exc:
        raise MalformedCheckpointState(str(exc)) from exc


def _validate_checkpoint(
    conn: duckdb.DuckDBPyConnection, checkpoint: RangeCheckpoint
) -> RangeCheckpoint:
    if not isinstance(checkpoint, RangeCheckpoint):
        raise InvalidCheckpointValue("checkpoint must be a RangeCheckpoint")
    return RangeCheckpoint(
        job_id=_require_identity(checkpoint.job_id, "job_id"),
        source_table=canonical_source_table(checkpoint.source_table),
        target_table=resolve_target_table(conn, checkpoint.target_table),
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


def _parse_qualified_name(name: str) -> list[tuple[str, bool]]:
    text = _require_identity(name, "table name")
    parts: list[tuple[str, bool]] = []
    index = 0
    length = len(text)
    while index < length:
        quoted = text[index] == '"'
        if quoted:
            index += 1
            chars: list[str] = []
            while index < length:
                if text[index] == '"':
                    if index + 1 < length and text[index + 1] == '"':
                        chars.append('"')
                        index += 2
                        continue
                    index += 1
                    break
                chars.append(text[index])
                index += 1
            else:
                raise InvalidCheckpointValue(
                    f"unterminated quoted identifier in {name!r}"
                )
            ident = "".join(chars)
            if not ident:
                raise InvalidCheckpointValue("quoted identifier must be non-empty")
            parts.append((ident, True))
        else:
            start = index
            while index < length and text[index] != ".":
                if text[index] in {'"', " ", "\t"}:
                    raise InvalidCheckpointValue(
                        f"invalid unquoted identifier in {name!r}"
                    )
                index += 1
            ident = text[start:index]
            if not ident:
                raise InvalidCheckpointValue(f"empty identifier in {name!r}")
            parts.append((ident, False))
        if index == length:
            break
        if text[index] != ".":
            raise InvalidCheckpointValue(f"invalid table name {name!r}")
        index += 1
        if index == length:
            raise InvalidCheckpointValue(f"invalid table name {name!r}")
    if not parts:
        raise InvalidCheckpointValue("table name must be non-empty")
    return parts


def _fold_pg_ident(ident: str, quoted: bool) -> str:
    return ident if quoted else ident.lower()


def _ascii_lower(value: str) -> str:
    return "".join(chr(ord(char) + 32) if "A" <= char <= "Z" else char for char in value)


def _quote_ident(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _qualify(*parts: str) -> str:
    return ".".join(_quote_ident(part) for part in parts)


def _durable_target_key(name: str) -> str:
    schema, table = _unquote_parts(name)
    return _qualify(_ascii_lower(schema), _ascii_lower(table))


def _unquote_parts(canonical: str) -> tuple[str, str]:
    parts = _parse_qualified_name(canonical)
    if len(parts) != 2:
        raise MalformedCheckpointState(
            "canonical target identity must be file-relative schema and table"
        )
    return parts[0][0], parts[1][0]
