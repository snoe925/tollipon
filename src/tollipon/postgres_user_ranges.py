"""PostgreSQL source summaries for ``public."user"``.

This module is the T011 source reader. It opens one read-only
repeatable-read snapshot, returns ordered range summaries computed inside
PostgreSQL, and fetches payload rows for a selected range from that same
snapshot. It does not store checkpoints or orchestrate incremental apply.

While that snapshot is open, the caller must use the source connection
exclusively through this reader. Do not ``COMMIT``, ``ROLLBACK``,
``BEGIN``, or run unrelated statements on it; those would end or replace
the owned transaction.

Byte format (encoding version ``pg-user-v1``)
--------------------------------------------

Rows are hashed in ascending numeric ``id`` order. Each row is framed as:

* ``0x01`` — row boundary tag
* 8 bytes — signed 64-bit big-endian ``id`` (PostgreSQL ``int8send``)
* email — text field
* display_name — text field
* 1 byte — ``0x00`` if ``active`` is false, ``0x01`` if true

A text field is:

* SQL NULL: ``0x00``
* otherwise: ``0x01`` + 4-byte big-endian unsigned UTF-8 **byte** length
  + the raw UTF-8 bytes

An empty string is ``01 00000000`` and is distinct from NULL (``00``).
Lengths count octets, not characters. Trailing spaces and Unicode code
points are preserved. The encoding does not use JSON, delimiter-only
concatenation, locale-sensitive casts, or character-length prefixes.

The range digest is SHA-256 over the concatenation of those framed rows.
PostgreSQL returns the raw 32-byte digest. There is no destination hash.

Scope version
-------------

A persisted scope version (owned by later checkpoint work) must identify:

* source instance
* source table ``public."user"``
* projected columns and types:
  ``id BIGINT``, ``email VARCHAR NOT NULL``,
  ``display_name VARCHAR``, ``active BOOLEAN NOT NULL``
* filter: none for this fixture
* mapping: the four projected columns in that order
* source encoding version ``pg-user-v1``
* range scheme ``signed-bigint-floor-div-10000``
  (``range_id = floor(id / 10000)``)

Range IDs use exact integer quotient and remainder, not
``floor(id::numeric / 10000)``. PostgreSQL numeric division chooses a
scale and can round a large key onto the next bucket before ``floor``.
Negative keys use truncating BIGINT division and subtract one when the
remainder is nonzero. The SQL never takes ``abs`` or negates a key, so
``BIGINT_MIN`` stays representable.

Range bounds are derived as inclusive
``[range_id * 10000, range_id * 10000 + 9999]`` in a wider integer type
and clipped to signed BIGINT before they are bound as query parameters.

Summary SQL
-----------

``SUMMARY_SQL`` groups populated ranges only. It never returns row
payload. ``RANGE_PAYLOAD_SQL`` uses the same inclusive ``id`` bounds.

Memory limits
-------------

The first implementation concatenates every framed row in a populated
range with ordered ``string_agg(bytea, bytea)``, then hashes that
buffer with ``sha256``. Peak memory per range is on the order of the
concatenated framed payload. PostgreSQL rejects allocations above
1 GiB (``MaxAllocSize``) and ``string_agg`` fails rather than
truncating. A resource error fails the summary query; the reader never
returns a partial digest or a fabricated empty set. Row counts are not
capped. Optimize after measurement.

Tag bytes are produced with ``decode(..., 'hex')`` so the encoding does
not depend on ``standard_conforming_strings``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self

import psycopg
from psycopg.pq import TransactionStatus

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

ENCODING_VERSION = "pg-user-v1"
RANGE_SCHEME = "signed-bigint-floor-div-10000"
RANGE_WIDTH = 10000
SOURCE_TABLE = 'public."user"'
PROJECTED_COLUMNS = ("id", "email", "display_name", "active")
SHA256_DIGEST_SIZE = 32

BIGINT_MIN = -9223372036854775808
BIGINT_MAX = 9223372036854775807

_BEGIN_SNAPSHOT_SQL = (
    "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
)
_ROLLBACK_SQL = "ROLLBACK"

# Framed pg-user-v1 bytes, grouped by populated range, hashed in PostgreSQL.
# Range IDs use BIGINT quotient/remainder. Tag bytes use decode(), not
# backslash string literals, so session string settings cannot change them.
SUMMARY_SQL = """
SELECT
    framed.range_id,
    sha256(
        string_agg(
            framed.row_bytes,
            decode('', 'hex')
            ORDER BY framed.id
        )
    ) AS source_sha256,
    count(*)::bigint AS source_count
FROM (
    SELECT
        u.id,
        CASE
            WHEN u.id >= 0 THEN u.id / 10000
            WHEN u.id % 10000 = 0 THEN u.id / 10000
            ELSE u.id / 10000 - 1
        END AS range_id,
        (
            decode('01', 'hex')
            || int8send(u.id)
            || CASE
                WHEN u.email IS NULL THEN decode('00', 'hex')
                ELSE decode('01', 'hex')
                    || int4send(octet_length(convert_to(u.email, 'UTF8')))
                    || convert_to(u.email, 'UTF8')
               END
            || CASE
                WHEN u.display_name IS NULL THEN decode('00', 'hex')
                ELSE decode('01', 'hex')
                    || int4send(
                        octet_length(convert_to(u.display_name, 'UTF8'))
                    )
                    || convert_to(u.display_name, 'UTF8')
               END
            || CASE
                WHEN u.active THEN decode('01', 'hex')
                ELSE decode('00', 'hex')
               END
        ) AS row_bytes
    FROM public."user" AS u
) AS framed
GROUP BY framed.range_id
ORDER BY framed.range_id
""".strip()

RANGE_PAYLOAD_SQL = (
    'SELECT id, email, display_name, active FROM public."user" '
    "WHERE id >= %s AND id <= %s ORDER BY id"
)


def _summary_complete_sql() -> str:
    """Wrap SUMMARY_SQL with a result-set envelope from the same scan."""
    return (
        "SELECT completed.range_id, completed.source_sha256, "
        "completed.source_count, count(*) OVER () AS populated_range_count "
        f"FROM ({SUMMARY_SQL}) AS completed "
        "ORDER BY completed.range_id"
    )


class IdleSourceRequired(RuntimeError):
    """Raised when the range reader is given a non-idle source connection."""


class SnapshotRequired(RuntimeError):
    """Raised when a summary or payload query is issued without a snapshot."""


@dataclass(frozen=True, slots=True)
class RangeSummary:
    """One populated source range: identity, raw digest and row count."""

    range_id: int
    source_sha256: bytes
    source_count: int


def range_id_for_key(user_id: int) -> int:
    """Return ``floor(user_id / 10000)`` using exact integer arithmetic."""
    if type(user_id) is not int:
        raise TypeError(f"user id must be int, got {type(user_id).__name__}")
    if user_id < BIGINT_MIN or user_id > BIGINT_MAX:
        raise ValueError(f"user id {user_id} is outside signed BIGINT")
    return user_id // RANGE_WIDTH


def clipped_range_bounds(range_id: int) -> tuple[int, int]:
    """Return inclusive BIGINT bounds for ``range_id``, clipped to BIGINT."""
    if type(range_id) is not int:
        raise TypeError(f"range_id must be int, got {type(range_id).__name__}")
    lower = range_id * RANGE_WIDTH
    upper = lower + RANGE_WIDTH - 1
    lower = max(lower, BIGINT_MIN)
    upper = min(upper, BIGINT_MAX)
    if lower > BIGINT_MAX or upper < BIGINT_MIN or lower > upper:
        raise ValueError(f"range_id {range_id} has no signed BIGINT keys")
    return lower, upper


_UNSET = object()


class PostgresUserRangeReader:
    """Caller-owned connection reader with one stable source snapshot.

    Entering the context requires an idle connection, then issues
    ``BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY``
    before any summary or payload query. Exit rolls that snapshot back
    and restores autocommit, isolation level and read-only settings.

    While the snapshot is open, use this connection only through the
    reader. Caller ``COMMIT``, ``ROLLBACK`` or ``BEGIN`` would end the
    owned transaction and break the shared summary/payload view.
    """

    def __init__(self, source: psycopg.Connection) -> None:
        self._source = source
        self._opened = False
        self._saved_autocommit: bool | object = _UNSET
        self._saved_isolation: object = _UNSET
        self._saved_read_only: bool | None | object = _UNSET

    def __enter__(self) -> Self:
        self.open()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def open(self) -> None:
        """Reject non-idle work, then establish the read-only snapshot."""
        if self._opened:
            raise SnapshotRequired("range reader snapshot is already open")
        _require_idle_source(self._source)
        self._saved_autocommit = self._source.autocommit
        self._saved_isolation = self._source.isolation_level
        self._saved_read_only = self._source.read_only
        try:
            self._source.autocommit = True
            with self._source.cursor() as cur:
                cur.execute(_BEGIN_SNAPSHOT_SQL)
            self._opened = True
        except Exception:
            self._restore_after_failed_open()
            raise

    def close(self) -> None:
        """Roll back the owned snapshot and restore caller settings."""
        if (
            not self._opened
            and self._saved_autocommit is _UNSET
            and self._saved_isolation is _UNSET
            and self._saved_read_only is _UNSET
        ):
            return
        try:
            self._rollback_owned_snapshot()
        finally:
            self._restore_settings()
            self._opened = False

    def summaries(self) -> tuple[RangeSummary, ...]:
        """Return populated range summaries from the open snapshot.

        An empty source table yields an empty tuple. Query failure
        propagates; this method never substitutes an empty result.
        Completeness is checked from the same statement's result-set
        envelope, not from a second table scan.
        """
        self._require_open_snapshot()
        with self._source.cursor() as cur:
            cur.execute(_summary_complete_sql())
            fetched = cur.fetchall()
            result_count = cur.rowcount
        if type(result_count) is not int or result_count != len(fetched):
            raise RuntimeError(
                "summary enumeration is incomplete: "
                f"cursor rowcount {result_count!r} != fetched {len(fetched)}"
            )
        if not fetched:
            return ()
        expected = fetched[0][3]
        if type(expected) is not int or expected != len(fetched):
            raise RuntimeError(
                "summary enumeration is incomplete: "
                f"expected {expected!r} populated ranges, got {len(fetched)}"
            )
        for row in fetched:
            if len(row) != 4 or row[3] != expected:
                raise RuntimeError(
                    "summary enumeration envelope is inconsistent"
                )
        return tuple(_as_range_summary(row[:3]) for row in fetched)

    def fetch_range(self, range_id: int) -> tuple[UserRow, ...]:
        """Fetch typed payload rows for ``range_id`` from the open snapshot."""
        self._require_open_snapshot()
        lower, upper = clipped_range_bounds(range_id)
        with self._source.cursor() as cur:
            cur.execute(RANGE_PAYLOAD_SQL, (lower, upper))
            fetched = cur.fetchall()
        rows = tuple(_as_user_row(row) for row in fetched)
        for row in rows:
            if row[0] < lower or row[0] > upper:
                raise RuntimeError(
                    f"payload key {row[0]} is outside range {range_id} "
                    f"bounds [{lower}, {upper}]"
                )
            if range_id_for_key(row[0]) != range_id:
                raise RuntimeError(
                    f"payload key {row[0]} does not belong to range {range_id}"
                )
        return rows

    def _require_open_snapshot(self) -> None:
        if not self._opened:
            raise SnapshotRequired(
                "range summaries and payload fetches require an open "
                "read-only repeatable-read snapshot"
            )
        status = self._source.info.transaction_status
        if status != TransactionStatus.INTRANS:
            raise SnapshotRequired(
                "range reader snapshot is no longer active; "
                f"current status is {status.name}"
            )

    def _rollback_owned_snapshot(self) -> None:
        status = self._source.info.transaction_status
        if status == TransactionStatus.IDLE:
            return
        with self._source.cursor() as cur:
            cur.execute(_ROLLBACK_SQL)

    def _restore_settings(self) -> None:
        if self._saved_autocommit is not _UNSET:
            self._source.autocommit = bool(self._saved_autocommit)
        if self._saved_isolation is not _UNSET:
            self._source.isolation_level = self._saved_isolation
        if self._saved_read_only is not _UNSET:
            self._source.read_only = self._saved_read_only
        self._saved_autocommit = _UNSET
        self._saved_isolation = _UNSET
        self._saved_read_only = _UNSET

    def _restore_after_failed_open(self) -> None:
        try:
            if self._source.info.transaction_status != TransactionStatus.IDLE:
                try:
                    with self._source.cursor() as cur:
                        cur.execute(_ROLLBACK_SQL)
                except psycopg.Error:
                    self._source.rollback()
        finally:
            self._restore_settings()
            self._opened = False


def _require_idle_source(source: psycopg.Connection) -> None:
    status = source.info.transaction_status
    if status != TransactionStatus.IDLE:
        raise IdleSourceRequired(
            "PostgreSQL range reader requires an idle source connection "
            f"with no open transaction; current status is {status.name}"
        )


def _as_range_summary(row: tuple[object, ...]) -> RangeSummary:
    if len(row) != 3:
        raise RuntimeError(
            "summary query must return range_id, digest and count only"
        )
    range_id, digest, count = row
    if type(range_id) is not int:
        raise TypeError(
            f"range_id must be int, got {type(range_id).__name__}"
        )
    digest_bytes = _as_digest_bytes(digest)
    if type(count) is not int:
        raise TypeError(
            f"source_count must be int, got {type(count).__name__}"
        )
    if count <= 0:
        raise RuntimeError(
            f"populated range {range_id} reported non-positive count {count}"
        )
    return RangeSummary(
        range_id=range_id,
        source_sha256=digest_bytes,
        source_count=count,
    )


def _as_digest_bytes(digest: object) -> bytes:
    if isinstance(digest, memoryview):
        digest_bytes = digest.tobytes()
    elif isinstance(digest, bytes):
        digest_bytes = digest
    elif isinstance(digest, bytearray):
        digest_bytes = bytes(digest)
    else:
        raise TypeError(
            "source_sha256 must be raw bytes, "
            f"got {type(digest).__name__}"
        )
    if len(digest_bytes) != SHA256_DIGEST_SIZE:
        raise RuntimeError(
            "source_sha256 must be 32 raw bytes, "
            f"got {len(digest_bytes)}"
        )
    return digest_bytes


def _as_user_row(row: tuple[object, ...]) -> UserRow:
    if len(row) != 4:
        raise RuntimeError("payload query must return the four user columns")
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
