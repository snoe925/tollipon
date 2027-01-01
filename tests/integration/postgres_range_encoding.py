"""Independent pg-user-v1 encoder and digest helpers for T011 tests.

This module is the test oracle. Production code must not import it, and
these helpers must not import the production reader.
"""

from __future__ import annotations

import hashlib
import struct

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

ROW_TAG = b"\x01"
NULL_TAG = b"\x00"
PRESENT_TAG = b"\x01"
FALSE_BYTE = b"\x00"
TRUE_BYTE = b"\x01"


def encode_text(value: str | None) -> bytes:
    """Encode one text field with a null tag and UTF-8 byte length."""
    if value is None:
        return NULL_TAG
    payload = value.encode("utf-8")
    return PRESENT_TAG + struct.pack(">I", len(payload)) + payload


def encode_row(row: UserRow) -> bytes:
    """Encode one user row with a boundary tag and signed key bytes."""
    user_id, email, display_name, active = row
    return (
        ROW_TAG
        + struct.pack(">q", user_id)
        + encode_text(email)
        + encode_text(display_name)
        + (TRUE_BYTE if active else FALSE_BYTE)
    )


def encode_range(rows: tuple[UserRow, ...] | list[UserRow]) -> bytes:
    """Concatenate framed rows in numeric key order."""
    ordered = sorted(rows, key=lambda row: row[0])
    return b"".join(encode_row(row) for row in ordered)


def digest_range(rows: tuple[UserRow, ...] | list[UserRow]) -> bytes:
    """Return the independent SHA-256 digest for one range payload."""
    return hashlib.sha256(encode_range(rows)).digest()


def range_id_for_key(user_id: int) -> int:
    """Independent floor division for signed keys."""
    return user_id // 10000


def grouped_rows(
    rows: tuple[UserRow, ...] | list[UserRow],
) -> dict[int, tuple[UserRow, ...]]:
    grouped: dict[int, list[UserRow]] = {}
    for row in rows:
        grouped.setdefault(range_id_for_key(row[0]), []).append(row)
    return {
        range_id: tuple(sorted(group, key=lambda row: row[0]))
        for range_id, group in grouped.items()
    }
