"""Scope identity and destination path checks that do not need Docker."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tollipon.postgres_user_ranges import ENCODING_VERSION, RANGE_SCHEME, SOURCE_TABLE
from tollipon.users import (
    AmbiguousTargetPath,
    InvalidSyncIdentity,
    derive_scope_version,
)


def test_scope_version_includes_source_id_database_and_mapping() -> None:
    scope = derive_scope_version(source_id="warehouse-a", database="postgres")
    other = derive_scope_version(source_id="warehouse-b", database="postgres")
    other_db = derive_scope_version(source_id="warehouse-a", database="otherdb")
    assert scope != other
    assert scope != other_db
    payload = json.loads(scope)
    assert payload["source_id"] == "warehouse-a"
    assert payload["database"] == "postgres"
    assert payload["source_table"] == SOURCE_TABLE
    assert payload["encoding"] == ENCODING_VERSION
    assert payload["range_scheme"] == RANGE_SCHEME
    assert "password" not in scope
    assert derive_scope_version(source_id="warehouse-a", database="postgres") == scope


def test_scope_rejects_secret_source_id() -> None:
    with pytest.raises(InvalidSyncIdentity, match="non-secret"):
        derive_scope_version(
            source_id="postgresql://reader:secret@localhost/postgres",
            database="postgres",
        )


def test_hardlink_destination_is_rejected(tmp_path: Path) -> None:
    from tollipon.users import _canonical_destination_path

    original = tmp_path / "replica.duckdb"
    original.write_bytes(b"duck")
    alias = tmp_path / "alias.duckdb"
    alias.hardlink_to(original)
    with pytest.raises(AmbiguousTargetPath, match="hardlink"):
        _canonical_destination_path(original)
