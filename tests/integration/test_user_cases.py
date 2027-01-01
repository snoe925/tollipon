"""Validate independent user-sync expected rows without Docker or drivers."""

from __future__ import annotations

import ast
from pathlib import Path

from tests.integration.user_cases import (
    AFTER_CHANGE,
    CREATE_USER_TABLE_SQL,
    NEW_USER,
    SEED,
    mutate,
    seed,
)

# Literal expectations copied from docs/user-sync.md, not derived from helpers.
_SPEC_SEED: tuple[tuple[int, str, str | None, bool], ...] = (
    (42, "ada@example.test", "Ada O'Neil", True),
    (-7, "lin@example.test", None, False),
    (9007199254740993, "mei@example.test", "李梅", True),
    (0, "sam@example.test", "", True),
)
_SPEC_NEW_USER: tuple[int, str, str | None, bool] = (
    9,
    "zoe@example.test",
    "Zoë",
    False,
)
_SPEC_AFTER_CHANGE: tuple[tuple[int, str, str | None, bool], ...] = (
    (-7, "lin@example.test", "", True),
    (0, "sam@example.test", "", True),
    (9, "zoe@example.test", "Zoë", False),
    (42, "ada@example.test", "Ada O'Neil", True),
    (9007199254740993, "mei@example.test", "李梅", True),
)
_LARGE_ID = 9007199254740993
_FORBIDDEN_IMPORTS = frozenset({"psycopg", "duckdb", "tollipon"})


class RecordingCursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...] | None]] = []
        self.closed = False

    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> None:
        self.calls.append((sql, parameters))

    def close(self) -> None:
        self.closed = True


class RecordingConnection:
    """Minimal DB-API stand-in that records SQL, parameters and commits."""

    def __init__(self) -> None:
        self.cursor_obj = RecordingCursor()
        self.commits = 0

    def cursor(self) -> RecordingCursor:
        return self.cursor_obj

    def commit(self) -> None:
        self.commits += 1


def test_seed_matches_literal_spec_order_and_count() -> None:
    assert SEED == _SPEC_SEED
    assert len(SEED) == 4
    assert [row[0] for row in SEED] == [42, -7, 9007199254740993, 0]


def test_after_change_matches_literal_numeric_order_and_count() -> None:
    assert AFTER_CHANGE == _SPEC_AFTER_CHANGE
    assert NEW_USER == _SPEC_NEW_USER
    assert len(AFTER_CHANGE) == 5
    assert [row[0] for row in AFTER_CHANGE] == [-7, 0, 9, 42, 9007199254740993]


def test_null_and_empty_string_stay_distinct() -> None:
    lin = next(row for row in SEED if row[0] == -7)
    sam = next(row for row in SEED if row[0] == 0)
    assert lin[2] is None
    assert sam[2] == ""
    assert lin[2] != sam[2]

    lin_after = next(row for row in AFTER_CHANGE if row[0] == -7)
    sam_after = next(row for row in AFTER_CHANGE if row[0] == 0)
    assert lin_after[2] == ""
    assert sam_after[2] == ""
    assert lin_after[2] is not None
    assert sam_after[2] is not None


def test_large_integer_is_preserved_exactly() -> None:
    seed_ids = [row[0] for row in SEED]
    after_ids = [row[0] for row in AFTER_CHANGE]
    assert _LARGE_ID in seed_ids
    assert _LARGE_ID in after_ids
    mei = next(row for row in SEED if row[0] == _LARGE_ID)
    assert type(mei[0]) is int
    assert mei[0] == 9007199254740993
    # IEEE-754 float64 cannot represent 2^53+1; keep the Python int exact.
    assert mei[0] != 9007199254740992
    assert mei[0] != int(float(mei[0]))


def test_seed_uses_bound_parameters_and_explicit_commit() -> None:
    conn = RecordingConnection()
    seed(conn)

    calls = conn.cursor_obj.calls
    assert conn.commits == 1
    assert calls[0] == (CREATE_USER_TABLE_SQL, None)
    insert_calls = calls[1:]
    assert len(insert_calls) == 4
    for sql, params in insert_calls:
        assert "INSERT INTO" in sql
        assert "%s" in sql
        assert "ada@example.test" not in sql
        assert "Ada O'Neil" not in sql
        assert params is not None
    assert [params for _, params in insert_calls] == list(_SPEC_SEED)
    assert insert_calls[1][1] is not None
    assert insert_calls[1][1][2] is None
    assert insert_calls[3][1] is not None
    assert insert_calls[3][1][2] == ""
    assert insert_calls[2][1] is not None
    assert insert_calls[2][1][0] == _LARGE_ID
    assert conn.cursor_obj.closed is True


def test_mutate_uses_bound_parameters_and_explicit_commit() -> None:
    conn = RecordingConnection()
    mutate(conn)

    calls = conn.cursor_obj.calls
    assert conn.commits == 1
    assert len(calls) == 2

    update_sql, update_params = calls[0]
    assert update_sql.startswith("UPDATE ")
    assert "%s" in update_sql
    assert "WHERE id = %s" in update_sql
    assert update_params == ("", True, -7)

    insert_sql, insert_params = calls[1]
    assert insert_sql.startswith("INSERT INTO ")
    assert "%s" in insert_sql
    assert "zoe@example.test" not in insert_sql
    assert insert_params == _SPEC_NEW_USER
    assert conn.cursor_obj.closed is True


def test_user_cases_imports_stay_independent_of_production_and_drivers() -> None:
    source = Path(__file__).with_name("user_cases.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".", 1)[0])
    assert imported.isdisjoint(_FORBIDDEN_IMPORTS)
