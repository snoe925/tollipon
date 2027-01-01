"""Default-suite checks that the SQL Server sync module stays optional."""

from __future__ import annotations

import ast
from pathlib import Path

from tollipon import sqlserver_users

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = REPO_ROOT / "src" / "tollipon" / "sqlserver_users.py"


def test_sqlserver_users_imports_without_pymssql() -> None:
    assert hasattr(sqlserver_users, "sync_sqlserver_users")
    source = MODULE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".", 1)[0])
    assert "pymssql" not in imported
    assert "hashlib" not in imported


def test_sqlserver_user_cases_stay_independent_of_production() -> None:
    source = (
        REPO_ROOT / "tests" / "integration" / "sqlserver_user_cases.py"
    ).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".", 1)[0])
    assert imported.isdisjoint({"psycopg", "pymssql", "tollipon", "duckdb"})
