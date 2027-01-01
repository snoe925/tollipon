"""Pytest hooks for the default suite and the opt-in SQL Server fixture."""

from __future__ import annotations

import pytest

from tests.integration.mssql_fixture import (
    MssqlFixtureError,
    require_mssql_opt_in,
)


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--run-mssql",
        action="store_true",
        default=False,
        help=(
            "Run optional SQL Server 2022 tests. Requires ACCEPT_EULA=Y, "
            "the mssql extra, Docker, and native Linux x86-64."
        ),
    )


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "mssql: opt-in tests that need Docker SQL Server 2022 and pymssql",
    )
    if config.getoption("--run-mssql"):
        try:
            require_mssql_opt_in()
        except MssqlFixtureError as exc:
            raise pytest.UsageError(str(exc)) from exc


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    if config.getoption("--run-mssql"):
        return
    deselected = [item for item in items if item.get_closest_marker("mssql")]
    if not deselected:
        return
    config.hook.pytest_deselected(items=deselected)
    items[:] = [item for item in items if item.get_closest_marker("mssql") is None]
