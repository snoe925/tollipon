"""Default-suite checks that SQL Server stays opt-in and unlicensed."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests.integration.mssql_fixture import supported_mssql_host

REPO_ROOT = Path(__file__).resolve().parents[1]
MSSQL_SMOKE = "tests/integration/test_mssql_smoke.py::test_mssql_select_1_and_cleanup"
T004_SYNC = (
    "tests/integration/test_sqlserver_user_sync.py::"
    "test_sqlserver_user_sync_five_steps"
)


def _pytest(args: list[str], extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("ACCEPT_EULA", None)
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "pytest", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_default_collection_deselects_mssql_tests() -> None:
    result = _pytest(["--collect-only", "-q"])
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert MSSQL_SMOKE not in output
    assert T004_SYNC not in output
    assert "test_mssql_select_1_and_cleanup" not in output
    assert "test_sqlserver_user_sync_five_steps" not in output
    assert "test_mutation_login_writes_and_replication_login_cannot" not in output
    assert (
        "tests/integration/test_mssql_isolation.py::test_two_concurrent_smoke_processes"
        not in output
    )


def test_non_integration_subset_excludes_real_mssql_tests() -> None:
    result = _pytest(["--collect-only", "-q", "-m", "not integration"])
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert MSSQL_SMOKE not in output
    assert T004_SYNC not in output
    assert "test_mssql_select_1_and_cleanup" not in output
    assert "test_sqlserver_user_sync_five_steps" not in output
    assert "test_mutation_login_writes_and_replication_login_cannot" not in output


def test_run_mssql_without_eula_fails_clearly() -> None:
    if not supported_mssql_host():
        result = _pytest(["--run-mssql", "--collect-only", "-q"])
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        assert "native Linux x86-64" in output
        return

    result = _pytest(["--run-mssql", "--collect-only", "-q"])
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert "ACCEPT_EULA=Y" in output
    assert "never accepts the license" in output
