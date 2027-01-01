"""Smoke-test the opt-in SQL Server fixture: SELECT 1, 16.x build and cleanup."""

from __future__ import annotations

import json
import os
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.integration.mssql_fixture import (
    CONTAINER_PREFIX,
    DATABASE_COLLATION,
    DATABASE_NAME,
    DEFAULT_COMPATIBILITY_LEVEL,
    IMAGE_DIGEST,
    MssqlHandle,
    driver_versions,
)

pytestmark = [pytest.mark.integration, pytest.mark.mssql]

SMOKE_RECORD_ENV = "TOLLIPON_MSSQL_SMOKE_RECORD"
SMOKE_HOLD_ENV = "TOLLIPON_MSSQL_SMOKE_HOLD"
PAUSE_BEFORE_RECORD_ENV = "TOLLIPON_MSSQL_PAUSE_BEFORE_RECORD"
SMOKE_HOLD_SECONDS = 90.0


def _docker(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )


def _combined_output(result: subprocess.CompletedProcess[str]) -> str:
    return f"{result.stdout or ''}{result.stderr or ''}"


def _is_not_found(detail: str) -> bool:
    lowered = detail.lower()
    return (
        "no such object" in lowered
        or "no such container" in lowered
        or "no such volume" in lowered
    )


def _assert_inspect_absent(
    kind: str, name: str, result: subprocess.CompletedProcess[str]
) -> None:
    if result.returncode == 0:
        raise AssertionError(f"{kind} {name} still present after fixture teardown")
    detail = _combined_output(result)
    if _is_not_found(detail):
        return
    raise AssertionError(
        f"docker inspect for {kind} {name} failed without proving absence: {detail}"
    )


def _container_volume_names(name: str) -> list[str]:
    result = _docker(["inspect", name])
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    mounts = payload[0].get("Mounts", [])
    return [
        mount["Name"]
        for mount in mounts
        if mount.get("Type") == "volume" and mount.get("Name")
    ]


def _published_host_port(name: str) -> int:
    result = _docker(["port", name, "1433"])
    assert result.returncode == 0, result.stderr
    for line in result.stdout.splitlines():
        mapping = line.strip()
        if mapping.startswith("127.0.0.1:"):
            return int(mapping.rsplit(":", 1)[1])
    raise AssertionError(f"container {name} did not publish 127.0.0.1:1433")


@pytest.fixture
def cleanup_record() -> Iterator[dict[str, object]]:
    """Record fixture resources and assert they are gone after teardown."""
    record: dict[str, object] = {}
    yield record
    container_name = record.get("container")
    volume_names = record.get("volumes", [])
    if not isinstance(container_name, str):
        return
    inspect = _docker(["inspect", container_name])
    _assert_inspect_absent("container", container_name, inspect)
    if isinstance(volume_names, list):
        for volume_name in volume_names:
            if not isinstance(volume_name, str):
                continue
            volume = _docker(["volume", "inspect", volume_name])
            _assert_inspect_absent("volume", volume_name, volume)


def test_mssql_select_1_and_cleanup(
    cleanup_record: dict[str, object],
    mssql_handle: MssqlHandle,
) -> None:
    with mssql_handle.admin.cursor() as cur:
        cur.execute("SELECT 1")
        row = cur.fetchone()
    assert row == (1,)

    with mssql_handle.replication.cursor() as cur:
        cur.execute("SELECT 1")
        reader_row = cur.fetchone()
    assert reader_row == (1,)

    with mssql_handle.admin.cursor() as cur:
        cur.execute(
            "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), "
            "CAST(SERVERPROPERTY('Edition') AS nvarchar(128))"
        )
        version_row = cur.fetchone()
    assert version_row is not None
    product_version, edition = version_row
    assert isinstance(product_version, str) and product_version.startswith("16.")
    assert product_version == mssql_handle.product_version
    assert isinstance(edition, str) and "Developer" in edition

    with mssql_handle.admin.cursor() as cur:
        cur.execute(
            "SELECT collation_name, compatibility_level "
            "FROM sys.databases WHERE name = %s",
            (DATABASE_NAME,),
        )
        database_row = cur.fetchone()
    assert database_row == (DATABASE_COLLATION, DEFAULT_COMPATIBILITY_LEVEL)

    pymssql_version, freetds_version = driver_versions()
    assert pymssql_version
    assert "freetds" in freetds_version.lower()
    assert mssql_handle.image_digest == IMAGE_DIGEST

    container_name = mssql_handle.name
    assert container_name.startswith(CONTAINER_PREFIX)
    inspect = _docker(["inspect", container_name])
    assert inspect.returncode == 0, inspect.stderr
    assert _published_host_port(container_name) == mssql_handle.port

    cleanup_record["container"] = container_name
    cleanup_record["volumes"] = _container_volume_names(container_name)

    pause_path = os.environ.get(PAUSE_BEFORE_RECORD_ENV)
    if pause_path:
        deadline = time.monotonic() + SMOKE_HOLD_SECONDS
        pause = Path(pause_path)
        while time.monotonic() < deadline:
            if pause.exists():
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                f"timed out waiting for pre-record pause release at {pause_path}"
            )

    record_path = os.environ.get(SMOKE_RECORD_ENV)
    if record_path:
        Path(record_path).write_text(
            json.dumps(
                {
                    "name": container_name,
                    "port": mssql_handle.port,
                    "product_version": product_version,
                    "pymssql": pymssql_version,
                    "freetds": freetds_version,
                    "digest": mssql_handle.image_digest,
                }
            ),
            encoding="utf-8",
        )
    hold_path = os.environ.get(SMOKE_HOLD_ENV)
    if hold_path:
        deadline = time.monotonic() + SMOKE_HOLD_SECONDS
        hold = Path(hold_path)
        while time.monotonic() < deadline:
            if hold.exists():
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                f"timed out waiting for concurrent smoke release at {hold_path}"
            )
