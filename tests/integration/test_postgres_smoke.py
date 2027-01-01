"""Smoke-test the Docker PostgreSQL fixture: SELECT 1 and cleanup."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest

from tests.integration.conftest import CONTAINER_PREFIX, PostgresHandle

pytestmark = pytest.mark.integration

SMOKE_RECORD_ENV = "TOLLIPON_PG_SMOKE_RECORD"


def _docker(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
    )


def _fixture_containers() -> list[str]:
    result = _docker(
        [
            "ps",
            "--all",
            "--filter",
            f"name={CONTAINER_PREFIX}",
            "--format",
            "{{.Names}}",
        ]
    )
    assert result.returncode == 0, result.stderr
    return [
        name
        for name in result.stdout.splitlines()
        if name.startswith(CONTAINER_PREFIX)
    ]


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
    result = _docker(["port", name, "5432"])
    assert result.returncode == 0, result.stderr
    for line in result.stdout.splitlines():
        mapping = line.strip()
        if mapping.startswith("127.0.0.1:"):
            return int(mapping.rsplit(":", 1)[1])
    raise AssertionError(f"container {name} did not publish 127.0.0.1:5432")


@pytest.fixture
def cleanup_record() -> Iterator[dict[str, object]]:
    """Record fixture resources and assert they are gone after pg_source teardown.

    This fixture is requested before pg_source so its teardown runs last.
    """
    record: dict[str, object] = {}
    yield record
    container_name = record.get("container")
    volume_names = record.get("volumes", [])
    if not isinstance(container_name, str):
        return
    inspect = _docker(["inspect", container_name])
    assert inspect.returncode != 0, (
        f"container {container_name} still present after fixture teardown"
    )
    leftover = _fixture_containers()
    assert container_name not in leftover
    if isinstance(volume_names, list):
        for volume_name in volume_names:
            if not isinstance(volume_name, str):
                continue
            volume = _docker(["volume", "inspect", volume_name])
            assert volume.returncode != 0, (
                f"volume {volume_name} still present after fixture teardown"
            )


def test_pg_source_select_1_and_cleanup(
    cleanup_record: dict[str, object],
    pg_handle: PostgresHandle,
    pg_source: psycopg.Connection,
) -> None:
    with pg_source.cursor() as cur:
        cur.execute("SELECT 1")
        row = cur.fetchone()
    assert row == (1,)

    with pg_source.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public' AND table_name = 'user'
            """
        )
        table_row = cur.fetchone()
    assert table_row is None

    container_name = pg_handle.name
    assert container_name.startswith(CONTAINER_PREFIX)
    inspect = _docker(["inspect", container_name])
    assert inspect.returncode == 0, inspect.stderr
    assert _published_host_port(container_name) == pg_handle.port
    assert pg_source.info.port == pg_handle.port

    cleanup_record["container"] = container_name
    cleanup_record["volumes"] = _container_volume_names(container_name)

    record_path = os.environ.get(SMOKE_RECORD_ENV)
    if record_path:
        Path(record_path).write_text(
            json.dumps({"name": container_name, "port": pg_handle.port}),
            encoding="utf-8",
        )
