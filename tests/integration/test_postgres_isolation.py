"""Concurrent smoke isolation, failure cleanup and credential omission."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from tests.integration.conftest import CONTAINER_PREFIX, IMAGE

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
SMOKE_NODE = (
    "tests/integration/test_postgres_smoke.py::test_pg_source_select_1_and_cleanup"
)
PROBE_NODE = "tests/integration/test_postgres_isolation.py::test_probe_pg_source_then_fail"
PROBE_ENV = "TOLLIPON_T008_PROBE"
PROBE_RECORD_ENV = "TOLLIPON_T008_PROBE_RECORD"
SMOKE_RECORD_ENV = "TOLLIPON_PG_SMOKE_RECORD"


def _docker(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
    )


def _container_exists(name: str) -> bool:
    return _docker(["inspect", name]).returncode == 0


def _run_pytest(
    node: str,
    *,
    extra_env: dict[str, str],
    extra_args: list[str] | None = None,
    timeout: float = 120,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.update(extra_env)
    command = [sys.executable, "-m", "pytest", node, "-vv", "--tb=long"]
    if extra_args:
        command.extend(extra_args)
    return subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def test_two_concurrent_smoke_processes(tmp_path: Path) -> None:
    record_a = tmp_path / "smoke-a.json"
    record_b = tmp_path / "smoke-b.json"
    env_a = os.environ.copy()
    env_b = os.environ.copy()
    env_a[SMOKE_RECORD_ENV] = str(record_a)
    env_b[SMOKE_RECORD_ENV] = str(record_b)
    command = [sys.executable, "-m", "pytest", SMOKE_NODE, "-q"]
    proc_a = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env_a,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    proc_b = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env_b,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    stdout_a, stderr_a = proc_a.communicate(timeout=120)
    stdout_b, stderr_b = proc_b.communicate(timeout=120)
    assert proc_a.returncode == 0, stdout_a + stderr_a
    assert proc_b.returncode == 0, stdout_b + stderr_b

    payload_a = json.loads(record_a.read_text(encoding="utf-8"))
    payload_b = json.loads(record_b.read_text(encoding="utf-8"))
    name_a = payload_a["name"]
    name_b = payload_b["name"]
    port_a = payload_a["port"]
    port_b = payload_b["port"]
    assert name_a != name_b
    assert port_a != port_b
    assert str(name_a).startswith(CONTAINER_PREFIX)
    assert str(name_b).startswith(CONTAINER_PREFIX)
    assert not _container_exists(name_a)
    assert not _container_exists(name_b)


def _start_decoy() -> str:
    name = f"{CONTAINER_PREFIX}decoy-{uuid.uuid4().hex}"
    password = uuid.uuid4().hex
    result = subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--name",
            name,
            "--env",
            "POSTGRES_PASSWORD",
            "--publish",
            "127.0.0.1::5432",
            IMAGE,
        ],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "POSTGRES_PASSWORD": password},
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return name


def test_failed_probe_cleans_owned_container_and_leaves_decoy(
    tmp_path: Path,
) -> None:
    decoy = _start_decoy()
    record = tmp_path / "probe.json"
    try:
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
            },
        )
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        payload = json.loads(record.read_text(encoding="utf-8"))
        owned = payload["name"]
        password = payload["password"]
        assert owned != decoy
        assert not _container_exists(owned), output
        assert _container_exists(decoy)
        assert password not in output
        assert "intentional probe failure" in output
    finally:
        _docker(["rm", "-f", "-v", decoy])


def test_failing_fixture_output_omits_credentials(tmp_path: Path) -> None:
    record = tmp_path / "probe-creds.json"
    result = _run_pytest(
        PROBE_NODE,
        extra_env={
            PROBE_ENV: "fail",
            PROBE_RECORD_ENV: str(record),
        },
        extra_args=["-l"],
    )
    output = result.stdout + result.stderr
    payload = json.loads(record.read_text(encoding="utf-8"))
    password = payload["password"]
    assert result.returncode != 0, output
    assert password not in output
    assert payload["name"] not in ("", None)
    assert not _container_exists(payload["name"])


@pytest.mark.skipif(
    os.environ.get(PROBE_ENV) != "fail",
    reason="invoked by isolation failure-path tests",
)
def test_probe_pg_source_then_fail(pg_handle, pg_source) -> None:
    record_path = os.environ[PROBE_RECORD_ENV]
    Path(record_path).write_text(
        json.dumps(
            {
                "name": pg_handle.name,
                "port": pg_handle.port,
                "password": pg_source.info.password,
            }
        ),
        encoding="utf-8",
    )
    pytest.fail("intentional probe failure")
