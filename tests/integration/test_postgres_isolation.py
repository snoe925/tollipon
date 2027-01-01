"""Concurrent smoke isolation, failure cleanup and credential omission."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from tests.integration.conftest import (
    CONTAINER_PREFIX,
    IMAGE,
    TEST_CONTAINER_NAME_ENV,
    TEST_PASSWORD_ENV,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
SMOKE_NODE = (
    "tests/integration/test_postgres_smoke.py::test_pg_source_select_1_and_cleanup"
)
PROBE_NODE = "tests/integration/test_postgres_isolation.py::test_probe_pg_source_then_fail"
PROBE_ENV = "TOLLIPON_T008_PROBE"
PROBE_RECORD_ENV = "TOLLIPON_T008_PROBE_RECORD"
SMOKE_RECORD_ENV = "TOLLIPON_PG_SMOKE_RECORD"
SMOKE_HOLD_ENV = "TOLLIPON_PG_SMOKE_HOLD"
PAUSE_BEFORE_RECORD_ENV = "TOLLIPON_PG_PAUSE_BEFORE_RECORD"
PASSWORD_SENTINEL = "t008-isolation-sentinel-password"
READY_TIMEOUT_SECONDS = 90.0
EXIT_TIMEOUT_SECONDS = 60.0
POLL_INTERVAL_SECONDS = 0.1


def _docker(
    args: list[str], *, timeout: float | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _combined_output(result: subprocess.CompletedProcess[str]) -> str:
    return f"{result.stdout or ''}{result.stderr or ''}"


def _is_not_found(detail: str) -> bool:
    lowered = detail.lower()
    return "no such object" in lowered or "no such container" in lowered


def _container_state(name: str) -> str:
    try:
        result = _docker(["inspect", name], timeout=15)
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(f"timed out inspecting container {name}") from exc
    if result.returncode == 0:
        return "present"
    detail = _combined_output(result)
    if _is_not_found(detail):
        return "absent"
    raise AssertionError(
        f"docker inspect for {name} failed without proving absence: {detail}"
    )


def _remove_owned_container(name: str) -> None:
    try:
        result = _docker(["rm", "-f", "-v", name], timeout=30)
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(f"timed out removing owned container {name}") from exc
    if result.returncode == 0:
        return
    detail = _combined_output(result)
    if _is_not_found(detail):
        return
    raise AssertionError(f"failed to remove owned container {name}: {detail}")


def _cleanup_owned_containers(names: list[str]) -> None:
    errors: list[str] = []
    for name in names:
        try:
            _remove_owned_container(name)
        except AssertionError as exc:
            errors.append(str(exc))
    if errors:
        raise AssertionError("; ".join(errors))


def _reserve_container_name() -> str:
    return f"{CONTAINER_PREFIX}{uuid.uuid4().hex}"


def _read_record(path: Path) -> dict[str, object] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    return payload


def _reap_child(proc: subprocess.Popen[str] | None) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    if proc.stdout is not None:
        proc.stdout.close()
    if proc.stderr is not None:
        proc.stderr.close()


def _wait_until_present(name: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _container_state(name) == "present":
            return
        time.sleep(POLL_INTERVAL_SECONDS)
    raise AssertionError(f"timed out waiting for container {name} to start")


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
    proc = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _reap_child(proc)
        raise AssertionError(
            f"pytest {node} timed out after {timeout:.0f}s"
        ) from None
    return subprocess.CompletedProcess(
        args=command,
        returncode=1 if proc.returncode is None else proc.returncode,
        stdout=stdout,
        stderr=stderr,
    )


def test_two_concurrent_smoke_processes(tmp_path: Path) -> None:
    name_a = _reserve_container_name()
    name_b = _reserve_container_name()
    owned = [name_a, name_b]
    record_a = tmp_path / "smoke-a.json"
    record_b = tmp_path / "smoke-b.json"
    hold_a = tmp_path / "smoke-a.release"
    hold_b = tmp_path / "smoke-b.release"
    env_a = os.environ.copy()
    env_b = os.environ.copy()
    env_a[SMOKE_RECORD_ENV] = str(record_a)
    env_b[SMOKE_RECORD_ENV] = str(record_b)
    env_a[SMOKE_HOLD_ENV] = str(hold_a)
    env_b[SMOKE_HOLD_ENV] = str(hold_b)
    env_a[TEST_CONTAINER_NAME_ENV] = name_a
    env_b[TEST_CONTAINER_NAME_ENV] = name_b
    command = [sys.executable, "-m", "pytest", SMOKE_NODE, "-q"]
    proc_a: subprocess.Popen[str] | None = None
    proc_b: subprocess.Popen[str] | None = None
    released = False
    try:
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
        deadline = time.monotonic() + READY_TIMEOUT_SECONDS
        payload_a: dict[str, object] | None = None
        payload_b: dict[str, object] | None = None
        while time.monotonic() < deadline:
            if proc_a.poll() is not None or proc_b.poll() is not None:
                stdout_a, stderr_a = proc_a.communicate(timeout=10)
                stdout_b, stderr_b = proc_b.communicate(timeout=10)
                raise AssertionError(
                    "a concurrent smoke process exited before both containers "
                    f"were live\n{stdout_a}{stderr_a}{stdout_b}{stderr_b}"
                )
            payload_a = _read_record(record_a)
            payload_b = _read_record(record_b)
            if (
                payload_a is not None
                and payload_b is not None
                and _container_state(name_a) == "present"
                and _container_state(name_b) == "present"
            ):
                break
            time.sleep(POLL_INTERVAL_SECONDS)
        else:
            raise AssertionError(
                "timed out waiting for both concurrent smoke containers to be live"
            )

        assert payload_a is not None and payload_b is not None
        assert payload_a["name"] == name_a
        assert payload_b["name"] == name_b
        port_a = payload_a["port"]
        port_b = payload_b["port"]
        assert name_a != name_b
        assert port_a != port_b
        assert _container_state(name_a) == "present"
        assert _container_state(name_b) == "present"

        hold_a.write_text("release", encoding="utf-8")
        hold_b.write_text("release", encoding="utf-8")
        released = True

        stdout_a, stderr_a = proc_a.communicate(timeout=EXIT_TIMEOUT_SECONDS)
        stdout_b, stderr_b = proc_b.communicate(timeout=EXIT_TIMEOUT_SECONDS)
        assert proc_a.returncode == 0, stdout_a + stderr_a
        assert proc_b.returncode == 0, stdout_b + stderr_b
        assert _container_state(name_a) == "absent"
        assert _container_state(name_b) == "absent"
    finally:
        if not released:
            hold_a.write_text("release", encoding="utf-8")
            hold_b.write_text("release", encoding="utf-8")
        _reap_child(proc_a)
        _reap_child(proc_b)
        _cleanup_owned_containers(owned)


def test_timeout_after_docker_start_before_record_cleans_owned_container(
    tmp_path: Path,
) -> None:
    owned = _reserve_container_name()
    record = tmp_path / "smoke-timeout.json"
    pause = tmp_path / "smoke-timeout.pause"
    env = os.environ.copy()
    env[TEST_CONTAINER_NAME_ENV] = owned
    env[SMOKE_RECORD_ENV] = str(record)
    env[PAUSE_BEFORE_RECORD_ENV] = str(pause)
    proc: subprocess.Popen[str] | None = None
    try:
        proc = subprocess.Popen(
            [sys.executable, "-m", "pytest", SMOKE_NODE, "-q"],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        _wait_until_present(owned, READY_TIMEOUT_SECONDS)
        assert not record.exists()
        _reap_child(proc)
        proc = None
        assert not record.exists()
        _cleanup_owned_containers([owned])
        assert _container_state(owned) == "absent"
    finally:
        pause.write_text("release", encoding="utf-8")
        _reap_child(proc)
        _cleanup_owned_containers([owned])


def _start_decoy(name: str) -> None:
    password = uuid.uuid4().hex
    try:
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
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(f"timed out starting decoy container {name}") from exc
    assert result.returncode == 0, result.stderr


def test_failed_probe_cleans_owned_container_and_leaves_decoy(
    tmp_path: Path,
) -> None:
    decoy = f"{CONTAINER_PREFIX}decoy-{uuid.uuid4().hex}"
    owned = _reserve_container_name()
    record = tmp_path / "probe.json"
    try:
        _start_decoy(decoy)
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
                TEST_CONTAINER_NAME_ENV: owned,
            },
        )
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        payload = json.loads(record.read_text(encoding="utf-8"))
        assert payload["name"] == owned
        assert "password" not in payload
        assert owned != decoy
        assert _container_state(owned) == "absent", output
        assert _container_state(decoy) == "present"
        assert PASSWORD_SENTINEL not in output
        assert "intentional probe failure" in output
        leftover_files = [
            path
            for path in tmp_path.rglob("*")
            if path.is_file() and PASSWORD_SENTINEL in path.read_text(encoding="utf-8")
        ]
        assert leftover_files == []
    finally:
        _cleanup_owned_containers([decoy, owned])


def test_failing_fixture_output_omits_credentials(tmp_path: Path) -> None:
    owned = _reserve_container_name()
    record = tmp_path / "probe-creds.json"
    try:
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
                TEST_CONTAINER_NAME_ENV: owned,
            },
            extra_args=["-l"],
        )
        output = result.stdout + result.stderr
        payload = json.loads(record.read_text(encoding="utf-8"))
        assert payload["name"] == owned
        assert "password" not in payload
        assert result.returncode != 0, output
        assert PASSWORD_SENTINEL not in output
        assert _container_state(owned) == "absent"
        leftover_files = [
            path
            for path in tmp_path.rglob("*")
            if path.is_file() and PASSWORD_SENTINEL in path.read_text(encoding="utf-8")
        ]
        assert leftover_files == []
    finally:
        _cleanup_owned_containers([owned])


@pytest.mark.skipif(
    os.environ.get(PROBE_ENV) != "fail",
    reason="invoked by isolation failure-path tests",
)
def test_probe_pg_source_then_fail(pg_handle, pg_source) -> None:
    assert pg_source.info.password == os.environ[TEST_PASSWORD_ENV]
    reserved = os.environ.get(TEST_CONTAINER_NAME_ENV)
    if reserved:
        assert pg_handle.name == reserved
    record_path = os.environ[PROBE_RECORD_ENV]
    Path(record_path).write_text(
        json.dumps({"name": pg_handle.name, "port": pg_handle.port}),
        encoding="utf-8",
    )
    pytest.fail("intentional probe failure")
