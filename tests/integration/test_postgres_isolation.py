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

from tests.integration.conftest import CONTAINER_PREFIX, IMAGE, TEST_PASSWORD_ENV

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


def _terminate_and_reap(proc: subprocess.Popen[str]) -> tuple[str, str]:
    if proc.poll() is None:
        proc.terminate()
        try:
            return proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    return proc.communicate(timeout=10)


def _cleanup_recorded_containers(records: list[Path]) -> None:
    errors: list[str] = []
    for record in records:
        payload = _read_record(record)
        if payload is None:
            continue
        name = payload.get("name")
        if not isinstance(name, str) or not name.startswith(CONTAINER_PREFIX):
            continue
        try:
            _remove_owned_container(name)
        except AssertionError as exc:
            errors.append(str(exc))
    if errors:
        raise AssertionError("; ".join(errors))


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
        stdout, stderr = _terminate_and_reap(proc)
        raise AssertionError(
            f"pytest {node} timed out after {timeout:.0f}s\n{stdout}{stderr}"
        ) from None
    return subprocess.CompletedProcess(
        args=command,
        returncode=1 if proc.returncode is None else proc.returncode,
        stdout=stdout,
        stderr=stderr,
    )


def test_two_concurrent_smoke_processes(tmp_path: Path) -> None:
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
    released = False
    try:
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
            if payload_a is not None and payload_b is not None:
                name_a = payload_a.get("name")
                name_b = payload_b.get("name")
                if (
                    isinstance(name_a, str)
                    and isinstance(name_b, str)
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
        name_a = payload_a["name"]
        name_b = payload_b["name"]
        port_a = payload_a["port"]
        port_b = payload_b["port"]
        assert isinstance(name_a, str) and isinstance(name_b, str)
        assert name_a != name_b
        assert port_a != port_b
        assert name_a.startswith(CONTAINER_PREFIX)
        assert name_b.startswith(CONTAINER_PREFIX)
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
        if proc_a.poll() is None or proc_b.poll() is None:
            _terminate_and_reap(proc_a)
            _terminate_and_reap(proc_b)
        _cleanup_recorded_containers([record_a, record_b])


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
    record = tmp_path / "probe.json"
    owned: str | None = None
    try:
        _start_decoy(decoy)
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
            },
        )
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        payload = json.loads(record.read_text(encoding="utf-8"))
        owned = payload["name"]
        assert "password" not in payload
        assert isinstance(owned, str)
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
        _remove_owned_container(decoy)
        if owned is not None:
            _remove_owned_container(owned)


def test_failing_fixture_output_omits_credentials(tmp_path: Path) -> None:
    record = tmp_path / "probe-creds.json"
    owned: str | None = None
    try:
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
            },
            extra_args=["-l"],
        )
        output = result.stdout + result.stderr
        payload = json.loads(record.read_text(encoding="utf-8"))
        owned = payload["name"]
        assert "password" not in payload
        assert result.returncode != 0, output
        assert PASSWORD_SENTINEL not in output
        assert isinstance(owned, str) and owned
        assert _container_state(owned) == "absent"
        leftover_files = [
            path
            for path in tmp_path.rglob("*")
            if path.is_file() and PASSWORD_SENTINEL in path.read_text(encoding="utf-8")
        ]
        assert leftover_files == []
    finally:
        if owned is not None:
            _remove_owned_container(owned)


@pytest.mark.skipif(
    os.environ.get(PROBE_ENV) != "fail",
    reason="invoked by isolation failure-path tests",
)
def test_probe_pg_source_then_fail(pg_handle, pg_source) -> None:
    assert pg_source.info.password == os.environ[TEST_PASSWORD_ENV]
    record_path = os.environ[PROBE_RECORD_ENV]
    Path(record_path).write_text(
        json.dumps({"name": pg_handle.name, "port": pg_handle.port}),
        encoding="utf-8",
    )
    pytest.fail("intentional probe failure")
