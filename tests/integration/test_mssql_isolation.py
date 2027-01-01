"""Concurrent SQL Server smoke isolation, failure cleanup and credential omission."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from tests.integration import mssql_fixture
from tests.integration.mssql_fixture import (
    ACCEPT_EULA_ENV,
    ACCEPT_EULA_VALUE,
    CONTAINER_PREFIX,
    FAIL_STAGE_ENV,
    IMAGE,
    OWNER_LABEL,
    OWNERSHIP_RECORD_ENV,
    TEST_PASSWORD_ENV,
    MssqlFixtureError,
    mssql_container,
)

pytestmark = [pytest.mark.integration, pytest.mark.mssql]

REPO_ROOT = Path(__file__).resolve().parents[2]
SMOKE_NODE = (
    "tests/integration/test_mssql_smoke.py::test_mssql_select_1_and_cleanup"
)
PROBE_NODE = "tests/integration/test_mssql_isolation.py::test_probe_mssql_then_fail"
PROBE_ENV = "TOLLIPON_T017_PROBE"
PROBE_RECORD_ENV = "TOLLIPON_T017_PROBE_RECORD"
SMOKE_RECORD_ENV = "TOLLIPON_MSSQL_SMOKE_RECORD"
SMOKE_HOLD_ENV = "TOLLIPON_MSSQL_SMOKE_HOLD"
PAUSE_BEFORE_RECORD_ENV = "TOLLIPON_MSSQL_PAUSE_BEFORE_RECORD"
PASSWORD_SENTINEL = "T017-Isolation-Sentinel-1!"
READY_TIMEOUT_SECONDS = 180.0
EXIT_TIMEOUT_SECONDS = 90.0
POLL_INTERVAL_SECONDS = 0.1


def _docker(
    args: list[str], *, timeout: float | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=30 if timeout is None else timeout,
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


def _inspect_identity(ref: str) -> tuple[str, str] | None:
    try:
        result = _docker(["inspect", ref], timeout=15)
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(f"timed out inspecting container {ref}") from exc
    if result.returncode == 0:
        payload = json.loads(result.stdout)
        record = payload[0]
        container_id = record.get("Id")
        labels = record.get("Config", {}).get("Labels") or {}
        token = labels.get(OWNER_LABEL)
        if not isinstance(container_id, str) or not container_id:
            raise AssertionError(f"docker inspect for {ref} returned no immutable id")
        return container_id, token if isinstance(token, str) else ""
    detail = _combined_output(result)
    if _is_not_found(detail):
        return None
    raise AssertionError(
        f"docker inspect for {ref} failed without proving absence: {detail}"
    )


def _remove_owned_container(
    name: str, token: str | None = None, container_id: str | None = None
) -> None:
    if not token:
        return
    identity = _inspect_identity(container_id or name)
    if identity is None:
        return
    current_id, current_token = identity
    if current_token != token:
        return
    if container_id is not None and current_id != container_id:
        return
    try:
        result = _docker(["rm", "-f", "-v", current_id], timeout=30)
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(
            f"timed out removing owned container {current_id}"
        ) from exc
    if result.returncode == 0:
        return
    detail = _combined_output(result)
    if _is_not_found(detail):
        return
    raise AssertionError(f"failed to remove owned container {current_id}: {detail}")


def _read_ownership(path: Path) -> tuple[str, str, str] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    name = payload.get("name")
    token = payload.get("token")
    container_id = payload.get("id", "")
    if (
        isinstance(name, str)
        and name.startswith(CONTAINER_PREFIX)
        and isinstance(token, str)
        and isinstance(container_id, str)
    ):
        return name, token, container_id
    return None


def _read_ownership_name(path: Path) -> str | None:
    owned = _read_ownership(path)
    if owned is None:
        return None
    return owned[0]


def _owned_records(paths: list[Path]) -> list[tuple[str, str, str]]:
    records: list[tuple[str, str, str]] = []
    for path in paths:
        owned = _read_ownership(path)
        if owned is not None:
            records.append(owned)
    return records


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


def _reap_and_cleanup(
    procs: list[subprocess.Popen[str] | None],
    ownership_paths: list[Path],
    extra_names: list[tuple[str, str, str]] | None = None,
) -> None:
    errors: list[str] = []
    for proc in procs:
        try:
            _reap_child(proc)
        except (OSError, subprocess.TimeoutExpired) as exc:
            errors.append(f"failed to reap child process: {exc}")
    seen: set[str] = set()
    for name, token, container_id in _owned_records(ownership_paths):
        marker = container_id or name
        if marker in seen:
            continue
        seen.add(marker)
        try:
            _remove_owned_container(name, token, container_id or None)
        except AssertionError as exc:
            errors.append(str(exc))
    if extra_names:
        for item in extra_names:
            if isinstance(item, tuple):
                name, token, container_id = item
            else:
                continue
            marker = container_id or name
            if marker in seen:
                continue
            seen.add(marker)
            try:
                _remove_owned_container(name, token, container_id or None)
            except AssertionError as exc:
                errors.append(str(exc))
    if errors:
        raise AssertionError("; ".join(errors))


def _wait_for_ownership(path: Path, timeout: float) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        name = _read_ownership_name(path)
        if name is not None:
            return name
        time.sleep(POLL_INTERVAL_SECONDS)
    raise AssertionError(f"timed out waiting for ownership record {path}")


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
    timeout: float = 180,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env[ACCEPT_EULA_ENV] = ACCEPT_EULA_VALUE
    env.update(extra_env)
    command = [
        sys.executable,
        "-m",
        "pytest",
        node,
        "--run-mssql",
        "-vv",
        "--tb=long",
    ]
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


def _mssql_env() -> dict[str, str]:
    env = os.environ.copy()
    env[ACCEPT_EULA_ENV] = ACCEPT_EULA_VALUE
    return env


def test_two_concurrent_smoke_processes(tmp_path: Path) -> None:
    ownership_a = tmp_path / "owner-a.txt"
    ownership_b = tmp_path / "owner-b.txt"
    record_a = tmp_path / "smoke-a.json"
    record_b = tmp_path / "smoke-b.json"
    hold_a = tmp_path / "smoke-a.release"
    hold_b = tmp_path / "smoke-b.release"
    env_a = _mssql_env()
    env_b = _mssql_env()
    env_a[SMOKE_RECORD_ENV] = str(record_a)
    env_b[SMOKE_RECORD_ENV] = str(record_b)
    env_a[SMOKE_HOLD_ENV] = str(hold_a)
    env_b[SMOKE_HOLD_ENV] = str(hold_b)
    env_a[OWNERSHIP_RECORD_ENV] = str(ownership_a)
    env_b[OWNERSHIP_RECORD_ENV] = str(ownership_b)
    command = [
        sys.executable,
        "-m",
        "pytest",
        SMOKE_NODE,
        "--run-mssql",
        "-q",
    ]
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
        name_a: str | None = None
        name_b: str | None = None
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
            name_a = _read_ownership_name(ownership_a)
            name_b = _read_ownership_name(ownership_b)
            payload_a = _read_record(record_a)
            payload_b = _read_record(record_b)
            if (
                name_a is not None
                and name_b is not None
                and payload_a is not None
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

        assert name_a is not None and name_b is not None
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
        _reap_and_cleanup([proc_a, proc_b], [ownership_a, ownership_b])


def test_timeout_after_docker_start_before_record_cleans_owned_container(
    tmp_path: Path,
) -> None:
    ownership = tmp_path / "owner-timeout.txt"
    record = tmp_path / "smoke-timeout.json"
    pause = tmp_path / "smoke-timeout.pause"
    env = _mssql_env()
    env[OWNERSHIP_RECORD_ENV] = str(ownership)
    env[SMOKE_RECORD_ENV] = str(record)
    env[PAUSE_BEFORE_RECORD_ENV] = str(pause)
    proc: subprocess.Popen[str] | None = None
    try:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "pytest",
                SMOKE_NODE,
                "--run-mssql",
                "-q",
            ],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        owned = _wait_for_ownership(ownership, READY_TIMEOUT_SECONDS)
        _wait_until_present(owned, READY_TIMEOUT_SECONDS)
        assert not record.exists()
        _reap_child(proc)
        proc = None
        assert not record.exists()
        _reap_and_cleanup([], [ownership])
        assert _container_state(owned) == "absent"
    finally:
        pause.write_text("release", encoding="utf-8")
        _reap_and_cleanup([proc], [ownership])


def _start_decoy(name: str) -> tuple[str, str, str]:
    password = "Decoy-Password-1!"
    token = uuid.uuid4().hex
    try:
        result = subprocess.run(
            [
                "docker",
                "run",
                "--detach",
                "--name",
                name,
                "--label",
                f"{OWNER_LABEL}={token}",
                "--env",
                "ACCEPT_EULA=Y",
                "--env",
                "MSSQL_SA_PASSWORD",
                "--publish",
                "127.0.0.1::1433",
                IMAGE,
            ],
            check=False,
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "ACCEPT_EULA": "Y",
                "MSSQL_SA_PASSWORD": password,
            },
            timeout=120,
        )
    except subprocess.TimeoutExpired as exc:
        identity = _inspect_identity(name)
        if identity is not None and identity[1] == token:
            _remove_owned_container(name, token, identity[0])
        raise AssertionError(f"timed out starting decoy container {name}") from exc
    if result.returncode != 0:
        identity = _inspect_identity(name)
        if identity is not None and identity[1] == token:
            _remove_owned_container(name, token, identity[0])
        raise AssertionError(f"failed to start decoy container {name}: {result.stderr}")
    identity = _inspect_identity(name)
    assert identity is not None
    assert identity[1] == token
    return name, token, identity[0]


def test_same_name_decoy_survives_failed_launch_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixed = uuid.uuid4().hex
    decoy = f"{CONTAINER_PREFIX}{fixed}"
    ownership = tmp_path / "owner-decoy.json"
    decoy_record: tuple[str, str, str] | None = None
    try:
        decoy_record = _start_decoy(decoy)
        monkeypatch.setattr(
            mssql_fixture.uuid,
            "uuid4",
            lambda: type("U", (), {"hex": fixed})(),
        )
        monkeypatch.setenv(OWNERSHIP_RECORD_ENV, str(ownership))
        monkeypatch.setenv(ACCEPT_EULA_ENV, ACCEPT_EULA_VALUE)
        with (
            pytest.raises(MssqlFixtureError, match="Failed to start"),
            mssql_container(),
        ):
            raise AssertionError("fixture should not start over a decoy")
        assert _container_state(decoy) == "present"
        owned = _read_ownership(ownership)
        assert owned is not None
        assert owned[0] == decoy
        _reap_and_cleanup([], [ownership])
        assert _container_state(decoy) == "present"
    finally:
        if decoy_record is not None:
            _remove_owned_container(*decoy_record)


def test_failed_probe_cleans_owned_container_and_leaves_decoy(
    tmp_path: Path,
) -> None:
    decoy = f"{CONTAINER_PREFIX}decoy-{uuid.uuid4().hex}"
    ownership = tmp_path / "owner-probe.txt"
    record = tmp_path / "probe.json"
    decoy_record: tuple[str, str, str] | None = None
    try:
        decoy_record = _start_decoy(decoy)
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
                OWNERSHIP_RECORD_ENV: str(ownership),
            },
        )
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        owned = _read_ownership_name(ownership)
        payload = json.loads(record.read_text(encoding="utf-8"))
        assert owned is not None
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
        extra = [decoy_record] if decoy_record is not None else None
        _reap_and_cleanup([], [ownership], extra_names=extra)


def test_failing_fixture_output_omits_credentials(tmp_path: Path) -> None:
    ownership = tmp_path / "owner-creds.txt"
    record = tmp_path / "probe-creds.json"
    try:
        result = _run_pytest(
            PROBE_NODE,
            extra_env={
                PROBE_ENV: "fail",
                PROBE_RECORD_ENV: str(record),
                TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
                OWNERSHIP_RECORD_ENV: str(ownership),
            },
            extra_args=["-l"],
        )
        output = result.stdout + result.stderr
        owned = _read_ownership_name(ownership)
        payload = json.loads(record.read_text(encoding="utf-8"))
        assert owned is not None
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
        _reap_and_cleanup([], [ownership])


@pytest.mark.skipif(
    os.environ.get(PROBE_ENV) != "fail",
    reason="invoked by isolation failure-path tests",
)
def test_probe_mssql_then_fail(mssql_handle) -> None:
    record_path = os.environ[PROBE_RECORD_ENV]
    Path(record_path).write_text(
        json.dumps({"name": mssql_handle.name, "port": mssql_handle.port}),
        encoding="utf-8",
    )
    pytest.fail("intentional probe failure")


def test_same_name_replacement_survives_owned_cleanup(tmp_path: Path) -> None:
    name = f"{CONTAINER_PREFIX}replace-{uuid.uuid4().hex}"
    original = _start_decoy(name)
    replacement: tuple[str, str, str] | None = None
    try:
        _remove_owned_container(*original)
        assert _container_state(name) == "absent"
        replacement = _start_decoy(name)
        assert replacement[2] != original[2]
        _remove_owned_container(*original)
        assert _container_state(name) == "present"
        current = _inspect_identity(name)
        assert current is not None
        assert current[0] == replacement[2]
        assert current[1] == replacement[1]
    finally:
        if replacement is not None:
            _remove_owned_container(*replacement)
        _remove_owned_container(*original)


def test_failed_decoy_start_does_not_remove_unowned_same_name_container() -> None:
    name = f"{CONTAINER_PREFIX}unowned-{uuid.uuid4().hex}"
    password = "Unowned-Password-1!"
    started = subprocess.run(
        [
            "docker",
            "run",
            "--detach",
            "--name",
            name,
            "--env",
            "ACCEPT_EULA=Y",
            "--env",
            "MSSQL_SA_PASSWORD",
            "--publish",
            "127.0.0.1::1433",
            IMAGE,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
        env={
            **os.environ,
            "ACCEPT_EULA": "Y",
            "MSSQL_SA_PASSWORD": password,
        },
    )
    assert started.returncode == 0, started.stderr
    identity = _inspect_identity(name)
    assert identity is not None
    try:
        with pytest.raises(AssertionError, match="failed to start decoy"):
            _start_decoy(name)
        assert _container_state(name) == "present"
        current = _inspect_identity(name)
        assert current is not None
        assert current[0] == identity[0]
        assert current[1] == ""
    finally:
        subprocess.run(
            ["docker", "rm", "-f", "-v", identity[0]],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )


@pytest.mark.parametrize(
    ("stage", "expected"),
    [
        ("start", "injected start driver failure"),
        ("inspect", "injected inspect driver failure"),
        ("readiness", "injected readiness driver failure"),
        ("admin_connect", "injected admin_connect driver failure"),
        ("create_login", "credential-bearing SQL Server statement failed"),
    ],
)
def test_injected_failure_output_omits_credentials(
    tmp_path: Path, stage: str, expected: str
) -> None:
    ownership = tmp_path / f"owner-{stage}.txt"
    result = _run_pytest(
        "tests/integration/test_mssql_isolation.py::test_probe_mssql_then_fail",
        extra_env={
            PROBE_ENV: "fail",
            PROBE_RECORD_ENV: str(tmp_path / f"probe-{stage}.json"),
            TEST_PASSWORD_ENV: PASSWORD_SENTINEL,
            OWNERSHIP_RECORD_ENV: str(ownership),
            FAIL_STAGE_ENV: stage,
        },
        extra_args=["-l"],
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert expected in output, output
    assert PASSWORD_SENTINEL not in output
    owned = _read_ownership(ownership)
    assert owned is not None, output
    assert owned[0].startswith(CONTAINER_PREFIX)
    assert _container_state(owned[0]) == "absent", output
    leftover_files = [
        path
        for path in tmp_path.rglob("*")
        if path.is_file() and PASSWORD_SENTINEL in path.read_text(encoding="utf-8")
    ]
    assert leftover_files == []
