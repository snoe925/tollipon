"""Docker-free lifecycle failure paths for the SQL Server fixture."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from typing import Any

import pytest

from tests.integration import mssql_fixture
from tests.integration.mssql_fixture import (
    ACCEPT_EULA_ENV,
    ACCEPT_EULA_VALUE,
    CONTAINER_PREFIX,
    IMAGE,
    OWNER_LABEL,
    MssqlFixtureError,
    mssql_container,
)

PASSWORD = "Lifecycle-Secret-Password-1!"
CONTAINER_NAME = f"{CONTAINER_PREFIX}fixedname0001"


class FakeDocker:
    """Record docker argv and simulate daemon, timeout and cleanup outcomes."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.version_error: BaseException | None = None
        self.run_error: BaseException | None = None
        self.port_error: BaseException | None = None
        self.remove_result = subprocess.CompletedProcess(
            args=["docker", "rm"],
            returncode=0,
            stdout="",
            stderr="",
        )
        self.remove_error: BaseException | None = None
        self.logs = (
            f"startup failed password={PASSWORD} MSSQL_SA_PASSWORD={PASSWORD}"
        )
        self.next_port = 41001
        self.started: list[str] = []
        self.tokens: dict[str, str] = {}

    def __call__(
        self,
        args: list[str],
        *,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        del timeout
        self.calls.append(list(args))
        if any(part == "prune" or part.endswith("prune") for part in args):
            raise AssertionError(f"shared Docker prune is forbidden: {args}")
        if args[:1] == ["version"]:
            if self.version_error is not None:
                raise self.version_error
            return _ok(args, stdout="Docker version 29")
        if args[:2] == ["image", "inspect"]:
            digest = IMAGE.rsplit("@", 1)[-1]
            if "--format" in args:
                return _ok(args, stdout=f"mcr.microsoft.com/mssql/server@{digest}\n")
            return _ok(args, stdout="[]")
        if args[:1] == ["pull"]:
            return _ok(args, stdout=f"pulled {IMAGE}")
        if args[:1] == ["run"]:
            if env is not None:
                assert env.get("MSSQL_SA_PASSWORD") == PASSWORD
                assert env.get("ACCEPT_EULA") == ACCEPT_EULA_VALUE
            name = args[args.index("--name") + 1]
            label = args[args.index("--label") + 1]
            token = label.split("=", 1)[1]
            self.started.append(name)
            self.tokens[name] = token
            if self.run_error is not None:
                raise self.run_error
            return _ok(args, stdout="container-id")
        if args[:1] == ["inspect"]:
            if isinstance(self.version_error, FileNotFoundError):
                raise self.version_error
            name = args[1]
            if name not in self.started:
                detail = self.remove_result.stderr or f"Error: No such object: {name}"
                return subprocess.CompletedProcess(
                    args=["docker", *args],
                    returncode=1,
                    stdout="",
                    stderr=detail,
                )
            payload = [
                {"Config": {"Labels": {OWNER_LABEL: self.tokens.get(name, "")}}}
            ]
            return _ok(args, stdout=json.dumps(payload))
        if args[:1] == ["port"]:
            if self.port_error is not None:
                raise self.port_error
            port = self.next_port
            self.next_port += 1
            return _ok(args, stdout=f"127.0.0.1:{port}\n")
        if args[:1] == ["logs"]:
            return subprocess.CompletedProcess(
                args=["docker", *args],
                returncode=0,
                stdout=self.logs,
                stderr="",
            )
        if args[:1] == ["rm"]:
            if self.remove_error is not None:
                raise self.remove_error
            return subprocess.CompletedProcess(
                args=["docker", *args],
                returncode=self.remove_result.returncode,
                stdout=self.remove_result.stdout,
                stderr=self.remove_result.stderr,
            )
        raise AssertionError(f"unexpected docker command: {args}")


def _ok(
    args: list[str], *, stdout: str = "", stderr: str = ""
) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(
        args=["docker", *args],
        returncode=0,
        stdout=stdout,
        stderr=stderr,
    )


def _error_text(exc: BaseException, seen: set[int] | None = None) -> str:
    if seen is None:
        seen = set()
    marker = id(exc)
    if marker in seen:
        return ""
    seen.add(marker)
    parts = [str(exc), repr(exc)]
    if isinstance(exc, BaseExceptionGroup):
        for nested in exc.exceptions:
            parts.append(_error_text(nested, seen))
    cause = exc.__cause__ or exc.__context__
    if cause is not None and cause is not exc:
        parts.append(_error_text(cause, seen))
    return "\n".join(parts)


class ReadyConn:
    closed = False

    def cursor(self) -> Any:
        return self

    def __enter__(self) -> Any:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, _sql: str) -> None:
        return None

    def fetchone(self) -> tuple[int]:
        return (1,)

    def close(self) -> None:
        self.closed = True


class FakePymssql:
    class Error(Exception):
        pass


def _install(
    monkeypatch: pytest.MonkeyPatch,
    fake: FakeDocker,
    *,
    connect: Callable[..., Any] | None = None,
) -> ReadyConn:
    conn = ReadyConn()
    monkeypatch.setenv(ACCEPT_EULA_ENV, ACCEPT_EULA_VALUE)
    monkeypatch.setattr(mssql_fixture, "_require_supported_host", lambda: None)
    monkeypatch.setattr(mssql_fixture, "_require_pymssql", lambda: FakePymssql)
    monkeypatch.setattr(mssql_fixture, "_docker", fake)
    monkeypatch.setattr(mssql_fixture, "generate_password", lambda: PASSWORD)
    monkeypatch.setattr(
        mssql_fixture.uuid,
        "uuid4",
        lambda: type("U", (), {"hex": "fixedname0001"})(),
    )
    monkeypatch.setattr(mssql_fixture, "READY_DEADLINE_SECONDS", 0.2)
    monkeypatch.setattr(mssql_fixture, "POLL_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(mssql_fixture, "STARTUP_DEADLINE_SECONDS", 1.0)
    if connect is None:
        monkeypatch.setattr(
            mssql_fixture,
            "_wait_until_ready",
            lambda _name, _port, _password: conn,
        )
    else:
        monkeypatch.setattr(mssql_fixture, "_connect", connect)
    monkeypatch.setattr(
        mssql_fixture,
        "_provision",
        lambda *_args, **_kwargs: (conn, conn, conn, "16.0.1000.6"),
    )
    return conn


def _rm_names(fake: FakeDocker) -> list[str]:
    names: list[str] = []
    for args in fake.calls:
        if args[:3] == ["rm", "-f", "-v"] and len(args) == 4:
            names.append(args[3])
    return names


def test_unavailable_daemon_fails_without_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.version_error = subprocess.CalledProcessError(
        1,
        ["docker", "version"],
        output="",
        stderr=f"Cannot connect to the Docker daemon password={PASSWORD}",
    )
    _install(monkeypatch, fake)

    with (
        pytest.raises((MssqlFixtureError, BaseExceptionGroup)) as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert "daemon is unavailable" in text
    assert PASSWORD not in text
    assert _rm_names(fake) == []
    assert all("prune" not in args for args in fake.calls)


def test_missing_docker_command_fails_without_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.version_error = FileNotFoundError("docker")
    fake.remove_error = FileNotFoundError("docker")
    _install(monkeypatch, fake)

    with (
        pytest.raises((MssqlFixtureError, BaseExceptionGroup)) as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert "Docker is required" in text
    assert PASSWORD not in text


def test_startup_timeout_cleans_only_owned_container(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.run_error = subprocess.TimeoutExpired(["docker", "run"], timeout=1)
    _install(monkeypatch, fake)

    with (
        pytest.raises(MssqlFixtureError, match="Timed out starting") as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert CONTAINER_NAME in text
    assert PASSWORD not in text
    assert _rm_names(fake) == [CONTAINER_NAME]
    assert ["rm", "-f", "-v", CONTAINER_NAME] in fake.calls
    assert all(
        args[:1] != ["rm"] or args == ["rm", "-f", "-v", CONTAINER_NAME]
        for args in fake.calls
    )


def test_readiness_timeout_cleans_container_and_omits_password(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()

    def _never_ready(
        port: int, user: str, password: str, database: str
    ) -> Any:
        del port, user, database
        raise OSError(f"connection refused password={password}")

    _install(monkeypatch, fake, connect=_never_ready)

    with (
        pytest.raises(MssqlFixtureError, match="did not answer SELECT 1") as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not become ready")

    text = _error_text(caught.value)
    assert PASSWORD not in text
    assert _rm_names(fake) == [CONTAINER_NAME]


def test_failed_cleanup_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeDocker()
    fake.remove_result = subprocess.CompletedProcess(
        args=["docker", "rm"],
        returncode=1,
        stdout="",
        stderr=f"permission denied password={PASSWORD}",
    )
    conn = _install(monkeypatch, fake)

    with (
        pytest.raises(MssqlFixtureError, match="Failed to remove") as caught,
        mssql_container() as handle,
    ):
        assert handle.name == CONTAINER_NAME

    text = _error_text(caught.value)
    assert PASSWORD not in text
    assert conn.closed is True
    assert _rm_names(fake) == [CONTAINER_NAME]


def test_cleanup_failure_preserves_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.run_error = subprocess.CalledProcessError(
        1,
        ["docker", "run"],
        output="",
        stderr="port is already allocated",
    )
    fake.remove_result = subprocess.CompletedProcess(
        args=["docker", "rm"],
        returncode=1,
        stdout="",
        stderr="device or resource busy",
    )
    _install(monkeypatch, fake)

    with pytest.raises(BaseExceptionGroup) as caught, mssql_container():
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert "Failed to start SQL Server container" in text
    assert "Failed to remove SQL Server container" in text
    assert PASSWORD not in text
    assert _rm_names(fake) == [CONTAINER_NAME]


def test_missing_container_on_cleanup_is_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.version_error = subprocess.CalledProcessError(
        1,
        ["docker", "version"],
        output="",
        stderr="Cannot connect to the Docker daemon",
    )
    fake.remove_result = subprocess.CompletedProcess(
        args=["docker", "rm"],
        returncode=1,
        stdout="",
        stderr=f"Error: No such container: {CONTAINER_NAME}",
    )
    _install(monkeypatch, fake)

    with (
        pytest.raises((MssqlFixtureError, BaseExceptionGroup)),
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    assert _rm_names(fake) == []


def test_successful_lifecycle_uses_unique_owned_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    conn = _install(monkeypatch, fake)

    with mssql_container() as handle:
        assert handle.name == CONTAINER_NAME
        assert handle.port == 41001
        assert handle.admin is conn
        assert PASSWORD not in repr(handle)

    assert conn.closed is True
    assert _rm_names(fake) == [CONTAINER_NAME]
    assert all(call[0] != "system" for call in fake.calls)
    assert all("prune" not in part for call in fake.calls for part in call)


def test_missing_eula_does_not_start_sql_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    _install(monkeypatch, fake)
    monkeypatch.delenv(ACCEPT_EULA_ENV, raising=False)

    with (
        pytest.raises(MssqlFixtureError, match="ACCEPT_EULA=Y"),
        mssql_container(),
    ):
        raise AssertionError("fixture should not start without EULA acceptance")

    assert fake.calls == []
