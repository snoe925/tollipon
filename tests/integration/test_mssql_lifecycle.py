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
CONTAINER_ID = "cid-fixedname0001"


class FakeDocker:
    """Record docker argv and simulate daemon, timeout and cleanup outcomes."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.version_error: BaseException | None = None
        self.run_error: BaseException | None = None
        self.inspect_error: BaseException | None = None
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
        self.containers: dict[str, dict[str, str]] = {}
        self.names: dict[str, str] = {}
        self.replace_on_remove: dict[str, str] | None = None

    def __call__(
        self,
        args: list[str],
        *,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        if timeout is None:
            raise AssertionError(f"docker command missing timeout: {args}")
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
            self.containers[CONTAINER_ID] = {
                "id": CONTAINER_ID,
                "name": name,
                "token": token,
            }
            self.names[name] = CONTAINER_ID
            if self.run_error is not None:
                raise self.run_error
            return _ok(args, stdout=f"{CONTAINER_ID}\n")
        if args[:1] == ["inspect"]:
            if isinstance(self.version_error, FileNotFoundError):
                raise self.version_error
            if self.inspect_error is not None:
                raise self.inspect_error
            ref = args[1]
            container_id = ref if ref in self.containers else self.names.get(ref)
            if container_id is None or container_id not in self.containers:
                detail = self.remove_result.stderr or f"Error: No such object: {ref}"
                return subprocess.CompletedProcess(
                    args=["docker", *args],
                    returncode=1,
                    stdout="",
                    stderr=detail,
                )
            record = self.containers[container_id]
            payload = [
                {
                    "Id": record["id"],
                    "Name": f"/{record['name']}",
                    "Config": {"Labels": {OWNER_LABEL: record["token"]}},
                }
            ]
            return _ok(args, stdout=json.dumps(payload))
        if args[:1] == ["port"]:
            if self.port_error is not None:
                raise self.port_error
            port = self.next_port
            self.next_port += 1
            return _ok(args, stdout=f"127.0.0.1:{port}\n")
        if args[:1] == ["logs"]:
            ref = args[1]
            if ref not in self.containers and ref not in self.names:
                raise AssertionError(f"logs requested for unknown container {ref}")
            return subprocess.CompletedProcess(
                args=["docker", *args],
                returncode=0,
                stdout=self.logs,
                stderr="",
            )
        if args[:1] == ["rm"]:
            if self.remove_error is not None:
                raise self.remove_error
            target = args[3]
            if self.replace_on_remove is not None:
                replacement = self.replace_on_remove
                self.containers.pop(target, None)
                self.containers[replacement["id"]] = replacement
                self.names[replacement["name"]] = replacement["id"]
                self.replace_on_remove = None
                return _ok(args, stdout=target)
            record = self.containers.pop(target, None)
            if record is not None:
                self.names.pop(record["name"], None)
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
    cause = exc.__cause__
    if cause is None and not exc.__suppress_context__:
        cause = exc.__context__
    if cause is not None and cause is not exc:
        parts.append(_error_text(cause, seen))
    return "\n".join(parts)


class ReadyConn:
    def __init__(self) -> None:
        self.closed = False

    def cursor(self) -> Any:
        return self

    def __enter__(self) -> Any:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, _sql: str, _params: object = None) -> None:
        return None

    def fetchone(self) -> tuple[object, ...]:
        return ("16.0.1000.6",)

    def close(self) -> None:
        self.closed = True


class TrackingConn(ReadyConn):
    def __init__(self, label: str) -> None:
        super().__init__()
        self.label = label
        self.last_sql = ""

    def execute(self, sql: str, _params: object = None) -> None:
        self.last_sql = sql

    def fetchone(self) -> tuple[object, ...]:
        if "SERVERPROPERTY('ProductVersion')" in self.last_sql:
            return ("16.0.1000.6",)
        if "collation_name" in self.last_sql:
            return ("Latin1_General_100_CI_AS_SC", 160)
        return (1,)


class FakePymssql:
    class Error(Exception):
        pass


def _install(
    monkeypatch: pytest.MonkeyPatch,
    fake: FakeDocker,
    *,
    connect: Callable[..., Any] | None = None,
    provision: bool = False,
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
            lambda *_args, **_kwargs: conn,
        )
    else:
        monkeypatch.setattr(mssql_fixture, "_connect", connect)
    if not provision:
        monkeypatch.setattr(
            mssql_fixture,
            "_provision",
            lambda master, *_args, **_kwargs: (conn, conn, conn, "16.0.1000.6"),
        )
    return conn


def _rm_targets(fake: FakeDocker) -> list[str]:
    targets: list[str] = []
    for args in fake.calls:
        if args[:3] == ["rm", "-f", "-v"] and len(args) == 4:
            targets.append(args[3])
    return targets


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
    assert _rm_targets(fake) == []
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
    assert _rm_targets(fake) == [CONTAINER_ID]
    assert ["rm", "-f", "-v", CONTAINER_ID] in fake.calls
    assert all(
        args[:1] != ["rm"] or args == ["rm", "-f", "-v", CONTAINER_ID]
        for args in fake.calls
    )


def test_start_failure_omits_sentinel_from_exception_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.run_error = subprocess.CalledProcessError(
        1,
        ["docker", "run"],
        output=f"failed password={PASSWORD}",
        stderr=f"MSSQL_SA_PASSWORD={PASSWORD}",
    )
    _install(monkeypatch, fake)

    with (
        pytest.raises(MssqlFixtureError, match="Failed to start") as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert PASSWORD not in text
    assert "Failed to start SQL Server container" in text
    assert _rm_targets(fake) == [CONTAINER_ID]


def test_inspect_failure_omits_sentinel_from_exception_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.inspect_error = subprocess.CalledProcessError(
        1,
        ["docker", "inspect"],
        output="",
        stderr=f"inspect failed password={PASSWORD}",
    )
    _install(monkeypatch, fake)

    with (
        pytest.raises((MssqlFixtureError, BaseExceptionGroup)) as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert PASSWORD not in text
    assert _rm_targets(fake) == []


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
    assert _rm_targets(fake) == [CONTAINER_ID]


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
    assert _rm_targets(fake) == [CONTAINER_ID]


def test_cleanup_failure_preserves_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    fake.run_error = subprocess.CalledProcessError(
        1,
        ["docker", "run"],
        output=f"start failed password={PASSWORD}",
        stderr=f"port is already allocated MSSQL_SA_PASSWORD={PASSWORD}",
    )
    fake.remove_result = subprocess.CompletedProcess(
        args=["docker", "rm"],
        returncode=1,
        stdout="",
        stderr=f"device or resource busy password={PASSWORD}",
    )
    _install(monkeypatch, fake)

    with pytest.raises(BaseExceptionGroup) as caught, mssql_container():
        raise AssertionError("fixture should not start")

    text = _error_text(caught.value)
    assert "Failed to start SQL Server container" in text
    assert "Failed to remove SQL Server container" in text
    assert PASSWORD not in text
    assert _rm_targets(fake) == [CONTAINER_ID]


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

    assert _rm_targets(fake) == []


def test_successful_lifecycle_uses_unique_owned_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    conn = _install(monkeypatch, fake)

    with mssql_container() as handle:
        assert handle.name == CONTAINER_NAME
        assert handle.container_id == CONTAINER_ID
        assert handle.port == 41001
        assert handle.admin is conn
        assert PASSWORD not in repr(handle)

    assert conn.closed is True
    assert _rm_targets(fake) == [CONTAINER_ID]
    assert all(call[0] != "system" for call in fake.calls)
    assert all("prune" not in part for call in fake.calls for part in call)


def test_remove_by_id_leaves_same_name_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    replacement_id = "cid-replacement0001"
    fake.replace_on_remove = {
        "id": replacement_id,
        "name": CONTAINER_NAME,
        "token": "other-owner",
    }
    _install(monkeypatch, fake)

    with mssql_container() as handle:
        assert handle.container_id == CONTAINER_ID

    assert replacement_id in fake.containers
    assert fake.names[CONTAINER_NAME] == replacement_id
    assert CONTAINER_ID not in fake.containers
    assert _rm_targets(fake) == [CONTAINER_ID]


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


def _provision_connect_factory(
    fail_on: str | None = None,
) -> tuple[Callable[..., Any], list[TrackingConn]]:
    opened: list[TrackingConn] = []

    def _connect(port: int, user: str, password: str, database: str) -> TrackingConn:
        del port, database
        if fail_on is not None and user == fail_on:
            raise MssqlFixtureError(
                f"SQL Server login failed for {user}: password=***"
            )
        conn = TrackingConn(user)
        opened.append(conn)
        if password != PASSWORD:
            raise AssertionError("unexpected password in provision connect")
        return conn

    return _connect, opened


def test_partial_provision_closes_connections_opened_before_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    master = TrackingConn("master")
    monkeypatch.setenv(ACCEPT_EULA_ENV, ACCEPT_EULA_VALUE)
    monkeypatch.setattr(mssql_fixture, "_require_supported_host", lambda: None)
    monkeypatch.setattr(mssql_fixture, "_docker", fake)
    monkeypatch.setattr(mssql_fixture, "generate_password", lambda: PASSWORD)
    monkeypatch.setattr(
        mssql_fixture.uuid,
        "uuid4",
        lambda: type("U", (), {"hex": "fixedname0001"})(),
    )
    monkeypatch.setattr(
        mssql_fixture, "_wait_until_ready", lambda *_args, **_kwargs: master
    )

    stages = (
        ("admin_connect", "sa", 1),
        ("create_user", None, 2),
        ("mutation_connect", "tollipon_mutator", 2),
        ("replication_connect", "tollipon_reader", 3),
    )
    for stage, fail_user, expected_closed in stages:
        fake.containers.clear()
        fake.names.clear()
        fake.calls.clear()
        master.closed = False
        connect, opened = _provision_connect_factory(fail_user)
        monkeypatch.setattr(mssql_fixture, "_connect", connect)
        monkeypatch.setenv(mssql_fixture.FAIL_STAGE_ENV, stage)

        with (
            pytest.raises(MssqlFixtureError) as caught,
            mssql_container(),
        ):
            raise AssertionError("fixture should not finish provisioning")

        text = _error_text(caught.value)
        assert PASSWORD not in text
        assert master.closed is True
        assert all(conn.closed for conn in opened)
        assert len(opened) + 1 == expected_closed
        assert _rm_targets(fake) == [CONTAINER_ID]
        monkeypatch.delenv(mssql_fixture.FAIL_STAGE_ENV, raising=False)


def test_create_login_failure_omits_sentinel_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    master = TrackingConn("master")

    def _execute_login(sql: str, _params: object = None) -> None:
        master.last_sql = sql
        if "CREATE LOGIN" in sql:
            raise FakePymssql.Error(
                f"driver rejected CREATE LOGIN PASSWORD={PASSWORD} sql={sql}"
            )

    master.execute = _execute_login  # type: ignore[method-assign]
    connect, opened = _provision_connect_factory()
    monkeypatch.setenv(ACCEPT_EULA_ENV, ACCEPT_EULA_VALUE)
    monkeypatch.setattr(mssql_fixture, "_require_supported_host", lambda: None)
    monkeypatch.setattr(mssql_fixture, "_require_pymssql", lambda: FakePymssql)
    monkeypatch.setattr(mssql_fixture, "_docker", fake)
    monkeypatch.setattr(mssql_fixture, "generate_password", lambda: PASSWORD)
    monkeypatch.setattr(mssql_fixture, "_connect", connect)
    monkeypatch.setattr(
        mssql_fixture.uuid,
        "uuid4",
        lambda: type("U", (), {"hex": "fixedname0001"})(),
    )
    monkeypatch.setattr(
        mssql_fixture, "_wait_until_ready", lambda *_args, **_kwargs: master
    )

    with (
        pytest.raises(MssqlFixtureError) as caught,
        mssql_container(),
    ):
        raise AssertionError("fixture should not finish provisioning")

    text = _error_text(caught.value)
    assert PASSWORD not in text
    assert "credential-bearing" in text
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__ is True
    assert master.closed is True
    assert opened == []
    assert _rm_targets(fake) == [CONTAINER_ID]


def test_readiness_query_failure_closes_handle_then_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeDocker()
    first = TrackingConn("first")
    second = TrackingConn("second")
    attempts = {"count": 0}

    def _failing_then_ready_execute(sql: str, _params: object = None) -> None:
        first.last_sql = sql
        raise FakePymssql.Error(f"SELECT 1 failed password={PASSWORD}")

    first.execute = _failing_then_ready_execute  # type: ignore[method-assign]
    first.fetchone = lambda: (1,)  # type: ignore[method-assign]
    second.fetchone = lambda: (1,)  # type: ignore[method-assign]

    def _connect(port: int, user: str, password: str, database: str) -> TrackingConn:
        del port, user, database
        attempts["count"] += 1
        if password != PASSWORD:
            raise AssertionError("unexpected password during readiness")
        return first if attempts["count"] == 1 else second

    monkeypatch.setenv(ACCEPT_EULA_ENV, ACCEPT_EULA_VALUE)
    monkeypatch.setattr(mssql_fixture, "_require_supported_host", lambda: None)
    monkeypatch.setattr(mssql_fixture, "_require_pymssql", lambda: FakePymssql)
    monkeypatch.setattr(mssql_fixture, "_docker", fake)
    monkeypatch.setattr(mssql_fixture, "generate_password", lambda: PASSWORD)
    monkeypatch.setattr(mssql_fixture, "_connect", _connect)
    monkeypatch.setattr(mssql_fixture, "READY_DEADLINE_SECONDS", 1.0)
    monkeypatch.setattr(mssql_fixture, "POLL_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(
        mssql_fixture.uuid,
        "uuid4",
        lambda: type("U", (), {"hex": "fixedname0001"})(),
    )
    monkeypatch.setattr(
        mssql_fixture,
        "_provision",
        lambda master, *_args, **_kwargs: (master, master, master, "16.0.1000.6"),
    )

    with mssql_container() as handle:
        assert handle.admin is second
        assert first.closed is True
        assert second.closed is False

    assert attempts["count"] == 2
    assert first.closed is True
    assert second.closed is True
    assert _rm_targets(fake) == [CONTAINER_ID]
