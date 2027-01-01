"""Docker PostgreSQL lifecycle for integration tests.

Docker is started only when a test requests ``pg_source`` or ``pg_handle``.
The connection fixture yields a fresh psycopg connection and does not create
``public."user"``; T002's ``seed(conn)`` owns that DDL.
"""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
import pytest

from tests.integration.mssql_fixture import (
    mssql_admin,
    mssql_handle,
    mssql_mutation,
    mssql_replication,
)

IMAGE = "postgres:17-bookworm"
CONTAINER_PREFIX = "tollipon-pg-"
STARTUP_DEADLINE_SECONDS = 60.0
READY_DEADLINE_SECONDS = 60.0
POLL_INTERVAL_SECONDS = 0.25
PG_USER = "postgres"
PG_DATABASE = "postgres"
PG_CONTAINER_PORT = "5432"
# Test-only override so isolation probes can use a known sentinel without
# persisting the random fixture password. Unset in normal runs.
TEST_PASSWORD_ENV = "TOLLIPON_PG_TEST_PASSWORD"
# Parent-private path. The fixture publishes its generated name here before
# Docker run so a parent can clean up after a pre-ready timeout.
OWNERSHIP_RECORD_ENV = "TOLLIPON_PG_OWNERSHIP_RECORD"
OWNER_LABEL = "tollipon.fixture-owner"


class PostgresFixtureError(RuntimeError):
    """Raised when the disposable PostgreSQL container cannot be used."""


@dataclass(frozen=True)
class PostgresHandle:
    """Identity of the disposable container owned by the current fixture."""

    name: str
    port: int
    connection: psycopg.Connection
    password: str = field(repr=False)

    def __repr__(self) -> str:
        return f"PostgresHandle(name={self.name!r}, port={self.port!r})"

    def connect(self) -> psycopg.Connection:
        """Open a fresh connection owned by the caller."""
        return _connect(self.port, self.password)


def _remaining(deadline: float) -> float:
    return max(0.1, deadline - time.monotonic())


def _sanitize(text: str, password: str) -> str:
    if not text:
        return ""
    redacted = text
    if password:
        redacted = redacted.replace(password, "***")
    return redacted.replace("POSTGRES_PASSWORD=", "POSTGRES_PASSWORD=***")


def _docker(
    args: list[str],
    *,
    timeout: float | None = None,
    env: dict[str, str] | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=check,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


def _combined_output(result: subprocess.CompletedProcess[str]) -> str:
    return f"{result.stdout or ''}{result.stderr or ''}"


def _container_logs(name: str, password: str) -> str:
    try:
        result = _docker(["logs", name], check=False, timeout=10)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return ""
    return _sanitize(_combined_output(result), password).strip()


def _missing_container(detail: str) -> bool:
    lowered = detail.lower()
    return "no such container" in lowered or "no such object" in lowered


def _inspect_owner_token(name: str, password: str) -> str | None:
    """Return this container's owner token, or None if the container is absent."""
    try:
        result = _docker(["inspect", name], check=False, timeout=15)
    except FileNotFoundError as exc:
        raise PostgresFixtureError(
            f"Docker is required to inspect PostgreSQL container {name}."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise PostgresFixtureError(
            f"Timed out inspecting PostgreSQL container {name}."
        ) from exc
    if result.returncode == 0:
        try:
            payload = json.loads(result.stdout)
            labels = payload[0].get("Config", {}).get("Labels") or {}
        except (json.JSONDecodeError, IndexError, AttributeError, TypeError) as exc:
            raise PostgresFixtureError(
                f"Failed to read ownership label for PostgreSQL container {name}."
            ) from exc
        token = labels.get(OWNER_LABEL)
        return token if isinstance(token, str) else ""
    detail = _sanitize(_combined_output(result), password)
    if _missing_container(detail):
        return None
    raise PostgresFixtureError(
        f"Failed to inspect PostgreSQL container {name}: {detail}".rstrip()
    )


def _remove_container(name: str, password: str = "", owner_token: str = "") -> None:
    """Remove this container only when its ownership label matches this run."""
    current = _inspect_owner_token(name, password)
    if current is None:
        return
    if not owner_token or current != owner_token:
        return
    try:
        result = _docker(["rm", "-f", "-v", name], check=False, timeout=30)
    except FileNotFoundError as exc:
        raise PostgresFixtureError(
            f"Docker is required to remove PostgreSQL container {name}."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise PostgresFixtureError(
            f"Timed out removing PostgreSQL container {name}."
        ) from exc
    if result.returncode == 0:
        return
    detail = _sanitize(_combined_output(result), password)
    if _missing_container(detail):
        return
    raise PostgresFixtureError(
        f"Failed to remove PostgreSQL container {name}: {detail}".rstrip()
    )


def _require_docker(password: str, deadline: float) -> None:
    try:
        _docker(["version"], timeout=_remaining(deadline))
    except FileNotFoundError as exc:
        raise PostgresFixtureError(
            "Docker is required for PostgreSQL integration tests; "
            "install Docker and ensure the docker command is on PATH."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise PostgresFixtureError(
            "Docker did not respond before the startup deadline."
        ) from exc
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), password)
        raise PostgresFixtureError(
            "Docker is installed but the daemon is unavailable. "
            f"Start Docker and retry.\n{detail}"
        ) from exc


def _ensure_image(password: str, deadline: float) -> None:
    inspect = _docker(["image", "inspect", IMAGE], check=False, timeout=_remaining(deadline))
    if inspect.returncode == 0:
        return
    try:
        _docker(["pull", IMAGE], timeout=_remaining(deadline))
    except subprocess.TimeoutExpired as exc:
        raise PostgresFixtureError(
            f"Timed out pulling {IMAGE} before the startup deadline."
        ) from exc
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), password)
        raise PostgresFixtureError(
            f"Failed to pull {IMAGE}.\n{detail}"
        ) from exc


def _published_port(name: str, password: str, deadline: float) -> int:
    try:
        result = _docker(
            ["port", name, PG_CONTAINER_PORT],
            timeout=_remaining(deadline),
        )
    except subprocess.TimeoutExpired as exc:
        logs = _container_logs(name, password)
        raise PostgresFixtureError(
            f"Timed out reading the published port for {name}.\nLogs:\n{logs}"
        ) from exc
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, password)
        detail = _sanitize(_combined_output(exc), password)
        raise PostgresFixtureError(
            f"Failed to read the published port for {name}: {detail}\nLogs:\n{logs}"
        ) from exc

    for line in result.stdout.splitlines():
        mapping = line.strip()
        if mapping.startswith("127.0.0.1:"):
            return int(mapping.rsplit(":", 1)[1])
    logs = _container_logs(name, password)
    detail = _sanitize(result.stdout, password)
    raise PostgresFixtureError(
        f"Container {name} did not publish 127.0.0.1:{PG_CONTAINER_PORT}. "
        f"docker port output: {detail!r}\nLogs:\n{logs}"
    )


def _connect(port: int, password: str) -> psycopg.Connection:
    return psycopg.connect(
        host="127.0.0.1",
        port=port,
        user=PG_USER,
        password=password,
        dbname=PG_DATABASE,
        connect_timeout=2,
    )


def _wait_until_ready(
    name: str, port: int, password: str
) -> psycopg.Connection:
    deadline = time.monotonic() + READY_DEADLINE_SECONDS
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        conn: psycopg.Connection | None = None
        try:
            conn = _connect(port, password)
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                row = cur.fetchone()
            if row is not None and row[0] == 1:
                conn.rollback()
                return conn
            conn.close()
        except (psycopg.Error, OSError) as exc:
            last_error = exc
            if conn is not None:
                conn.close()
        time.sleep(POLL_INTERVAL_SECONDS)

    logs = _container_logs(name, password)
    detail = _sanitize(str(last_error), password) if last_error else "no response"
    raise PostgresFixtureError(
        f"PostgreSQL container {name} did not answer SELECT 1 within "
        f"{READY_DEADLINE_SECONDS:.0f}s: {detail}\nLogs:\n{logs}"
    )


def _start_container(
    name: str, password: str, owner_token: str, deadline: float
) -> None:
    run_env = os.environ.copy()
    run_env["POSTGRES_PASSWORD"] = password
    try:
        _docker(
            [
                "run",
                "--detach",
                "--name",
                name,
                "--label",
                f"{OWNER_LABEL}={owner_token}",
                "--env",
                "POSTGRES_PASSWORD",
                "--publish",
                "127.0.0.1::5432",
                IMAGE,
            ],
            timeout=_remaining(deadline),
            env=run_env,
        )
    except subprocess.TimeoutExpired as exc:
        logs = _container_logs(name, password)
        raise PostgresFixtureError(
            f"Timed out starting PostgreSQL container {name}.\nLogs:\n{logs}"
        ) from exc
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, password)
        detail = _sanitize(_combined_output(exc), password)
        raise PostgresFixtureError(
            f"Failed to start PostgreSQL container {name}: {detail}\nLogs:\n{logs}"
        ) from exc


def _publish_ownership_record(name: str, owner_token: str) -> None:
    record_path = os.environ.get(OWNERSHIP_RECORD_ENV)
    if not record_path:
        return
    target = Path(record_path)
    temporary = target.with_name(target.name + ".tmp")
    temporary.write_text(
        json.dumps({"name": name, "token": owner_token}),
        encoding="utf-8",
    )
    temporary.replace(target)


def _raise_with_cleanup(
    primary: BaseException | None,
    cleanup_errors: list[BaseException],
) -> None:
    errors: list[BaseException] = []
    if primary is not None:
        errors.append(primary)
    errors.extend(cleanup_errors)
    if not errors:
        return
    if len(errors) == 1:
        raise errors[0]
    raise BaseExceptionGroup(
        "PostgreSQL fixture failed and cleanup also failed",
        errors,
    )


@contextmanager
def postgres_container() -> Iterator[PostgresHandle]:
    """Start one uniquely named container and always attempt owned cleanup."""
    name = f"{CONTAINER_PREFIX}{uuid.uuid4().hex}"
    owner_token = uuid.uuid4().hex
    password = os.environ.get(TEST_PASSWORD_ENV) or secrets.token_urlsafe(24)
    conn: psycopg.Connection | None = None
    _publish_ownership_record(name, owner_token)
    try:
        startup_deadline = time.monotonic() + STARTUP_DEADLINE_SECONDS
        _require_docker(password, startup_deadline)
        _ensure_image(password, startup_deadline)
        _start_container(name, password, owner_token, startup_deadline)
        port = _published_port(name, password, startup_deadline)
        conn = _wait_until_ready(name, port, password)
        yield PostgresHandle(
            name=name, port=port, connection=conn, password=password
        )
    finally:
        primary = sys.exception()
        cleanup_errors: list[BaseException] = []
        if conn is not None:
            try:
                conn.close()
            except psycopg.Error as exc:
                cleanup_errors.append(
                    PostgresFixtureError(
                        "Failed to close the PostgreSQL fixture connection: "
                        f"{_sanitize(str(exc), password)}"
                    )
                )
        try:
            _remove_container(name, password, owner_token)
        except PostgresFixtureError as exc:
            cleanup_errors.append(exc)
        # Drop the secret before leaving this frame so a later traceback
        # cannot recover it from these locals.
        password = ""
        if cleanup_errors:
            _raise_with_cleanup(primary, cleanup_errors)


@pytest.fixture
def pg_handle() -> Iterator[PostgresHandle]:
    """Yield the current fixture's container name, port and connection."""
    with postgres_container() as handle:
        yield handle


@pytest.fixture
def pg_source(pg_handle: PostgresHandle) -> Iterator[psycopg.Connection]:
    """Yield a fresh connection to a unique disposable PostgreSQL 17 container."""
    yield pg_handle.connection


# Re-export optional SQL Server fixtures for integration tests.
__all__ = [
    "mssql_admin",
    "mssql_handle",
    "mssql_mutation",
    "mssql_replication",
]
