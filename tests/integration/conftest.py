"""Docker PostgreSQL lifecycle for integration tests.

Docker is started only when a test requests ``pg_source``. The fixture yields a
fresh psycopg connection and does not create ``public."user"``; T002's
``seed(conn)`` owns that DDL.
"""

from __future__ import annotations

import os
import secrets
import subprocess
import time
import uuid
from collections.abc import Iterator

import psycopg
import pytest

IMAGE = "postgres:17-bookworm"
CONTAINER_PREFIX = "tollipon-pg-"
STARTUP_DEADLINE_SECONDS = 60.0
READY_DEADLINE_SECONDS = 60.0
POLL_INTERVAL_SECONDS = 0.25
PG_USER = "postgres"
PG_DATABASE = "postgres"
PG_CONTAINER_PORT = "5432"


class PostgresFixtureError(RuntimeError):
    """Raised when the disposable PostgreSQL container cannot be used."""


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


def _remove_container(name: str) -> None:
    """Remove only this named container and the anonymous volumes it owns."""
    try:
        _docker(["rm", "-f", "-v", name], check=False, timeout=30)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return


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


@pytest.fixture
def pg_source() -> Iterator[psycopg.Connection]:
    """Yield a fresh connection to a unique disposable PostgreSQL 17 container."""
    name = f"{CONTAINER_PREFIX}{uuid.uuid4().hex}"
    password = secrets.token_urlsafe(24)
    conn: psycopg.Connection | None = None
    # Register cleanup by unique name before launch so a failed start still
    # removes only this container.
    try:
        startup_deadline = time.monotonic() + STARTUP_DEADLINE_SECONDS
        _require_docker(password, startup_deadline)
        _ensure_image(password, startup_deadline)

        run_env = os.environ.copy()
        run_env["POSTGRES_PASSWORD"] = password
        try:
            _docker(
                [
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
                timeout=_remaining(startup_deadline),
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

        port = _published_port(name, password, startup_deadline)
        conn = _wait_until_ready(name, port, password)
        yield conn
    finally:
        if conn is not None:
            conn.close()
        _remove_container(name)
