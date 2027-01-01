"""Optional Docker SQL Server 2022 lifecycle for opt-in pymssql tests.

The default suite never imports pymssql and never starts SQL Server.
Callers must pass ``--run-mssql`` and set ``ACCEPT_EULA=Y``.
"""

from __future__ import annotations

import json
import os
import platform
import secrets
import string
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

IMAGE_DIGEST = "sha256:aa8b3d8c1fcfbc2613c30c9f47df4cdb83cca7d1af3793809be23d9268dc8aff"
IMAGE = f"mcr.microsoft.com/mssql/server@{IMAGE_DIGEST}"
IMAGE_DISCOVERY_TAG = "mcr.microsoft.com/mssql/server:2022-latest"
CONTAINER_PREFIX = "tollipon-mssql-"
STARTUP_DEADLINE_SECONDS = 180.0
READY_DEADLINE_SECONDS = 90.0
POLL_INTERVAL_SECONDS = 0.5
LOGIN_TIMEOUT_SECONDS = 5
QUERY_TIMEOUT_SECONDS = 15
MSSQL_CONTAINER_PORT = "1433"
ADMIN_USER = "sa"
MUTATION_USER = "tollipon_mutator"
REPLICATION_USER = "tollipon_reader"
DATABASE_NAME = "tollipon"
DATABASE_COLLATION = "Latin1_General_100_CI_AS_SC"
DEFAULT_COMPATIBILITY_LEVEL = 160
ACCEPT_EULA_ENV = "ACCEPT_EULA"
ACCEPT_EULA_VALUE = "Y"
# Test-only override so isolation probes can use a known sentinel without
# persisting the random fixture password. Unset in normal runs.
TEST_PASSWORD_ENV = "TOLLIPON_MSSQL_TEST_PASSWORD"
# Parent-private path. The fixture publishes its generated name here before
# Docker run so a parent can clean up after a pre-ready timeout.
OWNERSHIP_RECORD_ENV = "TOLLIPON_MSSQL_OWNERSHIP_RECORD"
OWNER_LABEL = "tollipon.mssql-owner"
_PASSWORD_SYMBOLS = "!@#$%^*-_"


class MssqlFixtureError(RuntimeError):
    """Raised when the disposable SQL Server container cannot be used."""


@dataclass(frozen=True)
class MssqlHandle:
    """Identity of the disposable SQL Server container owned by this fixture."""

    name: str
    port: int
    database: str
    product_version: str
    image_digest: str
    admin: Any
    mutation: Any
    replication: Any

    def __repr__(self) -> str:
        return (
            "MssqlHandle("
            f"name={self.name!r}, port={self.port!r}, "
            f"database={self.database!r}, "
            f"product_version={self.product_version!r})"
        )


def supported_mssql_host() -> bool:
    machine = platform.machine().lower()
    return sys.platform == "linux" and machine in {"x86_64", "amd64"}


def _require_supported_host() -> None:
    if not supported_mssql_host():
        raise MssqlFixtureError(
            "SQL Server 2022 tests require native Linux x86-64; "
            f"this host is {sys.platform} {platform.machine()}."
        )


def _require_eula() -> None:
    if os.environ.get(ACCEPT_EULA_ENV) != ACCEPT_EULA_VALUE:
        raise MssqlFixtureError(
            "SQL Server tests require explicit EULA acceptance; "
            "set ACCEPT_EULA=Y. The default suite never accepts the license."
        )


def require_mssql_opt_in() -> None:
    """Fail clearly when SQL Server tests were requested but cannot run."""
    _require_supported_host()
    _require_eula()
    _require_pymssql()


def _require_pymssql() -> Any:
    try:
        import pymssql
    except ImportError as exc:
        raise MssqlFixtureError(
            "pymssql is required for SQL Server tests; "
            "install the optional extra with uv run --extra mssql."
        ) from exc
    return pymssql


def driver_versions() -> tuple[str, str]:
    pymssql = _require_pymssql()
    from pymssql import _mssql

    return pymssql.__version__, _mssql.get_dbversion()


def _remaining(deadline: float) -> float:
    return max(0.1, deadline - time.monotonic())


def _sanitize(text: str, *secrets_to_hide: str) -> str:
    if not text:
        return ""
    redacted = text
    for secret in secrets_to_hide:
        if secret:
            redacted = redacted.replace(secret, "***")
    redacted = redacted.replace("MSSQL_SA_PASSWORD=", "MSSQL_SA_PASSWORD=***")
    redacted = redacted.replace("ACCEPT_EULA=", "ACCEPT_EULA=***")
    return redacted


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


def _container_logs(name: str, *secrets_to_hide: str) -> str:
    try:
        result = _docker(["logs", name], check=False, timeout=10)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return ""
    return _sanitize(_combined_output(result), *secrets_to_hide).strip()


def _missing_container(detail: str) -> bool:
    lowered = detail.lower()
    return "no such container" in lowered or "no such object" in lowered


def _inspect_owner_token(name: str, *secrets_to_hide: str) -> str | None:
    """Return this container's owner token, or None if the container is absent."""
    try:
        result = _docker(["inspect", name], check=False, timeout=15)
    except FileNotFoundError as exc:
        raise MssqlFixtureError(
            f"Docker is required to inspect SQL Server container {name}."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise MssqlFixtureError(
            f"Timed out inspecting SQL Server container {name}."
        ) from exc
    if result.returncode == 0:
        try:
            payload = json.loads(result.stdout)
            labels = payload[0].get("Config", {}).get("Labels") or {}
        except (json.JSONDecodeError, IndexError, AttributeError, TypeError) as exc:
            raise MssqlFixtureError(
                f"Failed to read ownership label for SQL Server container {name}."
            ) from exc
        token = labels.get(OWNER_LABEL)
        return token if isinstance(token, str) else ""
    detail = _sanitize(_combined_output(result), *secrets_to_hide)
    if _missing_container(detail):
        return None
    raise MssqlFixtureError(
        f"Failed to inspect SQL Server container {name}: {detail}".rstrip()
    )


def _remove_container(
    name: str, owner_token: str = "", *secrets_to_hide: str
) -> None:
    """Remove this container only when its ownership label matches this run."""
    current = _inspect_owner_token(name, *secrets_to_hide)
    if current is None:
        return
    if not owner_token or current != owner_token:
        return
    try:
        result = _docker(["rm", "-f", "-v", name], check=False, timeout=30)
    except FileNotFoundError as exc:
        raise MssqlFixtureError(
            f"Docker is required to remove SQL Server container {name}."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise MssqlFixtureError(
            f"Timed out removing SQL Server container {name}."
        ) from exc
    if result.returncode == 0:
        return
    detail = _sanitize(_combined_output(result), *secrets_to_hide)
    if _missing_container(detail):
        return
    raise MssqlFixtureError(
        f"Failed to remove SQL Server container {name}: {detail}".rstrip()
    )


def _require_docker(deadline: float, *secrets_to_hide: str) -> None:
    try:
        _docker(["version"], timeout=_remaining(deadline))
    except FileNotFoundError as exc:
        raise MssqlFixtureError(
            "Docker is required for SQL Server tests; "
            "install Docker and ensure the docker command is on PATH."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise MssqlFixtureError(
            "Docker did not respond before the SQL Server startup deadline."
        ) from exc
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(
            "Docker is installed but the daemon is unavailable. "
            f"Start Docker and retry.\n{detail}"
        ) from exc


def _ensure_image(deadline: float, *secrets_to_hide: str) -> None:
    inspect = _docker(
        ["image", "inspect", IMAGE], check=False, timeout=_remaining(deadline)
    )
    if inspect.returncode == 0:
        return
    try:
        _docker(["pull", IMAGE], timeout=_remaining(deadline))
    except subprocess.TimeoutExpired as exc:
        raise MssqlFixtureError(
            f"Timed out pulling {IMAGE} before the SQL Server startup deadline."
        ) from exc
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(f"Failed to pull {IMAGE}.\n{detail}") from exc


def image_digest() -> str:
    result = _docker(
        ["image", "inspect", IMAGE, "--format", "{{index .RepoDigests 0}}"],
        timeout=15,
    )
    digest = result.stdout.strip()
    if IMAGE_DIGEST not in digest:
        raise MssqlFixtureError(
            f"SQL Server image digest mismatch: expected {IMAGE_DIGEST}, got {digest!r}."
        )
    return IMAGE_DIGEST


def _published_port(name: str, deadline: float, *secrets_to_hide: str) -> int:
    try:
        result = _docker(
            ["port", name, MSSQL_CONTAINER_PORT],
            timeout=_remaining(deadline),
        )
    except subprocess.TimeoutExpired as exc:
        logs = _container_logs(name, *secrets_to_hide)
        raise MssqlFixtureError(
            f"Timed out reading the published port for {name}.\nLogs:\n{logs}"
        ) from exc
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, *secrets_to_hide)
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(
            f"Failed to read the published port for {name}: {detail}\nLogs:\n{logs}"
        ) from exc

    for line in result.stdout.splitlines():
        mapping = line.strip()
        if mapping.startswith("127.0.0.1:"):
            return int(mapping.rsplit(":", 1)[1])
    logs = _container_logs(name, *secrets_to_hide)
    detail = _sanitize(result.stdout, *secrets_to_hide)
    raise MssqlFixtureError(
        f"Container {name} did not publish 127.0.0.1:{MSSQL_CONTAINER_PORT}. "
        f"docker port output: {detail!r}\nLogs:\n{logs}"
    )


def _connect(
    port: int,
    user: str,
    password: str,
    database: str,
) -> Any:
    pymssql = _require_pymssql()
    return pymssql.connect(
        server="127.0.0.1",
        port=str(port),
        user=user,
        password=password,
        database=database,
        login_timeout=LOGIN_TIMEOUT_SECONDS,
        timeout=QUERY_TIMEOUT_SECONDS,
        charset="UTF-8",
        autocommit=True,
    )


def _wait_until_ready(name: str, port: int, password: str) -> Any:
    pymssql = _require_pymssql()
    deadline = time.monotonic() + READY_DEADLINE_SECONDS
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        conn: Any | None = None
        try:
            conn = _connect(port, ADMIN_USER, password, "master")
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                row = cur.fetchone()
            if row is not None and row[0] == 1:
                return conn
            conn.close()
        except (pymssql.Error, OSError) as exc:
            last_error = exc
            if conn is not None:
                conn.close()
        time.sleep(POLL_INTERVAL_SECONDS)

    logs = _container_logs(name, password)
    detail = _sanitize(str(last_error), password) if last_error else "no response"
    raise MssqlFixtureError(
        f"SQL Server container {name} did not answer SELECT 1 within "
        f"{READY_DEADLINE_SECONDS:.0f}s: {detail}\nLogs:\n{logs}"
    )


def _start_container(
    name: str, password: str, owner_token: str, deadline: float
) -> None:
    run_env = os.environ.copy()
    run_env[ACCEPT_EULA_ENV] = ACCEPT_EULA_VALUE
    run_env["MSSQL_SA_PASSWORD"] = password
    run_env["MSSQL_PID"] = "Developer"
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
                ACCEPT_EULA_ENV,
                "--env",
                "MSSQL_SA_PASSWORD",
                "--env",
                "MSSQL_PID",
                "--publish",
                "127.0.0.1::1433",
                IMAGE,
            ],
            timeout=_remaining(deadline),
            env=run_env,
        )
    except subprocess.TimeoutExpired as exc:
        logs = _container_logs(name, password)
        raise MssqlFixtureError(
            f"Timed out starting SQL Server container {name}.\nLogs:\n{logs}"
        ) from exc
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, password)
        detail = _sanitize(_combined_output(exc), password)
        raise MssqlFixtureError(
            f"Failed to start SQL Server container {name}: {detail}\nLogs:\n{logs}"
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


def _password_meets_policy(password: str) -> bool:
    if len(password) < 8:
        return False
    classes = (
        any(char.isupper() for char in password),
        any(char.islower() for char in password),
        any(char.isdigit() for char in password),
        any(char in _PASSWORD_SYMBOLS for char in password),
    )
    if sum(classes) < 3:
        return False
    lowered = password.lower()
    return "sa" not in lowered and MUTATION_USER not in lowered and REPLICATION_USER not in lowered


def generate_password() -> str:
    alphabet = string.ascii_letters + string.digits + _PASSWORD_SYMBOLS
    while True:
        body = "".join(secrets.choice(alphabet) for _ in range(24))
        candidate = f"Aa1!{body}"
        if _password_meets_policy(candidate):
            return candidate


def _sql_nvarchar(value: str) -> str:
    return "N'" + value.replace("'", "''") + "'"


def _execute(conn: Any, sql: str, params: tuple[object, ...] | None = None) -> None:
    with conn.cursor() as cur:
        if params is None:
            cur.execute(sql)
        else:
            cur.execute(sql, params)


def _fetchone(conn: Any, sql: str, params: tuple[object, ...] | None = None) -> Any:
    with conn.cursor() as cur:
        if params is None:
            cur.execute(sql)
        else:
            cur.execute(sql, params)
        return cur.fetchone()


def _product_version(conn: Any) -> str:
    row = _fetchone(conn, "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128))")
    if row is None or not isinstance(row[0], str):
        raise MssqlFixtureError("SQL Server did not report a product version.")
    version = row[0]
    if not version.startswith("16."):
        raise MssqlFixtureError(
            f"Expected SQL Server 2022 16.x product version, got {version!r}."
        )
    return version


def _provision(
    master: Any,
    port: int,
    admin_password: str,
    mutation_password: str,
    replication_password: str,
) -> tuple[Any, Any, Any, str]:
    product_version = _product_version(master)
    _execute(
        master,
        f"CREATE DATABASE [{DATABASE_NAME}] COLLATE {DATABASE_COLLATION}",
    )
    collation_row = _fetchone(
        master,
        "SELECT collation_name, compatibility_level FROM sys.databases WHERE name = %s",
        (DATABASE_NAME,),
    )
    if collation_row is None:
        raise MssqlFixtureError("SQL Server test database was not created.")
    if collation_row[0] != DATABASE_COLLATION:
        raise MssqlFixtureError(
            f"Expected collation {DATABASE_COLLATION}, got {collation_row[0]!r}."
        )
    if int(collation_row[1]) != DEFAULT_COMPATIBILITY_LEVEL:
        raise MssqlFixtureError(
            "Expected SQL Server 2022 compatibility level "
            f"{DEFAULT_COMPATIBILITY_LEVEL}, got {collation_row[1]!r}."
        )

    _execute(
        master,
        "CREATE LOGIN ["
        + MUTATION_USER
        + "] WITH PASSWORD = "
        + _sql_nvarchar(mutation_password)
        + ", CHECK_POLICY = ON, DEFAULT_DATABASE = ["
        + DATABASE_NAME
        + "]",
    )
    _execute(
        master,
        "CREATE LOGIN ["
        + REPLICATION_USER
        + "] WITH PASSWORD = "
        + _sql_nvarchar(replication_password)
        + ", CHECK_POLICY = ON, DEFAULT_DATABASE = ["
        + DATABASE_NAME
        + "]",
    )

    admin = _connect(port, ADMIN_USER, admin_password, DATABASE_NAME)
    _execute(admin, f"CREATE USER [{MUTATION_USER}] FOR LOGIN [{MUTATION_USER}]")
    _execute(admin, f"ALTER ROLE db_owner ADD MEMBER [{MUTATION_USER}]")
    _execute(admin, f"CREATE USER [{REPLICATION_USER}] FOR LOGIN [{REPLICATION_USER}]")
    _execute(admin, f"ALTER ROLE db_datareader ADD MEMBER [{REPLICATION_USER}]")
    _execute(
        admin,
        f"DENY INSERT, UPDATE, DELETE ON SCHEMA::dbo TO [{REPLICATION_USER}]",
    )
    mutation = _connect(port, MUTATION_USER, mutation_password, DATABASE_NAME)
    replication = _connect(
        port, REPLICATION_USER, replication_password, DATABASE_NAME
    )
    return admin, mutation, replication, product_version


def _close_connection(conn: Any, password: str, label: str) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception as exc:
        raise MssqlFixtureError(
            f"Failed to close the SQL Server {label} connection: "
            f"{_sanitize(str(exc), password)}"
        ) from exc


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
        "SQL Server fixture failed and cleanup also failed",
        errors,
    )


@contextmanager
def mssql_container() -> Iterator[MssqlHandle]:
    """Start one uniquely named SQL Server container and always clean it up."""
    _require_supported_host()
    _require_eula()
    name = f"{CONTAINER_PREFIX}{uuid.uuid4().hex}"
    owner_token = uuid.uuid4().hex
    admin_password = os.environ.get(TEST_PASSWORD_ENV) or generate_password()
    mutation_password = generate_password()
    replication_password = generate_password()
    secrets_to_hide = (admin_password, mutation_password, replication_password)
    master: Any | None = None
    admin: Any | None = None
    mutation: Any | None = None
    replication: Any | None = None
    _publish_ownership_record(name, owner_token)
    try:
        startup_deadline = time.monotonic() + STARTUP_DEADLINE_SECONDS
        _require_docker(startup_deadline, *secrets_to_hide)
        _ensure_image(startup_deadline, *secrets_to_hide)
        digest = image_digest()
        _start_container(name, admin_password, owner_token, startup_deadline)
        port = _published_port(name, startup_deadline, *secrets_to_hide)
        master = _wait_until_ready(name, port, admin_password)
        admin, mutation, replication, product_version = _provision(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
        )
        yield MssqlHandle(
            name=name,
            port=port,
            database=DATABASE_NAME,
            product_version=product_version,
            image_digest=digest,
            admin=admin,
            mutation=mutation,
            replication=replication,
        )
    finally:
        primary = sys.exception()
        cleanup_errors: list[BaseException] = []
        for conn, label, password in (
            (replication, "replication", replication_password),
            (mutation, "mutation", mutation_password),
            (admin, "admin", admin_password),
            (master, "admin", admin_password),
        ):
            try:
                _close_connection(conn, password, label)
            except MssqlFixtureError as exc:
                cleanup_errors.append(exc)
        try:
            _remove_container(name, owner_token, *secrets_to_hide)
        except MssqlFixtureError as exc:
            cleanup_errors.append(exc)
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        if cleanup_errors:
            _raise_with_cleanup(primary, cleanup_errors)


@pytest.fixture
def mssql_handle() -> Iterator[MssqlHandle]:
    """Yield the current fixture's SQL Server container, logins and connections."""
    with mssql_container() as handle:
        yield handle


@pytest.fixture
def mssql_admin(mssql_handle: MssqlHandle) -> Iterator[Any]:
    yield mssql_handle.admin


@pytest.fixture
def mssql_mutation(mssql_handle: MssqlHandle) -> Iterator[Any]:
    yield mssql_handle.mutation


@pytest.fixture
def mssql_replication(mssql_handle: MssqlHandle) -> Iterator[Any]:
    yield mssql_handle.replication
