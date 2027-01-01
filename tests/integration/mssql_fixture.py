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
DOCKER_TIMEOUT_SECONDS = 30.0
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
# Test-only injected failure stage for credential-omission probes.
FAIL_STAGE_ENV = "TOLLIPON_MSSQL_FAIL_STAGE"
OWNER_LABEL = "tollipon.mssql-owner"
_PASSWORD_SYMBOLS = "!@#$%^*-_"


class MssqlFixtureError(RuntimeError):
    """Raised when the disposable SQL Server container cannot be used."""


@dataclass(frozen=True)
class ContainerIdentity:
    """Immutable Docker identity plus the fixture ownership label."""

    container_id: str
    name: str
    token: str


@dataclass(frozen=True)
class MssqlHandle:
    """Identity of the disposable SQL Server container owned by this fixture."""

    name: str
    container_id: str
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
        timeout=DOCKER_TIMEOUT_SECONDS if timeout is None else timeout,
        env=env,
    )


def _combined_output(result: subprocess.CompletedProcess[str]) -> str:
    return f"{result.stdout or ''}{result.stderr or ''}"


def _missing_container(detail: str) -> bool:
    lowered = detail.lower()
    return "no such container" in lowered or "no such object" in lowered


def _inspect_identity(ref: str, *secrets_to_hide: str) -> ContainerIdentity | None:
    """Return id, name and owner token, or None if the container is absent."""
    try:
        result = _docker(["inspect", ref], check=False, timeout=15)
    except FileNotFoundError:
        raise MssqlFixtureError(
            f"Docker is required to inspect SQL Server container {ref}."
        ) from None
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(
            f"Timed out inspecting SQL Server container {ref}."
        ) from None
    except Exception as exc:  # noqa: BLE001
        raise MssqlFixtureError(
            f"Failed to inspect SQL Server container {ref}: "
            f"{_sanitize(str(exc), *secrets_to_hide)}"
        ) from None
    if result.returncode == 0:
        try:
            payload = json.loads(result.stdout)
            record = payload[0]
            container_id = record.get("Id")
            name = str(record.get("Name") or ref).lstrip("/")
            labels = record.get("Config", {}).get("Labels") or {}
        except (json.JSONDecodeError, IndexError, AttributeError, TypeError):
            raise MssqlFixtureError(
                f"Failed to read ownership metadata for SQL Server container {ref}."
            ) from None
        if not isinstance(container_id, str) or not container_id:
            raise MssqlFixtureError(
                f"Failed to read immutable id for SQL Server container {ref}."
            )
        token = labels.get(OWNER_LABEL)
        return ContainerIdentity(
            container_id=container_id,
            name=name,
            token=token if isinstance(token, str) else "",
        )
    detail = _sanitize(_combined_output(result), *secrets_to_hide)
    if _missing_container(detail):
        return None
    raise MssqlFixtureError(
        f"Failed to inspect SQL Server container {ref}: {detail}".rstrip()
    )


def _owned_identity(
    ref: str, owner_token: str, *secrets_to_hide: str
) -> ContainerIdentity | None:
    identity = _inspect_identity(ref, *secrets_to_hide)
    if identity is None:
        return None
    if not owner_token or identity.token != owner_token:
        return None
    return identity


def _container_logs(
    name: str, owner_token: str, *secrets_to_hide: str
) -> str:
    """Read logs only after verifying this run owns the container."""
    try:
        identity = _owned_identity(name, owner_token, *secrets_to_hide)
    except MssqlFixtureError:
        return ""
    if identity is None:
        return ""
    try:
        result = _docker(["logs", identity.container_id], check=False, timeout=10)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return ""
    return _sanitize(_combined_output(result), *secrets_to_hide).strip()


def _remove_container(
    name: str, owner_token: str = "", *secrets_to_hide: str
) -> None:
    """Remove this container by immutable id after verifying the owner label."""
    identity = _owned_identity(name, owner_token, *secrets_to_hide)
    if identity is None:
        return
    _remove_container_id(identity.container_id, owner_token, *secrets_to_hide)


def _remove_container_id(
    container_id: str, owner_token: str, *secrets_to_hide: str
) -> None:
    identity = _owned_identity(container_id, owner_token, *secrets_to_hide)
    if identity is None:
        return
    try:
        result = _docker(
            ["rm", "-f", "-v", identity.container_id], check=False, timeout=30
        )
    except FileNotFoundError:
        raise MssqlFixtureError(
            f"Docker is required to remove SQL Server container {identity.container_id}."
        ) from None
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(
            f"Timed out removing SQL Server container {identity.container_id}."
        ) from None
    if result.returncode == 0:
        return
    detail = _sanitize(_combined_output(result), *secrets_to_hide)
    if _missing_container(detail):
        return
    raise MssqlFixtureError(
        f"Failed to remove SQL Server container {identity.container_id}: {detail}".rstrip()
    )


def _require_docker(deadline: float, *secrets_to_hide: str) -> None:
    try:
        _docker(["version"], timeout=_remaining(deadline))
    except FileNotFoundError:
        raise MssqlFixtureError(
            "Docker is required for SQL Server tests; "
            "install Docker and ensure the docker command is on PATH."
        ) from None
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(
            "Docker did not respond before the SQL Server startup deadline."
        ) from None
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(
            "Docker is installed but the daemon is unavailable. "
            f"Start Docker and retry.\n{detail}"
        ) from None


def _ensure_image(deadline: float, *secrets_to_hide: str) -> None:
    try:
        inspect = _docker(
            ["image", "inspect", IMAGE], check=False, timeout=_remaining(deadline)
        )
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(
            f"Timed out inspecting {IMAGE} before the SQL Server startup deadline."
        ) from None
    if inspect.returncode == 0:
        return
    try:
        _docker(["pull", IMAGE], timeout=_remaining(deadline))
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(
            f"Timed out pulling {IMAGE} before the SQL Server startup deadline."
        ) from None
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(f"Failed to pull {IMAGE}.\n{detail}") from None


def image_digest() -> str:
    try:
        result = _docker(
            ["image", "inspect", IMAGE, "--format", "{{index .RepoDigests 0}}"],
            timeout=15,
        )
    except subprocess.TimeoutExpired:
        raise MssqlFixtureError(f"Timed out inspecting digest for {IMAGE}.") from None
    except subprocess.CalledProcessError as exc:
        detail = _sanitize(_combined_output(exc))
        raise MssqlFixtureError(
            f"Failed to inspect digest for {IMAGE}: {detail}"
        ) from None
    digest = result.stdout.strip()
    if IMAGE_DIGEST not in digest:
        raise MssqlFixtureError(
            f"SQL Server image digest mismatch: expected {IMAGE_DIGEST}, got {digest!r}."
        )
    return IMAGE_DIGEST


def _published_port(
    name: str, owner_token: str, deadline: float, *secrets_to_hide: str
) -> int:
    identity = _owned_identity(name, owner_token, *secrets_to_hide)
    if identity is None:
        raise MssqlFixtureError(
            f"Owned SQL Server container {name} disappeared before port lookup."
        )
    try:
        result = _docker(
            ["port", identity.container_id, MSSQL_CONTAINER_PORT],
            timeout=_remaining(deadline),
        )
    except subprocess.TimeoutExpired:
        logs = _container_logs(name, owner_token, *secrets_to_hide)
        raise MssqlFixtureError(
            f"Timed out reading the published port for {name}.\nLogs:\n{logs}"
        ) from None
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, owner_token, *secrets_to_hide)
        detail = _sanitize(_combined_output(exc), *secrets_to_hide)
        raise MssqlFixtureError(
            f"Failed to read the published port for {name}: {detail}\nLogs:\n{logs}"
        ) from None

    for line in result.stdout.splitlines():
        mapping = line.strip()
        if mapping.startswith("127.0.0.1:"):
            return int(mapping.rsplit(":", 1)[1])
    logs = _container_logs(name, owner_token, *secrets_to_hide)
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
    try:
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
    except Exception as exc:  # noqa: BLE001
        message = f"SQL Server login failed for {user}: {_sanitize(str(exc), password)}"
        password = ""
        raise MssqlFixtureError(message) from None


def _wait_until_ready(name: str, port: int, password: str, owner_token: str) -> Any:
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
        except (MssqlFixtureError, OSError) as exc:
            last_error = exc
            if conn is not None:
                conn.close()
        time.sleep(POLL_INTERVAL_SECONDS)

    logs = _container_logs(name, owner_token, password)
    detail = _sanitize(str(last_error), password) if last_error else "no response"
    password = ""
    raise MssqlFixtureError(
        f"SQL Server container {name} did not answer SELECT 1 within "
        f"{READY_DEADLINE_SECONDS:.0f}s: {detail}\nLogs:\n{logs}"
    )


def _start_container(
    name: str, password: str, owner_token: str, deadline: float
) -> str:
    run_env = os.environ.copy()
    run_env[ACCEPT_EULA_ENV] = ACCEPT_EULA_VALUE
    run_env["MSSQL_SA_PASSWORD"] = password
    run_env["MSSQL_PID"] = "Developer"
    try:
        _inject_failure("start", password)
        result = _docker(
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
    except subprocess.TimeoutExpired:
        logs = _container_logs(name, owner_token, password)
        password = ""
        raise MssqlFixtureError(
            f"Timed out starting SQL Server container {name}.\nLogs:\n{logs}"
        ) from None
    except subprocess.CalledProcessError as exc:
        logs = _container_logs(name, owner_token, password)
        detail = _sanitize(_combined_output(exc), password)
        password = ""
        run_env["MSSQL_SA_PASSWORD"] = ""
        raise MssqlFixtureError(
            f"Failed to start SQL Server container {name}: {detail}\nLogs:\n{logs}"
        ) from None
    except MssqlFixtureError:
        password = ""
        run_env["MSSQL_SA_PASSWORD"] = ""
        raise
    container_id = (result.stdout or "").strip()
    try:
        _inject_failure("inspect", password)
        identity = _owned_identity(name, owner_token, password)
    except MssqlFixtureError:
        password = ""
        run_env["MSSQL_SA_PASSWORD"] = ""
        raise
    if identity is None:
        password = ""
        run_env["MSSQL_SA_PASSWORD"] = ""
        raise MssqlFixtureError(
            f"Started SQL Server container {name} is missing the ownership label."
        )
    password = ""
    run_env["MSSQL_SA_PASSWORD"] = ""
    return identity.container_id or container_id


def _publish_ownership_record(
    name: str, owner_token: str, container_id: str = ""
) -> None:
    record_path = os.environ.get(OWNERSHIP_RECORD_ENV)
    if not record_path:
        return
    target = Path(record_path)
    temporary = target.with_name(target.name + ".tmp")
    payload = {"name": name, "token": owner_token}
    if container_id:
        payload["id"] = container_id
    temporary.write_text(json.dumps(payload), encoding="utf-8")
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
    return (
        "sa" not in lowered
        and MUTATION_USER not in lowered
        and REPLICATION_USER not in lowered
    )


def generate_password() -> str:
    alphabet = string.ascii_letters + string.digits + _PASSWORD_SYMBOLS
    while True:
        body = "".join(secrets.choice(alphabet) for _ in range(24))
        candidate = f"Aa1!{body}"
        if _password_meets_policy(candidate):
            return candidate


def _sql_nvarchar(value: str) -> str:
    return "N'" + value.replace("'", "''") + "'"


def _inject_failure(stage: str, password: str) -> None:
    if os.environ.get(FAIL_STAGE_ENV) != stage:
        return
    message = _sanitize(
        f"injected {stage} failure password={password} "
        f"MSSQL_SA_PASSWORD={password}",
        password,
    )
    password = ""
    raise MssqlFixtureError(message)


def _execute(
    conn: Any,
    sql: str,
    params: tuple[object, ...] | None = None,
    *,
    secrets_to_hide: tuple[str, ...] = (),
    stage: str = "",
) -> None:
    try:
        if stage:
            _inject_failure(stage, secrets_to_hide[0] if secrets_to_hide else "")
        with conn.cursor() as cur:
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(sql, params)
    except Exception as exc:  # noqa: BLE001
        detail = _sanitize(str(exc), *secrets_to_hide)
        if "PASSWORD" in sql.upper():
            detail = "credential-bearing SQL Server statement failed"
            if secrets_to_hide:
                detail = _sanitize(
                    f"{detail}: {_sanitize(str(exc), *secrets_to_hide)}",
                    *secrets_to_hide,
                )
        secrets_to_hide = ()
        sql = ""
        raise MssqlFixtureError(
            f"SQL Server fixture statement failed: {detail}"
        ) from None


def _fetchone(
    conn: Any,
    sql: str,
    params: tuple[object, ...] | None = None,
    *,
    secrets_to_hide: tuple[str, ...] = (),
) -> Any:
    try:
        with conn.cursor() as cur:
            if params is None:
                cur.execute(sql)
            else:
                cur.execute(sql, params)
            return cur.fetchone()
    except Exception as exc:  # noqa: BLE001
        raise MssqlFixtureError(
            "SQL Server fixture query failed: "
            f"{_sanitize(str(exc), *secrets_to_hide)}"
        ) from None


def _product_version(conn: Any, *secrets_to_hide: str) -> str:
    row = _fetchone(
        conn,
        "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128))",
        secrets_to_hide=secrets_to_hide,
    )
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
    opened: list[tuple[Any, str, str]],
) -> tuple[Any, Any, Any, str]:
    secrets_to_hide = (admin_password, mutation_password, replication_password)
    try:
        return _provision_inner(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
            opened,
            secrets_to_hide,
        )
    except Exception as exc:  # noqa: BLE001
        sanitized = _sanitize_exception(
            exc, admin_password, mutation_password, replication_password
        )
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        secrets_to_hide = ("", "", "")
        raise sanitized from None


def _provision_inner(
    master: Any,
    port: int,
    admin_password: str,
    mutation_password: str,
    replication_password: str,
    opened: list[tuple[Any, str, str]],
    secrets_to_hide: tuple[str, ...],
) -> tuple[Any, Any, Any, str]:
    try:
        return _provision_steps(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
            opened,
            secrets_to_hide,
        )
    except Exception as exc:  # noqa: BLE001
        sanitized = _sanitize_exception(exc, *secrets_to_hide)
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        secrets_to_hide = ("", "", "")
        raise sanitized from None


def _provision_steps(
    master: Any,
    port: int,
    admin_password: str,
    mutation_password: str,
    replication_password: str,
    opened: list[tuple[Any, str, str]],
    secrets_to_hide: tuple[str, ...],
) -> tuple[Any, Any, Any, str]:
    try:
        return _provision_steps_inner(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
            opened,
            secrets_to_hide,
        )
    except Exception as exc:  # noqa: BLE001
        sanitized = _sanitize_exception(exc, *secrets_to_hide)
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        secrets_to_hide = ("", "", "")
        raise sanitized from None


def _provision_steps_inner(
    master: Any,
    port: int,
    admin_password: str,
    mutation_password: str,
    replication_password: str,
    opened: list[tuple[Any, str, str]],
    secrets_to_hide: tuple[str, ...],
) -> tuple[Any, Any, Any, str]:
    try:
        return _provision_steps_body(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
            opened,
            secrets_to_hide,
        )
    except Exception as exc:  # noqa: BLE001
        sanitized = _sanitize_exception(exc, *secrets_to_hide)
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        secrets_to_hide = ("", "", "")
        raise sanitized from None


def _provision_steps_body(
    master: Any,
    port: int,
    admin_password: str,
    mutation_password: str,
    replication_password: str,
    opened: list[tuple[Any, str, str]],
    secrets_to_hide: tuple[str, ...],
) -> tuple[Any, Any, Any, str]:
    product_version = _product_version(master, *secrets_to_hide)
    _execute(
        master,
        f"CREATE DATABASE [{DATABASE_NAME}] COLLATE {DATABASE_COLLATION}",
        secrets_to_hide=secrets_to_hide,
        stage="create_database",
    )
    collation_row = _fetchone(
        master,
        "SELECT collation_name, compatibility_level FROM sys.databases WHERE name = %s",
        (DATABASE_NAME,),
        secrets_to_hide=secrets_to_hide,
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
        secrets_to_hide=secrets_to_hide,
        stage="create_login",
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
        secrets_to_hide=secrets_to_hide,
    )

    _inject_failure("admin_connect", admin_password)
    admin = _connect(port, ADMIN_USER, admin_password, DATABASE_NAME)
    opened.append((admin, "admin", admin_password))
    _execute(
        admin,
        f"CREATE USER [{MUTATION_USER}] FOR LOGIN [{MUTATION_USER}]",
        secrets_to_hide=secrets_to_hide,
        stage="create_user",
    )
    _execute(
        admin,
        f"ALTER ROLE db_owner ADD MEMBER [{MUTATION_USER}]",
        secrets_to_hide=secrets_to_hide,
    )
    _execute(
        admin,
        f"CREATE USER [{REPLICATION_USER}] FOR LOGIN [{REPLICATION_USER}]",
        secrets_to_hide=secrets_to_hide,
    )
    _execute(
        admin,
        f"ALTER ROLE db_datareader ADD MEMBER [{REPLICATION_USER}]",
        secrets_to_hide=secrets_to_hide,
    )
    _execute(
        admin,
        f"DENY INSERT, UPDATE, DELETE ON SCHEMA::dbo TO [{REPLICATION_USER}]",
        secrets_to_hide=secrets_to_hide,
    )
    _inject_failure("mutation_connect", mutation_password)
    mutation = _connect(port, MUTATION_USER, mutation_password, DATABASE_NAME)
    opened.append((mutation, "mutation", mutation_password))
    _inject_failure("replication_connect", replication_password)
    replication = _connect(
        port, REPLICATION_USER, replication_password, DATABASE_NAME
    )
    opened.append((replication, "replication", replication_password))
    admin_password = ""
    mutation_password = ""
    replication_password = ""
    return admin, mutation, replication, product_version


def _close_connection(conn: Any, password: str, label: str) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception as exc:  # noqa: BLE001
        raise MssqlFixtureError(
            f"Failed to close the SQL Server {label} connection: "
            f"{_sanitize(str(exc), password)}"
        ) from None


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


def _sanitize_exception(
    exc: BaseException, *secrets_to_hide: str
) -> BaseException:
    if isinstance(exc, MssqlFixtureError):
        message = _sanitize(str(exc), *secrets_to_hide)
        if message == str(exc):
            return exc
        return MssqlFixtureError(message)
    if isinstance(exc, BaseExceptionGroup):
        return BaseExceptionGroup(
            _sanitize(str(exc), *secrets_to_hide),
            [_sanitize_exception(nested, *secrets_to_hide) for nested in exc.exceptions],
        )
    return MssqlFixtureError(_sanitize(str(exc), *secrets_to_hide))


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
    opened: list[tuple[Any, str, str]] = []
    container_id = ""
    _publish_ownership_record(name, owner_token)
    try:
        startup_deadline = time.monotonic() + STARTUP_DEADLINE_SECONDS
        _require_docker(startup_deadline, *secrets_to_hide)
        _ensure_image(startup_deadline, *secrets_to_hide)
        digest = image_digest()
        container_id = _start_container(
            name, admin_password, owner_token, startup_deadline
        )
        _publish_ownership_record(name, owner_token, container_id)
        port = _published_port(
            name, owner_token, startup_deadline, *secrets_to_hide
        )
        master = _wait_until_ready(name, port, admin_password, owner_token)
        opened.append((master, "admin", admin_password))
        admin, mutation, replication, product_version = _provision(
            master,
            port,
            admin_password,
            mutation_password,
            replication_password,
            opened,
        )
        yield MssqlHandle(
            name=name,
            container_id=container_id,
            port=port,
            database=DATABASE_NAME,
            product_version=product_version,
            image_digest=digest,
            admin=admin,
            mutation=mutation,
            replication=replication,
        )
    except Exception as exc:  # noqa: BLE001
        raise _sanitize_exception(exc, *secrets_to_hide) from None
    finally:
        primary = sys.exception()
        cleanup_errors: list[BaseException] = []
        for conn, label, password in reversed(opened):
            try:
                _close_connection(conn, password, label)
            except MssqlFixtureError as close_exc:
                cleanup_errors.append(close_exc)
        try:
            if container_id:
                _remove_container_id(container_id, owner_token, *secrets_to_hide)
            else:
                _remove_container(name, owner_token, *secrets_to_hide)
        except MssqlFixtureError as remove_exc:
            cleanup_errors.append(remove_exc)
        conn = None
        label = ""
        password = ""
        admin_password = ""
        mutation_password = ""
        replication_password = ""
        secrets_to_hide = ("", "", "")
        opened.clear()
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
