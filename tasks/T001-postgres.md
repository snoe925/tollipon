---
id: T001
depends_on: []
capabilities: [uv, docker]
complexity: medium
risk: low
---

# Docker lifecycle

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own pyproject.toml, uv.lock, tests/integration/conftest.py and a smoke test. Add psycopg[binary] and duckdb to default dependencies. Lock for both CI versions. Expose function-scoped pg_source yielding a fresh psycopg connection. Use a unique container per test for isolation.

## Acceptance

Use subprocess argument lists, postgres:17-bookworm, a random transient password passed via environment, loopback ephemeral port (-p 127.0.0.1::5432), and docker port. Register cleanup by unique name before launch. Bound startup including pull, then poll SELECT 1 with a 60 second deadline. Report sanitized logs on failure. Close the connection and remove only this container and its volumes in finally. Verify SELECT 1 and cleanup on normal exit.
