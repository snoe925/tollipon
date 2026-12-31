---
id: T007
depends_on: [T003]
capabilities: [uv, docker]
complexity: low
risk: low
---

# Rollback and retry

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own tests/integration/test_user_retry.py. Wrap the real writer with pytest monkeypatch, perform a real write then raise before commit. Avoid production fault flags.

## Acceptance

Assert the exception reaches the caller, the file still holds the prior committed snapshot, and a clean retry applies exactly one insert and one update. Repeat once for zero writes.
