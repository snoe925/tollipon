---
id: T005
depends_on: [T003]
capabilities: [uv, docker]
complexity: low
risk: low
---

# Drift and no-op writes

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Append step 5 to test_user_sync. Add tests/integration/test_user_writes.py with a spy delegating to the real writer.

## Acceptance

Verify the actual inserted and updated IDs on mutation and zero row writes on replay. Verify destination-only keys remain untouched. Fail if a full rewrite masquerades as zero changes.
