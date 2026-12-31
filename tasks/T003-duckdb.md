---
id: T003
depends_on: [T001, T002]
capabilities: [uv, docker]
complexity: medium
risk: low
---

# First working replica

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own src/tollipon/users.py and tests/integration/test_user_sync.py. Implement the architecture contract and steps 1–4 together. Call the real library from pytest using pg_source and tmp_path. Keep a small internal writer function for later instrumentation.

## Acceptance

Run the exact default command twice. Include the four observed results and reopened ordered rows in PR evidence. No mocks in this test. Do not introduce a CLI or generic adapter hierarchy.
