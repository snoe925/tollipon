---
id: T008
depends_on: [T001]
capabilities: [uv, docker]
complexity: medium
risk: low
---

# Docker failure paths

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own lifecycle tests and any fixture corrections. Simulate unavailable daemon and readiness timeout in focused unit tests. Run two real smoke tests in concurrent processes on one host.

## Acceptance

Prove unique names and ports, no leftover test containers after failure and no cross-run cleanup. Ensure errors omit credentials. Do not prune shared Docker resources.
