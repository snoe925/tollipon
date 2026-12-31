---
id: T001
depends_on: []
capabilities: [docker, compose]
complexity: low
risk: low
---

# T001 postgres

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Add a PostgreSQL Compose service and a developer quickstart. Pin the image version, use local credentials outside Git and document readiness and teardown. Validate with docker compose config, start a fresh project, run SELECT 1, then remove its volumes. Repeat with a second project while the first is running and verify isolation.
