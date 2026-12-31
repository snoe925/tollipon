# Engineering principles

- Prefer small changes with observable results. Count rows read, transferred and written separately.
- Define equality before optimizing comparison. Reject unsupported conversions explicitly.
- Use exact row comparisons as the test oracle even when the implementation uses fingerprints.
- Keep credentials and host inventories outside Git. Use synthetic data and local-only database endpoints.
- Preserve a plain command-line workflow. A watcher may schedule the same commands a developer runs.
