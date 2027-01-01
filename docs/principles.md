# Engineering principles

- Read from the authoritative source. Write only to the destination. Preserve extra destination rows.
- Save the source state that was successfully applied. Commit data and progress together.
- Compare fingerprints only within the same job, source format and range definition. Each engine may use its own deterministic encoding.
- Measure source reads, summaries transferred, payload rows transferred and destination writes separately.
- Verify exact typed values in tests. Report an audit result only when an independent comparison ran. Reject unsupported conversions explicitly.
- Keep credentials and host inventories outside Git. Use synthetic data and local-only database endpoints.
- Preserve a plain command-line workflow. A watcher may schedule the same commands a developer runs.
