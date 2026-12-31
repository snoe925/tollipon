# Tollipon

**Tollipon** moves rows between databases, such as PostgreSQL and SQL Server, using algorithms that rely on the structure of the data instead of brute-force copying.

## The name

*Tollipon* is a mashup of two Latin verbs:

- **tollere**: to raise, to lift up
- **ponere**: to place, to put down

It describes what the tool does: lift rows out of one database and set them down in another.

## The idea

Most migration tools copy everything and hope it matches. Tollipon works more like Git: it uses the shape of the data to figure out what actually needs to move.

- **Content hashing**: Each row is reduced to a stable SHA-256 checksum, the way Git identifies a blob by its content. Two rows with the same hash are the same row, no matter which database holds them.
- **Structure-aware diffing**: Primary keys, unique constraints, and ordering let Tollipon compare source and target in chunks, then narrow down to just the rows that differ.
- **Incremental, resumable moves**: Only new or changed rows are moved, and a migration can stop and pick up where it left off.
- **Verification**: After a move, the checksums on both sides can be compared to prove the copy is exact.

## Goals

- Migrate between heterogeneous databases (PostgreSQL, SQL Server, and more)
- Normalize values (types, encodings, timestamps) so the same row hashes the same in every engine
- Keep network and database load low by moving hashes before moving data
- Give clear, auditable reports of what moved and what matched

## Status

Early design. Contributions and ideas are welcome.

## License

MIT

## Development

```bash
uv sync
uv run pytest
uv build
```
