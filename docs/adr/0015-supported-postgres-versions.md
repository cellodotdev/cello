# 0015. Supported Postgres versions

- Status: Accepted
- Date: 2026-12-07

## Context

Every primary key defaults to `uuidv7()`, which Postgres ships only from version 18. The first consumer's staging runs CloudNativePG with Postgres 17.5, and managed offerings lag behind the newest major version, so requiring 18 would block installs that are otherwise ready.

## Decision

Support Postgres 17 and 18; the minimum is 17.

- `orchestrator migrate up` defines a `uuidv7()` fallback when the server has none (`database.EnsureUUIDv7`), in the first schema of the `search_path`, next to the tables. On 18 the built-in `pg_catalog.uuidv7()` resolves and nothing happens.
- The fallback has the built-in's layout (48-bit millisecond timestamp, version 7, a 12-bit sub-millisecond fraction), so ids made in the same millisecond keep their creation order; queries that break ties by id depend on that.
- The function is not a goose migration: one dated before the first migration would be applied out of order on existing databases. It is the one schema object created outside `make migrate-new`.
- CI runs the integration tests on 17.5 and 18.7 and migrates an empty database of each.

## Consequences

- A `pg_upgrade` from 17 to 18 leaves the fallback in place, shadowed by `pg_catalog.uuidv7`; that is harmless.
- The role that runs `migrate up` needs `CREATE` on the schema (it needs it for the migrations anyway).
- Raising the minimum is announced one minor release ahead, per [`docs/compatibility.md`](../compatibility.md).
