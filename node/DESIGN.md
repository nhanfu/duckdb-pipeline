# Read node: design

Status: draft. Nothing in this directory is implemented yet.

## Goal

One node serves reads of a replicated DuckDB file over the network. Writes stay in one
process per node, and reads run in separate threads of that process. Each node is built
and deployed on its own; it does not change the PostgreSQL extension in `ext/` or the
replicator in `src/`.

## Why a separate program

The current replica is a PostgreSQL background worker (`ext/duck.c`, `duck_worker_main`).
It runs inside the standby's postmaster, so its lifetime, its listener and its binary are
tied to Postgres. A network endpoint with TLS and tokens needs its own process, config,
and release cycle, so it becomes `node/` with its own build.

## Components

- **Receiver (one thread):** pulls the primary's log with `duck.log_read(from, max,
  wait_ms, flushed, applied, epoch, name)` and `duck.snapshot_read(id, file, offset,
  length)` over libpq. It replays commits into the node's DuckDB file, using the same
  record format and the same divergence checks as `src/common/replica.zig`.
- **Writer:** the only connection that writes the DuckDB file. It is the process that
  holds the file lock.
- **Readers (N threads):** each has its own DuckDB connection to the writer's instance
  (`duckdb_connect` on the same database handle). No second handle is opened on the file.
  Opening the file again from another process fails while the writer holds the lock
  (verified with the installed libduckdb).
- **Listener:** TCP with TLS, plus an optional Unix socket on the same machine. Accepts
  connections only after the TLS handshake and the token/certificate check.

## Read consistency

Each read reports the log position it saw. A client can pass a `min_position` and the
reader waits until the writer has applied that position (or fails after a timeout).
With `min_position` unset, a read sees whatever has been applied.

## Security

- TLS on every TCP listener. Plain TCP only on 127.0.0.1.
- Client authentication: mTLS (one certificate per client) is preferred. A token is the
  fallback; the server stores only a hash and compares in constant time.
- Token and key files must be owned by the node user with mode 0600, or the node refuses
  to start.
- Connection to the primary uses `sslmode=verify-full`; the password comes from a
  `PGPASSFILE`, never from the config.
- The encryption key of the DuckDB file is read from the primary's `duck.encryption_key`
  as today. Anyone who can read the node's data directory can read the key.

## Build and deploy

- `node/` has its own `build.zig` (to be added). It builds one binary, `duck-node`.
- It is built and released separately from `libduck.so`. The version of `duck-node` and
  the version of the primary's `duck` extension must agree on the log record format; the
  node refuses a primary whose format version it does not know.
- Shared code (record format, replay, DuckDB helpers) is the open decision below.

## Open decisions

1. **Shared code.** Options: (a) `node/` imports `src/common/*.zig` by path; (b) move the
   shared part into `common/` with its own build; (c) copy it. (a) is the least work and
   keeps one replay implementation, but couples the two builds.
2. **Format version.** Where the version is stored and how a mismatch is reported.
3. **Snapshot on start.** Whether a new node always copies a snapshot, or resumes from its
   own file when the position is still on the primary.
4. **Client protocol.** Reuse the SQL endpoint's frames (`src/common/sqlendpoint.zig`) over
   TLS, or a new protocol.

## Not in scope

- Writes from clients to a node. Writes go only through the primary.
- Replaying the log in parallel. One apply thread, as today.
