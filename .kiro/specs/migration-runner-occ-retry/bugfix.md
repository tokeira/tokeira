# Bugfix Requirements Document

## Introduction

Tokeira applies its schema migrations through two kinds of path in `crates/tokeira-storage/src/dsql/migration.rs`.

- **Fenced creation** (`MigrationRunner::apply_decision`) runs during engine startup under the schema-migration claim. It validates each `ASYNC` index build before it records the migration and proceeds.
- **The plain runner** uses the pool in `MigrationRunner::apply` or a caller's connection in `MigrationRunner::apply_connection`, which `tkr schema setup` uses (`apps/tkr/src/commands/schema.rs`). It can submit independent statements while indexes build. Both paths retry DSQL conflicts on the same connection.

Aurora DSQL returns SQLSTATE `40001` with code OC001 when a session's cached schema catalog is behind a catalog change another transaction made, and the rebase onto the new catalog fails. Retrying from the same session refreshes the cache, and the retry succeeds unless the catalog has changed again ([Troubleshooting concurrency control responses](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/troubleshooting.html#troubleshooting-occ)). An `ASYNC` index build that is still running is one source of such changes.

For example, an index can finish while a later independent statement is committing. The runner retries that statement in a new transaction if the commit reports OC001.

## Bug Analysis

### Failures to prevent

1.1 WHEN `apply` or `apply_connection` runs a migration whose statement or commit fails with SQLSTATE `40001` (OC000, OC001 or OC002) THEN the run stops with that migration unapplied, though a retry would succeed.

1.2 WHEN `apply` or `apply_connection` applies a migration that starts an `ASYNC` index build THEN recording the migration before the build is valid can expose an incomplete schema to a reader.

### Expected Behavior (Correct)

2.1 WHEN `apply` or `apply_connection` runs a migration whose statement or commit fails with a DSQL conflict THEN the system SHALL retry the migration in a new transaction, up to the guarded path's limit, and SHALL stop with today's error only once the limit is spent. A failure is a DSQL conflict if its SQLSTATE is `40001`, or if it is a database error whose text holds a conflict code of DSQL, `(OC000)` to `(OC999)`. A syntax error (`42601`) and a connection exception (class `08`) are never one, whatever their text says.

A `40001` failure aborts the transaction, so the retry repeats a migration that applied nothing, whether or not the migration is idempotent. A conflict code without `40001` doesn't promise that. The retry is still safe there for the embedded migrations, which can all be repeated. An operator who runs migrations from a directory of their own must see to it that those can be repeated too.

2.2 WHEN `apply` or `apply_connection` applies a migration that starts an `ASYNC` index build THEN the system SHALL wait for the build to finish and validate the index before it records the migration or applies a statement that depends on it. The runner MAY submit independent additions in order on the same connection. It SHALL validate every build in the batch before it records any version in that batch.

2.3 The system SHALL record a migration in `schema_version` once, after its transaction commits, whether or not the migration was retried.

### Unchanged Behavior (Regression Prevention)

3.1 The guarded path SHALL CONTINUE TO behave as today: its claim and fence, its idempotency requirement for the migrations it runs, its retry limit and its ledger records.

3.2 Migration bytes, checksums, version order, the `schema_version` ledger and the checksum check for applied migrations SHALL CONTINUE as today.

3.3 A failure other than a DSQL conflict SHALL stop the run, with one exception. WHEN the database refuses an index statement while the runner has builds outstanding, THEN the runner SHALL wait for one of those builds and repeat the statement. With none left, it SHALL return the error.

3.4 A run against an up-to-date schema SHALL CONTINUE TO apply nothing and change nothing.

### Out of Scope

- Changing the retry limit or adding backoff to the guarded path.
- Recovering from a commit whose outcome is uncertain, such as a server-unavailable error during `COMMIT`. Those aren't DSQL conflicts, and 3.3 keeps today's behaviour for them.
- The content of any migration.
