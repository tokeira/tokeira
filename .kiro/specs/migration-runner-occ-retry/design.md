# Migration Runner OCC Retry — Bugfix Design

## Overview

All migration paths retry DSQL conflicts on the same connection. The plain runner can submit independent
additions while indexes build. It validates the whole batch before recording the first version in it.
Fenced creation checks one migration at a time. Existing servers continue serving during preparation.
A server starting alone waits for preparation, whose index builds cover only new tables.

## Why a retry needs the same connection

An index can finish while an independent migration is committing. A catalog conflict aborts that transaction.
Beginning a fresh transaction on the same connection refreshes the session's catalog. The runner keeps the
builds it has already submitted and repeats only the refused statement.

## Fix Implementation

- **Shared step.** `attempt_migration_with_retries` runs one migration through `MigrationSession::attempt`
  and returns the job ID of any `ASYNC` build. A conflict on the statement or commit starts a new transaction
  on that connection, up to `DEFAULT_MIGRATION_OCC_RETRIES`. Other errors identify which operation failed.

  `schema_conflict` accepts SQLSTATE `40001`, which DSQL sends for a data conflict (OC000), a changed catalog
  (OC001) and a changed system setting (OC002). It also accepts a database error whose text holds such a code
  under another SQLSTATE, so that a conflict isn't taken for a fault because of its SQLSTATE alone. The first
  one of these in a process is logged as a warning. It refuses a syntax error, whose text can quote the
  migration, and a connection exception, because a session that is gone can't run the retry.

- **Plain creation.** `apply_connection` uses the supplied connection throughout. `apply` borrows one
  connection from the pool per batch. Both call `apply_batch` to submit statements in version order, validate
  every build with `wait_for_async_index`, then record each version in order on that connection. For example,
  an index on the batch table can build while the runner creates the schedule table. Only independent additions
  identical to embedded migrations can follow an index in the same batch. A dependent statement starts a new batch.
- **Fenced creation.** `execute_migration_step` checks idempotency before submission. The caller renews
  the lease before waiting, validates the build and renews again before recording that migration.
- **Errors.** If the database refuses an index statement while this runner has builds outstanding, the runner
  waits for one of its own builds before repeating the statement. Each repeat consumes one outstanding build.
  With none left, the refusal reaches the caller. A failed validation leaves the batch unrecorded. On a repeat,
  `IF NOT EXISTS` can find an index that is still building, so the runner still checks it before recording.
- **No idempotency gate on the plain paths.** A `40001` failure aborts the transaction, so the retried
  migration applied nothing, whatever its form (criterion 2.1). A conflict code under another SQLSTATE gives no
  such guarantee. All embedded migrations can be repeated, so the retry is safe for them, and whoever runs
  migrations from a directory of their own must see to that. The gate stays where it serves its purpose, on the
  guarded path.

## Correctness Properties

Property 1: A conflict is retried and the migration is recorded once

_For any_ sequence of at most `DEFAULT_MIGRATION_OCC_RETRIES` DSQL conflicts on a migration's statement or
commit, followed by success, the plain paths SHALL commit the migration once and record it once in
`schema_version` after the batch passes validation. If validation fails, the runner SHALL record no
version in the batch. If the last allowed attempt also conflicts, the runner SHALL return that last
conflict at the statement or commit that failed and record no version in the batch.

**Validates: Requirements 2.1, 2.3**

Property 2: Other failures stop the run unless an outstanding build can free a slot

_For any_ failure other than a DSQL conflict, the plain paths SHALL stop at once, except when a database
refuses an index statement and the runner still has a build of its own to wait for.

**Validates: Requirement 3.3**

## Testing Strategy

- **Unit tests** of the shared step over an executor double that fails the statement or the commit with
  `40001` a set number of times, then succeeds. Cover Properties 1 and 2, and check that the guarded path
  still refuses a non-idempotent migration. `the_plain_runner_records_only_a_validated_batch` exercises the
  plain runner with a successful batch and one whose last index fails validation.
- **Live tests** on an ephemeral Aurora DSQL cluster, never a PostgreSQL stand-in. On a newly created
  cluster:
  - `apply_connection` and `apply` each migrate the full embedded corpus to the target in one run;
  - a second run applies nothing.

  OC001 can't be provoked on demand, so the unit tests carry the retry, and the live tests prove the
  paths end to end, including the waits for index builds.
- **Exploration.** Limiting the shared step to a single attempt makes the conflict retry test fail.
- **Preservation.** The existing migration tests stay green, the guarded path's tests included.
