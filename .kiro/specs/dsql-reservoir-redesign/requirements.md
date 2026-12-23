# Requirements Document

## Introduction

The DSQL reservoir redesign eliminates the sqlx PgPool from the connection path entirely. The current implementation wraps a sqlx PgPool inside the reservoir: the refiller calls `pool.acquire()` to create connections, but the pool's `max_connections` equals `target_ready`, so when the reservoir holds all connections in its ready channel, the pool has nothing left for the refiller — causing `pool timed out` errors under load.

The redesign makes the reservoir the sole connection owner. Physical connections are created directly via IAM-authenticated TCP/TLS (using `aurora_dsql_sqlx_connector`), bypassing the sqlx pool entirely. The reservoir IS the pool. A background refiller opens connections as the fleet's connection ledger admits them. The ledger, which [dsql-healthy-connections](../dsql-healthy-connections/requirements.md) specifies, keeps the whole fleet within DSQL's connection rate and connection limit, and decides how many connections each node holds.

All connection management parameters are internal constants derived from DSQL's known constraints. The operator provides an endpoint and credentials. Everything else is automatic.

The constraints, from the Aurora DSQL quotas page (https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html) and its authentication token page (https://docs.aws.amazon.com/aurora-dsql/latest/userguide/SECTION_authentication-token.html):

| Constraint | Value | When exceeded |
|------------|-------|---------------|
| Connections per cluster | 10,000 (adjustable) | The connect is refused with SQLSTATE `53300` |
| Connection rate per cluster | 100 per second, burst 1,000 (not adjustable) | The connect is refused with SQLSTATE `53400` |
| Connection duration | 60 minutes | DSQL closes the connection |
| Transaction duration | 5 minutes | The transaction fails with SQLSTATE `54000` |
| IAM authentication token | 15 minutes by default | Checked only when a connection opens; an open connection stays valid after its token expires |

The embedded engine's reservoirs follow the managed embedded DSQL specification, except that they take the connection lifetimes of Requirement 11 and the connect bound of Requirement 1.

## Glossary

- **Reservoir**: The connection buffer that holds pre-created physical DSQL connections ready for immediate checkout.
- **Refiller**: A background tokio task that continuously creates new physical connections to keep the reservoir at what the node may hold.
- **Ledger**: The fleet's connection ledger, as [dsql-healthy-connections](../dsql-healthy-connections/requirements.md) defines it. It admits every new connection the fleet opens and decides how many each node holds.
- **Live_Connections**: The physical connections a node holds: ready in the Ready_Stack, checked out by callers, and still being created. A connection leaves the count exactly once, when it is dropped or its creation fails.
- **Expiry_Scanner**: A background tokio task that periodically inspects the Ready_Stack and retires connections approaching the end of their lifetime.
- **Return_Processor**: The return path that validates returned connections via lifetime and bad-flag checks before placing them back in the Ready_Stack.
- **Connection_Factory**: The component that creates raw `PgConnection` instances via IAM-authenticated TCP/TLS without using a sqlx pool.
- **Class_Budget**: The admission that gives each operation a connection for its class (commit, read, projection, control, maintenance), as [dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12 specifies.
- **Guard_Window**: The time period before a connection's lifetime expiry during which the connection is retired rather than handed out.
- **In_Flight_Semaphore**: A semaphore that limits the number of concurrent connection creation attempts to what the Ledger's learned burst allows, to prevent TCP/TLS handshake pile-ups.
- **IAM_Token_Provider**: The component that generates fresh IAM authentication tokens for each new DSQL connection.
- **Ready_Stack**: The validated, ready-to-use connections, most recently used on top ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.2).
- **Backpressure**: The signal returned to callers when no connection is free within the checkout wait, indicating the system is at capacity.

## Requirements

### Requirement 1: Direct Connection Factory

**User Story:** As a tokeira operator, I want the reservoir to create physical connections directly via IAM auth, so that connection creation is not constrained by a secondary pool's internal limits.

#### Acceptance Criteria

1. THE Connection_Factory SHALL create raw `PgConnection` instances using `aurora_dsql_sqlx_connector` IAM authentication without instantiating or acquiring from a sqlx PgPool.
2. WHEN the Connection_Factory creates a connection, THE Connection_Factory SHALL generate a fresh IAM token for that specific connection attempt.
3. THE Connection_Factory SHALL establish TCP/TLS connections directly to the configured DSQL endpoint with `verify-full`. For TLS 1.3 it offers `X25519MLKEM768` first. A peer that supports only X25519 can still connect.
4. IF the Connection_Factory fails to create a connection, THEN THE Connection_Factory SHALL return a typed error whose kind is one of `config`, `token`, `connection`, `database`, `refused` or `timeout`.
5. WHEN DSQL refuses a connection because the cluster's connection rate is exceeded (SQLSTATE `53400`) or the cluster is at its connection limit (SQLSTATE `53300`), THE Connection_Factory SHALL report the `refused` kind, whichever error type the connector wraps the refusal in.
6. IF a connection attempt has not completed within `CONNECT_TIMEOUT` (30 seconds), THEN THE Connection_Factory SHALL abandon it and report the `timeout` kind.

### Requirement 2: Reservoir as Sole Connection Owner

**User Story:** As a tokeira developer, I want the reservoir to be the only component that creates and holds DSQL connections, so that there is no conflict between connection management layers.

#### Acceptance Criteria

1. THE Reservoir SHALL hold its ready physical connections in the Ready_Stack ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.2).
2. WHEN a caller checks out a connection, THE Reservoir SHALL take the most recently used connection from the Ready_Stack ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.2).
3. WHEN a caller returns a connection, THE Reservoir SHALL send the connection to the Return_Processor for validation before placing it back in the Ready_Stack.
4. THE Reservoir SHALL be the only component in the tokeira process that creates or holds DSQL connections.
5. THE Reservoir SHALL not depend on or instantiate a sqlx PgPool for connection management.

### Requirement 3: Bounded Checkout with Backpressure

**User Story:** As a tokeira runtime developer, I want connection checkout to wait briefly for a connection that is on its way and then give up, so that a momentary gap between a retirement and its replacement is absorbed while a reservoir that cannot refill still answers promptly.

#### Acceptance Criteria

1. WHEN the Ready_Stack holds at least one connection, THE Reservoir SHALL hand one out at once ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.2).
2. WHEN the Ready_Stack is empty, THE Reservoir SHALL wait up to `CHECKOUT_WAIT` (1 second) for a returned or newly created connection, and SHALL return a backpressure error if none arrives within it, except that a `control` operation that states a deadline SHALL wait until that deadline ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 14.1).
3. THE Reservoir SHALL emit a metric each time a checkout returns the backpressure error.
4. THE Class_Budget holder (the caller) SHALL handle the backpressure error via retry or propagation to the upstream operation.
5. WHILE a checkout waits, THE Reservoir SHALL NOT create a connection for the caller, call DynamoDB, or perform any other network I/O on the caller's behalf.
6. WHEN a caller's operation is cancelled while it waits for a connection, THE Reservoir SHALL end the wait without taking a connection out of the Ready_Stack.

### Requirement 4: Background Refiller

**User Story:** As a tokeira operator, I want a background task to continuously maintain the reservoir at its target level, so that connections are always available for checkout without hot-path creation latency.

#### Acceptance Criteria

1. THE Refiller SHALL run as a dedicated tokio task that continuously creates connections to keep the node's Live_Connections at what the node may hold: its allocation from the Ledger, within its process limits ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 3 and 4).
2. WHILE Live_Connections are fewer than the node may hold, THE Refiller SHALL attempt to create new connections.
3. WHEN the Refiller creates a connection, THE Refiller SHALL acquire resources in this order: `In_Flight_Semaphore`, a place in Live_Connections, an admission from the Ledger ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.1–5.4), then `Connection_Factory.create_connection()`.
4. IF rate limiting or connection creation fails after the Refiller took a place in Live_Connections, THEN THE Refiller SHALL give the place back before backing off.
5. IF the Connection_Factory returns an error, THEN THE Refiller SHALL ask the Ledger again for its next attempt, and a refusal from DSQL SHALL pause the whole fleet ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.8 and 7).
6. THE Refiller SHALL give every new connection the same lifetime, `LIFETIME` (50 minutes); the Reservoir spreads replacements evenly in time instead ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 9.1 and 9.4).
7. THE Refiller SHALL record the creation timestamp on each connection for lifetime enforcement.
8. IF the Refiller creates a connection but cannot place it into the Ready_Stack, THEN THE Reservoir SHALL count that physical connection out of Live_Connections exactly once as it drops it.
9. WHILE a connection attempt is running, THE Reservoir SHALL count it in Live_Connections until it succeeds, fails or reaches `CONNECT_TIMEOUT`.

### Requirement 5: Expiry Scanner

**User Story:** As a tokeira operator, I want near-expired connections to be proactively retired from the Ready_Stack, so that callers never receive a connection that will expire mid-transaction.

#### Acceptance Criteria

1. THE Expiry_Scanner SHALL run as a dedicated tokio task that periodically scans the Ready_Stack at `scan_interval` (1 second).
2. WHEN the Expiry_Scanner finds a connection whose elapsed age plus `guard_window` (45 seconds) exceeds its assigned lifetime, THE Expiry_Scanner SHALL retire that connection by dropping it.
3. THE Expiry_Scanner SHALL emit a metric for each connection retired due to guard window proximity.
4. THE Expiry_Scanner SHALL not drain the entire Ready_Stack in a single scan pass; scanning SHALL be bounded to prevent starvation of concurrent checkout callers.
5. WHEN the Expiry_Scanner retires a connection, THE Reservoir SHALL count that physical connection out of Live_Connections.
6. IF the Expiry_Scanner cannot place a still-healthy scanned connection back into the Ready_Stack, THEN THE Reservoir SHALL count that physical connection out of Live_Connections exactly once as it drops it.

### Requirement 6: Return Processor

**User Story:** As a tokeira developer, I want returned connections to be validated before reuse, so that callers never receive a broken connection from the reservoir.

#### Acceptance Criteria

1. THE Return_Processor SHALL run on the return path itself, without I/O, so that dropping a permit returns its connection; a connection whose caller gave up mid-exchange goes to be settled instead ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.3).
2. WHEN the Return_Processor receives a connection, THE Return_Processor SHALL check whether the connection is within the guard window; connections within the guard window SHALL be discarded.
3. WHEN the Return_Processor receives a connection, THE Return_Processor SHALL validate it using only the lifetime check and caller-provided bad-flag.
4. IF the connection is outside the guard window and is not marked bad, THEN THE Return_Processor SHALL place the connection back in the Ready_Stack.
5. IF the connection is marked bad, THEN THE Return_Processor SHALL discard the connection and emit a metric indicating the failure reason.
6. IF the Return_Processor discards a returned connection, THEN THE Reservoir SHALL count that physical connection out of Live_Connections.
7. IF the Return_Processor cannot place a reusable returned connection back into the Ready_Stack, THEN THE Reservoir SHALL count that physical connection out of Live_Connections exactly once as it drops it.

### Requirement 7: Cluster-Wide Connection Rate

**User Story:** As a tokeira developer, I want every node's connection creations to share DSQL's cluster-wide rate through the fleet's connection ledger, so that a fleet never exceeds DSQL's connection rate, and losing the ledger slows refills rather than stopping them.

#### Acceptance Criteria

1. THE Ledger SHALL be the only admission in the connection creation path. There SHALL NOT be a separate limiter in front of it ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.1 and 5.5).
2. THE Refiller SHALL obtain an admission from the Ledger before each connection creation attempt ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.1).
3. THE Ledger SHALL admit, across all nodes sharing a DSQL endpoint, no more than its learned burst at once and its learned rate sustained, which start at nine tenths of DSQL's burst and rate ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 2.10 and 5.4).
4. THE Ledger SHALL keep its state for a DSQL endpoint in DynamoDB items shared by every `tokeirad` process, or in the process of an embedded engine that is a sole owner ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.2, 5.3 and 5.9).
5. THE Ledger SHALL keep the writes to any one DynamoDB item below DynamoDB's per-item write limit, however many nodes the fleet has ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.9).
6. THE Ledger's reserve of a tenth of each quota SHALL absorb the difference between nodes' clocks ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 7.2–7.6).
7. THE Ledger SHALL admit a caller's `needed` request within a short lead and refuse it otherwise, so that a node never waits long on an admission ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 8.1, 8.2 and 8.3).
8. IF a node cannot reach the Ledger, THEN THE node SHALL open connections only within its fair share of the learned rate and burst, as of the last count it read, and SHALL charge the Ledger for them when it reaches it again ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 6.1 and 6.4).
9. IF a node cannot reach the Ledger and has never read its count, THEN THE node SHALL open no connection ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 6.2).
10. WHILE a node cannot reach the Ledger, THE Reservoir SHALL report it through a warning log when it begins and a gauge that reads one until the Ledger answers again ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 6.5).

### Requirement 8: Fleet Connection Capacity

**User Story:** As a tokeira operator, I want each node's connections bounded by its target and the fleet's targets bounded by the cluster's connection limit, so that the fleet stays within DSQL's 10,000 connections without a per-connection lease that a coordination failure could leave a node unable to hold.

#### Acceptance Criteria

1. THE Reservoir SHALL hold no more Live_Connections than its target.
2. THE Reservoir's target SHALL be its allocation from the Ledger, within its process limits, so that the targets of the fleet's nodes sum to no more than the fleet ceiling ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 3).
3. THE Reservoir SHALL NOT take a DynamoDB lease, or any other shared record, per connection or per block of connections.
4. WHEN DSQL refuses a connection because the cluster is at its connection limit (SQLSTATE `53300`), THE Ledger SHALL pause the whole fleet and lower the fleet ceiling, and THE Reservoir SHALL leave the node's existing connections in service ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 2.8 and 7).
5. WHERE a deployment runs without a placement controller, THE Reservoir SHALL hold its fair share of the fleet ceiling as the Ledger counts it, which for a sole owner is the whole ceiling ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 3).
6. WHEN the Reservoir's target falls below its Live_Connections, THE Reservoir SHALL retire ready connections above the target at once and returned connections above the target as they come back, and SHALL NOT interrupt a checked-out connection.

### Requirement 9: Class-Based Admission Control

**User Story:** As a tokeira developer, I want every operation class to take any free connection, and the classes to take turns when every connection is in use, so that a burst of one class cannot starve another.

#### Acceptance Criteria

1. THE Class_Budget SHALL let every class take any free connection, and SHALL set no connection aside for a class ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 12.1, 12.2).
2. THE Class_Budget's turns SHALL be fixed in code; they SHALL NOT be operator-configurable ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 1.1, 12.4).
3. WHEN a caller acquires a connection, THE Class_Budget SHALL first admit the caller's operation class before checking out from the Ready_Stack ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12).
4. FOR ALL valid system states, no class SHALL keep another class's earliest waiter from a connection for more than one turn of each class, or two turns when that waiter is of `projection` (no class starves another) ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 12.7, 12.10).
5. THE Class_Budget SHALL emit metrics for each class: total permits, in-use permits, and wait duration.
6. WHEN the Reservoir's connections change, THE Class_Budget SHALL admit every waiter that a free connection can take ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12.1).
7. THE Reservoir SHALL begin serving once it holds five connections, one for each class, or once the warmup timeout passes ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 11).

### Requirement 10: IAM Token Provider

**User Story:** As a tokeira developer, I want fresh IAM tokens generated for each new connection, so that connections authenticate correctly without sharing expired tokens.

#### Acceptance Criteria

1. THE IAM_Token_Provider SHALL generate a fresh authentication token for each connection creation attempt by the Refiller.
2. THE IAM_Token_Provider SHALL NOT cache tokens across connection creation attempts.
3. THE IAM_Token_Provider SHALL use the DSQL endpoint and region from operator-provided configuration to generate tokens.
4. IF the IAM_Token_Provider fails to generate a token, THEN THE Connection_Factory SHALL propagate the error to the Refiller as a connection creation failure.
5. THE Connection_Factory SHALL resolve AWS credentials once and share them across connection attempts until five minutes before they expire, so that signing a token is a local computation with no network call.

### Requirement 11: Connection Lifecycle Constants

**User Story:** As a tokeira operator, I want all connection lifecycle parameters to be derived from DSQL's known constraints, so that I do not need to configure or tune connection management.

#### Acceptance Criteria

1. THE Reservoir SHALL use the following internal constants derived from DSQL constraints: `LIFETIME` = 50 minutes, `guard_window` = 45 seconds, `scan_interval` = 1 second, `checkout_wait` = 1 second. How many connections a node holds and how many it opens at once come from the Ledger and the process's limits ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 3, 5.8 and 9).
2. THE Reservoir SHALL NOT expose connection lifecycle parameters as operator-configurable settings.
3. FOR ALL connections created by the Refiller, the Reservoir SHALL NOT hand a connection out once its age, plus the guard window and DSQL's 5-minute transaction limit, would exceed DSQL's 60-minute connection limit ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 9.4).
4. FOR ALL connections created by the Refiller, the assigned lifetime plus DSQL's 5-minute transaction limit SHALL NOT exceed DSQL's 60-minute connection duration, so that a transaction begun on a connection before its guard window ends before DSQL closes the connection.
5. THE Reservoir SHALL NOT retire a connection because the IAM token it opened with has expired: DSQL checks the token only when a connection opens.

### Requirement 12: Graceful Degradation

**User Story:** As a tokeira operator, I want the system to degrade gracefully when the reservoir is empty and connections cannot be created, so that operations queue predictably rather than failing catastrophically.

#### Acceptance Criteria

1. THE system SHALL queue operations at the Class_Budget for admission before reservoir checkout ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 12).
2. WHEN no connection reaches a caller within `CHECKOUT_WAIT` after class admission, or by the deadline a `control` operation states ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 14.1), THE caller SHALL release the class permit and signal backpressure with `ReservoirError::Empty`.
3. WHILE the Reservoir is in a degraded state, THE Reservoir SHALL emit metrics exposing the backpressure: empty reservoir events, refiller in-flight count, and whether the node can reach the Ledger ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 6.5).
4. WHEN the Refiller encounters repeated connection creation failures, THE Ledger's pauses and probes SHALL pace its retries without stopping the refill loop ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 7).
5. WHEN DSQL becomes available again after an outage, THE Refiller SHALL resume filling the reservoir without operator intervention.

### Requirement 13: Observability

**User Story:** As a tokeira operator, I want comprehensive metrics for the reservoir and its subsystems, so that I can monitor connection health and diagnose performance issues.

#### Acceptance Criteria

1. THE Reservoir SHALL emit the following metrics via the `metrics` crate: reservoir size (gauge), live connections (gauge), checkout latency (histogram), empty reservoir events (counter), refiller in-flight count (gauge), connection age at retirement (histogram), class reserve and use per class (gauge), and class permit wait duration (histogram). The Ledger's own metrics are those of [dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 13.
2. THE Reservoir SHALL NOT expose metrics configuration as operator-configurable settings.
3. WHEN a connection is retired, THE Reservoir SHALL record the retirement reason (`expired`, `guard_window`, `broken`, `budget_cap`, `dead_idle`, `unsettled`, `shutdown`) as a metric label. `dead_idle` marks an idle connection DSQL or the network closed, and `unsettled` one a caller gave up on that could not be settled ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10).
4. THE Reservoir SHALL emit a metric for connection creation duration (histogram) to track IAM auth and TCP/TLS handshake latency.

### Requirement 14: DynamoDB Coordination for All DSQL Deployments

**User Story:** As a tokeira developer, I want the DynamoDB-backed ledger active for every `tokeirad` deployment on DSQL, including compose, so that developers exercise the production coordination path locally and catch coordination bugs before they reach multi-node deployments.

#### Acceptance Criteria

1. THE operator SHALL create the Ledger's DynamoDB table, in the shape the engine's documentation gives ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
2. WHEN `tokeirad` starts with DSQL storage, THE Reservoir SHALL always book from the Ledger, whether the deployment is single-node or multi-node ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.1 and 5.2).
3. IF the Ledger's table does not exist or cannot be reached, THEN THE node SHALL open no connection until it reads the Ledger, and SHALL log one warning that names the table ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 6.2).
4. THE Ledger's table SHALL use on-demand billing (pay-per-request) so it costs nothing when idle ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
5. THE Ledger's table SHALL be in the same Region as the DSQL cluster ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
6. WHEN `tokeirad` starts with DSQL storage, THE DSQL startup path SHALL populate `DsqlCoordinationConfig` with a DynamoDB client plus the rate limiter table name derived from the effective project identifier: `{project}-dsql-rate-limiter`.
7. THE `DsqlStore::connect(auth, config)` startup path SHALL use `config.coordination.rate_limiter_table` and `config.coordination.ddb_client` to start the Ledger ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.2).
8. WHEN the configuration sets `infrastructure.dsql.conn_lease_table`, THE startup path SHALL accept the configuration, ignore the key, and log a warning that names the key as no longer used.

### Requirement 15: Pool Warmup

**User Story:** As a tokeira operator, I want the reservoir to be warmed before the server accepts traffic, so that the first requests do not experience cold-start latency, and a slow or crowded warmup never stops the server from starting.

#### Acceptance Criteria

1. WHEN the tokeira process starts, THE Refiller SHALL fill the reservoir toward what the node may hold before and after the server begins accepting gRPC traffic ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 11).
2. WHILE warming up, THE Refiller SHALL obtain every creation's admission from the Ledger, as at any other time ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.1).
3. THE warmup phase SHALL end when the reservoir holds five connections, one for each class, or `WARMUP_TIMEOUT` (30 seconds) passes, whichever comes first ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 11.1).
4. IF warmup ends at `WARMUP_TIMEOUT` before the reservoir reaches its target, THEN THE Reservoir SHALL log a warning with the number of connections it holds and allow the server to start with the partially filled reservoir, and THE Refiller SHALL continue filling it.
5. WHEN many nodes start at once, THE Ledger SHALL keep their combined connection creations within its learned burst and rate, and every node SHALL begin serving within `WARMUP_TIMEOUT` with the connections it holds by then ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirements 5.4 and 11).

### Requirement 16: Connection Return with Lifetime Check

**User Story:** As a tokeira developer, I want returned connections to be checked for remaining lifetime before reuse, so that near-expired connections are discarded without adding per-return network overhead.

#### Acceptance Criteria

1. WHEN a connection is returned to the Reservoir, THE Return_Processor SHALL check the connection's remaining lifetime against the guard window.
2. IF the connection is within the guard window (remaining lifetime < 45 seconds), THEN THE Return_Processor SHALL discard the connection and emit a retirement metric.
3. IF the connection was marked as bad by the caller (e.g., received a connection-level error during use), THEN THE Return_Processor SHALL discard the connection.
4. IF the connection is outside the guard window and not marked bad, THEN THE Return_Processor SHALL place the connection back in the Ready_Stack immediately without a network round-trip.
5. THE Return_Processor SHALL NOT execute a ping or any network operation on a returned connection whose operation finished; a connection whose caller gave up mid-exchange is settled first ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 10.3).
6. IF a permit drop path discards an expired connection before it reaches the Return_Processor, THEN THE Reservoir SHALL count that physical connection out of Live_Connections.
7. IF a permit drop path cannot send a live connection to the Return_Processor, THEN THE Reservoir SHALL count that physical connection out of Live_Connections exactly once as it drops it.
8. WHEN a connection is returned while Live_Connections exceed the target, THE Return_Processor SHALL retire it.

### Requirement 17: Metrics Are Internal

**User Story:** As a tokeira developer, I want all reservoir metrics to be emitted automatically without operator configuration, so that observability is always available without tuning.

#### Acceptance Criteria

1. THE Reservoir SHALL emit all metrics (Requirement 13) unconditionally via the `metrics` crate.
2. THE Reservoir SHALL NOT provide configuration options to enable, disable, or filter metric emission.
3. THE metric names and labels SHALL follow the existing `tokeira_dsql_reservoir_*` and `tokeira_dsql_pool_*` naming conventions established in the codebase.

### Requirement 18: Architecture Documentation

**User Story:** As a tokeira developer, I want comprehensive documentation of the connection management architecture, so that contributors understand the design rationale, invariants, and operational behaviour without reading the implementation.

#### Acceptance Criteria

1. THE spec SHALL produce or update `docs/architecture/060-connection-management.md` documenting the full connection management architecture.
2. THE documentation SHALL cover: the reservoir as sole connection owner, the refiller's creation loop, the expiry scanner's proactive retirement, the return processor's validation, the class budget admission control, the bounded checkout wait, the Ledger and what a node does when it cannot reach it, and the fleet's connection capacity ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 13).
3. THE documentation SHALL explain WHY each design decision was made, referencing DSQL's known constraints (100/sec rate limit and 1,000 burst, 10k connection limit, 60-minute connection duration, 5-minute transaction limit, and a 15-minute token checked only at connect).
4. THE documentation SHALL include a data flow diagram showing the connection lifecycle from creation through checkout, use, return, validation, and retirement.
5. THE documentation SHALL document the invariants that must hold: no class starves another (the classes take turns when every connection is in use), bounded checkout, rate-limited creation, guard window enforcement, and live connections within the target.
6. THE documentation SHALL explain the Ledger's DynamoDB table (schema, TTL behaviour, cost model) and what the operator provides for it ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
7. THE documentation SHALL NOT include operator-tunable configuration guidance — all parameters are internal constants.

### Requirement 19: The Ledger's DynamoDB Table

**User Story:** As a tokeira operator, I want the engine's documentation to say what DynamoDB table the Ledger needs, so that I can create it alongside the cluster and the full coordination path works.

#### Acceptance Criteria

1. THE engine's documentation SHALL describe the Ledger's DynamoDB table for the operator to create: its key, its billing mode, its time-to-live attribute, its Region and the permissions the engine needs on it ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
2. THE compose, ECS and EKS platform definitions SHALL NOT provision a DynamoDB table for connection slot leases.
3. THE DynamoDB table SHALL use on-demand billing mode (pay-per-request) ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
4. THE DynamoDB table SHALL be in the same AWS Region as the DSQL cluster ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
5. WHEN `infrastructure.dsql.rate_limiter_table` is unset, THE engine SHALL use the table name derived from the project name: `{project}-dsql-rate-limiter`.
6. THE DynamoDB table SHALL have time to live enabled on `ttl_epoch`, for automatic cleanup of expired entries ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
7. THE engine SHALL NOT create or delete the Ledger's table: the operator owns it ([dsql-healthy-connections](../dsql-healthy-connections/requirements.md) Requirement 5.10).
