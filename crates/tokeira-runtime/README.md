# tokeira-runtime

Where durable semantics meet scheduling: lane-local execution serializes each run's transitions, dispatch queues stay disposable, and every state change lands as a fenced durable transition before its effects are delivered.

Part of [Tokeira](https://github.com/tokeira/tokeira) — Temporal-compatible durable execution in Rust, built on Aurora DSQL. Run it as a server, or embed it in your process. Most users should depend on [`tokeira-engine`](https://crates.io/crates/tokeira-engine); this crate is one of its components, published so the engine can be consumed from crates.io.

## Construction and background passes

Ordinary construction starts the runtime's existing background drivers. Timer,
workflow-timeout, workflow-task-timeout and activity-timeout drivers retain their
cursor/full-scan state in pass values. Their waits still use tracked deadlines and
notifications with bounded fallback scans. Activity timeout iterations also run
eligibility for each active shard. Discovery retains workflow/activity fairness and
in-flight slices; outbound retains discovery cursors, retry/deadline gates and
in-flight deliveries. CHASM timer sweeping also retains deadline planning and
full-scan bookkeeping in one pass value shared with its autonomous loop; the
existing full `sweep_once` operation remains available separately. Sticky recovery retains page cursors and failure backoff.

The `test-support` feature exposes `test_clock::TestClock`, manual construction
policy and retained `manual::RuntimePasses`. It exists so deterministic fixtures
can choose when real background logic runs while request-serving lanes remain
active. Prefer the complete `tokeira_engine::manual::build_manual_stack` entry
point: it wires the same clock, identity source and task owner throughout the
service graph. Manual construction omits background drivers; it does not start
and immediately cancel them. Per-item speculative deadlines remain owned tasks.

Each pass can be driven separately and reports its production wait bounds. Join
admitted discovery and outbound attempts with `join_in_flight()`. The fixture task
owner cancels and joins lanes, their activations, precise deadlines and delivery
attempts, including tasks created while another owned task unwinds. Production
construction continues to use random identities and its existing shutdown policy.

## License

Apache-2.0
