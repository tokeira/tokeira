# tokeira-fastpath

The path for short-lived workflows. It keeps running workflows in memory and makes every change durable with an append to one of four logs on Aurora DSQL, many changes in one write. A restart reads the ends of the logs and nothing else before it serves.

Part of [Tokeira](https://github.com/tokeira/tokeira) — Temporal-compatible durable execution in Rust, built on Aurora DSQL. Run it as a server, or embed it in your process. Most users should depend on [`tokeira-engine`](https://crates.io/crates/tokeira-engine); this crate is one of its components, published so the engine can be consumed from crates.io.

## License

Apache-2.0
