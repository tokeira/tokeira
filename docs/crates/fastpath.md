# tokeira-fastpath

The path for short-lived workflows. It runs them in memory on one server and
makes each change durable with an append to one of four logs, many changes in
one write.

## Where it sits

The crate belongs to the authoritative runtime and storage plane, beside
`tokeira-runtime`. It writes through `FastPathStore` of `tokeira-storage`,
which has the tables and their statements. No other crate uses it yet, so no
namespace runs on it.

## Surface map

| Module | Contract |
|---|---|
| `record` | What a log says about a run (`Record`, and `Frame` for its bytes), how records lie in the segments (`Layout`, `FrameReader`), the claim of a new owner, and the log of a workflow ID (`log_for`) |
| `residents` | What memory knows of the runs of each log (`Table`, `Resident`, `Stage`), from where on the log is still needed, the locks of the workflow IDs, and the lookups of last runs (`LastRuns`) |
| `writer` | Makes the changes of a log durable, brings them into memory and answers them (`Queue`, `Entry`), and what it does when an append fails. It asks a source for the copies of runs that go into the store with an append (`CopySource`, `RunCopy`) |
| `metrics` | The names of what the crate measures, for the list that a server checks when it starts (`METRIC_NAMES`) |
| `serving` | The way to the logs (`Logs`): takes them over and reads them at a start, lets calls wait for that, and ends in order. It says whether the server serves the fast path, and why not (`Serving`, `StopReason`) |

## Contracts

- A change counts once its append is durable. Before that it can't be seen,
  and nobody is answered.
- The changes of a log are applied to memory in the log's order, by the same
  code when they are made and when a restart reads them.
- What an append does to stored rows is decided when the writer puts it
  together, from what memory has then. One append is applied before that
  happens for the next.
- An append in doubt keeps its bytes, and nothing is sent again before the log
  has said that nothing is there. A store that is too slow for all of it gets
  it in pieces, which count together or not at all.
- A change that an append has had is carried out or refused. Before that, the
  writer drops one that nobody waits for any more, with the lock of its
  workflow ID, when it next looks at its queue.
- Only the server that owns the logs writes. The first append that finds
  another owner stops all of them.
- A start reads what the logs still hold, which has a bound, and nothing that
  grows with the number of workflows.
- Each record says its form. A release reads what the ones before it wrote, and
  `testdata/` has a recorded file of each kind of record to prove it.

## It does not own

The crate has no SQL and doesn't decide what a workflow does. The tables and
their statements belong to `tokeira-storage`, and the transitions to
`tokeira-kernel`.

## Pointers

- [Crate root](../../crates/tokeira-fastpath/src/lib.rs)
- [Storage](storage.md)
- [Runtime](runtime.md)
- [Kernel](kernel.md)
