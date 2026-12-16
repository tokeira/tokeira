# CI

Tokeira's checks are Dagger modules, and `dagger.toml` is the one place that says what
they check. CI runs them; it adds no check of its own.

- The **rust** module, [`github.com/tokeira/dagger-rust-toolchain`](https://github.com/tokeira/dagger-rust-toolchain),
  runs the Rust bar of [AGENTS.md](../AGENTS.md) §10.4: rustfmt, clippy over every target
  and again over the libraries and binaries alone, the tests and doctests, rustdoc, and
  cargo-deny. Its settings are in `dagger.toml`.
- The **ci** module, in `.dagger/modules/ci`, runs Tokeira's own checks: the AGENTS.md
  byte budget, the offline link check over every Markdown file, the Temporal pins, the
  bump trailers and the changelog fragments.

`dagger check -l` lists every check. `rust/workspaces/advisories` runs
`cargo deny check advisories` against the RustSec database as it is when the check runs,
so it can fail with no change to the repository. It never gates a merge.

## Where it runs

Buildkite runs `.buildkite/pipeline.yml` on agents that Namespace hosts, for every pull
request and for every push to `main` and to `compat/*` branches. The pipeline has one
step, `check`. It starts the pinned engine, runs every check but advisories with
`dagger check --skip rust/workspaces/advisories`, and then runs advisories. A failed
advisories check adds a warning to the build and leaves the step green. The step posts
the commit status `buildkite/check`, and the `main` ruleset requires that status from
Buildkite's GitHub app.

The step runs on a 16 vCPU, 32 GB machine. Namespace bills a Linux machine the larger of
its vCPUs and half its memory in GB for each minute it runs a job, so the step costs 16
unit minutes a minute.

## Engine and cache

`.dagger/engine.sh` provisions the engine. It downloads the pinned Dagger CLI, checks it
against its SHA-256, and starts the engine image by digest in Docker:

```bash
eval "$(.dagger/engine.sh)"   # start the engine and put the CLI on PATH
dagger check                  # every check
.dagger/engine.sh stop        # stop the engine, keeping its state
```

The engine keeps its state, build cache included, in a Docker volume, or in the directory
that `TOKEIRA_ENGINE_STATE` names. In CI that directory is on a Namespace cache volume,
tagged `tokeira-check`, so the next job starts from the cache that the last one left. The
rust module keeps its slow steps, the toolchain, the crate download and the dependency
build, in the engine's cache, and keeps each compile lane's target directory in a cache
volume of the engine. A job that finds a warm cache compiles only what changed since.

The cache saves time, never a verdict:

- Namespace saves the volume only when the job passes. After a failed job, the next one
  starts from what the last passing job left.
- Namespace keeps a copy of the volume on each machine that has run the step, and passes
  the newest to the others in the background. A job on another machine can start from an
  older copy, or from none, and then compiles more.
- The engine collects its cache above 80 GB, and the volume holds 100 GB. A cache that
  outgrows its volume starts empty on the next job. The step prints the volume's use at
  its end.
- A change to `Cargo.lock`, the toolchain or a feature setting gives the rust module new
  dependency layers, which the next job builds from nothing.
- The step stops the engine before the job ends. An engine that is killed wipes its
  cache when it next starts.

## Pins

| Pin | Where | Moves with |
|---|---|---|
| The Dagger release | `.dagger/engine.sh`: the release, the engine image's digest and the CLI's SHA-256 per platform | the modules' `engineVersion` |
| The ci module's engine | `engineVersion` in `.dagger/modules/ci/dagger-module.toml` | the Dagger release |
| The rust module | `source` in `dagger.toml`, and `dagger.lock` | the Dagger release it supports |
| The formatting nightly | `fmtToolchain` in `dagger.toml` | AGENTS.md §1 |

A move to a new Dagger release takes the image digest and the CLI checksums from the
release's published `checksums.txt` and the engine registry. The engine's container and
state are named after the release, so the first job on a new release starts cold.

## Setting up the pipeline

These are done once, by an owner of the Namespace workspace and the Buildkite
organisation.

1. Namespace's GitHub app must be able to read `tokeira/tokeira`, and the Buildkite
   organisation must hold Namespace's GitHub credentials as a secret, so jobs check out
   over HTTPS with short-lived tokens.
2. Buildkite's GitHub app must have `tokeira/tokeira` among its repositories.
3. In Buildkite, create the pipeline from the repository, checked out over HTTPS, in the
   cluster whose queue Namespace's agents serve, with the "Pipeline upload" template's
   one step. In its GitHub settings:
   - **Build branches**, with the branch filter `main compat/*`;
   - **Build when pull request is opened or updated**;
   - **Skip when pull request has existing build for commit and branch**;
   - **Cancel intermediate builds**, with the filter `!main !compat/*`;
   - **Cancel deleted branch builds**;
   - no builds from third-party forked repositories;
   - **Update commit statuses** off: the step posts `buildkite/check` itself.
4. A pipeline does not see pushes made before it existed, so start the first build of a
   branch by hand, or push to it again.
5. Once a build of a pull request has passed, the `main` ruleset requires
   `buildkite/check` from Buildkite's GitHub app.

A pipeline in this Namespace workspace never builds pull requests from forks. Any job in
the workspace can attach a cache volume by its tag, and `tokeira-check` holds the engine
state that every later build starts from, so a build of untrusted code could leave a
poisoned cache behind.
