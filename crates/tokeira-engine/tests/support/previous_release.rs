//! Run a release as independent processes so its real startup
//! checks, controller placement and peer transport participate in live tests.

use std::{
    env, fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use sqlx::PgConnection;
use tempfile::TempDir;
use tokeira_storage::dsql::{MINIMUM_SERVED_VERSION, MigrationConfig, MigrationRunner};
use tokio::time::{interval, timeout};

pub(super) const SHARDS: usize = 32;
pub(super) const PARTITIONS: u32 = 4;
/// A new cluster takes about a quarter of an hour for the whole schema.
pub(super) const SETUP_LIMIT: Duration = Duration::from_secs(40 * 60);

pub(super) async fn require_empty(connection: &mut PgConnection) -> Result<()> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()",
    )
    .fetch_one(&mut *connection)
    .await?;
    ensure!(
        count == 0,
        "use an empty disposable DSQL cluster for the live schema test"
    );
    Ok(())
}

/// Give an empty database the schema of 0.9.1. Only 0.9.1 itself then writes the
/// store's data. A store of this release holds forms that 0.9.1 can't read, and
/// taking its migrations back out of the record doesn't change them.
pub(super) async fn install_previous(connection: &mut PgConnection) -> Result<()> {
    require_empty(connection).await?;
    let dir = tempfile::tempdir()?;
    for file in MigrationRunner::embedded()
        .dry_run()?
        .into_iter()
        .take(MINIMUM_SERVED_VERSION as usize)
    {
        fs::write(
            dir.path()
                .join(format!("V{:03}__{}.sql", file.version, file.name)),
            file.sql,
        )?;
    }
    let runner = MigrationRunner::new(MigrationConfig {
        migrations_dir: dir.path().to_owned(),
    });
    let created = timeout(
        SETUP_LIMIT,
        runner.apply_connection(connection, SHARDS as u32),
    )
    .await
    .context("installing the 0.9.1 schema")??;
    ensure!(created.applied == MINIMUM_SERVED_VERSION as usize);
    Ok(())
}

/// Redact a complete URL or host even if the process stopped halfway
/// through a signed query. A signature can also follow a separate header
/// or JSON field name, with whitespace before its value.
pub(super) fn mask_log(text: &str) -> String {
    let mut masked = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let mut signature = false;
        for field in line.split_inclusive(char::is_whitespace) {
            let value = field.trim_end();
            let lower = value.to_ascii_lowercase();
            signature |= lower.contains("signature") || lower.contains("x-amz-");
            if !value.is_empty()
                && (signature
                    || lower.contains(".dsql.")
                    || (lower.contains("arn:") && lower.contains(":dsql:"))
                    // CanonicalClusterIdentity accepts exactly 26 lowercase letters
                    // or digits. Logs can quote the ID without its hostname.
                    || value.split(|ch: char| !ch.is_ascii_alphanumeric()).any(|word| {
                        word.len() == 26 && word.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                    })
                    || lower.contains("postgres://")
                    || lower.contains("postgresql://")
                    || (value.contains("://") && value.contains(['@', '?'])))
            {
                masked.push_str("[redacted]");
            } else {
                let mut rest = value;
                while let Some(start) = rest.find("AKIA").into_iter().chain(rest.find("ASIA")).min()
                {
                    masked.push_str(&rest[..start]);
                    masked.push_str("[redacted]");
                    // A partial line at process exit can contain a truncated key ID.
                    rest = rest[start..].trim_start_matches(|c: char| c.is_ascii_alphanumeric());
                }
                masked.push_str(rest);
            }
            masked.push_str(&field[value.len()..]);
        }
    }
    masked
}

struct FailureLogs<'a> {
    dir: &'a Path,
    endpoint: &'a str,
    output: Option<PathBuf>,
    passed: bool,
}

impl FailureLogs<'_> {
    fn mask(&self, text: &str) -> String {
        // Also cover a configured host without the public DSQL suffix.
        mask_log(&text.replace(self.endpoint, "[redacted]"))
    }

    fn collect(&self) -> Result<()> {
        for entry in fs::read_dir(self.dir)? {
            let entry = entry?;
            let bytes = fs::read(entry.path())?;
            let masked = self.mask(&String::from_utf8_lossy(&bytes));
            println!("last 40 lines of {}", entry.path().display());
            let tail = masked.lines().rev().take(40).collect::<Vec<_>>();
            for line in tail.into_iter().rev() {
                println!("{line}");
            }
            if let Some(output) = &self.output {
                fs::create_dir_all(output)?;
                fs::write(output.join(entry.file_name()), masked)?;
            }
        }
        Ok(())
    }
}

impl Drop for FailureLogs<'_> {
    fn drop(&mut self) {
        // The test future owns the children and unwinds before this guard.
        // Their log directory belongs to Settings and is still available.
        if !self.passed
            && let Err(error) = self.collect()
        {
            println!(
                "could not collect live test logs: {}",
                self.mask(&format!("{error:#}"))
            );
        }
    }
}

pub(super) struct Settings {
    pub(super) endpoint: String,
    pub(super) region: String,
    table: String,
    cluster: String,
    daemon: PathBuf,
    controller: PathBuf,
    logs: TempDir,
}

impl Settings {
    pub(super) fn load() -> Result<Self> {
        Self::previous_nodes_under("TOKEIRA_PREVIOUS_CONTROLLER")
    }

    /// Nodes of 0.9.1 under this release's controller, as an upgrade that has
    /// replaced only its controllers has them.
    pub(super) fn under_new_controller() -> Result<Self> {
        Self::previous_nodes_under("TOKEIRA_CONTROLLER")
    }

    fn previous_nodes_under(controller: &str) -> Result<Self> {
        let binary = |name: &str| env::var(name).with_context(|| format!("set {name}"));
        Self::with_binaries(
            binary("TOKEIRA_PREVIOUS_TOKEIRAD")?.into(),
            binary(controller)?.into(),
        )
    }

    pub(super) fn current() -> Result<Self> {
        let [daemon, controller] = built_programs()?;
        Self::with_binaries(daemon, controller)
    }

    fn with_binaries(daemon: PathBuf, controller: PathBuf) -> Result<Self> {
        let required = |name: &str| {
            env::var(name).with_context(|| format!("set {name} for the live schema test"))
        };
        let table = required("TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE")?;
        // apps/tokeira-controller/src/main.rs:335-338 @ v0.9.1 derives
        // this name independently of the nodes' explicit configuration.
        let cluster = table.strip_suffix("-dsql-rate-limiter").filter(|s| !s.is_empty())
            .context("TOKEIRA_DSQL_DISTRIBUTED_RATE_LIMITER_TABLE must be <cluster_name>-dsql-rate-limiter for the controller")?.to_owned();
        Ok(Self {
            endpoint: required("TOKEIRA_DSQL_DISTRIBUTED_ENDPOINT")?,
            region: required("TOKEIRA_DSQL_DISTRIBUTED_REGION")?,
            table,
            cluster,
            daemon,
            controller,
            logs: tempfile::tempdir()?,
        })
    }

    /// Keep raw logs private to the temporary directory. Only failures
    /// and panics produce masked copies for the operator.
    pub(super) async fn with_logs(self, test: impl AsyncFnOnce(&Self) -> Result<()>) -> Result<()> {
        let mut logs = FailureLogs {
            dir: self.logs.path(),
            endpoint: &self.endpoint,
            output: env::var_os("TOKEIRA_LIVE_TEST_LOGS")
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
            passed: false,
        };
        let result = test(&self).await;
        logs.passed = result.is_ok();
        result.map_err(|error| anyhow::anyhow!("{}", logs.mask(&format!("{error:#}"))))
    }

    fn log(&self, address: SocketAddr) -> PathBuf {
        self.logs.path().join(format!("{address}.log"))
    }
}

/// The `tokeirad` and the `tokeira-controller` that were built with this test.
pub(super) fn built_programs() -> Result<[PathBuf; 2]> {
    // Cargo puts the programs in the profile's directory and a test somewhere
    // below it. How far below depends on Cargo's version.
    let test = env::current_exe()?;
    test.ancestors()
        .skip(1)
        .map(|dir| ["tokeirad", "tokeira-controller"].map(|name| dir.join(name)))
        .find(|programs| programs.iter().all(|program| program.is_file()))
        .with_context(|| {
            format!(
                "build tokeirad and tokeira-controller with the same profile as this test \
                 before running it: Cargo's directory for the profile, such as \
                 target/debug, must hold both, and no directory above {} does",
                test.display()
            )
        })
}

struct Process(Child);

impl Process {
    fn spawn(binary: &Path, config: &Path, log: &Path) -> Result<Self> {
        let mut command = Command::new(binary);
        // Both incarnations listen at the same address.
        let output = fs::OpenOptions::new().create(true).append(true).open(log)?;
        command.stdout(output.try_clone()?).stderr(output);
        let child = command
            .arg("--config")
            .arg(config)
            .env_remove("TOKEIRA_NODE_HOST")
            .env_remove("TOKEIRA_NODE_PORT")
            .spawn()
            .with_context(|| format!("start {}", binary.display()))?;
        Ok(Self(child))
    }

    async fn listening(&mut self, addr: SocketAddr) -> Result<()> {
        let mut poll = interval(Duration::from_millis(200));
        timeout(Duration::from_secs(90), async {
            loop {
                poll.tick().await;
                if let Some(status) = self.0.try_wait()? {
                    anyhow::bail!("process exited with {status} before listening on {addr}");
                }
                if tokio::net::TcpStream::connect(addr).await.is_ok() {
                    return Ok(());
                }
            }
        })
        .await
        .with_context(|| format!("waiting for process on {addr}"))?
    }

    /// Send the process the signal with this name, such as `TERM`.
    fn signal(&mut self, name: &str) -> Result<()> {
        ensure!(self.0.try_wait()?.is_none(), "the process had ended before");
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.0.id().to_string())
            .status()?;
        ensure!(status.success(), "could not signal the process");
        Ok(())
    }

    /// Tell the process to stop, and wait until it has ended in whatever way.
    async fn terminate(&mut self) -> Result<ExitStatus> {
        self.signal("TERM")?;
        let mut tick = interval(Duration::from_millis(100));
        timeout(Duration::from_secs(60), async {
            loop {
                tick.tick().await;
                if let Some(status) = self.0.try_wait()? {
                    return Ok(status);
                }
            }
        })
        .await
        .context("waiting for the process to stop")?
    }

    /// Tell the process to stop, and wait until it has stopped cleanly.
    async fn stop(mut self) -> Result<()> {
        let status = self.terminate().await?;
        ensure!(status.success(), "the process did not stop cleanly");
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(super) struct Node {
    child: Option<Process>,
    binary: PathBuf,
    config: PathBuf,
    log: PathBuf,
    pub(super) grpc: SocketAddr,
    pub(super) metrics: SocketAddr,
}

impl Node {
    pub(super) async fn restart(&mut self) -> Result<()> {
        drop(self.child.take());
        let mut child = Process::spawn(&self.binary, &self.config, &self.log)?;
        child.listening(self.grpc).await?;
        self.child = Some(child);
        Ok(())
    }

    /// Kill the process. Its leases stay until they lapse.
    pub(super) fn kill(&mut self) {
        drop(self.child.take());
    }
}

pub(super) struct Fleet {
    pub(super) controller: SocketAddr,
    pub(super) nodes: Vec<Node>,
    controller_process: Option<Process>,
    controller_binary: PathBuf,
    controller_config: PathBuf,
    controller_log: PathBuf,
    _configs: TempDir,
}

impl Fleet {
    pub(super) async fn start(settings: &Settings) -> Result<Self> {
        Self::launch(settings, false).await
    }

    pub(super) async fn start_together(settings: &Settings) -> Result<Self> {
        Self::launch(settings, true).await
    }

    /// Stop the controller as a platform does, and start it again at the same
    /// address.
    pub(super) async fn restart_controller(&mut self) -> Result<()> {
        let running = self.controller_process.take();
        running.context("the controller runs")?.stop().await?;
        let mut process = Process::spawn(
            &self.controller_binary,
            &self.controller_config,
            &self.controller_log,
        )?;
        process.listening(self.controller).await?;
        self.controller_process = Some(process);
        Ok(())
    }

    async fn launch(settings: &Settings, together: bool) -> Result<Self> {
        let configs = tempfile::tempdir()?;
        let root = configs.path().canonicalize()?;
        let peer = root.join("peer.json");
        let output = Command::new(&settings.daemon)
            .args(["peer-credential", "generate", "--out"])
            .arg(&peer)
            .stdout(Stdio::null())
            .output()?;
        ensure!(
            output.status.success(),
            "daemon could not generate the shared peer file: {}",
            mask_log(&String::from_utf8_lossy(&output.stderr))
        );

        // Reserve all sockets together to prevent the kernel from handing
        // the same ephemeral port to two children before either has bound.
        let mut ports = Vec::new();
        let mut reserve = || -> Result<SocketAddr> {
            let port = TcpListener::bind("127.0.0.1:0")?;
            let addr = port.local_addr()?;
            ports.push(port);
            Ok(addr)
        };
        let controller = reserve()?;
        let controller_metrics = reserve()?;
        let controller_config = root.join("controller.toml");
        let Settings {
            cluster,
            region,
            endpoint,
            table,
            ..
        } = settings;
        fs::write(
            &controller_config,
            format!(
                r#"
dsql_endpoint = {endpoint:?}
dsql_region = {region:?}
cluster_name = {cluster:?}
grpc_listen_addr = "{controller}"
metrics_addr = "{controller_metrics}"
[placement]
shard_count = {SHARDS}
bundle_count = {SHARDS}
partition_count = {PARTITIONS}
"#
            ),
        )?;
        let mut nodes = Vec::new();
        for index in 0..3 {
            let grpc = reserve()?;
            let metrics = reserve()?;
            let nexus = reserve()?;
            let config = root.join(format!("node-{index}.toml"));
            fs::write(
                &config,
                format!(
                    r#"
[infrastructure]
storage = "dsql"
cluster_name = {cluster:?}
region = {region:?}
[infrastructure.dsql]
endpoint = {endpoint:?}
region = {region:?}
rate_limiter_table = {table:?}
[infrastructure.peer]
path = {peer:?}
[infrastructure.network]
grpc_addr = "{grpc}"
metrics_addr = "{metrics}"
[infrastructure.placement]
controller_endpoint = "http://{controller}"
node_host = "127.0.0.1"
shard_count = {SHARDS}
bundle_count = {SHARDS}
partition_count = {PARTITIONS}
[policy.nexus_completion]
http_addr = "{nexus}"
system_callback_url = "http://{nexus}"
"#
                ),
            )?;
            nodes.push(Node {
                child: None,
                binary: settings.daemon.clone(),
                config,
                log: settings.log(grpc),
                grpc,
                metrics,
            });
        }
        drop(ports);
        let controller_log = settings.log(controller);
        let mut process =
            Process::spawn(&settings.controller, &controller_config, &controller_log)?;
        process.listening(controller).await?;
        if together {
            for node in &mut nodes {
                node.child = Some(Process::spawn(&node.binary, &node.config, &node.log)?);
            }
            for node in &mut nodes {
                node.child
                    .as_mut()
                    .expect("spawned above")
                    .listening(node.grpc)
                    .await?;
            }
        } else {
            // On an empty store 0.9.1 can lose a node to a conflict inserting
            // startup markers. Let each node serve before starting the next.
            for node in &mut nodes {
                node.restart().await?;
            }
        }
        Ok(Self {
            controller,
            nodes,
            controller_process: Some(process),
            controller_binary: settings.controller.clone(),
            controller_config,
            controller_log,
            _configs: configs,
        })
    }
}

/// What a process of either release logs at each look that finds the claim held.
const HELD: &str = "single-node claim is held";
/// What a process of either release logs once it has the claim.
const TOOK: &str = "took the DSQL cluster's single-node claim";

/// How often a process that logged `log` found the claim held, in a line that
/// also has `text`.
fn looks(log: &str, text: &str) -> usize {
    let held = log.lines().filter(|line| line.contains(HELD));
    held.filter(|line| line.contains(text)).count()
}

/// Whether a program listens on `addr`.
async fn listens(addr: SocketAddr) -> bool {
    // The system can let a connection come from the very port that it goes to.
    // It then meets itself, although nobody listens there.
    tokio::net::TcpStream::connect(addr)
        .await
        .is_ok_and(|stream| stream.local_addr().ok() != Some(addr))
}

/// An independent listener without a controller, with a private log. The busy
/// message of a 0.9.1 process proves that it has passed schema validation.
pub(super) struct Standalone {
    process: Process,
    pub(super) grpc: SocketAddr,
    nexus: SocketAddr,
    log: PathBuf,
    _config: TempDir,
}

impl Standalone {
    /// Start one of 0.9.1.
    pub(super) fn start(settings: &Settings) -> Result<Self> {
        Self::launch(settings, &settings.daemon, "")
    }

    /// Start `daemon`, which is of this release, with the same settings and the
    /// one that has it wait for the process that it replaces.
    pub(super) fn successor(settings: &Settings, daemon: &Path) -> Result<Self> {
        Self::launch(settings, daemon, "[runtime]\nsuccessor = true\n")
    }

    fn launch(settings: &Settings, daemon: &Path, more: &str) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let config = dir.path().join("standalone.toml");
        let ports = [
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
        ];
        let [grpc, metrics, nexus] = [
            ports[0].local_addr()?,
            ports[1].local_addr()?,
            ports[2].local_addr()?,
        ];
        let Settings {
            cluster,
            region,
            endpoint,
            table,
            ..
        } = settings;
        fs::write(
            &config,
            format!(
                r#"
[infrastructure]
storage = "dsql"
cluster_name = {cluster:?}
region = {region:?}
[infrastructure.dsql]
endpoint = {endpoint:?}
region = {region:?}
rate_limiter_table = {table:?}
[infrastructure.network]
grpc_addr = "{grpc}"
metrics_addr = "{metrics}"
[infrastructure.placement]
node_host = "127.0.0.1"
shard_count = {SHARDS}
bundle_count = {SHARDS}
partition_count = 4
[policy.nexus_completion]
http_addr = "{nexus}"
system_callback_url = "http://{nexus}"
{more}"#
            ),
        )?;
        // The fleet may already have used this port before it stopped.
        let log = settings.logs.path().join(format!("standalone-{grpc}.log"));
        let output = fs::File::create(&log)?;
        drop(ports);
        let child = Command::new(daemon)
            .arg("--config")
            .arg(config)
            .env_remove("TOKEIRA_NODE_HOST")
            .env_remove("TOKEIRA_NODE_PORT")
            .env("RUST_LOG", "info")
            // Colours would stand between a field's name and its value.
            .env("NO_COLOR", "1")
            .stdout(output.try_clone()?)
            .stderr(output)
            .spawn()
            .with_context(|| format!("start {}", daemon.display()))?;
        Ok(Self {
            process: Process(child),
            grpc,
            nexus,
            log,
            _config: dir,
        })
    }

    pub(super) async fn serving(&mut self) -> Result<()> {
        self.process.listening(self.grpc).await
    }

    /// Wait until the process has logged what `find` looks for. `what` names that.
    async fn logged<T>(&mut self, what: &str, find: impl Fn(&str) -> Option<T>) -> Result<T> {
        let mut tick = interval(Duration::from_millis(100));
        timeout(Duration::from_secs(90), async {
            loop {
                tick.tick().await;
                ensure!(
                    self.process.0.try_wait()?.is_none(),
                    "the process ended before it logged {what}"
                );
                if let Some(found) = find(&fs::read_to_string(&self.log)?) {
                    return Ok(found);
                }
            }
        })
        .await
        .with_context(|| format!("waiting for the process to log {what}"))?
    }

    /// Wait for the first line with `text`, and return it.
    pub(super) async fn says(&mut self, text: &str) -> Result<String> {
        let line = |log: &str| {
            let line = log.lines().find(|line| line.contains(text));
            line.map(str::to_owned)
        };
        self.logged(text, line).await
    }

    pub(super) async fn waiting_for_claim(&mut self) -> Result<()> {
        self.says(HELD).await.map(drop)
    }

    /// Wait until `times` looks have found the claim held, each in a line with
    /// `text`.
    pub(super) async fn looked(&mut self, times: usize, text: &str) -> Result<()> {
        let enough = |log: &str| (looks(log, text) >= times).then_some(());
        self.logged(&format!("{times} looks at {text}"), enough)
            .await
    }

    /// Halt a process that waits for the claim right after one of its looks. No
    /// look is open then. The next one was to come five seconds later, and comes
    /// at once if the process goes on after that.
    pub(super) async fn pause_after_look(&mut self) -> Result<()> {
        let before = looks(&fs::read_to_string(&self.log)?, "");
        self.looked(before + 1, "").await?;
        self.process.signal("STOP")
    }

    pub(super) fn resume(&mut self) -> Result<()> {
        self.process.signal("CONT")
    }

    pub(super) async fn stop(self) -> Result<()> {
        self.process.stop().await.context("draining the listener")
    }

    /// The process answers nobody and has never had the claim. Only the address
    /// of its metrics isn't asked: that one is open from the program's start.
    async fn took_nothing(&self) -> Result<()> {
        for addr in [self.grpc, self.nexus] {
            ensure!(!listens(addr).await, "it listens on {addr}");
        }
        ensure!(
            !fs::read_to_string(&self.log)?.contains(TOOK),
            "it took the claim"
        );
        Ok(())
    }

    /// Stop a 0.9.1 process that still waits for the claim. It has no handler for
    /// the signal before it serves, so the signal itself ends it.
    pub(super) async fn withdrawn(mut self) -> Result<()> {
        self.took_nothing().await?;
        let ended = self.process.terminate().await;
        println!("the waiting process was stopped and ended with {}", ended?);
        self.took_nothing().await
    }

    /// Wait until the process has ended by itself without ever taking anything,
    /// and return what it logged.
    async fn refusal(mut self) -> Result<String> {
        let mut tick = interval(Duration::from_millis(200));
        timeout(Duration::from_secs(120), async {
            loop {
                tick.tick().await;
                self.took_nothing().await?;
                if let Some(status) = self.process.0.try_wait()? {
                    let log = fs::read_to_string(&self.log)?;
                    ensure!(
                        !status.success()
                            && log.contains("tokeirad refuses to start")
                            && !log.contains(TOOK),
                        "expected the previous release to refuse, it ended with {status}"
                    );
                    return Ok(log);
                }
            }
        })
        .await
        .context("waiting for the refusal of 0.9.1")?
    }

    /// Wait until the process has given up its wait for `holder`, whose claim is
    /// marked for this release.
    pub(super) async fn refused(self, holder: &str) -> Result<()> {
        let held = format!("owner {holder}, held until 2200-01-01");
        ensure!(
            self.refusal().await?.contains(&held),
            "expected the previous release to name the holder"
        );
        Ok(())
    }

    /// Wait until the process has refused the store for its schema, which it reads
    /// before it asks for the claim.
    pub(super) async fn refused_schema(self) -> Result<()> {
        let log = self.refusal().await?;
        ensure!(
            log.contains("a later release migrated it") && looks(&log, "") == 0,
            "expected the previous release to refuse the schema"
        );
        Ok(())
    }
}

#[test]
fn masks_cluster_arns_and_bare_ids_in_diagnostics() {
    let id = "abcdefghijklmnopqrstuv1234";
    for partition in ["aws", "aws-cn", "aws-us-gov"] {
        let arn = format!("arn:{partition}:dsql:eu-west-2:123456789012:cluster/{id}");
        assert_eq!(
            mask_log(&format!("cluster={arn} failed")),
            "[redacted] failed"
        );
        assert_eq!(
            mask_log(&format!("cluster={}", &arn[..arn.len() - 4])),
            "[redacted]"
        );
    }
    assert_eq!(
        mask_log(&format!("{id} owner=\"{id}\"")),
        "[redacted] [redacted]"
    );
    assert_eq!(mask_log("code=Internal OC001"), "code=Internal OC001");
}

#[test]
fn masks_database_hosts_url_credentials_and_signatures() {
    let log = "node 127.0.0.1:7101 database=example.dsql.eu-west-2.on.aws:5432\n\
        postgresql://user:pass@db.internal/db\n\
        https://name:p%40ss@service.invalid/path\n\
        https://service.invalid/path?password=hidden\n\
        request?X-Amz-Credential=secret&x-amz-signature=value\n\
        Signature: hidden\n\
        \"signature\": \"hidden\"\n\
        next entry\n";
    let masked = mask_log(log);
    assert!(masked.starts_with("node 127.0.0.1:7101 [redacted]"));
    assert!(masked.ends_with("next entry\n"));
    for sensitive in [
        "example",
        "db.internal",
        "user",
        "pass",
        "name",
        "p%40ss",
        "secret",
        "value",
        "hidden",
    ] {
        assert!(!masked.contains(sensitive));
    }
}

#[test]
fn failures_and_panics_keep_complete_masked_logs_only_when_requested() {
    let dir = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    let output = destination.path().join("logs");
    let log = format!("first private.host\n{}last\n", "line\n".repeat(50));
    for name in ["controller.log", "node.log"] {
        fs::write(dir.path().join(name), &log).unwrap();
    }
    let guard = |passed, output| FailureLogs {
        dir: dir.path(),
        endpoint: "private.host",
        output,
        passed,
    };
    drop(guard(true, Some(output.clone())));
    drop(guard(false, None));
    assert!(!output.exists());
    drop(guard(false, Some(output.clone())));
    let expected = log.replace("private.host", "[redacted]");
    assert_eq!(
        fs::read_to_string(output.join("controller.log")).unwrap(),
        expected
    );
    let panic_output = destination.path().join("panic");
    assert!(
        std::panic::catch_unwind(|| {
            let _logs = guard(false, Some(panic_output.clone()));
            panic!("simulated test failure");
        })
        .is_err()
    );
    assert_eq!(
        fs::read_to_string(panic_output.join("node.log")).unwrap(),
        expected
    );
}
