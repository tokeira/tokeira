//! nginx in front of a run's nodes, with the nodes that say they are ready.
//!
//! Clients keep one connection for hours. A balancer that spreads connections
//! would leave each client with one node, so this one speaks gRPC and spreads
//! single calls. It never sends a call to a second node by itself: the client
//! sees each refusal, and counts it.

use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde_json::json;
use tokio::{
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};

use crate::{
    programs::Program,
    record::{Recorder, replace},
    wait::until,
    watch::{Listed, get, listed},
};

/// The balancer's address, for the stages that send traffic.
pub(crate) const BALANCER: &str = "balancer.txt";
/// The time from one look at the nodes to the next.
const EVERY: Duration = Duration::from_secs(1);

/// nginx's configuration for these nodes. Every path is inside `folder`, so
/// that it runs as any user and touches no other nginx of the machine.
pub(crate) fn configuration(folder: &Path, listen: SocketAddr, nodes: &[SocketAddr]) -> String {
    let folder = folder.display();
    let servers = nodes.iter().fold(String::new(), |mut servers, node| {
        // Never set aside after failures: only its readiness takes it off.
        let _ = writeln!(servers, "        server {node} max_fails=0;");
        servers
    });
    // A client's connection carries its waiting polls beside its calls, and
    // nginx opens one connection to a node for each call at a time.
    // A worker's poll lasts 60 seconds, so 75 let it end by itself.
    // `listen … http2` is the form that every version reads. From 1.25.1 on
    // nginx prefers another one, which older versions refuse, and warns.
    format!(
        r#"daemon off;
pid {folder}/nginx.pid;
error_log {folder}/error.log warn;
worker_processes 2;
events {{
    worker_connections 8192;
}}
http {{
    access_log off;
    client_body_temp_path {folder}/body;
    proxy_temp_path {folder}/proxy;
    fastcgi_temp_path {folder}/fastcgi;
    uwsgi_temp_path {folder}/uwsgi;
    scgi_temp_path {folder}/scgi;
    client_max_body_size 0;
    keepalive_requests 1000000;
    http2_max_concurrent_streams 2048;
    upstream nodes {{
{servers}        keepalive 256;
    }}
    server {{
        listen {listen} http2;
        location / {{
            grpc_pass grpc://nodes;
            grpc_connect_timeout 2s;
            grpc_read_timeout 75s;
            grpc_send_timeout 75s;
            grpc_next_upstream off;
        }}
    }}
}}
"#
    )
}

/// The nodes of the list that say they are ready. Controllers take no calls,
/// and neither does a program that waits for its turn.
pub(crate) async fn ready(programs: Vec<Listed>) -> Result<BTreeSet<SocketAddr>> {
    let mut asking = JoinSet::new();
    for program in programs {
        if program.name.starts_with("controller") {
            continue;
        }
        asking.spawn(async move {
            let answer = get(program.metrics, "/readyz").await;
            (program.grpc, matches!(answer, Ok((200, _))))
        });
    }
    let mut ready = BTreeSet::new();
    while let Some(asked) = asking.join_next().await {
        let (node, is_ready) = asked.context("a question to a node panicked")?;
        if is_ready {
            ready.insert(node);
        }
    }
    Ok(ready)
}

/// nginx as it runs for a run. It ends when this value goes.
#[derive(Debug)]
struct Nginx {
    binary: PathBuf,
    folder: PathBuf,
    listen: SocketAddr,
    program: Program,
}

impl Nginx {
    fn file(folder: &Path) -> PathBuf {
        folder.join("nginx.conf")
    }

    async fn start(
        binary: &Path,
        run: &Path,
        recorder: &Arc<Recorder>,
        nodes: &BTreeSet<SocketAddr>,
    ) -> Result<Self> {
        let folder = run.canonicalize()?.join("nginx");
        fs::create_dir_all(&folder).with_context(|| format!("make {}", folder.display()))?;
        let listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        write(&folder, listen, nodes)?;
        let args = vec![
            "-p".into(),
            folder.clone().into(),
            "-c".into(),
            Self::file(&folder).into(),
        ];
        let program = Program::start(run, recorder, "nginx", binary, args, false)?;
        program.listening(listen, Duration::from_secs(10)).await?;
        Ok(Self {
            binary: binary.to_owned(),
            folder,
            listen,
            program,
        })
    }

    /// Puts another list into use. nginx reads it beside the old one, and
    /// calls under way end where they are.
    fn reload(&self, nodes: &BTreeSet<SocketAddr>) -> Result<()> {
        write(&self.folder, self.listen, nodes)?;
        let told = Command::new(&self.binary)
            .arg("-p")
            .arg(&self.folder)
            .arg("-c")
            .arg(Self::file(&self.folder))
            .args(["-s", "reload"])
            .output()?;
        ensure!(
            told.status.success(),
            "nginx doesn't take its new list: {}",
            String::from_utf8_lossy(&told.stderr)
        );
        Ok(())
    }
}

fn write(folder: &Path, listen: SocketAddr, nodes: &BTreeSet<SocketAddr>) -> Result<()> {
    let nodes: Vec<_> = nodes.iter().copied().collect();
    replace(&Nginx::file(folder), &configuration(folder, listen, &nodes))
}

/// Runs nginx until this future is dropped, and keeps its list at the nodes
/// that are ready. While none is, the last list stays: nginx refuses an empty
/// one, and a client should then see what the nodes themselves say.
pub(crate) async fn balance(run: &Path, recorder: &Arc<Recorder>, binary: &Path) -> Result<()> {
    let nodes = async || ready(listed(run)?).await;
    let mut last = until(
        Duration::from_secs(1_200),
        EVERY,
        "a ready node",
        || async {
            let ready = nodes().await?;
            Ok(if ready.is_empty() {
                Err("none".to_owned())
            } else {
                Ok(ready)
            })
        },
    )
    .await?;
    let nginx = Nginx::start(binary, run, recorder, &last).await?;
    let note = |nodes: &BTreeSet<SocketAddr>| {
        let nodes: Vec<_> = nodes.iter().map(ToString::to_string).collect();
        recorder.note("balanced", json!({ "nodes": nodes }));
    };
    note(&last);
    replace(&run.join(BALANCER), &format!("{}\n", nginx.listen))?;
    let mut tick = interval(EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        ensure!(nginx.program.pid().is_some(), "nginx ended by itself");
        let ready = nodes().await?;
        if ready != last && !ready.is_empty() {
            nginx.reload(&ready)?;
            note(&ready);
            last = ready;
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::TcpListener,
    };

    use super::*;

    #[test]
    fn a_balancer_never_tries_a_second_node() -> Result<()> {
        let (one, two) = ("127.0.0.1:7233".parse()?, "127.0.0.1:7234".parse()?);
        let text = configuration(
            Path::new("/run/nginx"),
            "127.0.0.1:9000".parse()?,
            &[one, two],
        );
        for line in [
            "server 127.0.0.1:7233 max_fails=0;",
            "server 127.0.0.1:7234 max_fails=0;",
            "listen 127.0.0.1:9000 http2;",
            "grpc_next_upstream off;",
            "grpc_read_timeout 75s;",
        ] {
            assert_eq!(text.matches(line).count(), 1, "{line} in {text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_a_ready_node_is_balanced_to() -> Result<()> {
        let mut programs = Vec::new();
        let mut doors = JoinSet::new();
        for (place, (name, status)) in [
            ("controller-0-current", 200),
            ("node-1-current", 200),
            ("node-2-current", 503),
        ]
        .into_iter()
        .enumerate()
        {
            let door = TcpListener::bind("127.0.0.1:0").await?;
            programs.push(Listed {
                name: name.to_owned(),
                grpc: SocketAddr::from(([127, 0, 0, 1], 7_000 + u16::try_from(place)?)),
                metrics: door.local_addr()?,
            });
            doors.spawn(async move {
                let (mut socket, _) = door.accept().await.expect("the test asks");
                let mut request = [0; 512];
                let _ = socket.read(&mut request).await;
                let answer = format!("HTTP/1.0 {status} -\r\n\r\n{{}}");
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
        let ready = ready(programs).await?;
        assert_eq!(ready, BTreeSet::from(["127.0.0.1:7001".parse()?]));
        Ok(())
    }
}
