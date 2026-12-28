//! A server that is stopped while it starts must also end as a process.
#![cfg(unix)]

use std::{
    fs::OpenOptions,
    io::Read as _,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use tokeira_config::{SnapshotPolicyConfig, TokeiraConfig};

/// Well above the five seconds that the process gives to what is left.
const LIMIT: Duration = Duration::from_secs(30);

/// Killed if the test ends first.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(program: &str, arguments: [&str; 2]) {
    let status = Command::new(program).args(arguments).status();
    assert!(status.expect(program).success(), "{program}");
}

/// A named pipe stands for a snapshot on a disk that hangs. Its reader waits
/// until the writer closes it, and the test keeps the writer open.
#[test]
fn a_stopped_start_ends_although_its_snapshot_is_still_being_read() {
    let name = format!("tokeirad-stopped-start-{}", std::process::id());
    let directory = std::env::temp_dir().join(name);
    std::fs::create_dir(&directory).expect("a new directory");
    let snapshot = directory.join("snapshot");
    run("mkfifo", ["-m600", &snapshot.display().to_string()]);

    let mut config = TokeiraConfig::default();
    config.infrastructure.network.grpc_addr = "127.0.0.1:0".to_owned();
    config.infrastructure.network.metrics_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_owned();
    config.policy.snapshot = Some(SnapshotPolicyConfig {
        location: snapshot.clone(),
        interval_ms: 3_600_000,
    });
    let path = directory.join("tokeirad.toml");
    std::fs::write(&path, config.to_toml().expect("a valid configuration")).expect("it is written");

    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_tokeirad"))
            .arg("--config")
            .arg(&path)
            .stdout(Stdio::piped())
            .spawn()
            .expect("the server starts"),
    );
    // Its output ends when the process does.
    let mut output = server.0.stdout.take().expect("its output");
    let (ended_tx, ended) = mpsc::channel();
    thread::spawn(move || {
        let mut log = Vec::new();
        let read = output.read_to_end(&mut log);
        ended_tx.send(read.map(|_| String::from_utf8_lossy(&log).into_owned()))
    });
    // The pipe opens once the other end does, so the start is reading it.
    let (opened_tx, opened) = mpsc::channel();
    thread::spawn(move || opened_tx.send(OpenOptions::new().write(true).open(snapshot)));
    let writer = opened
        .recv_timeout(LIMIT)
        .expect("the start reads its snapshot")
        .expect("the pipe opens");

    run("kill", ["-TERM", &server.0.id().to_string()]);
    let log = ended
        .recv_timeout(LIMIT)
        .expect("the process ends while the snapshot is being read")
        .expect("its output reads");
    let status = server.0.wait().expect("its status");
    assert!(status.success(), "a stop is no failure: {status}\n{log}");
    drop(writer);
    std::fs::remove_dir_all(&directory).expect("the directory is removed");
}
