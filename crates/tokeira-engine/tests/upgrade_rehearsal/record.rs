//! What a run leaves behind in its folder: one recording of JSON lines, the
//! numbers that were answered, and logs that hold no secret.

use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

/// The recording of a run. Every stage appends to the same file.
pub(crate) const RECORDING: &str = "recording.jsonl";
/// The numbered signals that a server answered for.
pub(crate) const ANSWERS: &str = "answers.tsv";
/// Where the programs of a run write.
pub(crate) const LOGS: &str = "logs";

pub(crate) fn stamp(at: OffsetDateTime) -> String {
    at.format(&Rfc3339)
        .expect("a UTC time has an RFC 3339 form")
}

/// Opens a file to add to its end, and makes it if it isn't there.
pub(crate) fn appending(path: &Path) -> Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))
}

/// Appends events of one stage to the recording.
#[derive(Debug)]
pub(crate) struct Recorder {
    stage: String,
    file: Mutex<File>,
}

impl Recorder {
    pub(crate) fn open(dir: &Path, stage: &str) -> Result<Arc<Self>> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        Ok(Arc::new(Self {
            stage: stage.to_owned(),
            file: Mutex::new(appending(&dir.join(RECORDING))?),
        }))
    }

    /// Writes one line. Two stages can run side by side, one in each process:
    /// a line goes out in a single append, so theirs never mix.
    pub(crate) fn note(&self, event: &str, fields: Value) {
        let mut line = json!({
            "at": stamp(OffsetDateTime::now_utc()),
            "stage": self.stage,
            "event": event,
        });
        if let (Some(line), Value::Object(fields)) = (line.as_object_mut(), fields) {
            line.extend(fields);
        }
        self.file
            .lock()
            .expect("no writer panics while it holds the recording")
            .write_all(format!("{line}\n").as_bytes())
            .expect("a run is worth nothing without its recording");
    }
}

/// The signals a server said it had taken, each with its number. A later check
/// looks for each of them in its run's history, once.
#[derive(Debug)]
pub(crate) struct Answers(Mutex<File>);

impl Answers {
    pub(crate) fn open(dir: &Path) -> Result<Arc<Self>> {
        Ok(Arc::new(Self(Mutex::new(appending(&dir.join(ANSWERS))?))))
    }

    /// Call it after the answer and never before: a number that stands here is
    /// one the server has to have.
    pub(crate) fn note(&self, namespace: &str, workflow_id: &str, signal: &str, number: u64) {
        self.0
            .lock()
            .expect("no writer panics while it holds the answers")
            .write_all(format!("{namespace}\t{workflow_id}\t{signal}\t{number}\n").as_bytes())
            .expect("a run is worth nothing without its answers");
    }
}

/// Replaces a file in one step, so that a stage that reads it meanwhile sees
/// the old list or the new one.
pub(crate) fn replace(path: &Path, text: &str) -> Result<()> {
    replace_bytes(path, text.as_bytes())
}

/// [`replace`] for a file that isn't text.
pub(crate) fn replace_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let draft = path.with_extension("draft");
    fs::write(&draft, bytes).with_context(|| format!("write {}", draft.display()))?;
    fs::rename(&draft, path).with_context(|| format!("write {}", path.display()))
}

/// Fails when a program's log holds an AWS key id or a signed address. It
/// names the file and the line, and never what stands there.
pub(crate) fn logs_hold_no_secret(dir: &Path) -> Result<()> {
    let logs = dir.join(LOGS);
    if !logs.is_dir() {
        return Ok(());
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(&logs)? {
        let path: PathBuf = entry?.path();
        let mut reader = BufReader::new(File::open(&path)?);
        let mut line = Vec::new();
        let mut number = 0_u64;
        while reader.read_until(b'\n', &mut line)? > 0 {
            number += 1;
            if holds_secret(&line) {
                found.push(format!("{}:{number}", path.display()));
            }
            line.clear();
        }
    }
    ensure!(
        found.is_empty(),
        "these log lines hold an AWS key id or a signed address; keep the files private: {}",
        found.join(", ")
    );
    Ok(())
}

fn holds_secret(line: &[u8]) -> bool {
    // An access key's id is AKIA or ASIA and 16 capitals or digits. A DSQL
    // token is an address with the parts of an AWS signature in its query.
    line.windows(20).any(|window| {
        (window.starts_with(b"AKIA") || window.starts_with(b"ASIA"))
            && window[4..]
                .iter()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    }) || line.windows(6).any(|window| window == b"X-Amz-")
}

#[test]
fn a_secret_in_a_log_is_found() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join(LOGS))?;
    let log = dir.path().join(LOGS).join("node.log");
    fs::write(&log, "INFO serving\nINFO AKIA is a prefix\n")?;
    logs_hold_no_secret(dir.path())?;

    // Put together here, so that no search of the source finds a key's id.
    let id = format!("{}{}", "AKIA", "EXAMPLE0EXAMPLE0");
    fs::write(&log, format!("INFO serving\nINFO loaded {id} \n"))?;
    let error = logs_hold_no_secret(dir.path()).expect_err("the id is there");
    assert!(error.to_string().contains("node.log:2"), "{error}");
    assert!(!error.to_string().contains(&id), "the id is repeated");
    Ok(())
}
