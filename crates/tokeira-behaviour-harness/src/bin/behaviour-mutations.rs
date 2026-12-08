//! Local comparison sensitivity campaigns, isolated from the caller's build target.
//!
//! The complete inventory fixes repeated-edit identities before sharding. Source
//! snapshots and completed-shard manifests let import remain conservative after
//! interruption, while the disk floor bounds concurrent copied builds.

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokeira_behaviour_harness::ledger::{Ledger, check_profile_filter, mutation::MutationEvidence};

const FLOOR: u64 = 12 * 1024 * 1024 * 1024;
const EVIDENCE: &str = "crates/tokeira-behaviour-harness/mutation-evidence.json";
const COMPARISONS: &str = "crates/tokeira-behaviour-harness/decision-evidence.json";
const CONFIG: &str = "crates/tokeira-behaviour-harness/mutants.toml";

#[derive(Debug)]
struct Options {
    output: PathBuf,
    shards: usize,
    jobs: usize,
    list_only: bool,
}

impl Options {
    fn parse() -> Result<Option<Self>> {
        let mut args = env::args_os().skip(1);
        let Some(output) = args.next() else {
            bail!("expected output directory; use --help for usage");
        };
        if output == "--help" || output == "-h" {
            writeln!(
                io::stdout(),
                "behaviour-mutations OUTPUT [--jobs N] [--shards N] [--list-only]\n\nOUTPUT must be a new directory outside the repository. Defaults: one job, 16 sequential slice shards. Requires cargo-mutants 27.1.0, nextest and df."
            )?;
            return Ok(None);
        }
        let mut options = Self {
            output: output.into(),
            shards: 16,
            jobs: 1,
            list_only: false,
        };
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--list-only") => options.list_only = true,
                Some(flag @ ("--jobs" | "--shards")) => {
                    let value = args.next().context("missing numeric option value")?;
                    let value: usize = value.to_str().context("option is not UTF-8")?.parse()?;
                    ensure!(value > 0, "{flag} must be positive");
                    if flag == "--jobs" {
                        options.jobs = value;
                    } else {
                        options.shards = value;
                    }
                }
                _ => bail!("unknown option {arg:?}"),
            }
        }
        Ok(Some(options))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Position {
    line: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Span {
    start: Position,
    end: Position,
}

#[derive(Debug, Deserialize, Serialize)]
struct Function {
    function_name: String,
    span: Span,
}

#[derive(Debug, Deserialize, Serialize)]
struct Mutant {
    file: String,
    function: Option<Function>,
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    fs::write(path, format!("{}\n", serde_json::to_string_pretty(value)?))
        .with_context(|| format!("write {}", path.display()))
}

fn read(path: &Path) -> Result<String> {
    fs::read_to_string(path).with_context(|| format!("read {}", path.display()))
}

fn escaped(value: &str) -> String {
    let mut result = String::new();
    for character in value.chars() {
        if ".+*?()|[]{}^$\\#&-~".contains(character) {
            result.push('\\');
        }
        result.push(character);
    }
    result
}

fn command(root: &Path, args: &[String]) -> Command {
    let mut command = Command::new("cargo");
    command.current_dir(root).args(args);
    // A relative target resolves inside EACH copied tree; inheriting the
    // absolute caller target would mix unrelated mutants and serialize builds.
    command
        .env("CARGO_TARGET_DIR", "target")
        .env("CARGO_NET_OFFLINE", "true");
    command
}

fn list(root: &Path, args: &[String], output: &Path, name: &str) -> Result<Vec<Mutant>> {
    let mut args = args.to_vec();
    args.extend(["--list".into(), "--json".into()]);
    write_json(&output.join(format!("{name}-command.json")), &args)?;
    let status = command(root, &args)
        .stdout(fs::File::create(output.join(format!("{name}.json")))?)
        .stderr(fs::File::create(output.join(format!("{name}.log")))?)
        .status()?;
    ensure!(status.success(), "{name} listing failed; see its log");
    Ok(serde_json::from_str(&read(
        &output.join(format!("{name}.json")),
    )?)?)
}

fn scope_diff(
    candidates: &[Mutant],
    wanted: &BTreeSet<(String, String)>,
    sources: &BTreeMap<String, String>,
) -> Result<String> {
    let spans: BTreeMap<_, _> = candidates
        .iter()
        .filter_map(|m| {
            m.function.as_ref().and_then(|f| {
                let key = (m.file.clone(), f.function_name.clone());
                wanted.contains(&key).then_some((key, &f.span))
            })
        })
        .collect();
    ensure!(
        spans.keys().cloned().collect::<BTreeSet<_>>() == *wanted,
        "scope functions absent from candidate inventory"
    );
    let mut spans: Vec<_> = spans.into_iter().collect();
    spans.sort_by_key(|((file, _), span)| (file.clone(), span.start.line));
    let mut diff = String::new();
    let mut previous_file = None;
    for ((file, _), span) in spans {
        let source = sources.get(&file).context("scope source missing")?;
        let lines: Vec<_> = source.lines().collect();
        ensure!(
            span.start.line > 0 && span.end.line >= span.start.line && span.end.line <= lines.len(),
            "invalid function span in {file}"
        );
        let lines = &lines[span.start.line - 1..span.end.line];
        // One file header with ordered hunks is essential: repeated headers
        // cause the range filter to keep only the last function in that file.
        if previous_file.as_ref() != Some(&file) {
            diff.push_str(&format!("--- a/{file}\n+++ b/{file}\n"));
            previous_file = Some(file);
        }
        diff.push_str(&format!(
            "@@ -{},{} +{},{} @@\n",
            span.start.line,
            lines.len(),
            span.start.line,
            lines.len()
        ));
        for prefix in ['-', '+'] {
            for line in lines {
                diff.push_str(&format!("{prefix}{line}\n"));
            }
        }
    }
    Ok(diff)
}

fn validate_inventory(inventory: &[Mutant], wanted: &BTreeSet<(String, String)>) -> Result<()> {
    ensure!(
        !inventory.is_empty() && inventory.len() <= 250,
        "scope contains {} mutants; expected 1..250",
        inventory.len()
    );
    let mut actual = BTreeSet::new();
    for m in inventory {
        let function = m
            .function
            .as_ref()
            .context("inventory contains a non-function mutation")?;
        let key = (m.file.clone(), function.function_name.clone());
        ensure!(wanted.contains(&key), "out-of-scope mutant: {key:?}");
        actual.insert(key);
    }
    ensure!(
        actual == *wanted,
        "filtered inventory omitted a scope function"
    );
    Ok(())
}

fn free_disk(path: &Path) -> Result<u64> {
    let output = Command::new("df")
        .arg("-Pk")
        .arg(path)
        .env("LC_ALL", "C")
        .output()?;
    ensure!(
        output.status.success(),
        "df failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout)?;
    let available = text
        .lines()
        .last()
        .context("df returned no rows")?
        .split_whitespace()
        .nth(3)
        .context("df omitted available blocks")?;
    available
        .parse::<u64>()?
        .checked_mul(1024)
        .context("df size overflow")
}

fn unchanged(
    root: &Path,
    sources: &BTreeMap<String, String>,
    comparisons: &str,
    profile: &str,
) -> Result<()> {
    for (file, source) in sources {
        ensure!(
            read(&root.join(file))? == *source,
            "mutation source changed: {file}; start a new campaign"
        );
    }
    ensure!(
        read(&root.join(COMPARISONS))? == comparisons
            && read(&root.join(".config/nextest.toml"))? == profile,
        "comparison evidence or profile changed during campaign"
    );
    Ok(())
}

fn main() -> Result<()> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crate directory")
        .parent()
        .expect("workspace directory")
        .canonicalize()?;
    let requested = env::current_dir()?.join(&options.output);
    ensure!(
        !requested.exists(),
        "output already exists; choose a new directory"
    );
    let parent = requested
        .parent()
        .context("output needs a parent")?
        .canonicalize()
        .context("output parent must exist")?;
    let output = parent.join(
        requested
            .file_name()
            .context("output needs a directory name")?,
    );
    ensure!(
        !output.starts_with(&root),
        "output must be outside the repository"
    );
    fs::create_dir(&output)?;
    let evidence = MutationEvidence::from_json(&read(&root.join(EVIDENCE))?)?;
    let comparisons = read(&root.join(COMPARISONS))?;
    let profile = read(&root.join(".config/nextest.toml"))?;
    check_profile_filter(&Ledger::from_json(&comparisons)?, &profile)?;
    let wanted: BTreeSet<_> = evidence
        .areas
        .iter()
        .flat_map(|a| &a.functions)
        .map(|f| (f.file.clone(), f.function.clone()))
        .collect();
    let files: BTreeSet<_> = wanted.iter().map(|(file, _)| file.clone()).collect();
    let packages: BTreeSet<_> = files
        .iter()
        .map(|file| file.split('/').nth(1).context("scope file has no package"))
        .collect::<Result<_>>()?;
    let sources: BTreeMap<_, _> = files
        .iter()
        .map(|file| Ok((file.clone(), read(&root.join(file))?)))
        .collect::<Result<_>>()?;
    let mut args: Vec<String> = ["mutants", "--config", CONFIG]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for package in packages {
        args.extend(["--package".into(), package.into()]);
    }
    for file in &files {
        args.extend(["--file".into(), file.clone()]);
    }
    let expressions: Vec<_> = wanted
        .iter()
        .map(|(file, function)| {
            format!(
                r"{}:\d+:\d+: (?:replace {}(?: ->| with).*|.* in {})$",
                escaped(file),
                escaped(function),
                escaped(function)
            )
        })
        .collect();
    args.extend(["--re".into(), expressions.join("|")]);
    let version = Command::new("cargo")
        .args(["mutants", "--version"])
        .output()?;
    ensure!(
        version.status.success(),
        "cargo-mutants version command failed"
    );
    let version = String::from_utf8(version.stdout)?.trim().to_owned();
    ensure!(
        version == "cargo-mutants 27.1.0",
        "unsupported version: {version}"
    );
    let candidates = list(&root, &args, &output, "candidates")?;
    let diff = output.join("scope.diff");
    // In 27.1.0, name filtering alone admits unrelated struct-field deletions.
    // Intersect it with complete function ranges, then verify exact membership.
    fs::write(&diff, scope_diff(&candidates, &wanted, &sources)?)?;
    args.extend([
        "--in-diff".into(),
        diff.to_str().context("output must be UTF-8")?.into(),
    ]);
    let inventory = list(&root, &args, &output, "inventory")?;
    validate_inventory(&inventory, &wanted)?;
    unchanged(&root, &sources, &comparisons, &profile)?;
    writeln!(
        io::stdout(),
        "{} mutants in {} functions",
        inventory.len(),
        wanted.len()
    )?;
    if options.list_only {
        return Ok(());
    }
    let mut manifest = json!({"version":1,"cargo_mutants":version,"sources":sources,"comparisons":serde_json::from_str::<Value>(&comparisons)?,"nextest_config":profile,"outcomes":[]});
    write_json(&output.join("run.json"), &manifest)?;
    let mut measurements = Vec::new();
    for shard in 0..options.shards {
        unchanged(&root, &sources, &comparisons, &profile)?;
        let free = free_disk(&output)?.min(free_disk(&env::temp_dir())?);
        ensure!(
            free >= FLOOR,
            "less than 12 GiB free; stopped before shard {shard}"
        );
        let part = output.join(format!("shard-{shard}"));
        fs::create_dir(&part)?;
        let mut shard_args = args.clone();
        shard_args.extend([
            "--jobs".into(),
            options.jobs.to_string(),
            "--shard".into(),
            format!("{shard}/{}", options.shards),
            "--output".into(),
            part.to_str().context("output must be UTF-8")?.into(),
        ]);
        let mut recorded = vec!["cargo".to_owned()];
        recorded.extend(shard_args.clone());
        write_json(&part.join("command.json"), &recorded)?;
        let log = fs::File::create(part.join("command.log"))?;
        let start = Instant::now();
        let mut child = command(&root, &shard_args)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        let mut minimum_free = free;
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            minimum_free = minimum_free.min(free_disk(&output)?.min(free_disk(&env::temp_dir())?));
            if minimum_free < FLOOR {
                child.kill()?;
                child.wait()?;
                bail!("free disk fell below 12 GiB; interrupted shard is not imported");
            }
            thread::sleep(Duration::from_secs(1));
        };
        measurements.push(json!({"shard":shard,"seconds":start.elapsed().as_secs_f64(),"jobs":options.jobs,"free_before":free,"minimum_free":minimum_free,"exit_code":status.code()}));
        write_json(&output.join("measurements.json"), &measurements)?;
        // Survivors and timeouts are completed observations. Infrastructure or
        // baseline failures must not admit an incomplete shard into the manifest.
        ensure!(
            matches!(status.code(), Some(0 | 2 | 3)),
            "shard {shard} stopped: {status}; see {}",
            part.join("command.log").display()
        );
        unchanged(&root, &sources, &comparisons, &profile)?;
        manifest["outcomes"]
            .as_array_mut()
            .expect("manifest outcomes array")
            .push(json!(format!("shard-{shard}/mutants.out/outcomes.json")));
        write_json(&output.join("run.json"), &manifest)?;
        writeln!(
            io::stdout(),
            "Completed shard {shard}/{}: {status}",
            options.shards
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_share_a_file_header_and_follow_source_order() {
        let candidates: Vec<Mutant> = serde_json::from_value(json!([
            {"file":"f.rs","function":{"function_name":"b","span":{"start":{"line":2},"end":{"line":2}}}},
            {"file":"f.rs","function":{"function_name":"a","span":{"start":{"line":1},"end":{"line":1}}}}
        ])).unwrap();
        let wanted = BTreeSet::from([("f.rs".into(), "a".into()), ("f.rs".into(), "b".into())]);
        let sources = BTreeMap::from([("f.rs".into(), "fn a() {}\nfn b() {}\n".into())]);
        let diff = scope_diff(&candidates, &wanted, &sources).unwrap();
        assert_eq!(diff.matches("--- a/f.rs").count(), 1);
        assert!(diff.find("@@ -1,1").unwrap() < diff.find("@@ -2,1").unwrap());
        validate_inventory(&candidates, &wanted).unwrap();
        assert!(validate_inventory(&candidates[..1], &wanted).is_err());
        assert!(
            validate_inventory(&candidates, &BTreeSet::from([("f.rs".into(), "a".into())]))
                .is_err()
        );
    }
}
