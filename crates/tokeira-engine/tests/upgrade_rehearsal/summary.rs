//! Makes tables from a run's recording, for the report of the run.
//!
//! The tables come from the recording alone, so they can be made again later
//! from the one file that is kept, and a test can freeze both.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs::{self, File},
    io::{BufRead as _, BufReader},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use serde::Deserialize as _;
use serde_json::{Map, Value, json};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    compare::unhealed,
    excused::{Kind, Tally},
    grow,
    record::{LOGS, RECORDING, Recorder},
    store::Healing,
    texts,
};

/// The tables of a run.
pub(crate) const SUMMARY: &str = "summary.md";

/// The lines of a recording, in the order in which they were written.
pub(crate) fn events(folder: &Path) -> Result<Vec<Value>> {
    let path = folder.join(RECORDING);
    let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    lines(&text)
}

fn lines(text: &str) -> Result<Vec<Value>> {
    text.lines()
        .enumerate()
        .map(|(number, line)| {
            serde_json::from_str(line)
                .with_context(|| format!("line {} of the recording", number + 1))
        })
        .collect()
}

/// Copies the lines that say something of an upgrade from the programs' logs
/// into the recording: the parts of a lone process's silence, and what any
/// program says of the move, of the end and of the pass after it. A line that
/// was copied before is left out, so the summary can be made as often as
/// wanted.
pub(crate) fn take_lines(folder: &Path, recorder: &Recorder) -> Result<()> {
    let logs = folder.join(LOGS);
    if !logs.is_dir() {
        return Ok(());
    }
    let taken: BTreeSet<_> = events(folder)?
        .iter()
        .filter(|event| event["event"] == "parts" || event["event"] == "upgrade_said")
        .map(|event| (event["log"].to_string(), event["line"].as_u64()))
        .collect();
    let mut paths = fs::read_dir(&logs)?
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<Vec<_>>>()?;
    paths.sort();
    for path in paths {
        let log = path
            .file_stem()
            .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
        for (number, line) in BufReader::new(File::open(&path)?).split(b'\n').enumerate() {
            let line = line?;
            let line = String::from_utf8_lossy(&line);
            let number = number as u64 + 1;
            if taken.contains(&(json!(log).to_string(), Some(number))) {
                continue;
            }
            let found = parts(&line).map(|parts| ("parts", parts));
            let found = found.or_else(|| Some(("upgrade_said", said(&line)?)));
            if let Some((event, mut fields)) = found {
                fields.insert("log".to_owned(), json!(log));
                fields.insert("line".to_owned(), json!(number));
                recorder.note(event, fields.into());
            }
        }
    }
    Ok(())
}

/// What a program says of an upgrade in a log line, or `None` for any other
/// line. A log is text (`<time> <level> <origin>: <message> <fields>`) or
/// JSON.
fn said(line: &str) -> Option<Map<String, Value>> {
    // One origin can begin with the whole of another, so its end counts too.
    let (before, after) = texts::UPGRADE_LOGS
        .iter()
        .filter_map(|origin| line.split_once(origin))
        .find(|(_, after)| after.starts_with([':', '"']) && !after.starts_with("::"))?;
    let (at, level, said) = match serde_json::from_str::<Value>(line) {
        Ok(line) => {
            let mut said = text(&line["fields"]["message"]);
            for (name, value) in line["fields"].as_object()? {
                if name != "message" {
                    said.push_str(&format!(" {name}={}", text(value)));
                }
            }
            (text(&line["timestamp"]), text(&line["level"]), said)
        }
        Err(_) => {
            // The IDs of a trace can stand before the time.
            let time = |word: &&str| OffsetDateTime::parse(word, &Rfc3339).is_ok();
            let mut words = before.split_whitespace().skip_while(|word| !time(word));
            let mut word = || words.next().unwrap_or("-").to_owned();
            (word(), word(), after.strip_prefix(": ")?.to_owned())
        }
    };
    // This one belongs to every upgrade, and nothing is wrong when it comes.
    let warning = level == "WARN" && !said.starts_with(texts::RECORDING);
    Some(Map::from_iter([
        // The line itself is written when the summary is made.
        ("said_at".to_owned(), json!(at)),
        ("warning".to_owned(), json!(warning)),
        ("text".to_owned(), json!(said)),
    ]))
}

/// The parts that a log line names, or `None` for any other line. A log is
/// text (`claim_wait_ms=250`) or JSON (`"claim_wait_ms":250`).
fn parts(line: &str) -> Option<Map<String, Value>> {
    let part = |name: &str| {
        let rest = &line[line.find(name)? + name.len()..];
        let rest = rest
            .strip_prefix('=')
            .or_else(|| rest.strip_prefix("\":"))?;
        let end = rest
            .find(|letter: char| !letter.is_ascii_digit())
            .unwrap_or(rest.len());
        rest[..end].parse::<u64>().ok()
    };
    // A part that the release doesn't know stays empty, and so does the time to a
    // shard that didn't answer.
    let found = texts::PARTS.map(|name| (name.to_owned(), json!(part(name))));
    let some = found.iter().filter(|(_, part)| !part.is_null()).count() > 1;
    some.then(|| Map::from_iter(found))
}

/// The value within which `share` of the sorted values lie.
fn within(sorted: &[u64], share: usize) -> u64 {
    let rank = (sorted.len() * share).div_ceil(100).max(1);
    sorted.get(rank - 1).copied().unwrap_or_default()
}

fn text(value: &Value) -> String {
    match value {
        Value::Null => "-".to_owned(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// A Markdown table, or a line that says that there is nothing to show.
fn table(out: &mut String, title: &str, columns: &[&str], rows: &[Vec<String>]) {
    let _ = write!(out, "\n## {title}\n\n");
    if rows.is_empty() {
        out.push_str("None.\n");
        return;
    }
    let _ = writeln!(out, "| {} |", columns.join(" | "));
    let _ = writeln!(out, "|{}", "---|".repeat(columns.len()));
    for row in rows {
        // A status can hold the sign that divides the columns.
        let cells: Vec<_> = row.iter().map(|cell| cell.replace('|', "\\|")).collect();
        let _ = writeln!(out, "| {} |", cells.join(" | "));
    }
}

/// The tables of a recording.
pub(crate) fn summary(events: &[Value]) -> Result<String> {
    let first = events.first().context("the recording is empty")?;
    let last = events.last().context("the recording is empty")?;
    let mut out = format!(
        "# Summary\n\nFrom {} to {}, {} lines.\n",
        text(&first["at"]),
        text(&last["at"]),
        events.len()
    );
    let of = |name: &'static str| events.iter().filter(move |event| event["event"] == name);
    // First, because each table after it is only as good as what stands here.
    let title = "What went wrong, and what nobody saw";
    alike(
        &mut out,
        title,
        &[("What", "what")],
        troubles(events).iter(),
    );
    loads(&mut out, of("loaded"));
    silence(&mut out, of("probed"));
    gaps(&mut out, of("gap"));
    moves(&mut out, of("row"))?;
    progress(&mut out, of("upgrade"));
    announced(&mut out, of("upgrade_said"));
    let rows: Vec<_> = of("parts")
        .map(|event| {
            std::iter::once("log")
                .chain(texts::PARTS)
                .map(|name| text(&event[name]))
                .collect()
        })
        .collect();
    let columns: Vec<_> = std::iter::once("Program").chain(texts::PARTS).collect();
    table(
        &mut out,
        "Parts of a lone process's silence",
        &columns,
        &rows,
    );
    preparation(&mut out, of("row"));
    let failed = [("Stage", "stage"), ("Call", "rpc"), ("Status", "status")];
    let title = "Calls that failed for good";
    alike(&mut out, title, &failed, of("call_failed"));
    let failed = [("Probe", "name"), ("Node", "node"), ("Status", "status")];
    let title = "Signals of a probe that would have failed for good";
    alike(&mut out, title, &failed, of("probe_failed"));
    conflicts(&mut out, events);
    calls(&mut out, events);
    connections(&mut out, events);
    programs(&mut out, events);
    differences(&mut out, of("compared"));
    Ok(out)
}

/// The stages without which a table of the summary is empty, or says nothing
/// of the whole run.
const LOOKING: [&str; 5] = ["watch", "probe", "load", "finish", "compare"];

/// Everything that makes the other tables say less than they seem to: what
/// failed, what broke off, and which stages never ran. The error texts are left
/// out, because one can hold the database's address.
fn troubles(events: &[Value]) -> Vec<Value> {
    let mut found = Vec::new();
    let mut note = |what: String, at: &Value| found.push(json!({ "what": what, "at": at }));
    let mut running = BTreeMap::<String, i64>::new();
    for event in events {
        let stage = text(&event["stage"]);
        let what = match event["event"].as_str().unwrap_or_default() {
            "stage_started" => {
                *running.entry(stage).or_default() += 1;
                continue;
            }
            "stage_ended" => {
                *running.entry(stage.clone()).or_default() -= 1;
                if event["error"].is_null() {
                    continue;
                }
                format!("the stage {stage} failed")
            }
            "store_unreadable" => "a look at the store failed".to_owned(),
            "no_program_listed" => "the watch found no program to look at".to_owned(),
            "nodes_unreadable" => format!("{stage} couldn't read the list of nodes"),
            "node_unreachable" => format!("{stage} left out a node that took no connection"),
            "task_failed" => "a worker's task failed".to_owned(),
            "order_carried_out" if event["done"] != true => {
                format!("order {} couldn't be carried out", text(&event["number"]))
            }
            "program_not_started" => {
                format!("{} couldn't be started again", text(&event["program"]))
            }
            "program_unreadable" => {
                format!("nobody could tell whether {} ran", text(&event["program"]))
            }
            "probed" if event["taken"].as_u64() == Some(0) => {
                "a shard took no signal of a probe".to_owned()
            }
            "upgrade_said" => {
                if event["warning"] == true {
                    let what = format!("{} warned about the upgrade", text(&event["log"]));
                    note(what, &event["said_at"]);
                }
                continue;
            }
            "finished" => {
                if !event["late"].is_null() {
                    let what = "runs of the fill were still open when `finish` gave up";
                    note(what.to_owned(), &event["at"]);
                }
                for _ in event["untold"].as_array().into_iter().flatten() {
                    note("`finish` couldn't end a run".to_owned(), &event["at"]);
                }
                continue;
            }
            "healing" => match Healing::deserialize(&event["found"]) {
                Err(_) => "nobody could look at the damaged run".to_owned(),
                Ok(found) => match (unhealed(&found), found.unresolved) {
                    (Some(wrong), _) => format!("the damaged run: {wrong}"),
                    (None, Some(_)) => "the damaged run is listed as unresolved".to_owned(),
                    (None, None) => continue,
                },
            },
            _ => continue,
        };
        note(what, &event["at"]);
    }
    for (begun, ended, what) in [
        ("load", "loaded", "load"),
        ("probe_started", "probe_ended", "probe"),
    ] {
        for name in names(events, begun).difference(&names(events, ended)) {
            note(format!("the {what} {name} broke off"), &Value::Null);
        }
    }
    // These two are still running when they ask. The second is a whole test,
    // which does the work of the other stages itself.
    running.remove("summary");
    let whole = running.remove(grow::STAGE).is_some();
    for stage in LOOKING {
        if !whole && !running.contains_key(stage) {
            note(format!("the stage {stage} didn't run"), &Value::Null);
        }
    }
    for (stage, _) in running.iter().filter(|(_, count)| **count > 0) {
        note(format!("the stage {stage} hasn't ended"), &Value::Null);
    }
    found
}

/// The names in all events of one kind.
pub(crate) fn names<'a>(events: &'a [Value], kind: &str) -> BTreeSet<&'a str> {
    events
        .iter()
        .filter(|event| event["event"] == kind)
        .filter_map(|event| event["name"].as_str())
        .collect()
}

/// What each load came to. Whether its open runs completed later stands in the
/// comparison.
fn loads<'a>(out: &mut String, loaded: impl Iterator<Item = &'a Value>) {
    let parts = [
        "name",
        "rate",
        "started",
        "signalled",
        "failed",
        "unsent",
        "open",
    ];
    let rows: Vec<_> = loaded
        .map(|load| parts.map(|part| text(&load[part])).to_vec())
        .collect();
    let columns = [
        "Load",
        "Runs a second",
        "Started",
        "Signalled",
        "Failed",
        "Not sent",
        "Open at the end",
    ];
    table(out, "Loads", &columns, &rows);
}

/// How the longest silence of each shard is spread over the shards.
fn silence<'a>(out: &mut String, probed: impl Iterator<Item = &'a Value>) {
    let mut probes = BTreeMap::<String, (Vec<u64>, usize)>::new();
    for shard in probed {
        let (longest, with_gap) = probes.entry(text(&shard["name"])).or_default();
        longest.push(shard["longest_ms"].as_u64().unwrap_or_default());
        *with_gap += usize::from(shard["gaps"].as_u64() > Some(0));
    }
    let rows: Vec<_> = probes
        .into_iter()
        .map(|(name, (mut longest, with_gap))| {
            longest.sort_unstable();
            vec![
                name,
                longest.len().to_string(),
                with_gap.to_string(),
                within(&longest, 50).to_string(),
                within(&longest, 95).to_string(),
                within(&longest, 100).to_string(),
            ]
        })
        .collect();
    let columns = [
        "Probe",
        "Shards",
        "With a gap",
        "Median ms",
        "95th ms",
        "Longest ms",
    ];
    table(out, "The longest silence of each shard", &columns, &rows);
}

fn gaps<'a>(out: &mut String, gaps: impl Iterator<Item = &'a Value>) {
    let mut rows: Vec<_> = gaps
        .map(|gap| {
            let order = (text(&gap["name"]), gap["shard"].as_u64());
            let cells = [
                "name",
                "shard",
                "last",
                "silent_ms",
                "refused_ms",
                "from",
                "to",
                "refusal",
            ];
            (order, cells.map(|cell| text(&gap[cell])).to_vec())
        })
        .collect();
    // The sort keeps the gaps of one shard in the order of their time.
    rows.sort_by(|one, other| one.0.cmp(&other.0));
    let rows: Vec<_> = rows.into_iter().map(|(_, cells)| cells).collect();
    let columns = [
        "Probe",
        "Shard",
        "Last signal",
        "Silent ms",
        "Refused ms",
        "From",
        "To",
        "Refusal",
    ];
    table(out, "Gaps", &columns, &rows);
}

/// How long the shards took to go over to each data version: from the first
/// lease that was marked with it to the last.
fn moves<'a>(out: &mut String, rows: impl Iterator<Item = &'a Value>) -> Result<()> {
    let mut moves = BTreeMap::<i64, BTreeMap<String, OffsetDateTime>>::new();
    for event in rows.filter(|event| event["table"] == "shard_lease") {
        let version = |row: &Value| row["data_version"].as_i64();
        // What the first look finds was marked at an unknown time.
        let known = event["first_look"] == true;
        let Some(marked) = version(&event["row"]).filter(|_| !known) else {
            continue;
        };
        if version(&event["before"]) == Some(marked) {
            continue;
        }
        let at = OffsetDateTime::parse(event["at"].as_str().unwrap_or_default(), &Rfc3339)
            .context("a line without its time")?;
        moves
            .entry(marked)
            .or_default()
            .entry(event["key"].to_string())
            .or_insert(at);
    }
    let mut table_rows = Vec::new();
    for (version, marks) in moves {
        let first = marks.values().min().context("a move has a mark")?;
        let last = marks.values().max().context("a move has a mark")?;
        let took: Duration = *last - *first;
        table_rows.push(vec![
            version.to_string(),
            marks.len().to_string(),
            crate::record::stamp(*first),
            crate::record::stamp(*last),
            format!("{:.1}", took.as_seconds_f64()),
        ]);
    }
    let columns = [
        "Data version",
        "Shards",
        "First mark",
        "Last mark",
        "Seconds",
    ];
    table(out, "The move of the shards", &columns, &table_rows);
    Ok(())
}

/// How far the upgrade was by each program's gauges. An operator sees these
/// and not the store's rows, so they have to tell the same as the marks do.
fn progress<'a>(out: &mut String, looks: impl Iterator<Item = &'a Value>) {
    let mut seen = BTreeMap::<String, [Value; 5]>::new();
    for look in looks {
        let row = seen.entry(text(&look["program"])).or_default();
        let (shards, moved) = (&look["shards"], &look["moved"]);
        row[0] = shards.clone();
        row[1] = moved.clone();
        let reached = [
            moved.as_u64() > Some(0),
            moved == shards,
            look["finished"] == true,
        ];
        for (first, _) in row[2..].iter_mut().zip(reached).filter(|(_, now)| *now) {
            if first.is_null() {
                *first = look["at"].clone();
            }
        }
    }
    let rows: Vec<_> = seen
        .into_iter()
        .map(|(program, row)| [vec![program], row.each_ref().map(text).to_vec()].concat())
        .collect();
    let columns = [
        "Program",
        "Shards",
        "Moved at the end",
        "First one moved",
        "All moved",
        "Finished",
    ];
    table(out, "The upgrade by each program's gauges", &columns, &rows);
}

/// How much of a line a table shows. One that names every shard is as long as
/// the store has shards; the recording has the whole of it.
const SHOWN: usize = 240;

/// What the programs said of the upgrade, in the order of their own clocks.
fn announced<'a>(out: &mut String, said: impl Iterator<Item = &'a Value>) {
    let mut rows: Vec<_> = said
        .map(|event| {
            let mut said = text(&event["text"]);
            for error in texts::UPGRADE_ERRORS {
                if let Some(at) = said.find(error) {
                    said.truncate(at + error.len());
                }
            }
            if let Some((at, _)) = said.char_indices().nth(SHOWN) {
                said.truncate(at);
                said.push_str(" ...");
            }
            vec![text(&event["said_at"]), text(&event["log"]), said]
        })
        .collect();
    // Each program has a log of its own.
    rows.sort_by(|one, other| one[0].cmp(&other[0]));
    let columns = ["Time", "Program", "What"];
    let title = "What the programs said of the upgrade";
    table(out, title, &columns, &rows);
}

/// Equal events in one row each, with their number and the time of the first
/// and the last. The times say what else went on: a status that is known while
/// the schema changes is a fault at any other time.
fn alike<'a>(
    out: &mut String,
    title: &str,
    parts: &[(&str, &str)],
    events: impl Iterator<Item = &'a Value>,
) {
    let mut found = BTreeMap::<Vec<String>, (u64, String, String)>::new();
    for event in events {
        let key = parts.iter().map(|(_, part)| text(&event[*part])).collect();
        let at = text(&event["at"]);
        let (count, _, last) = found
            .entry(key)
            .or_insert_with(|| (0, at.clone(), String::new()));
        *count += 1;
        *last = at;
    }
    let rows: Vec<_> = found
        .into_iter()
        .map(|(mut row, (count, first, last))| {
            row.extend([count.to_string(), first, last]);
            row
        })
        .collect();
    let columns: Vec<_> = parts
        .iter()
        .map(|(column, _)| *column)
        .chain(["Count", "First", "Last"])
        .collect();
    table(out, title, &columns, &rows);
}

/// How often each node passed a conflict with the changing schema on to a
/// client, of each kind that is excused for a node of 0.9.1. Every node that
/// was called has a row, because none at all is an answer too. The times say
/// whether the schema was changing: at any other time nothing excuses one.
fn conflicts(out: &mut String, events: &[Value]) {
    let mut nodes = BTreeMap::<String, [Value; 2]>::new();
    let mut tally = Tally::default();
    for event in events {
        match event["event"].as_str().unwrap_or_default() {
            "nodes" => {
                for node in event["nodes"].as_array().into_iter().flatten() {
                    nodes.entry(text(node)).or_default();
                }
            }
            "call_failed" | "probe_failed" if event["status"] == "Internal" => {
                if let Some(kind) = Kind::of(&text(&event["message"])) {
                    let node = text(&event["node"]);
                    tally.count(&node, kind);
                    let [first, last] = nodes.entry(node).or_default();
                    if first.is_null() {
                        *first = event["at"].clone();
                    }
                    *last = event["at"].clone();
                }
            }
            _ => {}
        }
    }
    let rows: Vec<_> = nodes
        .into_iter()
        .map(|(node, times)| {
            let counts = tally.of(&node).map(|count| count.to_string());
            let times = times.each_ref().map(text);
            [vec![node], counts.to_vec(), times.to_vec()].concat()
        })
        .collect();
    let [conflict, exhausted] = Kind::ALL.map(Kind::name);
    let columns = ["Node", conflict, exhausted, "First", "Last"];
    let title = "Calls that a node failed by a conflict with the changing schema";
    table(out, title, &columns, &rows);
}

/// When each migration was prepared, by the store's clock.
fn preparation<'a>(out: &mut String, rows: impl Iterator<Item = &'a Value>) {
    let rows: Vec<_> = rows
        .filter(|event| event["table"] == "prepared_migration" && event["before"].is_null())
        .map(|event| {
            ["prepared_at", "version", "name"]
                .map(|part| text(&event["row"][part]))
                .to_vec()
        })
        .collect();
    let columns = ["Time", "Version", "Name"];
    table(out, "Prepared migrations", &columns, &rows);
}

/// The calls of each stage that counted some, from its last count.
fn calls(out: &mut String, events: &[Value]) {
    // By what each process wrote: two loads of one run are two rows.
    let mut last = BTreeMap::<(String, String), &Map<String, Value>>::new();
    for event in events {
        if let Some(calls) = event["calls"].as_object() {
            last.insert((text(&event["stage"]), text(&event["name"])), calls);
        }
    }
    let mut rows = Vec::new();
    for ((stage, name), calls) in last {
        for (rpc, count) in calls {
            let list = |part: &str| {
                count[part]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .map(|(name, count)| format!("{name}: {count}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let mut row = vec![stage.clone(), name.clone(), rpc.clone()];
            row.extend(["calls", "failed"].map(|part| text(&count[part])));
            row.extend([list("answers"), list("attempts")]);
            row.extend(["median_ms", "p99_ms", "longest_ms"].map(|part| text(&count[part])));
            rows.push(row);
        }
    }
    let columns = [
        "Stage",
        "Name",
        "Call",
        "Calls",
        "Failed",
        "Answers",
        "Calls by attempts",
        "Median ms",
        "99th ms",
        "Longest ms",
    ];
    table(out, "Calls", &columns, &rows);
}

/// The most connections: of each program, of all at one moment, and by the
/// table that the nodes count in.
fn connections(out: &mut String, events: &[Value]) {
    fn most(most: &mut Option<f64>, now: Option<f64>) {
        if now > *most {
            *most = now;
        }
    }
    let mut now = BTreeMap::<String, [Option<f64>; 2]>::new();
    let mut each = BTreeMap::<String, [Option<f64>; 2]>::new();
    let mut together = [None; 2];
    let mut fleet = None;
    for look in events {
        let program = text(&look["program"]);
        match look["event"].as_str() {
            Some("connections") => {}
            // Its connections went with it, and no later look at it says so.
            Some("program_ended") => {
                now.remove(&program);
                continue;
            }
            _ => continue,
        }
        let counts = ["held", "in_use"].map(|part| look[part].as_f64());
        now.insert(program.clone(), counts);
        let highest = each.entry(program).or_default();
        for place in 0..2 {
            most(&mut highest[place], counts[place]);
            let sum = now
                .values()
                .filter_map(|counts| counts[place])
                .reduce(|sum, count| sum + count);
            most(&mut together[place], sum);
        }
        most(&mut fleet, look["fleet"].as_f64());
    }
    let shown =
        |count: Option<f64>| count.map_or_else(|| "-".to_owned(), |count| count.to_string());
    let mut rows: Vec<_> = each
        .into_iter()
        .map(|(program, counts)| [vec![program], counts.map(shown).to_vec()].concat())
        .collect();
    if !rows.is_empty() {
        rows.push(
            [
                vec!["all together".to_owned()],
                together.map(shown).to_vec(),
            ]
            .concat(),
        );
        rows.push(vec![
            "by the fleet's own table".to_owned(),
            shown(fleet),
            "-".to_owned(),
        ]);
    }
    let columns = ["Program", "Held", "In use"];
    table(out, "Connections to the database at most", &columns, &rows);
}

fn programs(out: &mut String, events: &[Value]) {
    let rows: Vec<_> = events
        .iter()
        .filter_map(|event| {
            let what = match event["event"].as_str()? {
                "program_started" => format!("started, process {}", text(&event["pid"])),
                "program_listening" => "listens".to_owned(),
                "program_signalled" => format!("was sent {}", text(&event["signal"])),
                "program_ended" => format!("ended: {}", text(&event["exit"])),
                "program_admitted" => "gets traffic".to_owned(),
                "ready" => format!("says: {}", text(&event["text"])),
                "order" => {
                    // In quotes, because a script can write anything here.
                    let order = format!("order {}: {}", text(&event["number"]), event["text"]);
                    return Some(vec![text(&event["at"]), "the script".to_owned(), order]);
                }
                _ => return None,
            };
            Some(vec![text(&event["at"]), text(&event["program"]), what])
        })
        .collect();
    table(out, "Programs", &["Time", "Program", "What"], &rows);
}

fn differences<'a>(out: &mut String, compared: impl Iterator<Item = &'a Value>) {
    let rows: Vec<_> = compared
        .map(|event| {
            ["at", "runs", "answers", "differences"]
                .map(|part| text(&event[part]))
                .to_vec()
        })
        .collect();
    let columns = ["Time", "Runs", "Answered signals", "Differences"];
    table(out, "Comparisons", &columns, &rows);
}

/// Makes the tables of a run's folder, puts them there, and returns them.
pub(crate) fn write(folder: &Path) -> Result<String> {
    let events = events(folder)?;
    ensure!(!events.is_empty(), "the recording is empty");
    let text = summary(&events)?;
    crate::record::replace(&folder.join(SUMMARY), &text)?;
    Ok(text)
}

#[test]
fn a_programs_words_are_read_from_its_log() {
    let origin = texts::UPGRADE_LOGS[0];
    let at = "2026-01-01T00:00:01.000001Z";
    // One origin begins with another. Each line is read from its own, and a
    // module inside of one isn't the module itself.
    for origin in texts::UPGRADE_LOGS {
        let said = |line: String| said(&line).map(|said| said["text"].clone());
        let line = format!("{at}  INFO {origin}: words count=1");
        assert_eq!(said(line), Some(json!("words count=1")), "{origin}");
        assert_eq!(said(format!("{at}  INFO {origin}::tests: words")), None);
    }
    let recording = format!("{at}  WARN {origin}: {} More.", texts::RECORDING);
    let warning = said(&recording).map(|said| said["warning"].clone());
    assert_eq!(warning, Some(json!(false)));
    let object = json!({
        "timestamp": at,
        "level": "INFO",
        "fields": { "message": "the shard move has begun", "shards": 32 },
        "target": origin,
    });
    for (line, warning, text) in [
        (
            format!("{at}  INFO {origin}: the shard move has begun shards=32"),
            false,
            "the shard move has begun shards=32",
        ),
        (
            format!("trace_id=1 span_id=2 {at}  WARN {origin}: stalled: 1 of 2 shards"),
            true,
            "stalled: 1 of 2 shards",
        ),
        (
            object.to_string(),
            false,
            "the shard move has begun shards=32",
        ),
    ] {
        let expected = json!({ "said_at": at, "warning": warning, "text": text });
        assert_eq!(said(&line).map(Value::from), Some(expected), "{line}");
    }
    let other = format!("{at}  INFO tokeira_controller::service: the shard move has begun");
    assert_eq!(said(&other), None);
}

#[test]
fn a_summary_is_made_from_a_recording() -> Result<()> {
    let recording = include_str!("frozen/recording.jsonl");
    assert_eq!(recording.lines().count(), 56);
    assert_eq!(
        summary(&lines(recording)?)?,
        include_str!("frozen/summary.txt")
    );
    Ok(())
}

#[test]
fn a_program_that_ended_holds_no_connections() {
    let look = |program: &str, held: u32| json!({ "event": "connections", "program": program, "held": held, "in_use": 1 });
    let ended = json!({ "event": "program_ended", "program": "a" });
    let mut out = String::new();
    connections(&mut out, &[look("a", 9), look("b", 2), ended, look("c", 8)]);
    assert!(out.contains("| all together | 11 | 2 |"), "{out}");
}

#[test]
fn the_parts_of_a_silence_are_read_from_a_log() -> Result<()> {
    let folder = tempfile::tempdir()?;
    fs::create_dir(folder.path().join(LOGS))?;
    let numbers = [800, 250, 100, 0, 120, 40, 15, 700];
    let text: Vec<_> = texts::PARTS
        .iter()
        .zip(numbers)
        .map(|(name, number)| format!("{name}={number}"))
        .collect();
    let object: Map<_, _> = texts::PARTS
        .iter()
        .zip(numbers)
        .map(|(name, number)| ((*name).to_owned(), json!(number)))
        .collect();
    // The last one has no successor's parts, and none of its shards answered.
    let log = format!(
        "INFO serving claim_wait_ms=1\nINFO shards answer {} shards=32\n{}\n\
         INFO shards answer claim_wait_ms=5 build_ms=6\n",
        text.join(" "),
        json!({ "fields": object }),
    );
    fs::write(folder.path().join(LOGS).join("alone.log"), log)?;
    let recorder = Recorder::open(folder.path(), "summary")?;
    // The second time there is nothing new.
    for _ in 0..2 {
        take_lines(folder.path(), &recorder)?;
        let taken = events(folder.path())?;
        assert_eq!(taken.len(), 3, "{taken:?}");
        let some = [None, Some(5), None, None, Some(6), None, None, None];
        let lines = [(2, numbers.map(Some)), (3, numbers.map(Some)), (4, some)];
        for (event, (line, parts)) in taken.iter().zip(lines) {
            assert_eq!(
                (&event["log"], &event["line"]),
                (&json!("alone"), &json!(line))
            );
            assert_eq!(texts::PARTS.map(|name| event[name].as_u64()), parts);
        }
    }
    Ok(())
}
