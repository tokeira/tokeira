//! What a script tells the stage `serve` to do while its programs run.
//!
//! An upgrade changes the programs under traffic, and each of its steps waits
//! for what the programs say. So `serve` has no plan of its own. A script adds
//! a line to a file in the run's folder for each step, and `serve` adds a line
//! to another file with what came of it. The programs belong to `serve` all the
//! while, and however the run goes, they end with it.

use std::{
    fs,
    io::{ErrorKind, Write as _},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use anyhow::{Context, Result, bail};

use crate::{programs::Plan, record::appending};

/// The orders, one a line. A script only ever adds to it.
pub(crate) const ORDERS: &str = "orders.txt";
/// What came of each: the number of its line, `done` or `failed`, and a text.
pub(crate) const CARRIED_OUT: &str = "orders-done.tsv";

/// One order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Order {
    /// `start <program>`: a program as `TOKEIRA_REHEARSAL_PROGRAMS` names it.
    Start(Plan),
    /// `stop <seconds> <name>...`: SIGTERM to all of them at once, and SIGKILL
    /// to each that still runs after these seconds.
    Stop { names: Vec<String>, limit: Duration },
    /// `kill <name>`: SIGKILL, which stands for a crash.
    Kill(String),
}

impl FromStr for Order {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let words: Vec<_> = text.split_whitespace().collect();
        Ok(match words.as_slice() {
            ["start", program] => Self::Start(program.parse()?),
            ["stop", seconds, names @ ..] if !names.is_empty() => Self::Stop {
                names: names.iter().map(|name| (*name).to_owned()).collect(),
                limit: Duration::from_secs(
                    seconds
                        .parse()
                        .with_context(|| format!("{text}: the word after `stop` is a number"))?,
                ),
            },
            ["kill", name] => Self::Kill((*name).to_owned()),
            _ => bail!(
                "{text:?} is no order; write `start <program>`, `stop <seconds> <name>...` \
                 or `kill <name>`"
            ),
        })
    }
}

/// The orders that one `serve` reads.
#[derive(Debug)]
pub(crate) struct Orders {
    folder: PathBuf,
    /// How many lines have been read.
    read: usize,
}

impl Orders {
    /// Orders that stand in the folder already were for a `serve` before this
    /// one, whose programs are gone.
    pub(crate) fn open(folder: &Path) -> Result<Self> {
        let folder = folder.to_owned();
        let read = lines(&folder)?.len();
        Ok(Self { folder, read })
    }

    /// The next order that nobody has read, with the number of its line. The
    /// first line is number 1, as for `wc -l`, by which a script knows it.
    pub(crate) fn next(&mut self) -> Result<Option<(usize, String)>> {
        let line = lines(&self.folder)?.into_iter().nth(self.read);
        Ok(line.map(|line| {
            self.read += 1;
            (self.read, line)
        }))
    }

    /// Says what came of an order. A script waits for the line.
    pub(crate) fn carried_out(&self, number: usize, came: &Result<String>) -> Result<()> {
        let (word, text) = match came {
            Ok(text) => ("done", text.clone()),
            Err(error) => ("failed", format!("{error:#}")),
        };
        let text = text.replace(['\n', '\t'], " ");
        appending(&self.folder.join(CARRIED_OUT))?
            .write_all(format!("{number}\t{word}\t{text}\n").as_bytes())
            .context("write what came of an order")
    }
}

/// The whole lines of the file. A line without its end is still being written.
fn lines(folder: &Path) -> Result<Vec<String>> {
    let text = match fs::read_to_string(folder.join(ORDERS)) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        text => text.context("read the orders")?,
    };
    let whole = text.rfind('\n').map_or("", |end| &text[..=end]);
    Ok(whole.split_terminator('\n').map(str::to_owned).collect())
}

#[test]
fn an_order_is_read() -> Result<()> {
    let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    for (text, order) in [
        (
            "start node:current@1",
            Order::Start("node:current@1".parse()?),
        ),
        (
            " stop 120  node-1-previous node-2-previous",
            Order::Stop {
                names: names(&["node-1-previous", "node-2-previous"]),
                limit: Duration::from_secs(120),
            },
        ),
        (
            "kill node-1-current",
            Order::Kill("node-1-current".to_owned()),
        ),
    ] {
        assert_eq!(text.parse::<Order>()?, order, "{text}");
    }
    for text in [
        "",
        "start",
        "start node",
        "stop 120",
        "stop node-1-previous",
        "stop node-1-previous node-2-previous",
        "kill",
        "restart node-1-previous",
    ] {
        assert!(text.parse::<Order>().is_err(), "{text} was taken");
    }
    Ok(())
}

#[test]
fn each_order_is_read_once_and_whole() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let write = |text: &str| -> Result<()> {
        Ok(appending(&folder.path().join(ORDERS))?.write_all(text.as_bytes())?)
    };
    assert_eq!(Orders::open(folder.path())?.next()?, None, "no file yet");
    // What an earlier `serve` was told, an empty line included.
    write("start alone:previous\n\n")?;
    let mut orders = Orders::open(folder.path())?;
    assert_eq!(orders.next()?, None);
    write("kill one\nkill t")?;
    assert_eq!(orders.next()?, Some((3, "kill one".to_owned())));
    assert_eq!(orders.next()?, None, "its line has no end");
    write("wo\n")?;
    assert_eq!(orders.next()?, Some((4, "kill two".to_owned())));
    assert_eq!(orders.next()?, None);

    orders.carried_out(3, &Ok("one: gone".to_owned()))?;
    orders.carried_out(4, &Err(anyhow::anyhow!("two\nlines")))?;
    assert_eq!(
        fs::read_to_string(folder.path().join(CARRIED_OUT))?,
        "3\tdone\tone: gone\n4\tfailed\ttwo lines\n"
    );
    Ok(())
}
