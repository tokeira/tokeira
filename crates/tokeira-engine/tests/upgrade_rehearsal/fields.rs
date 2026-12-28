//! Which fields differ between two messages of one type, with both values.
//!
//! The fields are read from the pretty `Debug` form. The generated types have
//! no other way to walk them, and a list written by hand would pass over the
//! very field that nobody thought of.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
};

/// How much of a value is shown. A payload can be long, and what is wrong with
/// it shows at its beginning.
const SHOWN: usize = 80;

/// A field that differs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Differs {
    /// The way to it, such as `attributes.input.payloads[0].data`.
    pub(crate) field: String,
    /// Its name and both of its values, in one line.
    pub(crate) text: String,
}

/// The fields that differ. It is never empty for two messages that aren't
/// equal: a judge that finds nothing to print must not take that for equality.
pub(crate) fn differing<M: Debug + PartialEq>(before: &M, now: &M) -> Vec<Differs> {
    if before == now {
        return Vec::new();
    }
    let (before, now) = (fields(before), fields(now));
    let names: BTreeSet<_> = before.keys().chain(now.keys()).collect();
    let mut differ: Vec<_> = names
        .into_iter()
        .filter(|name| before.get(*name) != now.get(*name))
        .map(|name| {
            let value = |fields: &BTreeMap<String, String>| {
                fields
                    .get(name)
                    .map_or_else(|| "absent".to_owned(), |value| shortened(value))
            };
            Differs {
                field: name.clone(),
                text: format!("{name} was {} and is {}", value(&before), value(&now)),
            }
        })
        .collect();
    if differ.is_empty() {
        differ.push(Differs {
            field: String::new(),
            text: "they aren't equal, and no field shows it".to_owned(),
        });
    }
    differ
}

fn shortened(value: &str) -> String {
    let length = value.chars().count();
    if length <= SHOWN {
        return value.to_owned();
    }
    let beginning: String = value.chars().take(SHOWN).collect();
    format!("{beginning}... ({length} characters)")
}

/// A value whose end hasn't come yet.
#[derive(Debug, Default)]
struct Open {
    path: String,
    list: bool,
    /// How many messages of a list have begun.
    begun: usize,
    /// The values of a list that stand in it bare.
    bare: Vec<String>,
}

/// Every field that has a value, by the way to it.
fn fields(message: &impl Debug) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    let mut open = Vec::<Open>::new();
    for line in format!("{message:#?}").lines() {
        let line = line.trim();
        let line = line.strip_suffix(',').unwrap_or(line);
        if matches!(line, "}" | ")" | "]") {
            if let Some(closed) = open.pop()
                && !closed.bare.is_empty()
            {
                found.insert(closed.path, joined(&closed.bare));
            }
            continue;
        }
        let (name, value) = named(line);
        let opens = value.ends_with(['{', '(', '[']);
        let mut path = String::new();
        if let Some(around) = open.last_mut() {
            path.clone_from(&around.path);
            if around.list && !opens {
                around.bare.push(value.to_owned());
                continue;
            }
            if around.list {
                path.push_str(&format!("[{}]", around.begun));
                around.begun += 1;
            }
        }
        match name {
            Some(name) if name.starts_with('"') => path.push_str(&format!("[{name}]")),
            Some(name) if path.is_empty() => path.push_str(name),
            Some(name) => path.push_str(&format!(".{name}")),
            // `Some(`, the name of a variant or of a type: no step of the way.
            None => {}
        }
        if opens {
            open.push(Open {
                path,
                list: value.ends_with('['),
                ..Open::default()
            });
        } else if value != "None" {
            found.insert(path, value.to_owned());
        }
    }
    found
}

/// Splits a line into the name of a field, or a map's key in its quotes, and
/// what follows it.
fn named(line: &str) -> (Option<&str>, &str) {
    if line.starts_with('"') {
        let mut escaped = false;
        for (place, letter) in line.char_indices().skip(1) {
            match letter {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => {
                    return match line[place + 1..].strip_prefix(": ") {
                        Some(value) => (Some(&line[..=place]), value),
                        None => (None, line),
                    };
                }
                _ => {}
            }
        }
        return (None, line);
    }
    match line.split_once(": ") {
        Some((name, value))
            if name
                .chars()
                .all(|letter| letter.is_alphanumeric() || matches!(letter, '_' | '#')) =>
        {
            (Some(name.strip_prefix("r#").unwrap_or(name)), value)
        }
        _ => (None, line),
    }
}

/// The bare values of a list as one value. Bytes that are a text are shown as
/// that text.
fn joined(bare: &[String]) -> String {
    let bytes: Result<Vec<u8>, _> = bare.iter().map(|value| value.parse()).collect();
    let text = bytes.ok().and_then(|bytes| String::from_utf8(bytes).ok());
    match text {
        Some(text) if !text.chars().any(char::is_control) => format!("{text:?}"),
        _ => format!("[{}]", bare.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use tokeira_proto::public::temporal::api::{
        common::v1::{Memo, Payload, Payloads},
        history::v1::{
            HistoryEvent, WorkflowExecutionSignaledEventAttributes, history_event::Attributes,
        },
        workflow::v1::WorkflowExecutionInfo,
    };

    use super::*;

    fn payload(data: &str) -> Payload {
        Payload {
            metadata: [("encoding: {".to_owned(), b"json/plain".to_vec())].into(),
            data: data.as_bytes().to_vec(),
            ..Default::default()
        }
    }

    fn texts(differ: &[Differs]) -> Vec<&str> {
        differ.iter().map(|differs| differs.text.as_str()).collect()
    }

    #[test]
    fn a_field_that_differs_is_named_with_both_values() {
        let event = |data: &[&str], name: &str| HistoryEvent {
            event_id: 7,
            attributes: Some(Attributes::WorkflowExecutionSignaledEventAttributes(
                WorkflowExecutionSignaledEventAttributes {
                    signal_name: name.to_owned(),
                    input: Some(Payloads {
                        payloads: data.iter().map(|data| payload(data)).collect(),
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let one = event(&["1", "2"], "a \"b\": {");
        assert_eq!(differing(&one, &one.clone()), []);
        let long = "x".repeat(200);
        let differ = differing(&one, &event(&["1", &long], "c"));
        let shown = format!("\"{}... (202 characters)", "x".repeat(79));
        assert_eq!(
            texts(&differ),
            [
                format!("attributes.input.payloads[1].data was \"2\" and is {shown}"),
                "attributes.signal_name was \"a \\\"b\\\": {\" and is \"c\"".to_owned(),
            ]
        );
        assert_eq!(differ[1].field, "attributes.signal_name");
    }

    #[test]
    fn an_empty_message_isnt_an_absent_one() {
        let info = |memo| WorkflowExecutionInfo {
            memo,
            ..Default::default()
        };
        let differ = differing(&info(Some(Memo::default())), &info(None));
        assert_eq!(texts(&differ), ["memo.fields was {} and is absent"]);

        let mut other = info(None);
        other.r#type = Some(Default::default());
        let differ = differing(&other, &info(None));
        assert_eq!(texts(&differ), ["type.name was \"\" and is absent"]);

        let key = |data: &str| {
            info(Some(Memo {
                fields: [("a: [".to_owned(), payload(data))].into(),
            }))
        };
        let differ = differing(&key("1"), &key("\u{1}"));
        assert_eq!(
            texts(&differ),
            ["memo.fields[\"a: [\"].data was \"1\" and is [1]"]
        );
    }
}
