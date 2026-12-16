//! Ordered words shared by visibility comparisons and the versioned Text index.
//! The SQLite visibility schema chooses unicode61 with remove_diacritics 2
//! (schema/sqlite/v3/visibility/schema.sql:157-163 @ v1.32.0). Its frozen
//! category gaps, private use and one-scalar folds matter for exact matches.

#[cfg(any(feature = "dsql", test))]
use std::fmt::Write;

include!("text/tables.rs");

#[cfg(feature = "dsql")]
pub(crate) const ORDERED: &str = "~u1";

type Phrase = Vec<Vec<u8>>;

// Both FTS5 callbacks cap a word after folding, even mid-scalar. Keep consuming
// the suffix without assigning it a new position (SQLite 3.53.1, modernc.org/
// sqlite v1.51.0 lib/sqlite_darwin_arm64.go:207212-207214,222442-222455).
fn words(s: &str) -> Phrase {
    const MAX: usize = 32768;
    let mut found = Vec::new();
    let mut word = Vec::new();
    for ch in s.chars() {
        let n = ch as u32;
        // Only these 25 combining marks continue a word without contributing
        // bytes. Testing separators first would split e.g. a + acute + b.
        if (0x300..=0x331).contains(&n) && (0x000361f808029fdfu64 >> (n - 0x300)) & 1 != 0 {
            continue;
        }
        if BOUNDARIES.partition_point(|&b| b <= n) & 1 != 0 {
            if !word.is_empty() {
                found.push(std::mem::take(&mut word));
            }
            continue;
        }
        if word.len() == MAX {
            continue;
        }
        let folded = match n {
            0..=127 => ch.to_ascii_lowercase(),
            128..=65535 => FOLDS
                .binary_search_by_key(&n, |x| x >> 16)
                .map(|i| char::from_u32(FOLDS[i] & 65535).expect("SQLite folds to a scalar"))
                .unwrap_or(ch),
            0x10400..=0x10427 => char::from_u32(n + 40).expect("Deseret lowercase"),
            _ => ch,
        };
        let mut buf = [0; 4];
        let bytes = folded.encode_utf8(&mut buf).as_bytes();
        word.extend_from_slice(&bytes[..bytes.len().min(MAX - word.len())]);
    }
    if !word.is_empty() {
        found.push(word);
    }
    found
}

// Only ASCII space separates alternatives. Four control escapes introduce
// letters into words. NUL stays unescaped and separates words because
// BOUNDARIES starts at zero. Other escapes add only separators
// (common/persistence/visibility/store/sql/query_converter.go:25-34,265-277,
// common/persistence/visibility/store/query/util.go:109-118 and
// common/persistence/sql/sqlplugin/sqlite/query_converter.go:267-271 @ v1.32.0).
fn phrases(literal: &str) -> impl Iterator<Item = Phrase> + '_ {
    literal
        .split(' ')
        .map(|part| {
            let escaped = part
                .replace('\x08', "\\b")
                .replace('\t', "\\t")
                .replace('\n', "\\n")
                .replace('\r', "\\r");
            words(&escaped)
        })
        .filter(|phrase| !phrase.is_empty())
}

pub(crate) struct Alternatives(std::collections::HashMap<Vec<u8>, Vec<Phrase>>);

impl Alternatives {
    pub(crate) fn new(literal: &str) -> Self {
        let mut by_first = std::collections::HashMap::<_, Vec<_>>::new();
        for phrase in phrases(literal) {
            by_first.entry(phrase[0].clone()).or_default().push(phrase);
        }
        Self(by_first)
    }

    pub(crate) fn matches(&self, value: &str) -> bool {
        let stored = words(value);
        stored.iter().enumerate().any(|(i, word)| {
            self.0
                .get(word)
                .is_some_and(|options| options.iter().any(|phrase| stored[i..].starts_with(phrase)))
        })
    }
}

// A slash delimits whole words. Hex keeps LIKE metacharacters and even a
// truncated UTF-8 suffix out of SQL. A present wordless value still has '/'.
#[cfg(any(feature = "dsql", test))]
fn frame(words: Phrase) -> String {
    let mut out = String::from("/");
    for word in words {
        for b in word {
            write!(out, "{b:02x}").expect("writing to a String cannot fail");
        }
        out.push('/');
    }
    out
}

#[cfg(any(feature = "dsql", test))]
pub(crate) fn sequence(value: &str) -> String {
    frame(words(value))
}

#[cfg(any(feature = "dsql", test))]
pub(crate) fn patterns(literal: &str) -> Vec<String> {
    phrases(literal)
        .map(|phrase| format!("%{}%", frame(phrase)))
        .collect()
}

#[cfg(test)]
mod tests;
