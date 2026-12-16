//! Independent fixtures from SQLite 3.53.1 fts5vocab(instance), with the
//! visibility schema's tokenizer. The table generator never reads these.

use super::*;
use tokeira_storage::schema_contract::sha256_hex;

// Each inclusive range gives the signed fold offset, a separator or a
// continuing mark. Both isolated and surrounded results came from SQLite.
#[test]
fn every_scalar_alone_and_between_letters() {
    let mut ranges = include_str!("scalars.tsv").lines().map(|line| {
        let (end, kind) = line.split_once('\t').unwrap();
        (u32::from_str_radix(end, 16).unwrap(), kind)
    });
    let mut range = ranges.next().unwrap();
    for c in char::MIN..=char::MAX {
        if c as u32 > range.0 {
            range = ranges.next().unwrap();
        }
        let (alone, inside) = match range.1 {
            "mark" => (vec![], vec![b"ab".to_vec()]),
            "break" => (vec![], vec![b"a".to_vec(), b"b".to_vec()]),
            delta => {
                let x = char::from_u32((c as i32 + delta.parse::<i32>().unwrap()) as u32).unwrap();
                (
                    vec![x.to_string().into_bytes()],
                    vec![format!("a{x}b").into_bytes()],
                )
            }
        };
        assert_eq!(words(&c.to_string()), alone, "{c:?}");
        assert_eq!(words(&format!("A{c}B")), inside, "{c:?}");
    }
    assert_eq!(range.0, 0x10ffff);
    assert!(ranges.next().is_none());
}

#[test]
fn mixed_strings_match_sqlite_instance_order_and_bytes() {
    for (index, line) in include_str!("mixed.tsv").lines().enumerate() {
        let (hex, digest) = line.split_once('\t').unwrap();
        let input = match hex {
            "@22" => format!("{}a {}", "q".repeat(32768), "r".repeat(32769)),
            "@23" => format!("{}界z c", "a".repeat(32767)),
            "@24" => format!("{} after", "界".repeat(10923)),
            "@25" => format!("{}b {}", "É".repeat(32769), "Ⱥ".repeat(11000)),
            _ => String::from_utf8(
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
            )
            .unwrap(),
        };
        assert_eq!(
            sha256_hex(sequence(&input).as_bytes()),
            digest,
            "case {index}"
        );
    }
}

#[test]
fn frames_and_windows_match_complete_phrases() {
    assert_eq!(sequence("A a b"), "/61/61/62/");
    assert_eq!(sequence("!!!"), "/");
    for (query, value, expected) in [
        ("café-crème", "a CAFE creme!", true),
        ("a-a", "a", false),
        ("a-a", "a a", true),
        ("a-b", "b a", false),
        ("a-b", "a x b", false),
        ("a-b", "xa b", false),
        ("a-b foo.bar", "foo bar", true),
        ("a b", "b", true),
        ("!!!", "", false),
        ("!!! 東京", "東京", true),
        ("a\"b", "A-B", true),
        ("a\tb", "a b", false),
        ("a\tb", "a tb", true),
        ("a\nb", "a nb", true),
        ("a\rb", "a rb", true),
        ("a\x08b", "a bb", true),
        ("a\u{a0}b", "a b", true),
    ] {
        assert_eq!(Alternatives::new(query).matches(value), expected, "{query}");
        assert_eq!(
            patterns(query)
                .iter()
                .any(|p| sequence(value).contains(p.trim_matches('%'))),
            expected,
            "{query}"
        );
    }
}
