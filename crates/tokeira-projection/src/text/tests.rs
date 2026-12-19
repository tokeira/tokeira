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

// Reproduce the single-integer seed, MT19937 and high-bit rejection draws
// of Python's Random(1320). The original SQLite probes used randrange and
// choice, so changing even one rejected draw changes the rest of the corpus.
fn corpus_draw() -> impl FnMut(usize) -> usize {
    let mut state = [0u32; 624];
    let mix = |x: u32, factor: u32| (x ^ (x >> 30)).wrapping_mul(factor);
    state[0] = 19_650_218;
    for i in 1..624 {
        state[i] = mix(state[i - 1], 1_812_433_253).wrapping_add(i as u32);
    }
    let mut i = 1;
    for step in 0..1247 {
        state[i] = if step < 624 {
            (state[i] ^ mix(state[i - 1], 1_664_525)).wrapping_add(1320)
        } else {
            (state[i] ^ mix(state[i - 1], 1_566_083_941)).wrapping_sub(i as u32)
        };
        i += 1;
        if i == 624 {
            state[0] = state[623];
            i = 1;
        }
    }
    state[0] = 1 << 31;
    i = 0;
    move |limit| loop {
        let pair = (state[i] & 0x8000_0000) | (state[(i + 1) % 624] & 0x7fff_ffff);
        let mut x = state[(i + 397) % 624] ^ (pair >> 1) ^ ((pair & 1) * 0x9908_b0df);
        state[i] = x;
        i = (i + 1) % 624;
        x ^= x >> 11;
        x ^= (x << 7) & 0x9d2c_5680;
        x ^= (x << 15) & 0xefc6_0000;
        x ^= x >> 18;
        let value = (x >> (32 - limit.ilog2() - 1)) as usize;
        if value < limit {
            return value;
        }
    }
}

#[test]
fn mixed_strings_match_sqlite_instance_order_and_bytes() {
    let mut pool = Vec::new();
    let mut draw = corpus_draw();
    let mut generated = 0;
    for (index, line) in include_str!("mixed.tsv").lines().enumerate() {
        let (hex, digest) = line.split_once('\t').unwrap();
        let input = match hex {
            "@random100" => {
                // Each checksum covers 100 original TSV rows, including the
                // exact input bytes and each independent SQLite result digest.
                let mut rows = String::new();
                for _ in 0..100 {
                    let mut input = String::new();
                    for _ in 0..3 + draw(77) {
                        let scalar = char::from_u32(draw(0x110000) as u32);
                        let ch = if draw(3) == 0 { scalar } else { None };
                        input.push(ch.unwrap_or_else(|| pool[draw(pool.len())]));
                    }
                    for byte in input.bytes() {
                        write!(rows, "{byte:02x}").unwrap();
                    }
                    writeln!(rows, "\t{}", sha256_hex(sequence(&input).as_bytes())).unwrap();
                    generated += 1;
                }
                assert_eq!(
                    sha256_hex(rows.as_bytes()),
                    digest,
                    "through case {generated}"
                );
                continue;
            }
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
        if index < 22 {
            pool.extend(input.chars());
        }
        assert_eq!(
            sha256_hex(sequence(&input).as_bytes()),
            digest,
            "case {index}"
        );
    }
    assert_eq!(generated, 2000);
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
