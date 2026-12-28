//! Values of any stored type, built through its own `Deserialize`.
//!
//! The types have some 60 event kinds and several hundred fields. A generator
//! written by hand would be a third copy of them, and could forget a field.
//! This one is asked for each field in turn, so it can't.

use std::collections::BTreeMap;

#[cfg(test)]
use proptest::prelude::*;
use serde::{
    Deserializer,
    de::{
        self, DeserializeOwned, DeserializeSeed, IntoDeserializer, Visitor,
        value::{Error, SeqDeserializer},
    },
};

/// Where the values come from.
enum Source<'a> {
    /// Bytes that proptest drew. After the last one everything is empty, so a
    /// shorter draw is a simpler value.
    Drawn(&'a [u8]),
    /// Every optional field set, and every number and text different from the
    /// last.
    Full { count: u8 },
}

struct Shape<'a> {
    source: Source<'a>,
    /// The variant of the outermost enum, where the caller picks it.
    outer: Option<u32>,
    /// How many variants that enum has.
    variants: Option<u32>,
    /// How often each enum has been asked for, so that a full value goes
    /// through the variants of the enums inside it.
    seen: BTreeMap<&'static str, u32>,
    /// The next text or byte belongs to the metadata of a payload.
    metadata: bool,
}

impl<'a> Shape<'a> {
    fn new(source: Source<'a>, outer: Option<u32>) -> Self {
        Self {
            source,
            outer,
            variants: None,
            seen: BTreeMap::new(),
            metadata: false,
        }
    }

    fn byte(&mut self) -> u8 {
        match &mut self.source {
            Source::Drawn(bytes) => match bytes.split_first() {
                Some((first, rest)) => {
                    *bytes = rest;
                    *first
                }
                None => 0,
            },
            Source::Full { count } => {
                *count = count.wrapping_add(1).max(1);
                *count
            }
        }
    }

    /// Mostly small numbers, which repeat and so can refer to each other.
    fn number(&mut self, max: u64) -> u64 {
        match self.byte() {
            large @ 240.. => {
                let mut bytes = [0; 8];
                bytes.fill_with(|| self.byte());
                (u64::from_le_bytes(bytes) ^ u64::from(large)) & max
            }
            small => u64::from(small) & max,
        }
    }

    /// A drawn metadata value of 0.9.1, which is text, has a replacement
    /// character now and then, as after a client's bytes. No other text has one.
    fn text(&mut self) -> String {
        if matches!(self.source, Source::Full { .. }) {
            return format!("text-{}", self.byte());
        }
        let length = self.byte() % 4;
        (0..length)
            .map(|_| match self.byte() {
                200.. if self.metadata => char::REPLACEMENT_CHARACTER,
                byte => char::from(b'a' + byte % 3),
            })
            .collect()
    }

    fn some(&mut self) -> bool {
        matches!(self.source, Source::Full { .. }) || self.byte() % 2 == 1
    }

    fn length(&mut self) -> usize {
        match self.source {
            Source::Drawn(_) => usize::from(self.byte() % 3),
            Source::Full { .. } => 2,
        }
    }

    fn variant(&mut self, name: &'static str, count: u32) -> u32 {
        if let Some(outer) = self.outer.take() {
            self.variants = Some(count);
            return outer;
        }
        match self.source {
            Source::Drawn(_) => u32::from(self.byte()) % count,
            Source::Full { count: start } => {
                let seen = self.seen.entry(name).or_insert(u32::from(start));
                *seen += 1;
                *seen % count
            }
        }
    }
}

struct Items<'s, 'a> {
    shape: &'s mut Shape<'a>,
    left: usize,
}

impl<'de> de::SeqAccess<'de> for Items<'_, '_> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        seed.deserialize(&mut *self.shape).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}

impl<'de> de::MapAccess<'de> for Items<'_, '_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        // The keys of the metadata are text in both releases.
        let metadata = std::mem::take(&mut self.shape.metadata);
        let key = de::SeqAccess::next_element_seed(self, seed);
        self.shape.metadata = metadata;
        key
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        seed.deserialize(&mut *self.shape)
    }
}

struct Variant<'s, 'a> {
    shape: &'s mut Shape<'a>,
    index: u32,
}

impl<'de> de::EnumAccess<'de> for Variant<'_, '_> {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let index: de::value::U32Deserializer<Error> = self.index.into_deserializer();
        Ok((seed.deserialize(index)?, self))
    }
}

impl<'de> de::VariantAccess<'de> for Variant<'_, '_> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(self.shape)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_seq(Items {
            shape: self.shape,
            left: len,
        })
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.tuple_variant(fields.len(), visitor)
    }
}

macro_rules! numbers {
    ($($method:ident $visit:ident $type:ty = $max:expr;)*) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            visitor.$visit(self.number($max) as $type)
        }
    )*};
}

impl<'de> Deserializer<'de> for &mut Shape<'_> {
    type Error = Error;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        Err(de::Error::custom("a stored type names what it reads"))
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_bool(self.some())
    }

    numbers! {
        deserialize_i8 visit_i8 i8 = 0x7f;
        deserialize_i16 visit_i16 i16 = 0x7fff;
        deserialize_i32 visit_i32 i32 = 0x7fff_ffff;
        deserialize_i64 visit_i64 i64 = u64::MAX;
        deserialize_u16 visit_u16 u16 = 0xffff;
        deserialize_u32 visit_u32 u32 = 0xffff_ffff;
        deserialize_u64 visit_u64 u64 = u64::MAX;
    }

    // Bytes of payloads, and in 1.32 of their metadata. A full value has text
    // only. In a drawn one, a byte that isn't text turns up now and then, and
    // more often in metadata.
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let byte = self.byte();
        visitor.visit_u8(match self.source {
            Source::Drawn(_) if byte == 0xff || self.metadata && byte >= 200 => byte,
            _ => b' ' + byte % 64,
        })
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f32(f32::from(self.byte()) / 4.0)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f64(f64::from(self.byte()) / 4.0)
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_char('a')
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_string(self.text())
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_string(self.text())
    }

    // Only a UUID asks for bytes.
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_bytes(&[self.byte(); 16])
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.some() {
            visitor.visit_some(self)
        } else {
            visitor.visit_none()
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let left = self.length();
        visitor.visit_seq(Items { shape: self, left })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let left = self.length();
        visitor.visit_map(Items { shape: self, left })
    }

    // `time` stores a date as nine numbers and a duration as two. A number out
    // of its range is an error, so they get numbers that aren't.
    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        let mut below = |limit: i64| i64::from(self.byte()) % limit;
        let numbers = match len {
            9 => vec![
                2020 + below(8),
                1 + below(365),
                below(24),
                below(60),
                below(60),
                below(1_000) * 1_000,
                0,
                0,
                0,
            ],
            2 => vec![below(200), below(4) * 1_000],
            _ => {
                return visitor.visit_seq(Items {
                    shape: self,
                    left: len,
                });
            }
        };
        visitor.visit_seq(SeqDeserializer::new(numbers.into_iter()))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_seq(Items {
            shape: self,
            left: len,
        })
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_seq(Fields {
            items: Items {
                shape: self,
                left: fields.len(),
            },
            names: fields,
        })
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let count = u32::try_from(variants.len()).expect("few variants");
        let index = self.variant(name, count);
        visitor.visit_enum(Variant { shape: self, index })
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        Err(de::Error::custom("fields come in order"))
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_unit()
    }
}

/// The fields of a struct. The pending children stay empty: their keys must
/// agree with their values, so the tests add them.
struct Fields<'s, 'a> {
    items: Items<'s, 'a>,
    names: &'static [&'static str],
}

impl<'de> de::SeqAccess<'de> for Fields<'_, '_> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        let Some((name, rest)) = self.names.split_first() else {
            return Ok(None);
        };
        self.names = rest;
        if *name == "children" {
            return seed.deserialize(Empty).map(Some);
        }
        // Another field of this name is a struct, whose own fields say no.
        self.items.shape.metadata = *name == "metadata";
        let value = seed.deserialize(&mut *self.items.shape).map(Some);
        self.items.shape.metadata = false;
        value
    }
}

/// An empty sequence or map.
struct Empty;

impl<'de> Deserializer<'de> for Empty {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_seq(SeqDeserializer::new(std::iter::empty::<i64>()))
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_map(de::value::MapDeserializer::new(std::iter::empty::<(
            i64,
            i64,
        )>()))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct struct enum
        identifier ignored_any
    }
}

/// The value that these bytes spell.
pub(crate) fn drawn<T: DeserializeOwned>(bytes: &[u8]) -> T {
    T::deserialize(&mut Shape::new(Source::Drawn(bytes), None)).expect("a value of any shape")
}

/// A value with every optional field set. Another `round` picks other variants
/// for the enums in it.
pub(super) fn full<T: DeserializeOwned>(round: u8) -> T {
    T::deserialize(&mut Shape::new(Source::Full { count: round }, None)).expect("a full value")
}

/// How many variants an enum has.
pub(super) fn variants<T: DeserializeOwned>() -> u32 {
    let mut probe = Shape::new(Source::Drawn(&[]), Some(0));
    T::deserialize(&mut probe).expect("a first variant");
    probe.variants.expect("an enum")
}

/// The variant of an enum at `index`, with the fields that these bytes spell.
pub(crate) fn drawn_variant<T: DeserializeOwned>(index: u32, bytes: &[u8]) -> T {
    T::deserialize(&mut Shape::new(Source::Drawn(bytes), Some(index))).expect("any variant")
}

/// The same with every optional field set.
pub(super) fn full_variant<T: DeserializeOwned>(index: u32, round: u8) -> T {
    let source = Source::Full { count: round };
    T::deserialize(&mut Shape::new(source, Some(index))).expect("any variant")
}

/// Bytes to draw a value from.
#[cfg(test)]
pub(crate) fn entropy(most: usize) -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..most)
}
