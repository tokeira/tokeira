//! Payload metadata as text, for a reader that knows only text.
//!
//! A payload's metadata values are bytes on the wire
//! (`map<string,bytes> metadata = 1`,
//! `proto/upstream/temporal/api/common/v1/message.proto`), and this release
//! keeps them as bytes. 0.9.1 decodes each one as a `String` and refuses the
//! whole record if one isn't UTF-8. So [`append`] writes in its place the text
//! that 0.9.1 itself makes of such a value when a client sends it
//! (`payload_to_domain`, `crates/tokeira-proto/src/conversions/common.rs @
//! v0.9.1`), and returns the exact bytes for a section that 0.9.1 doesn't read.
//! [`restore`] puts them back.
//!
//! The values are found while a record is encoded, wherever a payload is in it.
//! A list of the places would miss the next field that gets one.
//!
//! A record without such a value has the bytes that `postcard::to_allocvec`
//! gives it.

use std::borrow::Cow;

use postcard::{
    Result,
    ser_flavors::{ExtendFlavor, Flavor, Size},
};
use serde::{Serialize, Serializer, ser};

/// The exact values that text stands for, in ascending order. The offset is the
/// distance from the first byte of the encoded record to the length in front of
/// the text. The layout is stored, so it is frozen.
pub(super) type ExactMetadata = Vec<(u64, Vec<u8>)>;

/// Write `value` behind `bytes`, as 0.9.1 can read it.
pub(super) fn append<T: Serialize + ?Sized>(
    bytes: Vec<u8>,
    value: &T,
) -> Result<(Vec<u8>, ExactMetadata)> {
    write(value, ExtendFlavor::new(bytes))
}

/// How many bytes [`append`] adds for `value`, and the same exact values.
pub(super) fn measure<T: Serialize + ?Sized>(value: &T) -> Result<(usize, ExactMetadata)> {
    write(value, Size::default())
}

/// The bytes of a record with `exact` in the places of its text.
///
/// `exact` must be a list that [`append`] could have returned for this record. A
/// value that disagrees with its text belongs to another record, and there is no
/// telling which of the two is right.
pub(super) fn restore(
    record: &[u8],
    exact: &[(u64, Vec<u8>)],
) -> std::result::Result<Vec<u8>, &'static str> {
    if exact.is_empty() {
        return Err("empty list of exact metadata");
    }
    let mut restored = Vec::with_capacity(record.len());
    let mut copied = 0;
    for (offset, value) in exact {
        // `get` finds an offset before `copied` out of range too.
        let before = usize::try_from(*offset)
            .ok()
            .and_then(|offset| record.get(copied..offset))
            .ok_or("exact metadata out of order or out of range")?;
        let place = &record[copied + before.len()..];
        let (text, rest) = postcard::take_from_bytes::<&[u8]>(place)
            .map_err(|_| "exact metadata without its text")?;
        match String::from_utf8_lossy(value) {
            Cow::Borrowed(_) => return Err("exact metadata that is text"),
            Cow::Owned(expected) if expected.as_bytes() != text => {
                return Err("exact metadata disagrees with its text");
            }
            Cow::Owned(_) => {}
        }
        restored.extend_from_slice(before);
        restored.extend(postcard::to_allocvec(value).map_err(|_| "unencodable metadata")?);
        copied = record.len() - rest.len();
    }
    restored.extend_from_slice(&record[copied..]);
    Ok(restored)
}

fn write<T: Serialize + ?Sized, F: Flavor>(
    value: &T,
    output: F,
) -> Result<(F::Output, ExactMetadata)> {
    let mut writer = Writer {
        postcard: postcard::Serializer {
            output: Counted { output, len: 0 },
        },
        exact: Vec::new(),
        metadata_next: false,
    };
    value.serialize(&mut writer)?;
    Ok((writer.postcard.output.finalize()?, writer.exact))
}

/// An output that knows how many bytes it has taken.
struct Counted<F> {
    output: F,
    len: u64,
}

impl<F: Flavor> Flavor for Counted<F> {
    type Output = F::Output;

    fn try_push(&mut self, byte: u8) -> Result<()> {
        self.len += 1;
        self.output.try_push(byte)
    }

    fn try_extend(&mut self, bytes: &[u8]) -> Result<()> {
        self.len += bytes.len() as u64;
        self.output.try_extend(bytes)
    }

    fn finalize(self) -> Result<F::Output> {
        self.output.finalize()
    }
}

/// Postcard's serializer, which changes nothing but the metadata of payloads.
struct Writer<F: Flavor> {
    postcard: postcard::Serializer<Counted<F>>,
    exact: ExactMetadata,
    /// The next value is the `metadata` of a payload.
    metadata_next: bool,
}

impl<F: Flavor> Writer<F> {
    /// One metadata value.
    fn metadata_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        // The type may hand over a sequence of numbers or one slice. Postcard
        // writes both as a length and the bytes.
        let encoded = postcard::to_allocvec(value)?;
        let (bytes, _) = postcard::take_from_bytes::<&[u8]>(&encoded)?;
        match String::from_utf8_lossy(bytes) {
            Cow::Borrowed(_) => self.postcard.output.try_extend(&encoded),
            Cow::Owned(text) => {
                self.exact.push((self.postcard.output.len, bytes.to_vec()));
                self.postcard.serialize_str(&text)
            }
        }
    }
}

/// What the parts of a compound value belong to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Of {
    Payload,
    Metadata,
    Other,
}

struct Parts<'a, F: Flavor> {
    writer: &'a mut Writer<F>,
    of: Of,
}

impl<'a, F: Flavor> Parts<'a, F> {
    fn new(writer: &'a mut Writer<F>, of: Of) -> Self {
        Self { writer, of }
    }

    fn part<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        value.serialize(&mut *self.writer)
    }
}

macro_rules! hand_on {
    ($($method:ident($value:ty))*) => {$(
        fn $method(self, value: $value) -> Result<()> {
            self.postcard.$method(value)
        }
    )*};
}

impl<'a, F: Flavor> Serializer for &'a mut Writer<F> {
    type Ok = ();
    type Error = postcard::Error;
    type SerializeSeq = Parts<'a, F>;
    type SerializeTuple = Parts<'a, F>;
    type SerializeTupleStruct = Parts<'a, F>;
    type SerializeTupleVariant = Parts<'a, F>;
    type SerializeMap = Parts<'a, F>;
    type SerializeStruct = Parts<'a, F>;
    type SerializeStructVariant = Parts<'a, F>;

    // The default is `true`, with which times and UUIDs would be stored as text.
    fn is_human_readable(&self) -> bool {
        false
    }

    hand_on! {
        serialize_bool(bool)
        serialize_i8(i8)
        serialize_i16(i16)
        serialize_i32(i32)
        serialize_i64(i64)
        serialize_i128(i128)
        serialize_u8(u8)
        serialize_u16(u16)
        serialize_u32(u32)
        serialize_u64(u64)
        serialize_u128(u128)
        serialize_f32(f32)
        serialize_f64(f64)
        serialize_char(char)
        serialize_str(&str)
        serialize_bytes(&[u8])
        serialize_unit_struct(&'static str)
    }

    fn serialize_none(self) -> Result<()> {
        self.postcard.serialize_none()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<()> {
        // The mark of `Some`, as postcard writes it.
        self.postcard.serialize_bool(true)?;
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<()> {
        self.postcard.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
    ) -> Result<()> {
        self.postcard.serialize_unit_variant(name, index, variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<()> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<()> {
        self.postcard.serialize_unit_variant(name, index, variant)?;
        value.serialize(self)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Parts<'a, F>> {
        self.postcard.serialize_seq(len)?;
        Ok(Parts::new(self, Of::Other))
    }

    fn serialize_tuple(self, _: usize) -> Result<Parts<'a, F>> {
        Ok(Parts::new(self, Of::Other))
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Parts<'a, F>> {
        Ok(Parts::new(self, Of::Other))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Parts<'a, F>> {
        self.postcard.serialize_unit_variant(name, index, variant)?;
        Ok(Parts::new(self, Of::Other))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Parts<'a, F>> {
        self.postcard.serialize_map(len)?;
        let of = if std::mem::take(&mut self.metadata_next) {
            Of::Metadata
        } else {
            Of::Other
        };
        Ok(Parts::new(self, of))
    }

    fn serialize_struct(self, name: &'static str, _: usize) -> Result<Parts<'a, F>> {
        let of = if name == "Payload" {
            Of::Payload
        } else {
            Of::Other
        };
        Ok(Parts::new(self, of))
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Parts<'a, F>> {
        self.postcard.serialize_unit_variant(name, index, variant)?;
        Ok(Parts::new(self, Of::Other))
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<()> {
        self.postcard.collect_str(value)
    }
}

impl<F: Flavor> ser::SerializeSeq for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeTuple for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeTupleStruct for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeTupleVariant for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeMap for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<()> {
        self.part(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        if self.of == Of::Metadata {
            self.writer.metadata_value(value)
        } else {
            self.part(value)
        }
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeStruct for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        name: &'static str,
        value: &T,
    ) -> Result<()> {
        self.writer.metadata_next = self.of == Of::Payload && name == "metadata";
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}

impl<F: Flavor> ser::SerializeStructVariant for Parts<'_, F> {
    type Ok = ();
    type Error = postcard::Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, _: &'static str, value: &T) -> Result<()> {
        self.part(value)
    }

    fn end(self) -> Result<()> {
        Ok(())
    }
}
