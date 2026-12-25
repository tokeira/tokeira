//! The values of a schedule that only a request's size limits.
//!
//! A row is written again by every change and every firing, so it must stay small. A value
//! of up to [`INLINE_VALUE_BYTES`] is stored in the document that has it, and written again
//! with it. A larger one goes to `tokeira_schedule_value`, where only a change of the value
//! writes it, and the document keeps a [`ValueRef`].
//!
//! A value's ID is a hash of its bytes. Equal values therefore share one copy, so the memo
//! is stored once although the record and the list both name it, and a value that a write
//! leaves alone is recognized without comparing it. The key also has the schedule's own
//! key, so two schedules never share a value, and deleting one can't break the other.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    codec::{decode_document, encode_document},
    value_parts::{join_parts, parts_of},
};

/// The largest value a document holds itself, encoded. Every value of a schedule at this
/// size at once still leaves each column well under what one may hold.
pub const INLINE_VALUE_BYTES: usize = 64 * 1024;

/// The first byte of a value stored outside its document.
const VALUE_LAYOUT: u8 = 1;

/// Names a value outside the document that has it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ValueRef {
    pub(crate) id: Uuid,
    pub(crate) bytes: u64,
    pub(crate) parts: u32,
}

/// A value as its document has it. Stored by position.
#[derive(Serialize, Deserialize)]
enum Slot<V, R> {
    Inline(V),
    Outside(R),
}

/// A value that can be large, and so may be stored outside its document.
///
/// It can't be changed, only replaced, because its place in the store follows from its
/// bytes. A clone shares the value.
#[derive(Clone, Debug)]
pub struct LargeValue<T> {
    outside: Option<ValueRef>,
    value: Option<Arc<T>>,
}

impl<T: Serialize> LargeValue<T> {
    /// Encodes the value to learn its size, and hashes it if it is large.
    pub fn new(value: T) -> Self {
        let bytes = encode(&value);
        // The first byte is the layout, which a value inside a document doesn't have.
        let outside = (bytes.len() > INLINE_VALUE_BYTES).then(|| {
            let hash = Sha256::digest(&bytes);
            let id = hash[..16].try_into().expect("a SHA-256 hash has 32 bytes");
            ValueRef {
                id: Uuid::from_bytes(id),
                bytes: bytes.len() as u64,
                parts: u32::try_from(parts_of(bytes.len()))
                    .expect("a value in memory has fewer than 2^32 parts"),
            }
        });
        Self {
            outside,
            value: Some(Arc::new(value)),
        }
    }
}

impl<T> LargeValue<T> {
    /// The value. `None` only for one outside the row of a list, which reads rows alone.
    pub fn get(&self) -> Option<&Arc<T>> {
        self.value.as_ref()
    }

    /// How many bytes a read of this value adds to a read of its row.
    pub fn outside_bytes(&self) -> u64 {
        self.outside.as_ref().map_or(0, |outside| outside.bytes)
    }
}

impl<T: PartialEq> PartialEq for LargeValue<T> {
    fn eq(&self, other: &Self) -> bool {
        match (&self.outside, &other.outside) {
            // The ID is a hash of the value, which may not be at hand.
            (Some(one), Some(other)) => one == other,
            (None, None) => self.value == other.value,
            _ => false,
        }
    }
}

impl<T: Serialize> Serialize for LargeValue<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match (&self.outside, &self.value) {
            (Some(outside), _) => Slot::<&T, _>::Outside(outside).serialize(serializer),
            (None, Some(value)) => {
                Slot::<_, &ValueRef>::Inline(value.as_ref()).serialize(serializer)
            }
            (None, None) => unreachable!("a value with no place outside is always at hand"),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for LargeValue<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match Slot::<T, ValueRef>::deserialize(deserializer)? {
            Slot::Inline(value) => Self {
                outside: None,
                value: Some(Arc::new(value)),
            },
            Slot::Outside(outside) => Self {
                outside: Some(outside),
                value: None,
            },
        })
    }
}

fn encode(value: &impl Serialize) -> Vec<u8> {
    encode_document(VALUE_LAYOUT, value).expect("a schedule's values are plain data")
}

/// A [`LargeValue`] of any type, as a store handles it.
pub(crate) trait StoredValue: Send + Sync {
    fn outside(&self) -> Option<&ValueRef>;
    /// The bytes to store outside. `None` if the value is not at hand.
    fn encoded(&self) -> Option<Vec<u8>>;
    fn fill(&mut self, bytes: &[u8]) -> Result<()>;
}

impl<T: Serialize + DeserializeOwned + Send + Sync> StoredValue for LargeValue<T> {
    fn outside(&self) -> Option<&ValueRef> {
        self.outside.as_ref()
    }

    fn encoded(&self) -> Option<Vec<u8>> {
        self.value.as_deref().map(encode)
    }

    fn fill(&mut self, bytes: &[u8]) -> Result<()> {
        self.value = Some(Arc::new(decode_document(VALUE_LAYOUT, bytes)?));
        Ok(())
    }
}

/// The parts read for one schedule's values, by value ID.
pub(crate) type ValueParts = BTreeMap<Uuid, Vec<(i32, Vec<u8>)>>;

/// Put the values that are stored outside their documents back into them. A value whose
/// parts were not read is an error: rows and values are written together, so either it is
/// lost or the caller read the two from different moments.
pub(crate) fn fill_values<'a>(
    values: impl IntoIterator<Item = &'a mut dyn StoredValue>,
    parts: &ValueParts,
) -> Result<()> {
    for value in values {
        let Some(outside) = value.outside().cloned() else {
            continue;
        };
        let name = || format!("value {} of a schedule", outside.id);
        let found = parts.get(&outside.id).map_or(&[][..], Vec::as_slice);
        let bytes = join_parts(name, outside.parts, found)?;
        value.fill(&bytes).with_context(name)?;
    }
    Ok(())
}

/// What a write does to a schedule's stored values.
#[derive(Debug, Default)]
pub(crate) struct ValueChanges {
    /// The values to store, each with its ID.
    pub(crate) added: Vec<(Uuid, Vec<u8>)>,
    /// The values that nothing names any more.
    pub(crate) removed: Vec<Uuid>,
}

impl ValueChanges {
    /// Compare what is `stored` with what the documents of a row name after the write.
    pub(crate) fn between<'a>(
        stored: &BTreeSet<Uuid>,
        named: impl IntoIterator<Item = &'a dyn StoredValue>,
    ) -> Result<Self> {
        let mut changes = Self::default();
        let mut kept = BTreeSet::new();
        for value in named {
            let Some(outside) = value.outside() else {
                continue;
            };
            if kept.insert(outside.id) && !stored.contains(&outside.id) {
                let bytes = value
                    .encoded()
                    .with_context(|| format!("value {} of a schedule is lost", outside.id))?;
                changes.added.push((outside.id, bytes));
            }
        }
        changes.removed = stored.difference(&kept).copied().collect();
        Ok(changes)
    }
}
