//! Judges what a published run's Text values must be, from data that was read
//! elsewhere. Nothing here reads or writes the store.
//!
//! Releases up to 0.9.1 could publish a Text value without an ASCII word and store
//! nothing for it, and stored no value's words in order. The background pass
//! (`visibility_pass`) adds both while nodes serve, and a repair does the same for one
//! run. Both ask this module which of a run's state, its waiting images and its
//! activity root says what the published version holds, whether the stored rows agree
//! with it, and which rows are missing.
//!
//! A value comes only from such a source of the same identity, or from the stored
//! original. Where none can be trusted the answer is a [`Fault::Finding`], never a blank
//! or a default. A call that failed is a [`Fault::Failed`]: it says nothing about the
//! data, and the caller tries again.

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use serde::Serialize;
use tokeira_storage::{
    ProjectionRecord,
    dsql::codec::{self, UnknownStoredForm},
};
use tokeira_types::{NamespaceId, SearchAttrValue, SearchAttributes, VisibilityLifecycleState};
use uuid::Uuid;

use super::{
    AttrCell, ImageAttributes, ImageCell, Version, attributes::CurrentRun, deterministic_attr_id,
};
use crate::{
    AttrDescriptor, SearchAttrType,
    text::{self, ORDERED},
    types::{projected_value, search_attr_type_of},
};

/// Why a run's values can't be restored: what `visibility_unresolved` keeps and the
/// operator reads. `docs/operations/visibility-upgrade.md` explains each.
pub(super) mod reason {
    /// The published row's version or lifecycle isn't one that a release writes.
    pub(crate) const INVALID_PUBLICATION: &str = "invalid_publication";
    /// A stored value, word or ordered cell contradicts the run's values.
    pub(crate) const INVALID_TEXT_DATA: &str = "invalid_text_data";
    /// A source belongs to another run, workflow or component.
    pub(crate) const IDENTITY_MISMATCH: &str = "identity_mismatch";
    /// The run's state is behind the version that was published from it.
    pub(crate) const STATE_OLDER: &str = "state_older_than_publication";
    /// The state and the waiting image of one version have different attributes.
    pub(crate) const INCONSISTENT_PENDING: &str = "inconsistent_pending_image";
    /// The run's state is gone, and no newer deletion waits to be published.
    pub(crate) const ABSENT: &str = "absent_without_newer_deletion";
    /// The run's state is damaged.
    pub(crate) const UNDECODABLE_STATE: &str = "undecodable_state";
    /// The run's state has a form that this release doesn't read.
    pub(crate) const UNSUPPORTED_STATE: &str = "unsupported_state_envelope";
    /// The run's waiting image is damaged.
    pub(crate) const UNDECODABLE_PENDING: &str = "undecodable_pending_image";
    /// The activity has no root.
    pub(crate) const MISSING_ACTIVITY: &str = "missing_activity";
    /// The activity's root is behind the version that was published from it.
    pub(crate) const ACTIVITY_OLDER: &str = "activity_version_mismatch";
    /// The activity's root is damaged.
    pub(crate) const UNDECODABLE_ACTIVITY: &str = "undecodable_activity";
    /// The registration of one of the run's attributes is damaged, so nothing says
    /// whether the attribute is Text.
    pub(crate) const UNDECODABLE_REGISTRATION: &str = "undecodable_registration";
    /// Reading the run's data or writing its rows failed again and again, while the
    /// store answered other calls.
    pub(crate) const READ_FAILED: &str = "read_failed";

    #[cfg(test)]
    pub(crate) const ALL: [&str; 14] = [
        INVALID_PUBLICATION,
        INVALID_TEXT_DATA,
        IDENTITY_MISMATCH,
        STATE_OLDER,
        INCONSISTENT_PENDING,
        ABSENT,
        UNDECODABLE_STATE,
        UNSUPPORTED_STATE,
        UNDECODABLE_PENDING,
        MISSING_ACTIVITY,
        ACTIVITY_OLDER,
        UNDECODABLE_ACTIVITY,
        UNDECODABLE_REGISTRATION,
        READ_FAILED,
    ];
}

/// Why one look at a run gave no answer.
#[derive(Debug)]
pub(super) enum Fault {
    /// The data was read, and it can't say what the run's values are. Another look at
    /// the same data finds the same.
    Finding(&'static str),
    /// A call failed: a full pool, a lost connection, a conflict. The data may be sound.
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for Fault {
    fn from(error: anyhow::Error) -> Self {
        Self::Failed(error)
    }
}

/// The stored value behind a failed read is unusable, or the read itself failed.
pub(super) fn unreadable(error: anyhow::Error, reason: &'static str) -> Fault {
    if codec::is_undecodable(&error) {
        Fault::Finding(reason)
    } else {
        Fault::Failed(error)
    }
}

/// As [`unreadable`], for a run's state. A form of another release has a reason of its
/// own, because running that release is what helps then.
pub(super) fn unreadable_state(error: anyhow::Error) -> Fault {
    if UnknownStoredForm::in_chain(&error).is_some() {
        Fault::Finding(reason::UNSUPPORTED_STATE)
    } else {
        unreadable(error, reason::UNDECODABLE_STATE)
    }
}

/// Registered attributes by name.
pub(super) type Registry = HashMap<String, AttrDescriptor>;

/// A run's row in `execution_visibility_current` with the Text rows at its version, read
/// in one snapshot.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Published {
    pub(super) business_id: String,
    pub(super) run_id: Uuid,
    /// As stored, because an unknown number must be told from a failed read.
    pub(super) lifecycle: i16,
    pub(super) version: Version,
    pub(super) stored: Stored,
    /// Whether the run has a row in `visibility_unresolved`.
    pub(super) recorded: bool,
}

impl Published {
    pub(super) fn deleted(&self) -> Result<bool, Fault> {
        VisibilityLifecycleState::try_from(self.lifecycle)
            .map(|state| state == VisibilityLifecycleState::Deleted)
            .map_err(|_| Fault::Finding(reason::INVALID_PUBLICATION))
    }
}

/// A run's Text rows at one version, by attribute ID.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(super) struct Stored {
    /// Each value's cells for matching one word, by discriminator.
    words: BTreeMap<(i64, String), Option<String>>,
    /// The encoded values.
    originals: BTreeMap<i64, Vec<u8>>,
    /// Each value's cell for matching words in order.
    ordered: BTreeMap<i64, Option<String>>,
}

/// The rows a run lacks.
#[derive(Default)]
pub(super) struct Missing {
    /// Values that aren't stored, each with all of its cells.
    pub(super) values: ImageAttributes,
    /// The ordered cells of values that are stored.
    pub(super) ordered: Vec<ImageCell>,
}

impl Missing {
    pub(super) fn is_empty(&self) -> bool {
        self.values.values.is_empty() && self.values.cells.is_empty() && self.ordered.is_empty()
    }
}

impl Stored {
    /// Each cell is `(attribute, discriminator, token)`. The predicates read the token
    /// and the key holds the discriminator, so both are compared, down to the empty
    /// discriminator with no token that marks a value without words.
    pub(super) fn new(
        originals: impl IntoIterator<Item = (i64, Vec<u8>)>,
        cells: impl IntoIterator<Item = (i64, String, Option<String>)>,
    ) -> Self {
        let mut stored = Self {
            originals: originals.into_iter().collect(),
            ..Self::default()
        };
        for (id, discriminator, token) in cells {
            if discriminator == ORDERED {
                stored.ordered.insert(id, token);
            } else {
                stored.words.insert((id, discriminator), token);
            }
        }
        stored
    }

    fn has(&self, id: i64) -> bool {
        self.originals.contains_key(&id)
            || self.ordered.contains_key(&id)
            || self.words.keys().any(|(attr, _)| *attr == id)
    }

    /// The stored values, each checked to be the encoding of a Text value.
    fn decoded(&self) -> Result<BTreeMap<i64, String>, Fault> {
        self.originals
            .iter()
            .map(|(&id, bytes)| {
                let damaged = Fault::Finding(reason::INVALID_TEXT_DATA);
                let Ok(value) = codec::decode::<SearchAttrValue>(bytes) else {
                    return Err(damaged);
                };
                // Bytes left over after a value would go unnoticed without this.
                if codec::encode(&value)? != *bytes {
                    return Err(damaged);
                }
                match value {
                    SearchAttrValue::Text(text) => Ok((id, text)),
                    _ => Err(damaged),
                }
            })
            .collect()
    }

    /// The ordered cells that the stored values lack. The insert ignores a cell that is
    /// there, so one that differs has to be found here.
    pub(super) fn missing_ordered(&self) -> Result<Vec<ImageCell>, Fault> {
        let mut found = self.ordered.clone();
        let mut missing = Vec::new();
        for (id, value) in self.decoded()? {
            let sequence = text::sequence(&value);
            match found.remove(&id) {
                Some(Some(token)) if token == sequence => {}
                Some(_) => return Err(Fault::Finding(reason::INVALID_TEXT_DATA)),
                None => missing.push(ImageCell {
                    attr_id: id,
                    attr_type: SearchAttrType::Text.to_db_smallint(),
                    cell: AttrCell {
                        discriminator: ORDERED.into(),
                        text_token: Some(sequence),
                        ..AttrCell::default()
                    },
                }),
            }
        }
        // A value and its ordered cell are always written in one transaction.
        if found.is_empty() {
            Ok(missing)
        } else {
            Err(Fault::Finding(reason::INVALID_TEXT_DATA))
        }
    }

    /// Check that the stored words are those of `image`, which holds every value that
    /// the run has at this version.
    fn check_words(&self, image: &ImageAttributes) -> Result<(), Fault> {
        let mut unexplained = self.words.len();
        for cell in &image.cells {
            if cell.cell.discriminator == ORDERED {
                continue;
            }
            let key = (cell.attr_id, cell.cell.discriminator.clone());
            match self.words.get(&key) {
                Some(token) if *token == cell.cell.text_token => unexplained -= 1,
                // A restoration writes the words first and the value last, so words
                // may be missing only while the value is.
                None if !self.originals.contains_key(&cell.attr_id) => {}
                _ => return Err(Fault::Finding(reason::INVALID_TEXT_DATA)),
            }
        }
        if unexplained == 0 {
            Ok(())
        } else {
            Err(Fault::Finding(reason::INVALID_TEXT_DATA))
        }
    }
}

/// The Text values that `attributes` gives a run in `namespace`, named as the projector
/// names them: an attribute that isn't registered has the ID derived from its name.
///
/// Registrations change, and the stored rows keep the type they were published with. So
/// an attribute with stored Text rows is Text here, whatever it is registered as now.
pub(super) fn text_values(
    namespace: NamespaceId,
    registered: &Registry,
    attributes: &SearchAttributes,
    stored: &Stored,
) -> Result<Vec<(AttrDescriptor, SearchAttrValue)>> {
    let mut values = Vec::new();
    for (name, value) in &attributes.0 {
        let mut attr = registered
            .get(name)
            .cloned()
            .unwrap_or_else(|| AttrDescriptor {
                attr_id: deterministic_attr_id(namespace, name),
                attr_type: search_attr_type_of(value),
            });
        if attr.attr_type != SearchAttrType::Text && !stored.has(i64::try_from(attr.attr_id.0)?) {
            continue;
        }
        attr.attr_type = SearchAttrType::Text;
        if let Some(text) = projected_value(name, SearchAttrType::Text, value) {
            values.push((attr, text));
        }
    }
    Ok(values)
}

/// The rows that a run with exactly the Text `values` lacks, once every stored row has
/// been checked against them.
pub(super) fn missing_rows(
    values: &[(AttrDescriptor, SearchAttrValue)],
    stored: &Stored,
) -> Result<Missing, Fault> {
    let mut present = stored.decoded()?;
    let mut image = ImageAttributes::build(values)?;
    stored.check_words(&image)?;
    for (attr, value) in values {
        let id = i64::try_from(attr.attr_id.0).map_err(anyhow::Error::from)?;
        if let Some(original) = present.remove(&id)
            && SearchAttrValue::Text(original) != *value
        {
            return Err(Fault::Finding(reason::INVALID_TEXT_DATA));
        }
    }
    if !present.is_empty() {
        return Err(Fault::Finding(reason::INVALID_TEXT_DATA));
    }
    image
        .values
        .retain(|value| !stored.originals.contains_key(&value.attr_id));
    image
        .cells
        .retain(|cell| !stored.originals.contains_key(&cell.attr_id));
    Ok(Missing {
        values: image,
        ordered: stored.missing_ordered()?,
    })
}

fn check_identity(
    run: &CurrentRun,
    row: &Published,
    image: &ProjectionRecord,
) -> Result<(), Fault> {
    let context = &image.context;
    let same = image.run_key.0 == run.run_key
        && context.namespace_id.0 == run.namespace_id
        && i64::from(context.archetype_id.0) == run.archetype_id
        // A component's epoch counts its owners, and a new owner may have written it.
        && (run.archetype_id != 0 || context.authority_epoch == run.version.epoch)
        && context.business_id == row.business_id
        && context.workflow_id.0 == row.business_id
        && context.run_id.0 == row.run_id;
    if same {
        Ok(())
    } else {
        Err(Fault::Finding(reason::IDENTITY_MISMATCH))
    }
}

/// The image that says what a workflow run's values are: its state when that is what was
/// published, or the newest of its state and its waiting image when the run has gone on.
///
/// Every transition writes an image of its own, and the run may go on between the two
/// reads, so the waiting image can be the newer of the two.
pub(super) fn choose_workflow(
    run: &CurrentRun,
    row: &Published,
    state: Option<ProjectionRecord>,
    pending: Option<ProjectionRecord>,
) -> Result<ProjectionRecord, Fault> {
    if run.version.epoch != 0 || run.version.seq < 0 {
        return Err(Fault::Finding(reason::INVALID_PUBLICATION));
    }
    for image in state.iter().chain(&pending) {
        check_identity(run, row, image)?;
    }
    let pending = pending.filter(|image| Version::of_image(image) > run.version);
    let Some(state) = state else {
        // The deletion of a run writes the last image it ever has.
        return pending
            .filter(is_deletion)
            .ok_or(Fault::Finding(reason::ABSENT));
    };
    let version = Version::of_image(&state);
    if version < run.version {
        return Err(Fault::Finding(reason::STATE_OLDER));
    }
    if version == run.version {
        return Ok(state);
    }
    // At one version prefer the waiting image: it is what the projector would publish.
    let Some(pending) = pending.filter(|image| Version::of_image(image) >= version) else {
        return Ok(state);
    };
    if Version::of_image(&pending) == version
        && pending.context.search_attributes != state.context.search_attributes
    {
        return Err(Fault::Finding(reason::INCONSISTENT_PENDING));
    }
    Ok(pending)
}

fn is_deletion(image: &ProjectionRecord) -> bool {
    image.context.lifecycle_state == VisibilityLifecycleState::Deleted
        && image.context.memo.0.is_empty()
        && image.context.search_attributes.0.is_empty()
}

/// The image of an activity's root, when it is at the published version or newer.
pub(super) fn choose_activity(
    run: &CurrentRun,
    row: &Published,
    root: Option<ProjectionRecord>,
) -> Result<ProjectionRecord, Fault> {
    let root = root.ok_or(Fault::Finding(reason::MISSING_ACTIVITY))?;
    check_identity(run, row, &root)?;
    // The epoch orders first: a new owner may start at a lower transition count
    // without being behind what was published.
    if Version::of_image(&root) < run.version {
        return Err(Fault::Finding(reason::ACTIVITY_OLDER));
    }
    Ok(root)
}

#[cfg(test)]
#[path = "dsql_upgrade_tests.rs"]
mod tests;
