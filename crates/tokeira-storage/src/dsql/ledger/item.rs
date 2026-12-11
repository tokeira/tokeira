//! The ledger's items as a store holds them, and the conditional updates that
//! change them.
//!
//! Every change to a ledger item is one [`Update`]: checks that must all hold
//! on the item as it is stored, and effects applied together when they do.
//! That is DynamoDB's `UpdateItem` with a condition expression, and both
//! stores give it exactly the meaning [`Update::apply`] gives it: the DynamoDB
//! store renders an update as one `UpdateItem`, and the in-process store
//! applies it under a lock. The policy builds updates and reads items; it
//! never touches a store, so its properties run offline against `apply`.
//!
//! Each item holds whole numbers only. An attribute missing from the item
//! reads as its field's [`Field::missing`] value, in a check as anywhere else,
//! so a check on a missing attribute holds exactly when it holds on that
//! value. DynamoDB evaluates every comparison on a missing attribute as false,
//! so the DynamoDB store renders this rule into each condition it sends (it
//! asks `attribute_not_exists` wherever the missing value would pass).

use std::{collections::BTreeMap, fmt};

/// One attribute of a ledger item.
pub(crate) trait Field: Copy + Ord + fmt::Debug + Send + Sync + 'static {
    /// Every attribute of the item, so a store can read all of them.
    const ALL: &'static [Self];
    /// The attribute's name in DynamoDB.
    fn attribute(self) -> &'static str;
    /// The value a missing attribute reads as.
    fn missing(self) -> i64;
}

/// A ledger item: whole-number attributes, any of them missing.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Item<F: Field> {
    values: BTreeMap<F, i64>,
}

impl<F: Field> Default for Item<F> {
    /// A missing item: every attribute reads as its missing value.
    fn default() -> Self {
        Self {
            values: BTreeMap::new(),
        }
    }
}

impl<F: Field> fmt::Debug for Item<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_map()
            .entries(
                self.values
                    .iter()
                    .map(|(field, value)| (field.attribute(), value)),
            )
            .finish()
    }
}

impl<F: Field> Item<F> {
    /// The attribute's value, or its missing value.
    pub(crate) fn get(&self, field: F) -> i64 {
        self.values
            .get(&field)
            .copied()
            .unwrap_or_else(|| field.missing())
    }

    /// Whether the item holds the attribute.
    pub(crate) fn has(&self, field: F) -> bool {
        self.values.contains_key(&field)
    }

    /// Record an attribute, as a store does when it reads an item.
    pub(crate) fn set(&mut self, field: F, value: i64) {
        self.values.insert(field, value);
    }
}

/// One condition on an item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Check<F> {
    /// The attribute equals the value.
    Equals(F, i64),
    /// The attribute is at least the value.
    AtLeast(F, i64),
    /// The attribute is below the value.
    Below(F, i64),
    /// The attribute lies between the two values, both included.
    Within(F, i64, i64),
    /// The item holds the attribute.
    Present(F),
    /// The item does not hold the attribute.
    Absent(F),
}

impl<F: Field> Check<F> {
    /// The field the check reads.
    pub(crate) fn field(self) -> F {
        match self {
            Self::Equals(field, _)
            | Self::AtLeast(field, _)
            | Self::Below(field, _)
            | Self::Within(field, _, _)
            | Self::Present(field)
            | Self::Absent(field) => field,
        }
    }

    /// Whether the check holds on an attribute whose value is `value`, held
    /// or not as `present` says.
    pub(crate) fn holds_on(self, value: i64, present: bool) -> bool {
        match self {
            Self::Equals(_, expected) => value == expected,
            Self::AtLeast(_, least) => value >= least,
            Self::Below(_, bound) => value < bound,
            Self::Within(_, low, high) => (low..=high).contains(&value),
            Self::Present(_) => present,
            Self::Absent(_) => !present,
        }
    }

    fn holds(self, item: &Item<F>) -> bool {
        let field = self.field();
        self.holds_on(item.get(field), item.has(field))
    }
}

/// One change an update makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Effect<F> {
    /// Set the attribute to the value.
    Set(F, i64),
    /// Add the value to the attribute, read as its missing value when absent.
    Add(F, i64),
}

impl<F: Field> Effect<F> {
    /// The field the effect writes.
    pub(crate) fn field(self) -> F {
        match self {
            Self::Set(field, _) | Self::Add(field, _) => field,
        }
    }
}

/// A conditional update of one item: every check holds and every effect
/// applies, atomically, or nothing changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Update<F> {
    pub(crate) checks: Vec<Check<F>>,
    pub(crate) effects: Vec<Effect<F>>,
}

impl<F: Field> Update<F> {
    pub(crate) fn new() -> Self {
        Self {
            checks: Vec::new(),
            effects: Vec::new(),
        }
    }

    pub(crate) fn check(mut self, check: Check<F>) -> Self {
        self.checks.push(check);
        self
    }

    pub(crate) fn effect(mut self, effect: Effect<F>) -> Self {
        // DynamoDB refuses an update that writes one attribute twice, so the
        // policy never builds one.
        debug_assert!(
            self.effects
                .iter()
                .all(|written| written.field() != effect.field()),
            "an update writes {:?} twice",
            effect.field()
        );
        self.effects.push(effect);
        self
    }

    /// Whether every check holds on `item`.
    pub(crate) fn holds(&self, item: &Item<F>) -> bool {
        self.checks.iter().all(|check| check.holds(item))
    }

    /// Apply the update to `item` if every check holds; report whether it did.
    /// Every effect reads the item as it was before the update, as DynamoDB's
    /// do.
    pub(crate) fn apply(&self, item: &mut Item<F>) -> bool {
        if !self.holds(item) {
            return false;
        }
        let before = item.clone();
        for effect in &self.effects {
            match *effect {
                Effect::Set(field, value) => item.set(field, value),
                Effect::Add(field, value) => {
                    item.set(field, before.get(field).saturating_add(value));
                }
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Probe {
        Count,
        Mark,
    }

    impl Field for Probe {
        const ALL: &'static [Self] = &[Self::Count, Self::Mark];

        fn attribute(self) -> &'static str {
            match self {
                Self::Count => "count",
                Self::Mark => "mark",
            }
        }

        fn missing(self) -> i64 {
            match self {
                Self::Count => 0,
                Self::Mark => i64::MIN,
            }
        }
    }

    #[test]
    fn a_missing_attribute_reads_as_its_missing_value_in_checks_and_additions() {
        let mut item = Item::default();
        let update = Update::new()
            .check(Check::Equals(Probe::Count, 0))
            .check(Check::Below(Probe::Mark, 5))
            .check(Check::Absent(Probe::Mark))
            .effect(Effect::Add(Probe::Count, 3));
        assert!(update.apply(&mut item));
        assert_eq!(item.get(Probe::Count), 3);
        assert!(!item.has(Probe::Mark));
        assert!(!update.apply(&mut item), "the count is no longer zero");
        assert_eq!(item.get(Probe::Count), 3, "a failed check changes nothing");
    }
}
