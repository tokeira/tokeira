//! Repository adapters must preserve overrides, including methods with defaults.
//!
//! Rust checks required methods but cannot detect an adapter accidentally using a
//! default instead of forwarding. Comparing source declarations closes that gap
//! without relying on a particular store's current overrides.

use std::collections::{BTreeMap, BTreeSet};

use syn::{ImplItem, Item, TraitItem, Type};

fn traits(source: &str) -> BTreeMap<String, BTreeSet<String>> {
    syn::parse_file(source)
        .expect("repository source parses")
        .items
        .into_iter()
        .filter_map(|item| match item {
            Item::Trait(item) => Some((
                item.ident.to_string(),
                item.items
                    .into_iter()
                    .filter_map(|item| match item {
                        TraitItem::Fn(method) => Some(method.sig.ident.to_string()),
                        _ => None,
                    })
                    .collect(),
            )),
            _ => None,
        })
        .collect()
}

fn assert_forwarding(
    source: &str,
    adapter: &str,
    declarations: &BTreeMap<String, BTreeSet<String>>,
) {
    let mut checked = 0;
    for item in syn::parse_file(source)
        .expect("adapter source parses")
        .items
    {
        let Item::Impl(item) = item else { continue };
        let Type::Path(self_type) = item.self_ty.as_ref() else {
            continue;
        };
        if !self_type
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == adapter)
        {
            continue;
        }
        let Some((_, implemented, _)) = &item.trait_ else {
            continue;
        };
        let name = implemented
            .segments
            .last()
            .expect("trait has a name")
            .ident
            .to_string();
        let Some(expected) = declarations.get(&name) else {
            continue;
        };
        let actual = item
            .items
            .iter()
            .filter_map(|item| match item {
                ImplItem::Fn(method) => Some(method.sig.ident.to_string()),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            actual, *expected,
            "{adapter} must explicitly implement every {name} method"
        );
        checked += 1;
    }
    assert!(checked > 0, "no {adapter} implementations checked");
}

#[test]
fn repository_adapters_forward_every_declared_method() {
    let api = include_str!("../../tokeira-storage/src/api.rs");
    let declarations = traits(api);
    assert_forwarding(api, "Arc", &declarations);
    assert_forwarding(
        include_str!("../../tokeira-edge/src/history_wait.rs"),
        "HistoryNotifyingRepository",
        &declarations,
    );
    for source in [
        include_str!("../../tokeira-storage/src/test_hooks/repository/run.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/lease.rs"),
    ] {
        assert_forwarding(source, "HookedRepository", &declarations);
    }
}

#[test]
#[should_panic(expected = "must explicitly implement every Store method")]
fn a_new_default_method_cannot_silently_bypass_an_adapter() {
    let source = "trait Store { fn existing(&self); fn added(&self) {} }
        impl<T: Store> Store for Arc<T> { fn existing(&self) { (**self).existing() } }";
    assert_forwarding(source, "Arc", &traits(source));
}
