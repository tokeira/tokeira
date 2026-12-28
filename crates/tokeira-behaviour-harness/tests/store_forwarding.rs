//! Repository adapters must preserve overrides, including methods with defaults.
//!
//! Rust checks required methods but cannot detect an adapter accidentally using a
//! default instead of forwarding. Comparing source declarations closes that gap
//! without relying on a particular store's current overrides.

use std::collections::{BTreeMap, BTreeSet};

use syn::{Block, Expr, ImplItem, Item, Member, Stmt, TraitItem, Type};

fn forwarded_calls(block: &Block, method: &syn::Ident) -> usize {
    block
        .stmts
        .iter()
        .map(|statement| match statement {
            Stmt::Local(local) => local
                .init
                .as_ref()
                .map_or(0, |init| calls_in(&init.expr, method)),
            Stmt::Expr(expression, _) => calls_in(expression, method),
            _ => 0,
        })
        .sum()
}

fn calls_in(expression: &Expr, method: &syn::Ident) -> usize {
    match expression {
        Expr::MethodCall(call) => {
            let forwarded = call.method == *method
                && matches!(call.receiver.as_ref(),
                Expr::Field(field) if field.member == Member::Named(syn::Ident::new("inner", method.span()))
                    && matches!(field.base.as_ref(), Expr::Path(path) if path.path.is_ident("self")));
            usize::from(forwarded)
                + calls_in(&call.receiver, method)
                + call
                    .args
                    .iter()
                    .map(|arg| calls_in(arg, method))
                    .sum::<usize>()
        }
        Expr::Call(call) => {
            calls_in(&call.func, method)
                + call
                    .args
                    .iter()
                    .map(|arg| calls_in(arg, method))
                    .sum::<usize>()
        }
        Expr::Await(value) => calls_in(&value.base, method),
        Expr::Try(value) => calls_in(&value.expr, method),
        Expr::Async(value) => forwarded_calls(&value.block, method),
        Expr::Block(value) => forwarded_calls(&value.block, method),
        Expr::Closure(value) => calls_in(&value.body, method),
        Expr::Paren(value) => calls_in(&value.expr, method),
        Expr::Return(value) => value.expr.as_ref().map_or(0, |expr| calls_in(expr, method)),
        Expr::If(value) => {
            calls_in(&value.cond, method)
                + forwarded_calls(&value.then_branch, method)
                + value
                    .else_branch
                    .as_ref()
                    .map_or(0, |(_, expr)| calls_in(expr, method))
        }
        Expr::Match(value) => {
            calls_in(&value.expr, method)
                + value
                    .arms
                    .iter()
                    .map(|arm| calls_in(&arm.body, method))
                    .sum::<usize>()
        }
        _ => 0,
    }
}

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
) -> BTreeSet<String> {
    let mut checked = BTreeSet::new();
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
        if adapter.starts_with("Hooked") {
            for item in &item.items {
                if let ImplItem::Fn(method) = item {
                    assert_eq!(
                        forwarded_calls(&method.block, &method.sig.ident),
                        1,
                        "{name}::{} must forward exactly once",
                        method.sig.ident
                    );
                }
            }
        }
        assert!(checked.insert(name));
    }
    assert!(!checked.is_empty(), "no {adapter} implementations checked");
    checked
}

#[test]
fn repository_adapters_forward_every_declared_method() {
    let api = include_str!("../../tokeira-storage/src/api.rs");
    let mut declarations = traits(api);
    declarations.extend(traits(include_str!("../../tokeira-storage/src/chasm.rs")));
    declarations.extend(traits(include_str!(
        "../../tokeira-storage/src/worker_compute.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-storage/src/batch_operation.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-storage/src/schedule.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-projection/src/store.rs"
    )));
    declarations.extend(traits(include_str!("../../tokeira-projection/src/sink.rs")));
    declarations.extend(traits(include_str!(
        "../../tokeira-storage/src/namespace.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-edge/src/namespace_cache.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-edge/src/operator_service.rs"
    )));
    declarations.extend(traits(include_str!(
        "../../tokeira-storage/src/nexus_endpoint.rs"
    )));
    assert_forwarding(api, "Arc", &declarations);
    assert_forwarding(
        include_str!("../../tokeira-edge/src/history_wait.rs"),
        "HistoryNotifyingRepository",
        &declarations,
    );
    let mut hooked = BTreeSet::new();
    for source in [
        include_str!("../../tokeira-storage/src/test_hooks/repository/run.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/lease.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/control_plane.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/chasm.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/worker_compute.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/batch_operation.rs"),
        include_str!("../../tokeira-storage/src/test_hooks/repository/schedule.rs"),
    ] {
        hooked.extend(assert_forwarding(source, "HookedRepository", &declarations));
    }
    hooked.extend(assert_forwarding(
        include_str!("../../tokeira-projection/src/test_hooks.rs"),
        "HookedVisibility",
        &declarations,
    ));
    hooked.extend(assert_forwarding(
        include_str!("../../tokeira-edge/src/store_hooks.rs"),
        "HookedControlPlane",
        &declarations,
    ));
    hooked.extend(assert_forwarding(
        include_str!("../../tokeira-runtime/src/nexus_store_hooks.rs"),
        "HookedNexusEndpoints",
        &declarations,
    ));
    assert_eq!(
        hooked,
        [
            "RunRepository",
            "LeaseRepository",
            "ProjectionLog",
            "TaskQueueConfigRepository",
            "WorkerDeploymentRepository",
            "WorkerTaskProvenanceStore",
            "ChasmNodeRepository",
            "WorkerComputeRepository",
            "BatchOperationRepository",
            "ScheduleRepository",
            "VisibilityStore",
            "ProjectionSink",
            "NamespaceCache",
            "NamespaceRepository",
            "OperatorApi",
            "NexusEndpointStore"
        ]
        .map(String::from)
        .into()
    );
}

#[test]
#[should_panic(expected = "must explicitly implement every Store method")]
fn a_new_default_method_cannot_silently_bypass_an_adapter() {
    let source = "trait Store { fn existing(&self); fn added(&self) {} }
        impl<T: Store> Store for Arc<T> { fn existing(&self) { (**self).existing() } }";
    assert_forwarding(source, "Arc", &traits(source));
}

#[test]
#[should_panic(expected = "must forward exactly once")]
fn duplicate_backend_invocation_cannot_hide_behind_a_complete_method_set() {
    let source = "trait Store { fn read(&self); }
        impl<T: Store> Store for HookedRepository<T> {
            fn read(&self) { self.inner.read(); self.inner.read(); }
        }";
    assert_forwarding(source, "HookedRepository", &traits(source));
}
