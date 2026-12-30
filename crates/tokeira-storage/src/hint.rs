//! Compile-time send seam shared by components that announce durable work.
//!
//! The production expansion is only the original send. Descriptions and owned
//! callbacks are evaluated only when a fixture has attached a gate.

/// Perform the original send, or hand its owned equivalent to a fixture gate.
///
/// `hint` and `delivery` must have no effects besides describing and owning the
/// send. The callback must not capture a borrowed resource or a lock guard.
/// Unkeyed sends are observed with an inert delivery after the original inline
/// send, so incomplete instrumentation cannot silently lose work. A gate whose
/// `takes_unkeyed` is true decides about them too.
#[macro_export]
macro_rules! send_hint {
    ($gate:expr, $hint:expr, $delivery:expr, $direct:expr $(,)?) => {{
        #[cfg(any(test, feature = "test-support"))]
        {
            if let Some(gate) = $gate {
                let hint = $hint;
                let delivery = if hint.task.is_some() || gate.takes_unkeyed() {
                    $crate::test_hooks::HintDelivery::new($delivery)
                } else {
                    $direct;
                    $crate::test_hooks::HintDelivery::new(|| {})
                };
                gate.send(hint, delivery);
            } else {
                $direct;
            }
        }
        #[cfg(not(any(test, feature = "test-support")))]
        {
            $direct;
        }
    }};
}

/// Gate an `Arc<Notify>` send without cloning it on the ordinary path.
/// Resource expressions are evaluated only when a gate is attached.
#[macro_export]
macro_rules! notify_hint {
    ($gate:expr, $notify:expr, $method:ident, $kind:expr, $recipient:expr, $work:expr, $rediscovery:expr $(,)?) => {
        $crate::send_hint!(
            $gate,
            $crate::test_hooks::Hint::new($kind, $recipient, $work, $rediscovery),
            {
                let notify = $notify.clone();
                move || notify.$method()
            },
            $notify.$method()
        )
    };
}
