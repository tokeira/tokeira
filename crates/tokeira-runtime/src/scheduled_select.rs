//! Deterministic branch polling only for an explicitly scheduled manual stack.
//!
//! The production expansion is the original randomized Tokio selection. Stable
//! polling in fixtures removes Tokio's private RNG from observations before a
//! future reaches its next instrumented store boundary.

macro_rules! scheduled_select {
    ($scheduled:expr; $($branches:tt)*) => {{
        #[cfg(feature = "test-support")]
        {
            if $scheduled {
                tokio::select! { biased; $($branches)* }
            } else {
                tokio::select! { $($branches)* }
            }
        }
        #[cfg(not(feature = "test-support"))]
        { tokio::select! { $($branches)* } }
    }};
}

pub(crate) use scheduled_select;
