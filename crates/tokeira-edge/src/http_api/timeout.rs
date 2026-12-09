//! The deadline an HTTP API call takes from its `Grpc-Timeout` header.
//!
//! Temporal v1.31.0's HTTP API gives a call a deadline from this one header. gRPC-Gateway
//! reads it before any other header and sets the handler's context deadline from it
//! (`annotateContext`, `runtime/context.go` @ grpc-gateway v2.27.1, the version v1.31.0's
//! `go.mod` pins). The handler runs in process, so no other deadline applies. Forwarded
//! metadata named `grpc-timeout` reaches the handler as an ordinary entry that sets nothing.
//!
//! gRPC-Gateway's parse is looser than gRPC's. The count is a signed 64-bit integer of any
//! length, where gRPC allows at most eight unsigned digits. A zero count sets no deadline,
//! and a negative one has already expired. A malformed value refuses the call with
//! `InvalidArgument` `invalid grpc-timeout: <value>` (`timeoutDecode`, same file).
//!
//! The transport hands the deadline to the in-process gRPC service as a `grpc-timeout`
//! header in gRPC's own format. It writes the header when it dispatches the call, so the
//! time spent reading the body counts against the deadline, as it does in v1.31.0.

use std::time::Duration;

use super::HttpApiError;

/// The longest count gRPC's `grpc-timeout` format allows: eight digits.
const MAX_GRPC_TIMEOUT_COUNT: u128 = 99_999_999;

/// gRPC's timeout units, finest first, with the nanoseconds each holds.
const GRPC_TIMEOUT_UNITS: [(u128, char); 6] = [
    (1, 'n'),
    (1_000, 'u'),
    (1_000_000, 'm'),
    (1_000_000_000, 'S'),
    (60_000_000_000, 'M'),
    (3_600_000_000_000, 'H'),
];

/// The time a call may run, read from the first `Grpc-Timeout` header value as
/// gRPC-Gateway reads it.
///
/// `None` means no deadline: the header is absent or empty, or its count is zero.
/// `Some(Duration::ZERO)` means a deadline that has already passed, from a negative count.
///
/// # Errors
///
/// [`HttpApiError::InvalidGrpcTimeout`] carries the raw value when it is not a decimal
/// 64-bit count followed by one of the units `H`, `M`, `S`, `m`, `u` or `n`.
pub fn call_timeout(header: Option<&[u8]>) -> Result<Option<Duration>, HttpApiError> {
    let Some(raw) = header.filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    let invalid = || HttpApiError::InvalidGrpcTimeout(String::from_utf8_lossy(raw).into_owned());
    let Some((unit, count)) = raw.split_last() else {
        return Err(invalid());
    };
    let unit_nanos: i64 = match unit {
        b'H' => 3_600_000_000_000,
        b'M' => 60_000_000_000,
        b'S' => 1_000_000_000,
        b'm' => 1_000_000,
        b'u' => 1_000,
        b'n' => 1,
        _ => return Err(invalid()),
    };
    // Rust's integer parse accepts what Go's `strconv.ParseInt(s, 10, 64)` does: an
    // optional sign, then decimal digits, within the 64-bit range.
    let count = std::str::from_utf8(count)
        .ok()
        .and_then(|count| count.parse::<i64>().ok())
        .ok_or_else(invalid)?;
    // Go multiplies the count by its unit in wrapping 64-bit arithmetic, so a count too
    // large for its unit wraps instead of failing. A wrapped negative product has expired.
    let nanos = unit_nanos.wrapping_mul(count);
    Ok(match nanos {
        0 => None,
        nanos if nanos < 0 => Some(Duration::ZERO),
        nanos => Some(Duration::from_nanos(nanos.unsigned_abs())),
    })
}

/// `timeout` in gRPC's `grpc-timeout` format, which the in-process service parses.
///
/// The count has at most eight digits, in the finest unit that holds it. It is rounded up,
/// as gRPC's own encoders round, so the callee's deadline never falls before the caller's.
/// A zero timeout encodes as `0n`, which gRPC reads as a deadline that has passed.
pub fn encode_grpc_timeout(timeout: Duration) -> String {
    let nanos = timeout.as_nanos();
    for (unit_nanos, unit) in GRPC_TIMEOUT_UNITS {
        let count = nanos.div_ceil(unit_nanos);
        if count <= MAX_GRPC_TIMEOUT_COUNT {
            return format!("{count}{unit}");
        }
    }
    format!("{MAX_GRPC_TIMEOUT_COUNT}H")
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn call_timeout_reads_grpc_gateway_counts() {
        let cases: [(Option<&str>, Option<Duration>); 12] = [
            (None, None),
            (Some(""), None),
            (Some("0S"), None),
            (Some("-0n"), None),
            (Some("5S"), Some(Duration::from_secs(5))),
            (Some("+5S"), Some(Duration::from_secs(5))),
            (Some("007m"), Some(Duration::from_millis(7))),
            (Some("90M"), Some(Duration::from_secs(5_400))),
            // Longer than gRPC's eight digits.
            (Some("100000000S"), Some(Duration::from_secs(100_000_000))),
            (Some("-5S"), Some(Duration::ZERO)),
            // 2562048 hours overflow 64-bit nanoseconds and wrap negative.
            (Some("2562048H"), Some(Duration::ZERO)),
            (
                Some("9223372036854775807n"),
                Some(Duration::from_nanos(i64::MAX.unsigned_abs())),
            ),
        ];
        for (header, expected) in cases {
            assert_eq!(
                call_timeout(header.map(str::as_bytes)).expect("valid"),
                expected,
                "{header:?}"
            );
        }
    }

    #[test]
    fn call_timeout_refuses_what_grpc_gateway_refuses() {
        for value in [
            "5",
            "S",
            "5x",
            "5s",
            "1.5S",
            " 5S",
            "5 S",
            "0x5S",
            "1_000S",
            "+S",
            "--5S",
            "9223372036854775808n",
        ] {
            let error = call_timeout(Some(value.as_bytes())).expect_err(value);
            assert_eq!(error.to_string(), format!("invalid grpc-timeout: {value}"));
        }
    }

    #[test]
    fn encoding_picks_the_finest_unit_that_fits() {
        let cases = [
            (Duration::ZERO, "0n"),
            (Duration::from_nanos(99_999_999), "99999999n"),
            (Duration::from_millis(100), "100000u"),
            (Duration::from_secs(5), "5000000u"),
            (Duration::from_nanos(5_000_000_001), "5000001u"),
            (Duration::from_secs(5_400), "5400000m"),
            (Duration::from_secs(100_000_000), "1666667M"),
            (Duration::MAX, "99999999H"),
        ];
        for (timeout, expected) in cases {
            assert_eq!(encode_grpc_timeout(timeout), expected, "{timeout:?}");
        }
    }

    proptest! {
        // An encoded timeout is valid gRPC and never shorter than the timeout, nor longer
        // by a whole unit.
        #[test]
        fn encoding_rounds_up_within_one_unit(nanos in any::<u64>()) {
            let timeout = Duration::from_nanos(nanos);
            let encoded = encode_grpc_timeout(timeout);
            let (count, unit) = encoded.split_at(encoded.len() - 1);
            prop_assert!(!count.is_empty() && count.len() <= 8, "{encoded}");
            let count: u128 = count.parse().expect("decimal count");
            let unit_nanos = GRPC_TIMEOUT_UNITS
                .iter()
                .find(|(_, symbol)| unit.starts_with(*symbol))
                .map(|(unit_nanos, _)| *unit_nanos)
                .expect("gRPC unit");
            let decoded = count * unit_nanos;
            prop_assert!(decoded >= timeout.as_nanos(), "{encoded}");
            prop_assert!(decoded - timeout.as_nanos() < unit_nanos, "{encoded}");
        }
    }
}
