//! The deadline that crosses a hop.
//!
//! A deadline set at the edge is only worth anything if the service three
//! hops in knows about it. Without it the edge gives up, the caller sees an
//! error, and every service behind it carries on doing work nobody is
//! waiting for, which is how a slow dependency takes down everything in
//! front of it.
//!
//! The header is `grpc-timeout` whatever the protocol underneath. gRPC
//! defined it, every gRPC server already honours it, and a mesh is rarely
//! all one protocol: an HTTP gateway in front of a gRPC service has the
//! same deadline to pass on and nothing else standard to pass it in. A
//! server that does not know the header ignores it.
//!
//! The wire format is up to eight digits and a unit character: `H` hours,
//! `M` minutes, `S` seconds, `m` milliseconds, `u` microseconds, `n`
//! nanoseconds.

use std::time::Duration;

use http::HeaderMap;

/// The header a deadline travels in.
pub const DEADLINE_HEADER: &str = "grpc-timeout";

/// Render a duration as a `grpc-timeout` value.
///
/// The finest unit whose number still fits in the eight digits the wire
/// format allows, so a short deadline goes out in nanoseconds and a long
/// one moves up through microseconds, milliseconds, seconds and minutes.
pub fn encode_timeout(d: Duration) -> String {
    const MAX: u128 = 99_999_999;
    let nanos = d.as_nanos();
    if nanos <= MAX {
        return format!("{nanos}n");
    }
    let micros = d.as_micros();
    if micros <= MAX {
        return format!("{micros}u");
    }
    let millis = d.as_millis();
    if millis <= MAX {
        return format!("{millis}m");
    }
    let secs = d.as_secs() as u128;
    if secs <= MAX {
        return format!("{secs}S");
    }
    format!("{}M", (d.as_secs() / 60).min(MAX as u64))
}

/// Read a `grpc-timeout` value. `None` for anything malformed, which is
/// treated as no deadline rather than a rejected call.
pub fn parse_timeout(value: &str) -> Option<Duration> {
    let value = value.trim();
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u64 = digits.parse().ok()?;
    let d = match unit {
        "H" => Duration::from_secs(n.checked_mul(3600)?),
        "M" => Duration::from_secs(n.checked_mul(60)?),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    };
    Some(d)
}

/// How long the caller of this request is still prepared to wait.
pub fn remaining_from_headers(headers: &HeaderMap) -> Option<Duration> {
    headers
        .get(DEADLINE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_timeout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_round_trips_the_units_that_matter() {
        for d in [
            Duration::from_millis(1),
            Duration::from_millis(250),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_micros(1500),
        ] {
            let encoded = encode_timeout(d);
            assert_eq!(parse_timeout(&encoded), Some(d), "{encoded}");
            assert!(encoded.len() <= 9, "{encoded} is over the wire limit");
        }
    }

    #[test]
    fn a_long_deadline_moves_to_a_coarser_unit_and_still_fits() {
        let encoded = encode_timeout(Duration::from_secs(3600));
        assert!(encoded.len() <= 9, "{encoded}");
        assert_eq!(parse_timeout(&encoded), Some(Duration::from_secs(3600)));
    }

    #[test]
    fn rubbish_is_no_deadline_not_a_rejected_call() {
        assert_eq!(parse_timeout(""), None);
        assert_eq!(parse_timeout("m"), None);
        assert_eq!(parse_timeout("10x"), None);
        assert_eq!(parse_timeout("999999999m"), None);
        assert_eq!(parse_timeout("-5m"), None);
    }
}
