//! RFC 3339 UTC formatting/parsing matching legacy `time.Time` JSON wire form,
//! dependency-free. Shared by the queue model (timestamps) and the computed
//! queue attributes (`CreatedTimestamp` etc. are UNIX seconds).

use std::time::{SystemTime, UNIX_EPOCH};

use crate::model::ZERO_TIME;

/// Current UTC time as RFC 3339 (e.g. `2026-04-30T10:00:00Z`).
pub fn now_rfc3339() -> String {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    rfc3339_from_unix(d.as_secs() as i64, d.subsec_nanos())
}

/// Formats a UNIX timestamp as RFC 3339 UTC (trailing-zero-trimmed fraction).
pub fn rfc3339_from_unix(secs: i64, nanos: u32) -> String {
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let (hour, minute, second) = (
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60,
    );
    let mut out = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        year, month, day, hour, minute, second
    );
    if nanos > 0 {
        let frac = format!("{:09}", nanos);
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

/// Parses an RFC 3339 UTC timestamp to UNIX seconds. The legacy zero time
/// (`0001-01-01T00:00:00Z`) and unparseable input both yield the legacy zero
/// `time.Time.Unix()` value (`-62135596800`), matching `time.Time{}.Unix()`.
pub fn unix_from_rfc3339(s: &str) -> i64 {
    const GO_ZERO_UNIX: i64 = -62_135_596_800;
    if s == ZERO_TIME {
        return GO_ZERO_UNIX;
    }
    parse_rfc3339_secs(s).unwrap_or(GO_ZERO_UNIX)
}

/// Total nanoseconds since the UNIX epoch for an RFC 3339 UTC timestamp, for
/// chronological comparison and arithmetic at full precision. The legacy zero time
/// and unparseable input sort oldest (`i128::MIN`).
pub fn unix_nanos_from_rfc3339(s: &str) -> i128 {
    if s.is_empty() || s == ZERO_TIME {
        return i128::MIN;
    }
    parse_rfc3339_nanos(s).unwrap_or(i128::MIN)
}

/// Mirrors legacy `time.Time.UnixMilli()` for an RFC 3339 timestamp.
pub fn unix_millis_from_rfc3339(s: &str) -> i64 {
    (unix_nanos_from_rfc3339(s) / 1_000_000) as i64
}

/// Returns the RFC 3339 timestamp `seconds` after `base` (RFC3339Nano form,
/// trailing-zero-trimmed fraction), mirroring `t.Add(d).UTC()`.
pub fn add_seconds(base: &str, seconds: i64) -> String {
    let nanos = unix_nanos_from_rfc3339(base) + (seconds as i128) * 1_000_000_000;
    let total_secs = (nanos.div_euclid(1_000_000_000)) as i64;
    let frac = (nanos.rem_euclid(1_000_000_000)) as u32;
    rfc3339_from_unix(total_secs, frac)
}

/// `true` when `a` is strictly before `b` (mirrors `a.Before(b)`).
pub fn before(a: &str, b: &str) -> bool {
    unix_nanos_from_rfc3339(a) < unix_nanos_from_rfc3339(b)
}

/// `true` when the RFC 3339 timestamp is the legacy zero time (or empty).
pub fn is_zero(s: &str) -> bool {
    s.is_empty() || s == ZERO_TIME
}

fn parse_rfc3339_nanos(s: &str) -> Option<i128> {
    if let Some(n) = parse_canonical_nanos(s.as_bytes()) {
        return Some(n);
    }
    parse_rfc3339_nanos_general(s)
}

/// Allocation-free fast path for the exact shape `now_rfc3339` /
/// `rfc3339_from_unix` produce (`YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z`). Returns
/// `None` for anything else, which then takes the general parser; for every
/// input it accepts it returns exactly what the general parser would.
/// Timestamps are parsed for every message on every queue scan, so this is
/// on the hot path of send/receive.
fn parse_canonical_nanos(b: &[u8]) -> Option<i128> {
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let mut v = 0i64;
        for &c in &b[range] {
            if !c.is_ascii_digit() {
                return None;
            }
            v = v * 10 + i64::from(c - b'0');
        }
        Some(v)
    };
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hour, minute, second) = (num(11..13)?, num(14..16)?, num(17..19)?);
    let nanos: i128 = match &b[19..] {
        [b'Z'] => 0,
        [b'.', frac @ .., b'Z'] if (1..=9).contains(&frac.len()) => {
            let mut v: i128 = 0;
            for &c in frac {
                if !c.is_ascii_digit() {
                    return None;
                }
                v = v * 10 + i128::from(c - b'0');
            }
            v * 10i128.pow(9 - frac.len() as u32)
        }
        _ => return None,
    };
    let secs = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
    Some((secs as i128) * 1_000_000_000 + nanos)
}

fn parse_rfc3339_nanos_general(s: &str) -> Option<i128> {
    let (date, rest) = s.split_once('T')?;
    let time = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z'))?;
    let mut dp = date.split('-');
    let year: i64 = dp.next()?.parse().ok()?;
    let month: i64 = dp.next()?.parse().ok()?;
    let day: i64 = dp.next()?.parse().ok()?;
    if dp.next().is_some() {
        return None;
    }
    let (hms, frac) = match time.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (time, None),
    };
    let mut tp = hms.split(':');
    let hour: i64 = tp.next()?.parse().ok()?;
    let minute: i64 = tp.next()?.parse().ok()?;
    let second: i64 = tp.next()?.parse().ok()?;
    let secs = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
    let nanos = match frac {
        None => 0i128,
        Some(f) => {
            if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let mut digits = f.to_string();
            digits.truncate(9);
            while digits.len() < 9 {
                digits.push('0');
            }
            digits.parse::<i128>().ok()?
        }
    };
    Some((secs as i128) * 1_000_000_000 + nanos)
}

fn parse_rfc3339_secs(s: &str) -> Option<i64> {
    let (date, rest) = s.split_once('T')?;
    let time = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z'))?;
    let mut dp = date.split('-');
    let year: i64 = dp.next()?.parse().ok()?;
    let month: i64 = dp.next()?.parse().ok()?;
    let day: i64 = dp.next()?.parse().ok()?;
    if dp.next().is_some() {
        return None;
    }
    let hms = time.split_once('.').map(|(h, _)| h).unwrap_or(time);
    let mut tp = hms.split(':');
    let hour: i64 = tp.next()?.parse().ok()?;
    let minute: i64 = tp.next()?.parse().ok()?;
    let second: i64 = tp.next()?.parse().ok()?;
    Some(days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod fast_parse_tests {
    use super::*;

    #[test]
    fn canonical_fast_path_matches_general_parser() {
        let mut inputs: Vec<String> = vec![
            "2026-04-30T10:00:00Z".into(),
            "2026-04-30T10:00:00.5Z".into(),
            "2026-04-30T10:00:00.123456789Z".into(),
            "2026-04-30T10:00:00.1234567891Z".into(),
            "1970-01-01T00:00:00Z".into(),
            "0001-01-01T00:00:00Z".into(),
            "2026-04-30T10:00:00z".into(),
            "2026-04-30T10:00:00.Z".into(),
            "2026-4-30T10:00:00Z".into(),
            "2026-04-30 10:00:00Z".into(),
            "2026-04-30T10:00:00+00:00".into(),
            "2026-04-30T10:00:0aZ".into(),
            "".into(),
        ];
        for secs in [0i64, 1, 86_399, 951_782_400, 1_780_000_000, 4_102_444_799] {
            for nanos in [0u32, 1, 10, 500_000_000, 123_456_789, 999_999_999] {
                inputs.push(rfc3339_from_unix(secs, nanos));
            }
        }
        for s in &inputs {
            if let Some(fast) = parse_canonical_nanos(s.as_bytes()) {
                assert_eq!(Some(fast), parse_rfc3339_nanos_general(s), "{s}");
            }
            assert_eq!(
                parse_rfc3339_nanos(s),
                parse_rfc3339_nanos_general(s),
                "{s}"
            );
        }
    }
}
