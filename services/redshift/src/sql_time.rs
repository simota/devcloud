//! Date / timestamp text handling shared by the memory engine
//! (`CONVERT_TIMEZONE`) and UNLOAD's Parquet writer.
//!
//! Values are the PostgreSQL text forms both backends produce:
//! `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS[.ffffff]`, optionally followed by a UTC
//! offset (`+09`, `+09:00`, `-05:30`, `Z`) for `timestamptz`.

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        _ => 31,
    }
}

fn parse_fixed_digits(text: &str, len: usize) -> Option<u32> {
    if text.len() != len || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// `YYYY-MM-DD` → days since the Unix epoch.
pub fn parse_date_days(text: &str) -> Option<i64> {
    let mut parts = text.trim().splitn(3, '-');
    let year = i64::from(parse_fixed_digits(parts.next()?, 4)?);
    let month = parse_fixed_digits(parts.next()?, 2)?;
    let day = parse_fixed_digits(parts.next()?, 2)?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

/// A parsed timestamp: microseconds since the epoch of the wall-clock value
/// as written, plus the UTC offset (seconds east) when the text carried one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedTimestamp {
    pub local_micros: i64,
    pub offset_secs: Option<i64>,
}

impl ParsedTimestamp {
    /// The instant in UTC (the wall-clock value when no offset was given).
    pub fn utc_micros(&self) -> i64 {
        self.local_micros - self.offset_secs.unwrap_or(0) * MICROS_PER_SECOND
    }
}

/// Parses `YYYY-MM-DD[( |T)HH:MM[:SS[.f{1,6}]]][offset]`.
pub fn parse_timestamp(text: &str) -> Option<ParsedTimestamp> {
    let text = text.trim();
    if text.len() < 10 || !text.is_char_boundary(10) {
        return None;
    }
    let days = parse_date_days(&text[..10])?;
    let rest = &text[10..];
    if rest.is_empty() {
        return Some(ParsedTimestamp {
            local_micros: days * SECONDS_PER_DAY * MICROS_PER_SECOND,
            offset_secs: None,
        });
    }
    let rest = rest.strip_prefix([' ', 'T'])?;
    let offset_at = rest.find(['+', '-', 'Z', 'z']).unwrap_or(rest.len());
    let (clock, offset) = rest.split_at(offset_at);
    let clock_micros = parse_clock_micros(clock.trim_end())?;
    let offset_secs = if offset.is_empty() {
        None
    } else {
        Some(parse_utc_offset(offset)?)
    };
    Some(ParsedTimestamp {
        local_micros: days * SECONDS_PER_DAY * MICROS_PER_SECOND + clock_micros,
        offset_secs,
    })
}

/// `HH:MM[:SS[.f{1,6}]]` → microseconds since midnight.
pub(crate) fn parse_clock_micros(clock: &str) -> Option<i64> {
    let (hms, fraction) = match clock.split_once('.') {
        Some((hms, fraction)) => (hms, Some(fraction)),
        None => (clock, None),
    };
    let mut parts = hms.split(':');
    let hour = parse_fixed_digits(parts.next()?, 2)?;
    let minute = parse_fixed_digits(parts.next()?, 2)?;
    let second = match parts.next() {
        Some(s) => parse_fixed_digits(s, 2)?,
        None => 0,
    };
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut micros = 0i64;
    if let Some(fraction) = fraction {
        if fraction.is_empty()
            || fraction.len() > 6
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        micros = format!("{fraction:0<6}").parse().ok()?;
    }
    Some(
        (i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)) * MICROS_PER_SECOND
            + micros,
    )
}

/// `Z`, `+HH`, `+HHMM`, `+HH:MM`, `+HH:MM:SS` (and `-`) → seconds east of UTC.
pub(crate) fn parse_utc_offset(text: &str) -> Option<i64> {
    if text.eq_ignore_ascii_case("z") {
        return Some(0);
    }
    let sign = match text.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &text[1..];
    let (hours, minutes, seconds) = if body.contains(':') {
        let mut parts = body.split(':');
        let h = parse_fixed_digits(parts.next()?, 2)?;
        let m = parse_fixed_digits(parts.next()?, 2)?;
        let s = match parts.next() {
            Some(s) => parse_fixed_digits(s, 2)?,
            None => 0,
        };
        if parts.next().is_some() {
            return None;
        }
        (h, m, s)
    } else if body.len() == 4 {
        (
            parse_fixed_digits(&body[..2], 2)?,
            parse_fixed_digits(&body[2..], 2)?,
            0,
        )
    } else {
        (parse_fixed_digits(body, 2)?, 0, 0)
    };
    Some(sign * (i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds)))
}

/// Formats epoch microseconds the way PostgreSQL prints a `timestamp`:
/// `YYYY-MM-DD HH:MM:SS`, with the fraction only when non-zero and its
/// trailing zeros trimmed.
pub fn format_timestamp(micros: i64) -> String {
    let days = micros.div_euclid(SECONDS_PER_DAY * MICROS_PER_SECOND);
    format!(
        "{} {}",
        format_date(days),
        format_clock(micros.rem_euclid(SECONDS_PER_DAY * MICROS_PER_SECOND))
    )
}

/// Days since the Unix epoch → `YYYY-MM-DD`.
pub fn format_date(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Microseconds since midnight → `HH:MM:SS`, with the fraction only when
/// non-zero and its trailing zeros trimmed (hours are not wrapped at 24).
pub fn format_clock(micros: i64) -> String {
    let secs = micros.div_euclid(MICROS_PER_SECOND);
    let fraction = micros.rem_euclid(MICROS_PER_SECOND);
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    );
    if fraction != 0 {
        let digits = format!("{fraction:06}");
        out.push('.');
        out.push_str(digits.trim_end_matches('0'));
    }
    out
}

/// UTC offset in seconds for the fixed-offset (no daylight saving) time zones
/// the memory engine's `CONVERT_TIMEZONE` supports. Zones with DST need the
/// PostgreSQL backend, which uses the real tz database.
pub fn fixed_timezone_offset(name: &str) -> Option<i64> {
    let hours = |h: i64| Some(h * 3600);
    match name.trim().to_ascii_lowercase().as_str() {
        "utc" | "gmt" | "etc/utc" | "etc/gmt" | "uct" | "universal" | "zulu" | "z" => hours(0),
        "asia/tokyo" | "japan" | "jst" | "asia/seoul" | "rok" | "kst" => hours(9),
        "asia/shanghai" | "prc" | "asia/hong_kong" | "asia/taipei" | "asia/singapore"
        | "singapore" | "asia/manila" | "australia/perth" => hours(8),
        "asia/bangkok" | "asia/jakarta" | "asia/ho_chi_minh" => hours(7),
        "asia/kolkata" | "asia/calcutta" => Some(5 * 3600 + 1800),
        "asia/dubai" => hours(4),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_round_trips_through_epoch_days() {
        assert_eq!(parse_date_days("1970-01-01"), Some(0));
        assert_eq!(parse_date_days("2026-12-01"), Some(20_788));
        assert_eq!(parse_date_days("1969-12-31"), Some(-1));
        assert_eq!(parse_date_days("2024-02-29"), Some(19_782));
        assert_eq!(parse_date_days("2026-02-29"), None);
        assert_eq!(parse_date_days("2026-13-01"), None);
        assert_eq!(civil_from_days(20_788), (2026, 12, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }

    #[test]
    fn timestamp_parses_fraction_and_offsets() {
        let ts = parse_timestamp("2026-09-03 08:59:59.123456").unwrap();
        assert_eq!(ts.offset_secs, None);
        assert_eq!(ts.local_micros, 1_788_425_999_123_456);
        assert_eq!(
            format_timestamp(ts.local_micros),
            "2026-09-03 08:59:59.123456"
        );

        let tz = parse_timestamp("2026-09-03 08:59:59.5+09").unwrap();
        assert_eq!(tz.offset_secs, Some(9 * 3600));
        assert_eq!(format_timestamp(tz.utc_micros()), "2026-09-02 23:59:59.5");
        assert_eq!(
            parse_timestamp("2026-09-03T08:59:59-05:30")
                .unwrap()
                .offset_secs,
            Some(-(5 * 3600 + 1800))
        );
        assert_eq!(parse_timestamp("2026-09-03Z"), None);
        assert_eq!(
            parse_timestamp("2026-09-03").unwrap().local_micros,
            parse_date_days("2026-09-03").unwrap() * 86_400_000_000
        );
        assert_eq!(parse_timestamp("2026-09-03 24:00:00"), None);
        assert_eq!(parse_timestamp("2026-09-03 08:59:59.1234567"), None);
        assert_eq!(format_timestamp(-1), "1969-12-31 23:59:59.999999");
    }
}
