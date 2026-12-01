//! TIMESTAMP / DATE values: parsing the spellings stored rows carry, ordering
//! them as instants / dates, and encoding TIMESTAMP cells on the wire.
//!
//! Stored rows keep the TIMESTAMP text a client inserted or a loader read
//! (RFC 3339 with `Z` or an offset, `YYYY-MM-DD HH:MM:SS[.ffffff][ UTC|±hh:mm]`,
//! a bare date, or epoch seconds). BigQuery's REST API encodes TIMESTAMP cells
//! as float seconds in Java `Double.toString` form (`1.7883972E9`), or as
//! integer microseconds when the caller sets `formatOptions.useInt64Timestamp`
//! (what google-cloud-bigquery for Python always requests).

use serde_json::Value;

use crate::model::{QueryResponse, TableDataRow, TableFieldSchema};
use crate::responses::default_string;
use crate::validation::Query;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// Days since 1970-01-01 for a proleptic Gregorian date, Howard Hinnant's
/// algorithm.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Days since 1970-01-01 → (year, month, day), Howard Hinnant's algorithm.
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn at_end(&self) -> bool {
        self.pos == self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            return true;
        }
        false
    }

    fn skip_spaces(&mut self) {
        while self.peek() == Some(b' ') {
            self.pos += 1;
        }
    }

    /// Reads `min..=max` ASCII digits; `None` if fewer than `min` are present.
    fn digits(&mut self, min: usize, max: usize) -> Option<(i64, usize)> {
        let start = self.pos;
        let mut value = 0i64;
        while self.pos - start < max {
            match self.peek() {
                Some(byte @ b'0'..=b'9') => {
                    value = value * 10 + i64::from(byte - b'0');
                    self.pos += 1;
                }
                _ => break,
            }
        }
        let count = self.pos - start;
        (count >= min).then_some((value, count))
    }

    fn number(&mut self, min: usize, max: usize) -> Option<i64> {
        self.digits(min, max).map(|(value, _)| value)
    }

    fn rest_eq_ignore_case(&self, text: &str) -> bool {
        self.bytes[self.pos..].eq_ignore_ascii_case(text.as_bytes())
    }
}

fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `YYYY-[M]M-[D]D` → days since the epoch.
fn parse_date_prefix(cursor: &mut Cursor) -> Option<i64> {
    let year = cursor.number(4, 4)?;
    if !cursor.eat(b'-') {
        return None;
    }
    let month = cursor.number(1, 2)?;
    if !cursor.eat(b'-') {
        return None;
    }
    let day = cursor.number(1, 2)?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

/// A DATE literal (`YYYY-MM-DD`) → days since the epoch.
pub(crate) fn parse_date_days(text: &str) -> Option<i64> {
    let mut cursor = Cursor {
        bytes: text.trim().as_bytes(),
        pos: 0,
    };
    let days = parse_date_prefix(&mut cursor)?;
    cursor.at_end().then_some(days)
}

/// A TIMESTAMP spelling → microseconds since the Unix epoch (UTC). Accepts
/// epoch seconds (`1788397200`, `1.7883972E9`), a bare date (midnight UTC),
/// and date-times with a `T` or space separator, up to nine fractional digits
/// (truncated to microseconds), and an optional `Z`, `UTC`, or `±hh[:mm]`
/// zone. Named time zones are not resolved.
pub(crate) fn parse_timestamp_micros(text: &str) -> Option<i64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(seconds) = text.parse::<f64>() {
        return seconds_to_micros(seconds);
    }
    let mut cursor = Cursor {
        bytes: text.as_bytes(),
        pos: 0,
    };
    let days = parse_date_prefix(&mut cursor)?;
    if cursor.at_end() {
        return Some(days * MICROS_PER_DAY);
    }
    if !(cursor.eat(b'T') || cursor.eat(b't') || cursor.eat(b' ')) {
        return None;
    }
    let hour = cursor.number(1, 2)?;
    if !cursor.eat(b':') {
        return None;
    }
    let minute = cursor.number(2, 2)?;
    let mut second = 0;
    let mut fraction_micros = 0;
    if cursor.eat(b':') {
        second = cursor.number(2, 2)?;
        if cursor.eat(b'.') {
            let (fraction, count) = cursor.digits(1, 9)?;
            fraction_micros = if count <= 6 {
                fraction * 10i64.pow((6 - count) as u32)
            } else {
                fraction / 10i64.pow((count - 6) as u32)
            };
        }
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    cursor.skip_spaces();
    let offset_seconds = parse_zone(&mut cursor)?;
    Some(
        days * MICROS_PER_DAY
            + (hour * 3_600 + minute * 60 + second - offset_seconds) * MICROS_PER_SECOND
            + fraction_micros,
    )
}

/// Zone suffix → offset from UTC in seconds (`None` ≙ unsupported zone).
fn parse_zone(cursor: &mut Cursor) -> Option<i64> {
    if cursor.at_end() {
        return Some(0);
    }
    if cursor.rest_eq_ignore_case("Z") || cursor.rest_eq_ignore_case("UTC") {
        return Some(0);
    }
    let sign = match cursor.peek()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    cursor.pos += 1;
    let hours = cursor.number(1, 2)?;
    cursor.eat(b':');
    let minutes = if cursor.at_end() {
        0
    } else {
        cursor.number(2, 2)?
    };
    if !cursor.at_end() || hours > 14 || minutes > 59 {
        return None;
    }
    Some(sign * (hours * 3_600 + minutes * 60))
}

fn seconds_to_micros(seconds: f64) -> Option<i64> {
    let micros = (seconds * MICROS_PER_SECOND as f64).round();
    (micros.is_finite() && micros.abs() < i64::MAX as f64).then_some(micros as i64)
}

/// A stored raw JSON TIMESTAMP cell (JSON string, or epoch-seconds number) →
/// microseconds since the epoch.
pub(crate) fn raw_timestamp_micros(raw: &str) -> Option<i64> {
    match serde_json::from_str::<Value>(raw).ok()? {
        Value::String(text) => parse_timestamp_micros(&text),
        Value::Number(number) => seconds_to_micros(number.as_f64()?),
        _ => None,
    }
}

/// A stored raw JSON DATE cell → days since the epoch.
pub(crate) fn raw_date_days(raw: &str) -> Option<i64> {
    parse_date_days(&serde_json::from_str::<String>(raw).ok()?)
}

/// Canonical, fixed-width TIMESTAMP text (`2026-09-03 01:00:00.500000 UTC`);
/// for years 1000–9999 it sorts lexically in instant order.
pub(crate) fn format_timestamp_canonical(micros: i64) -> String {
    let days = micros.div_euclid(MICROS_PER_DAY);
    let of_day = micros.rem_euclid(MICROS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let seconds = of_day / MICROS_PER_SECOND;
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:06} UTC",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        of_day % MICROS_PER_SECOND
    )
}

/// Canonical DATE text (`2026-09-03`).
pub(crate) fn format_date(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// BigQuery's default TIMESTAMP cell: seconds as a Java `Double.toString`
/// rendering (`1.7883972E9`, `1.788397200123456E9`).
pub(crate) fn format_float_seconds(micros: i64) -> String {
    let seconds = micros as f64 / MICROS_PER_SECOND as f64;
    if seconds == 0.0 {
        return "0.0".to_string();
    }
    if (1e-3..1e7).contains(&seconds.abs()) {
        let plain = format!("{seconds}");
        return if plain.contains('.') {
            plain
        } else {
            format!("{plain}.0")
        };
    }
    let scientific = format!("{seconds:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("`{:e}` output has an exponent");
    if mantissa.contains('.') {
        format!("{mantissa}E{exponent}")
    } else {
        format!("{mantissa}.0E{exponent}")
    }
}

/// `formatOptions.useInt64Timestamp=true` on a `getQueryResults` /
/// `tabledata.list` request.
pub(crate) fn int64_timestamp_requested(query: &Query) -> bool {
    query
        .get("formatOptions.useInt64Timestamp")
        .eq_ignore_ascii_case("true")
}

/// [`encode_timestamp_cells`] over a query response's rows.
pub(crate) fn encode_query_response_timestamps(
    response: &mut QueryResponse,
    use_int64_timestamp: bool,
) {
    encode_timestamp_cells(
        &response.schema.fields,
        &mut response.rows,
        use_int64_timestamp,
    );
}

/// Re-encodes the TIMESTAMP cells of response rows (top-level, REPEATED, and
/// RECORD sub-fields) as integer microseconds (`use_int64_timestamp`) or
/// float seconds. Cells whose text is not a recognised TIMESTAMP are left as
/// stored.
pub(crate) fn encode_timestamp_cells(
    fields: &[TableFieldSchema],
    rows: &mut [TableDataRow],
    use_int64_timestamp: bool,
) {
    if !fields.iter().any(contains_timestamp) {
        return;
    }
    for row in rows {
        for (field, cell) in fields.iter().zip(row.f.iter_mut()) {
            encode_value(&mut cell.v, field, use_int64_timestamp);
        }
    }
}

fn field_type(field: &TableFieldSchema) -> String {
    default_string(field.field_type.clone(), "STRING").to_ascii_uppercase()
}

fn is_record(field: &TableFieldSchema) -> bool {
    matches!(field_type(field).as_str(), "RECORD" | "STRUCT")
}

fn contains_timestamp(field: &TableFieldSchema) -> bool {
    field_type(field) == "TIMESTAMP" || field.fields.iter().any(contains_timestamp)
}

fn encode_value(value: &mut Value, field: &TableFieldSchema, use_int64_timestamp: bool) {
    if !contains_timestamp(field) {
        return;
    }
    if field.mode.eq_ignore_ascii_case("REPEATED") {
        if let Value::Array(items) = value {
            for item in items {
                let element = match item {
                    Value::Object(wrapper) if wrapper.len() == 1 && wrapper.contains_key("v") => {
                        wrapper.get_mut("v").expect("checked key")
                    }
                    other => other,
                };
                encode_scalar_or_record(element, field, use_int64_timestamp);
            }
        }
        return;
    }
    encode_scalar_or_record(value, field, use_int64_timestamp);
}

fn encode_scalar_or_record(value: &mut Value, field: &TableFieldSchema, use_int64_timestamp: bool) {
    if is_record(field) {
        let Value::Object(object) = value else {
            return;
        };
        if let Some(Value::Array(cells)) = object.get_mut("f") {
            for (sub_field, cell) in field.fields.iter().zip(cells.iter_mut()) {
                if let Some(inner) = cell.get_mut("v") {
                    encode_value(inner, sub_field, use_int64_timestamp);
                }
            }
            return;
        }
        for sub_field in &field.fields {
            if let Some(inner) = object.get_mut(&sub_field.name) {
                encode_value(inner, sub_field, use_int64_timestamp);
            }
        }
        return;
    }
    let micros = match value {
        Value::String(text) => parse_timestamp_micros(text),
        Value::Number(number) => number.as_f64().and_then(seconds_to_micros),
        _ => None,
    };
    if let Some(micros) = micros {
        *value = Value::String(if use_int64_timestamp {
            micros.to_string()
        } else {
            format_float_seconds(micros)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: i64 = 1_788_397_200_000_000; // 2026-09-03T01:00:00Z

    #[test]
    fn parses_every_stored_spelling_to_the_same_instant() {
        for text in [
            "2026-09-03T01:00:00Z",
            "2026-09-03t01:00:00z",
            "2026-09-03 01:00:00",
            "2026-09-03 01:00:00 UTC",
            "2026-09-03 01:00:00.000000 UTC",
            "2026-09-03T10:00:00+09:00",
            "2026-09-03T10:00:00+0900",
            "2026-09-02T20:00:00-05",
            "2026-09-03 10:00:00 +09:00",
            "1788397200",
            "1.7883972E9",
        ] {
            assert_eq!(parse_timestamp_micros(text), Some(BASE), "{text}");
        }
        assert_eq!(
            parse_timestamp_micros("2026-09-03 01:00:00.5 UTC"),
            Some(BASE + 500_000)
        );
        assert_eq!(
            parse_timestamp_micros("2026-09-03T01:00:00.123456789Z"),
            Some(BASE + 123_456)
        );
        assert_eq!(
            parse_timestamp_micros("2026-09-03"),
            Some(BASE - 3_600_000_000)
        );
        assert_eq!(raw_timestamp_micros("1788397200.5"), Some(BASE + 500_000));
    }

    #[test]
    fn rejects_malformed_timestamps() {
        for text in [
            "",
            "2026-13-01T00:00:00Z",
            "2026-02-30",
            "2026-09-03T24:00:00Z",
            "2026-09-03T01:00:00 America/Los_Angeles",
            "yesterday",
        ] {
            assert_eq!(parse_timestamp_micros(text), None, "{text}");
        }
    }

    #[test]
    fn formats_like_bigquery() {
        assert_eq!(format_float_seconds(BASE), "1.7883972E9");
        assert_eq!(format_float_seconds(BASE + 123_456), "1.788397200123456E9");
        assert_eq!(format_float_seconds(0), "0.0");
        assert_eq!(format_float_seconds(1_500_000), "1.5");
        assert_eq!(format_float_seconds(-1_000_000_000_000_000), "-1.0E9");
        assert_eq!(
            format_timestamp_canonical(BASE + 500_000),
            "2026-09-03 01:00:00.500000 UTC"
        );
        assert_eq!(
            format_date(parse_date_days("2024-2-29").unwrap()),
            "2024-02-29"
        );
    }
}
