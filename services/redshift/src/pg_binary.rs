//! PostgreSQL binary wire formats (the `typsend` / `typreceive` layouts) for
//! the types the Redshift endpoint reports, converted from and to the text
//! values both backends produce.
//!
//! Layouts follow the PostgreSQL wire spec: integers and floats big-endian,
//! `date` as int32 days and `timestamp[tz]` / `time` as int64 microseconds
//! from 2000-01-01, `numeric` as base-10000 digit groups.

use crate::errors::SqlError;
use crate::pg_types::{
    PG_TYPE_BOOL_OID, PG_TYPE_BPCHAR_OID, PG_TYPE_BYTEA_OID, PG_TYPE_DATE_OID, PG_TYPE_FLOAT4_OID,
    PG_TYPE_FLOAT8_OID, PG_TYPE_INT2_OID, PG_TYPE_INT4_OID, PG_TYPE_INT8_OID, PG_TYPE_INTERVAL_OID,
    PG_TYPE_NAME_OID, PG_TYPE_NUMERIC_OID, PG_TYPE_OID_OID, PG_TYPE_TEXT_OID,
    PG_TYPE_TIMESTAMPTZ_OID, PG_TYPE_TIMESTAMP_OID, PG_TYPE_TIMETZ_OID, PG_TYPE_TIME_OID,
    PG_TYPE_UNKNOWN_OID, PG_TYPE_VARCHAR_OID,
};
use crate::sql_time::{
    format_clock, format_date, format_timestamp, parse_clock_micros, parse_date_days,
    parse_timestamp, parse_utc_offset,
};

pub const FORMAT_TEXT: i16 = 0;
pub const FORMAT_BINARY: i16 = 1;

/// 2000-01-01, the PostgreSQL binary epoch, in days since 1970-01-01.
const PG_EPOCH_DAYS: i64 = 10_957;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;
const PG_EPOCH_MICROS: i64 = PG_EPOCH_DAYS * MICROS_PER_DAY;

const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;

/// Whether values of `type_oid` can be sent and received in binary here.
pub fn has_binary_format(type_oid: i32) -> bool {
    matches!(
        type_oid,
        PG_TYPE_BOOL_OID
            | PG_TYPE_BYTEA_OID
            | PG_TYPE_NAME_OID
            | PG_TYPE_INT8_OID
            | PG_TYPE_INT2_OID
            | PG_TYPE_INT4_OID
            | PG_TYPE_TEXT_OID
            | PG_TYPE_OID_OID
            | PG_TYPE_FLOAT4_OID
            | PG_TYPE_FLOAT8_OID
            | PG_TYPE_UNKNOWN_OID
            | PG_TYPE_BPCHAR_OID
            | PG_TYPE_VARCHAR_OID
            | PG_TYPE_DATE_OID
            | PG_TYPE_TIME_OID
            | PG_TYPE_TIMESTAMP_OID
            | PG_TYPE_TIMESTAMPTZ_OID
            | PG_TYPE_INTERVAL_OID
            | PG_TYPE_TIMETZ_OID
            | PG_TYPE_NUMERIC_OID
    )
}

/// The type OID a result column is announced with on the extended protocol.
/// A type with no binary encoding here is announced as `text`, whose binary
/// form is the text value's bytes, so a client asking for binary still gets
/// a value it can decode.
pub fn wire_type_oid(type_oid: i32) -> i32 {
    if has_binary_format(type_oid) {
        type_oid
    } else {
        PG_TYPE_TEXT_OID
    }
}

/// Validates Bind format codes: only text (0) and binary (1) exist.
pub fn validate_format_codes(codes: &[i16]) -> Result<(), SqlError> {
    match codes
        .iter()
        .find(|code| **code != FORMAT_TEXT && **code != FORMAT_BINARY)
    {
        Some(code) => Err(SqlError::new(format!("unsupported format code: {code}"))),
        None => Ok(()),
    }
}

/// Expands Bind result-format codes to one per column: none means all text,
/// one applies to every column, otherwise there must be one per column.
pub fn resolve_result_formats(codes: &[i16], columns: usize) -> Result<Vec<i16>, SqlError> {
    match codes.len() {
        0 => Ok(vec![FORMAT_TEXT; columns]),
        1 => Ok(vec![codes[0]; columns]),
        n if n == columns => Ok(codes.to_vec()),
        n => Err(SqlError::new(format!(
            "bind message has {n} result formats but query has {columns} columns"
        ))),
    }
}

/// Encodes one non-NULL result value in `format` (0 = text, 1 = binary).
pub fn encode_value(type_oid: i32, format: i16, text: &str) -> Result<Vec<u8>, SqlError> {
    if format == FORMAT_BINARY {
        encode_binary(type_oid, text)
    } else {
        Ok(text.as_bytes().to_vec())
    }
}

/// Converts a value's PostgreSQL text form to its binary form. Types without
/// a binary encoding here (see [`wire_type_oid`]) are sent as `text`.
pub fn encode_binary(type_oid: i32, text: &str) -> Result<Vec<u8>, SqlError> {
    let invalid = || {
        SqlError::new(format!(
            "cannot send column value in binary format: invalid input for type {}",
            type_name(type_oid)
        ))
    };
    let trimmed = text.trim();
    let bytes = match type_oid {
        PG_TYPE_BOOL_OID => vec![u8::from(parse_bool(trimmed).ok_or_else(invalid)?)],
        PG_TYPE_INT2_OID => trimmed
            .parse::<i16>()
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_INT4_OID => trimmed
            .parse::<i32>()
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_INT8_OID => trimmed
            .parse::<i64>()
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_OID_OID => trimmed
            .parse::<u32>()
            .or_else(|_| trimmed.parse::<i32>().map(|v| v as u32))
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_FLOAT4_OID => trimmed
            .parse::<f32>()
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_FLOAT8_OID => trimmed
            .parse::<f64>()
            .map_err(|_| invalid())?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_NUMERIC_OID => encode_numeric(trimmed).ok_or_else(invalid)?,
        PG_TYPE_BYTEA_OID => decode_bytea_text(text).ok_or_else(invalid)?,
        PG_TYPE_DATE_OID => encode_date(trimmed)
            .ok_or_else(invalid)?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_TIMESTAMP_OID | PG_TYPE_TIMESTAMPTZ_OID => {
            encode_timestamp(trimmed, type_oid == PG_TYPE_TIMESTAMPTZ_OID)
                .ok_or_else(invalid)?
                .to_be_bytes()
                .to_vec()
        }
        PG_TYPE_TIME_OID => parse_clock_micros(trimmed)
            .ok_or_else(invalid)?
            .to_be_bytes()
            .to_vec(),
        PG_TYPE_TIMETZ_OID => encode_timetz(trimmed).ok_or_else(invalid)?,
        PG_TYPE_INTERVAL_OID => encode_interval(trimmed).ok_or_else(invalid)?,
        _ => text.as_bytes().to_vec(),
    };
    Ok(bytes)
}

/// Converts a binary Bind parameter of `type_oid` to its PostgreSQL text form.
pub fn decode_binary(type_oid: i32, bytes: &[u8]) -> Result<String, SqlError> {
    let invalid = || {
        SqlError::new(format!(
            "incorrect binary data format in bind parameter of type {}",
            type_name(type_oid)
        ))
    };
    let fixed = |len: usize| -> Result<&[u8], SqlError> {
        if bytes.len() == len {
            Ok(bytes)
        } else {
            Err(invalid())
        }
    };
    let text = match type_oid {
        PG_TYPE_BOOL_OID => match fixed(1)?[0] {
            0 => "false".to_string(),
            _ => "true".to_string(),
        },
        PG_TYPE_INT2_OID => i16::from_be_bytes(fixed(2)?.try_into().unwrap()).to_string(),
        PG_TYPE_INT4_OID => i32::from_be_bytes(fixed(4)?.try_into().unwrap()).to_string(),
        PG_TYPE_INT8_OID => i64::from_be_bytes(fixed(8)?.try_into().unwrap()).to_string(),
        PG_TYPE_OID_OID => u32::from_be_bytes(fixed(4)?.try_into().unwrap()).to_string(),
        PG_TYPE_FLOAT4_OID => format_float(f32::from_be_bytes(fixed(4)?.try_into().unwrap())),
        PG_TYPE_FLOAT8_OID => format_float(f64::from_be_bytes(fixed(8)?.try_into().unwrap())),
        PG_TYPE_NUMERIC_OID => decode_numeric(bytes).ok_or_else(invalid)?,
        PG_TYPE_BYTEA_OID => {
            let mut text = String::from("\\x");
            for byte in bytes {
                text.push_str(&format!("{byte:02x}"));
            }
            text
        }
        PG_TYPE_DATE_OID => match i32::from_be_bytes(fixed(4)?.try_into().unwrap()) {
            i32::MAX => "infinity".to_string(),
            i32::MIN => "-infinity".to_string(),
            days => format_date(i64::from(days) + PG_EPOCH_DAYS),
        },
        PG_TYPE_TIMESTAMP_OID | PG_TYPE_TIMESTAMPTZ_OID => {
            match i64::from_be_bytes(fixed(8)?.try_into().unwrap()) {
                i64::MAX => "infinity".to_string(),
                i64::MIN => "-infinity".to_string(),
                micros => {
                    let text = format_timestamp(
                        micros.checked_add(PG_EPOCH_MICROS).ok_or_else(invalid)?,
                    );
                    if type_oid == PG_TYPE_TIMESTAMPTZ_OID {
                        format!("{text}+00")
                    } else {
                        text
                    }
                }
            }
        }
        PG_TYPE_TIME_OID => format_clock(i64::from_be_bytes(fixed(8)?.try_into().unwrap())),
        PG_TYPE_TIMETZ_OID => {
            let body = fixed(12)?;
            let micros = i64::from_be_bytes(body[..8].try_into().unwrap());
            let zone_west = i32::from_be_bytes(body[8..].try_into().unwrap());
            format!(
                "{}{}",
                format_clock(micros),
                format_utc_offset(-i64::from(zone_west))
            )
        }
        PG_TYPE_INTERVAL_OID => {
            let body = fixed(16)?;
            let micros = i64::from_be_bytes(body[..8].try_into().unwrap());
            let days = i32::from_be_bytes(body[8..12].try_into().unwrap());
            let months = i32::from_be_bytes(body[12..].try_into().unwrap());
            let sign = if micros < 0 { "-" } else { "" };
            format!(
                "{months} mons {days} days {sign}{}",
                format_clock(micros.unsigned_abs() as i64)
            )
        }
        PG_TYPE_TEXT_OID | PG_TYPE_VARCHAR_OID | PG_TYPE_BPCHAR_OID | PG_TYPE_NAME_OID
        | PG_TYPE_UNKNOWN_OID => String::from_utf8(bytes.to_vec()).map_err(|_| invalid())?,
        other => {
            return Err(SqlError::new(format!(
                "binary bind parameters of type oid {other} are not supported in the local Redshift compatibility layer"
            )))
        }
    };
    Ok(text)
}

fn type_name(type_oid: i32) -> String {
    let name = match type_oid {
        PG_TYPE_BOOL_OID => "boolean",
        PG_TYPE_BYTEA_OID => "bytea",
        PG_TYPE_INT2_OID => "smallint",
        PG_TYPE_INT4_OID => "integer",
        PG_TYPE_INT8_OID => "bigint",
        PG_TYPE_OID_OID => "oid",
        PG_TYPE_FLOAT4_OID => "real",
        PG_TYPE_FLOAT8_OID => "double precision",
        PG_TYPE_NUMERIC_OID => "numeric",
        PG_TYPE_DATE_OID => "date",
        PG_TYPE_TIME_OID => "time",
        PG_TYPE_TIMETZ_OID => "timetz",
        PG_TYPE_TIMESTAMP_OID => "timestamp",
        PG_TYPE_TIMESTAMPTZ_OID => "timestamptz",
        PG_TYPE_INTERVAL_OID => "interval",
        PG_TYPE_TEXT_OID | PG_TYPE_VARCHAR_OID | PG_TYPE_BPCHAR_OID | PG_TYPE_NAME_OID
        | PG_TYPE_UNKNOWN_OID => "text",
        other => return format!("oid {other}"),
    };
    name.to_string()
}

fn parse_bool(text: &str) -> Option<bool> {
    match text.to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "y" | "yes" | "on" => Some(true),
        "f" | "false" | "0" | "n" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// PostgreSQL's float text: shortest round-trip digits, `NaN`, `Infinity`.
fn format_float<T: std::fmt::Display + Into<f64> + Copy>(value: T) -> String {
    let wide: f64 = value.into();
    if wide.is_nan() {
        "NaN".to_string()
    } else if wide.is_infinite() {
        if wide > 0.0 { "Infinity" } else { "-Infinity" }.to_string()
    } else {
        value.to_string()
    }
}

fn format_utc_offset(east_secs: i64) -> String {
    let sign = if east_secs < 0 { '-' } else { '+' };
    let secs = east_secs.abs();
    let (hours, minutes, seconds) = (secs / 3600, secs % 3600 / 60, secs % 60);
    match (minutes, seconds) {
        (0, 0) => format!("{sign}{hours:02}"),
        (_, 0) => format!("{sign}{hours:02}:{minutes:02}"),
        _ => format!("{sign}{hours:02}:{minutes:02}:{seconds:02}"),
    }
}

fn encode_date(text: &str) -> Option<i32> {
    match text.to_ascii_lowercase().as_str() {
        "infinity" => return Some(i32::MAX),
        "-infinity" => return Some(i32::MIN),
        _ => {}
    }
    i32::try_from(parse_date_days(text)? - PG_EPOCH_DAYS).ok()
}

/// `timestamp` keeps the wall-clock value; `timestamptz` is normalised to
/// UTC (a value without an offset is taken as UTC).
fn encode_timestamp(text: &str, with_time_zone: bool) -> Option<i64> {
    match text.to_ascii_lowercase().as_str() {
        "infinity" => return Some(i64::MAX),
        "-infinity" => return Some(i64::MIN),
        _ => {}
    }
    let parsed = parse_timestamp(text)?;
    let micros = if with_time_zone {
        parsed.utc_micros()
    } else {
        parsed.local_micros
    };
    Some(micros - PG_EPOCH_MICROS)
}

/// `HH:MM:SS[.f]±HH[:MM[:SS]]` → int64 microseconds + int32 zone (seconds
/// west of UTC, PostgreSQL's sign convention).
fn encode_timetz(text: &str) -> Option<Vec<u8>> {
    let offset_at = text.rfind(['+', '-'])?;
    let micros = parse_clock_micros(text[..offset_at].trim())?;
    let east = parse_utc_offset(&text[offset_at..])?;
    let mut out = micros.to_be_bytes().to_vec();
    out.extend_from_slice(&i32::try_from(-east).ok()?.to_be_bytes());
    Some(out)
}

/// Parses PostgreSQL's default (`postgres` IntervalStyle) interval output,
/// e.g. `1 year 2 mons -3 days +04:05:06.5`, into int64 microseconds, int32
/// days, int32 months.
fn encode_interval(text: &str) -> Option<Vec<u8>> {
    let (mut micros, mut days, mut months) = (0i64, 0i64, 0i64);
    let mut tokens = text.split_whitespace();
    while let Some(token) = tokens.next() {
        if token.contains(':') {
            let (negative, clock) = match token.as_bytes()[0] {
                b'-' => (true, &token[1..]),
                b'+' => (false, &token[1..]),
                _ => (false, token),
            };
            let (hours, rest) = clock.split_once(':')?;
            let hours: i64 = hours.parse().ok()?;
            let rest_micros = parse_clock_micros(&format!("00:{rest}"))?;
            let value = hours * 3600 * MICROS_PER_SECOND + rest_micros;
            micros += if negative { -value } else { value };
            continue;
        }
        let amount: i64 = token.parse().ok()?;
        let unit = tokens.next()?.to_ascii_lowercase();
        match unit.trim_end_matches('s') {
            "year" => months += amount * 12,
            "mon" | "month" => months += amount,
            "day" => days += amount,
            "hour" => micros += amount * 3600 * MICROS_PER_SECOND,
            "min" | "minute" => micros += amount * 60 * MICROS_PER_SECOND,
            "sec" | "second" => micros += amount * MICROS_PER_SECOND,
            _ => return None,
        }
    }
    let mut out = micros.to_be_bytes().to_vec();
    out.extend_from_slice(&i32::try_from(days).ok()?.to_be_bytes());
    out.extend_from_slice(&i32::try_from(months).ok()?.to_be_bytes());
    Some(out)
}

fn numeric_header(ndigits: usize, weight: i64, sign: u16, dscale: i64) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(8 + ndigits * 2);
    out.extend_from_slice(&i16::try_from(ndigits).ok()?.to_be_bytes());
    out.extend_from_slice(&i16::try_from(weight).ok()?.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&u16::try_from(dscale).ok()?.to_be_bytes());
    Some(out)
}

/// Decimal text (`-12.50`, `1e20`, `NaN`, `Infinity`) → PostgreSQL binary
/// numeric: ndigits, weight, sign, dscale, then base-10000 digit groups.
fn encode_numeric(text: &str) -> Option<Vec<u8>> {
    match text.to_ascii_lowercase().as_str() {
        "nan" => return numeric_header(0, 0, NUMERIC_NAN, 0),
        "infinity" | "+infinity" => return numeric_header(0, 0, NUMERIC_PINF, 0),
        "-infinity" => return numeric_header(0, 0, NUMERIC_NINF, 0),
        _ => {}
    }
    let (negative, unsigned) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int_part.is_empty() && frac_part.is_empty()
        || !int_part
            .bytes()
            .chain(frac_part.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let dscale = (frac_part.len() as i64 - exponent).max(0);
    let all_digits = format!("{int_part}{frac_part}");
    let significant = all_digits.trim_start_matches('0');
    // The value is 0.<significant> × 10^point.
    let point = int_part.len() as i64 + exponent - (all_digits.len() - significant.len()) as i64;
    let significant = significant.trim_end_matches('0');
    if significant.is_empty() {
        return numeric_header(0, 0, NUMERIC_POS, dscale);
    }
    let pad_left = (4 - point.rem_euclid(4)) % 4;
    let mut digits = "0".repeat(pad_left as usize) + significant;
    while !digits.len().is_multiple_of(4) {
        digits.push('0');
    }
    let weight = (point + pad_left) / 4 - 1;
    let mut groups: Vec<i16> = digits
        .as_bytes()
        .chunks(4)
        .map(|chunk| std::str::from_utf8(chunk).unwrap().parse().unwrap())
        .collect();
    while groups.last() == Some(&0) {
        groups.pop();
    }
    let sign = if negative { NUMERIC_NEG } else { NUMERIC_POS };
    let mut out = numeric_header(groups.len(), weight, sign, dscale)?;
    for group in groups {
        out.extend_from_slice(&group.to_be_bytes());
    }
    Some(out)
}

fn decode_numeric(bytes: &[u8]) -> Option<String> {
    let header = |at: usize| u16::from_be_bytes([bytes[at], bytes[at + 1]]);
    if bytes.len() < 8 {
        return None;
    }
    let ndigits = header(0) as i16;
    let weight = i64::from(header(2) as i16);
    let sign = header(4);
    let dscale = usize::from(header(6));
    if ndigits < 0 || bytes.len() != 8 + ndigits as usize * 2 {
        return None;
    }
    match sign {
        NUMERIC_NAN => return Some("NaN".to_string()),
        NUMERIC_PINF => return Some("Infinity".to_string()),
        NUMERIC_NINF => return Some("-Infinity".to_string()),
        NUMERIC_POS | NUMERIC_NEG => {}
        _ => return None,
    }
    let groups: Vec<i64> = (0..ndigits as usize)
        .map(|i| i64::from(header(8 + i * 2) as i16))
        .collect();
    if groups.iter().any(|group| !(0..10_000).contains(group)) {
        return None;
    }
    let group = |k: i64| -> i64 {
        usize::try_from(k)
            .ok()
            .and_then(|k| groups.get(k))
            .copied()
            .unwrap_or(0)
    };
    let mut text = String::new();
    if sign == NUMERIC_NEG && !groups.is_empty() {
        text.push('-');
    }
    if weight < 0 {
        text.push('0');
    } else {
        for k in 0..=weight {
            if k == 0 {
                text.push_str(&group(k).to_string());
            } else {
                text.push_str(&format!("{:04}", group(k)));
            }
        }
    }
    if dscale > 0 {
        let mut fraction = String::new();
        let mut k = weight + 1;
        while fraction.len() < dscale {
            fraction.push_str(&format!("{:04}", group(k)));
            k += 1;
        }
        fraction.truncate(dscale);
        text.push('.');
        text.push_str(&fraction);
    }
    Some(text)
}

/// bytea text output (`\x` hex, or the legacy escape format) → raw bytes.
fn decode_bytea_text(text: &str) -> Option<Vec<u8>> {
    if let Some(hex) = text.strip_prefix("\\x") {
        if hex.len() % 2 != 0 {
            return None;
        }
        return (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
            .collect();
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            out.push(bytes[i]);
            i += 1;
        } else if bytes.get(i + 1) == Some(&b'\\') {
            out.push(b'\\');
            i += 2;
        } else {
            let octal = std::str::from_utf8(bytes.get(i + 1..i + 4)?).ok()?;
            out.push(u8::from_str_radix(octal, 8).ok()?);
            i += 4;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(oid: i32, text: &str) -> Vec<u8> {
        encode_binary(oid, text).unwrap_or_else(|err| panic!("encode {oid} {text:?}: {err}"))
    }

    fn numeric(ndigits: i16, weight: i16, sign: u16, dscale: u16, groups: &[i16]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&ndigits.to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for group in groups {
            out.extend_from_slice(&group.to_be_bytes());
        }
        out
    }

    #[test]
    fn bool_and_integers() {
        assert_eq!(enc(PG_TYPE_BOOL_OID, "t"), [1]);
        assert_eq!(enc(PG_TYPE_BOOL_OID, "false"), [0]);
        assert_eq!(enc(PG_TYPE_INT2_OID, "-2"), (-2i16).to_be_bytes());
        assert_eq!(
            enc(PG_TYPE_INT4_OID, "-123456"),
            (-123_456i32).to_be_bytes()
        );
        assert_eq!(
            enc(PG_TYPE_INT8_OID, "-9223372036854775808"),
            i64::MIN.to_be_bytes()
        );
        assert_eq!(enc(PG_TYPE_OID_OID, "4294967295"), [0xff; 4]);
        assert!(encode_binary(PG_TYPE_INT2_OID, "40000").is_err());
        assert!(encode_binary(PG_TYPE_INT4_OID, "abc").is_err());
        assert!(encode_binary(PG_TYPE_BOOL_OID, "maybe").is_err());
    }

    #[test]
    fn floats() {
        assert_eq!(enc(PG_TYPE_FLOAT4_OID, "-1.5"), (-1.5f32).to_be_bytes());
        assert_eq!(enc(PG_TYPE_FLOAT8_OID, "-2.25"), (-2.25f64).to_be_bytes());
        assert_eq!(
            enc(PG_TYPE_FLOAT8_OID, "-Infinity"),
            f64::NEG_INFINITY.to_be_bytes()
        );
        assert!(f64::from_be_bytes(enc(PG_TYPE_FLOAT8_OID, "NaN").try_into().unwrap()).is_nan());
    }

    #[test]
    fn numeric_layouts() {
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "12.5"),
            numeric(2, 0, NUMERIC_POS, 1, &[12, 5000])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "-12.50"),
            numeric(2, 0, NUMERIC_NEG, 2, &[12, 5000])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "0.001"),
            numeric(1, -1, NUMERIC_POS, 3, &[10])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "123456789.0123"),
            numeric(4, 2, NUMERIC_POS, 4, &[1, 2345, 6789, 123])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "100000000000000000000"),
            numeric(1, 5, NUMERIC_POS, 0, &[1])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "1e20"),
            numeric(1, 5, NUMERIC_POS, 0, &[1])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "0.00"),
            numeric(0, 0, NUMERIC_POS, 2, &[])
        );
        assert_eq!(
            enc(PG_TYPE_NUMERIC_OID, "NaN"),
            numeric(0, 0, NUMERIC_NAN, 0, &[])
        );
        assert!(encode_binary(PG_TYPE_NUMERIC_OID, "1.2.3").is_err());
        assert!(encode_binary(PG_TYPE_NUMERIC_OID, "-").is_err());
        for text in [
            "12.5",
            "-12.50",
            "0.001",
            "123456789.0123",
            "100000000000000000000",
            "0.00",
            "-0.000012345",
            "9999.9999",
        ] {
            let bytes = enc(PG_TYPE_NUMERIC_OID, text);
            assert_eq!(decode_binary(PG_TYPE_NUMERIC_OID, &bytes).unwrap(), text);
        }
    }

    #[test]
    fn text_types_are_raw_bytes() {
        for oid in [
            PG_TYPE_TEXT_OID,
            PG_TYPE_VARCHAR_OID,
            PG_TYPE_BPCHAR_OID,
            PG_TYPE_NAME_OID,
            PG_TYPE_UNKNOWN_OID,
        ] {
            assert_eq!(enc(oid, " héllo "), " héllo ".as_bytes());
        }
        assert_eq!(enc(114, "{\"a\":1}"), b"{\"a\":1}");
        assert_eq!(wire_type_oid(114), PG_TYPE_TEXT_OID);
        assert_eq!(wire_type_oid(PG_TYPE_DATE_OID), PG_TYPE_DATE_OID);
    }

    #[test]
    fn bytea_hex_and_escape() {
        assert_eq!(enc(PG_TYPE_BYTEA_OID, "\\x00ff10"), [0x00, 0xff, 0x10]);
        assert_eq!(enc(PG_TYPE_BYTEA_OID, "a\\\\b\\001"), b"a\\b\x01");
        assert!(encode_binary(PG_TYPE_BYTEA_OID, "\\x0").is_err());
        assert_eq!(
            decode_binary(PG_TYPE_BYTEA_OID, &[0x00, 0xff]).unwrap(),
            "\\x00ff"
        );
    }

    #[test]
    fn dates_around_the_2000_epoch() {
        assert_eq!(enc(PG_TYPE_DATE_OID, "2000-01-01"), 0i32.to_be_bytes());
        assert_eq!(enc(PG_TYPE_DATE_OID, "1999-12-31"), (-1i32).to_be_bytes());
        assert_eq!(
            enc(PG_TYPE_DATE_OID, "1970-01-01"),
            (-10_957i32).to_be_bytes()
        );
        assert_eq!(enc(PG_TYPE_DATE_OID, "2026-12-01"), 9_831i32.to_be_bytes());
        assert_eq!(enc(PG_TYPE_DATE_OID, "infinity"), i32::MAX.to_be_bytes());
        assert_eq!(
            decode_binary(PG_TYPE_DATE_OID, &(-1i32).to_be_bytes()).unwrap(),
            "1999-12-31"
        );
        assert!(encode_binary(PG_TYPE_DATE_OID, "2026-02-30").is_err());
    }

    #[test]
    fn timestamps_and_times() {
        assert_eq!(
            enc(PG_TYPE_TIMESTAMP_OID, "2000-01-01 00:00:00"),
            0i64.to_be_bytes()
        );
        assert_eq!(
            enc(PG_TYPE_TIMESTAMP_OID, "1999-12-31 23:59:59.999999"),
            (-1i64).to_be_bytes()
        );
        assert_eq!(
            enc(PG_TYPE_TIMESTAMP_OID, "1969-07-20 20:17:40"),
            (-960_867_740_000_000i64).to_be_bytes()
        );
        assert_eq!(
            enc(PG_TYPE_TIMESTAMP_OID, "2026-09-03 10:00:00.123456"),
            (841_744_800_123_456i64).to_be_bytes()
        );
        // timestamptz is normalised to UTC; no offset means UTC.
        assert_eq!(
            enc(PG_TYPE_TIMESTAMPTZ_OID, "2000-01-01 09:00:00+09"),
            0i64.to_be_bytes()
        );
        assert_eq!(
            enc(PG_TYPE_TIMESTAMPTZ_OID, "2000-01-01 00:00:00"),
            0i64.to_be_bytes()
        );
        assert_eq!(
            decode_binary(PG_TYPE_TIMESTAMPTZ_OID, &(-1i64).to_be_bytes()).unwrap(),
            "1999-12-31 23:59:59.999999+00"
        );
        assert_eq!(
            enc(PG_TYPE_TIME_OID, "01:02:03.5"),
            3_723_500_000i64.to_be_bytes()
        );
        let mut timetz = 3_600_000_000i64.to_be_bytes().to_vec();
        timetz.extend_from_slice(&(-32_400i32).to_be_bytes());
        assert_eq!(enc(PG_TYPE_TIMETZ_OID, "01:00:00+09"), timetz);
        assert_eq!(
            decode_binary(PG_TYPE_TIMETZ_OID, &timetz).unwrap(),
            "01:00:00+09"
        );
        assert!(encode_binary(PG_TYPE_TIMESTAMP_OID, "yesterday").is_err());
    }

    #[test]
    fn intervals() {
        let mut want = (-(4 * 3600 + 5 * 60 + 6) * MICROS_PER_SECOND - 500_000)
            .to_be_bytes()
            .to_vec();
        want.extend_from_slice(&(-3i32).to_be_bytes());
        want.extend_from_slice(&14i32.to_be_bytes());
        assert_eq!(
            enc(PG_TYPE_INTERVAL_OID, "1 year 2 mons -3 days -04:05:06.5"),
            want
        );
        assert_eq!(
            decode_binary(PG_TYPE_INTERVAL_OID, &want).unwrap(),
            "14 mons -3 days -04:05:06.5"
        );
        assert_eq!(enc(PG_TYPE_INTERVAL_OID, "00:00:00"), [0u8; 16].to_vec());
    }

    #[test]
    fn decode_binary_parameters() {
        assert_eq!(
            decode_binary(PG_TYPE_INT8_OID, &(-5i64).to_be_bytes()).unwrap(),
            "-5"
        );
        assert_eq!(decode_binary(PG_TYPE_BOOL_OID, &[1]).unwrap(), "true");
        assert_eq!(
            decode_binary(PG_TYPE_FLOAT8_OID, &1.5f64.to_be_bytes()).unwrap(),
            "1.5"
        );
        assert_eq!(
            decode_binary(
                PG_TYPE_TIMESTAMP_OID,
                &(-960_867_740_000_000i64).to_be_bytes()
            )
            .unwrap(),
            "1969-07-20 20:17:40"
        );
        assert!(decode_binary(PG_TYPE_INT4_OID, &[0, 1]).is_err());
        assert!(decode_binary(0, &[1]).is_err());
    }

    #[test]
    fn result_format_resolution() {
        assert_eq!(resolve_result_formats(&[], 2).unwrap(), [0, 0]);
        assert_eq!(resolve_result_formats(&[1], 3).unwrap(), [1, 1, 1]);
        assert_eq!(resolve_result_formats(&[0, 1], 2).unwrap(), [0, 1]);
        assert!(resolve_result_formats(&[0, 1], 3).is_err());
        assert!(validate_format_codes(&[0, 1]).is_ok());
        assert!(validate_format_codes(&[2]).is_err());
    }
}
