//! `sourceFormat: PARQUET` for load jobs.
//!
//! Flat Parquet files are decoded with the `parquet` crate's column reader
//! (no Arrow), and every cell becomes the JSON text an NDJSON load of the same
//! value stores, so tabledata.list, queries, copies and extracts see one
//! representation whichever format loaded the row:
//!
//! - `TIMESTAMP` (MILLIS/MICROS/NANOS, UTC-adjusted or not, and legacy INT96)
//!   → `"YYYY-MM-DD HH:MM:SS[.ffffff] UTC"`, truncated to the microsecond;
//!   naive timestamps are read as UTC, like BigQuery. A `DATETIME`
//!   destination column gets `"YYYY-MM-DDTHH:MM:SS[.ffffff]"` instead.
//! - `DATE` → `"YYYY-MM-DD"`, `TIME` → `"HH:MM:SS[.ffffff]"`.
//! - `DECIMAL` → its exact decimal text (`NUMERIC`, or `BIGNUMERIC` when it
//!   does not fit `NUMERIC(38, 9)`).
//! - UTF8/ENUM/JSON `BYTE_ARRAY` → string; other byte arrays → base64 `BYTES`.
//! - INT32/INT64 → `INTEGER`, FLOAT/DOUBLE → `FLOAT`, BOOLEAN → `BOOLEAN`.
//!
//! Nested and repeated Parquet columns are not supported.

use std::collections::BTreeMap;

use base64::Engine;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::column::reader::{get_typed_column_reader, ColumnReader, ColumnReaderImpl};
use parquet::data_type::{
    BoolType, ByteArrayType, DataType, DoubleType, FixedLenByteArrayType, FloatType, Int32Type,
    Int64Type, Int96Type,
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnDescriptor;
use prost::bytes::Bytes;

use crate::model::{RawJson, StoredRow, TableFieldSchema, TableSchema};
use crate::responses::default_string;
use crate::tabledata_handlers::validate_row_json;
use crate::timestamp::civil_from_days;
use crate::wire_json;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
/// Julian day number of 1970-01-01, the INT96 timestamp epoch offset.
const JULIAN_DAY_OF_UNIX_EPOCH: i64 = 2_440_588;
/// 0001-01-01T00:00:00Z and 9999-12-31T23:59:59.999999Z, BigQuery's TIMESTAMP range.
const MIN_TIMESTAMP_MICROS: i64 = -62_135_596_800_000_000;
const MAX_TIMESTAMP_MICROS: i64 = 253_402_300_799_999_999;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unit {
    Millis,
    Micros,
    Nanos,
}

impl Unit {
    fn from_parquet(unit: &TimeUnit) -> Self {
        match unit {
            TimeUnit::MILLIS => Self::Millis,
            TimeUnit::MICROS => Self::Micros,
            TimeUnit::NANOS => Self::Nanos,
        }
    }

    fn to_micros(self, value: i64) -> Result<i64, String> {
        match self {
            Self::Millis => value
                .checked_mul(1_000)
                .ok_or_else(|| "timestamp value is out of range".to_string()),
            Self::Micros => Ok(value),
            Self::Nanos => Ok(value.div_euclid(1_000)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Boolean,
    Integer { unsigned: bool },
    Float,
    String,
    Bytes,
    Date,
    Time(Unit),
    Timestamp(Unit),
    Int96Timestamp,
    Decimal { precision: i32, scale: i32 },
}

impl Kind {
    fn bigquery_type(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Integer { .. } => "INTEGER",
            Self::Float => "FLOAT",
            Self::String => "STRING",
            Self::Bytes => "BYTES",
            Self::Date => "DATE",
            Self::Time(_) => "TIME",
            Self::Timestamp(_) | Self::Int96Timestamp => "TIMESTAMP",
            Self::Decimal { precision, scale } if precision - scale <= 29 && scale <= 9 => {
                "NUMERIC"
            }
            Self::Decimal { .. } => "BIGNUMERIC",
        }
    }
}

/// One top-level Parquet field. `kind` is an error for nested, repeated or
/// unsupported columns; it only fails the load when the column is used.
struct SourceColumn {
    name: String,
    leaf_index: usize,
    max_def_level: i16,
    required: bool,
    kind: Result<Kind, String>,
}

/// A Parquet object opened for a load job.
pub(crate) struct ParquetFile {
    reader: SerializedFileReader<Bytes>,
    columns: Vec<SourceColumn>,
}

impl ParquetFile {
    pub(crate) fn open(body: Vec<u8>) -> Result<Self, String> {
        let reader = SerializedFileReader::new(Bytes::from(body))
            .map_err(|err| format!("invalid Parquet file: {err}"))?;
        let mut columns: Vec<SourceColumn> = Vec::new();
        let schema = reader.metadata().file_metadata().schema_descr_ptr();
        for leaf_index in 0..schema.num_columns() {
            let descr = schema.column(leaf_index);
            let parts = descr.path().parts();
            let name = parts[0].clone();
            if columns.iter().any(|column| column.name == name) {
                continue;
            }
            let flat = parts.len() == 1 && descr.max_rep_level() == 0;
            let kind = if flat {
                column_kind(&descr)
            } else {
                Err(format!(
                    "nested or repeated Parquet column {name:?} is not supported"
                ))
            };
            columns.push(SourceColumn {
                name,
                leaf_index,
                max_def_level: descr.max_def_level(),
                required: flat && descr.max_def_level() == 0,
                kind,
            });
        }
        Ok(Self { reader, columns })
    }

    /// The BigQuery schema a load without an explicit schema creates.
    pub(crate) fn infer_schema(&self) -> Result<TableSchema, String> {
        let mut fields = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let kind = column.kind.clone()?;
            fields.push(TableFieldSchema {
                name: column.name.clone(),
                field_type: kind.bigquery_type().to_string(),
                mode: if column.required {
                    "REQUIRED"
                } else {
                    "NULLABLE"
                }
                .to_string(),
                ..Default::default()
            });
        }
        Ok(TableSchema { fields })
    }

    /// Decodes every row, matching Parquet columns to `schema` fields by
    /// case-insensitive name. Missing NULLABLE fields stay NULL; a missing
    /// REQUIRED field, a NULL in a REQUIRED field, or (without
    /// `ignore_unknown_values`) a Parquet column outside the schema is an error.
    pub(crate) fn rows(
        &self,
        schema: &TableSchema,
        ignore_unknown_values: bool,
        inserted_at: &str,
    ) -> Result<Vec<StoredRow>, String> {
        let bound = self.bind(schema, ignore_unknown_values)?;
        let mut rows: Vec<StoredRow> = Vec::new();
        for group_index in 0..self.reader.num_row_groups() {
            let group = self
                .reader
                .get_row_group(group_index)
                .map_err(|err| format!("invalid Parquet row group: {err}"))?;
            let row_count = group.metadata().num_rows() as usize;
            let mut cells: Vec<(&TableFieldSchema, Vec<Option<String>>)> = Vec::new();
            for (field, column, kind) in &bound {
                let reader = group
                    .get_column_reader(column.leaf_index)
                    .map_err(|err| format!("invalid Parquet column {:?}: {err}", column.name))?;
                let values = read_cells(reader, row_count, column.max_def_level, *kind, field)
                    .map_err(|err| format!("column {:?}: {err}", column.name))?;
                if field.mode.eq_ignore_ascii_case("REQUIRED") {
                    if let Some(position) = values.iter().position(Option::is_none) {
                        return Err(format!(
                            "required field {:?} is NULL in row {}",
                            field.name,
                            rows.len() + position + 1
                        ));
                    }
                }
                cells.push((field, values));
            }
            for row_index in 0..row_count {
                let mut row: BTreeMap<String, RawJson> = BTreeMap::new();
                for (field, values) in &cells {
                    if let Some(text) = &values[row_index] {
                        let raw = serde_json::value::RawValue::from_string(text.clone())
                            .map_err(|err| err.to_string())?;
                        row.insert(field.name.clone(), raw);
                    }
                }
                let (json, errors) = validate_row_json(row, schema, false);
                if let Some(error) = errors.first() {
                    return Err(format!("row {}: {}", rows.len() + 1, error.message));
                }
                rows.push(StoredRow {
                    insert_id: String::new(),
                    json,
                    inserted_at: inserted_at.to_string(),
                });
            }
        }
        Ok(rows)
    }

    fn bind<'a>(
        &'a self,
        schema: &'a TableSchema,
        ignore_unknown_values: bool,
    ) -> Result<Vec<(&'a TableFieldSchema, &'a SourceColumn, Kind)>, String> {
        let mut bound = Vec::new();
        for field in &schema.fields {
            let matches: Vec<&SourceColumn> = self
                .columns
                .iter()
                .filter(|column| column.name.eq_ignore_ascii_case(&field.name))
                .collect();
            match matches.as_slice() {
                [] if field.mode.eq_ignore_ascii_case("REQUIRED") => {
                    return Err(format!(
                        "required field {:?} is missing from the Parquet file",
                        field.name
                    ));
                }
                [] => {}
                [column] => {
                    let kind = column.kind.clone()?;
                    let field_type = default_string(field.field_type.clone(), "STRING");
                    if field.mode.eq_ignore_ascii_case("REPEATED")
                        || field_type.eq_ignore_ascii_case("RECORD")
                        || field_type.eq_ignore_ascii_case("STRUCT")
                    {
                        return Err(format!(
                            "field {:?}: PARQUET load does not support RECORD or REPEATED fields",
                            field.name
                        ));
                    }
                    bound.push((field, *column, kind));
                }
                _ => {
                    return Err(format!(
                        "field {:?} matches more than one Parquet column",
                        field.name
                    ));
                }
            }
        }
        if !ignore_unknown_values {
            if let Some(column) = self.columns.iter().find(|column| {
                !schema
                    .fields
                    .iter()
                    .any(|field| field.name.eq_ignore_ascii_case(&column.name))
            }) {
                return Err(format!(
                    "Parquet column {:?} is not in the destination schema (set ignoreUnknownValues to skip it)",
                    column.name
                ));
            }
        }
        Ok(bound)
    }
}

fn column_kind(descr: &ColumnDescriptor) -> Result<Kind, String> {
    let logical = descr.logical_type_ref();
    let converted = descr.converted_type();
    let decimal = Kind::Decimal {
        precision: descr.type_precision(),
        scale: descr.type_scale(),
    };
    let kind = match descr.physical_type() {
        PhysicalType::BOOLEAN => Kind::Boolean,
        PhysicalType::INT32 | PhysicalType::INT64 => match (logical, converted) {
            (Some(LogicalType::Date), _) | (_, ConvertedType::DATE) => Kind::Date,
            (Some(LogicalType::Decimal(_)), _) | (_, ConvertedType::DECIMAL) => decimal,
            (Some(LogicalType::Timestamp(timestamp)), _) => {
                Kind::Timestamp(Unit::from_parquet(&timestamp.unit))
            }
            (_, ConvertedType::TIMESTAMP_MILLIS) => Kind::Timestamp(Unit::Millis),
            (_, ConvertedType::TIMESTAMP_MICROS) => Kind::Timestamp(Unit::Micros),
            (Some(LogicalType::Time(time)), _) => Kind::Time(Unit::from_parquet(&time.unit)),
            (_, ConvertedType::TIME_MILLIS) => Kind::Time(Unit::Millis),
            (_, ConvertedType::TIME_MICROS) => Kind::Time(Unit::Micros),
            (Some(LogicalType::Integer(integer)), _) => Kind::Integer {
                unsigned: !integer.is_signed,
            },
            (
                _,
                ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64,
            ) => Kind::Integer { unsigned: true },
            _ => Kind::Integer { unsigned: false },
        },
        PhysicalType::INT96 => Kind::Int96Timestamp,
        PhysicalType::FLOAT | PhysicalType::DOUBLE => Kind::Float,
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            match (logical, converted) {
                (Some(LogicalType::Decimal(_)), _) | (_, ConvertedType::DECIMAL) => decimal,
                (Some(LogicalType::String | LogicalType::Enum | LogicalType::Json), _)
                | (_, ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON) => {
                    Kind::String
                }
                (Some(LogicalType::Float16), _) => {
                    return Err(format!(
                        "Parquet column {:?} has unsupported type FLOAT16",
                        descr.name()
                    ));
                }
                _ => Kind::Bytes,
            }
        }
    };
    Ok(kind)
}

/// Reads one column chunk into per-row JSON cell text (`None` = NULL).
fn read_cells(
    reader: ColumnReader,
    rows: usize,
    max_def_level: i16,
    kind: Kind,
    field: &TableFieldSchema,
) -> Result<Vec<Option<String>>, String> {
    let datetime =
        default_string(field.field_type.clone(), "STRING").eq_ignore_ascii_case("DATETIME");
    match reader {
        ColumnReader::BoolColumnReader(_) => {
            collect::<BoolType>(reader, rows, max_def_level, |value| Ok(value.to_string()))
        }
        ColumnReader::Int32ColumnReader(_) => {
            let unsigned = kind == Kind::Integer { unsigned: true };
            collect::<Int32Type>(reader, rows, max_def_level, |value| {
                let widened = if unsigned {
                    i64::from(*value as u32)
                } else {
                    i64::from(*value)
                };
                encode_integer(kind, widened, datetime)
            })
        }
        ColumnReader::Int64ColumnReader(_) => {
            collect::<Int64Type>(reader, rows, max_def_level, |value| {
                encode_integer(kind, *value, datetime)
            })
        }
        ColumnReader::Int96ColumnReader(_) => {
            collect::<Int96Type>(reader, rows, max_def_level, |value| {
                let words = value.data();
                let nanos_of_day = (i64::from(words[1]) << 32) | i64::from(words[0]);
                let days = i64::from(words[2]) - JULIAN_DAY_OF_UNIX_EPOCH;
                let micros = days * SECONDS_PER_DAY * MICROS_PER_SECOND + nanos_of_day / 1_000;
                encode_timestamp(micros, datetime)
            })
        }
        ColumnReader::FloatColumnReader(_) => {
            collect::<FloatType>(reader, rows, max_def_level, |value| {
                Ok(float_json(f64::from(*value)))
            })
        }
        ColumnReader::DoubleColumnReader(_) => {
            collect::<DoubleType>(reader, rows, max_def_level, |value| Ok(float_json(*value)))
        }
        ColumnReader::ByteArrayColumnReader(_) => {
            collect::<ByteArrayType>(reader, rows, max_def_level, |value| {
                encode_bytes(kind, value.data())
            })
        }
        ColumnReader::FixedLenByteArrayColumnReader(_) => {
            collect::<FixedLenByteArrayType>(reader, rows, max_def_level, |value| {
                encode_bytes(kind, value.data())
            })
        }
    }
}

fn collect<T: DataType>(
    reader: ColumnReader,
    rows: usize,
    max_def_level: i16,
    mut encode: impl FnMut(&T::T) -> Result<String, String>,
) -> Result<Vec<Option<String>>, String> {
    let mut reader: ColumnReaderImpl<T> = get_typed_column_reader(reader);
    let mut values: Vec<T::T> = Vec::with_capacity(rows);
    let mut def_levels: Vec<i16> = Vec::with_capacity(rows);
    let def_levels_out = if max_def_level > 0 {
        Some(&mut def_levels)
    } else {
        None
    };
    let (records, _, _) = reader
        .read_records(rows, def_levels_out, None, &mut values)
        .map_err(|err| format!("invalid Parquet data: {err}"))?;
    if records != rows {
        return Err(format!(
            "Parquet column chunk has {records} values, expected {rows}"
        ));
    }
    if max_def_level == 0 {
        return values.iter().map(|value| encode(value).map(Some)).collect();
    }
    let mut present = values.iter();
    def_levels
        .iter()
        .map(|level| {
            if *level == max_def_level {
                let value = present.next().expect("one value per defined level");
                encode(value).map(Some)
            } else {
                Ok(None)
            }
        })
        .collect()
}

fn encode_integer(kind: Kind, value: i64, datetime: bool) -> Result<String, String> {
    match kind {
        Kind::Date => Ok(json_string(&format_date(value)?)),
        Kind::Time(unit) => {
            let micros = unit.to_micros(value)?;
            if !(0..SECONDS_PER_DAY * MICROS_PER_SECOND).contains(&micros) {
                return Err("time value is out of range".to_string());
            }
            Ok(json_string(&format_time_of_day(micros)))
        }
        Kind::Timestamp(unit) => encode_timestamp(unit.to_micros(value)?, datetime),
        Kind::Decimal { scale, .. } => Ok(json_string(&decimal_text(i128::from(value), scale))),
        Kind::Integer { unsigned: true } if value < 0 => {
            Err("unsigned integer value exceeds the INTEGER range".to_string())
        }
        _ => Ok(value.to_string()),
    }
}

fn encode_bytes(kind: Kind, value: &[u8]) -> Result<String, String> {
    match kind {
        Kind::String => {
            let text = std::str::from_utf8(value)
                .map_err(|_| "string value is not valid UTF-8".to_string())?;
            Ok(json_string(text))
        }
        Kind::Decimal { scale, .. } => Ok(json_string(&decimal_text(
            unscaled_from_be_bytes(value)?,
            scale,
        ))),
        _ => Ok(json_string(
            &base64::engine::general_purpose::STANDARD.encode(value),
        )),
    }
}

fn encode_timestamp(micros: i64, datetime: bool) -> Result<String, String> {
    if !(MIN_TIMESTAMP_MICROS..=MAX_TIMESTAMP_MICROS).contains(&micros) {
        return Err("timestamp value is out of range".to_string());
    }
    let days = micros.div_euclid(SECONDS_PER_DAY * MICROS_PER_SECOND);
    let date = format_date(days)?;
    let time = format_time_of_day(micros.rem_euclid(SECONDS_PER_DAY * MICROS_PER_SECOND));
    Ok(json_string(&if datetime {
        format!("{date}T{time}")
    } else {
        format!("{date} {time} UTC")
    }))
}

fn format_date(days_since_epoch: i64) -> Result<String, String> {
    let (year, month, day) = civil_from_days(days_since_epoch);
    if !(1..=9999).contains(&year) {
        return Err("date value is out of range".to_string());
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

/// `HH:MM:SS`, plus `.ffffff` when the sub-second part is non-zero.
fn format_time_of_day(micros_of_day: i64) -> String {
    let seconds = micros_of_day / MICROS_PER_SECOND;
    let fraction = micros_of_day % MICROS_PER_SECOND;
    let text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        (seconds / 60) % 60,
        seconds % 60
    );
    if fraction == 0 {
        text
    } else {
        format!("{text}.{fraction:06}")
    }
}

/// JSON text for a FLOAT cell. Non-finite values use the string spellings
/// BigQuery accepts for FLOAT64 in JSON (`"NaN"`, `"Infinity"`, `"-Infinity"`).
fn float_json(value: f64) -> String {
    match serde_json::Number::from_f64(value) {
        Some(number) => number.to_string(),
        None if value.is_nan() => json_string("NaN"),
        None if value > 0.0 => json_string("Infinity"),
        None => json_string("-Infinity"),
    }
}

fn json_string(value: &str) -> String {
    String::from_utf8(wire_json::marshal(&value)).expect("serde_json emits UTF-8")
}

/// Parquet DECIMAL byte arrays are big-endian two's complement.
fn unscaled_from_be_bytes(bytes: &[u8]) -> Result<i128, String> {
    if bytes.len() > 16 {
        return Err("decimal value exceeds 128 bits".to_string());
    }
    let fill = match bytes.first() {
        Some(byte) if byte & 0x80 != 0 => 0xff,
        _ => 0,
    };
    let mut buffer = [fill; 16];
    buffer[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buffer))
}

/// Exact decimal text with trailing fractional zeros removed (`1.50` → `1.5`).
fn decimal_text(unscaled: i128, scale: i32) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale <= 0 {
        if unscaled == 0 {
            return "0".to_string();
        }
        return format!(
            "{sign}{digits}{}",
            "0".repeat(scale.unsigned_abs() as usize)
        );
    }
    let scale = scale as usize;
    let padded = if digits.len() <= scale {
        format!("{}{digits}", "0".repeat(scale - digits.len() + 1))
    } else {
        digits
    };
    let (integer, fraction) = padded.split_at(padded.len() - scale);
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        format!("{sign}{integer}")
    } else {
        format!("{sign}{integer}.{fraction}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_text_handles_scale_sign_and_trailing_zeros() {
        assert_eq!(decimal_text(12_345, 2), "123.45");
        assert_eq!(decimal_text(-5, 3), "-0.005");
        assert_eq!(decimal_text(1_500, 3), "1.5");
        assert_eq!(decimal_text(7, 0), "7");
        assert_eq!(decimal_text(7, -2), "700");
        assert_eq!(decimal_text(0, 4), "0");
        assert_eq!(unscaled_from_be_bytes(&[0xff, 0x85]).unwrap(), -123);
        assert_eq!(unscaled_from_be_bytes(&[0x00, 0x85]).unwrap(), 133);
    }

    #[test]
    fn timestamps_keep_microseconds_and_use_utc() {
        assert_eq!(
            encode_timestamp(1_704_164_645_123_456, false).unwrap(),
            "\"2024-01-02 03:04:05.123456 UTC\""
        );
        assert_eq!(
            encode_timestamp(1_704_164_645_000_000, false).unwrap(),
            "\"2024-01-02 03:04:05 UTC\""
        );
        assert_eq!(
            encode_timestamp(-1, true).unwrap(),
            "\"1969-12-31T23:59:59.999999\""
        );
        assert_eq!(Unit::Nanos.to_micros(-1_500).unwrap(), -2);
        assert!(encode_timestamp(MAX_TIMESTAMP_MICROS + 1, false).is_err());
    }

    #[test]
    fn non_finite_floats_use_bigquery_string_spellings() {
        assert_eq!(float_json(1.5), "1.5");
        assert_eq!(float_json(f64::NAN), "\"NaN\"");
        assert_eq!(float_json(f64::NEG_INFINITY), "\"-Infinity\"");
    }
}
