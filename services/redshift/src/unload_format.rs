//! UNLOAD output shared by the memory engine and the SQL-backend path:
//! result-column typing, `FORMAT AS PARQUET` files, and `MANIFEST [VERBOSE]`.
//!
//! Parquet mapping (all columns OPTIONAL, NULLs preserved):
//! varchar/char/text → BYTE_ARRAY (String); timestamp → INT64
//! TIMESTAMP(MICROS, isAdjustedToUTC=false); timestamptz → INT64
//! TIMESTAMP(MICROS, isAdjustedToUTC=true); date → INT32 DATE; smallint →
//! INT32 INT(16); integer → INT32 INT(32); bigint → INT64 INT(64); boolean →
//! BOOLEAN; real → FLOAT; double precision → DOUBLE. numeric/decimal are
//! written as BYTE_ARRAY (String) holding the exact text value, because the
//! result metadata devcloud sees carries no precision/scale. Unknown types
//! fall back to String.

use std::sync::Arc;

use parquet::basic::{Compression, LogicalType, Repetition, TimeUnit, Type as PhysicalType};
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;

use crate::errors::SqlError;
use crate::sql_time::{parse_date_days, parse_timestamp};

/// Object-name suffix Redshift gives the first (here: only) Parquet slice.
pub(crate) const PARQUET_PART_SUFFIX: &str = "0000_part_00.parquet";
/// Object-name suffix of the manifest (`<prefix>manifest`).
pub(crate) const MANIFEST_SUFFIX: &str = "manifest";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnloadType {
    Varchar,
    Char,
    Text,
    Timestamp,
    Timestamptz,
    Date,
    Smallint,
    Integer,
    Bigint,
    Boolean,
    Real,
    Double,
    Numeric,
    Unknown,
}

impl UnloadType {
    /// From a PostgreSQL RowDescription type OID (SQL-backend path).
    pub(crate) fn from_pg_oid(oid: i32) -> UnloadType {
        match oid {
            1043 => UnloadType::Varchar,
            1042 | 18 => UnloadType::Char,
            25 => UnloadType::Text,
            1114 => UnloadType::Timestamp,
            1184 => UnloadType::Timestamptz,
            1082 => UnloadType::Date,
            21 => UnloadType::Smallint,
            23 => UnloadType::Integer,
            20 => UnloadType::Bigint,
            16 => UnloadType::Boolean,
            700 => UnloadType::Real,
            701 => UnloadType::Double,
            1700 => UnloadType::Numeric,
            _ => UnloadType::Unknown,
        }
    }

    /// From a declared column type such as `varchar(64)` or
    /// `timestamp without time zone` (memory-engine path).
    pub(crate) fn from_declared(data_type: &str) -> UnloadType {
        let lower = data_type.trim().to_ascii_lowercase();
        let base = lower.split('(').next().unwrap_or("").trim();
        match base {
            "varchar" | "character varying" | "nvarchar" | "string" => UnloadType::Varchar,
            "char" | "character" | "nchar" | "bpchar" => UnloadType::Char,
            "text" => UnloadType::Text,
            "timestamp" | "timestamp without time zone" => UnloadType::Timestamp,
            "timestamptz" | "timestamp with time zone" => UnloadType::Timestamptz,
            "date" => UnloadType::Date,
            "smallint" | "int2" => UnloadType::Smallint,
            "integer" | "int" | "int4" => UnloadType::Integer,
            "bigint" | "int8" => UnloadType::Bigint,
            "boolean" | "bool" => UnloadType::Boolean,
            "real" | "float4" => UnloadType::Real,
            "double precision" | "double" | "float8" | "float" => UnloadType::Double,
            "numeric" | "decimal" => UnloadType::Numeric,
            _ => UnloadType::Unknown,
        }
    }

    /// The Redshift type name used in a VERBOSE manifest's `schema.elements`.
    pub(crate) fn redshift_base_name(self) -> &'static str {
        match self {
            UnloadType::Varchar | UnloadType::Text | UnloadType::Unknown => "character varying",
            UnloadType::Char => "character",
            UnloadType::Timestamp => "timestamp without time zone",
            UnloadType::Timestamptz => "timestamp with time zone",
            UnloadType::Date => "date",
            UnloadType::Smallint => "smallint",
            UnloadType::Integer => "integer",
            UnloadType::Bigint => "bigint",
            UnloadType::Boolean => "boolean",
            UnloadType::Real => "real",
            UnloadType::Double => "double precision",
            UnloadType::Numeric => "numeric",
        }
    }

    fn parquet_field(self, name: &str) -> Result<Type, SqlError> {
        let (physical, logical) = match self {
            UnloadType::Varchar
            | UnloadType::Char
            | UnloadType::Text
            | UnloadType::Numeric
            | UnloadType::Unknown => (PhysicalType::BYTE_ARRAY, Some(LogicalType::String)),
            UnloadType::Timestamp => (
                PhysicalType::INT64,
                Some(LogicalType::timestamp(false, TimeUnit::MICROS)),
            ),
            UnloadType::Timestamptz => (
                PhysicalType::INT64,
                Some(LogicalType::timestamp(true, TimeUnit::MICROS)),
            ),
            UnloadType::Date => (PhysicalType::INT32, Some(LogicalType::Date)),
            UnloadType::Smallint => (PhysicalType::INT32, Some(LogicalType::integer(16, true))),
            UnloadType::Integer => (PhysicalType::INT32, Some(LogicalType::integer(32, true))),
            UnloadType::Bigint => (PhysicalType::INT64, Some(LogicalType::integer(64, true))),
            UnloadType::Boolean => (PhysicalType::BOOLEAN, None),
            UnloadType::Real => (PhysicalType::FLOAT, None),
            UnloadType::Double => (PhysicalType::DOUBLE, None),
        };
        Type::primitive_type_builder(name, physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical)
            .build()
            .map_err(|err| SqlError::new(format!("UNLOAD PARQUET schema: {err}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnloadColumn {
    pub name: String,
    pub kind: UnloadType,
}

/// One object UNLOAD writes under the target prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnloadFile {
    pub suffix: String,
    pub body: Vec<u8>,
    pub content_type: &'static str,
    pub record_count: usize,
}

/// `MANIFEST` vs `MANIFEST VERBOSE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ManifestMode {
    Plain,
    Verbose,
}

/// Encodes the rows as one Snappy-compressed Parquet file. Redshift writes no
/// data file for an empty result, so zero rows give `None`.
pub(crate) fn parquet_file(
    columns: &[UnloadColumn],
    rows: &[Vec<Option<String>>],
) -> Result<Option<UnloadFile>, SqlError> {
    if rows.is_empty() {
        return Ok(None);
    }
    let parquet_err =
        |err: parquet::errors::ParquetError| SqlError::new(format!("UNLOAD PARQUET write: {err}"));
    let fields = columns
        .iter()
        .map(|c| c.kind.parquet_field(&c.name).map(Arc::new))
        .collect::<Result<Vec<_>, _>>()?;
    let schema = Type::group_type_builder("schema")
        .with_fields(fields)
        .build()
        .map_err(parquet_err)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_created_by("devcloud redshift UNLOAD".to_string())
        .build();
    let mut writer = SerializedFileWriter::new(Vec::new(), Arc::new(schema), Arc::new(properties))
        .map_err(parquet_err)?;
    let mut row_group = writer.next_row_group().map_err(parquet_err)?;
    for (index, column) in columns.iter().enumerate() {
        let values: Vec<Option<&str>> = rows
            .iter()
            .map(|row| row.get(index).and_then(|v| v.as_deref()))
            .collect();
        let Some(mut column_writer) = row_group.next_column().map_err(parquet_err)? else {
            return Err(SqlError::new(
                "UNLOAD PARQUET schema has fewer columns than the result",
            ));
        };
        write_column(column_writer.untyped(), column, &values)?;
        column_writer.close().map_err(parquet_err)?;
    }
    row_group.close().map_err(parquet_err)?;
    let body = writer.into_inner().map_err(parquet_err)?;
    Ok(Some(UnloadFile {
        suffix: PARQUET_PART_SUFFIX.to_string(),
        body,
        content_type: "application/vnd.apache.parquet",
        record_count: rows.len(),
    }))
}

fn write_column(
    writer: &mut ColumnWriter<'_>,
    column: &UnloadColumn,
    values: &[Option<&str>],
) -> Result<(), SqlError> {
    let definition_levels: Vec<i16> = values.iter().map(|v| i16::from(v.is_some())).collect();
    let present = values.iter().flatten().copied();
    let convert_err = |value: &str| {
        SqlError::new(format!(
            "UNLOAD PARQUET cannot convert value {value:?} in column {} to {}",
            column.name,
            column.kind.redshift_base_name()
        ))
    };
    let result = match writer {
        ColumnWriter::ByteArrayColumnWriter(w) => {
            let data: Vec<ByteArray> = present
                .map(|v| ByteArray::from(v.as_bytes().to_vec()))
                .collect();
            w.write_batch(&data, Some(&definition_levels), None)
        }
        ColumnWriter::Int32ColumnWriter(w) => {
            let data = present
                .map(|v| match column.kind {
                    UnloadType::Date => parse_date_days(v)
                        .and_then(|days| i32::try_from(days).ok())
                        .ok_or_else(|| convert_err(v)),
                    _ => v.trim().parse::<i32>().map_err(|_| convert_err(v)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            w.write_batch(&data, Some(&definition_levels), None)
        }
        ColumnWriter::Int64ColumnWriter(w) => {
            let data = present
                .map(|v| match column.kind {
                    UnloadType::Timestamp => parse_timestamp(v)
                        .map(|ts| ts.local_micros)
                        .ok_or_else(|| convert_err(v)),
                    UnloadType::Timestamptz => parse_timestamp(v)
                        .map(|ts| ts.utc_micros())
                        .ok_or_else(|| convert_err(v)),
                    _ => v.trim().parse::<i64>().map_err(|_| convert_err(v)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            w.write_batch(&data, Some(&definition_levels), None)
        }
        ColumnWriter::BoolColumnWriter(w) => {
            let data = present
                .map(|v| match v.trim().to_ascii_lowercase().as_str() {
                    "t" | "true" | "1" | "y" | "yes" => Ok(true),
                    "f" | "false" | "0" | "n" | "no" => Ok(false),
                    _ => Err(convert_err(v)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            w.write_batch(&data, Some(&definition_levels), None)
        }
        ColumnWriter::FloatColumnWriter(w) => {
            let data = present
                .map(|v| v.trim().parse::<f32>().map_err(|_| convert_err(v)))
                .collect::<Result<Vec<_>, _>>()?;
            w.write_batch(&data, Some(&definition_levels), None)
        }
        ColumnWriter::DoubleColumnWriter(w) => {
            let data = present
                .map(|v| v.trim().parse::<f64>().map_err(|_| convert_err(v)))
                .collect::<Result<Vec<_>, _>>()?;
            w.write_batch(&data, Some(&definition_levels), None)
        }
        _ => {
            return Err(SqlError::new(format!(
                "UNLOAD PARQUET has no writer for column {}",
                column.name
            )))
        }
    };
    result
        .map(|_| ())
        .map_err(|err| SqlError::new(format!("UNLOAD PARQUET write: {err}")))
}

/// The manifest JSON Redshift writes to `<prefix>manifest`. `urls[i]` is the
/// full URL of `files[i]`.
pub(crate) fn manifest_body(
    mode: ManifestMode,
    urls: &[String],
    files: &[UnloadFile],
    columns: &[UnloadColumn],
) -> Vec<u8> {
    let entries: Vec<serde_json::Value> = urls
        .iter()
        .zip(files)
        .map(|(url, file)| match mode {
            ManifestMode::Plain => serde_json::json!({ "url": url }),
            ManifestMode::Verbose => serde_json::json!({
                "url": url,
                "meta": {
                    "content_length": file.body.len(),
                    "record_count": file.record_count,
                },
            }),
        })
        .collect();
    let manifest = match mode {
        ManifestMode::Plain => serde_json::json!({ "entries": entries }),
        ManifestMode::Verbose => {
            let elements: Vec<serde_json::Value> = columns
                .iter()
                .map(|c| serde_json::json!({ "name": c.name, "type": { "base": c.kind.redshift_base_name() } }))
                .collect();
            serde_json::json!({
                "entries": entries,
                "schema": { "elements": elements },
                "meta": {
                    "content_length": files.iter().map(|f| f.body.len()).sum::<usize>(),
                    "record_count": files.iter().map(|f| f.record_count).sum::<usize>(),
                },
            })
        }
    };
    serde_json::to_vec(&manifest).expect("manifest JSON values always serialize")
}
