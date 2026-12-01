//! PostgreSQL wire type constants and the SQL value/type inference rules.
//!
//! Parity: `internal/services/redshift/pgwire.rs` (the type OID constants) and
//! `internal/services/redshift/sql_types.rs`.

pub const PG_TYPE_BOOL_OID: i32 = 16;
pub const PG_TYPE_BYTEA_OID: i32 = 17;
pub const PG_TYPE_NAME_OID: i32 = 19;
pub const PG_TYPE_INT8_OID: i32 = 20;
pub const PG_TYPE_INT2_OID: i32 = 21;
pub const PG_TYPE_INT4_OID: i32 = 23;
pub const PG_TYPE_TEXT_OID: i32 = 25;
pub const PG_TYPE_OID_OID: i32 = 26;
pub const PG_TYPE_FLOAT4_OID: i32 = 700;
pub const PG_TYPE_FLOAT8_OID: i32 = 701;
pub const PG_TYPE_UNKNOWN_OID: i32 = 705;
pub const PG_TYPE_BPCHAR_OID: i32 = 1042;
pub const PG_TYPE_VARCHAR_OID: i32 = 1043;
pub const PG_TYPE_DATE_OID: i32 = 1082;
pub const PG_TYPE_TIME_OID: i32 = 1083;
pub const PG_TYPE_TIMESTAMP_OID: i32 = 1114;
pub const PG_TYPE_TIMESTAMPTZ_OID: i32 = 1184;
pub const PG_TYPE_INTERVAL_OID: i32 = 1186;
pub const PG_TYPE_TIMETZ_OID: i32 = 1266;
pub const PG_TYPE_NUMERIC_OID: i32 = 1700;
pub const PG_DEFAULT_BACKEND_PID: i32 = 1;

/// One result-column descriptor (name + PG type OID + type size), as carried in
/// a pgwire RowDescription. Mirrors legacy `pgField`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgField {
    pub name: String,
    pub type_oid: i32,
    pub type_size: i16,
}

/// Mirrors `inferLiteralPGType`: integers → int4, true/false → bool, values
/// containing `.`/`e`/`E` that parse as floats → float8, everything else varchar.
pub fn infer_literal_pg_type(value: &str) -> (i32, i16) {
    if value.parse::<i64>().is_ok() {
        return (PG_TYPE_INT4_OID, 4);
    }
    if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
        return (PG_TYPE_BOOL_OID, 1);
    }
    if value.contains(['.', 'e', 'E']) && value.parse::<f64>().is_ok() {
        return (PG_TYPE_FLOAT8_OID, 8);
    }
    (PG_TYPE_VARCHAR_OID, -1)
}

/// Maps a declared column type (`bigint`, `varchar(64)`, `timestamp`, ...)
/// to its PG type OID. Types outside the table keep the legacy `pgTypeOID`
/// rules: anything containing "int" is int4, "double"/"float" is float8, and
/// the rest varchar.
pub fn pg_type_oid(data_type: &str) -> i32 {
    let normalized = data_type.to_lowercase();
    let base = normalized
        .split('(')
        .next()
        .unwrap_or_default()
        .trim()
        .to_string();
    match base.as_str() {
        "smallint" | "int2" => return PG_TYPE_INT2_OID,
        "integer" | "int" | "int4" => return PG_TYPE_INT4_OID,
        "bigint" | "int8" => return PG_TYPE_INT8_OID,
        "bool" | "boolean" => return PG_TYPE_BOOL_OID,
        "real" | "float4" => return PG_TYPE_FLOAT4_OID,
        "double" | "double precision" | "float" | "float8" => return PG_TYPE_FLOAT8_OID,
        "numeric" | "decimal" => return PG_TYPE_NUMERIC_OID,
        "date" => return PG_TYPE_DATE_OID,
        "time" | "time without time zone" => return PG_TYPE_TIME_OID,
        "timetz" | "time with time zone" => return PG_TYPE_TIMETZ_OID,
        "timestamp" | "timestamp without time zone" => return PG_TYPE_TIMESTAMP_OID,
        "timestamptz" | "timestamp with time zone" => return PG_TYPE_TIMESTAMPTZ_OID,
        "char" | "character" | "nchar" | "bpchar" => return PG_TYPE_BPCHAR_OID,
        "interval" => return PG_TYPE_INTERVAL_OID,
        _ => {}
    }
    if normalized.contains("int") {
        return PG_TYPE_INT4_OID;
    }
    if normalized.contains("double") || normalized.contains("float") {
        return PG_TYPE_FLOAT8_OID;
    }
    PG_TYPE_VARCHAR_OID
}

/// The PG `typlen` of a declared column type (-1 for variable width).
pub fn pg_type_size(data_type: &str) -> i16 {
    pg_oid_type_size(pg_type_oid(data_type))
}

/// The PG `typlen` of a type OID (-1 for variable width).
pub fn pg_oid_type_size(type_oid: i32) -> i16 {
    match type_oid {
        PG_TYPE_BOOL_OID => 1,
        PG_TYPE_INT2_OID => 2,
        PG_TYPE_INT4_OID | PG_TYPE_OID_OID | PG_TYPE_FLOAT4_OID | PG_TYPE_DATE_OID => 4,
        PG_TYPE_INT8_OID
        | PG_TYPE_FLOAT8_OID
        | PG_TYPE_TIME_OID
        | PG_TYPE_TIMESTAMP_OID
        | PG_TYPE_TIMESTAMPTZ_OID => 8,
        PG_TYPE_TIMETZ_OID => 12,
        PG_TYPE_INTERVAL_OID => 16,
        PG_TYPE_NAME_OID => 64,
        _ => -1,
    }
}

/// OID → short PG type name (`pgFieldTypeName`), also the declared type a
/// result column gets in `CREATE TABLE AS`.
pub fn pg_field_type_name(field: &PgField) -> &'static str {
    match field.type_oid {
        PG_TYPE_BOOL_OID => "bool",
        PG_TYPE_BYTEA_OID => "bytea",
        PG_TYPE_INT2_OID => "int2",
        PG_TYPE_INT4_OID => "int4",
        PG_TYPE_INT8_OID => "int8",
        PG_TYPE_FLOAT4_OID => "float4",
        PG_TYPE_FLOAT8_OID => "float8",
        PG_TYPE_NUMERIC_OID => "numeric",
        PG_TYPE_DATE_OID => "date",
        PG_TYPE_TIME_OID => "time",
        PG_TYPE_TIMETZ_OID => "timetz",
        PG_TYPE_TIMESTAMP_OID => "timestamp",
        PG_TYPE_TIMESTAMPTZ_OID => "timestamptz",
        PG_TYPE_INTERVAL_OID => "interval",
        PG_TYPE_BPCHAR_OID => "bpchar",
        _ => "varchar",
    }
}
