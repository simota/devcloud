//! Expression/predicate evaluation and aggregates — port of
//! `internal/services/bigquery/sql_eval.rs`, plus the raw-JSON cell helpers
//! from `tabledata_handlers.rs` (`isJSONNull`, `formatRowValues`,
//! `rawValueForResponse`, `rawValueForFieldResponse`) that the engine shares
//! with the tabledata handlers (part 3).
//!
//! legacy decodes raw JSON with `UseNumber`, so cell values carry `json.Number`
//! and re-encode as the original literal. `serde_json::Value` (without
//! `arbitrary_precision`) normalizes the number text instead (`1.50` → `1.5`,
//! `1e2` → `100.0`); integers and canonically-formatted floats — everything
//! the legacy test suite exercises — round-trip identically.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::model::{RawJson, StoredRow, TableCell, TableDataRow, TableFieldSchema, TableSchema};
use crate::responses::default_string;
use crate::server::Server;
use crate::sql_expr::{
    eval_expr, find_schema_field, schema_field_type, validate_and_infer_expr_type, SqlValue,
};
use crate::sql_parser::{
    fields_for_query, AggregateArgument, AggregateColumn, AggregateFunction, AggregateSelection,
    ComparisonOp, FromSource, SelectItem, SimpleSelectQuery, WhereCondition,
};
use crate::timestamp::{
    format_date, format_timestamp_canonical, raw_date_days, raw_timestamp_micros,
};
use crate::wire_json;

/// legacy `queryExecutionResult`.
#[derive(Debug, Clone, Default)]
pub struct QueryExecutionResult {
    pub fields: Vec<TableFieldSchema>,
    pub rows: Vec<TableDataRow>,
}

/// legacy `executeParsedQuery` (non-expression, non-aggregate fast path).
fn execute_parsed_query(
    schema: &TableSchema,
    rows: &[StoredRow],
    query: &SimpleSelectQuery,
) -> Result<QueryExecutionResult, String> {
    let selected_fields = fields_for_query(schema, &query.selected_fields)?;
    let mut filtered: Vec<&StoredRow> = rows
        .iter()
        .filter(|row| row_matches_query(row, schema, query))
        .collect();
    if !query.order_by.is_empty() {
        let order_type = schema_field_type(schema, &query.order_by);
        filtered.sort_by(|a, b| {
            let cmp = compare_typed_raw_values(
                raw_field(a, &query.order_by),
                raw_field(b, &query.order_by),
                order_type.as_deref(),
            );
            if query.order_desc {
                cmp.reverse()
            } else {
                cmp
            }
        });
    }
    if query.offset > 0 {
        if query.offset >= filtered.len() as i64 {
            filtered.clear();
        } else {
            filtered.drain(..query.offset as usize);
        }
    }
    if query.limit >= 0 && query.limit < filtered.len() as i64 {
        filtered.truncate(query.limit as usize);
    }
    let response_rows = filtered
        .iter()
        .map(|row| TableDataRow {
            f: format_row_values(&row.json, &selected_fields),
        })
        .collect();
    Ok(QueryExecutionResult {
        fields: selected_fields,
        rows: response_rows,
    })
}

/// Validates and computes the output schema for queries that contain computed
/// projections (including SQL UDF calls) or expression `WHERE` predicates.
pub fn dry_run_parsed_query_with_server(
    server: &Server,
    default_project_id: &str,
    schema: &TableSchema,
    query: &SimpleSelectQuery,
    depth: i32,
) -> Result<Vec<TableFieldSchema>, String> {
    if let Some(where_expr) = &query.where_expr {
        validate_and_infer_expr_type(
            server,
            default_project_id,
            where_expr,
            &|name| schema_field_type(schema, name),
            depth,
        )?;
    }
    if query.is_aggregate() {
        let ctx = AggregateContext {
            server,
            default_project_id,
            schema,
            depth,
        };
        return aggregate_output_fields(&ctx, query);
    }
    if !query.has_computed_select() && !matches!(query.from_source, FromSource::None) {
        return fields_for_query(schema, &query.selected_fields);
    }
    build_select_item_fields(
        server,
        default_project_id,
        schema,
        &query.select_items,
        depth,
    )
}

fn build_select_item_fields(
    server: &Server,
    default_project_id: &str,
    schema: &TableSchema,
    items: &[SelectItem],
    depth: i32,
) -> Result<Vec<TableFieldSchema>, String> {
    let mut fields = Vec::new();
    let mut unnamed_idx = 0usize;
    for item in items {
        match item {
            SelectItem::Star => {
                fields.extend(schema.fields.iter().cloned());
            }
            SelectItem::Field { name, alias } => {
                let Some(field) = schema.fields.iter().rev().find(|f| &f.name == name) else {
                    return Err(format!("selected field {name:?} does not exist"));
                };
                let mut cloned = field.clone();
                if let Some(alias) = alias {
                    cloned.name = alias.clone();
                }
                fields.push(cloned);
            }
            SelectItem::Expr { expr, alias } => {
                let field_type = validate_and_infer_expr_type(
                    server,
                    default_project_id,
                    expr,
                    &|name| schema_field_type(schema, name),
                    depth,
                )?;
                let name = match alias {
                    Some(alias) => alias.clone(),
                    None => {
                        let generated = format!("f{unnamed_idx}_");
                        unnamed_idx += 1;
                        generated
                    }
                };
                fields.push(TableFieldSchema {
                    name,
                    field_type,
                    mode: "NULLABLE".to_string(),
                    ..Default::default()
                });
            }
        }
    }
    Ok(fields)
}

/// Executes a parsed query with full support for SQL routine calls in SELECT
/// and WHERE, as well as scalar SELECT queries without FROM.
pub fn execute_parsed_query_with_server(
    server: &Server,
    default_project_id: &str,
    schema: &TableSchema,
    rows: &[StoredRow],
    query: &SimpleSelectQuery,
    depth: i32,
) -> Result<QueryExecutionResult, String> {
    if query.is_aggregate() {
        let ctx = AggregateContext {
            server,
            default_project_id,
            schema,
            depth,
        };
        let filtered = filter_rows(server, default_project_id, schema, rows, query, depth)?;
        return execute_aggregate_query(&ctx, &filtered, query);
    }
    if !query.has_computed_select()
        && query.where_expr.is_none()
        && !matches!(query.from_source, FromSource::None)
    {
        return execute_parsed_query(schema, rows, query);
    }

    if matches!(query.from_source, FromSource::None) {
        let fields = build_select_item_fields(
            server,
            default_project_id,
            schema,
            &query.select_items,
            depth,
        )?;
        let mut cells = Vec::with_capacity(fields.len());
        let mut field_idx = 0usize;
        for item in &query.select_items {
            match item {
                SelectItem::Expr { expr, .. } => {
                    let val = eval_expr(server, default_project_id, expr, &|_| None, depth)?;
                    cells.push(TableCell {
                        v: val.to_cell_value(&fields[field_idx].field_type),
                    });
                    field_idx += 1;
                }
                SelectItem::Field { name, .. } => {
                    return Err(format!("selected field {name:?} does not exist"));
                }
                SelectItem::Star => return Err("SELECT * requires FROM".to_string()),
            }
        }
        let mut response_rows = vec![TableDataRow { f: cells }];
        if query.offset > 0 {
            response_rows.clear();
        }
        if query.limit >= 0 && (query.limit as usize) < response_rows.len() {
            response_rows.truncate(query.limit as usize);
        }
        return Ok(QueryExecutionResult {
            fields,
            rows: response_rows,
        });
    }

    let filtered = filter_rows(server, default_project_id, schema, rows, query, depth)?;
    let fields = build_select_item_fields(
        server,
        default_project_id,
        schema,
        &query.select_items,
        depth,
    )?;

    // Project every matching row alongside its raw sort keys.
    let mut projected: Vec<(TableDataRow, String)> = Vec::with_capacity(filtered.len());
    let order_by_projected_idx = if !query.order_by.is_empty() {
        fields.iter().position(|f| f.name == query.order_by)
    } else {
        None
    };

    for row in &filtered {
        let mut cells = Vec::with_capacity(fields.len());
        let mut projected_raws: Vec<String> = Vec::with_capacity(fields.len());
        let mut field_idx = 0usize;
        for item in &query.select_items {
            match item {
                SelectItem::Star => {
                    for f in &schema.fields {
                        let raw = raw_field(row, &f.name);
                        let cell = if raw.is_empty() || is_json_null(raw) {
                            TableCell { v: Value::Null }
                        } else {
                            TableCell {
                                v: raw_value_for_field_response(raw, f),
                            }
                        };
                        cells.push(cell);
                        projected_raws.push(raw.to_string());
                        field_idx += 1;
                    }
                }
                SelectItem::Field { name, .. } => {
                    let f = &fields[field_idx];
                    let raw = raw_field(row, name);
                    let cell = if raw.is_empty() || is_json_null(raw) {
                        TableCell { v: Value::Null }
                    } else {
                        TableCell {
                            v: raw_value_for_field_response(raw, f),
                        }
                    };
                    cells.push(cell);
                    projected_raws.push(raw.to_string());
                    field_idx += 1;
                }
                SelectItem::Expr { expr, .. } => {
                    let f = &fields[field_idx];
                    let val = eval_expr(
                        server,
                        default_project_id,
                        expr,
                        &|name| row_ident_value(row, schema, name),
                        depth,
                    )?;
                    projected_raws.push(val.to_raw_json());
                    cells.push(TableCell {
                        v: val.to_cell_value(&f.field_type),
                    });
                    field_idx += 1;
                }
            }
        }
        let sort_key = if query.order_by.is_empty() {
            String::new()
        } else if let Some(idx) = order_by_projected_idx {
            projected_raws[idx].clone()
        } else {
            raw_field(row, &query.order_by).to_string()
        };
        projected.push((TableDataRow { f: cells }, sort_key));
    }

    if !query.order_by.is_empty() {
        let order_type = match order_by_projected_idx {
            Some(idx) => Some(fields[idx].field_type.clone()),
            None => schema_field_type(schema, &query.order_by),
        };
        projected.sort_by(|(_, a), (_, b)| {
            let cmp = compare_typed_raw_values(a, b, order_type.as_deref());
            if query.order_desc {
                cmp.reverse()
            } else {
                cmp
            }
        });
    }
    if query.offset > 0 {
        if query.offset >= projected.len() as i64 {
            projected.clear();
        } else {
            projected.drain(..query.offset as usize);
        }
    }
    if query.limit >= 0 && query.limit < projected.len() as i64 {
        projected.truncate(query.limit as usize);
    }
    let response_rows = projected.into_iter().map(|(row, _)| row).collect();
    Ok(QueryExecutionResult {
        fields,
        rows: response_rows,
    })
}

fn filter_rows<'a>(
    server: &Server,
    default_project_id: &str,
    schema: &TableSchema,
    rows: &'a [StoredRow],
    query: &SimpleSelectQuery,
    depth: i32,
) -> Result<Vec<&'a StoredRow>, String> {
    let mut filtered = Vec::new();
    for row in rows {
        let matched = if let Some(where_expr) = &query.where_expr {
            let val = eval_expr(
                server,
                default_project_id,
                where_expr,
                &|name| row_ident_value(row, schema, name),
                depth,
            )?;
            match val {
                SqlValue::Bool(b) => b,
                SqlValue::Null => false,
                _ => return Err("WHERE condition must evaluate to BOOLEAN".to_string()),
            }
        } else {
            row_matches_query(row, schema, query)
        };
        if matched {
            filtered.push(row);
        }
    }
    Ok(filtered)
}

fn row_ident_value(row: &StoredRow, schema: &TableSchema, name: &str) -> Option<SqlValue> {
    let field = find_schema_field(schema, name)?;
    let raw = row.json.get(&field.name).map(|r| r.get()).unwrap_or("");
    Some(SqlValue::from_raw_json(raw, Some(field)))
}

/// Missing key ≙ legacy nil `json.RawMessage` (empty bytes): every decode fails,
/// numeric comparison falls back to the empty string.
fn raw_field<'a>(row: &'a StoredRow, name: &str) -> &'a str {
    row.json.get(name).map(|raw| raw.get()).unwrap_or("")
}

/// legacy `queryResultRowsToStoredRows`.
pub fn query_result_rows_to_stored_rows(result: &QueryExecutionResult) -> Vec<StoredRow> {
    result
        .rows
        .iter()
        .map(|row| {
            let mut values: BTreeMap<String, RawJson> = BTreeMap::new();
            for (i, field) in result.fields.iter().enumerate() {
                let value = row
                    .f
                    .get(i)
                    .map(|cell| cell.v.clone())
                    .unwrap_or(Value::Null);
                let raw =
                    String::from_utf8(wire_json::marshal(&value)).expect("marshaled json is utf-8");
                let raw = serde_json::value::RawValue::from_string(raw)
                    .expect("marshaled json is a valid raw value");
                values.insert(field.name.clone(), raw);
            }
            StoredRow {
                insert_id: String::new(),
                json: values,
                inserted_at: String::new(),
            }
        })
        .collect()
}

struct AggregateContext<'a> {
    server: &'a Server,
    default_project_id: &'a str,
    schema: &'a TableSchema,
    depth: i32,
}

/// Output schema of an aggregate query, in SELECT order.
fn aggregate_output_fields(
    ctx: &AggregateContext,
    query: &SimpleSelectQuery,
) -> Result<Vec<TableFieldSchema>, String> {
    let mut fields = Vec::with_capacity(query.aggregate_columns.len());
    for column in &query.aggregate_columns {
        match column {
            AggregateColumn::GroupKey => {
                fields.extend(fields_for_query(
                    ctx.schema,
                    std::slice::from_ref(&query.group_by),
                )?);
            }
            AggregateColumn::Aggregate(aggregate) => fields.push(TableFieldSchema {
                name: aggregate.name.clone(),
                field_type: aggregate_result_type(ctx, aggregate)?,
                mode: "NULLABLE".to_string(),
                ..Default::default()
            }),
        }
    }
    Ok(fields)
}

/// legacy `aggregateField`: the first schema field with that name.
fn aggregate_field<'a>(
    schema: &'a TableSchema,
    field_name: &str,
) -> Result<&'a TableFieldSchema, String> {
    schema
        .fields
        .iter()
        .find(|f| f.name == field_name)
        .ok_or_else(|| format!("aggregate field {field_name:?} does not exist"))
}

/// legacy `aggregateDryRunFields`: COUNT/COUNTIF → INTEGER, SUM keeps the
/// numeric type, AVG → FLOAT, MIN/MAX keep the input type.
fn aggregate_result_type(
    ctx: &AggregateContext,
    aggregate: &AggregateSelection,
) -> Result<String, String> {
    let field = match &aggregate.argument {
        AggregateArgument::Star => return Ok("INTEGER".to_string()),
        AggregateArgument::Predicate(predicate) => {
            let predicate_type = validate_and_infer_expr_type(
                ctx.server,
                ctx.default_project_id,
                predicate,
                &|name| schema_field_type(ctx.schema, name),
                ctx.depth,
            )?;
            if !matches!(
                predicate_type.to_ascii_uppercase().as_str(),
                "BOOLEAN" | "BOOL"
            ) {
                return Err("COUNTIF requires a BOOLEAN expression".to_string());
            }
            return Ok("INTEGER".to_string());
        }
        AggregateArgument::Field(field_name) => aggregate_field(ctx.schema, field_name)?,
    };
    match aggregate.function {
        AggregateFunction::Count | AggregateFunction::CountIf => Ok("INTEGER".to_string()),
        AggregateFunction::Sum => {
            if !is_numeric_field(field) {
                return Err("SUM requires a numeric field".to_string());
            }
            Ok(aggregate_numeric_type(field))
        }
        AggregateFunction::Avg => {
            if !is_numeric_field(field) {
                return Err("AVG requires a numeric field".to_string());
            }
            Ok("FLOAT".to_string())
        }
        AggregateFunction::Min | AggregateFunction::Max => {
            Ok(default_string(field.field_type.clone(), "STRING"))
        }
    }
}

/// legacy `executeAggregateQuery` / `executeGroupedAggregateQuery`, generalized
/// to any number of aggregate columns.
fn execute_aggregate_query(
    ctx: &AggregateContext,
    rows: &[&StoredRow],
    query: &SimpleSelectQuery,
) -> Result<QueryExecutionResult, String> {
    let fields = aggregate_output_fields(ctx, query)?;
    if query.group_by.is_empty() {
        let mut response_rows = vec![TableDataRow {
            f: aggregate_cells(ctx, query, &fields, rows, "")?,
        }];
        if query.offset > 0 || query.limit == 0 {
            response_rows.clear();
        }
        return Ok(QueryExecutionResult {
            fields,
            rows: response_rows,
        });
    }
    // Groups are keyed by the raw JSON text of the grouped value (missing →
    // "null"), like legacy `string(raw)` map key. legacy sorts the keys with a
    // non-stable sort over random map iteration order; keys are unique, so the
    // only ties `compareRawValues` can report are numerically-equal distinct
    // literals, where legacy order is unspecified — first-seen stable order here.
    let group_type = schema_field_type(ctx.schema, &query.group_by);
    let mut keys: Vec<String> = Vec::new();
    let mut groups: BTreeMap<String, Vec<&StoredRow>> = BTreeMap::new();
    for row in rows {
        let raw = row
            .json
            .get(&query.group_by)
            .map(|raw| raw.get())
            .unwrap_or("null");
        let key =
            canonical_temporal_raw(raw, group_type.as_deref()).unwrap_or_else(|| raw.to_string());
        if !groups.contains_key(&key) {
            keys.push(key.clone());
        }
        groups.entry(key).or_default().push(row);
    }
    keys.sort_by(|a, b| {
        let cmp = compare_typed_raw_values(a, b, group_type.as_deref());
        if query.order_desc {
            cmp.reverse()
        } else {
            cmp
        }
    });
    if !query.order_by.is_empty() && query.order_by != query.group_by {
        return Err("ORDER BY supports grouped field only for GROUP BY queries".to_string());
    }
    if query.offset > 0 {
        if query.offset >= keys.len() as i64 {
            keys.clear();
        } else {
            keys.drain(..query.offset as usize);
        }
    }
    if query.limit >= 0 && query.limit < keys.len() as i64 {
        keys.truncate(query.limit as usize);
    }
    let mut response_rows = Vec::with_capacity(keys.len());
    for key in &keys {
        response_rows.push(TableDataRow {
            f: aggregate_cells(ctx, query, &fields, &groups[key], key)?,
        });
    }
    Ok(QueryExecutionResult {
        fields,
        rows: response_rows,
    })
}

/// One output row: the group key cell (`group_key` is its raw JSON) and one
/// cell per aggregate over `rows`.
fn aggregate_cells(
    ctx: &AggregateContext,
    query: &SimpleSelectQuery,
    fields: &[TableFieldSchema],
    rows: &[&StoredRow],
    group_key: &str,
) -> Result<Vec<TableCell>, String> {
    let mut cells = Vec::with_capacity(fields.len());
    for (column, field) in query.aggregate_columns.iter().zip(fields) {
        let v = match column {
            AggregateColumn::GroupKey if is_json_null(group_key) => Value::Null,
            AggregateColumn::GroupKey => raw_value_for_field_response(group_key, field),
            AggregateColumn::Aggregate(aggregate) => aggregate_value(ctx, rows, aggregate)?,
        };
        cells.push(TableCell { v });
    }
    Ok(cells)
}

/// One aggregate over `rows`. Counts and SUM render as JSON strings (legacy
/// `singleAggregateResult`); MIN/MAX return the stored value as-is, so they use
/// the same wire format as selecting the column; empty input gives `0` for
/// counts and NULL otherwise.
fn aggregate_value(
    ctx: &AggregateContext,
    rows: &[&StoredRow],
    aggregate: &AggregateSelection,
) -> Result<Value, String> {
    let field = match &aggregate.argument {
        AggregateArgument::Star => return Ok(Value::String(rows.len().to_string())),
        AggregateArgument::Predicate(predicate) => {
            let mut count = 0usize;
            for row in rows {
                match eval_expr(
                    ctx.server,
                    ctx.default_project_id,
                    predicate,
                    &|name| row_ident_value(row, ctx.schema, name),
                    ctx.depth,
                )? {
                    SqlValue::Bool(true) => count += 1,
                    SqlValue::Bool(false) | SqlValue::Null => {}
                    _ => return Err("COUNTIF requires a BOOLEAN expression".to_string()),
                }
            }
            return Ok(Value::String(count.to_string()));
        }
        AggregateArgument::Field(field_name) => aggregate_field(ctx.schema, field_name)?,
    };
    let non_null_raws = rows.iter().filter_map(|row| {
        row.json
            .get(&field.name)
            .map(|raw| raw.get())
            .filter(|raw| !is_json_null(raw))
    });
    match aggregate.function {
        AggregateFunction::Count if aggregate.distinct => {
            let distinct: BTreeSet<String> = non_null_raws
                .map(|raw| SqlValue::from_raw_json(raw, Some(field)).to_raw_json())
                .collect();
            Ok(Value::String(distinct.len().to_string()))
        }
        AggregateFunction::Count | AggregateFunction::CountIf => {
            Ok(Value::String(non_null_raws.count().to_string()))
        }
        AggregateFunction::Sum => {
            if !is_numeric_field(field) {
                return Err("SUM requires a numeric field".to_string());
            }
            let (sum, count) = sum_aggregate(rows, &field.name, is_integer_field(field))?;
            Ok(if count == 0 {
                Value::Null
            } else {
                Value::String(sum)
            })
        }
        AggregateFunction::Avg => {
            if !is_numeric_field(field) {
                return Err("AVG requires a numeric field".to_string());
            }
            let (sum, count) = float_aggregate(rows, &field.name)?;
            Ok(if count == 0 {
                Value::Null
            } else {
                Value::String(format_float_legacy(sum / count as f64))
            })
        }
        AggregateFunction::Min | AggregateFunction::Max => {
            Ok(min_max_aggregate(rows, field, aggregate.function)
                .map(raw_value_for_response)
                .unwrap_or(Value::Null))
        }
    }
}

/// legacy `sumAggregate`. Integer sums wrap on overflow like legacy `int64 +=`.
fn sum_aggregate(
    rows: &[&StoredRow],
    field_name: &str,
    integer: bool,
) -> Result<(String, usize), String> {
    if integer {
        let mut sum: i64 = 0;
        let mut count = 0;
        for row in rows {
            let Some(raw) = row.json.get(field_name) else {
                continue;
            };
            if is_json_null(raw.get()) {
                continue;
            }
            let Some(value) = raw_int(raw.get()) else {
                return Err("SUM field contains a non-integer value".to_string());
            };
            sum = sum.wrapping_add(value);
            count += 1;
        }
        return Ok((sum.to_string(), count));
    }
    let (sum, count) = float_aggregate(rows, field_name)?;
    Ok((format_float_legacy(sum), count))
}

/// legacy `floatAggregate`.
fn float_aggregate(rows: &[&StoredRow], field_name: &str) -> Result<(f64, usize), String> {
    let mut sum = 0.0;
    let mut count = 0;
    for row in rows {
        let Some(raw) = row.json.get(field_name) else {
            continue;
        };
        if is_json_null(raw.get()) {
            continue;
        }
        let Some(value) = raw_float(raw.get()) else {
            return Err("aggregate field contains a non-numeric value".to_string());
        };
        sum += value;
        count += 1;
    }
    Ok((sum, count))
}

/// legacy `minMaxAggregate`.
fn min_max_aggregate<'a>(
    rows: &[&'a StoredRow],
    field: &TableFieldSchema,
    function: AggregateFunction,
) -> Option<&'a str> {
    let mut selected: Option<&str> = None;
    for row in rows {
        let Some(raw) = row.json.get(&field.name) else {
            continue;
        };
        let raw = raw.get();
        if is_json_null(raw) {
            continue;
        }
        let Some(current) = selected else {
            selected = Some(raw);
            continue;
        };
        let cmp = compare_typed_raw_values(raw, current, Some(&field.field_type));
        if function == AggregateFunction::Min && cmp == Ordering::Less
            || function == AggregateFunction::Max && cmp == Ordering::Greater
        {
            selected = Some(raw);
        }
    }
    selected
}

/// legacy `isNumericField`.
pub(crate) fn is_numeric_field(field: &TableFieldSchema) -> bool {
    matches!(
        default_string(field.field_type.clone(), "STRING")
            .to_uppercase()
            .as_str(),
        "INTEGER" | "INT64" | "FLOAT" | "FLOAT64" | "NUMERIC" | "BIGNUMERIC"
    )
}

/// legacy `isIntegerField`.
pub(crate) fn is_integer_field(field: &TableFieldSchema) -> bool {
    matches!(
        default_string(field.field_type.clone(), "STRING")
            .to_uppercase()
            .as_str(),
        "INTEGER" | "INT64"
    )
}

/// legacy `aggregateNumericType`.
pub(crate) fn aggregate_numeric_type(field: &TableFieldSchema) -> String {
    if is_integer_field(field) {
        return "INTEGER".to_string();
    }
    let field_type = default_string(field.field_type.clone(), "FLOAT").to_uppercase();
    if field_type == "FLOAT64" {
        "FLOAT".to_string()
    } else {
        field_type
    }
}

/// legacy `rowMatchesQuery`. The legacy fallbacks that rebuild the groups from the
/// flattened `WhereConditions` / legacy single-condition fields are
/// unreachable from the parser (it always fills the groups), so only the
/// groups are consulted.
fn row_matches_query(row: &StoredRow, schema: &TableSchema, query: &SimpleSelectQuery) -> bool {
    if query.where_condition_groups.is_empty() {
        return true;
    }
    query
        .where_condition_groups
        .iter()
        .any(|group| row_matches_all_conditions(row, schema, group))
}

/// legacy `rowMatchesAllConditions`.
fn row_matches_all_conditions(
    row: &StoredRow,
    schema: &TableSchema,
    conditions: &[WhereCondition],
) -> bool {
    conditions.iter().all(|condition| {
        let Some(raw) = row.json.get(&condition.field) else {
            return false;
        };
        let raw = raw.get();
        if is_json_null(raw) {
            return false;
        }
        let field_type = schema_field_type(schema, &condition.field);
        let cmp = compare_typed_raw_values(raw, &condition.value_raw, field_type.as_deref());
        let matches = match condition.op {
            ComparisonOp::Eq => cmp == Ordering::Equal,
            ComparisonOp::NotEq => cmp != Ordering::Equal,
            ComparisonOp::Gt => cmp == Ordering::Greater,
            ComparisonOp::Ge => cmp != Ordering::Less,
            ComparisonOp::Lt => cmp == Ordering::Less,
            ComparisonOp::Le => cmp != Ordering::Greater,
        };
        // legacy spells every `NOT <op>` case out; each is the exact negation.
        matches != condition.negated
    })
}

/// [`compare_raw_values`] that orders TIMESTAMP values as instants and DATE
/// values as dates whenever both sides parse as such.
fn compare_typed_raw_values(left: &str, right: &str, field_type: Option<&str>) -> Ordering {
    let field_type = field_type.unwrap_or("").to_ascii_uppercase();
    let parsed = match field_type.as_str() {
        "TIMESTAMP" => raw_timestamp_micros(left).zip(raw_timestamp_micros(right)),
        "DATE" => raw_date_days(left).zip(raw_date_days(right)),
        _ => None,
    };
    match parsed {
        Some((left, right)) => left.cmp(&right),
        None => compare_raw_values(left, right),
    }
}

/// The canonical JSON spelling of a TIMESTAMP / DATE raw value, so equal
/// instants written differently group together.
fn canonical_temporal_raw(raw: &str, field_type: Option<&str>) -> Option<String> {
    let canonical = match field_type?.to_ascii_uppercase().as_str() {
        "TIMESTAMP" => format_timestamp_canonical(raw_timestamp_micros(raw)?),
        "DATE" => format_date(raw_date_days(raw)?),
        _ => return None,
    };
    Some(String::from_utf8(wire_json::marshal(&canonical)).expect("json string is utf-8"))
}

/// legacy `compareRawValues`: numeric comparison when both sides parse as floats
/// (NaN compares equal, like legacy `<`/`>` chain), otherwise byte-wise string
/// comparison of the `fmt.Sprint`-rendered decoded values.
pub(crate) fn compare_raw_values(left: &str, right: &str) -> Ordering {
    if let (Some(left_number), Some(right_number)) = (raw_float(left), raw_float(right)) {
        return left_number
            .partial_cmp(&right_number)
            .unwrap_or(Ordering::Equal);
    }
    legacy_sprint(&raw_value_for_response(left)).cmp(&legacy_sprint(&raw_value_for_response(right)))
}

/// legacy `rawFloat`: a JSON string parsed with `ParseFloat`, or a JSON number.
pub(crate) fn raw_float(raw: &str) -> Option<f64> {
    if let Ok(as_string) = serde_json::from_str::<String>(raw) {
        return as_string.parse::<f64>().ok();
    }
    match first_json_value(raw) {
        Some(Value::Number(number)) => number.as_f64(),
        _ => None,
    }
}

/// legacy `rawInt`.
pub(crate) fn raw_int(raw: &str) -> Option<i64> {
    if let Ok(as_string) = serde_json::from_str::<String>(raw) {
        return as_string.parse::<i64>().ok();
    }
    match first_json_value(raw) {
        Some(Value::Number(number)) => number.as_i64(),
        _ => None,
    }
}

/// legacy `isJSONNull` (tabledata_handlers.rs).
pub(crate) fn is_json_null(raw: &str) -> bool {
    raw.trim().eq_ignore_ascii_case("null")
}

/// legacy `formatRowValues` (tabledata_handlers.rs).
pub(crate) fn format_row_values(
    row: &BTreeMap<String, RawJson>,
    fields: &[TableFieldSchema],
) -> Vec<TableCell> {
    fields
        .iter()
        .map(|field| match row.get(&field.name) {
            Some(raw) if !is_json_null(raw.get()) => TableCell {
                v: raw_value_for_field_response(raw.get(), field),
            },
            _ => TableCell { v: Value::Null },
        })
        .collect()
}

/// legacy `rawValueForFieldResponse` (tabledata_handlers.rs): INTEGER/BOOLEAN
/// (and NUMERIC) cells render as strings, everything else decodes as-is.
pub(crate) fn raw_value_for_field_response(raw: &str, field: &TableFieldSchema) -> Value {
    if field.mode.eq_ignore_ascii_case("REPEATED") {
        return raw_value_for_response(raw);
    }
    match default_string(field.field_type.clone(), "STRING")
        .to_uppercase()
        .as_str()
    {
        "INTEGER" | "INT64" => {
            if let Some(value) = raw_int(raw) {
                return Value::String(value.to_string());
            }
        }
        "BOOLEAN" | "BOOL" => {
            if let Ok(value) = serde_json::from_str::<bool>(raw) {
                return Value::String(value.to_string());
            }
        }
        "NUMERIC" | "BIGNUMERIC" => {
            if let Ok(value) = serde_json::from_str::<String>(raw) {
                return Value::String(value);
            }
            if let Some(Value::Number(number)) = first_json_value(raw) {
                return Value::String(number.to_string());
            }
        }
        _ => {}
    }
    raw_value_for_response(raw)
}

/// legacy `rawValueForResponse` (tabledata_handlers.rs): decode the first JSON
/// value (trailing bytes ignored, like a single `Decoder.Decode` call);
/// undecodable bytes come back as their literal text.
pub(crate) fn raw_value_for_response(raw: &str) -> Value {
    match first_json_value(raw) {
        Some(value) => value,
        None => Value::String(raw.to_string()),
    }
}

fn first_json_value(raw: &str) -> Option<Value> {
    match serde_json::Deserializer::from_str(raw)
        .into_iter::<Value>()
        .next()
    {
        Some(Ok(value)) => Some(value),
        _ => None,
    }
}

/// legacy `fmt.Sprint` over a `UseNumber`-decoded JSON value: `nil` → `<nil>`,
/// slices space-joined in brackets, maps as `map[k:v ...]` with sorted keys
/// (serde's `Value` object map is a `BTreeMap`, matching legacy sorted `Sprint`).
pub(crate) fn legacy_sprint(value: &Value) -> String {
    match value {
        Value::Null => "<nil>".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(legacy_sprint).collect();
            format!("[{}]", parts.join(" "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, value)| format!("{key}:{}", legacy_sprint(value)))
                .collect();
            format!("map[{}]", parts.join(" "))
        }
    }
}

/// legacy `strconv.FormatFloat(value, 'f', -1, 64)`: shortest round-trip decimal,
/// never scientific notation — Rust's `Display` for `f64` matches, except for
/// the non-finite spellings.
fn format_float_legacy(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    format!("{value}")
}
