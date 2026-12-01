//! SQL parsing — port of `internal/services/bigquery/sql_parser.rs` plus the
//! engine-internal structs from `types.rs` (`simpleSelectQuery`,
//! `aggregateSelection`, `whereCondition`).
//!
//! The legacy parser keeps the aggregate function and comparison operators as
//! strings (`""` meaning "no aggregate", `"NOT >="` for negated operators);
//! here they are enums ([`AggregateColumn`], [`ComparisonOp`] + `negated`)
//! with exhaustive matches, so legacy "unsupported aggregate function" /
//! "unsupported WHERE operator" defensive branches are unrepresentable. Unlike
//! legacy (one aggregate per SELECT), any number of aggregates may be selected,
//! optionally next to the single `GROUP BY` field. legacy `simpleSelectQuery.WhereConditions` /
//! `WhereField`/`WhereOperator`/`WhereValueRaw` mirrors of the first parsed
//! condition are write-only outside a fallback in `rowMatchesQuery` that the
//! parser can never trigger (it always fills the groups), so only
//! `where_condition_groups` is kept.
//!
//! Keyword scanning uses ASCII case folding over byte indices. legacy uppercases
//! with `strings.ToUpper` and slices the *original* query at indices found in
//! the uppercased copy — identical for all-ASCII queries; for the exotic
//! non-ASCII characters whose uppercase changes byte length legacy silently
//! produces garbled slices, which is not behavior worth reproducing.

use crate::model::{QueryParameter, TableFieldSchema, TableSchema};
use crate::responses::default_string;
use crate::sql_expr::{find_top_level_keyword, parse_expr, split_top_level_commas, SqlExpr};
use crate::validation::validate_resource_id;
use crate::wire_json;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MlTableFunctionKind {
    Predict,
    Evaluate,
    Weights,
}

#[derive(Debug, Clone, Default)]
pub enum FromSource {
    #[default]
    None,
    Table {
        project_id: String,
        dataset_id: String,
        table_id: String,
    },
    TableValuedFunction {
        name_parts: Vec<String>,
        args: Vec<SqlExpr>,
    },
    MlTableFunction {
        kind: MlTableFunctionKind,
        model_project_id: String,
        model_dataset_id: String,
        model_id: String,
        input_sql: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub enum SelectItem {
    Star,
    Field {
        name: String,
        alias: Option<String>,
    },
    Expr {
        expr: SqlExpr,
        alias: Option<String>,
    },
}

/// legacy `simpleSelectQuery`.
#[derive(Debug, Clone, Default)]
pub struct SimpleSelectQuery {
    pub project_id: String,
    pub dataset_id: String,
    pub table_id: String,
    pub from_source: FromSource,
    pub selected_fields: Vec<String>,
    pub select_items: Vec<SelectItem>,
    /// Output columns of an aggregate query in SELECT order; empty ≙ not an
    /// aggregate query.
    pub aggregate_columns: Vec<AggregateColumn>,
    pub where_condition_groups: Vec<Vec<WhereCondition>>,
    pub where_expr: Option<SqlExpr>,
    pub group_by: String,
    pub order_by: String,
    pub order_desc: bool,
    /// `-1` ≙ no LIMIT clause (legacy initializes `Limit: -1`).
    pub limit: i64,
    pub offset: i64,
}

impl SimpleSelectQuery {
    pub fn is_aggregate(&self) -> bool {
        !self.aggregate_columns.is_empty()
    }

    pub fn has_computed_select(&self) -> bool {
        self.select_items.iter().any(|item| {
            matches!(
                item,
                SelectItem::Expr { .. } | SelectItem::Field { alias: Some(_), .. }
            )
        })
    }
}

/// One output column of an aggregate query.
#[derive(Debug, Clone)]
pub enum AggregateColumn {
    /// The selected `GROUP BY` field (`SimpleSelectQuery::group_by`).
    GroupKey,
    Aggregate(AggregateSelection),
}

/// legacy `aggregateSelection`; `name` is the alias, or BigQuery's `f<n>_` for
/// the n-th unaliased column.
#[derive(Debug, Clone)]
pub struct AggregateSelection {
    pub function: AggregateFunction,
    pub argument: AggregateArgument,
    pub distinct: bool,
    pub name: String,
}

#[derive(Debug, Clone)]
pub enum AggregateArgument {
    Star,
    Field(String),
    Predicate(SqlExpr),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    Count,
    CountIf,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggregateFunction {
    pub(crate) fn name(self) -> &'static str {
        match self {
            AggregateFunction::Count => "COUNT",
            AggregateFunction::CountIf => "COUNTIF",
            AggregateFunction::Sum => "SUM",
            AggregateFunction::Avg => "AVG",
            AggregateFunction::Min => "MIN",
            AggregateFunction::Max => "MAX",
        }
    }
}

const AGGREGATE_FUNCTIONS: [AggregateFunction; 6] = [
    AggregateFunction::Count,
    AggregateFunction::CountIf,
    AggregateFunction::Sum,
    AggregateFunction::Avg,
    AggregateFunction::Min,
    AggregateFunction::Max,
];

/// legacy `whereCondition`. The operator string (`"NOT <op>"` when negated) is
/// split into [`ComparisonOp`] + `negated`; `value_raw` is the JSON literal
/// text (legacy `json.RawMessage`).
#[derive(Debug, Clone)]
pub struct WhereCondition {
    pub field: String,
    pub op: ComparisonOp,
    pub negated: bool,
    pub value_raw: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComparisonOp {
    Eq,
    NotEq,
    Gt,
    Ge,
    Lt,
    Le,
}

/// legacy `parseSimpleSelect`.
pub fn parse_simple_select(
    raw_query: &str,
    default_project_id: &str,
) -> Result<SimpleSelectQuery, String> {
    // legacy: TrimSpace(TrimSuffix(rawQuery, ";")) — the semicolon is stripped
    // only when it is the literal last byte, *before* trimming whitespace.
    let query = raw_query.strip_suffix(';').unwrap_or(raw_query).trim();
    if query.is_empty() {
        return Err("query is required".to_string());
    }
    let upper = query.to_ascii_uppercase();
    if !upper.starts_with("SELECT ") {
        return Err("only SELECT queries are supported".to_string());
    }
    let Some(from_index) = find_top_level_keyword(query, " FROM ") else {
        return parse_scalar_select(query);
    };
    let selected = query["SELECT ".len()..from_index].trim();
    if selected.is_empty() {
        return Err("SELECT list is required".to_string());
    }
    let rest = query[from_index + " FROM ".len()..].trim();
    let (from_source, rest) = parse_from_source(rest, default_project_id)?;
    let (project_id, dataset_id, table_id) = match &from_source {
        FromSource::Table {
            project_id,
            dataset_id,
            table_id,
        } => (project_id.clone(), dataset_id.clone(), table_id.clone()),
        _ => (String::new(), String::new(), String::new()),
    };
    let mut parsed = SimpleSelectQuery {
        project_id,
        dataset_id,
        table_id,
        from_source,
        limit: -1,
        ..Default::default()
    };
    if let Some(list) = parse_aggregate_columns(selected)? {
        parsed.aggregate_columns = list.columns;
        parsed.selected_fields = list.group_field.into_iter().collect();
    } else {
        let items = parse_select_items(selected)?;
        if items.is_empty() {
            return Err("SELECT list is required".to_string());
        }
        let all_plain = items.iter().all(|item| {
            matches!(
                item,
                SelectItem::Star | SelectItem::Field { alias: None, .. }
            )
        });
        if all_plain {
            parsed.selected_fields = items
                .iter()
                .map(|item| match item {
                    SelectItem::Star => "*".to_string(),
                    SelectItem::Field { name, .. } => name.clone(),
                    SelectItem::Expr { .. } => unreachable!(),
                })
                .collect();
        }
        parsed.select_items = items;
    }
    let mut rest = rest.trim();
    while !rest.is_empty() {
        let upper_rest = rest.to_ascii_uppercase();
        if upper_rest.starts_with("WHERE ") {
            let mut condition_end = rest.len();
            for marker in [" GROUP BY ", " ORDER BY ", " LIMIT ", " OFFSET "] {
                if let Some(idx) = find_top_level_keyword(rest, marker) {
                    if idx < condition_end {
                        condition_end = idx;
                    }
                }
            }
            let condition = rest["WHERE ".len()..condition_end].trim();
            if condition.is_empty() {
                return Err("WHERE condition is required".to_string());
            }
            if needs_expression_where(condition) {
                parsed.where_expr = Some(parse_expr(condition)?);
            } else {
                parsed.where_condition_groups = parse_simple_condition_groups(condition)?;
            }
            rest = rest[condition_end..].trim();
        } else if upper_rest.starts_with("GROUP BY ") {
            let value = rest["GROUP BY ".len()..].trim();
            let (field, suffix) = next_query_token(value);
            if field.is_empty() {
                return Err("GROUP BY field is required".to_string());
            }
            parsed.group_by = field.trim_matches('`').to_string();
            rest = suffix.trim();
        } else if upper_rest.starts_with("ORDER BY ") {
            if parsed.is_aggregate() && parsed.group_by.is_empty() {
                return Err("ORDER BY is not supported for aggregate queries".to_string());
            }
            let value = rest["ORDER BY ".len()..].trim();
            let (field, suffix) = next_query_token(value);
            if field.is_empty() {
                return Err("ORDER BY field is required".to_string());
            }
            parsed.order_by = field.trim_matches('`').to_string();
            rest = suffix.trim();
            let (direction, direction_suffix) = next_query_token(rest);
            match direction.to_ascii_uppercase().as_str() {
                "ASC" => rest = direction_suffix.trim(),
                "DESC" => {
                    parsed.order_desc = true;
                    rest = direction_suffix.trim();
                }
                _ => {}
            }
        } else if upper_rest.starts_with("LIMIT ") {
            let (value, suffix) = next_query_token(rest["LIMIT ".len()..].trim());
            match value.parse::<i64>() {
                Ok(limit) if limit >= 0 => parsed.limit = limit,
                _ => return Err("LIMIT must be a non-negative integer".to_string()),
            }
            rest = suffix.trim();
        } else if upper_rest.starts_with("OFFSET ") {
            let (value, suffix) = next_query_token(rest["OFFSET ".len()..].trim());
            match value.parse::<i64>() {
                Ok(offset) if offset >= 0 => parsed.offset = offset,
                _ => return Err("OFFSET must be a non-negative integer".to_string()),
            }
            rest = suffix.trim();
        } else {
            return Err("unsupported query clause".to_string());
        }
    }
    if !parsed.group_by.is_empty() {
        if !parsed.is_aggregate() {
            return Err("GROUP BY requires an aggregate selection".to_string());
        }
        if parsed.selected_fields.len() != 1 || parsed.selected_fields[0] != parsed.group_by {
            return Err("GROUP BY field must be selected".to_string());
        }
    } else if parsed.is_aggregate() && !parsed.selected_fields.is_empty() {
        return Err("selected field must be grouped or aggregated".to_string());
    }
    Ok(parsed)
}

/// legacy `bindQueryParameters`.
pub fn bind_query_parameters(
    raw_query: &str,
    parameters: &[QueryParameter],
) -> Result<String, String> {
    if parameters.is_empty() {
        return Ok(raw_query.to_string());
    }
    let mut replacements: Vec<(String, String)> = Vec::with_capacity(parameters.len());
    for parameter in parameters {
        let name = parameter.name.trim();
        if name.is_empty() {
            return Err("named query parameter name is required".to_string());
        }
        validate_resource_id(name, "query parameter")?;
        let value = parameter_sql_literal(parameter)?;
        replacements.push((name.to_string(), value));
    }
    let (bound, used) = replace_named_parameters(raw_query, &replacements)?;
    for (name, _) in &replacements {
        if !used.contains(name) {
            return Err(format!("query parameter {name:?} was not used"));
        }
    }
    Ok(bound)
}

/// legacy `replaceNamedParameters`: byte scan with single/double-quote tracking;
/// `@name` outside quotes is replaced, unknown names error.
fn replace_named_parameters(
    query: &str,
    replacements: &[(String, String)],
) -> Result<(String, Vec<String>), String> {
    let bytes = query.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut used: Vec<String> = Vec::new();
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i];
        match ch {
            b'\'' => {
                if !in_double_quote {
                    in_single_quote = !in_single_quote;
                }
                out.push(ch);
                i += 1;
            }
            b'"' => {
                if !in_single_quote {
                    in_double_quote = !in_double_quote;
                }
                out.push(ch);
                i += 1;
            }
            b'@' => {
                if in_single_quote || in_double_quote {
                    out.push(ch);
                    i += 1;
                    continue;
                }
                let mut end = i + 1;
                while end < bytes.len() && is_parameter_name_byte(bytes[end]) {
                    end += 1;
                }
                if end == i + 1 {
                    out.push(ch);
                    i += 1;
                    continue;
                }
                let name = &query[i + 1..end];
                let Some((_, value)) = replacements.iter().find(|(n, _)| n == name) else {
                    return Err(format!("query parameter {name:?} was not provided"));
                };
                if !used.iter().any(|n| n == name) {
                    used.push(name.to_string());
                }
                out.extend_from_slice(value.as_bytes());
                i = end;
            }
            _ => {
                out.push(ch);
                i += 1;
            }
        }
    }
    Ok((
        String::from_utf8(out).expect("byte-wise rewrite preserves utf-8"),
        used,
    ))
}

fn is_parameter_name_byte(ch: u8) -> bool {
    ch.is_ascii_alphanumeric() || ch == b'_'
}

/// legacy `parameterSQLLiteral`.
fn parameter_sql_literal(parameter: &QueryParameter) -> Result<String, String> {
    let value = &parameter.parameter_value.value;
    let field_type =
        default_string(parameter.parameter_type.param_type.clone(), "STRING").to_uppercase();
    match field_type.as_str() {
        "STRING" | "BYTES" | "NUMERIC" | "BIGNUMERIC" | "TIMESTAMP" | "DATE" | "TIME"
        | "DATETIME" | "GEOGRAPHY" | "JSON" => {
            Ok(String::from_utf8(wire_json::marshal(value)).expect("json string literal is utf-8"))
        }
        "INTEGER" | "INT64" => {
            if value.parse::<i64>().is_err() {
                return Err(format!(
                    "query parameter {:?} must be an integer",
                    parameter.name
                ));
            }
            Ok(value.clone())
        }
        "FLOAT" | "FLOAT64" => {
            if value.parse::<f64>().is_err() {
                return Err(format!(
                    "query parameter {:?} must be a number",
                    parameter.name
                ));
            }
            Ok(value.clone())
        }
        "BOOLEAN" | "BOOL" => match legacy_parse_bool(value) {
            Some(true) => Ok("true".to_string()),
            Some(false) => Ok("false".to_string()),
            None => Err(format!(
                "query parameter {:?} must be a boolean",
                parameter.name
            )),
        },
        _ => Err(format!(
            "unsupported query parameter type {:?}",
            parameter.parameter_type.param_type
        )),
    }
}

/// legacy `strconv.ParseBool`.
fn legacy_parse_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

struct AggregateSelectList {
    columns: Vec<AggregateColumn>,
    group_field: Option<String>,
}

/// Splits a SELECT list into aggregate output columns. `Ok(None)` ≙ the list
/// has no top-level aggregate call; otherwise every other item must be the
/// single plain field the query groups by.
fn parse_aggregate_columns(selected: &str) -> Result<Option<AggregateSelectList>, String> {
    let parts = split_top_level_commas(selected)?;
    let mut parsed_parts = Vec::with_capacity(parts.len());
    for part in &parts {
        let (expr_text, alias) = split_select_alias(part.trim())?;
        let aggregate = parse_aggregate_call(expr_text)?;
        parsed_parts.push((expr_text, alias, aggregate));
    }
    if parsed_parts
        .iter()
        .all(|(_, _, aggregate)| aggregate.is_none())
    {
        return Ok(None);
    }
    let mut columns = Vec::with_capacity(parsed_parts.len());
    let mut group_field: Option<String> = None;
    let mut unnamed = 0usize;
    for (expr_text, alias, aggregate) in parsed_parts {
        match aggregate {
            Some((function, argument, distinct)) => {
                let name = alias.unwrap_or_else(|| {
                    let generated = format!("f{unnamed}_");
                    unnamed += 1;
                    generated
                });
                columns.push(AggregateColumn::Aggregate(AggregateSelection {
                    function,
                    argument,
                    distinct,
                    name,
                }));
            }
            None => {
                if alias.is_some() || !is_simple_column_ident(expr_text) {
                    return Err("unsupported grouped SELECT expression".to_string());
                }
                if group_field.is_some() {
                    return Err("GROUP BY supports one selected field".to_string());
                }
                group_field = Some(expr_text.trim().trim_matches('`').to_string());
                columns.push(AggregateColumn::GroupKey);
            }
        }
    }
    Ok(Some(AggregateSelectList {
        columns,
        group_field,
    }))
}

/// Parses `FUNC([DISTINCT] arg)` for a supported aggregate; `Ok(None)` ≙ the
/// text is not exactly one aggregate call (e.g. `COUNT(*) + 1`).
fn parse_aggregate_call(
    text: &str,
) -> Result<Option<(AggregateFunction, AggregateArgument, bool)>, String> {
    let text = text.trim();
    let Some(paren) = text.find('(') else {
        return Ok(None);
    };
    let name = text[..paren].trim();
    let Some(function) = AGGREGATE_FUNCTIONS
        .into_iter()
        .find(|candidate| name.eq_ignore_ascii_case(candidate.name()))
    else {
        return Ok(None);
    };
    let (inner, trailing) = consume_balanced_parens(&text[paren..])?;
    if !trailing.trim().is_empty() {
        return Ok(None);
    }
    let mut inner = inner.trim();
    if function == AggregateFunction::CountIf {
        if inner.is_empty() {
            return Err("COUNTIF requires a boolean expression".to_string());
        }
        return Ok(Some((
            function,
            AggregateArgument::Predicate(parse_expr(inner)?),
            false,
        )));
    }
    let mut distinct = false;
    if inner
        .get(.."DISTINCT ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("DISTINCT "))
    {
        if function != AggregateFunction::Count {
            return Err(format!("{} DISTINCT is not supported", function.name()));
        }
        distinct = true;
        inner = inner["DISTINCT ".len()..].trim();
    }
    if inner.is_empty() {
        return Err(format!("{} requires a field or *", function.name()));
    }
    if inner == "*" {
        if function != AggregateFunction::Count || distinct {
            return Err(format!("{} requires a field", function.name()));
        }
        return Ok(Some((function, AggregateArgument::Star, false)));
    }
    if !is_simple_column_ident(inner) {
        return Err(format!(
            "{} supports a column argument only",
            function.name()
        ));
    }
    Ok(Some((
        function,
        AggregateArgument::Field(inner.trim_matches('`').to_string()),
        distinct,
    )))
}

/// Typed literals (`DATE '2026-01-01'`) and `IS [NOT] NULL` need the expression
/// parser; plain `field <op> literal` chains keep the legacy simple path.
fn needs_expression_where(condition: &str) -> bool {
    if condition.contains(['(', ')']) || find_top_level_keyword(condition, " IS ").is_some() {
        return true;
    }
    let words: Vec<&str> = condition.split_whitespace().collect();
    words.windows(2).any(|pair| {
        ["DATE", "DATETIME", "TIME", "TIMESTAMP"]
            .iter()
            .any(|keyword| pair[0].eq_ignore_ascii_case(keyword))
            && pair[1].starts_with(['\'', '"'])
    })
}

/// legacy `nextQueryToken`: one whitespace-delimited token (backquoted tokens kept
/// intact) plus the trimmed remainder.
fn next_query_token(value: &str) -> (&str, &str) {
    let value = value.trim();
    if value.starts_with('`') {
        if let Some(end) = value[1..].find('`') {
            let token_end = end + 2;
            return (&value[..token_end], value[token_end..].trim());
        }
    }
    match value.find([' ', '\t', '\n', '\r']) {
        None => (value, ""),
        Some(index) => (&value[..index], value[index..].trim()),
    }
}

/// legacy `parseTableIdentifier`.
pub(crate) fn parse_table_identifier(
    identifier: &str,
    default_project_id: &str,
) -> Result<(String, String, String), String> {
    let trimmed = identifier.trim().trim_matches('`');
    let parts: Vec<&str> = trimmed.split('.').collect();
    match parts.as_slice() {
        [dataset, table] => {
            let project = if default_project_id.is_empty() {
                "devcloud"
            } else {
                default_project_id
            };
            Ok((project.to_string(), dataset.to_string(), table.to_string()))
        }
        [project, dataset, table] => {
            Ok((project.to_string(), dataset.to_string(), table.to_string()))
        }
        _ => Err("FROM table must be dataset.table or project.dataset.table".to_string()),
    }
}

fn parse_scalar_select(query: &str) -> Result<SimpleSelectQuery, String> {
    let body = query["SELECT ".len()..].trim();
    if body.is_empty() {
        return Err("SELECT list is required".to_string());
    }
    let mut select_end = body.len();
    for marker in [" WHERE ", " GROUP BY ", " ORDER BY ", " LIMIT ", " OFFSET "] {
        if let Some(idx) = find_top_level_keyword(body, marker) {
            if idx < select_end {
                select_end = idx;
            }
        }
    }
    let selected = body[..select_end].trim();
    let mut rest = body[select_end..].trim();
    if selected.is_empty() {
        return Err("SELECT list is required".to_string());
    }
    let items = parse_select_items(selected)?;
    if items.iter().any(|item| matches!(item, SelectItem::Star)) {
        return Err("SELECT * requires FROM".to_string());
    }
    let mut parsed = SimpleSelectQuery {
        from_source: FromSource::None,
        select_items: items,
        limit: -1,
        ..Default::default()
    };
    while !rest.is_empty() {
        let upper_rest = rest.to_ascii_uppercase();
        if upper_rest.starts_with("LIMIT ") {
            let (value, suffix) = next_query_token(rest["LIMIT ".len()..].trim());
            match value.parse::<i64>() {
                Ok(limit) if limit >= 0 => parsed.limit = limit,
                _ => return Err("LIMIT must be a non-negative integer".to_string()),
            }
            rest = suffix.trim();
        } else if upper_rest.starts_with("OFFSET ") {
            let (value, suffix) = next_query_token(rest["OFFSET ".len()..].trim());
            match value.parse::<i64>() {
                Ok(offset) if offset >= 0 => parsed.offset = offset,
                _ => return Err("OFFSET must be a non-negative integer".to_string()),
            }
            rest = suffix.trim();
        } else {
            return Err("SELECT query requires FROM".to_string());
        }
    }
    Ok(parsed)
}

fn parse_from_source<'a>(
    rest: &'a str,
    default_project_id: &str,
) -> Result<(FromSource, &'a str), String> {
    let rest = rest.trim();
    // Check for ML.PREDICT / ML.EVALUATE / ML.WEIGHTS table-valued functions.
    let upper = rest.to_ascii_uppercase();
    for (prefix, kind) in [
        ("ML.PREDICT", MlTableFunctionKind::Predict),
        ("ML.EVALUATE", MlTableFunctionKind::Evaluate),
        ("ML.WEIGHTS", MlTableFunctionKind::Weights),
    ] {
        if upper.starts_with(prefix) {
            let after_prefix = rest[prefix.len()..].trim_start();
            if after_prefix.starts_with('(') {
                let (inner, trailing) = consume_balanced_parens(after_prefix)?;
                let source = parse_ml_table_function(kind, inner, default_project_id)?;
                return Ok((source, trailing.trim()));
            }
        }
    }
    // Check for SQL TVF call: `[project.]dataset.routine(...)` or `` `project.dataset.routine`(...) ``
    if let Some((call_text, trailing)) = split_leading_function_call(rest)? {
        let expr = parse_expr(call_text)?;
        if let SqlExpr::FunctionCall { name_parts, args } = expr {
            if name_parts.len() == 2 || name_parts.len() == 3 {
                return Ok((
                    FromSource::TableValuedFunction { name_parts, args },
                    trailing.trim(),
                ));
            }
        }
        return Err("unsupported FROM table function".to_string());
    }
    let (table_expr, trailing) = next_query_token(rest);
    let (project_id, dataset_id, table_id) =
        parse_table_identifier(table_expr, default_project_id)?;
    Ok((
        FromSource::Table {
            project_id,
            dataset_id,
            table_id,
        },
        trailing,
    ))
}

fn parse_ml_table_function(
    kind: MlTableFunctionKind,
    inner: &str,
    default_project_id: &str,
) -> Result<FromSource, String> {
    let args = split_top_level_commas(inner)?;
    let expected_args = match kind {
        MlTableFunctionKind::Weights => 1,
        MlTableFunctionKind::Predict | MlTableFunctionKind::Evaluate => 2,
    };
    if args.len() != expected_args {
        return Err("invalid ML table function arguments".to_string());
    }
    let model_arg = args[0].trim();
    let upper_model = model_arg.to_ascii_uppercase();
    if !upper_model.starts_with("MODEL ") {
        return Err("ML table function requires MODEL <model_name>".to_string());
    }
    let model_ident = model_arg["MODEL ".len()..].trim();
    let (model_project_id, model_dataset_id, model_id) =
        parse_table_identifier(model_ident, default_project_id)?;
    let input_sql = if expected_args == 2 {
        let second = args[1].trim();
        let upper_second = second.to_ascii_uppercase();
        if second.starts_with('(') && second.ends_with(')') {
            Some(second[1..second.len() - 1].trim().to_string())
        } else if upper_second.starts_with("TABLE ") {
            let table_ident = second["TABLE ".len()..].trim();
            let (p, d, t) = parse_table_identifier(table_ident, default_project_id)?;
            Some(format!("SELECT * FROM `{p}.{d}.{t}`"))
        } else {
            return Err(
                "ML table function input must be (SELECT ...) or TABLE <table>".to_string(),
            );
        }
    } else {
        None
    };
    Ok(FromSource::MlTableFunction {
        kind,
        model_project_id,
        model_dataset_id,
        model_id,
        input_sql,
    })
}

/// If `rest` begins with `<ident-or-backtick-path>(...)`, returns the full call
/// text and the remaining slice after `)`.
fn split_leading_function_call<'a>(rest: &'a str) -> Result<Option<(&'a str, &'a str)>, String> {
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    if bytes.is_empty() {
        return Ok(None);
    }
    if bytes[i] == b'`' {
        let Some(end) = rest[1..].find('`') else {
            return Ok(None);
        };
        i = end + 2;
    } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
    } else {
        return Ok(None);
    }
    while i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        if i >= bytes.len() {
            return Ok(None);
        }
        if bytes[i] == b'`' {
            let Some(end) = rest[i + 1..].find('`') else {
                return Ok(None);
            };
            i += end + 2;
        } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
        } else {
            return Ok(None);
        }
    }
    let after_name = rest[i..].trim_start();
    if !after_name.starts_with('(') {
        return Ok(None);
    }
    let paren_offset = rest.len() - after_name.len();
    let (inner, trailing) = consume_balanced_parens(after_name)?;
    let call_end = paren_offset + 1 + inner.len() + 1;
    Ok(Some((&rest[..call_end], trailing)))
}

/// Given a slice starting with `(`, returns `(inside_parens, slice_after_closing_paren)`.
pub(crate) fn consume_balanced_parens(input: &str) -> Result<(&str, &str), String> {
    let bytes = input.as_bytes();
    if bytes.first() != Some(&b'(') {
        return Err("expected '('".to_string());
    }
    let mut depth = 0i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'\'' {
                in_single = false;
            }
        } else if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
        } else if in_backtick {
            if b == b'`' {
                in_backtick = false;
            }
        } else {
            match b {
                b'\'' => in_single = true,
                b'"' => in_double = true,
                b'`' => in_backtick = true,
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok((&input[1..i], &input[i + 1..]));
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    Err("unbalanced parentheses in SQL query".to_string())
}

fn parse_select_items(selected: &str) -> Result<Vec<SelectItem>, String> {
    let raw_parts = split_top_level_commas(selected)?;
    let mut items = Vec::with_capacity(raw_parts.len());
    for part in raw_parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err("SELECT list contains an empty item".to_string());
        }
        if trimmed == "*" {
            items.push(SelectItem::Star);
            continue;
        }
        let (expr_text, alias) = split_select_alias(trimmed)?;
        if is_simple_column_ident(expr_text) {
            items.push(SelectItem::Field {
                name: expr_text.trim_matches('`').to_string(),
                alias,
            });
        } else {
            let expr = parse_expr(expr_text)?;
            items.push(SelectItem::Expr { expr, alias });
        }
    }
    Ok(items)
}

fn split_select_alias(item: &str) -> Result<(&str, Option<String>), String> {
    if let Some(idx) = find_top_level_keyword(item, " AS ") {
        let expr_part = item[..idx].trim();
        let alias_raw = item[idx + " AS ".len()..].trim();
        let alias = alias_raw.trim_matches('`').to_string();
        if expr_part.is_empty() || alias.is_empty() {
            return Err("SELECT alias is empty".to_string());
        }
        validate_resource_id(&alias, "field")?;
        return Ok((expr_part, Some(alias)));
    }
    // BigQuery also accepts an alias without `AS` (`COUNT(*) c`), which
    // google-cloud-bigquery users write routinely.
    if let Some((expr_part, alias)) = split_implicit_alias(item) {
        validate_resource_id(&alias, "field")?;
        return Ok((expr_part, Some(alias)));
    }
    Ok((item, None))
}

/// `expr alias` where `expr` ends in `)` or is a plain column and `alias` is a
/// plain identifier that is not an operator/literal keyword.
fn split_implicit_alias(item: &str) -> Option<(&str, String)> {
    const RESERVED: [&str; 14] = [
        "NULL", "TRUE", "FALSE", "END", "AND", "OR", "NOT", "IS", "IN", "LIKE", "BETWEEN", "ASC",
        "DESC", "DISTINCT",
    ];
    let item = item.trim_end();
    let split = item.rfind(|c: char| c.is_whitespace())?;
    let expr_part = item[..split].trim();
    let alias_raw = item[split..].trim();
    if expr_part.is_empty() || !is_simple_column_ident(alias_raw) {
        return None;
    }
    let alias = alias_raw.trim_matches('`');
    if RESERVED.iter().any(|word| alias.eq_ignore_ascii_case(word)) {
        return None;
    }
    let expr_is_call = expr_part.ends_with(')');
    let expr_is_column = is_simple_column_ident(expr_part)
        && !RESERVED
            .iter()
            .any(|word| expr_part.eq_ignore_ascii_case(word));
    (expr_is_call || expr_is_column).then(|| (expr_part, alias.to_string()))
}

fn is_simple_column_ident(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    let upper = trimmed.to_ascii_uppercase();
    if matches!(upper.as_str(), "NULL" | "TRUE" | "FALSE") {
        return false;
    }
    if trimmed.starts_with('`') && trimmed.ends_with('`') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        return !inner.is_empty() && !inner.contains('`') && !inner.contains('.');
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// legacy `parseSimpleConditions`.
fn parse_simple_conditions(condition: &str) -> Result<Vec<WhereCondition>, String> {
    let parts = split_and_conditions(condition);
    if parts.is_empty() {
        return Err("WHERE condition is required".to_string());
    }
    parts
        .iter()
        .map(|part| parse_simple_condition(part))
        .collect()
}

/// legacy `parseSimpleConditionGroups` (groups are OR-ed, members AND-ed).
fn parse_simple_condition_groups(condition: &str) -> Result<Vec<Vec<WhereCondition>>, String> {
    let groups = split_or_condition_groups(condition);
    if groups.is_empty() {
        return Err("WHERE condition is required".to_string());
    }
    groups
        .iter()
        .map(|group| parse_simple_conditions(group))
        .collect()
}

/// legacy `splitORConditionGroups`: whitespace-tokenized split on case-insensitive
/// `OR`; a leading/trailing/double `OR` yields no groups (legacy returns nil).
fn split_or_condition_groups(condition: &str) -> Vec<String> {
    split_on_keyword(condition, "OR")
}

/// legacy `splitANDConditions`.
fn split_and_conditions(condition: &str) -> Vec<String> {
    split_on_keyword(condition, "AND")
}

fn split_on_keyword(condition: &str, keyword: &str) -> Vec<String> {
    let parts: Vec<&str> = condition.split_whitespace().collect();
    if parts.is_empty() {
        return Vec::new();
    }
    let mut groups: Vec<String> = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    for part in parts {
        if part.eq_ignore_ascii_case(keyword) {
            if current.is_empty() {
                return Vec::new();
            }
            groups.push(current.join(" "));
            current = Vec::new();
            continue;
        }
        current.push(part);
    }
    if current.is_empty() {
        return Vec::new();
    }
    groups.push(current.join(" "));
    groups
}

/// legacy `parseSimpleCondition`.
fn parse_simple_condition(condition: &str) -> Result<WhereCondition, String> {
    let mut trimmed = condition.trim();
    let mut negated = false;
    if trimmed.to_ascii_uppercase().starts_with("NOT ") {
        negated = true;
        trimmed = trimmed["NOT ".len()..].trim();
    }
    for (op_text, op) in [
        (">=", ComparisonOp::Ge),
        ("<=", ComparisonOp::Le),
        ("!=", ComparisonOp::NotEq),
        ("=", ComparisonOp::Eq),
        (">", ComparisonOp::Gt),
        ("<", ComparisonOp::Lt),
    ] {
        if let Some(idx) = trimmed.find(op_text) {
            let field = trimmed[..idx].trim().trim_matches('`');
            let value = trimmed[idx + op_text.len()..].trim();
            if field.is_empty() || value.is_empty() {
                return Err("WHERE condition must compare a field to a literal".to_string());
            }
            let value_raw = raw_json_literal(value)?;
            return Ok(WhereCondition {
                field: field.to_string(),
                op,
                negated,
                value_raw,
            });
        }
    }
    Err("WHERE supports simple comparisons only".to_string())
}

/// legacy `rawJSONLiteral`: SQL literal text → raw JSON value text.
fn raw_json_literal(value: &str) -> Result<String, String> {
    let trimmed = value.trim();
    if trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2 {
        // legacy: json.Marshal(strings.Trim(trimmed, "'")) — *all* leading and
        // trailing single quotes are stripped.
        return Ok(
            String::from_utf8(wire_json::marshal(&trimmed.trim_matches('\'')))
                .expect("json string literal is utf-8"),
        );
    }
    if trimmed.starts_with('"') && trimmed.ends_with('"') {
        return match serde_json::from_str::<String>(trimmed) {
            Ok(_) => Ok(trimmed.to_string()),
            Err(_) => Err("invalid string literal".to_string()),
        };
    }
    match trimmed.to_ascii_uppercase().as_str() {
        "TRUE" => return Ok("true".to_string()),
        "FALSE" => return Ok("false".to_string()),
        "NULL" => return Ok("null".to_string()),
        _ => {}
    }
    // legacy decodes one JSON value and ignores trailing bytes (a single
    // `Decoder.Decode` call), then returns the *whole* trimmed text.
    match serde_json::Deserializer::from_str(trimmed)
        .into_iter::<serde_json::Value>()
        .next()
    {
        Some(Ok(_)) => Ok(trimmed.to_string()),
        _ => Err("WHERE literal must be a number, boolean, null, or quoted string".to_string()),
    }
}

/// legacy `fieldsForQuery`.
pub(crate) fn fields_for_query(
    schema: &TableSchema,
    selected: &[String],
) -> Result<Vec<TableFieldSchema>, String> {
    if selected.len() == 1 && selected[0] == "*" {
        return Ok(schema.fields.clone());
    }
    let mut fields = Vec::with_capacity(selected.len());
    for name in selected {
        // legacy builds a name→field map first, so for duplicate names the *last*
        // schema entry wins (unlike `aggregateField`, which scans and returns
        // the first).
        let Some(field) = schema.fields.iter().rev().find(|field| &field.name == name) else {
            return Err(format!("selected field {name:?} does not exist"));
        };
        fields.push(field.clone());
    }
    Ok(fields)
}
