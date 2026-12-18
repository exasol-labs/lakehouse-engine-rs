//! Builders for Exasol pushdown-request JSON nodes (columns, literals, predicates, scalar
//! functions, CAST, EXTRACT, CASE, JSON_VALUE, and aggregates), the binary literals the adapter
//! builds as trees, [`ast`] to parse a node, and the column types the typed renderers look up.
//! Dependent crates enable `test-support`.

use crate::exasol_type::{ExasolType, exasol_type_to_json};
use crate::parse::parse_expression;
use crate::{Column, ColumnTypeLookup, Expr, Literal};
use serde_json::{Map, Value as Json, json};

/// Column types by name, matched case-insensitively, and the source digits of timestamp columns
/// whose source unit differs from their declaration. The default knows no column.
#[derive(Debug, Default)]
pub struct TypedColumns(Vec<(String, ExasolType)>, Vec<(String, u8)>);

pub fn typed_columns<N: AsRef<str>>(columns: &[(N, ExasolType)]) -> TypedColumns {
    TypedColumns(
        columns
            .iter()
            .map(|(name, exa_type)| (name.as_ref().to_uppercase(), *exa_type))
            .collect(),
        Vec::new(),
    )
}

impl TypedColumns {
    /// `self` with column `name` read from a source unit that holds `digits` fractional digits.
    pub fn with_source_digits(mut self, name: &str, digits: u8) -> Self {
        self.1.push((name.to_uppercase(), digits));
        self
    }
}

/// `VARCHAR(size) ASCII`.
pub fn ascii_varchar(size: u32) -> ExasolType {
    ExasolType::Varchar { size, ascii: true }
}

impl ColumnTypeLookup for TypedColumns {
    fn column_type(&self, column: &Column) -> Option<ExasolType> {
        let name = column.name.to_uppercase();
        self.0.iter().find(|(n, _)| *n == name).map(|(_, t)| *t)
    }

    fn source_digits(&self, column: &Column) -> Option<u8> {
        let name = column.name.to_uppercase();
        self.1.iter().find(|(n, _)| *n == name).map(|(_, d)| *d)
    }
}

/// The typed expression of a request node, which must parse.
pub fn ast(node: &Json) -> Expr {
    parse_expression(node, "expression").expect("a well-formed expression node")
}

fn column_node(name: &str, table_name: Option<&str>, table_alias: Option<&str>) -> Json {
    let mut node = json!({"type": "column", "name": name});
    if let Some(table) = table_name {
        node["tableName"] = Json::String(table.to_string());
    }
    if let Some(alias) = table_alias {
        node["tableAlias"] = Json::String(alias.to_string());
    }
    node
}

pub fn col(name: &str) -> Json {
    column_node(name, None, None)
}

pub fn table_column(table: &str, alias: Option<&str>, name: &str) -> Json {
    column_node(name, Some(table), alias)
}

pub fn table_col(table: &str, name: &str) -> Json {
    table_column(table, None, name)
}

pub fn aliased_col(table: &str, alias: &str, name: &str) -> Json {
    table_column(table, Some(alias), name)
}

/// A column node as Exasol sends it, with the column's 0-based position in its virtual table.
pub fn numbered_col(table: &str, column_nr: u32, name: &str) -> Json {
    let mut column = table_col(table, name);
    column["columnNr"] = column_nr.into();
    column
}

/// A column node qualified by its relation alias only, as a rewritten join leg writes it.
pub fn alias_col(alias: &str, name: &str) -> Json {
    column_node(name, None, Some(alias))
}

pub fn lit(kind: &str, value: impl Into<Json>) -> Json {
    node(kind, [("value", value.into())])
}

/// Exasol sends a number's digits as a string, so a number given here is written as one.
pub fn num_lit(value: impl Into<Json>) -> Json {
    let digits = match value.into() {
        Json::Number(number) => number.to_string(),
        Json::String(digits) => digits,
        other => panic!("{other} is no numeric literal value"),
    };
    lit("literal_exactnumeric", digits)
}

pub fn str_lit(value: &str) -> Json {
    lit("literal_string", value)
}

pub fn bool_lit(value: bool) -> Json {
    lit("literal_bool", value)
}

pub fn null_lit() -> Json {
    json!({"type": "literal_null"})
}

pub fn date_lit(value: &str) -> Json {
    lit("literal_date", value)
}

pub fn timestamp_lit(value: &str) -> Json {
    lit("literal_timestamp", value)
}

/// A hex literal retyped as bytes, as the binary-filter rewrite writes it.
/// Exasol never sends one, so it is built as a tree, not parsed from a node.
pub fn binary_lit(hex: &str) -> Expr {
    Expr::Literal(Literal::Binary {
        hex: hex.into(),
        width: None,
    })
}

/// [`binary_lit`] for a fixed-length binary column `width` bytes wide.
pub fn fixed_binary_lit(hex: &str, width: u64) -> Expr {
    Expr::Literal(Literal::Binary {
        hex: hex.into(),
        width: Some(width),
    })
}

pub fn compare(kind: &str, left: Json, right: Json) -> Json {
    node(kind, [("left", left), ("right", right)])
}

pub fn predicate_equal(left: Json, right: Json) -> Json {
    compare("predicate_equal", left, right)
}

/// `table.name = 'value'` as Exasol sends a single-table filter: its column node names the table.
pub fn string_equal(table: &str, name: &str, value: &str) -> Json {
    predicate_equal(table_col(table, name), str_lit(value))
}

pub fn not(expression: Json) -> Json {
    node("predicate_not", [("expression", expression)])
}

pub fn and(expressions: impl IntoIterator<Item = Json>) -> Json {
    node("predicate_and", [("expressions", array(expressions))])
}

pub fn or(expressions: impl IntoIterator<Item = Json>) -> Json {
    node("predicate_or", [("expressions", array(expressions))])
}

pub fn is_null(expression: Json) -> Json {
    node("predicate_is_null", [("expression", expression)])
}

pub fn is_not_null(expression: Json) -> Json {
    node("predicate_is_not_null", [("expression", expression)])
}

pub fn in_list(expression: Json, arguments: impl IntoIterator<Item = Json>) -> Json {
    node(
        "predicate_in_constlist",
        [("expression", expression), ("arguments", array(arguments))],
    )
}

pub fn between(expression: Json, low: Json, high: Json) -> Json {
    node(
        "predicate_between",
        [("expression", expression), ("left", low), ("right", high)],
    )
}

pub fn like(expression: Json, pattern: &str) -> Json {
    node(
        "predicate_like",
        [("expression", expression), ("pattern", str_lit(pattern))],
    )
}

/// A `LIKE ... ESCAPE`, whose escape Exasol sends as a string literal under `escapeChar`.
pub fn like_escape(expression: Json, pattern: &str, escape: &str) -> Json {
    let mut node = like(expression, pattern);
    node["escapeChar"] = str_lit(escape);
    node
}

pub fn scalar_fn(name: &str, arguments: impl IntoIterator<Item = Json>) -> Json {
    node(
        "function_scalar",
        [("name", name.into()), ("arguments", array(arguments))],
    )
}

/// `CAST(argument AS data_type)` with a raw `dataType` node, which may be one Exasol never sends.
pub fn cast_json(data_type: Json, argument: Json) -> Json {
    node(
        "function_scalar_cast",
        [
            ("name", "CAST".into()),
            ("arguments", array([argument])),
            ("dataType", data_type),
        ],
    )
}

/// `CAST(argument AS target)`.
pub fn cast_to(target: ExasolType, argument: Json) -> Json {
    cast_json(exasol_type_to_json(&target), argument)
}

/// `EXTRACT(field FROM argument)`.
pub fn extract(field: &str, argument: Json) -> Json {
    node(
        "function_scalar_extract",
        [
            ("name", "EXTRACT".into()),
            ("toExtract", field.into()),
            ("arguments", array([argument])),
        ],
    )
}

/// Searched `CASE WHEN conditions[i] THEN results[i] ... END`; one extra result is the ELSE.
pub fn case_when(
    conditions: impl IntoIterator<Item = Json>,
    results: impl IntoIterator<Item = Json>,
) -> Json {
    node(
        "function_scalar_case",
        [
            ("name", "CASE".into()),
            ("arguments", array(conditions)),
            ("results", array(results)),
        ],
    )
}

/// Simple `CASE basis WHEN values[i] THEN results[i] ... END`; one extra result is the ELSE.
pub fn case_of(
    basis: Json,
    values: impl IntoIterator<Item = Json>,
    results: impl IntoIterator<Item = Json>,
) -> Json {
    node(
        "function_scalar_case",
        [
            ("name", "CASE".into()),
            ("basis", basis),
            ("arguments", array(values)),
            ("results", array(results)),
        ],
    )
}

/// An aggregate over `column`, or over no argument (`COUNT(*)`) when `column` is `None`.
pub fn agg_item(name: &str, column: Option<&str>, distinct: bool) -> Json {
    aggregate(name, column.map(col), distinct)
}

/// An aggregate over one argument expression.
pub fn agg_item_expr(name: &str, argument: Json, distinct: bool) -> Json {
    aggregate(name, Some(argument), distinct)
}

/// `COUNT(*)`.
pub fn count_star() -> Json {
    agg_item("COUNT", None, false)
}

/// Exasol writes `arguments` only when there is one (never for `COUNT(*)`) and `distinct` only
/// for a DISTINCT aggregate.
fn aggregate(name: &str, argument: Option<Json>, distinct: bool) -> Json {
    let mut aggregate = node("function_aggregate", [("name", name.into())]);
    if let Some(argument) = argument {
        aggregate["arguments"] = array([argument]);
    }
    if distinct {
        aggregate["distinct"] = true.into();
    }
    aggregate
}

/// `JSON_VALUE(document, path)` as Exasol sends it without clauses: `RETURNING VARCHAR(2000000)`,
/// `NULL ON EMPTY`, `NULL ON ERROR`.
pub fn json_value(document: Json, path: &str) -> Json {
    node(
        "function_scalar_json_value",
        [
            ("name", "JSON_VALUE".into()),
            ("arguments", array([document, str_lit(path)])),
            (
                "returningDataType",
                exasol_type_to_json(&ExasolType::WIDEST_VARCHAR),
            ),
            ("emptyBehavior", json!({"type": "NULL"})),
            ("errorBehavior", json!({"type": "NULL"})),
        ],
    )
}

/// [`json_value`] with `RETURNING returning` and the `ON EMPTY` and `ON ERROR` behaviors.
pub fn json_value_as(
    document: Json,
    path: &str,
    returning: ExasolType,
    on_empty: Json,
    on_error: Json,
) -> Json {
    let mut call = json_value(document, path);
    call["returningDataType"] = exasol_type_to_json(&returning);
    call["emptyBehavior"] = on_empty;
    call["errorBehavior"] = on_error;
    call
}

/// The `NULL` or `ERROR` behavior.
pub fn json_behavior(kind: &str) -> Json {
    json!({"type": kind})
}

/// `DEFAULT expression` as an `ON EMPTY` or `ON ERROR` behavior.
pub fn json_default(expression: Json) -> Json {
    json!({"type": "DEFAULT", "expression": expression})
}

/// Moves `fields` into a node of type `kind`. `json!` would clone every child it is handed,
/// which nested builders repeat at each level.
fn node<const N: usize>(kind: &str, fields: [(&str, Json); N]) -> Json {
    let mut map = Map::from_iter([("type".to_string(), Json::from(kind))]);
    map.extend(fields.map(|(key, value)| (key.to_string(), value)));
    Json::Object(map)
}

fn array(nodes: impl IntoIterator<Item = Json>) -> Json {
    Json::Array(nodes.into_iter().collect())
}
