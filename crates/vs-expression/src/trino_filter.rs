//! Parses a Trino row filter, the SQL boolean expression a Trino OPA policy returns, into the
//! typed expression tree, over a table's declared columns. Each Trino form maps to the Exasol form
//! of the same name or meaning, so the filter runs with Exasol semantics. Anything outside the
//! supported forms is refused by the name of its construct, never echoed, so a refusal reveals no
//! more of the policy.

use chrono::{Duration, NaiveDate, NaiveDateTime, Timelike};
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, CharacterLength, DataType, DateTimeField, ExactNumberInfo,
    Expr as Ast, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Interval,
    ObjectNamePart, TimezoneInfo, TrimWhereField, UnaryOperator, Value, ValueWithSpan,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::exasol_type::{Decimal, ExasolType};
use crate::scalar_functions::row_filter_function;
use crate::scan_typing::{ColumnTypeLookup, Inferred, ScanTyping};
use crate::timestamp::{TimestampLiteral, timestamp_text};
use crate::{CaseExpr, Column, CompareOp, ExasolVersion, Expr, ExtractField, Literal, ScalarCall};

/// A declared column a row filter may name: its source name, the node the parsed tree holds for
/// it, and its Exasol type, `None` for a column no row filter may read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterColumn {
    pub name: String,
    pub column: Column,
    pub ty: Option<ExasolType>,
}

struct DeclaredTypes<'a>(&'a [FilterColumn]);

impl ColumnTypeLookup for DeclaredTypes<'_> {
    fn column_type(&self, column: &Column) -> Option<ExasolType> {
        self.0
            .iter()
            .find(|declared| declared.column == *column)
            .and_then(|declared| declared.ty)
    }
}

/// A family of types Trino compares with each other or takes at one argument, and its name in a
/// refusal.
type Family = (fn(Inferred) -> bool, &'static str);

const NUMBER: Family = (Inferred::is_numeric, "a numeric");
const TEXT: Family = (Inferred::is_text, "a string");
const BOOLEAN: Family = (Inferred::is_boolean, "a boolean");
const DATETIME: Family = (Inferred::is_datetime, "a date or timestamp");
const FAMILIES: [Family; 4] = [NUMBER, TEXT, BOOLEAN, DATETIME];

fn family_name(ty: Inferred) -> &'static str {
    FAMILIES
        .iter()
        .find(|(holds, _)| holds(ty))
        .map_or("an untyped", |(_, name)| name)
}

/// The tree of `text`, or why the adapter cannot apply it, naming the construct or column at
/// fault. Operands of one comparison, `IN`, `BETWEEN`, `CASE`, or `coalesce` must share a type
/// family, and each function argument must be of the family Trino takes, as Trino refuses
/// `integer = varchar`.
/// `current_user` reads as `current_user`, the mapped Trino user. A `''` literal reads as NULL, as
/// Exasol reads it.
pub fn parse_trino_row_filter(
    text: &str,
    columns: &[FilterColumn],
    current_user: &str,
) -> Result<Expr, String> {
    let unparsable = || "does not parse as one SQL expression".to_string();
    let mut parser = Parser::new(&GenericDialect {})
        .try_with_sql(text)
        .map_err(|_| unparsable())?;
    let ast = parser.parse_expr().map_err(|_| unparsable())?;
    if parser.peek_token().token != Token::EOF {
        return Err(unparsable());
    }
    let declared = DeclaredTypes(columns);
    FilterParser {
        columns,
        current_user,
        // The version sets only timestamp precisions, which no family check reads.
        typing: ScanTyping::new(&declared, ExasolVersion::Unknown),
    }
    .predicate(&ast)
}

struct FilterParser<'a> {
    columns: &'a [FilterColumn],
    current_user: &'a str,
    typing: ScanTyping<'a>,
}

/// `side`'s operands when it is a chain of `op` itself: the scan SQL nests a parenthesis per
/// level, and DataFusion's SQL parser refuses more than 50 levels.
fn splice(op: &BinaryOperator, side: Expr) -> Vec<Expr> {
    match (op, side) {
        (BinaryOperator::And, Expr::And(items)) | (BinaryOperator::Or, Expr::Or(items)) => items,
        (_, side) => vec![side],
    }
}

impl FilterParser<'_> {
    fn predicate(&self, ast: &Ast) -> Result<Expr, String> {
        match ast {
            Ast::Nested(inner) => self.predicate(inner),
            Ast::BinaryOp { left, op, right } if is_junction(op) => {
                let mut items = splice(op, self.predicate(left)?);
                items.extend(splice(op, self.predicate(right)?));
                Ok(match op {
                    BinaryOperator::And => Expr::And(items),
                    _ => Expr::Or(items),
                })
            }
            Ast::BinaryOp { left, op, right } if compare_op(op).is_some() => {
                let op = compare_op(op).unwrap_or_else(|| unreachable!("matched a comparison"));
                let [left, right] = self.same_family([left.as_ref(), right.as_ref()])?;
                Ok(Expr::compare(op, left, right))
            }
            Ast::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Ok(Expr::Not(Box::new(self.predicate(expr)?))),
            Ast::IsNull(expr) => Ok(Expr::IsNull(Box::new(self.value(expr)?))),
            Ast::IsNotNull(expr) => Ok(Expr::IsNotNull(Box::new(self.value(expr)?))),
            Ast::InList {
                expr,
                list,
                negated,
            } => {
                let mut operands =
                    self.unified(std::iter::once(expr.as_ref()).chain(list).collect())?;
                let expression = Box::new(operands.remove(0));
                Ok(negate(
                    Expr::InList {
                        expression,
                        values: operands,
                    },
                    *negated,
                ))
            }
            Ast::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let [expression, low, high] =
                    self.same_family([expr.as_ref(), low.as_ref(), high.as_ref()])?;
                Ok(negate(
                    Expr::Between {
                        expression: Box::new(expression),
                        low: Box::new(low),
                        high: Box::new(high),
                    },
                    *negated,
                ))
            }
            Ast::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            } => {
                let escape = escape_char
                    .as_deref()
                    .map(|escape| self.typed(escape, TEXT, "LIKE"))
                    .transpose()?;
                let like = Expr::Like {
                    expression: Box::new(self.typed(expr, TEXT, "LIKE")?),
                    pattern: Box::new(self.typed(pattern, TEXT, "LIKE")?),
                    escape: escape.map(Box::new),
                };
                Ok(negate(like, *negated))
            }
            _ => {
                let expr = self.value(ast)?;
                match self.typing.infer_type(&expr) {
                    ty if ty == Inferred::Null || ty.is_boolean() => Ok(expr),
                    ty => Err(uses(&format!(
                        "{} operand where a boolean is expected",
                        family_name(ty)
                    ))),
                }
            }
        }
    }

    fn value(&self, ast: &Ast) -> Result<Expr, String> {
        match ast {
            Ast::Nested(inner) => self.value(inner),
            Ast::Identifier(ident) => match ident.quote_style {
                None => match self.niladic(&ident.value) {
                    Some(operand) => Ok(operand),
                    None => self.column(&ident.value),
                },
                Some('"') => self.column(&ident.value),
                Some(quote) => Err(uses(&format!("an identifier quoted with {quote}"))),
            },
            Ast::Value(value) => literal(&value.value),
            Ast::UnaryOp {
                op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
                expr,
            } => match (op, expr.as_ref()) {
                (
                    _,
                    Ast::Value(ValueWithSpan {
                        value: Value::Number(digits, _),
                        ..
                    }),
                ) => {
                    let sign = if matches!(op, UnaryOperator::Minus) {
                        "-"
                    } else {
                        ""
                    };
                    Ok(number(&format!("{sign}{digits}")))
                }
                (UnaryOperator::Minus, _) => Ok(call("NEG", vec![self.typed(expr, NUMBER, "-")?])),
                _ => self.typed(expr, NUMBER, "+"),
            },
            Ast::BinaryOp { left, op, right } => self.binary(left, op, right),
            Ast::Cast {
                kind,
                expr,
                data_type,
                format,
            } => {
                if !matches!(kind, CastKind::Cast) || format.is_some() {
                    return Err(uses("TRY_CAST or another cast than CAST"));
                }
                let target = cast_target(data_type)?;
                let argument = Box::new(self.value(expr)?);
                Ok(Expr::Cast { target, argument })
            }
            Ast::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.case(operand.as_deref(), conditions, else_result.as_deref()),
            Ast::Function(function) => self.function(function),
            Ast::Substring {
                expr,
                substring_from: Some(from),
                substring_for,
                ..
            } => {
                let mut arguments = vec![self.typed(expr, TEXT, "substr")?];
                arguments.push(self.typed(from, NUMBER, "substr")?);
                if let Some(length) = substring_for {
                    arguments.push(self.typed(length, NUMBER, "substr")?);
                }
                Ok(call("SUBSTR", arguments))
            }
            Ast::Position { expr, r#in } => Ok(call(
                "INSTR",
                vec![
                    self.typed(r#in, TEXT, "position")?,
                    self.typed(expr, TEXT, "position")?,
                ],
            )),
            Ast::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => self.trim(
                trim_where.as_ref(),
                trim_what.as_deref(),
                expr,
                trim_characters.as_deref(),
            ),
            Ast::Extract { field, expr, .. } => {
                let field = extract_field(field)?;
                let argument = Box::new(self.typed(expr, DATETIME, "EXTRACT")?);
                Ok(Expr::Extract { field, argument })
            }
            Ast::TypedString(typed) => typed_literal(&typed.data_type, &typed.value.value),
            Ast::Interval(_) => Err(uses("an interval outside date arithmetic")),
            Ast::UnaryOp { .. }
            | Ast::IsNull(_)
            | Ast::IsNotNull(_)
            | Ast::InList { .. }
            | Ast::Between { .. }
            | Ast::Like { any: false, .. } => Err(uses("a predicate where a value is expected")),
            other => Err(uses(construct(other))),
        }
    }

    fn binary(&self, left: &Ast, op: &BinaryOperator, right: &Ast) -> Result<Expr, String> {
        let arithmetic = |function: &str| -> Result<Expr, String> {
            let name = op.to_string();
            let operands = vec![
                self.typed(left, NUMBER, &name)?,
                self.typed(right, NUMBER, &name)?,
            ];
            Ok(call(function, operands))
        };
        match op {
            BinaryOperator::Plus | BinaryOperator::Minus if matches!(right, Ast::Interval(_)) => {
                let Ast::Interval(interval) = right else {
                    unreachable!("matched an interval")
                };
                let subtract = matches!(op, BinaryOperator::Minus);
                let (function, amount) = interval_addition(interval, subtract)?;
                let date = self.typed(left, DATETIME, &op.to_string())?;
                Ok(call(function, vec![date, amount]))
            }
            BinaryOperator::Plus => arithmetic("ADD"),
            BinaryOperator::Minus => arithmetic("SUB"),
            BinaryOperator::Multiply => arithmetic("MULT"),
            BinaryOperator::Divide => arithmetic("FLOAT_DIV"),
            BinaryOperator::Modulo => arithmetic("MOD"),
            BinaryOperator::StringConcat => Ok(call(
                "CONCAT",
                vec![
                    self.typed(left, TEXT, "||")?,
                    self.typed(right, TEXT, "||")?,
                ],
            )),
            op if compare_op(op).is_some() || is_junction(op) => {
                Err(uses("a predicate where a value is expected"))
            }
            other => Err(uses(&format!("the operator {other}"))),
        }
    }

    fn case(
        &self,
        operand: Option<&Ast>,
        conditions: &[CaseWhen],
        else_result: Option<&Ast>,
    ) -> Result<Expr, String> {
        let conditions_ast = conditions.iter().map(|when| &when.condition);
        let (basis, whens) = match operand {
            Some(basis) => {
                let mut all =
                    self.unified(std::iter::once(basis).chain(conditions_ast).collect())?;
                let basis = all.remove(0);
                (Some(Box::new(basis)), all)
            }
            None => (
                None,
                conditions_ast
                    .map(|condition| self.predicate(condition))
                    .collect::<Result<_, _>>()?,
            ),
        };
        let results: Vec<&Ast> = conditions
            .iter()
            .map(|when| &when.result)
            .chain(else_result)
            .collect();
        let results = self.unified(results)?;
        Ok(Expr::Case(CaseExpr {
            basis,
            whens,
            results,
        }))
    }

    fn trim(
        &self,
        side: Option<&TrimWhereField>,
        characters: Option<&Ast>,
        subject: &Ast,
        listed: Option<&[Ast]>,
    ) -> Result<Expr, String> {
        let characters = match (characters, listed) {
            (None, None) => None,
            (Some(characters), None) => Some(characters),
            (None, Some([characters])) if side.is_none() => Some(characters),
            _ => return Err(uses("a TRIM form outside the supported subset")),
        };
        let function = match side {
            None | Some(TrimWhereField::Both) => "TRIM",
            Some(TrimWhereField::Leading) => "LTRIM",
            Some(TrimWhereField::Trailing) => "RTRIM",
        };
        let mut arguments = vec![self.typed(subject, TEXT, "trim")?];
        if let Some(characters) = characters {
            arguments.push(self.typed(characters, TEXT, "trim")?);
        }
        Ok(call(function, arguments))
    }

    fn function(&self, function: &Function) -> Result<Expr, String> {
        if function.over.is_some()
            || function.filter.is_some()
            || function.null_treatment.is_some()
            || !function.within_group.is_empty()
            || !matches!(function.parameters, FunctionArguments::None)
        {
            return Err(uses(
                "a function call with a window, filter, or ordering clause",
            ));
        }
        let name = match function.name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] => ident.value.to_lowercase(),
            _ => return Err(uses("a qualified function name")),
        };
        let arguments = function_arguments(&function.args)?;
        if arguments.is_empty()
            && let Some(operand) = self.niladic(&name)
        {
            return Ok(operand);
        }
        if name == "now" && arguments.is_empty() {
            return Ok(call("CURRENT_TIMESTAMP", Vec::new()));
        }
        let name = name.as_str();
        let count = |range: std::ops::RangeInclusive<usize>| {
            if range.contains(&arguments.len()) {
                Ok(())
            } else {
                Err(format!("calls {name} with {} arguments", arguments.len()))
            }
        };
        let simple = |exasol: &str, families: &[Family], optional: usize| {
            count(families.len() - optional..=families.len())?;
            let typed = arguments
                .iter()
                .zip(families)
                .map(|(argument, family)| self.typed(argument, *family, name))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(call(exasol, typed))
        };
        match name {
            "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "reverse" | "length" => {
                simple(&name.to_uppercase(), &[TEXT], 0)
            }
            "replace" => simple("REPLACE", &[TEXT, TEXT, TEXT], 1),
            "lpad" | "rpad" => simple(&name.to_uppercase(), &[TEXT, NUMBER, TEXT], 0),
            "substr" | "substring" => simple("SUBSTR", &[TEXT, NUMBER, NUMBER], 1),
            "strpos" => simple("INSTR", &[TEXT, TEXT], 0),
            "concat" => {
                count(2..=usize::MAX)?;
                simple("CONCAT", &vec![TEXT; arguments.len()], 0)
            }
            "abs" => simple("ABS", &[NUMBER], 0),
            "mod" => simple("MOD", &[NUMBER, NUMBER], 0),
            "year" | "month" | "day" | "hour" | "minute" | "second" => {
                simple(&name.to_uppercase(), &[DATETIME], 0)
            }
            "nullif" => {
                count(2..=2)?;
                Ok(call("NULLIF", self.unified(arguments)?))
            }
            "coalesce" => {
                count(1..=usize::MAX)?;
                let mut operands = self.unified(arguments)?;
                let last = operands
                    .pop()
                    .unwrap_or_else(|| unreachable!("one argument or more"));
                if operands.is_empty() {
                    return Ok(last);
                }
                let whens = operands
                    .iter()
                    .map(|operand| Expr::IsNotNull(Box::new(operand.clone())))
                    .collect();
                operands.push(last);
                let case = CaseExpr {
                    basis: None,
                    whens,
                    results: operands,
                };
                Ok(Expr::Case(case))
            }
            "if" => {
                count(2..=3)?;
                let condition = self.predicate(arguments[0])?;
                let results = self.unified(arguments[1..].to_vec())?;
                let case = CaseExpr {
                    basis: None,
                    whens: vec![condition],
                    results,
                };
                Ok(Expr::Case(case))
            }
            "date_add" => {
                count(3..=3)?;
                let function = match self.unit(arguments[0], name)?.as_str() {
                    "second" => "ADD_SECONDS",
                    "minute" => "ADD_MINUTES",
                    "hour" => "ADD_HOURS",
                    "day" => "ADD_DAYS",
                    "week" => "ADD_WEEKS",
                    "month" => "ADD_MONTHS",
                    "year" => "ADD_YEARS",
                    unit => return Err(uses(&format!("the unit '{unit}' of date_add"))),
                };
                let amount = self.typed(arguments[1], NUMBER, name)?;
                let date = self.typed(arguments[2], DATETIME, name)?;
                Ok(call(function, vec![date, amount]))
            }
            "date_diff" => {
                count(3..=3)?;
                let function = match self.unit(arguments[0], name)?.as_str() {
                    "second" => "SECONDS_BETWEEN",
                    "minute" => "MINUTES_BETWEEN",
                    "hour" => "HOURS_BETWEEN",
                    "day" => "DAYS_BETWEEN",
                    unit => return Err(uses(&format!("the unit '{unit}' of date_diff"))),
                };
                let from = self.typed(arguments[1], DATETIME, name)?;
                let to = self.typed(arguments[2], DATETIME, name)?;
                Ok(call(function, vec![to, from]))
            }
            "date_trunc" => {
                count(2..=2)?;
                let unit = self.unit(arguments[0], name)?;
                if !matches!(
                    unit.as_str(),
                    "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year"
                ) {
                    return Err(uses(&format!("the unit '{unit}' of date_trunc")));
                }
                let date = self.typed(arguments[1], DATETIME, name)?;
                let unit = Expr::Literal(Literal::String(unit));
                Ok(call("DATE_TRUNC", vec![unit, date]))
            }
            "regexp_like" => {
                count(2..=2)?;
                let subject = self.typed(arguments[0], TEXT, name)?;
                let Ast::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(pattern),
                    ..
                }) = arguments[1]
                else {
                    return Err(uses("a regular expression that is no string literal"));
                };
                // A malformed pattern could splice into another valid regex, so refuse it.
                if regex::Regex::new(pattern).is_err() {
                    return Err(uses("a regular expression the adapter cannot verify"));
                }
                // Exasol's REGEXP_LIKE matches the whole value; Trino's finds a match anywhere.
                let anywhere = format!("(?s:.*)(?:{pattern})(?s:.*)");
                let pattern = Expr::Literal(Literal::String(anywhere));
                Ok(call("REGEXP_LIKE", vec![subject, pattern]))
            }
            other => Err(uses(&format!("the function {other}"))),
        }
    }

    /// The value of a call that takes no arguments, `None` for any other name.
    fn niladic(&self, name: &str) -> Option<Expr> {
        let clock = |function| Some(call(function, Vec::new()));
        match name.to_lowercase().as_str() {
            "current_user" => Some(Expr::Literal(Literal::String(
                self.current_user.to_string(),
            ))),
            "current_date" => clock("CURRENT_DATE"),
            "current_timestamp" => clock("CURRENT_TIMESTAMP"),
            "localtimestamp" => clock("LOCALTIMESTAMP"),
            _ => None,
        }
    }

    /// The lower-cased unit of a `date_add`, `date_diff`, or `date_trunc`.
    fn unit(&self, ast: &Ast, function: &str) -> Result<String, String> {
        match ast {
            Ast::Value(ValueWithSpan {
                value: Value::SingleQuotedString(unit),
                ..
            }) => Ok(unit.to_lowercase()),
            _ => Err(uses(&format!(
                "a unit that is no string literal in {function}"
            ))),
        }
    }

    fn column(&self, name: &str) -> Result<Expr, String> {
        let folded = name.to_lowercase();
        let matching: Vec<&FilterColumn> = self
            .columns
            .iter()
            .filter(|column| column.name.to_lowercase() == folded)
            .collect();
        let column = match matching.as_slice() {
            [column] => column,
            [] => return Err(format!("names no declared column '{name}'")),
            _ => {
                return Err(format!(
                    "names '{name}', which matches more than one declared column"
                ));
            }
        };
        match column.ty {
            Some(_) => Ok(Expr::Column(column.column.clone())),
            None => Err(format!(
                "reads column '{}', whose type a row filter cannot compare; only numeric, string, \
                 boolean, date, and timestamp columns can be filtered",
                column.name
            )),
        }
    }

    /// `ast` as an argument of `function`, which takes `family` there.
    fn typed(&self, ast: &Ast, (holds, name): Family, function: &str) -> Result<Expr, String> {
        let expr = self.value(ast)?;
        match self.typing.infer_type(&expr) {
            ty if ty == Inferred::Null || holds(ty) => Ok(expr),
            ty => Err(format!(
                "passes {function} {} argument where {name} is expected",
                family_name(ty)
            )),
        }
    }

    fn same_family<const N: usize>(&self, asts: [&Ast; N]) -> Result<[Expr; N], String> {
        let operands = self.unified(asts.to_vec())?;
        Ok(operands
            .try_into()
            .unwrap_or_else(|_| unreachable!("one operand per input")))
    }

    /// The operands of `asts`, whose types share one family; NULL belongs to every family.
    fn unified(&self, asts: Vec<&Ast>) -> Result<Vec<Expr>, String> {
        let operands = asts
            .into_iter()
            .map(|ast| self.value(ast))
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<Inferred> = operands
            .iter()
            .map(|operand| self.typing.infer_type(operand))
            .filter(|ty| *ty != Inferred::Null)
            .collect();
        let shared = |(holds, _): &Family| types.iter().all(|ty| holds(*ty));
        if !types.is_empty() && !FAMILIES.iter().any(shared) {
            return Err(
                "compares operands that are not all numeric, all string, all boolean, \
                 or all date and timestamp"
                    .into(),
            );
        }
        Ok(operands)
    }
}

/// The call of a function the row-filter parser names, which [`row_filter_function`] declares.
fn call(name: &str, arguments: Vec<Expr>) -> Expr {
    let function =
        row_filter_function(name).unwrap_or_else(|| unreachable!("{name} is a declared function"));
    Expr::Scalar(ScalarCall::new(function, arguments))
}

fn function_arguments(arguments: &FunctionArguments) -> Result<Vec<&Ast>, String> {
    match arguments {
        FunctionArguments::None => Ok(Vec::new()),
        FunctionArguments::Subquery(_) => Err(uses("a subquery")),
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            list.args
                .iter()
                .map(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                    _ => Err(uses("a named or wildcard function argument")),
                })
                .collect()
        }
        FunctionArguments::List(_) => Err(uses("a function call with DISTINCT or a clause")),
    }
}

/// The Exasol function that adds `interval` to a date or timestamp, and the amount it adds.
fn interval_addition(interval: &Interval, subtract: bool) -> Result<(&'static str, Expr), String> {
    let refused = || {
        uses(
            "an interval other than a whole number of days, hours, minutes, months, or years, or \
             a number of seconds,",
        )
    };
    if interval.last_field.is_some() || interval.fractional_seconds_precision.is_some() {
        return Err(refused());
    }
    let Ast::Value(ValueWithSpan {
        value: Value::SingleQuotedString(amount),
        ..
    }) = interval.value.as_ref()
    else {
        return Err(refused());
    };
    let function = match interval.leading_field {
        Some(DateTimeField::Second | DateTimeField::Seconds) => "ADD_SECONDS",
        Some(DateTimeField::Minute | DateTimeField::Minutes) => "ADD_MINUTES",
        Some(DateTimeField::Hour | DateTimeField::Hours) => "ADD_HOURS",
        Some(DateTimeField::Day | DateTimeField::Days) => "ADD_DAYS",
        Some(DateTimeField::Month | DateTimeField::Months) => "ADD_MONTHS",
        Some(DateTimeField::Year | DateTimeField::Years) => "ADD_YEARS",
        _ => return Err(refused()),
    };
    let (negative, digits) = match amount.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, amount.as_str()),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let decimal = |part: &str| part.chars().all(|c| c.is_ascii_digit());
    let fraction_allowed = function == "ADD_SECONDS" || fraction.is_empty();
    if whole.is_empty() || !decimal(whole) || !decimal(fraction) || !fraction_allowed {
        return Err(refused());
    }
    let sign = if negative != subtract { "-" } else { "" };
    Ok((
        function,
        Expr::Literal(Literal::ExactNumeric(format!("{sign}{digits}"))),
    ))
}

fn extract_field(field: &DateTimeField) -> Result<ExtractField, String> {
    Ok(match field {
        DateTimeField::Year => ExtractField::Year,
        DateTimeField::Month => ExtractField::Month,
        DateTimeField::Day => ExtractField::Day,
        DateTimeField::Hour => ExtractField::Hour,
        DateTimeField::Minute => ExtractField::Minute,
        DateTimeField::Second => ExtractField::Second,
        _ => {
            return Err(uses(
                "EXTRACT of a field other than YEAR, MONTH, DAY, HOUR, MINUTE, or SECOND",
            ));
        }
    })
}

/// The Exasol type of a Trino `CAST` target.
fn cast_target(data_type: &DataType) -> Result<ExasolType, String> {
    let integer = |precision| Ok(ExasolType::decimal(precision, 0));
    match data_type {
        DataType::TinyInt(None) => integer(3),
        DataType::SmallInt(None) => integer(9),
        DataType::Integer(None) | DataType::Int(None) => integer(18),
        DataType::BigInt(None) => integer(36),
        DataType::Decimal(info) | DataType::Numeric(info) => {
            let (precision, scale) = match info {
                ExactNumberInfo::Precision(precision) => (*precision, 0),
                ExactNumberInfo::PrecisionAndScale(precision, scale) => (*precision, *scale),
                ExactNumberInfo::None => (0, -1),
            };
            u8::try_from(precision)
                .ok()
                .zip(u8::try_from(scale).ok())
                .and_then(|(precision, scale)| Decimal::new(precision, scale))
                .map(ExasolType::Decimal)
                .ok_or_else(|| uses(&format!("a cast to {data_type}")))
        }
        DataType::Double(ExactNumberInfo::None) | DataType::DoublePrecision | DataType::Real => {
            Ok(ExasolType::DoublePrecision)
        }
        DataType::Boolean | DataType::Bool => Ok(ExasolType::Boolean),
        DataType::Date => Ok(ExasolType::Date),
        DataType::Timestamp(precision, TimezoneInfo::None) => match precision.unwrap_or(3) {
            precision @ 0..=9 => Ok(ExasolType::timestamp(precision as u8)),
            _ => Err(uses(&format!("a cast to {data_type}"))),
        },
        DataType::Varchar(None) | DataType::CharacterVarying(None) => {
            Ok(ExasolType::WIDEST_VARCHAR)
        }
        DataType::Varchar(Some(CharacterLength::IntegerLength { length, unit: None }))
        | DataType::CharacterVarying(Some(CharacterLength::IntegerLength { length, unit: None }))
            if (1..=u64::from(MAX_VARCHAR)).contains(length) =>
        {
            Ok(ExasolType::varchar(*length as u32))
        }
        other => Err(uses(&format!("a cast to {other}"))),
    }
}

const MAX_VARCHAR: u32 = 2_000_000;

/// A `DATE '…'` or `TIMESTAMP '…'` literal, in the text Exasol parses. A timestamp with a time
/// zone becomes its UTC wall clock, as Exasol holds a `timestamp with time zone` column.
fn typed_literal(data_type: &DataType, value: &Value) -> Result<Expr, String> {
    let unreadable = || uses("a date or timestamp literal that is no valid Exasol value");
    let Value::SingleQuotedString(text) = value else {
        return Err(unreadable());
    };
    match data_type {
        DataType::Date => {
            let date = NaiveDate::parse_from_str(text.trim(), "%Y-%m-%d")
                .ok()
                .filter(in_exasol_range)
                .ok_or_else(unreadable)?;
            Ok(Expr::Literal(Literal::Date(
                date.format("%Y-%m-%d").to_string(),
            )))
        }
        DataType::Timestamp(_, TimezoneInfo::None) => {
            let (local, offset) = timestamp_parts(text.trim())?;
            // chrono reads second 60, which Trino and Exasol refuse.
            let wall = parse_wall_clock(local)
                .filter(|wall| wall.nanosecond() < 1_000_000_000)
                .ok_or_else(unreadable)?;
            let utc = wall
                .checked_sub_signed(Duration::seconds(offset))
                .filter(|utc| in_exasol_range(&utc.date()))
                .ok_or_else(unreadable)?;
            let digits = TimestampLiteral(local).type_precision();
            Ok(Expr::Literal(Literal::Timestamp(timestamp_text(
                utc, digits,
            ))))
        }
        _ => Err(uses("a date, time, or interval literal")),
    }
}

fn in_exasol_range(date: &NaiveDate) -> bool {
    use chrono::Datelike;
    (1..=9999).contains(&date.year())
}

/// The wall clock of a timestamp literal and its zone's offset from UTC in seconds.
fn timestamp_parts(text: &str) -> Result<(&str, i64), String> {
    let Some((local, zone)) = text
        .rsplit_once(' ')
        .filter(|(local, _)| local.contains('-'))
    else {
        return Ok((text, 0));
    };
    if zone.contains(':') && !zone.starts_with(['+', '-']) {
        return Ok((text, 0));
    }
    let offset = zone_offset(zone).ok_or_else(|| {
        uses("a timestamp literal with a time zone other than UTC or a fixed offset")
    })?;
    Ok((local, offset))
}

/// `UTC`, `Z`, `+HH:MM`, or `-HH:MM`, in seconds east of UTC.
fn zone_offset(zone: &str) -> Option<i64> {
    if zone.eq_ignore_ascii_case("UTC") || zone.eq_ignore_ascii_case("Z") {
        return Some(0);
    }
    let sign = match zone.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let (hours, minutes) = zone[1..].split_once(':').unwrap_or((&zone[1..], "0"));
    let hours: i64 = hours.parse().ok()?;
    let minutes: i64 = minutes.parse().ok().filter(|m| (0..60).contains(m))?;
    let seconds = hours * 3600 + minutes * 60;
    (seconds <= 14 * 3600).then_some(sign * seconds)
}

fn parse_wall_clock(text: &str) -> Option<NaiveDateTime> {
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
        .or_else(|| {
            NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .ok()
                .and_then(|date| date.and_hms_opt(0, 0, 0))
        })
}

fn negate(expr: Expr, negated: bool) -> Expr {
    match negated {
        true => Expr::Not(Box::new(expr)),
        false => expr,
    }
}

fn compare_op(op: &BinaryOperator) -> Option<CompareOp> {
    Some(match op {
        BinaryOperator::Eq => CompareOp::Equal,
        BinaryOperator::NotEq => CompareOp::NotEqual,
        BinaryOperator::Lt => CompareOp::Less,
        BinaryOperator::LtEq => CompareOp::LessEqual,
        BinaryOperator::Gt => CompareOp::Greater,
        BinaryOperator::GtEq => CompareOp::GreaterEqual,
        _ => return None,
    })
}

fn is_junction(op: &BinaryOperator) -> bool {
    matches!(op, BinaryOperator::And | BinaryOperator::Or)
}

fn literal(value: &Value) -> Result<Expr, String> {
    let literal = match value {
        Value::Null => Literal::Null,
        Value::SingleQuotedString(text) if text.is_empty() => Literal::Null,
        Value::SingleQuotedString(text) => Literal::String(text.clone()),
        Value::Boolean(value) => Literal::Bool(*value),
        Value::Number(digits, _) => return Ok(number(digits)),
        _ => return Err(uses("a literal of an unsupported kind")),
    };
    Ok(Expr::Literal(literal))
}

/// An exponent makes Trino's literal a `double`, any other number an exact numeric.
fn number(digits: &str) -> Expr {
    Expr::Literal(match digits.contains(['e', 'E']) {
        true => Literal::Double(digits.to_string()),
        false => Literal::ExactNumeric(digits.to_string()),
    })
}

fn construct(ast: &Ast) -> &'static str {
    match ast {
        Ast::ILike { .. } => "ILIKE",
        Ast::Like { .. } | Ast::SimilarTo { .. } | Ast::RLike { .. } => {
            "a LIKE form other than LIKE"
        }
        Ast::Subquery(_) | Ast::InSubquery { .. } | Ast::Exists { .. } => "a subquery",
        Ast::CompoundIdentifier(_) => "a qualified column name",
        _ => "an expression outside the supported subset",
    }
}

fn uses(construct: &str) -> String {
    format!("uses {construct}, which the adapter does not apply")
}

#[cfg(test)]
#[path = "trino_filter_tests.rs"]
mod tests;
