//! Parses a Trino row filter, the SQL boolean expression a Trino OPA policy returns, into the
//! typed expression tree, over a table's declared columns. Anything outside the basic subset is
//! refused by the name of its construct, never echoed, so a refusal reveals no more of the policy.

use sqlparser::ast::{BinaryOperator, Expr as Ast, UnaryOperator, Value, ValueWithSpan};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::{Column, CompareOp, Expr, Literal};

/// What a declared column holds, as a row filter may compare it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperandKind {
    Numeric,
    String,
    Boolean,
}

impl OperandKind {
    fn describe(self) -> &'static str {
        match self {
            Self::Numeric => "a numeric",
            Self::String => "a string",
            Self::Boolean => "a boolean",
        }
    }
}

/// A declared column a row filter may name: its source name, the node the parsed tree holds for
/// it, and its kind, `None` for a type no row filter may read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterColumn {
    pub name: String,
    pub column: Column,
    pub kind: Option<OperandKind>,
}

/// The tree of `text`, or why the adapter cannot apply it, naming the construct or column at
/// fault. Operands of one comparison, `IN`, or `BETWEEN` must all be numeric, all string, or all
/// boolean, as Trino refuses `integer = varchar`. A `''` literal reads as NULL, as Exasol reads it.
pub fn parse_trino_row_filter(text: &str, columns: &[FilterColumn]) -> Result<Expr, String> {
    let unparsable = || "does not parse as one SQL expression".to_string();
    let mut parser = Parser::new(&GenericDialect {})
        .try_with_sql(text)
        .map_err(|_| unparsable())?;
    let ast = parser.parse_expr().map_err(|_| unparsable())?;
    if parser.peek_token().token != Token::EOF {
        return Err(unparsable());
    }
    FilterParser { columns }.predicate(&ast)
}

struct FilterParser<'a> {
    columns: &'a [FilterColumn],
}

/// `side`'s operands when it is a chain of `op` itself: the scan SQL nests a parenthesis per
/// level, and DataFusion's SQL parser refuses more than 50 levels.
fn splice(op: &BinaryOperator, side: Expr) -> Vec<Expr> {
    match (op, side) {
        (BinaryOperator::And, Expr::And(items)) | (BinaryOperator::Or, Expr::Or(items)) => items,
        (_, side) => vec![side],
    }
}

/// A value operand and its kind, `None` for NULL, which compares with any kind.
type Operand = (Expr, Option<OperandKind>);

impl FilterParser<'_> {
    fn predicate(&self, ast: &Ast) -> Result<Expr, String> {
        match ast {
            Ast::Nested(inner) => self.predicate(inner),
            Ast::BinaryOp { left, op, right } => match op {
                BinaryOperator::And | BinaryOperator::Or => {
                    let mut items = splice(op, self.predicate(left)?);
                    items.extend(splice(op, self.predicate(right)?));
                    Ok(match op {
                        BinaryOperator::And => Expr::And(items),
                        _ => Expr::Or(items),
                    })
                }
                _ => {
                    let op = compare_op(op).ok_or_else(|| uses(&format!("the operator {op}")))?;
                    let [left, right] = self.same_kind([left.as_ref(), right.as_ref()])?;
                    Ok(Expr::compare(op, left, right))
                }
            },
            Ast::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Ok(Expr::Not(Box::new(self.predicate(expr)?))),
            Ast::IsNull(expr) => Ok(Expr::IsNull(Box::new(self.operand(expr)?.0))),
            Ast::IsNotNull(expr) => Ok(Expr::IsNotNull(Box::new(self.operand(expr)?.0))),
            Ast::InList {
                expr,
                list,
                negated,
            } => {
                let mut operands =
                    self.same_kind_list(std::iter::once(expr.as_ref()).chain(list).collect())?;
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
                    self.same_kind([expr.as_ref(), low.as_ref(), high.as_ref()])?;
                Ok(negate(
                    Expr::Between {
                        expression: Box::new(expression),
                        low: Box::new(low),
                        high: Box::new(high),
                    },
                    *negated,
                ))
            }
            Ast::Identifier(_) | Ast::Value(_) | Ast::UnaryOp { .. } => match self.operand(ast)? {
                (expr, None | Some(OperandKind::Boolean)) => Ok(expr),
                (_, Some(kind)) => Err(uses(&format!(
                    "{} operand where a boolean is expected",
                    kind.describe()
                ))),
            },
            other => Err(uses(construct(other))),
        }
    }

    fn operand(&self, ast: &Ast) -> Result<Operand, String> {
        match ast {
            Ast::Nested(inner) => self.operand(inner),
            Ast::Identifier(ident) => match ident.quote_style {
                None | Some('"') => self.column(&ident.value),
                Some(quote) => Err(uses(&format!("an identifier quoted with {quote}"))),
            },
            Ast::Value(value) => literal(&value.value),
            Ast::UnaryOp {
                op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
                expr,
            } => match expr.as_ref() {
                Ast::Value(ValueWithSpan {
                    value: Value::Number(digits, _),
                    ..
                }) => {
                    let sign = if matches!(op, UnaryOperator::Minus) {
                        "-"
                    } else {
                        ""
                    };
                    Ok(number(&format!("{sign}{digits}")))
                }
                _ => Err(uses(&format!("the operator {op}"))),
            },
            Ast::BinaryOp { op, .. } if compare_op(op).is_none() && !is_junction(op) => {
                Err(uses(&format!("the operator {op}")))
            }
            Ast::BinaryOp { .. }
            | Ast::UnaryOp { .. }
            | Ast::IsNull(_)
            | Ast::IsNotNull(_)
            | Ast::InList { .. }
            | Ast::Between { .. } => Err(uses("a predicate where a value is expected")),
            other => Err(uses(construct(other))),
        }
    }

    fn column(&self, name: &str) -> Result<Operand, String> {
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
        match column.kind {
            Some(kind) => Ok((Expr::Column(column.column.clone()), Some(kind))),
            None => Err(format!(
                "reads column '{}', whose type a row filter cannot compare; only numeric, string, \
                 and boolean columns can be filtered",
                column.name
            )),
        }
    }

    fn same_kind<const N: usize>(&self, asts: [&Ast; N]) -> Result<[Expr; N], String> {
        let operands = self.same_kind_list(asts.to_vec())?;
        Ok(operands
            .try_into()
            .unwrap_or_else(|_| unreachable!("one operand per input")))
    }

    fn same_kind_list(&self, asts: Vec<&Ast>) -> Result<Vec<Expr>, String> {
        let operands = asts
            .into_iter()
            .map(|ast| self.operand(ast))
            .collect::<Result<Vec<_>, _>>()?;
        let mut kinds = operands.iter().filter_map(|(_, kind)| *kind);
        if let Some(first) = kinds.next()
            && kinds.any(|kind| kind != first)
        {
            return Err(
                "compares operands that are not all numeric, all string, or all boolean".into(),
            );
        }
        Ok(operands.into_iter().map(|(expr, _)| expr).collect())
    }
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

fn literal(value: &Value) -> Result<Operand, String> {
    match value {
        Value::Null => Ok((Expr::Literal(Literal::Null), None)),
        Value::SingleQuotedString(text) if text.is_empty() => {
            Ok((Expr::Literal(Literal::Null), None))
        }
        Value::SingleQuotedString(text) => Ok((
            Expr::Literal(Literal::String(text.clone())),
            Some(OperandKind::String),
        )),
        Value::Boolean(value) => Ok((
            Expr::Literal(Literal::Bool(*value)),
            Some(OperandKind::Boolean),
        )),
        Value::Number(digits, _) => Ok(number(digits)),
        _ => Err(uses("a literal of an unsupported kind")),
    }
}

/// An exponent makes Trino's literal a `double`, any other number an exact numeric.
fn number(digits: &str) -> Operand {
    let literal = match digits.contains(['e', 'E']) {
        true => Literal::Double(digits.to_string()),
        false => Literal::ExactNumeric(digits.to_string()),
    };
    (Expr::Literal(literal), Some(OperandKind::Numeric))
}

fn construct(ast: &Ast) -> &'static str {
    match ast {
        Ast::Function(_) => "a function call",
        Ast::Cast { .. } => "a cast",
        Ast::Like { .. } | Ast::ILike { .. } | Ast::SimilarTo { .. } | Ast::RLike { .. } => "LIKE",
        Ast::Case { .. } => "CASE",
        Ast::Subquery(_) | Ast::InSubquery { .. } | Ast::Exists { .. } => "a subquery",
        Ast::TypedString(_) | Ast::Interval(_) => "a date, time, or interval literal",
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
