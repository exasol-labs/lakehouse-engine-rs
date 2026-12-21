//! The scan's nanosecond limit: Arrow holds a `TIMESTAMP(7)` to `TIMESTAMP(9)` value as a
//! nanosecond count, which spans only 1677-09-21 to 2262-04-11. Every failure at that limit reports
//! one message, and a guard refuses any plan that converts a coarser value to nanoseconds.

use super::raised_failure::RaisedFailure;
use arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result};
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;
use std::sync::Arc;
use vs_expression::timestamp::{NANOSECOND_MAX, NANOSECOND_MIN};

pub(super) const DATETIME_OVERFLOW: &str = "data exception - datetime field overflow";
pub(super) const DATETIME_UNDERFLOW: &str = "data exception - datetime field underflow";

const NANOSECOND_UNIT: &str = "the scan computes TIMESTAMP(7) to TIMESTAMP(9) in nanoseconds";

/// The failure of `call`, an Exasol function at its value, whose result lies after the nanosecond
/// range when `after`, else before it.
pub(super) fn beyond_nanosecond_range(call: &str, after: bool) -> String {
    let (class, bound) = match after {
        true => (DATETIME_OVERFLOW, format!("after {NANOSECOND_MAX}")),
        false => (DATETIME_UNDERFLOW, format!("before {NANOSECOND_MIN}")),
    };
    format!("{class}; {call} lies {bound}, outside the nanosecond range: {NANOSECOND_UNIT}")
}

/// The guard's refusal of a plan that converts `expression` to nanoseconds. It has no row value,
/// so it names neither side of the range.
pub(super) fn conversion_to_nanoseconds(expression: &str) -> String {
    format!(
        "{DATETIME_OVERFLOW}; the scan would convert {expression} to nanoseconds, which span only \
         {NANOSECOND_MIN} to {NANOSECOND_MAX}: {NANOSECOND_UNIT}"
    )
}

/// The last analyzer rule of the scan session, so it sees every conversion DataFusion's type
/// coercion adds. The typed pass renders none, so a refusal marks a place it missed.
#[derive(Debug)]
pub(super) struct NanosecondGuard {
    raised: Arc<RaisedFailure>,
}

impl NanosecondGuard {
    pub(super) fn new(raised: Arc<RaisedFailure>) -> Self {
        Self { raised }
    }
}

impl AnalyzerRule for NanosecondGuard {
    fn name(&self) -> &str {
        "nanosecond_guard"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let mut converted = None;
        plan.apply_with_subqueries(|node| {
            let schema = expression_schema(node);
            node.apply_expressions(|expr| {
                expr.apply(|expr| {
                    converted = converted_to_nanoseconds(expr, &schema);
                    Ok(match converted {
                        Some(_) => TreeNodeRecursion::Stop,
                        None => TreeNodeRecursion::Continue,
                    })
                })
            })
        })?;
        match converted {
            Some(expression) => {
                let failure = conversion_to_nanoseconds(&expression);
                self.raised.record(failure.clone());
                Err(DataFusionError::Plan(failure))
            }
            None => Ok(plan),
        }
    }
}

/// The columns an expression of `node` can name: its own and its inputs'.
fn expression_schema(node: &LogicalPlan) -> DFSchema {
    let mut schema = node.schema().as_ref().clone();
    for input in node.inputs() {
        schema.merge(input.schema());
    }
    schema
}

/// The converted expression, when `expr` converts a DATE or a coarser timestamp to nanoseconds.
fn converted_to_nanoseconds(expr: &Expr, schema: &DFSchema) -> Option<String> {
    let (source, target) = match expr {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            (expr.as_ref(), field.data_type().clone())
        }
        Expr::ScalarFunction(call) if call.func.name() == "arrow_cast" => {
            (call.args.first()?, expr.get_type(schema).ok()?)
        }
        _ => return None,
    };
    let coarser = matches!(
        source.get_type(schema).ok()?,
        DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(
                TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
                _
            )
    );
    (coarser && matches!(target, DataType::Timestamp(TimeUnit::Nanosecond, _)))
        .then(|| source.to_string())
}

#[cfg(test)]
#[path = "nanosecond_limit_tests.rs"]
mod tests;
