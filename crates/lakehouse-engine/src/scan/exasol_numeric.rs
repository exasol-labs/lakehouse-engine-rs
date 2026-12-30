//! Exasol's numeric typing ahead of DataFusion's `TypeCoercion` (#475): DOUBLE wins over an exact
//! number, and exact `+`, `-`, `*` and `SUM` overflow at Exasol's 128 bits instead of wrapping.
//! `DIV` divides integers here too, because DataFusion's `/` returns a scaled quotient over
//! `Decimal128`.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use super::raised_failure::RaisedFailure;

use arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Int64Array};
use arrow::compute::cast;
use arrow::compute::kernels::arity::{binary, try_binary, unary};
use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType, Decimal128Type, Int64Type,
    UInt64Type,
};
use arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue, exec_err, plan_err};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::expr::{Case, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Between, BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use vs_expression::CHECKED_INT_DIV_FN;
use vs_expression::exasol_type::{product_type, sum_type};

const EXASOL_MAX_SCALE: i8 = 36;
const EXASOL_MAX_PRECISION: u8 = 36;
/// `SUM` adds with wrapping, also for `Decimal128`; its `Decimal128(p + 10)` total cannot wrap up
/// to this argument precision.
const DECIMAL128_SUM_MAX_PRECISION: u8 = DECIMAL128_MAX_PRECISION - 10;

pub(crate) fn numeric_overflow(detail: impl fmt::Display) -> String {
    format!("data exception - numeric value out of range: {detail}")
}

#[derive(Debug)]
pub(crate) struct ExasolNumericTyping {
    widen: Arc<ScalarUDF>,
    add: Arc<ScalarUDF>,
    sub: Arc<ScalarUDF>,
    mul: Arc<ScalarUDF>,
    div: Arc<ScalarUDF>,
    raised: Arc<RaisedFailure>,
}

impl ExasolNumericTyping {
    pub(crate) fn new(raised: Arc<RaisedFailure>) -> Self {
        let udf = |op: ExactOp| {
            Arc::new(ScalarUDF::new_from_impl(ExactArithmeticUdf {
                op,
                signature: Signature::any(op.arity(), Volatility::Immutable),
                raised: raised.clone(),
            }))
        };
        Self {
            widen: udf(ExactOp::Widen),
            add: udf(ExactOp::Add),
            sub: udf(ExactOp::Sub),
            mul: udf(ExactOp::Mul),
            div: udf(ExactOp::Div),
            raised,
        }
    }

    pub(crate) fn register_functions(&self, ctx: &SessionContext) {
        for udf in [&self.widen, &self.add, &self.sub, &self.mul, &self.div] {
            ctx.register_udf(udf.as_ref().clone());
        }
    }

    fn call(&self, udf: &Arc<ScalarUDF>, args: Vec<Expr>) -> Expr {
        let args = args.into_iter().map(tighten_literal).collect();
        Expr::ScalarFunction(ScalarFunction::new_udf(udf.clone(), args))
    }

    fn rewrite_plan(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let mut schema = merge_schema(&plan.inputs());
        if let LogicalPlan::TableScan(scan) = &plan {
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &scan.source.schema(),
            )?);
        }
        let preserver = NamePreserver::new(&plan);
        let rewritten = plan.map_expressions(|expr| {
            let name = preserver.save(&expr);
            expr.transform_up(|e| self.rewrite_expr(e, &schema))
                .map(|t| t.update_data(|e| name.restore(e)))
        })?;
        if !rewritten.transformed {
            return Ok(rewritten);
        }
        rewritten.map_data(|plan| plan.recompute_schema())
    }

    fn rewrite_expr(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        match expr {
            Expr::BinaryExpr(binary) => self.rewrite_binary(binary, schema),
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => unify(
                std::iter::once(*expr).chain(list).collect(),
                schema,
                Unify::Compare,
            )?
            .map_data(|all| {
                let mut all = all.into_iter();
                let expr = all.next().expect("the tested operand");
                Ok(Expr::InList(InList::new(
                    Box::new(expr),
                    all.collect(),
                    negated,
                )))
            }),
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => unify(vec![*expr, *low, *high], schema, Unify::Compare)?.map_data(|all| {
                let [expr, low, high] = <[Expr; 3]>::try_from(all).expect("three operands");
                Ok(Expr::Between(Between::new(
                    Box::new(expr),
                    negated,
                    Box::new(low),
                    Box::new(high),
                )))
            }),
            Expr::Case(case) => rewrite_case(case, schema),
            Expr::ScalarFunction(ScalarFunction { func, args })
                if matches!(func.name(), "greatest" | "least" | "coalesce") =>
            {
                unify(args, schema, Unify::Combine)?
                    .map_data(|args| Ok(Expr::ScalarFunction(ScalarFunction::new_udf(func, args))))
            }
            Expr::Negative(inner) if inner.get_type(schema)?.is_integer() => Ok(Transformed::yes(
                Expr::Negative(Box::new(self.call(&self.widen, vec![*inner]))),
            )),
            Expr::AggregateFunction(mut agg)
                if agg.func.name() == "sum" && agg.params.args.len() == 1 =>
            {
                let arg = &mut agg.params.args[0];
                *arg = match arg.get_type(schema)? {
                    DataType::Decimal128(p, s) if p > DECIMAL128_SUM_MAX_PRECISION => {
                        arg.clone().cast_to(&DataType::Decimal256(p, s), schema)?
                    }
                    t if t.is_integer() => self.call(&self.widen, vec![arg.clone()]),
                    _ => return Ok(Transformed::no(Expr::AggregateFunction(agg))),
                };
                Ok(Transformed::yes(Expr::AggregateFunction(agg)))
            }
            other => Ok(Transformed::no(other)),
        }
    }

    fn rewrite_binary(
        &self,
        BinaryExpr { left, op, right }: BinaryExpr,
        schema: &DFSchema,
    ) -> Result<Transformed<Expr>> {
        let rebuild = |left, right| Expr::BinaryExpr(BinaryExpr::new(left, op, right));
        if matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        ) {
            return unify(vec![*left, *right], schema, Unify::Compare)?.map_data(|both| {
                let [left, right] = <[Expr; 2]>::try_from(both).expect("two operands");
                Ok(rebuild(Box::new(left), Box::new(right)))
            });
        }
        let (udf, step) = match op {
            Operator::Plus => (&self.add, ExactOp::Add),
            Operator::Minus => (&self.sub, ExactOp::Sub),
            Operator::Multiply => (&self.mul, ExactOp::Mul),
            _ => return Ok(Transformed::no(rebuild(left, right))),
        };
        if !is_exact(&right.get_type(schema)?) {
            return Ok(Transformed::no(rebuild(left, right)));
        }
        // A chain's left operand is exact by construction; typing it would walk every operand.
        let left = match chain_operands(*left, step) {
            Ok((ops, args)) => return Ok(Transformed::yes(self.chain(ops, args, *right))),
            Err(left) => left,
        };
        if is_exact(&left.get_type(schema)?) {
            return Ok(Transformed::yes(self.call(udf, vec![left, *right])));
        }
        Ok(Transformed::no(rebuild(Box::new(left), right)))
    }

    /// `args` combined left to right by `ops`, the last of which takes `right`, as one call: DataFusion
    /// types a call by naming every argument, so one call per operator plans in cubic time.
    fn chain(&self, ops: Vec<ExactOp>, mut args: Vec<Expr>, right: Expr) -> Expr {
        args.push(tighten_literal(right));
        let udf = ExactChainUdf {
            ops,
            signature: Signature::variadic_any(Volatility::Immutable),
            raised: Arc::clone(&self.raised),
        };
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_impl(udf)),
            args,
        ))
    }
}

impl AnalyzerRule for ExasolNumericTyping {
    fn name(&self) -> &str {
        "exasol_numeric_typing"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|p| self.rewrite_plan(p))?
            .data)
    }
}

/// The operators of `left`, an exact `+`, `-`, or `*`, followed by `step`, and its operands; `left`
/// itself when it is no such operation. Only the left operand folds, so each step keeps its order.
fn chain_operands(left: Expr, step: ExactOp) -> Result<(Vec<ExactOp>, Vec<Expr>), Expr> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = left else {
        return Err(left);
    };
    let inner = func.inner();
    let ops = match inner.downcast_ref::<ExactChainUdf>() {
        Some(chain) => Some(chain.ops.clone()),
        None => inner
            .downcast_ref::<ExactArithmeticUdf>()
            .map(|udf| vec![udf.op]),
    };
    match ops {
        Some(mut ops)
            if ops
                .iter()
                .all(|op| matches!(op, ExactOp::Add | ExactOp::Sub | ExactOp::Mul)) =>
        {
            ops.push(step);
            Ok((ops, args))
        }
        _ => Err(Expr::ScalarFunction(ScalarFunction { func, args })),
    }
}

/// The operand with its `WHEN` values, and the results, unify separately.
fn rewrite_case(
    Case {
        expr,
        when_then_expr,
        else_expr,
    }: Case,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    let has_operand = expr.is_some();
    let has_else = else_expr.is_some();
    let (whens, thens): (Vec<Expr>, Vec<Expr>) =
        when_then_expr.into_iter().map(|(w, t)| (*w, *t)).unzip();
    let keys = unify(
        expr.map(|e| *e).into_iter().chain(whens).collect(),
        schema,
        Unify::Compare,
    )?;
    let results = unify(
        thens.into_iter().chain(else_expr.map(|e| *e)).collect(),
        schema,
        Unify::Combine,
    )?;
    let transformed = keys.transformed || results.transformed;
    let (mut keys, mut results) = (keys.data, results.data);
    let else_expr = if has_else { results.pop() } else { None };
    let operand = has_operand.then(|| keys.remove(0));
    let when_then = keys
        .into_iter()
        .zip(results)
        .map(|(w, t)| (Box::new(w), Box::new(t)))
        .collect();
    Ok(Transformed::new_transformed(
        Expr::Case(Case::new(
            operand.map(Box::new),
            when_then,
            else_expr.map(Box::new),
        )),
        transformed,
    ))
}

/// How Exasol unifies wide exact operands: a comparison stays exact past `Decimal128`'s 38 digits,
/// and a value combinator such as `COALESCE` returns DOUBLE past Exasol's 36.
#[derive(Debug, Clone, Copy)]
enum Unify {
    Compare,
    Combine,
}

/// Each operand is typed on its own: before coercion, a `CASE` reports only its first result type.
fn unify(exprs: Vec<Expr>, schema: &DFSchema, how: Unify) -> Result<Transformed<Vec<Expr>>> {
    let types = exprs
        .iter()
        .map(|e| e.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    let (target, convert): (DataType, fn(&DataType) -> bool) =
        // An integer too: DataFusion brings it to a 32-bit float, which holds no integer past 2^24.
        if types.iter().any(DataType::is_floating) && types.iter().any(is_exact) {
            (DataType::Float64, is_exact)
        } else {
            match (how, common_exact(&types, how)) {
                (Unify::Compare, Some((p, s))) if p > DECIMAL128_MAX_PRECISION => {
                    (DataType::Decimal256(p, s), is_exact)
                }
                (Unify::Combine, Some((p, _))) if p > EXASOL_MAX_PRECISION => {
                    (DataType::Float64, is_exact)
                }
                _ => return Ok(Transformed::no(exprs)),
            }
        };
    let unified = exprs
        .into_iter()
        .zip(&types)
        .map(|(e, t)| match convert(t) {
            true => e.cast_to(&target, schema),
            false => Ok(e),
        })
        .collect::<Result<_>>()?;
    Ok(Transformed::yes(unified))
}

/// The common type of all-exact operands, as `(precision, scale)`. Exasol declares a value at most
/// 36 digits wide, so `Combine` caps each operand at 36 before it widens.
fn common_exact(types: &[DataType], how: Unify) -> Option<(u8, i8)> {
    let (mut integer_digits, mut scale) = (0i16, 0i8);
    for t in types.iter().filter(|t| !t.is_null()) {
        if !is_exact(t) {
            return None;
        }
        let (p, s) = exact_ps(t).ok()?;
        if s < 0 {
            return None;
        }
        let p = match how {
            Unify::Compare => p,
            Unify::Combine => p.min(EXASOL_MAX_PRECISION),
        };
        integer_digits = integer_digits.max(i16::from(p) - i16::from(s));
        scale = scale.max(s);
    }
    let p = (integer_digits + i16::from(scale)).min(i16::from(DECIMAL256_MAX_PRECISION));
    Some((p as u8, scale))
}

fn is_exact(t: &DataType) -> bool {
    t.is_integer() || matches!(t, DataType::Decimal128(..))
}

/// Exasol types an integer literal by its digits (`L * 100` is `DECIMAL(22,0)`), which keeps
/// results on the unchecked path and in a `Decimal128` `SUM`.
fn tighten_literal(expr: Expr) -> Expr {
    let Expr::Literal(value, _) = &expr else {
        return expr;
    };
    if !value.data_type().is_integer() {
        return expr;
    }
    let Ok(ScalarValue::Decimal128(Some(v), ..)) =
        value.cast_to(&DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0))
    else {
        return expr;
    };
    let digits = v.unsigned_abs().checked_ilog10().map_or(1, |d| d + 1) as u8;
    Expr::Literal(ScalarValue::Decimal128(Some(v), digits, 0), None)
}

fn integer_precision(t: &DataType) -> Option<u8> {
    Some(match t {
        DataType::Int8 | DataType::UInt8 => 3,
        DataType::Int16 | DataType::UInt16 => 5,
        DataType::Int32 | DataType::UInt32 => 10,
        DataType::Int64 => 19,
        DataType::UInt64 => 20,
        _ => return None,
    })
}

fn exact_ps(t: &DataType) -> Result<(u8, i8)> {
    match t {
        DataType::Decimal128(p, s) => Ok((*p, *s)),
        // Only a pushed `DIV` takes a NULL literal operand; Exasol types it as one digit.
        DataType::Null => Ok((1, 0)),
        _ => match integer_precision(t) {
            Some(p) => Ok((p, 0)),
            None => plan_err!("exact arithmetic over {t}"),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ExactOp {
    Widen,
    Add,
    Sub,
    Mul,
    /// Exasol's `DIV` over integers, which truncates toward zero.
    Div,
}

impl ExactOp {
    fn name(self) -> &'static str {
        match self {
            Self::Widen => "exa_widen",
            Self::Add => "exa_add",
            Self::Sub => "exa_sub",
            Self::Mul => "exa_mul",
            Self::Div => CHECKED_INT_DIV_FN,
        }
    }

    fn arity(self) -> usize {
        if self == Self::Widen { 1 } else { 2 }
    }

    /// Exasol's result type, before the 38-digit cap.
    fn result_type(self, (pa, sa): (u8, i8), (pb, sb): (u8, i8)) -> (u16, i8) {
        match self {
            Self::Widen | Self::Div => (pa.into(), sa),
            Self::Mul => product_type((pa, sa), (pb, sb)),
            Self::Add | Self::Sub => sum_type((pa, sa), (pb, sb)),
        }
    }

    fn apply_wrapping(self, x: i128, y: i128, fx: i128, fy: i128) -> i128 {
        match self {
            Self::Add => x.wrapping_mul(fx).wrapping_add(y.wrapping_mul(fy)),
            Self::Sub => x.wrapping_mul(fx).wrapping_sub(y.wrapping_mul(fy)),
            Self::Mul | Self::Widen => x.wrapping_mul(y),
            Self::Div => unreachable!("{} always divides checked", self.name()),
        }
    }

    /// `None` is an overflow; a `Div` caller rules out a zero divisor first.
    fn apply_checked(self, x: i128, y: i128, fx: i128, fy: i128) -> Option<i128> {
        match self {
            Self::Add => x.checked_mul(fx)?.checked_add(y.checked_mul(fy)?),
            Self::Sub => x.checked_mul(fx)?.checked_sub(y.checked_mul(fy)?),
            Self::Mul | Self::Widen => x.checked_mul(y),
            Self::Div => x.checked_div(y),
        }
    }

    /// A quotient fits its type, but only the checked path raises on a zero divisor.
    fn wraps_safely(self, a: (u8, i8), b: (u8, i8)) -> bool {
        self != Self::Div && self.result_type(a, b).0 <= u16::from(DECIMAL128_MAX_PRECISION)
    }
}

#[derive(Debug)]
struct ExactArithmeticUdf {
    op: ExactOp,
    signature: Signature,
    raised: Arc<RaisedFailure>,
}

impl PartialEq for ExactArithmeticUdf {
    fn eq(&self, other: &Self) -> bool {
        self.op == other.op
    }
}

impl Eq for ExactArithmeticUdf {}

impl Hash for ExactArithmeticUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.op.hash(state);
    }
}

impl ExactArithmeticUdf {
    fn combine(&self, args: &ScalarFunctionArgs) -> Result<Decimal128Array> {
        let [left, right] = args.args.as_slice() else {
            return exec_err!("{} takes two arguments", self.op.name());
        };
        let rows = args.number_rows;
        combine(
            self.op,
            (
                Operand::of(left, rows)?,
                exact_ps(args.arg_fields[0].data_type())?,
            ),
            (
                Operand::of(right, rows)?,
                exact_ps(args.arg_fields[1].data_type())?,
            ),
            rows,
            &self.raised,
        )
    }
}

/// `op` over two exact operands, each with its `(precision, scale)`, as unscaled `i128` values at
/// the result's scale; an overflow past 128 bits raises and is recorded on `raised`.
fn combine(
    op: ExactOp,
    (left, a): (Operand, (u8, i8)),
    (right, b): (Operand, (u8, i8)),
    rows: usize,
    raised: &RaisedFailure,
) -> Result<Decimal128Array> {
    let (fa, fb) = match op {
        ExactOp::Add | ExactOp::Sub => {
            let s = a.1.max(b.1);
            (10i128.pow((s - a.1) as u32), 10i128.pow((s - b.1) as u32))
        }
        _ => (1, 1),
    };
    if op.wraps_safely(a, b) {
        let f = move |x: i128, y: i128| op.apply_wrapping(x, y, fa, fb);
        return Ok(match (left, right) {
            (Operand::Int64(x), Operand::Int64(y)) => binary(&x, &y, |x, y| f(x.into(), y.into()))?,
            (Operand::Int64(x), Operand::Scalar(c)) => unary(&x, |x| f(x.into(), c)),
            (Operand::Scalar(c), Operand::Int64(y)) => unary(&y, |y| f(c, y.into())),
            (Operand::Wide(x), Operand::Scalar(c)) => unary(&x, |x| f(x, c)),
            (Operand::Scalar(c), Operand::Wide(y)) => unary(&y, |y| f(c, y)),
            (left, right) => binary(&left.into_wide(rows), &right.into_wide(rows), f)?,
        });
    }
    // `try_binary` skips NULL slots, so a NULL over a zero divisor yields NULL.
    try_binary(&left.into_wide(rows), &right.into_wide(rows), |x, y| {
        if op == ExactOp::Div && y == 0 {
            return Err(ArrowError::DivideByZero);
        }
        op.apply_checked(x, y, fa, fb).ok_or_else(|| {
            ArrowError::ArithmeticOverflow(format!(
                "{} exceeds the 128-bit internal number representation",
                op.name()
            ))
        })
    })
    .map_err(|e| {
        let failure = match e {
            ArrowError::ArithmeticOverflow(detail) => numeric_overflow(detail),
            ArrowError::DivideByZero => {
                format!("data exception - division by zero in {}", op.name())
            }
            other => return other.into(),
        };
        raised.record(failure.clone());
        DataFusionError::Execution(failure)
    })
}

/// The `Decimal128` type `op` returns over operands of types `a` and `b`.
fn step_type(op: ExactOp, a: (u8, i8), b: (u8, i8)) -> Result<(u8, i8)> {
    let (p, s) = op.result_type(a, b);
    if s > EXASOL_MAX_SCALE {
        return plan_err!("data exception - An exact numeric operation needs a too big scale");
    }
    Ok((p.min(DECIMAL128_MAX_PRECISION.into()) as u8, s))
}

/// A left-deep chain of exact operations, `((a op1 b) op2 c) ...`, as one call that
/// applies each operation, with its own result type and overflow check, as nested calls would.
#[derive(Debug)]
struct ExactChainUdf {
    ops: Vec<ExactOp>,
    signature: Signature,
    raised: Arc<RaisedFailure>,
}

impl PartialEq for ExactChainUdf {
    fn eq(&self, other: &Self) -> bool {
        self.ops == other.ops
    }
}

impl Eq for ExactChainUdf {}

impl Hash for ExactChainUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.ops.hash(state);
    }
}

impl ScalarUDFImpl for ExactChainUdf {
    fn name(&self) -> &str {
        "exa_chain"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() != self.ops.len() + 1 {
            return plan_err!(
                "exa_chain of {} operations takes {} arguments",
                self.ops.len(),
                self.ops.len() + 1
            );
        }
        let mut acc = exact_ps(&args[0])?;
        for (op, arg) in self.ops.iter().zip(&args[1..]) {
            acc = step_type(*op, acc, exact_ps(arg)?)?;
        }
        Ok(DataType::Decimal128(acc.0, acc.1))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let mut acc = (
            Operand::of(&args.args[0], rows)?,
            exact_ps(args.arg_fields[0].data_type())?,
        );
        for (i, op) in self.ops.iter().enumerate() {
            let b = exact_ps(args.arg_fields[i + 1].data_type())?;
            let (p, s) = step_type(*op, acc.1, b)?;
            let right = (Operand::of(&args.args[i + 1], rows)?, b);
            let values = combine(*op, acc, right, rows, &self.raised)?;
            acc = (
                Operand::Wide(values.with_precision_and_scale(p, s)?),
                (p, s),
            );
        }
        let (Operand::Wide(values), _) = acc else {
            return exec_err!("exa_chain applies at least one operation");
        };
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

impl ScalarUDFImpl for ExactArithmeticUdf {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        // The typed scan pass declines any other operand, so one reaching here is a planner bug.
        if self.op == ExactOp::Div
            && let Some(t) = args.iter().find(|t| !matches!(exact_ps(t), Ok((_, 0))))
        {
            return plan_err!("{} divides integers only, got {t}", self.op.name());
        }
        let a = exact_ps(&args[0])?;
        let b = match args.get(1) {
            Some(t) => exact_ps(t)?,
            None => a,
        };
        let (p, s) = step_type(self.op, a, b)?;
        Ok(DataType::Decimal128(p, s))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Decimal128(p, s) = *args.return_field.data_type() else {
            return exec_err!("{} must return Decimal128", self.op.name());
        };
        let values = match self.op {
            ExactOp::Widen => as_i128(&args.args[0], args.number_rows)?,
            _ => self.combine(&args)?,
        };
        Ok(ColumnarValue::Array(Arc::new(
            values.with_precision_and_scale(p, s)?,
        )))
    }
}

/// Each side is classified once, so signed integers skip the `i128` copy wherever they can.
enum Operand {
    Scalar(i128),
    Int64(Int64Array),
    Wide(Decimal128Array),
}

impl Operand {
    fn of(value: &ColumnarValue, rows: usize) -> Result<Self> {
        Ok(match value {
            ColumnarValue::Scalar(ScalarValue::Decimal128(Some(v), ..)) => Self::Scalar(*v),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => Self::Scalar((*v).into()),
            ColumnarValue::Array(a) if a.data_type().is_signed_integer() => Self::Int64(
                cast(a, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone(),
            ),
            _ => Self::Wide(as_i128(value, rows)?),
        })
    }

    fn into_wide(self, rows: usize) -> Decimal128Array {
        match self {
            Self::Scalar(v) => Decimal128Array::from_value(v, rows),
            Self::Int64(a) => unary(&a, i128::from),
            Self::Wide(a) => a,
        }
    }
}

fn as_i128(value: &ColumnarValue, rows: usize) -> Result<Decimal128Array> {
    let array: ArrayRef = value.to_array(rows)?;
    Ok(match array.data_type() {
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().clone(),
        DataType::UInt64 => unary(array.as_primitive::<UInt64Type>(), i128::from),
        _ => unary(
            cast(&array, &DataType::Int64)?.as_primitive::<Int64Type>(),
            i128::from,
        ),
    })
}

#[cfg(test)]
#[path = "exasol_numeric_tests.rs"]
mod tests;
