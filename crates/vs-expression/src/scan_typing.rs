//! Exasol's type of a request expression, and the typed pass of every expression the scan
//! computes, which writes each node's DataFusion SQL as it types it. The pass declines a
//! conversion to or from text that Exasol formats by session settings the pushdown request does
//! not carry (#587).
use exasol_udf_sdk::error::UdfError;

use crate::datetime_format::fraction_digits;
use crate::exasol_type::{Decimal, ExasolType, MAX_DECIMAL_PRECISION, MAX_FRACTIONAL_DIGITS};
use crate::expr::{Column, CompareOp, Expr, JsonValueCall, Literal, ScalarCall};
use crate::json_value::{ScanJsonValue, returning_type};
use crate::scalar_functions::{
    AggregateFunction, ArgType, ExtractField, IntegerArg, ResultRule, ScalarFunction, Scan,
    ScanForm, ScanRewrite, TextArgs, Typing,
};
use crate::scan_sql::{self, MAX_OPERAND_COPIES, SCAN_SQL_SIZE_BUDGET};
use crate::timestamp::{TimestampLiteral, TimestampUnit};
use crate::version::ExasolVersion;
use crate::{
    DATE_TRUNC_FN, aggregate_sql, between_sql, case_sql, column_sql, compare_sql, in_list_sql,
    infix_body, is_compare_sql, is_null_literal, junction_sql, short,
};

/// The Exasol type of a `column` node, keyed however the caller binds columns.
pub trait ColumnTypeLookup {
    fn column_type(&self, column: &Column) -> Option<ExasolType>;

    /// The fractional digits of a timestamp column's source unit, which exceed its declared
    /// precision on Exasol 8. `None` takes the digits from the declared type.
    fn source_digits(&self, _column: &Column) -> Option<u8> {
        None
    }
}

/// What the typed pass knows of a node's Exasol type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Inferred {
    /// The type Exasol gives the node. Each rule that derives one is checked against a live
    /// Exasol.
    Exact(ExasolType),
    /// The kind is proven, its parameters are not.
    Kind(Kind),
    /// A NULL literal, NULL in every type.
    Null,
    Unknown,
    /// `TIMESTAMP(precision)` whose values hold at most `digits < precision` fractional digits,
    /// such as a `TO_TIMESTAMP` that Exasol 2025 types `TIMESTAMP(9)` over a format without
    /// `FF9`. The scan computes it at the unit holding `digits`, so no nanosecond range applies.
    CoarseTimestamp {
        precision: u8,
        digits: u8,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// CHAR or VARCHAR.
    Text,
    /// DECIMAL(p,0).
    Integer,
    /// DOUBLE or DECIMAL(p,s): a number not proven to be an integer.
    Number,
    /// TIMESTAMP of a precision the pass does not prove.
    Timestamp,
}

const BOOLEAN: Inferred = Inferred::Exact(ExasolType::Boolean);
const DATE: Inferred = Inferred::Exact(ExasolType::Date);
const DOUBLE: Inferred = Inferred::Exact(ExasolType::DoublePrecision);

impl Inferred {
    pub(crate) fn exact(self) -> Option<ExasolType> {
        match self {
            Self::Exact(ty) => Some(ty),
            Self::CoarseTimestamp { precision, .. } => Some(ExasolType::timestamp(precision)),
            _ => None,
        }
    }

    /// `self` with values of at most `digits` fractional digits.
    fn holding(self, digits: u8) -> Self {
        match self.timestamp_precision() {
            Some(precision) if digits < precision => Self::CoarseTimestamp { precision, digits },
            _ => self,
        }
    }

    /// The fractional digits a TIMESTAMP's values hold, which pick the unit the scan computes in.
    fn value_digits(self) -> Option<u8> {
        match self {
            Self::CoarseTimestamp { digits, .. } => Some(digits),
            other => other.timestamp_precision(),
        }
    }

    pub(crate) fn is_text(self) -> bool {
        match self {
            Self::Exact(ty) => ty.is_character(),
            other => other == Self::Kind(Kind::Text),
        }
    }

    /// NULL counts, as it does for [`Self::is_numeric`].
    fn is_integer(self) -> bool {
        match self {
            Self::Exact(ExasolType::Decimal(d)) => d.scale() == 0,
            other => matches!(other, Self::Kind(Kind::Integer) | Self::Null),
        }
    }

    pub(crate) fn is_numeric(self) -> bool {
        match self {
            Self::Exact(ty) => matches!(ty, ExasolType::Decimal(_) | ExasolType::DoublePrecision),
            other => other.is_integer() || other == Self::Kind(Kind::Number),
        }
    }

    fn is_timestamp(self) -> bool {
        self == Self::Kind(Kind::Timestamp) || self.timestamp_precision().is_some()
    }

    pub(crate) fn is_datetime(self) -> bool {
        self == DATE || self.is_timestamp()
    }

    pub(crate) fn is_boolean(self) -> bool {
        self == BOOLEAN
    }

    fn integer_precision(self) -> Option<u8> {
        match self {
            Self::Exact(ExasolType::Decimal(d)) if d.scale() == 0 => Some(d.precision()),
            _ => None,
        }
    }

    fn timestamp_precision(self) -> Option<u8> {
        match self {
            Self::Exact(ExasolType::Timestamp { precision })
            | Self::CoarseTimestamp { precision, .. } => Some(precision),
            _ => None,
        }
    }

    /// The type of a CASE, `GREATEST`, or `LEAST` over these branches, `self` first.
    fn union(self, other: Self, version: ExasolVersion) -> Self {
        let exact = match (self, other) {
            (Self::Null, ty) | (ty, Self::Null) => return ty,
            // Exasol 8, 2025, and 2026 type a DOUBLE among numbers as DOUBLE, decimal literals too.
            (DOUBLE, number) | (number, DOUBLE) if number.is_numeric() => return DOUBLE,
            (DATE, timestamp) | (timestamp, DATE) if timestamp.is_timestamp() => {
                return match version {
                    ExasolVersion::Exasol8 => self,
                    ExasolVersion::Exasol2025 => timestamp,
                    ExasolVersion::Unknown => Self::Unknown,
                };
            }
            (Self::CoarseTimestamp { .. }, _) | (_, Self::CoarseTimestamp { .. }) => {
                let declared = |ty: Self| ty.exact().map_or(ty, Self::Exact);
                let union = declared(self).union(declared(other), version);
                return match self.value_digits().max(other.value_digits()) {
                    Some(digits) => union.holding(digits),
                    None => union,
                };
            }
            (Self::Exact(a), Self::Exact(b)) => unified_type(a, b),
            _ => None,
        };
        match exact {
            Some(ty) => Self::Exact(ty),
            None if self.is_text() && other.is_text() => Self::Kind(Kind::Text),
            None if self.is_integer() && other.is_integer() => Self::Kind(Kind::Integer),
            None if self.is_numeric() && other.is_numeric() => Self::Kind(Kind::Number),
            None if self.is_timestamp() && other.is_timestamp() => Self::Kind(Kind::Timestamp),
            None => Self::Unknown,
        }
    }
}

/// Exasol's type for two branches brought to one type, where a live check proved it on every
/// version. [`Inferred::union`] types a DATE with a TIMESTAMP per version.
fn unified_type(a: ExasolType, b: ExasolType) -> Option<ExasolType> {
    match (a, b) {
        (ExasolType::Boolean, ExasolType::Boolean) | (ExasolType::Date, ExasolType::Date) => {
            Some(a)
        }
        (ExasolType::Decimal(x), ExasolType::Decimal(y)) if x.scale() == 0 && y.scale() == 0 => {
            Some(ExasolType::decimal(x.precision().max(y.precision()), 0))
        }
        (ExasolType::Timestamp { precision: p }, ExasolType::Timestamp { precision: q }) => {
            Some(ExasolType::timestamp(p.max(q)))
        }
        _ => None,
    }
}

/// Exasol rejects a constant `ADD_HOURS` or `ADD_MINUTES` count whose nanoseconds exceed 36 digits
/// before it reads a row, while the scan fails only per non-NULL row. No count above 1e10 yields a
/// result inside 0001-01-01 to 9999-12-31 in any unit (the range spans 5,258,964,960 minutes), so
/// Exasol computes such a call.
const MAX_SCAN_CONSTANT_COUNT: f64 = 1e10;

/// `DECIMAL(2+p, p)`: Exasol's type of the seconds of a `TIMESTAMP(p)` on every supported version.
pub(crate) fn seconds_type(fraction: u8) -> ExasolType {
    ExasolType::decimal(2 + fraction, fraction)
}

/// A TIMESTAMP that Exasol 2025 types with `precision` digits. Exasol 8 types every TIMESTAMP with
/// 3, so an unknown version proves only that one.
fn derived_timestamp(precision: u8, version: ExasolVersion) -> Inferred {
    let exasol_2025 = ExasolType::timestamp(precision);
    match version {
        ExasolVersion::Exasol8 => Inferred::Exact(ExasolType::BARE_TIMESTAMP),
        ExasolVersion::Exasol2025 => Inferred::Exact(exasol_2025),
        ExasolVersion::Unknown if exasol_2025 == ExasolType::BARE_TIMESTAMP => {
            Inferred::Exact(exasol_2025)
        }
        ExasolVersion::Unknown => Inferred::Kind(Kind::Timestamp),
    }
}

/// What the scan computes for a one-argument `SECOND(x)` or an `EXTRACT(SECOND FROM x)`.
#[derive(Clone, Copy)]
enum Seconds {
    /// The seconds of a `TIMESTAMP(p)` with its first p fractional digits.
    OfTimestamp { fraction: u8 },
    /// 0, which Exasol 8 types as a bare TIMESTAMP's seconds and Exasol 2025 as `DECIMAL(2,0)`.
    OfDate(ExasolVersion),
}

impl Seconds {
    /// `None` for a DATE on an unknown version.
    fn fraction(self) -> Option<u8> {
        match self {
            Self::OfTimestamp { fraction } => Some(fraction),
            Self::OfDate(ExasolVersion::Exasol8) => Some(TimestampUnit::Millisecond.digits()),
            Self::OfDate(ExasolVersion::Exasol2025) => Some(0),
            Self::OfDate(ExasolVersion::Unknown) => None,
        }
    }

    /// Without a fraction they are no integer for the text rule: their text differs by version.
    fn inferred(self) -> Inferred {
        self.fraction()
            .map_or(Inferred::Kind(Kind::Number), |fraction| {
                Inferred::Exact(seconds_type(fraction))
            })
    }

    fn sql(self, argument: &str) -> Result<String, UdfError> {
        let fraction = self.fraction().unwrap_or(0);
        match self {
            Self::OfDate(_) if fraction > 0 => {
                let timestamp = scan_sql::cast(argument, ExasolType::timestamp(fraction))?;
                scan_sql::seconds(&timestamp, fraction)
            }
            _ => scan_sql::seconds(argument, fraction),
        }
    }
}

/// The argument of a one-argument `SECOND(x)` or of an `EXTRACT(SECOND FROM x)`, and whether the
/// node is the EXTRACT. `None` for any other node, `SECOND(x, n)` included.
fn second_argument(node: &Expr) -> Option<(&Expr, bool)> {
    match node {
        Expr::Extract {
            field: ExtractField::Second,
            argument,
        } => Some((argument, true)),
        Expr::Scalar(call)
            if matches!(
                call.function.typing,
                Typing::Single(_, ScanForm::Rewrite(ScanRewrite::Second))
            ) =>
        {
            match call.arguments.as_slice() {
                [argument] => Some((argument, false)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// A node's DataFusion SQL, with Exasol's type of the node as sent.
pub(crate) type Typed = (String, Inferred);

/// A typed operand of the node the pass is at: the operand as Exasol sent it, its DataFusion SQL,
/// and Exasol's type of it.
struct Operand<'e> {
    node: &'e Expr,
    sql: String,
    ty: Inferred,
    /// The SQL is the exact DECIMAL count of nanoseconds from 1970-01-01, not the value.
    counted: bool,
    /// The operand's `+`/`-` or `*` operation without its parentheses or finiteness check, for an
    /// enclosing operation of the same precedence to continue flat.
    chain: Option<Chain>,
    /// The SQL never yields `''`: a text column or text function result read as NULL when empty,
    /// a string literal, or a value of another type converted to text.
    empty_free: bool,
}

/// A rendered `ADD`/`SUB` or `MULT` without its parentheses and check.
struct Chain {
    group: ChainGroup,
    body: String,
    /// Its SQL wraps the parenthesized body in a finiteness check.
    checked: bool,
}

/// Operators that DataFusion's precedence and left associativity chain without parentheses.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ChainGroup {
    Additive,
    Multiplicative,
}

impl ChainGroup {
    fn of(call: &ScalarCall) -> Option<Self> {
        match call.name() {
            "ADD" | "SUB" => Some(Self::Additive),
            "MULT" => Some(Self::Multiplicative),
            _ => None,
        }
    }
}

/// The DataFusion SQL of a node, its type, its chain body when it is one, and whether it never
/// yields `''`.
struct Rendered {
    sql: String,
    ty: Inferred,
    chain: Option<Chain>,
    empty_free: bool,
}

impl Operand<'_> {
    fn with_sql(self, sql: String) -> Self {
        Self { sql, ..self }
    }
}

fn types(operands: &[Operand]) -> Vec<Inferred> {
    operands.iter().map(|operand| operand.ty).collect()
}

fn sqls(operands: Vec<Operand>) -> Vec<String> {
    operands.into_iter().map(|operand| operand.sql).collect()
}

/// The bytes of scan SQL one node would assemble, charged before each operand or comparison is
/// copied in, so no rendering allocates past [`SCAN_SQL_SIZE_BUDGET`].
struct NodeSize<'e> {
    node: &'e Expr,
    bytes: std::cell::Cell<usize>,
}

impl<'e> NodeSize<'e> {
    /// The node's own text besides its operands: keywords, function names, and casts.
    const OWN_TEXT: usize = 1024;

    fn new(node: &'e Expr) -> Self {
        Self {
            node,
            bytes: std::cell::Cell::new(Self::OWN_TEXT),
        }
    }

    fn charge(&self, bytes: usize) -> Result<(), UdfError> {
        let total = self.bytes.get().saturating_add(bytes);
        self.bytes.set(total);
        within_size_budget(total, self.node)
    }

    /// An operand that a fixed-arity rendering may write up to [`MAX_OPERAND_COPIES`] times.
    fn charge_operand(&self, sql: &str) -> Result<(), UdfError> {
        self.charge(sql.len().saturating_mul(MAX_OPERAND_COPIES))
    }
}

const SIZE_BUDGET_DECLINE: &str = "passes the scan SQL size budget";

fn within_size_budget(bytes: usize, node: &Expr) -> Result<(), UdfError> {
    if bytes > SCAN_SQL_SIZE_BUDGET {
        return Err(decline(format!(
            "its scan SQL {SIZE_BUDGET_DECLINE} of {SCAN_SQL_SIZE_BUDGET} bytes: {}",
            short(node)
        )));
    }
    Ok(())
}

/// The arguments of `call`, with each argument that is itself a `CONCAT` of a `CONCAT` spliced in
/// as its own arguments: an inner level that collapses to NULL adds nothing to the outer one, so
/// `a || b || c` renders as one flat `concat` call.
fn concat_leaves(call: &ScalarCall) -> Vec<&Expr> {
    if call.name() != "CONCAT" {
        return call.arguments.iter().collect();
    }
    let mut leaves = Vec::new();
    let mut pending: Vec<&Expr> = call.arguments.iter().rev().collect();
    while let Some(argument) = pending.pop() {
        match argument {
            Expr::Scalar(inner) if inner.name() == "CONCAT" => {
                pending.extend(inner.arguments.iter().rev());
            }
            leaf => leaves.push(leaf),
        }
    }
    leaves
}

fn within_cap(typed: Typed) -> Result<Typed, UdfError> {
    scan_sql::within_nesting_cap(&typed.0)?;
    Ok(typed)
}

pub(crate) fn decline(reason: String) -> UdfError {
    UdfError::User(format!("the scan cannot compute this expression: {reason}"))
}

/// `operand` converted to text implicitly, as a LIKE operand, a `||` operand, or a string-function
/// argument.
fn to_text(operand: Operand) -> Result<Operand, UdfError> {
    let ty = operand.ty;
    let sql = if ty.is_text() || ty == Inferred::Null {
        return Ok(operand);
    } else if ty.is_integer() {
        scan_sql::integer_text(&operand.sql)
    } else if ty == BOOLEAN {
        scan_sql::boolean_text(&operand.sql)
    } else {
        return Err(decline(format!(
            "converting {} to text depends on the session's NLS settings",
            short(operand.node)
        )));
    };
    Ok(Operand {
        empty_free: true,
        ..operand.with_sql(sql)
    })
}

/// `operand` at an [`IntegerArg`] position. A non-negative integer literal is already `Int64`.
fn to_integer_argument<'e>(
    operand: Operand<'e>,
    arg: IntegerArg,
    function: &str,
) -> Result<Operand<'e>, UdfError> {
    let literal = match operand.node.as_literal() {
        Some(Literal::ExactNumeric(value)) => value.parse::<i64>().is_ok_and(|v| v >= 0),
        _ => false,
    };
    if literal {
        return Ok(operand);
    }
    let round = if operand.ty.is_integer() {
        false
    } else if operand.ty.is_numeric() {
        true
    } else {
        return Err(decline(format!(
            "{function} needs a number of known type for {}",
            short(operand.node)
        )));
    };
    let sql = scan_sql::integer_argument(round, arg.negative_is_null, &operand.sql);
    Ok(operand.with_sql(sql))
}

impl ArgType {
    fn matches(self, ty: Inferred) -> bool {
        match self {
            Self::Exact(exact) => ty == Inferred::Exact(exact),
            Self::Kind(Kind::Text) => ty.is_text(),
            Self::Kind(Kind::Integer) => ty.is_integer(),
            Self::Kind(Kind::Number) => ty.is_numeric(),
            Self::Kind(Kind::Timestamp) => ty.is_timestamp(),
            Self::IntegerUpTo(digits) => {
                ty == Inferred::Null || ty.integer_precision().is_some_and(|p| p <= digits)
            }
        }
    }
}

impl ScalarFunction {
    /// The result rule and the scan of a call over arguments of these types: of the first overload
    /// that takes them, `None` when none does.
    pub(crate) fn resolve(&self, types: &[Inferred]) -> Option<(ResultRule, Scan)> {
        match self.typing {
            Typing::Single(result, form) => Some((result, Scan::Form(form))),
            Typing::Overloads(overloads) => overloads
                .iter()
                .find(|overload| {
                    overload.args.len() == types.len()
                        && overload
                            .args
                            .iter()
                            .zip(types)
                            .all(|(a, ty)| a.matches(*ty))
                })
                .map(|overload| (overload.result, overload.scan)),
        }
    }

    /// Whether Exasol converts the argument at `position` to text.
    fn takes_text(self, position: usize) -> bool {
        match self.text_args {
            TextArgs::Never => false,
            TextArgs::All => true,
            TextArgs::First => position == 0,
            TextArgs::FirstTwo => position < 2,
            TextArgs::Pad => position == 0 || position == 2,
        }
    }

    fn integer_arg(self, position: usize) -> Option<IntegerArg> {
        self.integer_args
            .iter()
            .find(|arg| arg.position == position)
            .copied()
    }
}

impl ResultRule {
    fn result_type(self, args: &[Inferred], version: ExasolVersion) -> Inferred {
        let kind = Inferred::Kind;
        match self {
            ResultRule::Text => kind(Kind::Text),
            ResultRule::Integer => kind(Kind::Integer),
            ResultRule::FixedInteger(precision) => {
                Inferred::Exact(ExasolType::decimal(precision, 0))
            }
            ResultRule::ExactInteger(digits) => args
                .iter()
                .map(|ty| ty.integer_precision())
                .collect::<Option<Vec<u8>>>()
                .and_then(|precisions| digits.of(&precisions))
                .and_then(|precision| Decimal::new(precision, 0))
                .map_or(kind(Kind::Integer), |d| {
                    Inferred::Exact(ExasolType::Decimal(d))
                }),
            ResultRule::Number => kind(Kind::Number),
            ResultRule::Double => DOUBLE,
            ResultRule::Argument(position) => {
                args.get(position).copied().unwrap_or(Inferred::Unknown)
            }
            ResultRule::Unified => union_of(args, version),
            ResultRule::Date => DATE,
            ResultRule::Timestamp => kind(Kind::Timestamp),
            ResultRule::DerivedTimestamp(precision) => derived_timestamp(precision, version),
            ResultRule::DerivedTimestampOf(position) => {
                match args.get(position).and_then(|ty| ty.timestamp_precision()) {
                    Some(precision) => derived_timestamp(precision, version),
                    None => kind(Kind::Timestamp),
                }
            }
            ResultRule::Other => Inferred::Unknown,
        }
    }
}

/// The widest text an integer of `precision` digits converts to, sign included.
fn integer_text_width(precision: Option<u8>) -> u32 {
    u32::from(precision.unwrap_or(crate::exasol_type::MAX_DECIMAL_PRECISION)) + 1
}

/// A CAST to CHAR or VARCHAR. Text into a shorter VARCHAR or ASCII runs unchecked
/// (`docs/semantic-differences.md`); CHAR declines, because the scan does not blank-pad.
fn cast_to_text(
    source: Operand,
    target: ExasolType,
    size: u32,
    is_char: bool,
) -> Result<String, UdfError> {
    let Operand { node, sql, ty, .. } = source;
    let refuse = |why: &str| {
        Err(decline(format!(
            "CAST of {} to {target} {why}",
            short(node)
        )))
    };
    if is_char && ty != Inferred::Null {
        return refuse("blank-pads, which the scan does not reproduce");
    }
    if ty == Inferred::Null || ty.is_text() {
        Ok(sql)
    } else if ty.is_integer() {
        if integer_text_width(ty.integer_precision()) > size {
            return refuse("may not fit the integer's text");
        }
        Ok(scan_sql::integer_text(&sql))
    } else if ty == BOOLEAN {
        if size < 5 {
            return refuse("may not fit FALSE");
        }
        Ok(scan_sql::boolean_text(&sql))
    } else {
        refuse("depends on the session's NLS settings")
    }
}

/// A CAST from text to a type Exasol parses by session settings (`NLS_DATE_FORMAT`,
/// `NLS_TIMESTAMP_FORMAT`, `NLS_NUMERIC_CHARACTERS`).
fn cast_from_text(source: &Expr, ty: Inferred, target: ExasolType) -> Result<(), UdfError> {
    let session_parsed = match target {
        ExasolType::Date
        | ExasolType::Timestamp { .. }
        | ExasolType::TimestampWithLocalTimeZone { .. }
        | ExasolType::DoublePrecision => true,
        ExasolType::Decimal(d) => d.scale() > 0,
        _ => false,
    };
    if session_parsed && ty.is_text() {
        return Err(decline(format!(
            "CAST of text {} to {target} parses by the session's NLS settings",
            short(source)
        )));
    }
    Ok(())
}

/// What the typed pass reads besides the tree: the request's column types and the Exasol version.
/// Every entry to the pass goes through it, so no caller types with one and not the other.
#[derive(Clone, Copy)]
pub struct ScanTyping<'a> {
    columns: &'a dyn ColumnTypeLookup,
    version: ExasolVersion,
    /// The node being typed renders a date result of more than 6 fractional digits as its exact
    /// DECIMAL count of nanoseconds, which a comparison takes. Its children never do.
    counts: bool,
}

impl<'a> ScanTyping<'a> {
    pub fn new(columns: &'a dyn ColumnTypeLookup, version: ExasolVersion) -> Self {
        Self {
            columns,
            version,
            counts: false,
        }
    }

    /// Whether `node` is a date addition or a `TO_TIMESTAMP` whose result holds more than 6
    /// fractional digits, which an Arrow nanosecond timestamp holds only from 1677 to 2262.
    fn nanosecond_result(self, node: &Expr) -> bool {
        let Expr::Scalar(call) = node else {
            return false;
        };
        let types: Vec<Inferred> = call
            .arguments
            .iter()
            .map(|argument| self.infer_type(argument))
            .collect();
        let computes_a_date = matches!(
            resolve(call, &types),
            Some((
                _,
                Scan::Form(
                    ScanForm::DateAddition(_)
                        | ScanForm::DayCount { .. }
                        | ScanForm::Rewrite(ScanRewrite::ToTimestamp)
                )
            ))
        );
        computes_a_date
            && self
                .scalar_type(call, &types)
                .value_digits()
                .is_some_and(|digits| digits > TimestampUnit::Microsecond.digits())
    }

    /// The type Exasol gives `node`, where the typed pass proves it. `None` leaves the type to Exasol.
    pub fn exact_type(self, node: &Expr) -> Option<ExasolType> {
        self.infer_type(node).exact()
    }

    /// An operand of a top-level `AND`, rendered alone only where it renders inside the `AND`,
    /// which refuses a text operand that Exasol rejects and DataFusion cannot combine.
    fn render_conjunct(self, conjunct: &Expr) -> Result<String, UdfError> {
        refuse_implicit_text(conjunct, &[self.infer_type(conjunct)])?;
        self.render_filter_root(conjunct)
    }

    /// Each conjunct of a filter rendered on its own, `None` where the scan declines it. The
    /// whole result is `None` when a conjunct passes the size budget or the rendered ones would
    /// once joined by `AND`: the filter then runs whole in Exasol, so a conjunct such as a
    /// division stays beside the conjunct that guards it.
    pub fn render_conjuncts(self, conjuncts: &[Expr]) -> Option<Vec<Option<String>>> {
        let mut bytes = 0usize;
        let mut rendered = Vec::with_capacity(conjuncts.len());
        for conjunct in conjuncts {
            match self.render_conjunct(conjunct) {
                Ok(sql) => {
                    // Joining adds at most one ` AND ` and one pair of grouping parentheses per
                    // conjunct, since the groups are fewer than the conjuncts.
                    bytes = bytes.saturating_add(sql.len() + " AND ".len() + 2);
                    if bytes > SCAN_SQL_SIZE_BUDGET {
                        return None;
                    }
                    rendered.push(Some(sql));
                }
                Err(error) if error.to_string().contains(SIZE_BUDGET_DECLINE) => return None,
                Err(_) => rendered.push(None),
            }
        }
        Some(rendered)
    }

    /// Exasol's type of `node`, whether or not the scan computes it.
    pub(crate) fn infer_type(self, node: &Expr) -> Inferred {
        if let Some((argument, extract)) = second_argument(node) {
            return self
                .seconds(self.infer_type(argument), extract)
                .map_or(Inferred::Unknown, Seconds::inferred);
        }
        let types = |nodes: &[Expr]| -> Vec<Inferred> {
            nodes.iter().map(|node| self.infer_type(node)).collect()
        };
        match node {
            Expr::Column(column) => self.column_type(column),
            Expr::Literal(literal) => self.literal_type(literal),
            Expr::Compare { .. }
            | Expr::And(_)
            | Expr::Or(_)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::Like { .. } => BOOLEAN,
            Expr::Extract { field, .. } => self.extract_type(*field),
            Expr::Case(case) => union_of(&types(&case.results), self.version),
            Expr::JsonValue(call) => Inferred::Exact(returning_type(call)),
            Expr::Cast { target, argument } => cast_type(*target, self.infer_type(argument)),
            Expr::Scalar(call) => self.scalar_type(call, &types(&call.arguments)),
            Expr::Aggregate(call) => aggregate_type(call.function, &types(&call.arguments)),
        }
    }

    /// The DataFusion SQL of `node` and its type, post-order. Text passes only where Exasol takes
    /// text; elsewhere Exasol converts it by the session's NLS settings.
    pub(crate) fn type_scan_tree(self, node: &Expr) -> Result<Typed, UdfError> {
        within_cap(refuse_nanosecond_overflow(
            node,
            self.type_at(node, Position::Value)?,
        )?)
    }

    /// [`Self::type_scan_tree`] for the root of a filter or of a join condition.
    pub(crate) fn type_scan_filter(self, node: &Expr) -> Result<Typed, UdfError> {
        within_cap(refuse_nanosecond_overflow(
            node,
            self.type_at(node, Position::Filter)?,
        )?)
    }

    /// Types the children of `node`, declines what the scan cannot compute as Exasol does, and
    /// writes the node for DataFusion.
    fn type_at(self, node: &Expr, position: Position) -> Result<Typed, UdfError> {
        let rendered = self.render_at(node, position)?;
        Ok((rendered.sql, rendered.ty))
    }

    /// [`Self::type_at`] with the node's chain body.
    fn render_at<'e>(self, node: &'e Expr, position: Position) -> Result<Rendered, UdfError> {
        let bare = self.bare_form(node, position);
        // A bare form reads the null-like values of its columns as NULL itself.
        let wraps_columns = bare.is_none();
        let children = Self {
            counts: false,
            ..self
        };
        let size = NodeSize::new(node);
        let operand = |child: &'e Expr| -> Result<Operand<'e>, UdfError> {
            let rendered = children.render_at(child, Position::Value)?;
            let (sql, ty) = (rendered.sql, rendered.ty);
            let wrapped_text_column =
                wraps_columns && matches!(child, Expr::Column(_)) && ty.is_text();
            let sql = if wraps_columns {
                null_like_as_null(child, sql, ty)
            } else {
                sql
            };
            size.charge_operand(&sql)?;
            Ok(Operand {
                node: child,
                sql,
                ty,
                counted: false,
                chain: rendered.chain,
                empty_free: rendered.empty_free || wrapped_text_column,
            })
        };
        let operands = |children: &'e [Expr]| -> Result<Vec<Operand<'e>>, UdfError> {
            children.iter().map(&operand).collect()
        };
        // A comparison takes a nanosecond date result as its count, which spans Exasol's range.
        let compared = |child: &'e Expr| -> Result<Operand<'e>, UdfError> {
            if !self.nanosecond_result(child) {
                return operand(child);
            }
            let counting = Self {
                counts: true,
                ..self
            };
            let (sql, ty) = counting.type_at(child, Position::Value)?;
            size.charge_operand(&sql)?;
            Ok(Operand {
                node: child,
                sql,
                ty,
                counted: true,
                chain: None,
                empty_free: false,
            })
        };
        let compared_all = |children: &'e [Expr]| -> Result<Vec<Operand<'e>>, UdfError> {
            children.iter().map(&compared).collect()
        };
        if let Some((argument, extract)) = second_argument(node) {
            let argument = operand(argument)?;
            let Some(seconds) = self.seconds(argument.ty, extract) else {
                return Err(decline(format!(
                    "SECOND needs an argument of the exact type TIMESTAMP(p), or DATE outside EXTRACT: {}",
                    short(node)
                )));
            };
            return Ok(Rendered {
                sql: seconds.sql(&argument.sql)?,
                ty: seconds.inferred(),
                chain: None,
                empty_free: false,
            });
        }
        let mut chain = None;
        let mut empty_free = false;
        let (sql, ty) = match node {
            Expr::Column(column) => (column_sql(column), self.column_type(column)),
            Expr::Literal(literal) => {
                // Exasol sends `''` as `literal_null`, so no string literal is empty.
                empty_free = true;
                (scan_sql::literal(literal)?, self.literal_type(literal))
            }
            Expr::And(items) => (
                self.junction(node, items, position, " AND ", "TRUE", &size)?,
                BOOLEAN,
            ),
            Expr::Or(items) => (
                self.junction(node, items, position, " OR ", "FALSE", &size)?,
                BOOLEAN,
            ),
            Expr::Not(inner) => {
                let inner = operand(inner)?;
                refuse_implicit_text(node, &[inner.ty])?;
                (format!("(NOT {})", inner.sql), BOOLEAN)
            }
            Expr::IsNull(inner) => (format!("({} IS NULL)", operand(inner)?.sql), BOOLEAN),
            Expr::IsNotNull(inner) => (format!("({} IS NOT NULL)", operand(inner)?.sql), BOOLEAN),
            Expr::Compare { op, left, right } => {
                let (left, right) = (compared(left)?, compared(right)?);
                let comparison = Comparison::of(node, &left, std::slice::from_ref(&right))?;
                let (left, right) = (comparison.coerce(left)?, comparison.coerce(right)?);
                (self.compared(*op, &left, &right)?, BOOLEAN)
            }
            Expr::Between {
                expression,
                low,
                high,
            } => {
                let expression = compared(expression)?;
                let bounds = [compared(low)?, compared(high)?];
                let comparison = Comparison::of(node, &expression, &bounds)?;
                let [low, high] = bounds;
                let (low, high) = (comparison.coerce(low)?, comparison.coerce(high)?);
                let expression = comparison.coerce(expression)?;
                let pairs = [
                    (CompareOp::GreaterEqual, &low),
                    (CompareOp::LessEqual, &high),
                ];
                let sql = match self.compared_each(&expression, &pairs, &size)? {
                    Some(bounds) => junction_sql(bounds, " AND ", "TRUE"),
                    None => between_sql(&expression.sql, &low.sql, &high.sql),
                };
                (sql, BOOLEAN)
            }
            Expr::InList { expression, values } => {
                let values = compared_all(values)?;
                let expression = compared(expression)?;
                let comparison = Comparison::of(node, &expression, &values)?;
                // A multi-value IN over a BOOLEAN converts its numbers to BOOLEAN instead, and
                // fails on any but 0 and 1.
                if comparison.booleans_as_numbers && expression.ty == BOOLEAN {
                    return Err(decline(format!(
                        "an IN list converts its numbers to the BOOLEAN it tests: {}",
                        short(node)
                    )));
                }
                let values = comparison.coerce_all(values)?;
                let expression = comparison.coerce(expression)?;
                let pairs: Vec<_> = values.iter().map(|v| (CompareOp::Equal, v)).collect();
                let sql = match self.compared_each(&expression, &pairs, &size)? {
                    Some(equalities) => junction_sql(equalities, " OR ", "FALSE"),
                    None => {
                        let values: Vec<String> = values
                            .iter()
                            .filter(|value| !is_null_literal(value.node))
                            .map(|value| value.sql.clone())
                            .collect();
                        in_list_sql(&expression.sql, &values)
                    }
                };
                (sql, BOOLEAN)
            }
            Expr::Like {
                expression,
                pattern: pattern_node,
                escape,
            } => {
                let (expression, pattern) = (operand(expression)?, operand(pattern_node)?);
                let (expression, pattern) = (to_text(expression)?, to_text(pattern)?);
                let like = scan_sql::like(
                    &expression.sql,
                    &pattern.sql,
                    pattern_node,
                    escape.as_deref(),
                )?;
                (like, BOOLEAN)
            }
            Expr::Extract { field, argument } => {
                let argument = operand(argument)?;
                refuse_implicit_text(node, &[argument.ty])?;
                (
                    scan_sql::extract(*field, &argument.sql),
                    self.extract_type(*field),
                )
            }
            Expr::Case(case) => {
                let whens = operands(&case.whens)?;
                let results = operands(&case.results)?;
                let basis = case.basis.as_deref().map(&operand).transpose()?;
                let result_types = types(&results);
                let ty = union_of(&result_types, self.version);
                let (basis, whens) = match basis {
                    // A simple CASE compares its basis with each WHEN value.
                    Some(basis) => {
                        let comparison = Comparison::of(node, &basis, &whens)?;
                        let whens = comparison.coerce_all(whens)?;
                        let basis = comparison.coerce(basis)?;
                        let pairs: Vec<_> = whens.iter().map(|w| (CompareOp::Equal, w)).collect();
                        // Units that meet only through the unit rule turn it into a searched CASE.
                        match self.compared_each(&basis, &pairs, &size)? {
                            Some(conditions) => (None, conditions),
                            None => (
                                Some(without_negative_zero(basis.sql, basis.ty)),
                                whens
                                    .into_iter()
                                    .map(|when| without_negative_zero(when.sql, when.ty))
                                    .collect(),
                            ),
                        }
                    }
                    None => {
                        refuse_implicit_text(node, &types(&whens))?;
                        (None, sqls(whens))
                    }
                };
                let results =
                    unify_branches(node, &case.results, sqls(results), &result_types, ty)?;
                (case_sql(basis.as_deref(), &whens, &results), ty)
            }
            Expr::JsonValue(call) => {
                let document = operand(&call.document)?;
                operand(&call.path)?;
                let scan_call = scan_json_value(node, call, document.ty)?;
                (
                    scan_sql::json_value(&scan_call, &document.sql),
                    Inferred::Exact(returning_type(call)),
                )
            }
            Expr::Cast { target, argument } => {
                let argument = operand(argument)?;
                empty_free = argument.empty_free || !argument.ty.is_text();
                let ty = cast_type(*target, argument.ty);
                (scan_cast(*target, argument)?, ty)
            }
            Expr::Scalar(call) => {
                let arguments = concat_leaves(call)
                    .into_iter()
                    .map(&operand)
                    .collect::<Result<Vec<_>, _>>()?;
                let resolved = resolve(call, &types(&arguments));
                let ty = self.resolved_type(call, &types(&arguments), resolved);
                // Exasol 8 declares a nanosecond column TIMESTAMP(3), but the scan reads nanoseconds.
                let source_digits = call
                    .arguments
                    .get(1)
                    .and_then(Expr::as_column)
                    .and_then(|column| self.columns.source_digits(column));
                let scalar = scan_scalar(
                    node,
                    call,
                    resolved,
                    arguments,
                    ty,
                    source_digits,
                    self.counts,
                )?;
                chain = scalar.chain;
                empty_free = scalar.empty_free;
                (scalar.sql, ty)
            }
            Expr::Aggregate(call) => {
                let arguments = operands(&call.arguments)?;
                let types = types(&arguments);
                check_aggregate(node, call.function, &types)?;
                (
                    aggregate_sql(call, &sqls(arguments)),
                    aggregate_type(call.function, &types),
                )
            }
        };
        let sql = match bare {
            Some(bare) => {
                chain = None;
                empty_free = false;
                bare.apply(sql)
            }
            None => sql,
        };
        within_size_budget(sql.len(), node)?;
        Ok(Rendered {
            sql,
            ty,
            chain,
            empty_free,
        })
    }

    /// How the unit rule places `operand` where it meets another DATE or TIMESTAMP. `None` for an
    /// operand of any other type.
    fn temporal<'e>(self, operand: &Operand<'e>) -> Option<Temporal<'e>> {
        if operand.ty == DATE {
            return Some(Temporal::Date);
        }
        if let Some(Literal::Timestamp(value)) = operand.node.as_literal() {
            let literal = TimestampLiteral(value);
            let spelled = literal.type_precision() <= usize::from(MAX_FRACTIONAL_DIGITS);
            return Some(match spelled {
                true => Temporal::Literal(literal),
                false => Temporal::Unplaced,
            });
        }
        if operand.ty == Inferred::Kind(Kind::Timestamp) {
            return Some(Temporal::Unplaced);
        }
        let source = operand
            .node
            .as_column()
            .and_then(|column| self.columns.source_digits(column));
        source
            .or(operand.ty.value_digits())
            .map(|digits| Temporal::Timestamp { digits })
    }

    /// The unit rule for `left <op> right`: a column of fewer digits floors a finer literal,
    /// operands without nanoseconds meet at the finer unit, and a nanosecond operand meets a
    /// coarser one as exact counts of nanoseconds, because a coarser value outside 1677 to 2262
    /// has no nanosecond form.
    fn compared(self, op: CompareOp, left: &Operand, right: &Operand) -> Result<String, UdfError> {
        if left.counted || right.counted {
            return Ok(compare_sql(
                op,
                &self.count_of(left)?,
                &self.count_of(right)?,
            ));
        }
        let plain = || compare_sql(op, &left.sql, &right.sql);
        let (Some(a), Some(b)) = (self.temporal(left), self.temporal(right)) else {
            return Ok(plain());
        };
        match (a, b) {
            (Temporal::Timestamp { digits }, Temporal::Literal(literal))
                if literal.floor(digits).is_some() =>
            {
                return Ok(floored_comparison(op, &left.sql, right, digits));
            }
            (Temporal::Literal(literal), Temporal::Timestamp { digits })
                if literal.floor(digits).is_some() =>
            {
                return Ok(floored_comparison(op.mirrored(), &right.sql, left, digits));
            }
            _ => {}
        }
        // A literal stays a literal so a column can floor it, but on a version of unknown
        // precision its own type is partial, so outside a floor it declines.
        let unplaced = [(a, left), (b, right)]
            .into_iter()
            .any(|(temporal, operand)| {
                matches!(temporal, Temporal::Unplaced)
                    || operand.ty == Inferred::Kind(Kind::Timestamp)
                    || matches!(temporal, Temporal::Literal(literal) if !literal.is_representable())
            });
        if unplaced {
            return Err(decline(format!(
                "a DATE or TIMESTAMP operand whose unit the scan cannot place, or a literal with more than 6 fractional digits outside 1677-09-21 to 2262-04-11: {}",
                short(left.node)
            )));
        }
        match (a.is_nanosecond(), b.is_nanosecond()) {
            (true, true) => Ok(plain()),
            (false, false) => {
                let target = TimestampUnit::holding(a.digits().max(b.digits()));
                let at_target = |temporal: Temporal, operand: &Operand| match temporal {
                    Temporal::Date => {
                        scan_sql::cast(&operand.sql, ExasolType::timestamp(target.digits()))
                    }
                    Temporal::Timestamp { digits } if TimestampUnit::holding(digits) != target => {
                        scan_sql::cast(&operand.sql, ExasolType::timestamp(target.digits()))
                    }
                    _ => Ok(operand.sql.clone()),
                };
                if matches!((a, b), (Temporal::Date, Temporal::Date)) {
                    return Ok(plain());
                }
                Ok(compare_sql(op, &at_target(a, left)?, &at_target(b, right)?))
            }
            (left_nanos, _) => {
                let (coarser, timestamp) = if left_nanos { (b, a) } else { (a, b) };
                // A literal inside the range compares with nanosecond values directly, so
                // statistics still prune.
                if let (Temporal::Literal(literal), Temporal::Timestamp { .. }) =
                    (coarser, timestamp)
                    && literal.in_nanosecond_range()
                {
                    let nanos =
                        scan_sql::timestamp_literal_in(literal.0, TimestampUnit::Nanosecond);
                    return Ok(match left_nanos {
                        true => compare_sql(op, &left.sql, &nanos),
                        false => compare_sql(op, &nanos, &right.sql),
                    });
                }
                Ok(compare_sql(
                    op,
                    &nanosecond_count(a, left)?,
                    &nanosecond_count(b, right)?,
                ))
            }
        }
    }

    /// The exact DECIMAL count of nanoseconds from 1970-01-01 of `operand`, which meets a counted
    /// date result.
    fn count_of(self, operand: &Operand) -> Result<String, UdfError> {
        if operand.counted || is_null_literal(operand.node) {
            return Ok(operand.sql.clone());
        }
        match self.temporal(operand) {
            Some(Temporal::Literal(literal)) if !literal.is_representable() => {}
            Some(
                temporal @ (Temporal::Date | Temporal::Timestamp { .. } | Temporal::Literal(_)),
            ) => {
                return nanosecond_count(temporal, operand);
            }
            _ => {}
        }
        Err(decline(format!(
            "a date result with more than 6 fractional digits compared with an operand the scan cannot count in nanoseconds: {}",
            short(operand.node)
        )))
    }

    /// [`Self::compared`] for `subject` against each operand of `pairs`, or `None` when every
    /// comparison renders as written, so the caller keeps its own compact form.
    /// Each written comparison repeats `subject`, so each is charged to `size` before it is kept.
    fn compared_each(
        self,
        subject: &Operand,
        pairs: &[(CompareOp, &Operand)],
        size: &NodeSize,
    ) -> Result<Option<Vec<String>>, UdfError> {
        let mut as_written = true;
        for (op, other) in pairs {
            let sql = self.compared(*op, subject, other)?;
            if !is_compare_sql(&sql, *op, &subject.sql, &other.sql) {
                as_written = false;
                break;
            }
        }
        if as_written {
            return Ok(None);
        }
        pairs
            .iter()
            .map(|(op, other)| {
                size.charge(subject.sql.len() + other.sql.len() + NodeSize::OWN_TEXT)?;
                self.compared(*op, subject, other)
            })
            .collect::<Result<_, _>>()
            .map(Some)
    }

    /// The `AND` or `OR` of `items`, which sit at its position.
    fn junction(
        self,
        node: &Expr,
        items: &[Expr],
        position: Position,
        op: &str,
        empty: &str,
        size: &NodeSize,
    ) -> Result<String, UdfError> {
        let typed: Vec<Typed> = items
            .iter()
            .map(|item| {
                let typed = self.type_at(item, position)?;
                size.charge(typed.0.len() + op.len())?;
                Ok(typed)
            })
            .collect::<Result<_, UdfError>>()?;
        let (items, types): (Vec<String>, Vec<Inferred>) = typed.into_iter().unzip();
        refuse_implicit_text(node, &types)?;
        Ok(junction_sql(items, op, empty))
    }

    fn column_type(self, column: &Column) -> Inferred {
        self.columns
            .column_type(column)
            .map_or(Inferred::Unknown, Inferred::Exact)
    }

    fn literal_type(self, literal: &Literal) -> Inferred {
        match literal {
            Literal::Null => Inferred::Null,
            Literal::Bool(_) => BOOLEAN,
            Literal::String(_) => Inferred::Kind(Kind::Text),
            Literal::Double(_) => DOUBLE,
            Literal::ExactNumeric(value) => exact_numeric_type(value),
            Literal::Date(_) => DATE,
            Literal::Timestamp(value) => timestamp_literal_type(value, self.version),
            Literal::TimestampUtc(_)
            | Literal::LocalTimeZoneTimestamp(_)
            | Literal::Binary { .. } => Inferred::Unknown,
        }
    }

    /// Exasol's type of an `EXTRACT` of any field but SECOND.
    fn extract_type(self, field: ExtractField) -> Inferred {
        field.result().result_type(&[], self.version)
    }

    /// Exasol's type of a scalar call over arguments of these types, a one-argument `SECOND` aside.
    fn scalar_type(self, call: &ScalarCall, arguments: &[Inferred]) -> Inferred {
        self.resolved_type(call, arguments, resolve(call, arguments))
    }

    /// [`Self::scalar_type`] of a call already resolved to `resolved`.
    fn resolved_type(
        self,
        call: &ScalarCall,
        arguments: &[Inferred],
        resolved: Option<(ResultRule, Scan)>,
    ) -> Inferred {
        let Some((result, scan)) = resolved else {
            return Inferred::Unknown;
        };
        let ty = result.result_type(arguments, self.version);
        let truncates_nanoseconds = scan == Scan::Form(ScanForm::DateTrunc)
            && arguments
                .get(1)
                .and_then(|source| source.value_digits())
                .is_some_and(|digits| digits > TimestampUnit::Microsecond.digits());
        match format_digits(call, scan) {
            Some(digits) => ty.holding(digits),
            None if truncates_nanoseconds => ty.holding(TimestampUnit::Microsecond.digits()),
            None => ty,
        }
    }

    /// What the scan computes for the seconds of an argument of this type. `None` for an argument
    /// the scan cannot take. Exasol itself fails `EXTRACT(SECOND)` of a DATE.
    fn seconds(self, argument: Inferred, extract: bool) -> Option<Seconds> {
        if argument == DATE && !extract {
            return Some(Seconds::OfDate(self.version));
        }
        argument
            .timestamp_precision()
            .filter(|fraction| *fraction <= MAX_FRACTIONAL_DIGITS)
            .map(|fraction| Seconds::OfTimestamp { fraction })
    }

    /// The form of `node` that keeps its string and DOUBLE columns bare, so statistics still prune
    /// it.
    fn bare_form(self, node: &Expr, position: Position) -> Option<BareForm> {
        let bare_column = |operand: &Expr| {
            let column = operand.as_column()?;
            let null_like = NullLike::of(self.column_type(column))?;
            Some((null_like, column_sql(column)))
        };
        match node {
            Expr::IsNull(subject) => {
                return bare_column(subject)
                    .map(|(kind, column)| BareForm::OrNullLike(kind.test(&column)));
            }
            Expr::IsNotNull(subject) => {
                return bare_column(subject)
                    .map(|(kind, column)| BareForm::Guarded(kind.excluded(&column)));
            }
            _ if position == Position::Value => return None,
            _ => {}
        }
        match node {
            Expr::InList { expression, values } => {
                let (kind, column) = bare_column(expression)?;
                values
                    .iter()
                    .all(|value| kind.admits(value))
                    .then(|| kind.form(CompareOp::Equal, &column))
            }
            Expr::Between {
                expression,
                low,
                high,
            } => {
                let (kind, column) = bare_column(expression)?;
                let guarded = kind.may_satisfy(CompareOp::GreaterEqual)
                    && kind.may_satisfy(CompareOp::LessEqual);
                (kind.admits(low) && kind.admits(high)).then(|| match guarded {
                    true => BareForm::Guarded(kind.excluded(&column)),
                    false => BareForm::Unguarded,
                })
            }
            // Only a string literal is admitted for a string column, so a DOUBLE never matches.
            Expr::Like {
                expression,
                pattern,
                ..
            } => {
                let (kind, column) = bare_column(expression)?;
                kind.admits(pattern)
                    .then(|| BareForm::Guarded(kind.excluded(&column)))
            }
            Expr::Compare { op, left, right } => {
                let ((kind, column), op) = match (bare_column(left), bare_column(right)) {
                    (Some((kind, column)), _) if kind.admits(right) => ((kind, column), *op),
                    (_, Some((kind, column))) if kind.admits(left) => {
                        ((kind, column), op.mirrored())
                    }
                    // Equal columns both hold the null-like value or neither, so one guard covers
                    // both.
                    (Some((kind, column)), Some((other, _)))
                        if *op == CompareOp::Equal && kind == other =>
                    {
                        return Some(BareForm::Guarded(kind.excluded(&column)));
                    }
                    _ => return None,
                };
                Some(kind.form(op, &column))
            }
            _ => None,
        }
    }
}

/// Where a node sits. Under the root of a filter or of a join condition, reached through `AND` and
/// `OR` only, a FALSE result drops a row exactly as a NULL one does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Filter,
    Value,
}

/// The SQL of operand `node` with a column's null-like value read as NULL.
pub(crate) fn null_like_as_null(node: &Expr, sql: String, ty: Inferred) -> String {
    match NullLike::of(ty) {
        Some(kind) if matches!(node, Expr::Column(_)) => kind.as_null(&sql),
        _ => sql,
    }
}

/// A stored value that DataFusion keeps but Exasol reads as NULL: Exasol has no empty string, and
/// its DOUBLE has no NaN.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NullLike {
    EmptyString,
    NaN,
}

impl NullLike {
    fn of(ty: Inferred) -> Option<Self> {
        if ty.is_text() {
            Some(Self::EmptyString)
        } else if ty == DOUBLE {
            Some(Self::NaN)
        } else {
            None
        }
    }

    fn as_null(self, column: &str) -> String {
        match self {
            Self::EmptyString => scan_sql::empty_as_null(column),
            Self::NaN => scan_sql::nan_as_null(column),
        }
    }

    /// TRUE exactly when `column` holds the null-like value, NULL for NULL.
    fn test(self, column: &str) -> String {
        match self {
            Self::EmptyString => compare_sql(CompareOp::Equal, column, "''"),
            Self::NaN => format!("isnan({column})"),
        }
    }

    /// TRUE exactly when `column` holds another value, NULL for NULL.
    fn excluded(self, column: &str) -> String {
        match self {
            Self::EmptyString => compare_sql(CompareOp::NotEqual, column, "''"),
            Self::NaN => format!("(NOT isnan({column}))"),
        }
    }

    /// Whether a literal compares with a column of this kind without a conversion.
    fn admits(self, operand: &Expr) -> bool {
        matches!(
            (self, operand.as_literal()),
            (_, Some(Literal::Null))
                | (Self::EmptyString, Some(Literal::String(_)))
                | (
                    Self::NaN,
                    Some(Literal::Double(_) | Literal::ExactNumeric(_))
                )
        )
    }

    /// Whether the scan can return `column <op> literal` TRUE for the null-like value. The empty
    /// string sorts below every string. Any comparison passes a NaN: DataFusion skips the row check
    /// of a row group whose statistics prove every row matches, and Parquet statistics leave NaN out.
    fn may_satisfy(self, op: CompareOp) -> bool {
        match (self, op) {
            (Self::NaN, _) => true,
            (Self::EmptyString, CompareOp::NotEqual | CompareOp::Less | CompareOp::LessEqual) => {
                true
            }
            (Self::EmptyString, _) => false,
        }
    }

    /// The bare form of `column <op> literal`.
    fn form(self, op: CompareOp, column: &str) -> BareForm {
        match self.may_satisfy(op) {
            true => BareForm::Guarded(self.excluded(column)),
            false => BareForm::Unguarded,
        }
    }
}

/// A predicate over bare string or DOUBLE columns that reads a null-like value as NULL without
/// wrapping the column, which statistics pruning could not read through.
enum BareForm {
    /// A string predicate that is never TRUE for the empty string. No DOUBLE predicate is.
    Unguarded,
    /// A predicate that could be TRUE for a null-like value, with the SQL that excludes it.
    Guarded(String),
    /// `IS NULL`, with the SQL that also holds for a null-like value.
    OrNullLike(String),
}

impl BareForm {
    fn apply(self, sql: String) -> String {
        match self {
            Self::Unguarded => sql,
            Self::Guarded(guard) => junction_sql(vec![sql, guard], " AND ", "TRUE"),
            Self::OrNullLike(test) => junction_sql(vec![sql, test], " OR ", "FALSE"),
        }
    }
}

/// The `n` of a `TO_TIMESTAMP` format's `FFn`, or 0, when the format is a literal it translates.
fn format_digits(call: &ScalarCall, scan: Scan) -> Option<u8> {
    if scan != Scan::Form(ScanForm::Rewrite(ScanRewrite::ToTimestamp)) {
        return None;
    }
    call.arguments
        .get(1)?
        .as_string_literal()
        .and_then(fraction_digits)
}

/// An exact numeric literal is a DECIMAL(digits,0) or fractional. Exasol sends an integer beyond
/// 36 digits as `literal_double`.
fn exact_numeric_type(value: &str) -> Inferred {
    integer_digits(value)
        .and_then(|digits| Decimal::new(digits, 0))
        .map_or(Inferred::Kind(Kind::Number), |d| {
            Inferred::Exact(ExasolType::Decimal(d))
        })
}

/// Exasol types a literal by every digit it spells, but its value holds only its significant
/// ones, so `.500000000` near 9999-12-31 computes in a unit that reaches that far.
fn timestamp_literal_type(value: &str, version: ExasolVersion) -> Inferred {
    let literal = TimestampLiteral(value);
    match u8::try_from(literal.type_precision()) {
        Ok(p) if p <= TimestampUnit::Nanosecond.digits() => {
            let digits = u8::try_from(literal.significant_digits()).unwrap_or(p);
            derived_timestamp(p, version).holding(digits)
        }
        _ => Inferred::Kind(Kind::Timestamp),
    }
}

/// `arguments` with each one replaced by `convert`'s answer for its position.
fn convert_arguments<'e>(
    arguments: Vec<Operand<'e>>,
    convert: impl Fn(usize, Operand<'e>) -> Result<Operand<'e>, UdfError>,
) -> Result<Vec<Operand<'e>>, UdfError> {
    arguments
        .into_iter()
        .enumerate()
        .map(|(i, argument)| convert(i, argument))
        .collect()
}

/// The scalar call `node` over its typed `arguments`, each converted as Exasol converts it. `ty` is
/// the call's type.
/// `source_digits` are the source digits of the second argument, when it is a column.
fn scan_scalar(
    node: &Expr,
    call: &ScalarCall,
    resolved: Option<(ResultRule, Scan)>,
    arguments: Vec<Operand>,
    ty: Inferred,
    source_digits: Option<u8>,
    counts: bool,
) -> Result<ScalarSql, UdfError> {
    let function = call.function;
    let types = types(&arguments);
    let (result, form) = match resolved {
        Some((result, Scan::Form(form))) => (result, form),
        Some((_, Scan::Exasol(reason))) => {
            return Err(decline(format!("{reason}: {}", short(node))));
        }
        None => {
            return Err(decline(format!(
                "{} takes no arguments of these types in the scan: {}",
                function.name,
                short(node)
            )));
        }
    };
    let checks_finite = may_compute_non_finite(function, form, &types);
    let group = ChainGroup::of(call).filter(|_| matches!(form, ScanForm::Infix(_)) && !counts);
    let continues_left = group.is_some_and(|group| {
        arguments
            .first()
            .is_some_and(|left| continues_chain(left, group, checks_finite))
    });
    let arguments = convert_arguments(arguments, |i, mut argument| {
        if i == 0 && continues_left {
            let chain = argument
                .chain
                .take()
                .expect("a continued operand is a chain");
            Ok(argument.with_sql(chain.body))
        } else if function.takes_text(i) {
            to_text(argument)
        } else if let Some(arg) = function.integer_arg(i) {
            to_integer_argument(argument, arg, function.name)
        } else if function.parameters.contains(&i) {
            Ok(argument)
        } else {
            at_exasol_type(argument)
        }
    })?;
    let first_empty_free = arguments.first().is_some_and(|first| first.empty_free);
    let mut arguments = sqls(arguments);
    if result == ResultRule::Unified {
        let mut arguments = unify_branches(node, &call.arguments, arguments, &types, ty)?;
        if form == ScanForm::Rewrite(ScanRewrite::NullIf) {
            arguments = arguments
                .into_iter()
                .map(|argument| without_negative_zero(argument, ty))
                .collect();
        }
        return scan_sql::scalar(call, form, &arguments).map(ScalarSql::plain);
    }
    if let ScanForm::Rewrite(ScanRewrite::EpochDifference { unit_seconds }) = form {
        return time_difference(node, unit_seconds, &call.arguments, arguments, &types)
            .map(ScalarSql::plain);
    }
    if !matches!(form, ScanForm::DayCount { .. } | ScanForm::DateAddition(_)) {
        let converted: Vec<Inferred> = types
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                !function.takes_text(*i)
                    && function.integer_arg(*i).is_none()
                    && !function.parameters.contains(i)
            })
            .map(|(_, ty)| *ty)
            .collect();
        refuse_implicit_text(node, &converted)?;
    }
    match form {
        ScanForm::DateTrunc => {
            return date_trunc(node, call, &arguments, &types, source_digits).map(ScalarSql::plain);
        }
        ScanForm::DayCount { date, subtracts } => {
            let count = 1 - date;
            arguments = date_addition(
                node,
                call.arguments.get(count),
                vec![arguments[date].clone(), arguments[count].clone()],
                &[types[date], types[count]],
                counts,
            )?;
            if subtracts {
                // DataFusion negates no unsigned integer, which a Parquet column can hold.
                arguments[1] = format!("(0 - ({}))", arguments[1]);
            }
        }
        ScanForm::DateAddition(_) => {
            arguments = date_addition(node, call.arguments.get(1), arguments, &types, counts)?;
        }
        ScanForm::Rewrite(ScanRewrite::NullIfZero) => {
            arguments[0] = without_negative_zero(std::mem::take(&mut arguments[0]), types[0]);
        }
        ScanForm::ExactQuotient => {
            let reciprocal = call.arguments.get(1).and_then(Reciprocal::of);
            arguments[1] = reciprocal
                .expect("an exact quotient has a literal divisor")
                .sql();
        }
        ScanForm::Rounding(_) if !call.arguments.get(1).is_none_or(is_scan_digit_count) => {
            return Err(decline(format!(
                "{} rounds to a whole-number literal digit count from -36 to 36 only: {}",
                function.name,
                short(node)
            )));
        }
        // An integer of unknown precision has no Exasol type to cast to, and DataFusion takes an
        // integer through Float64, exact only to 2^53, unless it is a DECIMAL.
        ScanForm::Rounding(_)
            if types[0].is_integer() && types[0].integer_precision().is_none() =>
        {
            arguments[0] =
                scan_sql::cast(&arguments[0], ExasolType::decimal(MAX_DECIMAL_PRECISION, 0))?;
        }
        // An unknown version proves no digits, so the format's own `FFn` gives them.
        ScanForm::Rewrite(ScanRewrite::ToTimestamp) => {
            let digits = ty
                .value_digits()
                .or_else(|| format_digits(call, Scan::Form(form)));
            if let Some(digits @ 7..) = digits
                && !counts
            {
                return Err(beyond_microseconds(node, digits));
            }
            arguments.extend(digits.map(|digits| digits.to_string()));
        }
        _ => {}
    }
    if let (Some(group), ScanForm::Infix(operator)) = (group, form) {
        let body = infix_body(operator, &arguments);
        let bare = format!("({body})");
        let sql = match checks_finite {
            true => scan_sql::checked_finite(&bare, function.name),
            false => bare,
        };
        let chain = Chain {
            group,
            body,
            checked: checks_finite,
        };
        return Ok(ScalarSql {
            sql,
            chain: Some(chain),
            empty_free: false,
        });
    }
    let scalar = scan_sql::scalar(call, form, &arguments)?;
    if counts {
        return Ok(ScalarSql::plain(scan_sql::nanosecond_count_call(&scalar)));
    }
    if result == ResultRule::Text {
        let sql = match function.keeps_non_empty && first_empty_free {
            true => scalar,
            false => scan_sql::empty_as_null(&scalar),
        };
        return Ok(ScalarSql {
            sql,
            chain: None,
            empty_free: true,
        });
    }
    Ok(ScalarSql::plain(match checks_finite {
        true => scan_sql::checked_finite(&scalar, function.name),
        false => scalar,
    }))
}

/// A scalar call's SQL, and its chain body when it is an `ADD`/`SUB` or `MULT`.
struct ScalarSql {
    sql: String,
    chain: Option<Chain>,
    empty_free: bool,
}

impl ScalarSql {
    fn plain(sql: String) -> Self {
        Self {
            sql,
            chain: None,
            empty_free: false,
        }
    }
}

/// Whether `left`, the left operand of an operation of `group`, continues it without parentheses.
/// A DOUBLE operation already computes in DOUBLE, so it skips its CAST; an exact integer keeps the
/// CAST that pins its DECIMAL precision, and so its parentheses. A checked operand continues only
/// into a checked operation, which checks the whole chain.
fn continues_chain(left: &Operand, group: ChainGroup, checks_finite: bool) -> bool {
    left.chain
        .as_ref()
        .is_some_and(|chain| chain.group == group && (checks_finite || !chain.checked))
        && (left.ty == DOUBLE || !casts_to_exasol_type(left))
}

/// `operand` in the Exasol type of its value, so the stored Arrow type (`INT8`, a 32-bit `FLOAT`)
/// never reaches a calculation. A literal or a CAST already renders in its own type.
fn at_exasol_type(operand: Operand) -> Result<Operand, UdfError> {
    match operand.ty {
        Inferred::Exact(ty) if casts_to_exasol_type(&operand) => {
            let sql = scan_sql::cast(&operand.sql, ty)?;
            Ok(operand.with_sql(sql))
        }
        _ => Ok(operand),
    }
}

/// Whether [`at_exasol_type`] casts `operand`.
fn casts_to_exasol_type(operand: &Operand) -> bool {
    let literal_or_cast =
        operand.node.as_literal().is_some() || matches!(operand.node, Expr::Cast { .. });
    let exact_integer_or_double = match operand.ty {
        Inferred::Exact(ExasolType::Decimal(d)) => d.scale() == 0,
        Inferred::Exact(ExasolType::DoublePrecision) => true,
        _ => false,
    };
    exact_integer_or_double && !literal_or_cast
}

/// `sql` plus 0 where it can hold -0.0, which that turns into 0: DataFusion's `nullif` and simple
/// CASE compare -0.0 and 0 apart, where Exasol matches them. Each operand still renders once.
fn without_negative_zero(sql: String, ty: Inferred) -> String {
    if ty == DOUBLE || ty == Inferred::Kind(Kind::Number) {
        format!("({sql} + 0)")
    } else {
        sql
    }
}

/// The overload of `call` over `types`. Exasol divides an exact number by a literal of only
/// factors 2 and 5 into an exact DECIMAL, which no overload's types tell.
fn resolve(call: &ScalarCall, types: &[Inferred]) -> Option<(ResultRule, Scan)> {
    let resolved = call.function.resolve(types)?;
    if resolved.1 != Scan::Form(ScanForm::FloatDiv) || types[0] == DOUBLE {
        return Some(resolved);
    }
    let Some(reciprocal) = call.arguments.get(1).and_then(Reciprocal::of) else {
        return Some(resolved);
    };
    Some(match types[0] {
        Inferred::Exact(ExasolType::Decimal(dividend)) if reciprocal.fits(dividend) => {
            (ResultRule::Number, Scan::Form(ScanForm::ExactQuotient))
        }
        _ => (
            ResultRule::Number,
            Scan::Exasol(
                "Exasol divides an exact number by a literal of only factors 2 and 5 into an exact DECIMAL, which needs the dividend's DECIMAL type and at most 36 digits",
            ),
        ),
    })
}

/// The exact reciprocal `±c × 10^-e` of a literal divisor of only factors 2 and 5: `1 / 25` is
/// `4 × 10^-2`, `1 / 0.001` is `1 × 10^3`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reciprocal {
    negative: bool,
    c: u128,
    e: i32,
}

impl Reciprocal {
    fn of(divisor: &Expr) -> Option<Self> {
        let Some(Literal::ExactNumeric(value)) = divisor.as_literal() else {
            return None;
        };
        let (negative, digits) = match value.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, value.as_str()),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let mut m: u128 = format!("{whole}{fraction}").parse().ok()?;
        let mut k = i32::try_from(fraction.len()).ok()?;
        if m == 0 {
            return None;
        }
        while m.is_multiple_of(10) {
            m /= 10;
            k -= 1;
        }
        let mut exponents = [0u32; 2];
        for (exponent, factor) in exponents.iter_mut().zip([2, 5]) {
            while m.is_multiple_of(factor) {
                m /= factor;
                *exponent += 1;
            }
        }
        if m != 1 {
            return None;
        }
        let [twos, fives] = exponents;
        let shift = twos.max(fives);
        let c = 2u128.checked_pow(shift - twos)? * 5u128.checked_pow(shift - fives)?;
        Some(Self {
            negative,
            c,
            e: i32::try_from(shift).ok()? - k,
        })
    }

    /// Whether Exasol's quotient of a `dividend` by this divisor is a DECIMAL, past 36 digits a
    /// DOUBLE: it has at most the product's digits and one integer digit beside its scale.
    fn fits(self, dividend: Decimal) -> bool {
        let max = i32::from(MAX_DECIMAL_PRECISION);
        let c_digits = i32::try_from(self.c.to_string().len()).unwrap_or(i32::MAX);
        i32::from(dividend.precision()) + c_digits + (-self.e).max(0) <= max
            && i32::from(dividend.scale()) + self.e.max(0) < max
    }

    fn sql(self) -> String {
        let digits = self.c.to_string();
        let magnitude = match usize::try_from(self.e) {
            Err(_) => format!("{digits}{}", "0".repeat(self.e.unsigned_abs() as usize)),
            Ok(0) => digits,
            Ok(e) if digits.len() > e => {
                let (whole, fraction) = digits.split_at(digits.len() - e);
                format!("{whole}.{fraction}")
            }
            Ok(e) => format!("0.{}{digits}", "0".repeat(e - digits.len())),
        };
        if self.negative {
            format!("(-{magnitude})")
        } else {
            magnitude
        }
    }
}

/// A count beyond the widest DECIMAL changes no DECIMAL, but over a DOUBLE the scan's power of ten
/// drifts from Exasol's and turns infinite past 308, where Exasol fails the query.
fn is_scan_digit_count(expr: &Expr) -> bool {
    let Some(Literal::ExactNumeric(value)) = expr.as_literal() else {
        return false;
    };
    value.parse::<i32>().is_ok_and(|count| {
        count.unsigned_abs() <= u32::from(crate::exasol_type::MAX_DECIMAL_PRECISION)
    })
}

/// `DATE_TRUNC` on calendar fields, because DataFusion's `date_trunc` passes a DATE, and a
/// TIMESTAMP truncated to `week` or coarser, through nanoseconds, which span only 1677 to 2262.
fn date_trunc(
    node: &Expr,
    call: &ScalarCall,
    arguments: &[String],
    types: &[Inferred],
    source_digits: Option<u8>,
) -> Result<String, UdfError> {
    let refuse = |why: &str| Err(decline(format!("DATE_TRUNC {why}: {}", short(node))));
    let unit = call.arguments.first().and_then(Expr::as_string_literal);
    let (Some(unit), [unit_sql, source], &[_, source_type]) = (unit, arguments, types) else {
        return refuse("over a unit that is not a literal");
    };
    let calendar = match unit.to_lowercase().as_str() {
        "microseconds" | "milliseconds" | "second" | "minute" | "hour" | "day" => None,
        "month" | "mon" => Some("month"),
        "quarter" => Some("quarter"),
        "year" => Some("year"),
        // `week` starts on the session's NLS_FIRST_DAY_OF_WEEK, which the adapter cannot see.
        _ => {
            return refuse(&format!(
                "to the unit '{unit}', which the scan does not match"
            ));
        }
    };
    let microsecond = TimestampUnit::Microsecond.digits();
    // Every unit drops the digits below a microsecond, and a microsecond value spans Exasol's
    // whole range, so a nanosecond source truncates from its microsecond floor. The calendar
    // scan function floors it itself, so its source appears once.
    let floored;
    let source = match source_digits.or(source_type.value_digits()) {
        Some(digits) if digits > microsecond && calendar.is_none() => {
            floored = scan_sql::microsecond_floor(source);
            &floored
        }
        _ => source,
    };
    let source_type = match source_type.value_digits() {
        Some(digits) if digits > microsecond => source_type.holding(microsecond),
        _ => source_type,
    };
    let arguments = [unit_sql.clone(), source.clone()];
    match (calendar, source_type.value_digits()) {
        (None, _) if source_type == DATE => Ok(source.clone()),
        (Some(calendar), _) if source_type == DATE => {
            Ok(format!("{DATE_TRUNC_FN}('{calendar}', {source})"))
        }
        (Some(calendar), Some(_)) => Ok(format!("{DATE_TRUNC_FN}('{calendar}', {source})")),
        (None, Some(_)) => scan_sql::scalar(call, ScanForm::DateTrunc, &arguments),
        (_, None) => refuse("over a source that is no proven DATE or TIMESTAMP"),
    }
}

/// Whether DataFusion may return a non-finite value for `function` over arguments of these types:
/// an operator over exact numbers raises on overflow itself.
fn may_compute_non_finite(function: &ScalarFunction, form: ScanForm, types: &[Inferred]) -> bool {
    function.checks_finite
        && (!matches!(form, ScanForm::Infix(_))
            || types
                .iter()
                .any(|&ty| ty == DOUBLE || ty == Inferred::Kind(Kind::Number)))
}

/// The arguments of an `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, or `ADD_MINUTES`, which the scan
/// computes over a DATE or a TIMESTAMP, in `Date32` or a microsecond timestamp. The
/// first argument gets a CAST to that type, whatever Arrow type holds it. `count_node` is the node of
/// the second argument.
fn date_addition(
    node: &Expr,
    count_node: Option<&Expr>,
    arguments: Vec<String>,
    types: &[Inferred],
    counts: bool,
) -> Result<Vec<String>, UdfError> {
    let (Ok([first, count]), &[first_type, count_type]) =
        (<[String; 2]>::try_from(arguments), types)
    else {
        return Err(decline(format!(
            "a date addition takes 2 arguments, got {}: {}",
            types.len(),
            short(node)
        )));
    };
    refuse_implicit_text(node, types)?;
    let cast_target = if first_type == DATE {
        ExasolType::Date
    } else if let Some(digits @ 7..) = first_type.value_digits() {
        if !counts {
            return Err(beyond_microseconds(node, digits));
        }
        ExasolType::timestamp(TimestampUnit::Nanosecond.digits())
    } else if first_type.value_digits().is_some() {
        ExasolType::timestamp(TimestampUnit::Microsecond.digits())
    } else {
        return Err(decline(format!(
            "a date addition over a value that is not a DATE or TIMESTAMP: {}",
            short(node)
        )));
    };
    let count = if count_type == BOOLEAN {
        scan_sql::boolean_number(&count)
    } else if count_type.is_numeric() {
        count
    } else {
        return Err(decline(format!(
            "a date addition count that is not a number: {}",
            short(node)
        )));
    };
    refuse_constant_count_beyond_scan_limit(node, count_node)?;
    Ok(vec![scan_sql::cast(&first, cast_target)?, count])
}

/// A date result with more than 6 fractional digits would need a nanosecond timestamp, which ends
/// at 2262-04-11, so a result past that span that native Exasol returns would fail in the scan. A
/// comparison takes it as a count instead.
fn beyond_microseconds(node: &Expr, digits: u8) -> UdfError {
    decline(format!(
        "a date result with {digits} fractional digits, which the scan holds only from 1677-09-21 to 2262-04-11: {}",
        short(node)
    ))
}

/// An `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN`, which the scan computes over a
/// DATE or a TIMESTAMP of known declared precision. Native Exasol takes the scale from the
/// declared precisions, not from the digits the values hold, so the scan passes both.
fn time_difference(
    node: &Expr,
    unit_seconds: u32,
    nodes: &[Expr],
    arguments: Vec<String>,
    types: &[Inferred],
) -> Result<String, UdfError> {
    refuse_implicit_text(node, types)?;
    let unrepresentable = nodes.iter().any(|argument| {
        matches!(argument.as_literal(), Some(Literal::Timestamp(value)) if !TimestampLiteral(value).is_representable())
    });
    if unrepresentable {
        return Err(decline(format!(
            "a time difference over a literal with more than 6 fractional digits outside 1677-09-21 to 2262-04-11: {}",
            short(node)
        )));
    }
    let (Ok([first, second]), &[first_type, second_type]) =
        (<[String; 2]>::try_from(arguments), types)
    else {
        return Err(decline(format!(
            "a time difference takes 2 arguments, got {}: {}",
            types.len(),
            short(node)
        )));
    };
    let precision_and_digits = |ty: Inferred| -> Option<(u8, u8)> {
        if ty == DATE {
            return Some((0, 0));
        }
        let precision = ty
            .timestamp_precision()
            .filter(|precision| *precision <= MAX_FRACTIONAL_DIGITS)?;
        Some((precision, ty.value_digits()?))
    };
    let (Some((first_precision, first_digits)), Some((second_precision, second_digits))) = (
        precision_and_digits(first_type),
        precision_and_digits(second_type),
    ) else {
        return Err(decline(format!(
            "a time difference over a value without a known DATE or TIMESTAMP precision: {}",
            short(node)
        )));
    };
    let first = at_own_unit(&first, first_digits)?;
    let second = at_own_unit(&second, second_digits)?;
    Ok(scan_sql::time_difference(
        unit_seconds,
        first_precision.max(second_precision),
        [(&first.0, first.1), (&second.0, second.1)],
    ))
}

fn refuse_constant_count_beyond_scan_limit(
    node: &Expr,
    count: Option<&Expr>,
) -> Result<(), UdfError> {
    let Some(Expr::Literal(Literal::ExactNumeric(count) | Literal::Double(count))) = count else {
        return Ok(());
    };
    let magnitude = count.parse::<f64>().ok().map(f64::abs);
    if magnitude.is_some_and(|magnitude| magnitude <= MAX_SCAN_CONSTANT_COUNT) {
        return Ok(());
    }
    Err(decline(format!(
        "a constant date addition count beyond {MAX_SCAN_CONSTANT_COUNT} runs in Exasol, which checks it before it reads a row: {}",
        short(node)
    )))
}

/// Exasol's result type of an aggregate, each rule checked live (#476).
fn aggregate_type(function: AggregateFunction, args: &[Inferred]) -> Inferred {
    use AggregateFunction as A;
    match function {
        A::Count => Inferred::Exact(ExasolType::decimal(18, 0)),
        A::Min | A::Max => args.first().copied().unwrap_or(Inferred::Unknown),
        A::Sum => match args {
            [Inferred::Exact(ExasolType::Decimal(d))] => Inferred::Exact(ExasolType::decimal(
                (d.precision() + 11).min(MAX_DECIMAL_PRECISION),
                d.scale(),
            )),
            [Inferred::Exact(ExasolType::DoublePrecision)] => {
                Inferred::Exact(ExasolType::DoublePrecision)
            }
            _ if args.iter().all(|ty| ty.is_integer()) => Inferred::Kind(Kind::Integer),
            _ if args.iter().all(|ty| ty.is_numeric()) => Inferred::Kind(Kind::Number),
            _ => Inferred::Unknown,
        },
        A::Avg
        | A::Stddev
        | A::StddevPop
        | A::StddevSamp
        | A::Variance
        | A::VarPop
        | A::VarSamp => {
            if args.iter().all(|ty| ty.is_numeric()) {
                Inferred::Exact(ExasolType::DoublePrecision)
            } else {
                Inferred::Unknown
            }
        }
    }
}

fn check_aggregate(
    node: &Expr,
    function: AggregateFunction,
    args: &[Inferred],
) -> Result<(), UdfError> {
    use AggregateFunction as A;
    match function {
        A::Count | A::Min | A::Max => Ok(()),
        A::Sum
        | A::Avg
        | A::Stddev
        | A::StddevPop
        | A::StddevSamp
        | A::Variance
        | A::VarPop
        | A::VarSamp => check_numeric_aggregate(node, function.name(), args),
    }
}

/// The `JSON_VALUE` call the scan computes over a document of this type.
fn scan_json_value<'e>(
    node: &Expr,
    call: &'e JsonValueCall,
    document: Inferred,
) -> Result<ScanJsonValue<'e>, UdfError> {
    if !document.is_text() {
        return Err(decline(format!(
            "JSON_VALUE over a document that is not text: {}",
            short(node)
        )));
    }
    ScanJsonValue::of(call)
}

/// The most digits of a text literal the scan compares with an integer as a number.
const MAX_INTEGER_TEXT_DIGITS: u8 = 18;

/// The digit count of `text` when it is digits with an optional leading minus sign.
fn integer_digits(text: &str) -> Option<u8> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    u8::try_from(digits.len()).ok()
}

/// A literal of at most `precision` digits, and at most [`MAX_INTEGER_TEXT_DIGITS`], reads as the
/// same integer in every session, so comparing it with an integer of that precision needs no
/// session setting. Plan-time pruning reads the same literals as numbers.
pub fn is_session_free_integer_text(node: &Expr, precision: u8) -> bool {
    node.as_string_literal()
        .and_then(integer_digits)
        .is_some_and(|digits| digits <= precision.min(MAX_INTEGER_TEXT_DIGITS))
}

/// How the scan brings the operands that a predicate or a simple CASE compares with each other to
/// the types Exasol compares them in.
#[derive(Clone, Copy)]
struct Comparison {
    /// A digits-only text literal compared with integers renders as that number.
    digits_as_numbers: bool,
    /// Exasol compares a BOOLEAN with a number as 1 or 0.
    booleans_as_numbers: bool,
}

impl Comparison {
    fn of(node: &Expr, subject: &Operand, others: &[Operand]) -> Result<Self, UdfError> {
        let operands: Vec<&Operand> = std::iter::once(subject).chain(others).collect();
        let types: Vec<Inferred> = operands.iter().map(|operand| operand.ty).collect();
        let has_number = types
            .iter()
            .any(|ty| ty.is_numeric() && *ty != Inferred::Null);
        Ok(Self {
            digits_as_numbers: compares_digits_as_numbers(node, &operands)?,
            booleans_as_numbers: has_number && types.contains(&BOOLEAN),
        })
    }

    fn coerce<'e>(self, operand: Operand<'e>) -> Result<Operand<'e>, UdfError> {
        let Operand {
            node,
            sql,
            ty,
            counted,
            chain,
            empty_free,
        } = operand;
        let sql = match node.as_string_literal() {
            Some(digits) if self.digits_as_numbers => integer_literal(digits),
            _ => sql,
        };
        let sql = match ty {
            BOOLEAN if self.booleans_as_numbers => scan_sql::boolean_number(&sql),
            _ => sql,
        };
        Ok(Operand {
            node,
            sql,
            ty,
            counted,
            chain,
            empty_free,
        })
    }

    fn coerce_all<'e>(self, operands: Vec<Operand<'e>>) -> Result<Vec<Operand<'e>>, UdfError> {
        operands
            .into_iter()
            .map(|operand| self.coerce(operand))
            .collect()
    }
}

/// Exasol parses text compared with a date or number by the session's NLS settings. A digits-only
/// literal against integers reads the same in every session, so it renders as that number.
/// `true` when the comparison holds such literals.
fn compares_digits_as_numbers(node: &Expr, operands: &[&Operand]) -> Result<bool, UdfError> {
    let text: Vec<&Expr> = operands
        .iter()
        .filter(|operand| operand.ty.is_text())
        .map(|operand| operand.node)
        .collect();
    let non_text: Vec<Inferred> = operands
        .iter()
        .map(|operand| operand.ty)
        .filter(|ty| !ty.is_text() && *ty != Inferred::Null)
        .collect();
    if text.is_empty() || non_text.is_empty() {
        return Ok(false);
    }
    // A multi-value IN converts the text to the integer's type, which fails natively on a literal
    // wider than its precision, so only a literal that fits reaches the scan.
    let max_digits = non_text
        .iter()
        .try_fold(MAX_INTEGER_TEXT_DIGITS, |max, ty| {
            ty.is_integer()
                .then(|| ty.integer_precision().map_or(max, |p| max.min(p)))
        });
    let integer_against_digits =
        max_digits.is_some_and(|max| text.iter().all(|n| is_session_free_integer_text(n, max)));
    if !integer_against_digits {
        return Err(decline(format!(
            "comparing text with another type parses the text by the session's NLS settings: {}",
            short(node)
        )));
    }
    Ok(true)
}

/// The SQL of timestamp literal `node` cut to `precision` fractional digits. `None` for any other
/// node, and for a literal no finer.
fn floored_literal(node: &Expr, precision: u8) -> Option<String> {
    let Some(Literal::Timestamp(value)) = node.as_literal() else {
        return None;
    };
    let floor = TimestampLiteral(value).floor(precision)?;
    Some(scan_sql::timestamp_literal(&floor))
}

/// `operand <op> literal`, with a literal finer than `precision` floored. `x <> x` and `x = x`
/// keep a NULL operand NULL, so an enclosing NOT stays exact.
fn floored_comparison(op: CompareOp, operand: &str, literal: &Operand, precision: u8) -> String {
    let Some(floor) = floored_literal(literal.node, precision) else {
        return compare_sql(op, operand, &literal.sql);
    };
    let (op, right) = match op {
        CompareOp::Equal => (CompareOp::NotEqual, operand),
        CompareOp::NotEqual => (CompareOp::Equal, operand),
        CompareOp::Less | CompareOp::LessEqual => (CompareOp::LessEqual, floor.as_str()),
        _ => (CompareOp::Greater, floor.as_str()),
    };
    compare_sql(op, operand, right)
}

/// A DATE or TIMESTAMP operand where two meet, by what fixes the unit the scan computes it in.
#[derive(Clone, Copy)]
enum Temporal<'e> {
    Date,
    /// A value whose values hold `digits` fractional digits.
    Timestamp {
        digits: u8,
    },
    /// A timestamp literal, which holds its significant digits.
    Literal(TimestampLiteral<'e>),
    /// A TIMESTAMP whose digits the typed pass does not know.
    Unplaced,
}

impl Temporal<'_> {
    fn digits(self) -> u8 {
        match self {
            Self::Timestamp { digits } => digits,
            Self::Literal(literal) => u8::try_from(literal.significant_digits()).unwrap_or(u8::MAX),
            Self::Date | Self::Unplaced => 0,
        }
    }

    fn is_nanosecond(self) -> bool {
        TimestampUnit::holding(self.digits()) == TimestampUnit::Nanosecond
    }
}

/// The exact DECIMAL count of nanoseconds since 1970-01-01 of `operand`, placed as `temporal`.
fn nanosecond_count(temporal: Temporal, operand: &Operand) -> Result<String, UdfError> {
    let (sql, unit) = at_own_unit(&operand.sql, temporal.digits())?;
    Ok(scan_sql::scaled_count(
        &sql,
        unit,
        TimestampUnit::Nanosecond.digits(),
    ))
}

/// `sql`, a DATE or a TIMESTAMP whose values hold `digits` fractional digits, at the unit holding
/// them, and that unit's digits. Comparisons and the time differences count from it.
fn at_own_unit(sql: &str, digits: u8) -> Result<(String, u8), UdfError> {
    let unit = TimestampUnit::holding(digits).digits();
    Ok((scan_sql::cast(sql, ExasolType::timestamp(unit))?, unit))
}

/// Declines `typed` when its SQL still holds a literal of more than 6 fractional digits outside
/// 1677 to 2262 in nanoseconds, which fails to plan. A column of fewer digits floors one instead.
fn refuse_nanosecond_overflow(node: &Expr, typed: Typed) -> Result<Typed, UdfError> {
    let overflows = node.any(&|child| {
        matches!(child.as_literal(), Some(Literal::Timestamp(value))
            if !TimestampLiteral(value).is_representable()
                && typed.0.contains(&scan_sql::timestamp_literal(value)))
    });
    if overflows {
        return Err(decline(format!(
            "a literal with more than 6 fractional digits outside 1677-09-21 to 2262-04-11: {}",
            short(node)
        )));
    }
    Ok(typed)
}

/// The number a digits-only text literal reads as.
fn integer_literal(digits: &str) -> String {
    let (sign, digits) = match digits.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", digits),
    };
    match digits.trim_start_matches('0') {
        "" => "0".to_string(),
        trimmed => format!("{sign}{trimmed}"),
    }
}

/// Text in a position that expects a date, timestamp, number, or boolean: Exasol converts it by
/// the session's NLS settings, and DataFusion parses ISO dates and a `.` or fails to plan.
fn refuse_implicit_text(node: &Expr, operands: &[Inferred]) -> Result<(), UdfError> {
    if operands.iter().any(|ty| ty.is_text()) {
        return Err(decline(format!(
            "converting a text operand to another type parses it by the session's NLS settings: {}",
            short(node)
        )));
    }
    Ok(())
}

/// DataFusion aggregates only numbers here. Exasol also converts text by the session's NLS
/// settings and BOOLEAN to 1 or 0, so those run in Exasol.
fn check_numeric_aggregate(node: &Expr, name: &str, args: &[Inferred]) -> Result<(), UdfError> {
    refuse_implicit_text(node, args)?;
    if !args.iter().all(|ty| ty.is_numeric()) {
        return Err(decline(format!(
            "{name} over a value that is not a number: {}",
            short(node)
        )));
    }
    // DataFusion cannot sum an untyped NULL, and Exasol folds a CAST of NULL to a bare NULL.
    if args.contains(&Inferred::Null) {
        return Err(decline(format!("{name} over a bare NULL: {}", short(node))));
    }
    Ok(())
}

/// Text among other types converts by the session's NLS settings.
fn refuse_text_among_others(node: &Expr, types: &[Inferred]) -> Result<(), UdfError> {
    let has_text = types.iter().any(|ty| ty.is_text());
    let has_other = types
        .iter()
        .any(|ty| !ty.is_text() && *ty != Inferred::Null);
    if has_text && has_other {
        return Err(decline(format!(
            "bringing text and another type to one type parses the text by the session's NLS settings: {}",
            short(node)
        )));
    }
    Ok(())
}

/// `branches`, whose request nodes are `nodes`, brought to the type Exasol brings them to (CASE
/// results, `GREATEST`, `LEAST`). DATE and TIMESTAMP branches each get a CAST to the unit holding
/// the most digits among them, or to DATE where Exasol 8 brings a TIMESTAMP after a DATE to the
/// DATE. A nanosecond branch among coarser ones declines, because a coarser value outside 1677 to
/// 2262 has no nanosecond form, unless each coarser one is a literal inside that range.
fn unify_branches(
    node: &Expr,
    nodes: &[Expr],
    branches: Vec<String>,
    types: &[Inferred],
    unified: Inferred,
) -> Result<Vec<String>, UdfError> {
    refuse_text_among_others(node, types)?;
    let refuse = |why: &str| Err(decline(format!("{why}: {}", short(node))));
    let (target, casts): (ExasolType, fn(Inferred) -> bool) = if unified.exact()
        == Some(ExasolType::Date)
    {
        (ExasolType::Date, Inferred::is_timestamp)
    } else {
        let dated = types.iter().filter(|ty| **ty == DATE || ty.is_timestamp());
        if dated.count() > 1 && types.contains(&Inferred::Kind(Kind::Timestamp)) {
            return refuse("a branch form over a TIMESTAMP whose digits the scan does not know");
        }
        let unrepresentable = nodes.iter().any(|branch| {
            matches!(branch.as_literal(), Some(Literal::Timestamp(value)) if !TimestampLiteral(value).is_representable())
        });
        if unrepresentable {
            return refuse(
                "a branch form over a literal with more than 6 fractional digits outside 1677-09-21 to 2262-04-11",
            );
        }
        let digits: Option<Vec<u8>> = types
            .iter()
            .filter(|ty| !matches!(**ty, Inferred::Null | DATE))
            .map(|ty| ty.value_digits())
            .collect();
        let Some(finest) = digits
            .as_ref()
            .and_then(|digits| digits.iter().max().copied())
        else {
            return Ok(branches);
        };
        let nanosecond = |digits: u8| TimestampUnit::holding(digits) == TimestampUnit::Nanosecond;
        let coarser = nodes.iter().zip(types).any(|(branch, ty)| {
            (*ty == DATE || ty.value_digits().is_some_and(|d| !nanosecond(d)))
                && nanosecond_literal(branch).is_none()
        });
        if nanosecond(finest) && coarser {
            return refuse("a branch form that mixes nanoseconds with a coarser DATE or TIMESTAMP");
        }
        (
            ExasolType::timestamp(TimestampUnit::holding(finest).digits()),
            |ty| ty != Inferred::Null,
        )
    };
    let nanosecond_target = matches!(target, ExasolType::Timestamp { precision } if TimestampUnit::holding(precision) == TimestampUnit::Nanosecond);
    branches
        .into_iter()
        .zip(types)
        .zip(nodes)
        .map(|((branch, ty), node)| {
            let branch = match nanosecond_literal(node) {
                Some(value) if nanosecond_target => {
                    scan_sql::timestamp_literal_in(&value, TimestampUnit::Nanosecond)
                }
                _ => branch,
            };
            if casts(*ty) {
                scan_sql::cast(&branch, target)
            } else {
                Ok(branch)
            }
        })
        .collect()
}

/// The value of a DATE or TIMESTAMP literal `node` inside the range a nanosecond value spans.
fn nanosecond_literal(node: &Expr) -> Option<String> {
    let value = match node.as_literal()? {
        Literal::Timestamp(value) => value.clone(),
        Literal::Date(value) => format!("{value} 00:00:00"),
        _ => return None,
    };
    TimestampLiteral(&value)
        .in_nanosecond_range()
        .then_some(value)
}

fn union_of(branches: &[Inferred], version: ExasolVersion) -> Inferred {
    branches
        .iter()
        .copied()
        .reduce(|first, other| first.union(other, version))
        .unwrap_or(Inferred::Unknown)
}

/// The CAST of `argument` to `target`.
fn scan_cast(target: ExasolType, argument: Operand) -> Result<String, UdfError> {
    let source = argument.ty;
    let inner = match target {
        ExasolType::Char { size, .. } => cast_to_text(argument, target, size, true)?,
        ExasolType::Varchar { size, .. } => cast_to_text(argument, target, size, false)?,
        ExasolType::Decimal(d) if source == BOOLEAN => {
            if d.precision() == d.scale() {
                return Err(decline(format!(
                    "CAST of {} to {target} cannot hold 1",
                    short(argument.node)
                )));
            }
            scan_sql::boolean_number(&argument.sql)
        }
        _ => {
            cast_from_text(argument.node, source, target)?;
            // A CAST to more digits than the values hold keeps their unit, so a coarser value
            // outside 1677 to 2262 never reaches nanoseconds.
            if let Inferred::CoarseTimestamp { digits, .. } = cast_type(target, source) {
                // Declines a target the scan cannot represent, such as TIMESTAMP(7).
                scan_sql::cast(&argument.sql, target)?;
                let unit = TimestampUnit::holding(digits).digits();
                return scan_sql::cast(&argument.sql, ExasolType::timestamp(unit));
            }
            argument.sql
        }
    };
    scan_sql::cast(&inner, target)
}

/// The type of a CAST to `target` over a `source` value: a CAST to more fractional digits than a
/// DATE's or TIMESTAMP's values hold changes only the declared type.
fn cast_type(target: ExasolType, source: Inferred) -> Inferred {
    let held = if source == DATE {
        Some(0)
    } else {
        source.value_digits()
    };
    match held {
        Some(digits) => Inferred::Exact(target).holding(digits),
        None => Inferred::Exact(target),
    }
}

#[cfg(test)]
#[path = "scan_typing_tests.rs"]
mod tests;
