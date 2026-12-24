//! The one table of translated scalar functions: how each renders for Exasol and for the scan,
//! how the scan's typed pass types it, and how many arguments a call carries. The request parse
//! refuses a name absent here. The aggregates and their argument counts are listed here too.

use std::ops::RangeInclusive;

use crate::exasol_type::{ExasolType, product_type, sum_type};
use crate::scan_typing::Kind;

use crate::scan_sql::{ADD_DAYS_FN, ADD_HOURS_FN, ADD_MINUTES_FN, ADD_WEEKS_FN};

/// How a call renders in the SQL Exasol parses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExasolForm {
    /// `<NAME>(<args>)`: Exasol emitted the call, so re-emitting it cannot be wrong.
    Call,
    /// `(<a> <op> <b>)`, over every argument of a `CONCAT`.
    Infix(&'static str),
    /// `(-<a>)`.
    Negation,
    /// `CASE WHEN <a> THEN <b> ... END`: the arguments interleave conditions and results, with a
    /// trailing ELSE on an odd count.
    InterleavedCase,
    /// A clock function. The adapter folds it into a literal before any renderer sees it, so a
    /// call left over is declined, never computed.
    Folded(Clock),
}

/// A clock function, by the zone and the type of the literal it folds into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clock {
    CurrentDate,
    Sysdate,
    CurrentTimestamp,
    LocalTimestamp,
    Systimestamp,
}

/// The field of an `EXTRACT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtractField {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl ExtractField {
    const ALL: [Self; 6] = [
        Self::Year,
        Self::Month,
        Self::Day,
        Self::Hour,
        Self::Minute,
        Self::Second,
    ];

    /// As Exasol spells it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Year => "YEAR",
            Self::Month => "MONTH",
            Self::Day => "DAY",
            Self::Hour => "HOUR",
            Self::Minute => "MINUTE",
            Self::Second => "SECOND",
        }
    }

    /// Exasol types `EXTRACT(<field> FROM x)` and the function of the field's name alike.
    pub(crate) const fn result(self) -> ResultRule {
        match self {
            Self::Year => ResultRule::FixedInteger(4),
            Self::Month | Self::Day | Self::Hour | Self::Minute => ResultRule::FixedInteger(2),
            Self::Second => ResultRule::Number,
        }
    }
}

/// An aggregate the adapter advertises.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateFunction {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    Stddev,
    StddevPop,
    StddevSamp,
    Variance,
    VarPop,
    VarSamp,
}

impl AggregateFunction {
    const ALL: [Self; 11] = [
        Self::Count,
        Self::Sum,
        Self::Min,
        Self::Max,
        Self::Avg,
        Self::Stddev,
        Self::StddevPop,
        Self::StddevSamp,
        Self::Variance,
        Self::VarPop,
        Self::VarSamp,
    ];

    /// As Exasol spells it, which both engines parse.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Count => "COUNT",
            Self::Sum => "SUM",
            Self::Min => "MIN",
            Self::Max => "MAX",
            Self::Avg => "AVG",
            Self::Stddev => "STDDEV",
            Self::StddevPop => "STDDEV_POP",
            Self::StddevSamp => "STDDEV_SAMP",
            Self::Variance => "VARIANCE",
            Self::VarPop => "VAR_POP",
            Self::VarSamp => "VAR_SAMP",
        }
    }

    /// Exasol sends `COUNT(*)` with no arguments and refuses a `COUNT` of two.
    pub(crate) const fn arguments(self) -> Arguments {
        match self {
            Self::Count => 0..=1,
            _ => 1..=1,
        }
    }
}

/// How a call renders in the scan's DataFusion SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanForm {
    /// `<name>(<args>)`.
    Call(&'static str),
    /// `<name>(<a>[, <digits>])`. DataFusion takes the digit count only as a 32-bit literal, and
    /// an integer only exactly as a DECIMAL.
    Rounding(&'static str),
    /// `+` or `-` of a day count and a DATE or TIMESTAMP, as the `ADD_DAYS` Exasol reads it as,
    /// with the position of the date among the two arguments.
    DayCount {
        date: usize,
        subtracts: bool,
    },
    /// See [`ExasolForm::Infix`].
    Infix(&'static str),
    /// See [`ExasolForm::Negation`].
    Negation,
    /// See [`ExasolForm::InterleavedCase`].
    InterleavedCase,
    /// `date_part('<field>', <a>)`, because Exasol's date-part functions have no DataFusion
    /// namesake. Exasol `WEEK` and `date_part('week')` are both ISO-8601.
    DatePart(&'static str),
    /// The named scan UDF, whose first argument the typed pass casts to a DATE or TIMESTAMP.
    DateAddition(&'static str),
    /// `date_trunc(<unit>, <a>)`. The typed pass computes a DATE, or a coarse unit, on calendar
    /// fields instead.
    DateTrunc,
    /// [`crate::CHECKED_INT_DIV_FN`].
    IntegerDiv,
    /// [`crate::CHECKED_FLOAT_DIV_FN`].
    FloatDiv,
    /// `(<a> * <1/b>)` for a literal divisor `b` of only factors 2 and 5, whose reciprocal is an
    /// exact decimal: the scan's exact multiplication keeps the DECIMAL quotient Exasol computes.
    ExactQuotient,
    /// `signum(<a>)` cast to Exasol's `DECIMAL(1,0)`, because `signum` keeps a DOUBLE argument's
    /// type, and an integer beside a DOUBLE past 2^53 loses its last digit.
    Sign,
    Rewrite(ScanRewrite),
    /// See [`ExasolForm::Folded`]: per shard, a clock would differ.
    Folded,
}

/// The scan form of a function that no shared shape fits. Each closes one difference between
/// Exasol and DataFusion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanRewrite {
    /// Exasol reads a NULL search text as "replace nothing" and a NULL replacement as the empty
    /// string, and sends the two-argument form with a NULL replacement. DataFusion's `replace`
    /// returns NULL for either (#203).
    Replace,
    /// `strpos(<subject>, <search>)`, with the position of the subject among the two arguments:
    /// `INSTR(s, sub)` and `LOCATE(sub, s)`. Declines a start or occurrence argument, which
    /// `strpos` does not take (#228).
    Strpos { subject: usize },
    /// `substr` with Exasol's start: 0 reads as 1, a negative start counts from the end, and
    /// one before the first character gives NULL. DataFusion counts any start from position 1.
    Substr,
    /// The named DataFusion function, guarded so that one NULL argument makes the result NULL.
    NullGuarded(&'static str),
    /// `nullif(<a>, <b>)`, each operand that can hold -0.0 plus 0.
    NullIf,
    /// `nullif(<a>, 0)`: DataFusion has no `NULLIFZERO`.
    NullIfZero,
    /// `coalesce(<a>, 0)`: DataFusion has no `ZEROIFNULL`.
    ZeroIfNull,
    /// Declined. The typed pass renders the one-argument call itself, because the precision of
    /// its argument gives the fraction to keep.
    Second,
    /// A date subtraction, which yields a day count in DataFusion. Exasol uses only the date part
    /// of a timestamp.
    DaysBetween,
    /// Declined. The typed pass renders the difference of the two arguments' epoch counts itself,
    /// because their declared precisions give its scale.
    EpochDifference { unit_seconds: u32 },
    /// `to_date(<text>, <strftime pattern>)`. Declines a call without a format, which Exasol
    /// parses by the session's NLS settings, and a format without an exact strftime equivalent.
    ToDate,
    /// [`crate::TO_TIMESTAMP_FN`], declining as [`Self::ToDate`] does. The typed pass appends the
    /// fractional digits the result keeps as a last rendered argument.
    ToTimestamp,
}

/// Which arguments of a function Exasol converts to text (#210).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TextArgs {
    Never,
    All,
    First,
    FirstTwo,
    /// The subject, and the fill of the three-argument form.
    Pad,
}

/// A length, count, start, or code argument, which Exasol rounds to an integer (#604).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IntegerArg {
    pub(crate) position: usize,
    /// Exasol returns NULL for a negative value, which DataFusion does not.
    pub(crate) negative_is_null: bool,
}

const LENGTH_ARG: &[IntegerArg] = &[IntegerArg {
    position: 1,
    negative_is_null: true,
}];
const SUBSTR_ARGS: &[IntegerArg] = &[
    IntegerArg {
        position: 1,
        negative_is_null: false,
    },
    IntegerArg {
        position: 2,
        negative_is_null: true,
    },
];
const COUNT_ARG: &[IntegerArg] = &[IntegerArg {
    position: 1,
    negative_is_null: false,
}];
const CODE_ARG: &[IntegerArg] = &[IntegerArg {
    position: 0,
    negative_is_null: false,
}];

/// How a function's result type follows from its arguments' types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResultRule {
    Text,
    Integer,
    /// `DECIMAL(precision,0)` in every Exasol version, as for a date part or `SIGN`.
    FixedInteger(u8),
    /// `DECIMAL(p,0)` with `p` derived from the precisions of exact integer arguments, an integer
    /// kind when an argument has none or `p` exceeds 36, as Exasol caps a materialized DECIMAL.
    ExactInteger(IntegerDigits),
    /// A number of unproven scale.
    Number,
    /// A DOUBLE in every Exasol version.
    Double,
    /// The type of the argument at this position.
    Argument(usize),
    /// Exasol brings every argument to one type, as for CASE branches.
    Unified,
    /// A DATE in every Exasol version.
    Date,
    /// A TIMESTAMP of unproven precision.
    Timestamp,
    /// `TIMESTAMP(precision)` on Exasol 2025 and later, `TIMESTAMP(3)` on Exasol 8.
    DerivedTimestamp(u8),
    /// [`Self::DerivedTimestamp`] at the precision of the TIMESTAMP argument at this position.
    DerivedTimestampOf(usize),
    Other,
}

/// How Exasol derives the precision of an exact integer result from its arguments' precisions,
/// each rule checked against a live Exasol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IntegerDigits {
    /// `-a`, `ABS(a)`, and `FLOOR`, `CEIL`, `ROUND`, or `TRUNC` without a digit count.
    Widest,
    /// `a + b`, `a - b`.
    OneMoreThanWidest,
    /// `a * b`.
    Sum,
    /// `MOD(a, b)`.
    Narrowest,
}

impl IntegerDigits {
    pub(crate) fn of(self, precisions: &[u8]) -> Option<u8> {
        let integer = |p: u8| (p, 0);
        let digits = |(p, _): (u16, i8)| u8::try_from(p).unwrap_or(u8::MAX);
        let iter = precisions.iter().copied();
        match self {
            Self::Widest => iter.max(),
            Self::OneMoreThanWidest => iter.reduce(|a, b| digits(sum_type(integer(a), integer(b)))),
            Self::Sum => iter.reduce(|a, b| digits(product_type(integer(a), integer(b)))),
            Self::Narrowest => iter.min(),
        }
    }
}

/// Matches the type of one argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArgType {
    Exact(ExasolType),
    /// Any type of the kind.
    Kind(Kind),
    /// An exact integer of at most this many digits, or NULL. A literal counts its own digits.
    IntegerUpTo(u8),
}

/// How a call over an overload's argument types is computed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scan {
    Form(ScanForm),
    /// Exasol computes the call, for this reason.
    Exasol(&'static str),
}

/// What a function returns and how the scan computes it, over arguments of these types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Overload {
    pub(crate) args: &'static [ArgType],
    pub(crate) result: ResultRule,
    pub(crate) scan: Scan,
}

impl Overload {
    const fn scan(args: &'static [ArgType], result: ResultRule, form: ScanForm) -> Self {
        Self {
            args,
            result,
            scan: Scan::Form(form),
        }
    }

    const fn exasol(args: &'static [ArgType], result: ResultRule, reason: &'static str) -> Self {
        Self {
            args,
            result,
            scan: Scan::Exasol(reason),
        }
    }
}

/// How the typed pass types a call and the scan computes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Typing {
    /// One result rule and one scan form over every argument type.
    Single(ResultRule, ScanForm),
    /// The first overload that takes the call's argument types decides, and a call that matches
    /// none runs in Exasol.
    Overloads(&'static [Overload]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ScalarFunction {
    /// Uppercase.
    pub(crate) name: &'static str,
    pub(crate) exasol: ExasolForm,
    pub(crate) typing: Typing,
    pub(crate) text_args: TextArgs,
    pub(crate) integer_args: &'static [IntegerArg],
    /// Text arguments that are parameters, not values: a format model or a unit.
    pub(crate) parameters: &'static [usize],
    /// DataFusion returns a NaN or an infinity for an argument outside its domain or for an
    /// overflow, where Exasol raises, so the scan checks its result (#394).
    pub(crate) checks_finite: bool,
    /// The fewest and the most arguments an Exasol call of the function carries.
    min_arguments: usize,
    max_arguments: usize,
}

impl ScalarFunction {
    const fn new(
        name: &'static str,
        arguments: Arguments,
        exasol: ExasolForm,
        scan: ScanForm,
    ) -> Self {
        Self::with_typing(
            name,
            arguments,
            exasol,
            Typing::Single(ResultRule::Other, scan),
        )
    }

    const fn with_typing(
        name: &'static str,
        arguments: Arguments,
        exasol: ExasolForm,
        typing: Typing,
    ) -> Self {
        Self {
            name,
            exasol,
            typing,
            text_args: TextArgs::Never,
            integer_args: &[],
            parameters: &[],
            checks_finite: false,
            min_arguments: *arguments.start(),
            max_arguments: *arguments.end(),
        }
    }

    /// A function whose type and scan form depend on its argument types.
    const fn overloaded(
        name: &'static str,
        arguments: Arguments,
        exasol: ExasolForm,
        overloads: &'static [Overload],
    ) -> Self {
        Self::with_typing(name, arguments, exasol, Typing::Overloads(overloads))
    }

    /// A function Exasol parses as the call it sent.
    const fn call(name: &'static str, arguments: Arguments, scan: ScanForm) -> Self {
        Self::new(name, arguments, ExasolForm::Call, scan)
    }

    /// Exasol 8 sends a TIMESTAMP clock without the precision argument that Exasol 2025 always
    /// sends.
    const fn clock(name: &'static str, arguments: Arguments, clock: Clock) -> Self {
        Self::new(name, arguments, ExasolForm::Folded(clock), ScanForm::Folded)
    }

    const fn typed(self, text_args: TextArgs, result: ResultRule) -> Self {
        let Typing::Single(_, scan) = self.typing else {
            panic!("an overloaded function declares its result rules per overload");
        };
        Self {
            text_args,
            typing: Typing::Single(result, scan),
            ..self
        }
    }

    const fn text_args(self, text_args: TextArgs) -> Self {
        Self { text_args, ..self }
    }

    const fn integer_args(self, integer_args: &'static [IntegerArg]) -> Self {
        Self {
            integer_args,
            ..self
        }
    }

    const fn parameters(self, parameters: &'static [usize]) -> Self {
        Self { parameters, ..self }
    }

    const fn checks_finite(self) -> Self {
        Self {
            checks_finite: true,
            ..self
        }
    }

    /// The argument counts an Exasol call of the function carries.
    pub(crate) fn arguments(&self) -> Arguments {
        self.min_arguments..=self.max_arguments
    }
}

/// The argument counts of an Exasol call.
pub(crate) type Arguments = RangeInclusive<usize>;

/// The upper bound of a function that takes any number of arguments.
pub(crate) const MANY: usize = usize::MAX;

const BOOLEAN: ArgType = ArgType::Exact(ExasolType::Boolean);
const DATE: ArgType = ArgType::Exact(ExasolType::Date);
const DOUBLE: ArgType = ArgType::Exact(ExasolType::DoublePrecision);
const INTEGER: ArgType = ArgType::Kind(Kind::Integer);
const NUMBER: ArgType = ArgType::Kind(Kind::Number);
const TEXT: ArgType = ArgType::Kind(Kind::Text);
const TIMESTAMP: ArgType = ArgType::Kind(Kind::Timestamp);
/// `Float64` holds every integer of at most 15 digits exactly.
const FLOAT64_EXACT: ArgType = ArgType::IntegerUpTo(15);

const fn exact_integer(digits: IntegerDigits) -> ResultRule {
    ResultRule::ExactInteger(digits)
}

/// An integer over an integer, a number over a number.
macro_rules! unary_arithmetic {
    ($digits:expr, $form:expr) => {
        &[
            Overload::scan(&[INTEGER], exact_integer($digits), $form),
            Overload::scan(&[DOUBLE], ResultRule::Double, $form),
            Overload::scan(&[NUMBER], ResultRule::Number, $form),
        ]
    };
}

/// An integer over integers, a number over numbers, where Exasol computes a DOUBLE beside any number in DOUBLE.
macro_rules! binary_arithmetic {
    ($digits:expr, $form:expr) => {
        &[
            Overload::scan(&[INTEGER, INTEGER], exact_integer($digits), $form),
            Overload::scan(&[DOUBLE, NUMBER], ResultRule::Argument(0), $form),
            Overload::scan(&[NUMBER, DOUBLE], ResultRule::Argument(1), $form),
            Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, $form),
        ]
    };
}

/// A DOUBLE over numbers, as Exasol computes every math function but `SIGN`: `SQRT(4)` is 2.0.
macro_rules! over_numbers {
    ($form:expr, $($arg:ident),+) => {
        &[Overload::scan(&[$($arg),+], ResultRule::Double, $form)]
    };
}

macro_rules! rounding {
    ($name:literal) => {
        &[
            Overload::scan(
                &[INTEGER],
                exact_integer(IntegerDigits::Widest),
                ScanForm::Rounding($name),
            ),
            // Exasol's type of an integer rounded to a digit count depends on the count.
            Overload::scan(
                &[INTEGER, INTEGER],
                ResultRule::Integer,
                ScanForm::Rounding($name),
            ),
            Overload::scan(&[DOUBLE], ResultRule::Double, ScanForm::Rounding($name)),
            Overload::scan(
                &[DOUBLE, INTEGER],
                ResultRule::Double,
                ScanForm::Rounding($name),
            ),
            Overload::scan(&[NUMBER], ResultRule::Number, ScanForm::Rounding($name)),
            Overload::scan(
                &[NUMBER, INTEGER],
                ResultRule::Number,
                ScanForm::Rounding($name),
            ),
        ]
    };
}

/// Each DATE or TIMESTAMP pairing of a two-argument function.
macro_rules! over_dates {
    ($result:expr, $form:expr) => {
        &[
            Overload::scan(&[DATE, DATE], $result, $form),
            Overload::scan(&[DATE, TIMESTAMP], $result, $form),
            Overload::scan(&[TIMESTAMP, DATE], $result, $form),
            Overload::scan(&[TIMESTAMP, TIMESTAMP], $result, $form),
        ]
    };
}

/// `ADD_DAYS` and its kin keep a TIMESTAMP's type, and give `$over_date` over a DATE.
macro_rules! date_addition {
    ($over_date:expr, $function:expr) => {
        &[
            Overload::scan(
                &[DATE, NUMBER],
                $over_date,
                ScanForm::DateAddition($function),
            ),
            Overload::scan(
                &[DATE, BOOLEAN],
                $over_date,
                ScanForm::DateAddition($function),
            ),
            Overload::scan(
                &[TIMESTAMP, NUMBER],
                ResultRule::Argument(0),
                ScanForm::DateAddition($function),
            ),
            Overload::scan(
                &[TIMESTAMP, BOOLEAN],
                ResultRule::Argument(0),
                ScanForm::DateAddition($function),
            ),
        ]
    };
}

const DATE_FIRST: ScanForm = ScanForm::DayCount {
    date: 0,
    subtracts: false,
};
const DATE_SECOND: ScanForm = ScanForm::DayCount {
    date: 1,
    subtracts: false,
};
const DATE_MINUS: ScanForm = ScanForm::DayCount {
    date: 0,
    subtracts: true,
};

// Exasol reads a number beside a DATE or TIMESTAMP as a count of days. Over a TIMESTAMP only a
// whole count matches: under `TIMESTAMP_ARITHMETIC_BEHAVIOR = 'DOUBLE'`, which no pushdown request
// states, Exasol adds its fraction of a day instead of rounding it.
const ADD: &[Overload] = &[
    Overload::scan(
        &[INTEGER, INTEGER],
        exact_integer(IntegerDigits::OneMoreThanWidest),
        ScanForm::Infix("+"),
    ),
    Overload::scan(
        &[DOUBLE, NUMBER],
        ResultRule::Argument(0),
        ScanForm::Infix("+"),
    ),
    Overload::scan(
        &[NUMBER, DOUBLE],
        ResultRule::Argument(1),
        ScanForm::Infix("+"),
    ),
    Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, ScanForm::Infix("+")),
    Overload::scan(&[DATE, BOOLEAN], ResultRule::Argument(0), DATE_FIRST),
    Overload::scan(&[DATE, NUMBER], ResultRule::Argument(0), DATE_FIRST),
    Overload::scan(&[TIMESTAMP, BOOLEAN], ResultRule::Argument(0), DATE_FIRST),
    Overload::scan(&[TIMESTAMP, INTEGER], ResultRule::Argument(0), DATE_FIRST),
    Overload::scan(&[BOOLEAN, DATE], ResultRule::Argument(1), DATE_SECOND),
    Overload::scan(&[NUMBER, DATE], ResultRule::Argument(1), DATE_SECOND),
    Overload::scan(&[BOOLEAN, TIMESTAMP], ResultRule::Argument(1), DATE_SECOND),
    Overload::scan(&[INTEGER, TIMESTAMP], ResultRule::Argument(1), DATE_SECOND),
];
const SUB: &[Overload] = &[
    Overload::scan(
        &[INTEGER, INTEGER],
        exact_integer(IntegerDigits::OneMoreThanWidest),
        ScanForm::Infix("-"),
    ),
    Overload::scan(
        &[DOUBLE, NUMBER],
        ResultRule::Argument(0),
        ScanForm::Infix("-"),
    ),
    Overload::scan(
        &[NUMBER, DOUBLE],
        ResultRule::Argument(1),
        ScanForm::Infix("-"),
    ),
    Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, ScanForm::Infix("-")),
    Overload::scan(&[DATE, DATE], DAY_COUNT, ScanForm::Infix("-")),
    Overload::scan(&[DATE, BOOLEAN], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[DATE, NUMBER], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[TIMESTAMP, BOOLEAN], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[TIMESTAMP, INTEGER], ResultRule::Argument(0), DATE_MINUS),
];

/// `DAYS_BETWEEN` and a DATE minus a DATE.
const DAY_COUNT: ResultRule = ResultRule::FixedInteger(9);
/// `LENGTH` and `OCTET_LENGTH`.
const LENGTH: ResultRule = ResultRule::FixedInteger(9);

const FLOAT_DIV: ScanForm = ScanForm::FloatDiv;

/// A computed quotient equals Exasol's only where `Float64` holds both operands exactly.
const DIVISION: &[Overload] = &[
    Overload::scan(&[DOUBLE, NUMBER], ResultRule::Double, FLOAT_DIV),
    Overload::scan(&[NUMBER, DOUBLE], ResultRule::Double, FLOAT_DIV),
    Overload::scan(
        &[FLOAT64_EXACT, FLOAT64_EXACT],
        ResultRule::Double,
        FLOAT_DIV,
    ),
    // Float64 holds neither an integer of more than 15 digits nor a DECIMAL fraction exactly, so
    // the quotient can differ from Exasol's in its last digits and proves no DOUBLE.
    Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, FLOAT_DIV),
];

const TO_TIMESTAMP: &[Overload] = &[
    Overload::scan(
        &[TEXT],
        ResultRule::DerivedTimestamp(9),
        ScanForm::Rewrite(ScanRewrite::ToTimestamp),
    ),
    Overload::scan(
        &[TEXT, TEXT],
        ResultRule::DerivedTimestamp(9),
        ScanForm::Rewrite(ScanRewrite::ToTimestamp),
    ),
    Overload::exasol(&[DATE], ResultRule::DerivedTimestamp(0), DATE_AS_TEXT),
    Overload::exasol(&[DATE, TEXT], ResultRule::DerivedTimestamp(0), DATE_AS_TEXT),
    Overload::exasol(
        &[TIMESTAMP],
        ResultRule::DerivedTimestampOf(0),
        DATE_AS_TEXT,
    ),
    Overload::exasol(
        &[TIMESTAMP, TEXT],
        ResultRule::DerivedTimestampOf(0),
        DATE_AS_TEXT,
    ),
];

const DATE_AS_TEXT: &str =
    "Exasol converts a DATE or TIMESTAMP to text by the session's NLS settings";

/// A `function_scalar` named `CAST` has no row: it parses as a CAST node.
pub(crate) static SCALAR_FUNCTIONS: &[ScalarFunction] = {
    use ExasolForm as E;
    use IntegerDigits as D;
    use Overload as O;
    use ResultRule as R;
    use ScalarFunction as F;
    use ScanForm as S;
    use ScanRewrite as W;
    use TextArgs as T;
    &[
        F::overloaded("ADD", 2..=2, E::Infix("+"), ADD),
        F::overloaded("SUB", 2..=2, E::Infix("-"), SUB),
        F::overloaded(
            "MULT",
            2..=2,
            E::Infix("*"),
            binary_arithmetic!(D::Sum, S::Infix("*")),
        )
        .checks_finite(),
        F::overloaded("FLOAT_DIV", 2..=2, E::Infix("/"), DIVISION),
        F::overloaded(
            "DIV",
            2..=2,
            E::Call,
            &[O::scan(&[INTEGER, INTEGER], R::Integer, S::IntegerDiv)],
        ),
        F::overloaded(
            "NEG",
            1..=1,
            E::Negation,
            unary_arithmetic!(D::Widest, S::Negation),
        ),
        // MOD: Exasol requires `MOD(a, b)`, DataFusion the `%` operator.
        F::overloaded(
            "MOD",
            2..=2,
            E::Call,
            binary_arithmetic!(D::Narrowest, S::Infix("%")),
        )
        .checks_finite(),
        // CONCAT: Exasol's `||` treats NULL as '' and yields NULL only when all-empty, as
        // DataFusion's `concat` does once the typed pass reads its empty result as NULL.
        F::new("CONCAT", 1..=MANY, E::Infix("||"), S::Call("concat")).typed(T::All, R::Text),
        F::new("CASE", 2..=MANY, E::InterleavedCase, S::InterleavedCase),
        F::overloaded(
            "ABS",
            1..=1,
            E::Call,
            unary_arithmetic!(D::Widest, S::Call("abs")),
        ),
        F::overloaded(
            "FLOOR",
            1..=1,
            E::Call,
            unary_arithmetic!(D::Widest, S::Rounding("floor")),
        ),
        F::overloaded(
            "CEIL",
            1..=1,
            E::Call,
            unary_arithmetic!(D::Widest, S::Rounding("ceil")),
        ),
        F::overloaded(
            "SQRT",
            1..=1,
            E::Call,
            over_numbers!(S::Call("sqrt"), NUMBER),
        ),
        F::overloaded("EXP", 1..=1, E::Call, over_numbers!(S::Call("exp"), NUMBER)),
        F::overloaded("LN", 1..=1, E::Call, over_numbers!(S::Call("ln"), NUMBER)).checks_finite(),
        F::overloaded(
            "SIGN",
            1..=1,
            E::Call,
            &[O::scan(&[NUMBER], R::FixedInteger(1), S::Sign)],
        ),
        F::overloaded(
            "DEGREES",
            1..=1,
            E::Call,
            over_numbers!(S::Call("degrees"), NUMBER),
        ),
        F::overloaded(
            "RADIANS",
            1..=1,
            E::Call,
            over_numbers!(S::Call("radians"), NUMBER),
        ),
        F::overloaded("SIN", 1..=1, E::Call, over_numbers!(S::Call("sin"), NUMBER)),
        F::overloaded("COS", 1..=1, E::Call, over_numbers!(S::Call("cos"), NUMBER)),
        F::overloaded("TAN", 1..=1, E::Call, over_numbers!(S::Call("tan"), NUMBER)),
        F::overloaded(
            "ASIN",
            1..=1,
            E::Call,
            over_numbers!(S::Call("asin"), NUMBER),
        )
        .checks_finite(),
        F::overloaded(
            "ACOS",
            1..=1,
            E::Call,
            over_numbers!(S::Call("acos"), NUMBER),
        )
        .checks_finite(),
        F::overloaded(
            "ATAN",
            1..=1,
            E::Call,
            over_numbers!(S::Call("atan"), NUMBER),
        ),
        F::overloaded(
            "SINH",
            1..=1,
            E::Call,
            over_numbers!(S::Call("sinh"), NUMBER),
        ),
        F::overloaded(
            "COSH",
            1..=1,
            E::Call,
            over_numbers!(S::Call("cosh"), NUMBER),
        ),
        F::overloaded(
            "TANH",
            1..=1,
            E::Call,
            over_numbers!(S::Call("tanh"), NUMBER),
        ),
        F::overloaded("COT", 1..=1, E::Call, over_numbers!(S::Call("cot"), NUMBER)).checks_finite(),
        F::overloaded("ROUND", 1..=2, E::Call, rounding!("round")),
        F::overloaded("TRUNC", 1..=2, E::Call, rounding!("trunc")),
        F::overloaded(
            "LOG",
            2..=2,
            E::Call,
            over_numbers!(S::Call("log"), NUMBER, NUMBER),
        )
        .checks_finite(),
        F::overloaded(
            "POWER",
            2..=2,
            E::Call,
            over_numbers!(S::Call("power"), NUMBER, NUMBER),
        )
        .checks_finite(),
        F::overloaded(
            "ATAN2",
            2..=2,
            E::Call,
            over_numbers!(S::Call("atan2"), NUMBER, NUMBER),
        ),
        F::call("LOWER", 1..=1, S::Call("lower")).typed(T::First, R::Text),
        F::call("UPPER", 1..=1, S::Call("upper")).typed(T::First, R::Text),
        F::call("SUBSTR", 2..=3, S::Rewrite(W::Substr))
            .typed(T::First, R::Text)
            .integer_args(SUBSTR_ARGS),
        F::call("TRIM", 1..=2, S::Call("trim")).typed(T::All, R::Text),
        F::call("LTRIM", 1..=2, S::Call("ltrim")).typed(T::All, R::Text),
        F::call("RTRIM", 1..=2, S::Call("rtrim")).typed(T::All, R::Text),
        F::call("REPLACE", 2..=3, S::Rewrite(W::Replace)).typed(T::All, R::Text),
        F::call("REPEAT", 2..=2, S::Call("repeat"))
            .typed(T::First, R::Text)
            .integer_args(COUNT_ARG),
        F::call("REVERSE", 1..=1, S::Call("reverse")).typed(T::First, R::Text),
        F::call("LPAD", 2..=3, S::Call("lpad"))
            .typed(T::Pad, R::Text)
            .integer_args(LENGTH_ARG),
        F::call("RPAD", 2..=3, S::Call("rpad"))
            .typed(T::Pad, R::Text)
            .integer_args(LENGTH_ARG),
        F::call("ASCII", 1..=1, S::Call("ascii")).typed(T::First, R::Integer),
        F::call("CHR", 1..=1, S::Call("chr"))
            .typed(T::Never, R::Text)
            .integer_args(CODE_ARG),
        F::call("INITCAP", 1..=1, S::Call("initcap")).typed(T::First, R::Text),
        F::call("LEFT", 2..=2, S::Call("left"))
            .typed(T::First, R::Text)
            .integer_args(LENGTH_ARG),
        F::call("RIGHT", 2..=2, S::Call("right"))
            .typed(T::First, R::Text)
            .integer_args(LENGTH_ARG),
        F::call("TRANSLATE", 3..=3, S::Call("translate")).typed(T::All, R::Text),
        F::call("LENGTH", 1..=1, S::Call("character_length")).typed(T::First, LENGTH),
        F::call("OCTET_LENGTH", 1..=1, S::Call("octet_length")).typed(T::First, LENGTH),
        F::call("UNICODE", 1..=1, S::Call("ascii")).typed(T::First, R::Integer),
        F::call("UNICODECHR", 1..=1, S::Call("chr"))
            .typed(T::Never, R::Text)
            .integer_args(CODE_ARG),
        // Exasol's INSTR/LOCATE accept the optional start argument natively.
        F::call("INSTR", 2..=4, S::Rewrite(W::Strpos { subject: 0 }))
            .typed(T::FirstTwo, R::Integer),
        F::call("LOCATE", 2..=3, S::Rewrite(W::Strpos { subject: 1 }))
            .typed(T::FirstTwo, R::Integer),
        F::call("GREATEST", 1..=MANY, S::Rewrite(W::NullGuarded("greatest")))
            .typed(T::Never, R::Unified),
        F::call("LEAST", 1..=MANY, S::Rewrite(W::NullGuarded("least"))).typed(T::Never, R::Unified),
        F::call("NULLIF", 2..=2, S::Rewrite(W::NullIf)).typed(T::Never, R::Unified),
        F::call("NULLIFZERO", 1..=1, S::Rewrite(W::NullIfZero)).typed(T::Never, R::Argument(0)),
        F::call("ZEROIFNULL", 1..=1, S::Rewrite(W::ZeroIfNull)).typed(T::Never, R::Argument(0)),
        F::call("YEAR", 1..=1, S::DatePart("YEAR")).typed(T::Never, ExtractField::Year.result()),
        F::call("MONTH", 1..=1, S::DatePart("MONTH")).typed(T::Never, ExtractField::Month.result()),
        F::call("DAY", 1..=1, S::DatePart("DAY")).typed(T::Never, ExtractField::Day.result()),
        F::call("HOUR", 1..=1, S::DatePart("HOUR")).typed(T::Never, ExtractField::Hour.result()),
        F::call("MINUTE", 1..=1, S::DatePart("MINUTE"))
            .typed(T::Never, ExtractField::Minute.result()),
        F::call("SECOND", 1..=2, S::Rewrite(W::Second))
            .typed(T::Never, ExtractField::Second.result()),
        F::call("WEEK", 1..=1, S::DatePart("week")).typed(T::Never, R::FixedInteger(2)),
        F::overloaded(
            "DATE_TRUNC",
            2..=2,
            E::Call,
            &[
                O::scan(&[TEXT, DATE], R::Argument(1), S::DateTrunc),
                O::scan(&[TEXT, TIMESTAMP], R::Argument(1), S::DateTrunc),
            ],
        )
        .parameters(&[0]),
        F::call("TO_DATE", 1..=2, S::Rewrite(W::ToDate))
            .typed(T::First, R::Date)
            .parameters(&[1]),
        F::overloaded("TO_TIMESTAMP", 1..=2, E::Call, TO_TIMESTAMP)
            .text_args(T::First)
            .parameters(&[1]),
        F::overloaded(
            "DAYS_BETWEEN",
            2..=2,
            E::Call,
            over_dates!(DAY_COUNT, S::Rewrite(W::DaysBetween)),
        ),
        F::overloaded(
            "HOURS_BETWEEN",
            2..=2,
            E::Call,
            over_dates!(
                R::Number,
                S::Rewrite(W::EpochDifference { unit_seconds: 3600 })
            ),
        ),
        F::overloaded(
            "MINUTES_BETWEEN",
            2..=2,
            E::Call,
            over_dates!(
                R::Number,
                S::Rewrite(W::EpochDifference { unit_seconds: 60 })
            ),
        ),
        F::overloaded(
            "SECONDS_BETWEEN",
            2..=2,
            E::Call,
            over_dates!(
                R::Number,
                S::Rewrite(W::EpochDifference { unit_seconds: 1 })
            ),
        ),
        F::overloaded(
            "ADD_DAYS",
            2..=2,
            E::Call,
            date_addition!(R::Date, ADD_DAYS_FN),
        ),
        F::overloaded(
            "ADD_WEEKS",
            2..=2,
            E::Call,
            date_addition!(R::Date, ADD_WEEKS_FN),
        ),
        // Exasol returns `TIMESTAMP(0)` over a DATE.
        F::overloaded(
            "ADD_HOURS",
            2..=2,
            E::Call,
            date_addition!(R::DerivedTimestamp(0), ADD_HOURS_FN),
        ),
        F::overloaded(
            "ADD_MINUTES",
            2..=2,
            E::Call,
            date_addition!(R::DerivedTimestamp(0), ADD_MINUTES_FN),
        ),
        F::clock("CURRENT_DATE", 0..=0, Clock::CurrentDate).typed(T::Never, R::Date),
        F::clock("SYSDATE", 0..=0, Clock::Sysdate).typed(T::Never, R::Date),
        F::clock("CURRENT_TIMESTAMP", 0..=1, Clock::CurrentTimestamp).typed(T::Never, R::Timestamp),
        F::clock("LOCALTIMESTAMP", 0..=1, Clock::LocalTimestamp).typed(T::Never, R::Timestamp),
        F::clock("SYSTIMESTAMP", 0..=1, Clock::Systimestamp).typed(T::Never, R::Timestamp),
    ]
};

pub(crate) fn scalar_function(name: &str) -> Option<&'static ScalarFunction> {
    SCALAR_FUNCTIONS
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(name))
}

/// The name of every `function_scalar` the adapter translates, a `CAST` aside.
pub fn scalar_function_names() -> impl Iterator<Item = &'static str> {
    SCALAR_FUNCTIONS.iter().map(|function| function.name)
}

/// The `EXTRACT` field of this name, `None` for a name that is no field.
pub(crate) fn extract_field(name: &str) -> Option<ExtractField> {
    ExtractField::ALL
        .into_iter()
        .find(|field| field.name().eq_ignore_ascii_case(name))
}

/// The aggregate of this name, `None` for a name the adapter does not translate.
pub(crate) fn aggregate_function(name: &str) -> Option<AggregateFunction> {
    AggregateFunction::ALL
        .into_iter()
        .find(|function| function.name().eq_ignore_ascii_case(name))
}

#[cfg(test)]
#[path = "scalar_functions_tests.rs"]
mod tests;
