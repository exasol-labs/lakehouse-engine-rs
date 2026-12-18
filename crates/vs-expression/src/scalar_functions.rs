//! The one table of translated scalar functions: how each renders for Exasol and for the scan,
//! how the scan's typed pass types it, and how many arguments a call carries. The request parse
//! refuses a name absent here. The aggregates and their argument counts are listed here too.

use std::ops::RangeInclusive;

use crate::exasol_type::ExasolType;
use crate::scan_typing::Partial as Kind;

use crate::scan_sql::{
    ADD_DAYS_FN, ADD_HOURS_FN, ADD_MINUTES_FN, ADD_WEEKS_FN, CHECKED_FLOAT_DIV_FN,
};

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
    /// `<name>(<a>[, <digits>])`. DataFusion takes the digit count only as a 32-bit integer.
    Rounding(&'static str),
    /// `ADD_DAYS(<date>, <count>)`, with the position of the date among the two arguments.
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
    /// [`crate::CHECKED_INT_DIV_FN`], which the typed pass declines over a non-integer operand.
    IntegerDiv,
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
    /// `DECIMAL(precision,0)`, the type Exasol 8 and 2025 give a date part.
    FixedInteger(u8),
    /// A number of unproven scale.
    Number,
    /// An integer over integers, a number over numbers.
    Arithmetic,
    /// A number over numbers, never an integer: `SQRT(2)` is not one.
    NumberOverNumbers,
    FirstArgument,
    /// The type of the argument at this position.
    Argument(usize),
    /// Exasol brings every argument to one type, as for CASE branches.
    Unified,
    /// `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, `ADD_MINUTES`: over a TIMESTAMP the result keeps
    /// its precision, over a DATE it is as given.
    DateAddition(DateResult),
    /// `DATE_TRUNC`: the type of the truncated DATE or TIMESTAMP.
    Truncated,
    /// `TO_DATE`: a DATE in every Exasol version.
    Date,
    /// A TIMESTAMP whose precision differs by Exasol version.
    Timestamp,
    Other,
}

/// What a date addition returns over a DATE argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DateResult {
    /// `ADD_DAYS`, `ADD_WEEKS`.
    Date,
    /// `ADD_HOURS`, `ADD_MINUTES`: Exasol returns `TIMESTAMP(0)`.
    Timestamp,
}

/// Matches the type of one argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArgType {
    /// One specific type.
    Exact(ExasolType),
    /// Any type of a kind.
    Kind(Kind),
}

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

const BOOLEAN: ArgType = ArgType::Exact(ExasolType::Boolean);
const DATE: ArgType = ArgType::Exact(ExasolType::Date);
const INTEGER: ArgType = ArgType::Kind(Kind::Integer);
const NUMBER: ArgType = ArgType::Kind(Kind::Number);
const TEXT: ArgType = ArgType::Kind(Kind::Text);
const TIMESTAMP: ArgType = ArgType::Kind(Kind::Timestamp);

macro_rules! whole_number {
    ($form:expr) => {
        &[
            Overload::scan(&[INTEGER], ResultRule::Integer, $form),
            Overload::scan(&[NUMBER], ResultRule::Number, $form),
        ]
    };
}

macro_rules! rounding {
    ($form:expr) => {
        &[
            Overload::scan(&[INTEGER], ResultRule::Integer, $form),
            Overload::scan(&[INTEGER, INTEGER], ResultRule::Integer, $form),
            Overload::scan(&[NUMBER], ResultRule::Number, $form),
            Overload::scan(&[NUMBER, INTEGER], ResultRule::Number, $form),
            Overload::exasol(&[DATE], ResultRule::Argument(0), ONLY_NUMBERS),
            Overload::exasol(&[TIMESTAMP], ResultRule::Argument(0), ONLY_NUMBERS),
            Overload::exasol(&[DATE, TEXT], ResultRule::Argument(0), NO_FORMAT_MODEL),
            Overload::exasol(&[TIMESTAMP, TEXT], ResultRule::Argument(0), NO_FORMAT_MODEL),
        ]
    };
}

const ONLY_NUMBERS: &str = "DataFusion truncates and rounds only numbers";
const NO_FORMAT_MODEL: &str = "DataFusion has no format-model truncation";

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

// Over a TIMESTAMP only a whole count matches: Exasol's handling of a fraction depends on the
// session's TIMESTAMP_ARITHMETIC_BEHAVIOR.
const ADD: &[Overload] = &[
    Overload::scan(
        &[INTEGER, INTEGER],
        ResultRule::Integer,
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
        ResultRule::Integer,
        ScanForm::Infix("-"),
    ),
    Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, ScanForm::Infix("-")),
    Overload::scan(&[DATE, DATE], ResultRule::Integer, ScanForm::Infix("-")),
    Overload::scan(&[DATE, BOOLEAN], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[DATE, NUMBER], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[TIMESTAMP, BOOLEAN], ResultRule::Argument(0), DATE_MINUS),
    Overload::scan(&[TIMESTAMP, INTEGER], ResultRule::Argument(0), DATE_MINUS),
];
const MULT: &[Overload] = &[
    Overload::scan(
        &[INTEGER, INTEGER],
        ResultRule::Integer,
        ScanForm::Infix("*"),
    ),
    Overload::scan(&[NUMBER, NUMBER], ResultRule::Number, ScanForm::Infix("*")),
];
const SQRT: &[Overload] = &[Overload::scan(
    &[NUMBER],
    ResultRule::Number,
    ScanForm::Call("sqrt"),
)];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ScalarFunction {
    /// Uppercase.
    pub(crate) name: &'static str,
    pub(crate) exasol: ExasolForm,
    pub(crate) scan: ScanForm,
    pub(crate) text_args: TextArgs,
    pub(crate) integer_args: &'static [IntegerArg],
    /// Text arguments that are parameters, not values: a format model or a unit.
    pub(crate) parameters: &'static [usize],
    /// Empty for a function that treats every type alike. The first match wins, and a call that
    /// matches none runs in Exasol.
    pub(crate) overloads: &'static [Overload],
    pub(crate) result: ResultRule,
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
        Self {
            name,
            exasol,
            scan,
            text_args: TextArgs::Never,
            integer_args: &[],
            parameters: &[],
            overloads: &[],
            result: ResultRule::Other,
            checks_finite: false,
            min_arguments: *arguments.start(),
            max_arguments: *arguments.end(),
        }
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
        Self {
            text_args,
            result,
            ..self
        }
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

    const fn overloads(self, overloads: &'static [Overload]) -> Self {
        Self { overloads, ..self }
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

/// A `function_scalar` named `CAST` has no row: it parses as a CAST node.
pub(crate) static SCALAR_FUNCTIONS: &[ScalarFunction] = {
    use ExasolForm as E;
    use ResultRule as R;
    use ScalarFunction as F;
    use ScanForm as S;
    use ScanRewrite as W;
    use TextArgs as T;
    &[
        F::new("ADD", 2..=2, E::Infix("+"), S::Infix("+")).overloads(ADD),
        F::new("SUB", 2..=2, E::Infix("-"), S::Infix("-")).overloads(SUB),
        F::new("MULT", 2..=2, E::Infix("*"), S::Infix("*"))
            .overloads(MULT)
            .checks_finite(),
        F::new(
            "FLOAT_DIV",
            2..=2,
            E::Infix("/"),
            S::Call(CHECKED_FLOAT_DIV_FN),
        )
        .typed(T::Never, R::NumberOverNumbers),
        F::call("DIV", 2..=2, S::IntegerDiv).typed(T::Never, R::Integer),
        F::new("NEG", 1..=1, E::Negation, S::Negation).typed(T::Never, R::Arithmetic),
        // MOD: Exasol requires `MOD(a, b)`, DataFusion the `%` operator.
        F::call("MOD", 2..=2, S::Infix("%"))
            .typed(T::Never, R::Arithmetic)
            .checks_finite(),
        // CONCAT: Exasol's `||` treats NULL as '' and yields NULL only when all-empty, as
        // DataFusion's `concat` does once the typed pass reads its empty result as NULL.
        F::new("CONCAT", 1..=MANY, E::Infix("||"), S::Call("concat")).typed(T::All, R::Text),
        F::new("CASE", 2..=MANY, E::InterleavedCase, S::InterleavedCase),
        F::call("ABS", 1..=1, S::Call("abs")).overloads(whole_number!(S::Call("abs"))),
        F::call("FLOOR", 1..=1, S::Call("floor")).overloads(whole_number!(S::Call("floor"))),
        F::call("CEIL", 1..=1, S::Call("ceil")).overloads(whole_number!(S::Call("ceil"))),
        F::call("SQRT", 1..=1, S::Call("sqrt")).overloads(SQRT),
        F::call("EXP", 1..=1, S::Call("exp")).typed(T::Never, R::NumberOverNumbers),
        F::call("LN", 1..=1, S::Call("ln"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("SIGN", 1..=1, S::Call("signum")).typed(T::Never, R::NumberOverNumbers),
        F::call("DEGREES", 1..=1, S::Call("degrees")).typed(T::Never, R::NumberOverNumbers),
        F::call("RADIANS", 1..=1, S::Call("radians")).typed(T::Never, R::NumberOverNumbers),
        F::call("SIN", 1..=1, S::Call("sin")).typed(T::Never, R::NumberOverNumbers),
        F::call("COS", 1..=1, S::Call("cos")).typed(T::Never, R::NumberOverNumbers),
        F::call("TAN", 1..=1, S::Call("tan")).typed(T::Never, R::NumberOverNumbers),
        F::call("ASIN", 1..=1, S::Call("asin"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("ACOS", 1..=1, S::Call("acos"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("ATAN", 1..=1, S::Call("atan")).typed(T::Never, R::NumberOverNumbers),
        F::call("SINH", 1..=1, S::Call("sinh")).typed(T::Never, R::NumberOverNumbers),
        F::call("COSH", 1..=1, S::Call("cosh")).typed(T::Never, R::NumberOverNumbers),
        F::call("TANH", 1..=1, S::Call("tanh")).typed(T::Never, R::NumberOverNumbers),
        F::call("COT", 1..=1, S::Call("cot"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("ROUND", 1..=2, S::Rounding("round"))
            .overloads(rounding!(S::Rounding("round")))
            .parameters(&[1]),
        F::call("TRUNC", 1..=2, S::Rounding("trunc"))
            .overloads(rounding!(S::Rounding("trunc")))
            .parameters(&[1]),
        F::call("LOG", 2..=2, S::Call("log"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("POWER", 2..=2, S::Call("power"))
            .typed(T::Never, R::NumberOverNumbers)
            .checks_finite(),
        F::call("ATAN2", 2..=2, S::Call("atan2")).typed(T::Never, R::NumberOverNumbers),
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
        F::call("LENGTH", 1..=1, S::Call("character_length")).typed(T::First, R::Integer),
        F::call("OCTET_LENGTH", 1..=1, S::Call("octet_length")).typed(T::First, R::Integer),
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
        F::call("NULLIF", 2..=2, S::Call("nullif")).typed(T::Never, R::Unified),
        F::call("NULLIFZERO", 1..=1, S::Rewrite(W::NullIfZero)).typed(T::Never, R::FirstArgument),
        F::call("ZEROIFNULL", 1..=1, S::Rewrite(W::ZeroIfNull)).typed(T::Never, R::FirstArgument),
        F::call("YEAR", 1..=1, S::DatePart("YEAR")).typed(T::Never, ExtractField::Year.result()),
        F::call("MONTH", 1..=1, S::DatePart("MONTH")).typed(T::Never, ExtractField::Month.result()),
        F::call("DAY", 1..=1, S::DatePart("DAY")).typed(T::Never, ExtractField::Day.result()),
        F::call("HOUR", 1..=1, S::DatePart("HOUR")).typed(T::Never, ExtractField::Hour.result()),
        F::call("MINUTE", 1..=1, S::DatePart("MINUTE"))
            .typed(T::Never, ExtractField::Minute.result()),
        F::call("SECOND", 1..=2, S::Rewrite(W::Second))
            .typed(T::Never, ExtractField::Second.result()),
        F::call("WEEK", 1..=1, S::DatePart("week")).typed(T::Never, R::FixedInteger(2)),
        F::call("DATE_TRUNC", 2..=2, S::DateTrunc)
            .typed(T::Never, R::Truncated)
            .parameters(&[0]),
        F::call("TO_DATE", 1..=2, S::Rewrite(W::ToDate))
            .typed(T::First, R::Date)
            .parameters(&[1]),
        F::call("TO_TIMESTAMP", 1..=2, S::Rewrite(W::ToTimestamp))
            .typed(T::First, R::Timestamp)
            .parameters(&[1]),
        F::call("DAYS_BETWEEN", 2..=2, S::Rewrite(W::DaysBetween)).typed(T::Never, R::Number),
        F::call(
            "HOURS_BETWEEN",
            2..=2,
            S::Rewrite(W::EpochDifference { unit_seconds: 3600 }),
        )
        .typed(T::Never, R::Number),
        F::call(
            "MINUTES_BETWEEN",
            2..=2,
            S::Rewrite(W::EpochDifference { unit_seconds: 60 }),
        )
        .typed(T::Never, R::Number),
        F::call(
            "SECONDS_BETWEEN",
            2..=2,
            S::Rewrite(W::EpochDifference { unit_seconds: 1 }),
        )
        .typed(T::Never, R::Number),
        F::call("ADD_DAYS", 2..=2, S::DateAddition(ADD_DAYS_FN))
            .typed(T::Never, R::DateAddition(DateResult::Date)),
        F::call("ADD_WEEKS", 2..=2, S::DateAddition(ADD_WEEKS_FN))
            .typed(T::Never, R::DateAddition(DateResult::Date)),
        F::call("ADD_HOURS", 2..=2, S::DateAddition(ADD_HOURS_FN))
            .typed(T::Never, R::DateAddition(DateResult::Timestamp)),
        F::call("ADD_MINUTES", 2..=2, S::DateAddition(ADD_MINUTES_FN))
            .typed(T::Never, R::DateAddition(DateResult::Timestamp)),
        F::clock("CURRENT_DATE", 0..=0, Clock::CurrentDate),
        F::clock("SYSDATE", 0..=0, Clock::Sysdate),
        F::clock("CURRENT_TIMESTAMP", 0..=1, Clock::CurrentTimestamp),
        F::clock("LOCALTIMESTAMP", 0..=1, Clock::LocalTimestamp),
        F::clock("SYSTIMESTAMP", 0..=1, Clock::Systimestamp),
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
