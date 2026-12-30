//! The DataFusion SQL of every form the scan writes differently from Exasol, over rendered
//! operands. Only the typed pass calls these, so every scan expression is typed before it renders.

use std::cmp::Ordering;

use exasol_udf_sdk::error::UdfError;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::{Parser, ParserError};

use crate::datetime_format::{FormatTarget, strftime_pattern};
use crate::exasol_type::ExasolType;
use crate::expr::{Expr, Literal, ScalarCall};
use crate::json_value::{
    Fallback, JSON_VALUE_BOOLEAN_FN, JSON_VALUE_TEXT_FN, Returning, ScanJsonValue,
};
use crate::scalar_functions::{ExtractField, ScanForm, ScanRewrite};
use crate::scan_typing::{decline, seconds_type};
use crate::timestamp::{TimestampLiteral, TimestampUnit};
use crate::{
    exasol_literal, infix_sql, interleaved_case_sql, negation_sql, quote_literal, sql_escape,
    unfolded_clock,
};

/// The most levels of DataFusion's parser recursion one rendered scan expression may take. A
/// deeper expression declines, so the path's fallback computes it in Exasol.
pub const SCAN_SQL_NESTING_CAP: usize = 128;

/// The scan session's `datafusion.sql_parser.recursion_limit`: the cap plus the levels of the
/// scan statement that wraps an expression (statement, subquery, aggregate call, CAST, junctions).
pub const SCAN_SQL_PARSER_LIMIT: usize = SCAN_SQL_NESTING_CAP + 64;

/// The most bytes of scan SQL one rendered node may take. Some renderings repeat an operand, so
/// nesting or widening them would otherwise grow the SQL past any memory.
pub const SCAN_SQL_SIZE_BUDGET: usize = 1 << 20;

/// The most times a fixed-arity rendering below writes one operand: `ScanRewrite::Substr` writes
/// its start five times. A rendering that writes an operand more often raises it.
pub(crate) const MAX_OPERAND_COPIES: usize = 5;

/// Declines `sql` when DataFusion's parser, which is sqlparser over its generic dialect, would
/// read it past [`SCAN_SQL_NESTING_CAP`]. Any other parse failure is the scan's to report.
pub(crate) fn within_nesting_cap(sql: &str) -> Result<(), UdfError> {
    let parsed = Parser::new(&GenericDialect {})
        .with_recursion_limit(SCAN_SQL_NESTING_CAP)
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr());
    match parsed {
        Err(ParserError::RecursionLimitExceeded) => Err(decline(format!(
            "its scan SQL nests past {SCAN_SQL_NESTING_CAP} levels"
        ))),
        _ => Ok(()),
    }
}

/// The scalar UDF the scan renders `FLOAT_DIV` as, registered by `lakehouse-engine`. It MUST take
/// two arguments coerced to `Float64` (Exasol's `FN_FLOAT_DIV` is always float division), return
/// `Float64`, propagate `NULL`, and error on any other non-finite result, so division by zero
/// fails in a filter exactly as in a projection.
pub const CHECKED_FLOAT_DIV_FN: &str = "vs_checked_float_div";

/// The scalar UDF the scan wraps a numeric call in when it may compute in floating point,
/// registered by `lakehouse-engine`. It MUST take the value and the Exasol function name as a
/// string literal, return the value unchanged, propagate `NULL`, and raise on a `NaN` or infinite
/// `Float32` or `Float64` value, because Exasol's DOUBLE admits none and its functions raise.
pub const CHECKED_FINITE_FN: &str = "vs_checked_finite";

/// The scalar UDF the scan renders `DIV` as, registered by `lakehouse-engine`.
/// It raises on a zero divisor, so division by zero fails in a filter exactly as in a projection.
pub const CHECKED_INT_DIV_FN: &str = "vs_checked_int_div";

/// The scalar UDFs the scan renders `ADD_DAYS`, `ADD_WEEKS`, `ADD_HOURS`, and `ADD_MINUTES` as,
/// registered by `lakehouse-engine`. Each MUST take a first argument of `Date32`,
/// `Timestamp(Microsecond, None)`, or `Timestamp(Nanosecond, None)`, which the typed pass casts
/// to, and a number as its second.
pub const ADD_DAYS_FN: &str = "vs_add_days";
/// See [`ADD_DAYS_FN`].
pub const ADD_WEEKS_FN: &str = "vs_add_weeks";
/// See [`ADD_DAYS_FN`].
pub const ADD_HOURS_FN: &str = "vs_add_hours";
/// See [`ADD_DAYS_FN`].
pub const ADD_MINUTES_FN: &str = "vs_add_minutes";

/// The scalar UDF the scan renders `TO_TIMESTAMP(text, format)` as, registered by
/// `lakehouse-engine`. It takes the text, a strftime pattern, and the fractional digits to keep,
/// and returns `Timestamp(Microsecond, None)` for up to 6 digits, else nanoseconds.
pub const TO_TIMESTAMP_FN: &str = "vs_to_timestamp";

/// The suffix of the scan function that returns, in place of the timestamp of its base function
/// (`vs_add_*` or `vs_to_timestamp`), the exact `Decimal128(38, 0)` count of nanoseconds from
/// 1970-01-01, which spans Exasol's whole range.
pub const NANOSECOND_COUNT_SUFFIX: &str = "_ns_count";

/// `call`, a call of a scan function, as a call of its nanosecond count variant.
pub(crate) fn nanosecond_count_call(call: &str) -> String {
    call.replacen('(', &format!("{NANOSECOND_COUNT_SUFFIX}("), 1)
}

/// The scalar UDF the scan renders `DATE_TRUNC` to a `'month'`, `'quarter'`, or `'year'` as,
/// registered by `lakehouse-engine`. It takes the unit and a `Date32` or a timestamp of any unit,
/// and returns `Date32` or `Timestamp(Microsecond, None)`.
pub const DATE_TRUNC_FN: &str = "vs_date_trunc";

pub(crate) fn literal(literal: &Literal) -> Result<String, UdfError> {
    Ok(match literal {
        // The scan parses bare numeric literals as DECIMAL, which rejects `1e+300`.
        Literal::Double(value) => format!("CAST({} AS DOUBLE)", quote_literal(value)),
        // A `width` types it `FixedSizeBinary`, so comparing it leaves a fixed-length column
        // uncast.
        Literal::Binary { hex, width } => {
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(UdfError::User(format!(
                    "literal_binary value '{hex}' is not hexadecimal"
                )));
            }
            match width {
                Some(width) => format!("arrow_cast(X'{hex}', 'FixedSizeBinary({width})')"),
                None => format!("X'{hex}'"),
            }
        }
        Literal::Timestamp(value) => timestamp_literal(value),
        // `+00:00` parses the value as UTC; the "UTC" tz label matches the scan's Timestamptz
        // Arrow mapping, avoiding a tz-label mismatch.
        Literal::TimestampUtc(value) => {
            let quoted = quote_literal(&format!("{value}+00:00"));
            format!("arrow_cast({quoted}, 'Timestamp(Microsecond, Some(\"UTC\"))')")
        }
        // Its comparison depends on the session zone, so the adapter folds a compared one into a
        // plain timestamp literal and the scan declines any left over.
        Literal::LocalTimeZoneTimestamp(_) => {
            return Err(UdfError::User(
                "a TIMESTAMP WITH LOCAL TIME ZONE literal renders only in the Exasol dialect"
                    .into(),
            ));
        }
        Literal::Null
        | Literal::Bool(_)
        | Literal::String(_)
        | Literal::ExactNumeric(_)
        | Literal::Date(_) => return exasol_literal(literal),
    })
}

/// Explicit precision: DataFusion types a bare `TIMESTAMP` literal as nanoseconds, which overflows
/// on far-future values when unified with microsecond columns, so only sub-microsecond digits get
/// nanoseconds.
pub(crate) fn timestamp_literal(value: &str) -> String {
    let unit = if TimestampLiteral(value).fits(TimestampUnit::Microsecond) {
        TimestampUnit::Microsecond
    } else {
        TimestampUnit::Nanosecond
    };
    timestamp_literal_in(value, unit)
}

/// A timestamp literal held in `unit`.
pub(crate) fn timestamp_literal_in(value: &str, unit: TimestampUnit) -> String {
    format!(
        "arrow_cast({}, 'Timestamp({unit:?}, None)')",
        quote_literal(value)
    )
}

/// A nanosecond `timestamp` floored to whole microseconds. Arrow's cast truncates toward zero, so
/// a value before 1970 with digits below the microsecond steps back one.
pub(crate) fn microsecond_floor(timestamp: &str) -> String {
    let micro = format!("arrow_cast({timestamp}, 'Timestamp(Microsecond, None)')");
    format!(
        "(CASE WHEN ((CAST({timestamp} AS BIGINT) % 1000) < 0) THEN ({micro} - INTERVAL '1 microsecond') ELSE {micro} END)"
    )
}

/// Declines a target DataFusion cannot represent, and renders CHAR or VARCHAR as unsized VARCHAR
/// without Exasol's checks (#587).
pub(crate) fn cast(inner: &str, target: ExasolType) -> Result<String, UdfError> {
    let target = match target {
        // An Arrow string carries no length, and Arrow has no fixed-width CHAR type.
        ExasolType::Char { .. } | ExasolType::Varchar { .. } => "VARCHAR".to_string(),
        ExasolType::Decimal(_) | ExasolType::Boolean | ExasolType::Date => target.to_string(),
        ExasolType::DoublePrecision => "DOUBLE".to_string(),
        // DataFusion parses only these four and reads a bare TIMESTAMP as nanoseconds, so the
        // rest decline rather than approximate.
        ExasolType::Timestamp {
            precision: precision @ (0 | 3 | 6 | 9),
        } => format!("TIMESTAMP({precision})"),
        // WLTZ carries session-time-zone semantics DataFusion's TIMESTAMP cannot reproduce, and
        // Arrow has no INTERVAL DAY(p) TO SECOND(f), GEOMETRY, or HASHTYPE equivalent.
        ExasolType::Timestamp { .. }
        | ExasolType::TimestampWithLocalTimeZone { .. }
        | ExasolType::IntervalYearToMonth { .. }
        | ExasolType::IntervalDayToSecond { .. }
        | ExasolType::Geometry { .. }
        | ExasolType::Hashtype { .. } => {
            return Err(UdfError::User(format!(
                "unsupported CAST target type: {target}"
            )));
        }
    };
    Ok(format!("CAST({inner} AS {target})"))
}

/// An integer operand converted to text.
pub(crate) fn integer_text(inner: &str) -> String {
    format!("CAST(CAST({inner} AS DECIMAL(38,0)) AS VARCHAR)")
}

/// A boolean operand converted to text in Exasol's `TRUE`/`FALSE` casing, not DataFusion's
/// lowercase. NULL stays NULL.
pub(crate) fn boolean_text(inner: &str) -> String {
    format!("(CASE {inner} WHEN TRUE THEN 'TRUE' WHEN FALSE THEN 'FALSE' ELSE NULL END)")
}

/// A boolean operand converted to Exasol's 1 or 0, which DataFusion does not do
/// (apache/datafusion#16797).
pub(crate) fn boolean_number(inner: &str) -> String {
    format!("(CASE {inner} WHEN TRUE THEN 1 WHEN FALSE THEN 0 END)")
}

/// A text operand with an empty string read as NULL, because Exasol has no empty string and
/// DataFusion keeps one as a value (#203).
pub(crate) fn empty_as_null(inner: &str) -> String {
    format!("nullif({inner}, '')")
}

/// A DOUBLE operand with a NaN read as NULL, because Exasol's DOUBLE has no NaN and DataFusion
/// orders one above every number (#393).
pub(crate) fn nan_as_null(inner: &str) -> String {
    format!("CASE WHEN isnan({inner}) THEN NULL ELSE {inner} END")
}

/// `call` raising on a non-finite result, as the Exasol function `name` raises.
pub(crate) fn checked_finite(call: &str, name: &str) -> String {
    format!("{CHECKED_FINITE_FN}({call}, {})", quote_literal(name))
}

/// A string function's numeric argument as the `Int64` DataFusion requires, rounded as Exasol
/// rounds it.
pub(crate) fn integer_argument(round: bool, negative_is_null: bool, inner: &str) -> String {
    let value = if round {
        format!("CAST(round({inner}) AS BIGINT)")
    } else {
        format!("CAST({inner} AS BIGINT)")
    };
    if negative_is_null {
        format!("(CASE WHEN {value} >= 0 THEN {value} END)")
    } else {
        value
    }
}

/// The seconds of `arg` with their first `fraction` digits, cut beyond as Exasol does. An exact
/// decimal product scales them, because Arrow's decimal quotient keeps only the scale s1 + 4.
pub(crate) fn seconds(arg: &str, fraction: u8) -> Result<String, UdfError> {
    let (unit, unit_digits) = match fraction {
        0 => {
            return Ok(format!(
                "CAST(date_part('second', {arg}) AS {})",
                seconds_type(0)
            ));
        }
        1..=6 => ("microsecond", 6),
        7..=9 => ("nanosecond", 9),
        _ => {
            return Err(UdfError::User(format!(
                "SECOND cannot keep {fraction} fractional digits"
            )));
        }
    };
    let units = format!("date_part('{unit}', {arg})");
    let cut = match 10u32.pow(u32::from(unit_digits - fraction)) {
        1 => units,
        divisor => format!("({units} / {divisor})"),
    };
    let whole = ExasolType::decimal(2 + fraction, 0);
    let step = ExasolType::decimal(fraction, fraction);
    let width = usize::from(fraction);
    Ok(format!(
        "CAST((CAST({cut} AS {whole}) * CAST('0.{:0>width$}' AS {step})) AS {})",
        1,
        seconds_type(fraction)
    ))
}

/// Two timestamps between 0001-01-01 and 9999-12-31 lie less than 10^12 seconds apart.
const SECONDS_BETWEEN_INTEGER_DIGITS: u8 = 12;

/// Holds every BIGINT.
const BIGINT_DECIMAL: ExasolType = ExasolType::decimal(19, 0);

/// `HOURS_BETWEEN`, `MINUTES_BETWEEN`, or `SECONDS_BETWEEN` (`unit_seconds` 3600, 60, or 1) of two
/// arguments, each a TIMESTAMP at the unit of the given fractional digits, from their exact
/// difference in units of 10^-`scale` seconds: the exact `DECIMAL(12+scale, scale)` for seconds,
/// else a DOUBLE. `scale` is the larger declared precision, as native Exasol takes it (#614), so
/// no argument's values hold more than `scale` digits.
pub(crate) fn time_difference(unit_seconds: u32, scale: u8, arguments: [(&str, u8); 2]) -> String {
    let [first, second] = arguments.map(|(timestamp, unit)| scaled_count(timestamp, unit, scale));
    let difference = format!("({first} - {second})");
    if unit_seconds == 1 {
        let seconds = ExasolType::decimal(SECONDS_BETWEEN_INTEGER_DIGITS + scale, scale);
        if scale == 0 {
            return format!("CAST({difference} AS {seconds})");
        }
        let step = ExasolType::decimal(scale, scale);
        let width = usize::from(scale);
        return format!(
            "CAST(({difference} * CAST('0.{:0>width$}' AS {step})) AS {seconds})",
            1
        );
    }
    // Native Exasol rounds after each division, so one division by 10^s × unit misses its last bit.
    let scale = 10u64.pow(scale.into());
    format!("((CAST({difference} AS DOUBLE) / {scale}) / {unit_seconds})")
}

/// The DECIMAL count of `timestamp`, at the unit of `unit` digits, in units of 10^-`scale` seconds.
/// Only DECIMAL holds a 9999-12-31 count rescaled to nanoseconds. A finer unit divides exactly,
/// because the values hold no more than `scale` digits.
pub(crate) fn scaled_count(timestamp: &str, unit: u8, scale: u8) -> String {
    let count = format!("CAST(CAST({timestamp} AS BIGINT) AS {BIGINT_DECIMAL})");
    match unit.cmp(&scale) {
        Ordering::Equal => count,
        Ordering::Less => format!("({count} * {})", 10u64.pow((scale - unit).into())),
        Ordering::Greater => format!(
            "{CHECKED_INT_DIV_FN}({count}, {})",
            10u64.pow((unit - scale).into())
        ),
    }
}

/// DataFusion has no `EXTRACT(field FROM expr)` planner by default. The typed pass renders SECOND
/// through [`seconds`].
pub(crate) fn extract(field: ExtractField, argument: &str) -> String {
    format!("date_part('{}', {argument})", field.name())
}

/// `pattern_sql` renders `pattern`, the node the request sent.
pub(crate) fn like(
    expression: &str,
    pattern_sql: &str,
    pattern: &Expr,
    escape: Option<&Expr>,
) -> Result<String, UdfError> {
    let Some(escape) = escape else {
        return Ok(format!("({expression} LIKE {pattern_sql})"));
    };
    let rewritten = backslash_escaped_pattern(pattern, escape).ok_or_else(|| {
        UdfError::User("LIKE ESCAPE needs a string pattern and a one-character escape".into())
    })?;
    Ok(format!("({expression} LIKE {})", quote_literal(&rewritten)))
}

/// DataFusion's `LIKE` accepts only `\` as its escape (apache/datafusion#13291), so a pattern written
/// with another escape is rewritten to it. `None` unless both are string literals and the escape is
/// one character that never ends the pattern.
fn backslash_escaped_pattern(pattern: &Expr, escape: &Expr) -> Option<String> {
    let mut escape_chars = escape.as_string_literal()?.chars();
    let escape = escape_chars.next()?;
    if escape_chars.next().is_some() {
        return None;
    }
    let mut rewritten = String::new();
    let mut chars = pattern.as_string_literal()?.chars();
    while let Some(c) = chars.next() {
        match c {
            c if c == escape => {
                rewritten.push('\\');
                rewritten.push(chars.next()?);
            }
            '\\' => rewritten.push_str("\\\\"),
            c => rewritten.push(c),
        }
    }
    Some(rewritten)
}

pub(crate) fn json_value(call: &ScanJsonValue, document: &str) -> String {
    let fallback = |fallback: &Fallback| match fallback {
        Fallback::Null => "NULL".to_string(),
        Fallback::Text(text) => quote_literal(text),
        Fallback::Boolean(value) => value.to_string().to_uppercase(),
    };
    let path = quote_literal(call.path);
    let (on_empty, on_error) = (fallback(&call.on_empty), fallback(&call.on_error));
    match call.returning {
        Returning::Text { max_chars } => {
            format!("{JSON_VALUE_TEXT_FN}({document}, {path}, {max_chars}, {on_empty}, {on_error})")
        }
        Returning::Boolean => {
            format!("{JSON_VALUE_BOOLEAN_FN}({document}, {path}, {on_empty}, {on_error})")
        }
    }
}

/// The strftime pattern of the format a `TO_DATE` or `TO_TIMESTAMP` call carries, as the content
/// of a SQL string literal. Declines a call without a format and a format that is no
/// `literal_string` with an exact strftime equivalent.
fn strftime_argument(target: FormatTarget, call: &ScalarCall) -> Result<String, UdfError> {
    let name = call.name();
    let Some(format) = call.arguments.get(1) else {
        return Err(UdfError::User(format!(
            "function_scalar {name} without a format parses by the session's NLS settings"
        )));
    };
    let pattern = format
        .as_string_literal()
        .and_then(|model| strftime_pattern(model, target))
        .ok_or_else(|| {
            UdfError::User(format!(
                "function_scalar {name} format {format:?} is not a string literal with an exact strftime equivalent"
            ))
        })?;
    Ok(sql_escape(&pattern))
}

/// `call` in its scan `form`, over its rendered arguments.
pub(crate) fn scalar(
    call: &ScalarCall,
    form: ScanForm,
    args: &[String],
) -> Result<String, UdfError> {
    Ok(match form {
        ScanForm::Call(function)
        | ScanForm::Rounding(function)
        | ScanForm::DateAddition(function) => {
            format!("{function}({})", args.join(", "))
        }
        ScanForm::DayCount { .. } => format!("{ADD_DAYS_FN}({})", args.join(", ")),
        ScanForm::IntegerDiv => format!("{CHECKED_INT_DIV_FN}({})", args.join(", ")),
        ScanForm::FloatDiv => format!("{CHECKED_FLOAT_DIV_FN}({})", args.join(", ")),
        ScanForm::ExactQuotient => format!("({} * {})", args[0], args[1]),
        ScanForm::Sign => cast(&format!("signum({})", args[0]), ExasolType::decimal(1, 0))?,
        ScanForm::Infix(operator) => infix_sql(operator, args),
        ScanForm::Negation => negation_sql(args),
        ScanForm::InterleavedCase => interleaved_case_sql(args),
        ScanForm::DatePart(field) => format!("date_part('{field}', {})", args[0]),
        ScanForm::DateTrunc => format!("date_trunc({})", args.join(", ")),
        ScanForm::Rewrite(rewrite) => scalar_rewrite(rewrite, call, args)?,
        ScanForm::Folded => return Err(unfolded_clock(call)),
    })
}

fn scalar_rewrite(
    rewrite: ScanRewrite,
    call: &ScalarCall,
    args: &[String],
) -> Result<String, UdfError> {
    let name = call.name();
    Ok(match rewrite {
        ScanRewrite::Replace => {
            let (subject, search) = (&args[0], &args[1]);
            let replacement = args.get(2).map_or("NULL", String::as_str);
            format!(
                "CASE WHEN {search} IS NULL THEN {subject} ELSE replace({subject}, {search}, coalesce({replacement}, '')) END"
            )
        }
        ScanRewrite::Strpos { subject } => {
            // A decline: Exasol sends a start or an occurrence argument as it stands.
            if args.len() != 2 {
                return Err(UdfError::User(format!(
                    "function_scalar {name} renders exactly 2 arguments, got {}",
                    args.len()
                )));
            }
            format!("strpos({}, {})", args[subject], args[1 - subject])
        }
        ScanRewrite::Substr => {
            let (subject, start) = (&args[0], &args[1]);
            let from_end = format!("character_length({subject}) + {start}");
            // The scan types integer arithmetic as a decimal, and `substr` takes only an Int64.
            let position = format!(
                "CAST(CASE WHEN {start} > 0 THEN {start} WHEN {start} = 0 THEN 1 \
                 WHEN {from_end} >= 0 THEN {from_end} + 1 END AS BIGINT)"
            );
            match args.get(2) {
                Some(length) => format!("substr({subject}, {position}, {length})"),
                None => format!("substr({subject}, {position})"),
            }
        }
        ScanRewrite::NullGuarded(function) => {
            let guard = args
                .iter()
                .map(|a| format!("{a} IS NULL"))
                .collect::<Vec<_>>()
                .join(" OR ");
            format!(
                "CASE WHEN {guard} THEN NULL ELSE {function}({}) END",
                args.join(", ")
            )
        }
        ScanRewrite::NullIf => format!("nullif({}, {})", args[0], args[1]),
        ScanRewrite::NullIfZero => format!("nullif({}, 0)", args[0]),
        ScanRewrite::ZeroIfNull => format!("coalesce({}, 0)", args[0]),
        ScanRewrite::Second => {
            return Err(UdfError::User(
                "SECOND renders only as a one-argument call, whose argument's precision gives its fraction".into(),
            ));
        }
        ScanRewrite::DaysBetween => {
            format!("(CAST({} AS DATE) - CAST({} AS DATE))", args[0], args[1])
        }
        ScanRewrite::EpochDifference { .. } => {
            return Err(UdfError::User(format!(
                "{name} renders only through the typed pass, whose argument precisions give its scale"
            )));
        }
        ScanRewrite::ToDate => {
            let pattern = strftime_argument(FormatTarget::Date, call)?;
            format!("to_date({}, '{pattern}')", args[0])
        }
        ScanRewrite::ToTimestamp => {
            let pattern = strftime_argument(FormatTarget::Timestamp, call)?;
            let digits = args.get(2).ok_or_else(|| {
                UdfError::User(format!("function_scalar {name} carries no typed digits"))
            })?;
            format!("{TO_TIMESTAMP_FN}({}, '{pattern}', {digits})", args[0])
        }
    })
}
