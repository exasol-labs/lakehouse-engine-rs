//! Pruning-only: every emitted predicate is implied by the user predicate. An untranslatable node
//! is dropped, widening the file set, and `NOT` negates only an exactly translated child.

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::scalar::ScalarValue;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::{Datum, PrimitiveType, Schema};
use vs_expression::{CompareOp, Expr};

use crate::scan::spec::LogicalField;

use super::literal::UTC;
use super::pruning_filter::{PruningFilter, StatisticsTarget};

/// Builds Iceberg predicates over the scanned schema's field names.
struct IcebergTarget;

impl StatisticsTarget for IcebergTarget {
    /// A field of the scanned schema, with its type.
    type Column = (Reference, PrimitiveType);
    type Predicate = Predicate;

    fn compare(
        &self,
        (reference, primitive): &Self::Column,
        comparison: CompareOp,
        literal: &ScalarValue,
    ) -> Option<Predicate> {
        let reference = reference.clone();
        let datum = datum(literal, primitive)?;
        Some(match comparison {
            CompareOp::Equal => reference.equal_to(datum),
            CompareOp::NotEqual => reference.not_equal_to(datum),
            CompareOp::Less => reference.less_than(datum),
            CompareOp::LessEqual => reference.less_than_or_equal_to(datum),
            CompareOp::Greater => reference.greater_than(datum),
            CompareOp::GreaterEqual => reference.greater_than_or_equal_to(datum),
        })
    }

    fn in_list(
        &self,
        (reference, primitive): &Self::Column,
        literals: &[ScalarValue],
    ) -> Option<Predicate> {
        let datums = literals
            .iter()
            .map(|literal| datum(literal, primitive))
            .collect::<Option<Vec<_>>>()?;
        Some(reference.clone().is_in(datums))
    }

    fn null_test(&self, (reference, _): &Self::Column, is_null: bool) -> Predicate {
        let reference = reference.clone();
        if is_null {
            reference.is_null()
        } else {
            reference.is_not_null()
        }
    }

    fn nan_test(&self, (reference, _): &Self::Column, is_nan: bool) -> Option<Predicate> {
        let reference = reference.clone();
        Some(if is_nan {
            reference.is_nan()
        } else {
            reference.is_not_nan()
        })
    }

    fn starts_with(&self, (reference, _): &Self::Column, prefix: String) -> Predicate {
        reference.clone().starts_with(Datum::string(prefix))
    }

    fn and(predicates: Vec<Predicate>) -> Predicate {
        balanced(predicates, Predicate::and).unwrap_or(Predicate::AlwaysTrue)
    }

    fn or(predicates: Vec<Predicate>) -> Predicate {
        balanced(predicates, Predicate::or).unwrap_or(Predicate::AlwaysFalse)
    }

    fn not(predicate: Predicate) -> Predicate {
        predicate.negate()
    }
}

/// Joins `predicates` pairwise into a tree of logarithmic depth. Iceberg junctions are binary and
/// the scan planner walks them recursively, so a left-deep chain of thousands of terms overflows
/// the adapter's stack.
fn balanced(
    mut predicates: Vec<Predicate>,
    join: fn(Predicate, Predicate) -> Predicate,
) -> Option<Predicate> {
    while predicates.len() > 1 {
        let mut pairs = predicates.into_iter();
        let mut joined = Vec::with_capacity(pairs.len().div_ceil(2));
        while let Some(left) = pairs.next() {
            joined.push(match pairs.next() {
                Some(right) => join(left, right),
                None => left,
            });
        }
        predicates = joined;
    }
    predicates.pop()
}

fn arrow_type(primitive: &PrimitiveType) -> Option<DataType> {
    let utc = || Some(UTC.into());
    Some(match primitive {
        PrimitiveType::Boolean => DataType::Boolean,
        PrimitiveType::Int => DataType::Int32,
        PrimitiveType::Long => DataType::Int64,
        PrimitiveType::Float => DataType::Float32,
        PrimitiveType::Double => DataType::Float64,
        PrimitiveType::Decimal { precision, scale } => {
            DataType::Decimal128(u8::try_from(*precision).ok()?, i8::try_from(*scale).ok()?)
        }
        PrimitiveType::Date => DataType::Date32,
        PrimitiveType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        PrimitiveType::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, utc()),
        PrimitiveType::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, None),
        PrimitiveType::TimestamptzNs => DataType::Timestamp(TimeUnit::Nanosecond, utc()),
        PrimitiveType::String => DataType::Utf8,
        PrimitiveType::Binary => DataType::Binary,
        PrimitiveType::Fixed(width) => DataType::FixedSizeBinary(i32::try_from(*width).ok()?),
        // No `uuid` arm: writers store `uuid` bounds in signed or unsigned order and iceberg-rust
        // reads them unsigned, so pruning could drop matching files (apache/iceberg#14216).
        _ => return None,
    })
}

fn datum(literal: &ScalarValue, primitive: &PrimitiveType) -> Option<Datum> {
    Some(match literal.clone() {
        ScalarValue::Boolean(Some(value)) => Datum::bool(value),
        ScalarValue::Int32(Some(value)) => Datum::int(value),
        ScalarValue::Int64(Some(value)) => Datum::long(value),
        ScalarValue::Float32(Some(value)) => Datum::float(value),
        ScalarValue::Float64(Some(value)) => Datum::double(value),
        // Built at the column's own precision and scale: binding refuses another scale.
        ScalarValue::Decimal128(Some(unscaled), ..) => {
            Datum::try_from_bytes(&unscaled.to_be_bytes(), primitive.clone()).ok()?
        }
        ScalarValue::Utf8(Some(value)) => Datum::string(value),
        ScalarValue::Date32(Some(days)) => Datum::date(days),
        ScalarValue::TimestampMicrosecond(Some(micros), None) => Datum::timestamp_micros(micros),
        ScalarValue::TimestampMicrosecond(Some(micros), Some(_)) => {
            Datum::timestamptz_micros(micros)
        }
        ScalarValue::TimestampNanosecond(Some(nanos), None) => Datum::timestamp_nanos(nanos),
        ScalarValue::TimestampNanosecond(Some(nanos), Some(_)) => Datum::timestamptz_nanos(nanos),
        ScalarValue::Binary(Some(bytes)) => Datum::binary(bytes),
        ScalarValue::FixedSizeBinary(_, Some(bytes)) => Datum::fixed(bytes),
        _ => return None,
    })
}

/// `None` means no constraint: the caller must pass all files, never none. `scanned` is the schema
/// the scan binds the predicate against; a column whose `declared` field id it lacks imposes none.
pub(super) fn to_iceberg_predicate(
    filter: &Expr,
    declared: &[LogicalField],
    scanned: &Schema,
) -> Option<Predicate> {
    // Bounds are stored by field id, so a filter column resolves through its declared field id
    // to the scanned field under that id: a rename must not prune by another field's bounds.
    let resolve = |column: &str| {
        let column = column.to_uppercase();
        let is_column = |field: &&LogicalField| field.name.to_uppercase() == column;
        let field_id = declared.iter().find(is_column)?.field_id?;
        let name = scanned.name_by_field_id(field_id)?;
        let primitive = scanned
            .field_by_id(field_id)?
            .field_type
            .as_primitive_type()?;
        let column = (Reference::new(name), primitive.clone());
        Some((column, arrow_type(primitive)))
    };
    PruningFilter::parse(filter, &resolve)
        .to_statistics(&IcebergTarget)
        .map(|translated| translated.predicate)
}

#[cfg(test)]
#[path = "iceberg_predicate_tests.rs"]
mod tests;
