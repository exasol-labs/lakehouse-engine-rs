use super::*;
use crate::scan::scan_session_context;
use arrow::array::{
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::datatypes::{TimestampMicrosecondType, TimestampMillisecondType};
use datafusion::prelude::SessionConfig;

#[test]
fn a_value_before_1970_floors_and_a_later_one_truncates_into_the_coarser_unit() {
    let micros: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
        Some(-1),
        Some(-1_500),
        Some(1_999),
        Some(-2_000),
        None,
    ]));
    let floored = floor_timestamps(&micros, 3).unwrap();
    let floored = floored.as_primitive::<TimestampMillisecondType>();
    assert_eq!(
        floored.iter().collect::<Vec<_>>(),
        vec![Some(-1), Some(-2), Some(1), Some(-2), None]
    );
}

/// The smallest nanosecond count floors to a microsecond count below it, which only a
/// microsecond result holds.
#[test]
fn a_floor_at_the_nanosecond_range_edge_lands_in_the_coarser_unit() {
    let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(i64::MIN)]));
    let floored = floor_timestamps(&nanos, 6).unwrap();
    assert_eq!(
        floored.as_primitive::<TimestampMicrosecondType>().value(0),
        i64::MIN.div_euclid(1_000)
    );
}

#[test]
fn a_unit_no_finer_than_the_digits_returns_the_values_unchanged() {
    let micros: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(-1_234_567)]));
    assert_eq!(
        floor_timestamps(&micros, 6).unwrap().as_ref(),
        micros.as_ref()
    );
    let seconds: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(-5)]));
    assert_eq!(
        floor_timestamps(&seconds, 3).unwrap().as_ref(),
        seconds.as_ref()
    );
    let millis: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![Some(-5)]));
    assert_eq!(
        floor_timestamps(&millis, 9).unwrap().as_ref(),
        millis.as_ref()
    );
}

#[tokio::test]
async fn the_scan_session_floors_a_rendered_call() {
    let ctx = scan_session_context(SessionConfig::new(), Arc::default());
    let sql = format!(
        "SELECT CAST({FLOOR_TIMESTAMP_FN}(arrow_cast('1969-12-31 23:59:59.999999', \
         'Timestamp(Microsecond, None)'), 3) AS TIMESTAMP(3)) AS t"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let column = batches[0]
        .column(0)
        .as_primitive::<TimestampMillisecondType>();
    assert_eq!(column.value(0), -1, "1969-12-31 23:59:59.999");
}
