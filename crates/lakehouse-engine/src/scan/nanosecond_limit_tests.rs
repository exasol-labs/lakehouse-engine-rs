use super::*;
use crate::scan::raised_failure::session_raised_failure;
use crate::scan::scan_session_context;
use arrow::array::{RecordBatch, TimestampMicrosecondArray, TimestampNanosecondArray};
use arrow::datatypes::{Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use std::sync::Arc;
use vs_expression::{ADD_DAYS_FN, TO_TIMESTAMP_FN};

const NANOS: &str = "Timestamp(Nanosecond, None)";

/// A scan session over table `T` with a microsecond column `US` and a nanosecond column `NS`.
fn session() -> SessionContext {
    let ctx = scan_session_context(SessionConfig::new(), Arc::default());
    let schema = Arc::new(Schema::new(vec![
        Field::new("US", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("NS", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMicrosecondArray::from(vec![
                253_402_214_400_000_000,
            ])),
            Arc::new(TimestampNanosecondArray::from(vec![
                1_704_067_200_000_000_001,
            ])),
        ],
    )
    .unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    ctx.register_table("T", Arc::new(table)).unwrap();
    ctx
}

/// The failure the scan session records for `sql`, which must fail.
async fn recorded_failure(sql: &str) -> String {
    let ctx = session();
    let outcome = match ctx.sql(sql).await {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };
    assert!(outcome.is_err(), "{sql} must fail");
    session_raised_failure(&ctx).unwrap_or_else(|| panic!("{sql} must record its failure"))
}

/// Whether the scan session plans `sql` without the guard refusing it.
async fn plans(sql: &str) -> Result<(), String> {
    let frame = session().sql(sql).await.map_err(|e| e.to_string())?;
    frame
        .create_physical_plan()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Scenario: Every failure at the nanosecond limit reports one message
#[tokio::test]
async fn every_nanosecond_limit_failure_reports_one_message() {
    let addition = recorded_failure(&format!(
        "SELECT {ADD_DAYS_FN}(CAST(arrow_cast('2262-04-11 00:00:00.000000001', '{NANOS}') AS TIMESTAMP(9)), 1)"
    ))
    .await;
    assert_eq!(
        addition,
        beyond_nanosecond_range("ADD_DAYS(2262-04-11 00:00:00.000000001, 1)", true)
    );
    let parse = recorded_failure(&format!(
        "SELECT {TO_TIMESTAMP_FN}('1600-01-01 00:00:00.000000001', '%Y-%m-%d %H:%M:%S%.f', 9)"
    ))
    .await;
    assert_eq!(
        parse,
        beyond_nanosecond_range("TO_TIMESTAMP of 1600-01-01 00:00:00.000000001", false)
    );
    let guard = recorded_failure("SELECT CAST(\"US\" AS TIMESTAMP(9)) FROM T").await;
    assert_eq!(guard, conversion_to_nanoseconds("t.US"));

    for (message, class, bound) in [
        (
            &addition,
            DATETIME_OVERFLOW,
            "after 2262-04-11 23:47:16.854775807",
        ),
        (
            &parse,
            DATETIME_UNDERFLOW,
            "before 1677-09-21 00:12:43.145224192",
        ),
        (
            &guard,
            DATETIME_OVERFLOW,
            "1677-09-21 00:12:43.145224192 to 2262-04-11 23:47:16.854775807",
        ),
    ] {
        assert!(message.starts_with(&format!("{class};")), "{message}");
        assert!(message.contains(bound), "{message}");
        assert!(
            message.contains("computes TIMESTAMP(7) to TIMESTAMP(9) in nanoseconds"),
            "{message}"
        );
    }
}

/// Scenario: The scan refuses a plan that converts a coarser value to nanoseconds
#[tokio::test]
async fn the_guard_refuses_a_date_or_coarser_timestamp_cast_to_nanoseconds() {
    for sql in [
        "SELECT CAST(\"US\" AS TIMESTAMP(9)) FROM T".to_string(),
        "SELECT CAST(DATE '9999-12-31' AS TIMESTAMP(9))".to_string(),
        "SELECT \"US\" < \"NS\" FROM T".to_string(),
        "SELECT * FROM T WHERE DATE '0001-01-01' < \"NS\"".to_string(),
        "SELECT CASE WHEN TRUE THEN \"US\" ELSE \"NS\" END FROM T".to_string(),
        format!("SELECT arrow_cast(\"US\", '{NANOS}') FROM T"),
    ] {
        let refused = plans(&sql).await.expect_err(&sql);
        assert!(refused.contains(DATETIME_OVERFLOW), "{sql}: {refused}");
    }
}

/// Scenario: The scan refuses a plan that converts a coarser value to nanoseconds
#[tokio::test]
async fn the_guard_admits_nanosecond_sources() {
    let count = |column: &str, unit: u8| {
        format!("CAST(CAST(CAST(\"{column}\" AS TIMESTAMP({unit})) AS BIGINT) AS DECIMAL(19,0))")
    };
    for sql in [
        format!("SELECT * FROM T WHERE \"NS\" > arrow_cast('2024-01-01 00:00:00', '{NANOS}')"),
        "SELECT CAST(\"NS\" AS TIMESTAMP(9)) AS A, CAST(\"NS\" AS TIMESTAMP(6)) AS B FROM T"
            .to_string(),
        format!(
            "SELECT {TO_TIMESTAMP_FN}('2024-01-01 00:00:00.000000001', '%Y-%m-%d %H:%M:%S%.f', 9) < \"NS\" FROM T"
        ),
        format!(
            "SELECT * FROM T WHERE ({} * 1000) < {}",
            count("US", 6),
            count("NS", 9)
        ),
        "SELECT date_trunc('day', \"NS\"), \"US\" < CAST(\"NS\" AS TIMESTAMP(6)) FROM T"
            .to_string(),
    ] {
        plans(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}
