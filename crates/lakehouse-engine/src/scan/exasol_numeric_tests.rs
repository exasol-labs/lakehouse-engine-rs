use super::*;
use crate::scan::raised_failure::session_raised_failure;
use crate::scan::scan_session_context;
use arrow::array::{
    Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{Field, Schema};
use arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionConfig;

const BIG: i64 = 4_000_000_000_000_000_000;

/// `n` holds `BIG` behind its NULL, so only a kernel that skips NULL slots passes.
fn session() -> SessionContext {
    let ctx = scan_session_context(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("l", DataType::Int64, true),
        Field::new("n", DataType::Int64, true),
        Field::new("d", DataType::Float64, true),
        Field::new("dec36", DataType::Decimal128(36, 6), true),
        Field::new("f", DataType::Float32, true),
        Field::new("i", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(BIG), Some(3), None])),
            Arc::new(Int64Array::new(
                vec![1, 2, BIG].into(),
                Some(NullBuffer::from(vec![true, true, false])),
            )),
            Arc::new(Float64Array::from(vec![1e300, 0.1, 1e-20])),
            Arc::new(
                Decimal128Array::from(vec![10i128.pow(35), 100_000, 1])
                    .with_precision_and_scale(36, 6)
                    .unwrap(),
            ),
            Arc::new(Float32Array::from(vec![None, Some(0.5), Some(-2.5)])),
            Arc::new(Int32Array::from(vec![
                Some(1_741_606_366),
                Some(1),
                Some(2),
            ])),
        ],
    )
    .unwrap();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
    )
    .unwrap();
    ctx
}

async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap()))
        .collect()
}

/// Scenario: Exact arithmetic and SUM do not wrap
#[tokio::test]
async fn exact_results_take_exasols_type_and_do_not_wrap() {
    let ctx = session();
    for (sql, expected) in [
        (
            "SELECT arrow_typeof(l * 100) FROM t LIMIT 1",
            "Decimal128(22, 0)",
        ),
        (
            "SELECT arrow_typeof(l * l) FROM t LIMIT 1",
            "Decimal128(38, 0)",
        ),
        (
            "SELECT arrow_typeof(dec36 + l) FROM t LIMIT 1",
            "Decimal128(37, 6)",
        ),
        (
            "SELECT arrow_typeof(SUM(dec36)) FROM t",
            "Decimal256(46, 6)",
        ),
        (
            "SELECT CAST(l * 3 AS VARCHAR) FROM t LIMIT 1",
            "12000000000000000000",
        ),
        (
            "SELECT CAST(-l - l AS VARCHAR) FROM t LIMIT 1",
            "-8000000000000000000",
        ),
        (
            "SELECT CAST(SUM(l) AS VARCHAR) FROM t",
            "4000000000000000003",
        ),
        (
            "SELECT CAST(SUM(l * 3) AS VARCHAR) FROM t",
            "12000000000000000009",
        ),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

/// Scenario: DOUBLE combined with an exact number evaluates in DOUBLE
#[tokio::test]
async fn double_meets_decimal_in_double() {
    let ctx = session();
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM t WHERE d = 0.1", "1"),
        ("SELECT COUNT(*) FROM t WHERE dec36 > d", "1"),
        ("SELECT COUNT(*) FROM t WHERE d IN (dec36, 0.1)", "1"),
        ("SELECT COUNT(*) FROM t WHERE d BETWEEN 0 AND dec36", "2"),
        (
            "SELECT arrow_typeof(CASE WHEN l > 3 THEN dec36 ELSE d END) FROM t LIMIT 1",
            "Float64",
        ),
        (
            "SELECT arrow_typeof(greatest(dec36, d)) FROM t LIMIT 1",
            "Float64",
        ),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

/// Scenario: DOUBLE combined with an exact number evaluates in DOUBLE
#[tokio::test]
async fn a_32_bit_float_meets_an_integer_in_double() {
    // Float32 holds no integer past 2^24 exactly, where Exasol's DOUBLE holds it.
    let ctx = session();
    for (sql, expected) in [
        (
            "SELECT arrow_typeof(coalesce(f, i)) FROM t LIMIT 1",
            "Float64",
        ),
        (
            "SELECT coalesce(f, i) * 2 + 1 FROM t LIMIT 1",
            "3483212733.0",
        ),
        (
            "SELECT arrow_typeof(CASE WHEN l > 3 THEN f ELSE i END) FROM t LIMIT 1",
            "Float64",
        ),
        ("SELECT COUNT(*) FROM t WHERE i IN (f, 1741606366)", "1"),
        ("SELECT COUNT(*) FROM t WHERE i > f", "2"),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

/// Scenario: Wide exact operands compare exactly and combine in DOUBLE
#[tokio::test]
async fn wide_exact_operands_compare_exactly_and_combine_in_double() {
    let ctx = session();
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM t WHERE dec36 < l * l", "2"),
        ("SELECT COUNT(*) FROM t WHERE dec36 > l * l", "0"),
        ("SELECT COUNT(*) FROM t WHERE dec36 IN (l * l, 0.1)", "1"),
        (
            "SELECT COUNT(*) FROM t WHERE dec36 BETWEEN 0 AND l * l",
            "2",
        ),
        (
            "SELECT COUNT(*) FROM t WHERE CASE l * l WHEN dec36 THEN 1 ELSE 0 END = 0",
            "3",
        ),
        (
            "SELECT arrow_cast(1000000000000000, 'Int64') * arrow_cast(1000000000000000, 'Int64') \
             > CAST(999999999999999999999999999999.999999 AS DECIMAL(36,6))",
            "true",
        ),
        (
            "SELECT arrow_typeof(coalesce(dec36, l * l)) FROM t LIMIT 1",
            "Float64",
        ),
        (
            "SELECT arrow_typeof(CASE WHEN l > 3 THEN l * l ELSE dec36 END) FROM t LIMIT 1",
            "Float64",
        ),
        (
            "SELECT arrow_typeof(coalesce(dec36, l)) FROM t LIMIT 1",
            "Decimal128(36, 6)",
        ),
        (
            "SELECT arrow_typeof(coalesce(l * l, 0)) FROM t LIMIT 1",
            "Decimal128(38, 0)",
        ),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

/// Scenario: Exact overflow raises Exasol's numeric value out of range
#[tokio::test]
async fn overflow_past_128_bits_raises_and_is_recorded_on_the_session() {
    let ctx = session();
    assert_eq!(session_raised_failure(&ctx), None);
    assert_eq!(
        rows(
            &ctx,
            "SELECT CAST(l * l * 10 - l * l * 10 AS VARCHAR) FROM t WHERE l > 3"
        )
        .await,
        ["0"],
        "an intermediate past 36 digits that fits 128 bits must not raise"
    );
    assert_eq!(
        rows(&ctx, "SELECT CAST(n * n * 100 AS VARCHAR) FROM t").await,
        ["100", "400", ""],
        "a NULL slot's value must not raise"
    );

    ctx.sql("SELECT l * l * 100 FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .expect_err("BIG * BIG * 100 exceeds 128 bits");

    assert!(
        session_raised_failure(&ctx)
            .is_some_and(|o| o.starts_with("data exception - numeric value out of range"))
    );
}

#[tokio::test]
async fn div_truncates_toward_zero_over_the_full_integer_range() {
    let ctx = session();
    for (sql, expected) in [
        ("SELECT CAST(vs_checked_int_div(-7, 2) AS VARCHAR)", "-3"),
        ("SELECT CAST(vs_checked_int_div(7, -2) AS VARCHAR)", "-3"),
        ("SELECT CAST(vs_checked_int_div(-7, -2) AS VARCHAR)", "3"),
        (
            "SELECT CAST(vs_checked_int_div(arrow_cast('-9223372036854775808', 'Int64'), -1) \
             AS VARCHAR)",
            "9223372036854775808",
        ),
        (
            "SELECT CAST(vs_checked_int_div(arrow_cast('18446744073709551615', 'UInt64'), 1) \
             AS VARCHAR)",
            "18446744073709551615",
        ),
        (
            "SELECT CAST(vs_checked_int_div(arrow_cast('999999999999999999999999999999999999', \
             'Decimal128(36, 0)'), 7) AS VARCHAR)",
            "142857142857142857142857142857142857",
        ),
        (
            "SELECT CAST(vs_checked_int_div(n, 0) AS VARCHAR) FROM t WHERE l IS NULL",
            "",
        ),
        ("SELECT CAST(vs_checked_int_div(NULL, 0) AS VARCHAR)", ""),
        (
            "SELECT CAST(vs_checked_int_div(l, NULL) AS VARCHAR) FROM t LIMIT 1",
            "",
        ),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

#[tokio::test]
async fn div_takes_the_numerator_precision_whatever_the_divisor() {
    let ctx = session();
    for (sql, expected) in [
        (
            "SELECT arrow_typeof(vs_checked_int_div(arrow_cast(7, 'Int16'), arrow_cast(2, 'UInt64')))",
            "Decimal128(5, 0)",
        ),
        (
            "SELECT arrow_typeof(vs_checked_int_div(l, arrow_cast(2, 'Int8'))) FROM t LIMIT 1",
            "Decimal128(19, 0)",
        ),
        (
            "SELECT arrow_typeof(vs_checked_int_div(NULL, l)) FROM t LIMIT 1",
            "Decimal128(1, 0)",
        ),
    ] {
        assert_eq!(rows(&ctx, sql).await, [expected], "{sql}");
    }
}

#[tokio::test]
async fn div_by_zero_raises_and_is_recorded_on_the_session() {
    for sql in [
        "SELECT vs_checked_int_div(l, l - l) FROM t",
        "SELECT vs_checked_int_div(l - l, l - l) FROM t",
    ] {
        let ctx = session();
        ctx.sql(sql).await.unwrap().collect().await.expect_err(sql);

        assert_eq!(
            session_raised_failure(&ctx).as_deref(),
            Some("data exception - division by zero in vs_checked_int_div"),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn div_refuses_a_non_integer_operand_at_planning() {
    let ctx = session();
    for sql in [
        "SELECT vs_checked_int_div(dec36, 2) FROM t",
        "SELECT vs_checked_int_div(l, d) FROM t",
    ] {
        let error = ctx.sql(sql).await.expect_err(sql).to_string();
        assert!(error.contains("divides integers only"), "{sql}: {error}");
    }
}

/// The deepest nesting of scalar function calls in `expr`.
fn call_depth(expr: &Expr) -> usize {
    let below = |args: &[Expr]| args.iter().map(call_depth).max().unwrap_or(0);
    match expr {
        Expr::ScalarFunction(call) => 1 + below(&call.args),
        Expr::Alias(alias) => call_depth(&alias.expr),
        Expr::Cast(cast) => call_depth(&cast.expr),
        _ => 0,
    }
}

/// Scenario: A long operator chain computes in the scan
#[test]
fn an_exact_operator_chain_plans_as_one_call() {
    // The scan plans on a stack it grows; a 1,000-deep expression outgrows a test thread's.
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(plans_an_exact_chain_as_one_call());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn plans_an_exact_chain_as_one_call() {
    let ctx = session();
    let sum = format!("{} - i", vec!["i"; 1_000].join(" + "));
    let product = ["i"; 4].join(" * ");
    for (chain, expected) in [
        (&sum, ["1739864759634", "999", "1998"]),
        (
            &product,
            ["9200258162146839762525221059004113936", "1", "16"],
        ),
    ] {
        let sql = format!("SELECT CAST({chain} AS VARCHAR) FROM t");
        let df = ctx.sql(&sql).await.unwrap();
        let plan = ctx.state().optimize(df.logical_plan()).unwrap();
        let depth = plan.expressions().iter().map(call_depth).max().unwrap_or(0);
        assert_eq!(depth, 1, "{chain}: one call, not one per operator");
        assert_eq!(rows(&ctx, &sql).await, expected, "{chain}");
    }
}

/// Scenario: A long operator chain computes in the scan
#[tokio::test]
async fn a_chain_rescales_and_checks_its_scale_at_each_step() {
    let ctx = session();
    assert_eq!(
        rows(&ctx, "SELECT arrow_typeof(l + l + dec36) FROM t LIMIT 1").await,
        ["Decimal128(37, 6)"],
        "(19,0) + (19,0) is (20,0), and (20,0) + (36,6) is (37,6)"
    );
    assert_eq!(
        rows(&ctx, "SELECT CAST(l + l + dec36 AS VARCHAR) FROM t").await,
        ["100000000008000000000000000000.000000", "6.100000", ""]
    );
    let error = ctx
        .sql(
            "SELECT dec36 * dec36 * dec36 * dec36 * dec36 * dec36 * CAST(0.1 AS DECIMAL(2, 1)) \
             FROM t",
        )
        .await
        .unwrap()
        .collect()
        .await
        .expect_err("the seventh factor takes the scale to 37, past Exasol's 36");
    assert!(
        error.to_string().contains("needs a too big scale"),
        "{error}"
    );
}
