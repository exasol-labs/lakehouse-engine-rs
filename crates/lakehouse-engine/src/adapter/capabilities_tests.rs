use super::*;
use crate::adapter::pushdown::test_support::{agg_item_expr, col, pushdown_request, scalar_fn};
use crate::types::exasol_type::ExasolType;

fn has_disallowed_join_capability(cap_strs: &[&str]) -> bool {
    cap_strs.iter().any(|c| {
        c.contains("CARTESIAN")
            || *c == "JOIN_TYPE_RIGHT_OUTER"
            || *c == "JOIN_TYPE_FULL_OUTER"
            || *c == "JOIN_CONDITION_ALL"
    })
}

#[test]
fn capabilities_are_assembled_without_the_catalog_kind() {
    let _capabilities: &[&str] = CAPABILITIES;
    let _response_builder: fn(Option<&str>) -> Json = get_capabilities_response;
}

#[test]
fn reports_group_by_capabilities() {
    let cap_strs = advertised_names(None);

    assert!(
        cap_strs.contains(&"AGGREGATE_GROUP_BY_COLUMN"),
        "AGGREGATE_GROUP_BY_COLUMN must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"AGGREGATE_GROUP_BY_EXPRESSION"),
        "AGGREGATE_GROUP_BY_EXPRESSION must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"AGGREGATE_GROUP_BY_TUPLE"),
        "AGGREGATE_GROUP_BY_TUPLE must be advertised: {cap_strs:?}"
    );

    let (multi_key_group_by, scan) = pushdown_request(
        "T",
        &[
            ("REGION", ExasolType::WIDEST_VARCHAR),
            ("YEAR", ExasolType::WIDEST_VARCHAR),
        ],
    )
    .group_by(vec![col("REGION"), col("YEAR")])
    .column(col("REGION"))
    .count_star()
    .column(col("YEAR"))
    .build_scanned();
    let detection = crate::adapter::pushdown::detect_group_by_aggregates(&multi_key_group_by, scan)
        .expect("multi-key GROUP BY must be detected by the backing pushdown path");
    assert_eq!(
        detection.group_keys.len(),
        2,
        "backing path must detect both tuple group keys: {:?}",
        detection.group_keys
    );
    assert_eq!(
        detection.aggregates.plans.len(),
        1,
        "backing path must detect the aggregate over the tuple keys: {:?}",
        detection.aggregates.plans
    );

    assert!(
        cap_strs.contains(&"FN_AGG_COUNT_DISTINCT"),
        "FN_AGG_COUNT_DISTINCT must be advertised: {cap_strs:?}"
    );

    assert!(
        !has_disallowed_join_capability(&cap_strs),
        "right/full outer, all-condition, and Cartesian join capabilities must not be advertised: {cap_strs:?}"
    );
}

/// Scenario: Adapter reports its pushdown capabilities
/// Scenario: ISO week capability is advertised so WEEK expressions push down
/// Scenario: Unsupported date functions fall through as unsupported nodes
#[test]
fn reports_audited_capability_set() {
    let cap_strs = advertised_names(None);

    for name in &[
        "FN_PRED_LIKE_ESCAPE",
        "LITERAL_TIMESTAMP_UTC",
        "SELECTLIST_EXPRESSIONS",
        "AGGREGATE_HAVING",
        "AGGREGATE_GROUP_BY_TUPLE",
        "FN_AGG_COUNT_DISTINCT",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &["FN_CAST", "FN_NEG", "FN_WEEK"] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_ADD_DAYS",
        "FN_ADD_HOURS",
        "FN_ADD_MINUTES",
        "FN_ADD_WEEKS",
        "FN_DAYS_BETWEEN",
        "FN_HOURS_BETWEEN",
        "FN_MINUTES_BETWEEN",
        "FN_SECONDS_BETWEEN",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_CURRENT_DATE",
        "FN_CURRENT_TIMESTAMP",
        "FN_LOCALTIMESTAMP",
        "FN_SYSDATE",
        "FN_SYSTIMESTAMP",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_TO_CHAR",
        "FN_TO_NUMBER",
        "FN_PRED_REGEXP_LIKE",
        "FN_REGEXP_REPLACE",
        "FN_REGEXP_SUBSTR",
        "FN_REGEXP_INSTR",
        "FN_REGEXP_COUNT",
        "FN_ADD_SECONDS",
        "FN_ADD_MONTHS",
        "FN_ADD_YEARS",
        "FN_MONTHS_BETWEEN",
        "FN_YEARS_BETWEEN",
        "FN_DAYOFWEEK",
        "FN_LAST_DAY",
        "FN_CONVERT_TZ",
        "FN_DBTIMEZONE",
        "FN_SESSIONTIMEZONE",
        "FN_CURRENT_USER",
        "FN_SYS_GUID",
        "FN_CURRENT_SCHEMA",
        "LITERAL_INTERVAL",
    ] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised: {cap_strs:?}"
        );
    }
    assert!(
        !cap_strs.iter().any(|name| name.starts_with("FN_ST_")),
        "no geospatial FN_ST_* capability may be advertised: {cap_strs:?}"
    );

    // Issue #108: Exasol bit functions use the unsigned 64-bit domain; DataFusion's
    // bit operators are signed and its `>>` sign-extends.
    for name in &[
        "FN_BIT_AND",
        "FN_BIT_OR",
        "FN_BIT_XOR",
        "FN_BIT_LSHIFT",
        "FN_BIT_RSHIFT",
    ] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised (issue #108, unsigned-domain divergence): {cap_strs:?}"
        );
    }
    for name in &[
        "FN_BIT_NOT",
        "FN_BIT_LROTATE",
        "FN_BIT_RROTATE",
        "FN_BIT_CHECK",
        "FN_BIT_SET",
        "FN_BIT_TO_NUM",
    ] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised (issue #108, no DataFusion builtin): {cap_strs:?}"
        );
    }

    for name in &["FN_ADD", "FN_SUB", "FN_MULT", "FN_FLOAT_DIV", "FN_DIV"] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_ABS",
        "FN_ACOS",
        "FN_ASIN",
        "FN_ATAN",
        "FN_ATAN2",
        "FN_CEIL",
        "FN_COS",
        "FN_COSH",
        "FN_COT",
        "FN_DEGREES",
        "FN_EXP",
        "FN_FLOOR",
        "FN_LN",
        "FN_LOG",
        "FN_MOD",
        "FN_POWER",
        "FN_RADIANS",
        "FN_ROUND",
        "FN_SIGN",
        "FN_SIN",
        "FN_SINH",
        "FN_SQRT",
        "FN_TAN",
        "FN_TANH",
        "FN_TRUNC",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_ASCII",
        "FN_CHR",
        "FN_CONCAT",
        "FN_INITCAP",
        "FN_INSTR",
        "FN_LEFT",
        "FN_LENGTH",
        "FN_LOCATE",
        "FN_LOWER",
        "FN_LPAD",
        "FN_LTRIM",
        "FN_OCTET_LENGTH",
        "FN_REPEAT",
        "FN_REPLACE",
        "FN_REVERSE",
        "FN_RIGHT",
        "FN_RPAD",
        "FN_RTRIM",
        "FN_SUBSTR",
        "FN_TRANSLATE",
        "FN_TRIM",
        "FN_UNICODE",
        "FN_UNICODECHR",
        "FN_UPPER",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_DATE_TRUNC",
        "FN_DAY",
        "FN_EXTRACT",
        "FN_HOUR",
        "FN_MINUTE",
        "FN_MONTH",
        "FN_SECOND",
        "FN_TO_DATE",
        "FN_TO_TIMESTAMP",
        "FN_YEAR",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_CASE",
        "FN_GREATEST",
        "FN_LEAST",
        "FN_NULLIFZERO",
        "FN_ZEROIFNULL",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_AGG_STDDEV",
        "FN_AGG_STDDEV_POP",
        "FN_AGG_STDDEV_SAMP",
        "FN_AGG_VARIANCE",
        "FN_AGG_VAR_POP",
        "FN_AGG_VAR_SAMP",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &["FN_PRED_GREATER", "FN_PRED_GREATEREQUAL"] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised: {cap_strs:?}"
        );
    }

    for name in &["FN_AGG_MEDIAN", "FN_AGG_APPROXIMATE_COUNT_DISTINCT"] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised: {cap_strs:?}"
        );
    }
    let has_listagg = cap_strs
        .iter()
        .any(|c| c.contains("LISTAGG") || c.contains("GROUP_CONCAT"));
    assert!(
        !has_listagg,
        "LISTAGG/GROUP_CONCAT must not be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"ORDER_BY_COLUMN"),
        "ORDER_BY_COLUMN must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"LIMIT_WITH_OFFSET"),
        "LIMIT_WITH_OFFSET must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"JOIN")
            && cap_strs.contains(&"JOIN_TYPE_INNER")
            && cap_strs.contains(&"JOIN_CONDITION_EQUI"),
        "inner equi-join capabilities must be advertised: {cap_strs:?}"
    );
    assert!(
        !has_disallowed_join_capability(&cap_strs),
        "right/full outer, all-condition, and Cartesian join capabilities must not be advertised: {cap_strs:?}"
    );

    if cap_strs.contains(&"AGGREGATE_GROUP_BY_TUPLE") {
        assert!(
            cap_strs.contains(&"AGGREGATE_GROUP_BY_COLUMN")
                && cap_strs.contains(&"AGGREGATE_GROUP_BY_EXPRESSION"),
            "TUPLE group-by must not be advertised without its single-key backing capabilities: {cap_strs:?}"
        );
    }
}

#[test]
fn advertises_order_by_column_and_expression() {
    let cap_strs = advertised_names(None);

    assert!(
        cap_strs.contains(&"ORDER_BY_COLUMN"),
        "ORDER_BY_COLUMN must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"ORDER_BY_EXPRESSION"),
        "ORDER_BY_EXPRESSION must be advertised: {cap_strs:?}"
    );
}

#[test]
fn reports_projection_filter_and_limit_capabilities() {
    let cap_strs = advertised_names(None);

    assert!(cap_strs.contains(&"SELECTLIST_PROJECTION"));
    assert!(cap_strs.contains(&"FILTER_EXPRESSIONS"));
    assert!(cap_strs.contains(&"LIMIT"));

    assert_eq!(get_capabilities_response(None)["type"], "getCapabilities");
}

/// Scenario: Adapter advertises aggregate pushdown for supported functions
#[test]
fn reports_supported_aggregate_capabilities() {
    let cap_strs = advertised_names(None);

    for name in &["FN_ADD", "FN_SUB", "FN_MULT", "FN_FLOAT_DIV"] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "AGGREGATE_SINGLE_GROUP",
        "FN_AGG_COUNT",
        "FN_AGG_COUNT_STAR",
        "FN_AGG_SUM",
        "FN_AGG_MIN",
        "FN_AGG_MAX",
        "FN_AGG_AVG",
        "FN_AGG_COUNT_DISTINCT",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "AGGREGATE_GROUP_BY_COLUMN",
        "AGGREGATE_GROUP_BY_EXPRESSION",
        "AGGREGATE_GROUP_BY_TUPLE",
        "AGGREGATE_HAVING",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "FN_AGG_STDDEV",
        "FN_AGG_STDDEV_POP",
        "FN_AGG_STDDEV_SAMP",
        "FN_AGG_VARIANCE",
        "FN_AGG_VAR_POP",
        "FN_AGG_VAR_SAMP",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    assert!(
        cap_strs.contains(&"AGGREGATE_GROUP_BY_COLUMN")
            && cap_strs.contains(&"AGGREGATE_GROUP_BY_EXPRESSION"),
        "TUPLE group-by must be backed by single-key GROUP BY capabilities: {cap_strs:?}"
    );

    assert!(
        !has_disallowed_join_capability(&cap_strs),
        "right/full outer, all-condition, and Cartesian join capabilities must not be advertised: {cap_strs:?}"
    );

    assert!(cap_strs.contains(&"SELECTLIST_PROJECTION"));
    assert!(cap_strs.contains(&"FILTER_EXPRESSIONS"));
    assert!(cap_strs.contains(&"LIMIT"));
}

#[test]
fn capabilities_advertise_count_distinct() {
    let cap_strs = advertised_names(None);

    assert!(
        cap_strs.contains(&"FN_AGG_COUNT_DISTINCT"),
        "FN_AGG_COUNT_DISTINCT must be advertised: {cap_strs:?}"
    );
    assert!(
        cap_strs.contains(&"AGGREGATE_SINGLE_GROUP"),
        "single-group COUNT(DISTINCT) requires AGGREGATE_SINGLE_GROUP: {cap_strs:?}"
    );
}

#[test]
fn cast_neg_week_introduce_no_join_capability() {
    let cap_strs = advertised_names(None);

    let join_caps: Vec<&&str> = cap_strs.iter().filter(|c| c.starts_with("JOIN")).collect();
    assert_eq!(
        join_caps,
        vec![
            &"JOIN",
            &"JOIN_TYPE_INNER",
            &"JOIN_TYPE_LEFT_OUTER",
            &"JOIN_CONDITION_EQUI"
        ],
        "join capability set must remain exactly the inner and left outer equi-join contract: {cap_strs:?}"
    );
    assert!(
        !has_disallowed_join_capability(&cap_strs),
        "right/full outer, all-condition, and Cartesian join capabilities must not be advertised: {cap_strs:?}"
    );
}

#[test]
fn advertises_inner_and_left_outer_equi_join_capabilities() {
    let cap_strs = advertised_names(None);

    for name in &[
        "JOIN",
        "JOIN_TYPE_INNER",
        "JOIN_TYPE_LEFT_OUTER",
        "JOIN_CONDITION_EQUI",
    ] {
        assert!(
            cap_strs.contains(name),
            "{name} must be advertised: {cap_strs:?}"
        );
    }

    for name in &[
        "JOIN_TYPE_RIGHT_OUTER",
        "JOIN_TYPE_FULL_OUTER",
        "JOIN_CONDITION_ALL",
    ] {
        assert!(
            !cap_strs.contains(name),
            "{name} must NOT be advertised: {cap_strs:?}"
        );
    }

    let has_cartesian = cap_strs.iter().any(|c| c.contains("CARTESIAN"));
    assert!(
        !has_cartesian,
        "Cartesian-product capabilities must not be advertised: {cap_strs:?}"
    );
}

#[test]
fn reports_capabilities_includes_inner_join() {
    let cap_strs = advertised_names(None);

    assert!(
        cap_strs.contains(&"JOIN")
            && cap_strs.contains(&"JOIN_TYPE_INNER")
            && cap_strs.contains(&"JOIN_CONDITION_EQUI"),
        "inner equi-join capabilities must be advertised: {cap_strs:?}"
    );

    assert!(cap_strs.contains(&"SELECTLIST_PROJECTION"));
    assert!(cap_strs.contains(&"FILTER_EXPRESSIONS"));
    assert!(cap_strs.contains(&"LIMIT"));
    assert!(cap_strs.contains(&"AGGREGATE_SINGLE_GROUP"));
    assert!(cap_strs.contains(&"AGGREGATE_GROUP_BY_COLUMN"));
}

/// Backticked spans of a markdown table row that are entirely one uppercase
/// identifier; example SQL and prose spans never qualify.
fn identifier_spans(row: &str) -> Vec<&str> {
    row.split('`')
        .skip(1)
        .step_by(2)
        .filter(|span| {
            span.starts_with(|c: char| c.is_ascii_uppercase())
                && span
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        })
        .collect()
}

/// `docs/capabilities.md` lists exactly the advertised set above its
/// "Handled by Exasol" heading.
#[test]
fn capabilities_doc_lists_exactly_the_advertised_set() {
    let doc = include_str!("../../../../docs/capabilities.md");
    let advertised_part = doc
        .split_once("## Handled by Exasol")
        .map(|(above, _)| above)
        .expect("docs/capabilities.md must have a `## Handled by Exasol` section");

    let documented: std::collections::BTreeSet<&str> = advertised_part
        .lines()
        .filter(|line| line.starts_with('|'))
        .flat_map(identifier_spans)
        .collect();
    let advertised: std::collections::BTreeSet<&str> = CAPABILITIES.iter().copied().collect();

    let missing_from_doc: Vec<&&str> = advertised.difference(&documented).collect();
    let not_advertised: Vec<&&str> = documented.difference(&advertised).collect();
    assert!(
        missing_from_doc.is_empty() && not_advertised.is_empty(),
        "docs/capabilities.md drifted from CAPABILITIES: advertised but undocumented \
         {missing_from_doc:?}; documented but not advertised {not_advertised:?}"
    );
}

/// The names a `getCapabilities` answer lists, each an entry of [`CAPABILITIES`].
fn advertised_names(excluded: Option<&str>) -> Vec<&'static str> {
    get_capabilities_response(excluded)["capabilities"]
        .as_array()
        .expect("capabilities array")
        .iter()
        .map(|c| {
            let name = c.as_str().expect("capability name");
            *CAPABILITIES
                .iter()
                .find(|&&known| known == name)
                .unwrap_or_else(|| panic!("{name} is not in CAPABILITIES"))
        })
        .collect()
}

fn full_list_without(withheld: &[&str]) -> Vec<&'static str> {
    CAPABILITIES
        .iter()
        .copied()
        .filter(|c| !withheld.contains(c))
        .collect()
}

#[test]
fn excluded_capabilities_are_withheld_in_advertised_order() {
    let cases: [(Option<&str>, &[&str]); 10] = [
        (
            Some(" FN_PRED_LIKE ,, FN_AGG_COUNT_DISTINCT,"),
            &["FN_PRED_LIKE", "FN_AGG_COUNT_DISTINCT"],
        ),
        (
            Some("FN_AGG_COUNT_DISTINCT,FN_PRED_LIKE"),
            &["FN_PRED_LIKE", "FN_AGG_COUNT_DISTINCT"],
        ),
        (Some("LIMIT_WITH_OFFSET"), &["LIMIT_WITH_OFFSET"]),
        (Some("fn_pred_like"), &[]),
        (Some("FN_PRED_LIK"), &[]),
        (Some("NO_SUCH_CAPABILITY, FN_PRED_LIKE"), &["FN_PRED_LIKE"]),
        (None, &[]),
        (Some(""), &[]),
        (Some(" , "), &[]),
        (Some(",,"), &[]),
    ];

    for (value, withheld) in cases {
        assert_eq!(
            advertised_names(value),
            full_list_without(withheld),
            "{value:?}"
        );
    }
}

/// The request parse accepts only the functions it declares, so an advertised function it does
/// not declare would fail every query that uses it.
#[test]
fn every_advertised_function_parses_with_some_argument_count() {
    // These capabilities arrive as node types of their own, or as the COUNT aggregate.
    const NOT_A_CALL_NAME: [&str; 6] = [
        "FN_CAST",
        "FN_CASE",
        "FN_EXTRACT",
        "FN_JSON_VALUE",
        "FN_AGG_COUNT_STAR",
        "FN_AGG_COUNT_DISTINCT",
    ];
    let call = |capability: &str, count: usize| {
        let arguments = vec![col("A"); count];
        match capability.strip_prefix("FN_AGG_") {
            Some(name) => match arguments.first() {
                Some(argument) => agg_item_expr(name, argument.clone(), false),
                None => serde_json::json!({"type": "function_aggregate", "name": name}),
            },
            None => scalar_fn(&capability["FN_".len()..], arguments),
        }
    };
    let functions = CAPABILITIES.iter().filter(|capability| {
        capability.starts_with("FN_")
            && !capability.starts_with("FN_PRED_")
            && !NOT_A_CALL_NAME.contains(capability)
    });
    for capability in functions {
        let parses = (0..=4).any(|count| {
            let (request, _) = pushdown_request("T", &[("A", ExasolType::WIDEST_VARCHAR)])
                .filter(call(capability, count))
                .build_unchecked();
            vs_expression::parse_request(&request).is_ok()
        });
        assert!(parses, "no call of the advertised {capability} parses");
    }
}

// A row is not a capability: each capability is verified live before it is advertised.
#[test]
fn every_translated_scalar_function_is_advertised_or_listed_here() {
    let unadvertised: Vec<&str> = vs_expression::scalar_function_names()
        .filter(|name| !CAPABILITIES.contains(&format!("FN_{name}").as_str()))
        .collect();
    assert_eq!(unadvertised, ["NULLIF"]);
}
