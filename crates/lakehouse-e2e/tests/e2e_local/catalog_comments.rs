//! Seeds its own `e2e_comments` namespaces, so no other suite's enumeration lists their tables.

use crate::common::e2e_harness::*;
use crate::common::exasol_ws::ExaConn;
use crate::common::seed::{rest_replace_current_schema, seed_empty_table, set_comment_property};
use crate::common::stack::iceberg_catalog_url;
use crate::common::timestamp_precision::live_engine_version;
use crate::fixtures::stack;
use iceberg::spec::{NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, Type};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::OnceLock;

const NAMESPACE: &str = "e2e_comments";
const VS_NAME: &str = "COMMENTS_VS";
const REFRESH_NAMESPACE: &str = "e2e_comments_refresh";
const REFRESH_VS: &str = "COMMENTS_REFRESH_VS";

const TABLE_COMMENT: &str = "Orders placed online";
const ID_DOC: &str = "Order id";
const INFO_DOC: &str = "Shipping info";
const CITY_DOC: &str = "City name";
/// Exasol's comment limit, counted in characters.
const LIMIT: usize = 2000;

/// U+1F600 is one character but four UTF-8 bytes and two UTF-16 units, so a cut by any other
/// count than characters shows.
fn at_limit_text() -> String {
    format!("😀{}", "a".repeat(LIMIT - 1))
}

/// Exasol 8 stores no table comment an adapter declares, while column comments work on
/// every supported version.
fn stored_table_comment(conn: &mut ExaConn, declared: impl Into<Value>) -> Value {
    if live_engine_version(conn).starts_with("8.") {
        Value::Null
    } else {
        declared.into()
    }
}

fn long_field(id: i32, name: &str, doc: Option<&str>) -> NestedFieldRef {
    let field = NestedField::optional(id, name, Type::Primitive(PrimitiveType::Long));
    match doc {
        Some(doc) => field.with_doc(doc).into(),
        None => field.into(),
    }
}

fn schema(fields: Vec<NestedFieldRef>) -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .expect("build comment fixture schema")
}

fn comment_property(value: Option<&str>) -> HashMap<String, String> {
    value
        .map(|v| HashMap::from([("comment".to_string(), v.to_string())]))
        .unwrap_or_default()
}

fn seed(namespace: &str, table: &str, fields: Vec<NestedFieldRef>, comment: Option<&str>) {
    runtime()
        .block_on(seed_empty_table(
            &iceberg_catalog_url(),
            "s3://warehouse/",
            namespace,
            table,
            schema(fields),
            comment_property(comment),
        ))
        .unwrap_or_else(|e| panic!("seed {namespace}.{table}: {e:?}"));
}

fn comments_vs() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        stack();
        let over_limit = format!("{}b", at_limit_text());
        let city = NestedField::optional(11, "city", Type::Primitive(PrimitiveType::String))
            .with_doc(CITY_DOC);
        let info =
            NestedField::optional(10, "info", Type::Struct(StructType::new(vec![city.into()])))
                .with_doc(INFO_DOC);
        seed(
            NAMESPACE,
            "documented",
            vec![
                long_field(1, "id", Some(ID_DOC)),
                long_field(2, "plain", None),
                long_field(3, "empty_doc", Some("")),
                long_field(4, "blank_doc", Some(" \t ")),
                long_field(5, "long_doc", Some(&over_limit)),
                long_field(6, "nul_doc", Some("left\u{0}right")),
                info.into(),
            ],
            Some(TABLE_COMMENT),
        );
        seed(
            NAMESPACE,
            "undocumented",
            vec![long_field(1, "id", None)],
            None,
        );
        seed(
            NAMESPACE,
            "empty_comment",
            vec![long_field(1, "id", None)],
            Some(""),
        );
        seed(
            NAMESPACE,
            "blank_comment",
            vec![long_field(1, "id", None)],
            Some("  \t "),
        );
        seed(
            NAMESPACE,
            "long_comment",
            vec![long_field(1, "id", None)],
            Some(&at_limit_text()),
        );
        create_virtual_schema(&mut exa_conn(), &VsProps::new(VS_NAME, NAMESPACE));
    });
}

/// Scenario: An Iceberg table reports its comment property and field docs as comments
#[test]
fn iceberg_comment_property_and_field_docs_become_comments() {
    comments_vs();
    assert_eq!(
        table_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED"),
        stored_table_comment(&mut exa_conn(), TABLE_COMMENT)
    );
    assert_eq!(
        column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", "ID"),
        ID_DOC
    );
    assert_eq!(
        column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", "PLAIN"),
        Value::Null
    );
    assert_eq!(
        column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", "INFO"),
        INFO_DOC,
        "a struct column carries its own doc only, never a member's"
    );
}

/// Scenario: A blank or absent description declares no comment
#[test]
fn blank_or_absent_description_declares_no_comment() {
    comments_vs();
    // Exasol stores an empty comment as NULL by itself; the whitespace rows prove the drop.
    for table in ["UNDOCUMENTED", "EMPTY_COMMENT", "BLANK_COMMENT"] {
        assert_eq!(
            table_comment(&mut exa_conn(), VS_NAME, table),
            Value::Null,
            "table {table}"
        );
    }
    for column in ["PLAIN", "EMPTY_DOC", "BLANK_DOC"] {
        assert_eq!(
            column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", column),
            Value::Null,
            "column {column}"
        );
    }
}

/// Scenario: A description over the comment limit is truncated
#[test]
fn description_over_limit_is_truncated() {
    comments_vs();
    assert_eq!(
        column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", "LONG_DOC"),
        at_limit_text()
    );
    assert_eq!(
        table_comment(&mut exa_conn(), VS_NAME, "LONG_COMMENT"),
        stored_table_comment(&mut exa_conn(), at_limit_text())
    );
}

/// Scenario: A NUL character in a description is removed
#[test]
fn nul_in_description_is_removed() {
    comments_vs();
    // Exasol keeps only the text before a NUL, so a passed-through NUL drops `right`.
    assert_eq!(
        column_comment(&mut exa_conn(), VS_NAME, "DOCUMENTED", "NUL_DOC"),
        "leftright"
    );
}

/// Replaces `changing`'s current schema with one whose `id` field carries `doc`.
fn set_id_doc(schema_id: i32, doc: Option<&str>) {
    runtime()
        .block_on(rest_replace_current_schema(
            &iceberg_catalog_url(),
            REFRESH_NAMESPACE,
            "changing",
            schema_id - 1,
            Schema::builder()
                .with_schema_id(schema_id)
                .with_fields(vec![long_field(1, "id", doc)])
                .build()
                .expect("build the changing schema"),
        ))
        .unwrap_or_else(|e| panic!("replace the schema of changing: {e:?}"));
}

fn set_comment(table: &str, comment: Option<&str>) {
    runtime()
        .block_on(set_comment_property(
            &iceberg_catalog_url(),
            "s3://warehouse/",
            REFRESH_NAMESPACE,
            table,
            comment,
        ))
        .unwrap_or_else(|e| panic!("set the comment of {table} to {comment:?}: {e:?}"));
}

fn assert_changing_comments(conn: &mut ExaConn, expected: Value, step: &str) {
    assert_eq!(
        table_comment(conn, REFRESH_VS, "CHANGING"),
        stored_table_comment(conn, expected.clone()),
        "{step}: table comment"
    );
    assert_eq!(
        column_comment(conn, REFRESH_VS, "CHANGING", "ID"),
        expected,
        "{step}: column comment"
    );
}

/// Scenario: REFRESH replaces and clears comments
#[test]
fn refresh_replaces_and_clears_table_comment() {
    stack();
    let mut conn = exa_conn();
    let id = |doc| vec![long_field(1, "id", doc)];
    seed(
        REFRESH_NAMESPACE,
        "changing",
        id(Some("before")),
        Some("before"),
    );
    seed(REFRESH_NAMESPACE, "untouched", id(None), Some("kept"));
    create_virtual_schema(&mut conn, &VsProps::new(REFRESH_VS, REFRESH_NAMESPACE));
    assert_changing_comments(&mut conn, "before".into(), "CREATE");

    set_comment("changing", Some("after"));
    set_id_doc(1, Some("after"));
    conn.execute(&format!("ALTER VIRTUAL SCHEMA {REFRESH_VS} REFRESH"));
    assert_changing_comments(&mut conn, "after".into(), "REFRESH");

    set_comment("changing", Some("set"));
    set_id_doc(2, Some("set"));
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {REFRESH_VS} SET PARALLELISM_FACTOR = '2'"
    ));
    assert_changing_comments(&mut conn, "set".into(), "SET PROPERTIES");

    set_comment("changing", None);
    set_id_doc(3, None);
    set_comment("untouched", None);
    conn.execute(&format!(
        "ALTER VIRTUAL SCHEMA {REFRESH_VS} REFRESH TABLES CHANGING"
    ));
    assert_changing_comments(&mut conn, Value::Null, "REFRESH TABLES");
    assert_eq!(
        table_comment(&mut conn, REFRESH_VS, "UNTOUCHED"),
        stored_table_comment(&mut conn, "kept"),
        "a partial refresh leaves an unrequested table's comment as it was"
    );
}
