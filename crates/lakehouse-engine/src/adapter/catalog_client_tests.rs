use super::*;
use crate::adapter::pushdown::test_support::{
    glue_column, iceberg_column, named_table, resolved_connection, unity_column,
};
use lakehouse_catalog::{CatalogColumn, ColumnSourceType, TableFormat};

type ListingPipeline = fn(
    CatalogKind,
    &[String],
    &CatalogListing,
    EngineTimestampSupport,
) -> Result<Vec<Json>, UdfError>;

type CatalogClientConstruction = fn(
    &ResolvedConnectionConfig,
    &VsProperties,
    Option<String>,
) -> Result<Box<dyn ScanCatalog>, UdfError>;

#[test]
fn construction_site_is_exhaustive_and_fallible_for_every_kind() {
    let _pipeline: ListingPipeline = build_listing_virtual_tables;
    let _constructor: CatalogClientConstruction = construct_catalog_client;

    let glue_creds = |region: &str| ConnectionCreds {
        region: region.to_string(),
        access_key: "AKID".to_string(),
        secret_key: "SECRET".to_string(),
        use_sigv4: true,
        ..ConnectionCreds::default()
    };
    let construct = |address: &str, creds: ConnectionCreds| {
        let storage = connection::storage_block(&creds, false);
        construct_catalog_client(
            &resolved_connection(CatalogKind::Glue, address, storage, creds),
            &VsProperties::parse(&json!({}), Check::Lenient).expect("no property to parse"),
            None,
        )
    };

    assert!(construct("https://glue.us-east-1.amazonaws.com", glue_creds("")).is_ok());
    assert!(construct("https://glue.example.test", glue_creds("eu-west-1")).is_ok());
    let err = construct("https://glue.example.test", glue_creds(""))
        .err()
        .expect("a Glue address with no region must fail construction")
        .to_string();
    assert!(!err.contains("SECRET"), "{err}");
}

#[test]
fn both_kinds_share_one_listing_pipeline() {
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    let configured_ns = vec!["cat".to_string(), "sch".to_string()];

    let one_table_listing = |format: TableFormat, source_type: ColumnSourceType| CatalogListing {
        tables: vec![named_table(
            &["cat", "sch"],
            "orders",
            format,
            vec![CatalogColumn::new("order_id", source_type)],
        )],
        skipped: Vec::new(),
    };

    let iceberg_listing = one_table_listing(
        TableFormat::Iceberg,
        ColumnSourceType::Iceberg(
            NestedField::optional(1, "order_id", Type::Primitive(PrimitiveType::Long)).into(),
        ),
    );
    let unity_listing = one_table_listing(
        TableFormat::Delta,
        ColumnSourceType::Unity {
            type_json: Some(r#"{"name":"id","type":"long","nullable":true,"metadata":{}}"#.into()),
        },
    );

    let ib_tables = build_listing_virtual_tables(
        CatalogKind::IcebergRest,
        &configured_ns,
        &iceberg_listing,
        EngineTimestampSupport::MillisecondOnly,
    )
    .unwrap();
    let uc_tables = build_listing_virtual_tables(
        CatalogKind::UnityCatalogNative,
        &configured_ns,
        &unity_listing,
        EngineTimestampSupport::MillisecondOnly,
    )
    .unwrap();

    assert_eq!(ib_tables[0]["name"], "ORDERS");
    assert_eq!(ib_tables[0]["name"], uc_tables[0]["name"]);
    assert_eq!(ib_tables[0]["columns"][0]["name"], "ORDER_ID");
    assert_eq!(
        ib_tables[0]["columns"][0]["name"],
        uc_tables[0]["columns"][0]["name"]
    );
    assert_eq!(ib_tables[0]["adapterNotes"], r#"{"name":"cat.sch.orders"}"#);
    assert_eq!(ib_tables[0]["adapterNotes"], uc_tables[0]["adapterNotes"]);

    assert_eq!(
        ib_tables[0]["columns"][0]["dataType"],
        uc_tables[0]["columns"][0]["dataType"]
    );
}

#[test]
fn build_listing_virtual_tables_declares_timestamp_at_the_given_precision() {
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    let configured_ns = vec!["cat".to_string(), "sch".to_string()];
    let ts = NestedField::optional(1, "ts", Type::Primitive(PrimitiveType::Timestamp));
    let delta_ts = r#"{"name":"delta_ts","type":"timestamp","nullable":true,"metadata":{}}"#;
    let listing = CatalogListing {
        tables: vec![named_table(
            &["cat", "sch"],
            "events",
            TableFormat::Iceberg,
            vec![
                iceberg_column(&ts.into()),
                unity_column("delta_ts", Some(delta_ts.into())),
            ],
        )],
        skipped: Vec::new(),
    };

    let cases = [
        (
            EngineTimestampSupport::DeclaredPrecision,
            json!({"type": "timestamp", "fractionalSecondsPrecision": 6}),
        ),
        (
            EngineTimestampSupport::MillisecondOnly,
            json!({"type": "timestamp"}),
        ),
    ];
    for (engine, expected) in cases {
        let tables = build_listing_virtual_tables(
            CatalogKind::IcebergRest,
            &configured_ns,
            &listing,
            engine,
        )
        .unwrap();
        let columns = tables[0]["columns"].as_array().unwrap();
        assert_eq!(columns[0]["dataType"], expected, "iceberg on {engine:?}");
        assert_eq!(columns[1]["dataType"], expected, "delta on {engine:?}");
    }
}

/// Direct-storage-shaped columns: only the slot can give a Parquet column a note.
fn declared_listing(declarations: Vec<Option<String>>) -> CatalogListing {
    let columns = declarations
        .into_iter()
        .enumerate()
        .map(|(index, declaration)| CatalogColumn {
            declaration,
            ..CatalogColumn::new(
                format!("c{index}"),
                ColumnSourceType::Parquet("int64".to_string()),
            )
        })
        .collect();
    CatalogListing {
        tables: vec![named_table(
            &["cat", "sch"],
            "sales",
            TableFormat::Parquet,
            columns,
        )],
        skipped: Vec::new(),
    }
}

fn listed_tables(listing: &CatalogListing) -> Result<Vec<Json>, UdfError> {
    let namespaces = vec!["cat".to_string(), "sch".to_string()];
    build_listing_virtual_tables(
        CatalogKind::IcebergRest,
        &namespaces,
        listing,
        EngineTimestampSupport::MillisecondOnly,
    )
}

#[test]
fn a_column_with_a_declaration_gets_its_note_and_one_without_gets_none() {
    let tables = listed_tables(&declared_listing(vec![
        Some(r#"{"sourceType":{}}"#.to_string()),
        None,
    ]))
    .unwrap();

    let columns = tables[0]["columns"].as_array().unwrap();
    assert_eq!(columns[0]["adapterNotes"], r#"{"sourceType":{}}"#);
    assert!(columns[1].get("adapterNotes").is_none(), "{columns:?}");
}

/// Scenario: A non-nullable declared column is reported NOT NULL to Exasol
#[test]
fn build_listing_virtual_tables_reports_not_null_only_for_non_nullable_unrefused_notes() {
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    let long = || Type::Primitive(PrimitiveType::Long);
    let delta = |name: &str, nullable: bool| {
        unity_column(
            name,
            Some(format!(
                r#"{{"name":"{name}","type":"long","nullable":{nullable},"metadata":{{}}}}"#
            )),
        )
    };
    let listing = |format: TableFormat, columns: Vec<CatalogColumn>| CatalogListing {
        tables: vec![named_table(&["cat", "sch"], "t", format, columns)],
        skipped: Vec::new(),
    };
    let cases = [
        listing(
            TableFormat::Iceberg,
            vec![
                iceberg_column(&NestedField::required(1, "req", long()).into()),
                iceberg_column(&NestedField::optional(2, "opt", long()).into()),
                iceberg_column(
                    &NestedField::required(
                        3,
                        "refused",
                        Type::Primitive(PrimitiveType::Geometry(
                            iceberg::spec::GeometryType::new(None).unwrap(),
                        )),
                    )
                    .into(),
                ),
                iceberg_column(
                    &NestedField::required(4, "text", Type::Primitive(PrimitiveType::String))
                        .into(),
                ),
                iceberg_column(
                    &NestedField::required(5, "ratio", Type::Primitive(PrimitiveType::Double))
                        .into(),
                ),
            ],
        ),
        listing(
            TableFormat::Delta,
            vec![delta("req", false), delta("opt", true)],
        ),
        listing(TableFormat::Parquet, vec![delta("opt", false)]),
        listing(TableFormat::Parquet, vec![glue_column("hive", "bigint")]),
    ];
    let reported: Vec<Vec<Option<Json>>> = cases
        .iter()
        .map(|case| {
            listed_tables(case).unwrap()[0]["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(|column| column.get("isNullable").cloned())
                .collect()
        })
        .collect();

    assert_eq!(
        reported,
        vec![
            vec![Some(Json::Bool(false)), None, None, None, None],
            vec![Some(Json::Bool(false)), None],
            vec![None],
            vec![None],
        ]
    );
}

/// Scenario: CATALOG_KIND naming Lakekeeper resolves the Lakekeeper kind
#[test]
fn the_lakekeeper_kind_builds_its_client_and_checks_the_directory_properties() {
    let creds = ConnectionCreds {
        warehouse: "wh".into(),
        use_vended_credentials: true,
        ..ConnectionCreds::default()
    };
    let construct = |props: Json| {
        let storage = connection::storage_block(&creds, false);
        construct_catalog_client(
            &resolved_connection(
                CatalogKind::Lakekeeper,
                "http://lakekeeper:8181/catalog",
                storage,
                creds.clone(),
            ),
            &VsProperties::parse(&props, Check::Lenient).expect("the properties parse"),
            Some("wh-id".into()),
        )
    };

    let client = construct(json!({})).expect("the Lakekeeper kind builds its client");
    assert!(client.reads_generic_tables());

    let err = construct(json!({"MERGE_SCHEMA": "maybe"}))
        .err()
        .expect("an unparseable MERGE_SCHEMA fails construction")
        .to_string();
    assert!(
        err.contains("MERGE_SCHEMA") && err.contains("maybe"),
        "{err}"
    );
}
