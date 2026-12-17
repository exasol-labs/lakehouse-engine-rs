use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{Field, Fields};
use lakehouse_catalog::CatalogCommit;

fn catalog_commit(version: u64, file_name: &str) -> CatalogCommit {
    CatalogCommit {
        version,
        file_name: file_name.to_string(),
        file_size: 100 + version,
        file_modification_timestamp: 1_000 + version as i64,
    }
}

const STAGED_1: &str = "00000000000000000001.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json";
const STAGED_2: &str = "00000000000000000002.5b1e76de-4a56-49a8-937b-95f9e3ee90e5.json";

#[test]
fn catalog_log_tail_orders_the_staged_commits_by_version() {
    let tail = catalog_log_tail(
        "s3://bucket/table",
        vec![catalog_commit(2, STAGED_2), catalog_commit(1, STAGED_1)],
    )
    .expect("well-formed staged commits");
    let root = Url::parse("s3://bucket/table/").unwrap();
    let expected: Vec<LogPath> = [(1, STAGED_1), (2, STAGED_2)]
        .into_iter()
        .map(|(version, name)| {
            LogPath::staged_commit(root.clone(), name, 1_000 + version as i64, 100 + version)
                .unwrap()
        })
        .collect();
    assert_eq!(tail, expected);
}

#[test]
fn catalog_log_tail_refuses_a_file_name_that_is_not_a_staged_commit_of_its_version() {
    let cases = [
        ("a path separator", 1, "../00000000000000000001.json"),
        ("a nested path", 1, "x/00000000000000000001.uuid.json"),
        ("another version", 2, STAGED_1),
        ("a query", 1, "00000000000000000001.uuid.json?x=1"),
    ];
    for (case, version, name) in cases {
        let error = catalog_log_tail("s3://bucket/table", vec![catalog_commit(version, name)])
            .expect_err(case)
            .to_string();
        assert!(
            error.contains(name) && error.contains("s3://bucket/table"),
            "{case}: {error}"
        );
    }
}

#[test]
fn a_logged_size_that_is_negative_or_absent_is_refused_naming_the_file() {
    let sizes = Int64Array::from(vec![Some(-1), None, Some(7)]);

    let negative = size_at(&sizes, 0, "part-0.parquet")
        .unwrap_err()
        .to_string();
    let absent = size_at(&sizes, 1, "part-1.parquet")
        .unwrap_err()
        .to_string();

    assert!(
        negative.contains("-1") && negative.contains("part-0.parquet"),
        "{negative}"
    );
    assert!(absent.contains("part-1.parquet"), "{absent}");
    assert_eq!(size_at(&sizes, 2, "part-2.parquet").unwrap(), 7);
}

/// Scenario: A deletion vector outside the protocol's storage kinds fails the query
#[test]
fn a_deletion_vector_outside_the_protocols_storage_kinds_is_refused_naming_the_file() {
    let deletion_vectors = StructArray::new(
        Fields::from(vec![Field::new("storageType", DataType::Utf8, true)]),
        vec![Arc::new(StringArray::from(vec!["x"]))],
        None,
    );

    let error = deletion_vector_at(Some(&deletion_vectors), 0, "part-0.parquet")
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("'x'") && error.contains("part-0.parquet"),
        "{error}"
    );
}

/// Scenario: A generic table with a fault of its own is skipped and a failing catalog or storage fails the request
#[test]
fn a_refused_checkpoint_read_is_a_storage_failure_and_a_missing_object_is_not() {
    use delta_kernel::KernelError;
    let path = || "t/_delta_log/1.checkpoint.parquet".to_string();
    let refused = object_store::Error::PermissionDenied {
        path: path(),
        source: "403 Forbidden".into(),
    };
    let missing = object_store::Error::NotFound {
        path: path(),
        source: "404".into(),
    };
    // The Parquet reader of a checkpoint wraps a failed read.
    assert!(is_storage_failure(&KernelError::generic_err(refused)));
    assert!(!is_storage_failure(&KernelError::generic_err(missing)));
}
