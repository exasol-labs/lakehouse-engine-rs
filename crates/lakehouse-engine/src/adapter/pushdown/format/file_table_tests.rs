use super::*;
use crate::adapter::pushdown::test_support::sample_storage;
use crate::scan::test_support::adls_storage;

fn table(storage: StorageBackend) -> FileTable {
    FileTable {
        files: Vec::new(),
        table_root: ObjectLocation::from_raw("s3://bucket/docs/scans").unwrap(),
        storage,
    }
}

#[test]
fn the_media_type_comes_from_the_extension_without_regard_to_case() {
    for (path, expected) in [
        ("a.pdf", "application/pdf"),
        ("scans/b.PNG", "image/png"),
        ("x.JpEg", "image/jpeg"),
        ("notes/c", "application/octet-stream"),
        ("dir.v2/c", "application/octet-stream"),
        (".profile", "application/octet-stream"),
        ("data.unknownext", "application/octet-stream"),
        (
            "contract.docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ),
    ] {
        assert_eq!(content_type(path), expected, "{path}");
    }
}

/// Scenario: An ADLS file table under a row filter is refused
#[test]
fn only_an_adls_file_table_read_with_a_sas_refuses_a_row_filter() {
    let sas = AdlsCred::Sas("sv=2025-01-05&sr=d&sp=rl&sig=x".into());
    let account_key = AdlsCred::AccountKey("QUNDT1VOVC1LRVk=".into());

    assert_eq!(
        table(sample_storage()).row_filter_refusal(),
        None,
        "an S3 FILE_URL signs one object, so a row filter limits what it reads"
    );
    assert_eq!(
        table(adls_storage(account_key)).row_filter_refusal(),
        None,
        "an account key signs one object too"
    );
    assert!(
        table(adls_storage(sas))
            .row_filter_refusal()
            .is_some_and(|reason| reason.contains("whole base location")),
        "a FILE_URL carrying a directory-scoped SAS reads every file, so no row filter narrows it"
    );
}
