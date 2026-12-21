use super::*;
use crate::adapter::pushdown::test_support::sample_storage;
use crate::scan::test_support::file_list_leg;

fn table(storage: StorageBackend) -> FileTable {
    FileTable {
        files: Vec::new(),
        table_root: ObjectLocation::from_raw("s3://bucket/docs/scans").unwrap(),
        storage,
        leg: file_list_leg(),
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

#[test]
fn only_an_adls_file_table_refuses_a_row_filter() {
    let adls = StorageBackend::Adls {
        account_name: "acct".into(),
        cred: lakehouse_catalog::AdlsCred::Sas("sv=2025-01-05&sr=d&sp=rl&sig=x".into()),
    };

    assert_eq!(
        table(sample_storage()).row_filter_refusal(),
        None,
        "an S3 FILE_URL signs one object, so a row filter limits what it reads"
    );
    assert!(
        table(adls)
            .row_filter_refusal()
            .is_some_and(|reason| reason.contains("whole base location")),
        "an ADLS FILE_URL carries the directory-scoped SAS, which a row filter cannot narrow"
    );
}
