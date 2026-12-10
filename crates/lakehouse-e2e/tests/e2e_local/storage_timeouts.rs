//! Storage reads through `seaweedfs-throttled`, an nginx in front of SeaweedFS that sends every
//! answer body at 32 KiB/s (`scripts/storage-throttle/nginx.conf`).

use crate::common::e2e_harness::{VsProps, create_virtual_schema_with_password, exa_conn};
use crate::common::raw_parquet::{encode_parquet_with, put_fixture_object};
use crate::common::stack::{CatalogConnectionPassword, local_stack_connection_password};
use crate::fixtures::{count, stack, vs_table};

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use std::sync::Arc;
use std::time::{Duration, Instant};

const BASE: &str = "s3://warehouse/throttled/";
const VS: &str = "THROTTLED_STORAGE_VS";
const ROWS: usize = 7 * 1024;
const ROW_CHARS: usize = 1024;
/// The old limits, 30 s per attempt and no retry 180 s after the first, failed a resumed
/// download at its first cut after 180 s. The 512 KiB footer prefetch before it takes 16 s.
const OLD_FAILURE_POINT: Duration = Duration::from_secs(210);

/// 7 MiB of uncompressed, dictionary-free text, so the column chunk crosses the link in full.
fn payload_batch() -> RecordBatch {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let rows: Vec<String> = (0..ROWS)
        .map(|_| {
            (0..ROW_CHARS / 16)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    format!("{state:016x}")
                })
                .collect()
        })
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(rows))],
    )
    .expect("build payload batch")
}

/// Scenario: A storage download that keeps receiving data completes however long it takes
#[test]
fn a_slow_download_that_keeps_receiving_data_completes() {
    stack();
    let properties = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    put_fixture_object(
        &format!("{BASE}payload/file.parquet"),
        encode_parquet_with(&payload_batch(), properties),
    );
    create_virtual_schema_with_password(
        &mut exa_conn(),
        &VsProps::new(VS, "")
            .with_catalog_kind("DIRECT_STORAGE")
            .with_catalog_conn_name("THROTTLED_STORAGE_CREDS"),
        BASE,
        &CatalogConnectionPassword {
            endpoint: "http://seaweedfs-throttled:8333".to_string(),
            warehouse: String::new(),
            ..local_stack_connection_password()
        },
    );

    let started = Instant::now();
    let total = count(&format!(
        "SELECT SUM(LENGTH(PAYLOAD)) FROM {}",
        vs_table(VS, "payload")
    ));

    assert_eq!(total, (ROWS * ROW_CHARS) as i64);
    let took = started.elapsed();
    assert!(
        took > OLD_FAILURE_POINT,
        "the scan took {took:?}, so the fixture no longer outlasts the {OLD_FAILURE_POINT:?} \
         at which the old timeouts failed it; slow the link or grow the payload"
    );
}
