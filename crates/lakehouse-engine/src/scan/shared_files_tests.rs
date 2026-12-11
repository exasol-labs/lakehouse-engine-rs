use super::*;
use crate::scan::test_support::{CountingObjectStore, parquet_bytes};
use arrow::array::{Int64Array, RecordBatch};
use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
use object_store::memory::InMemory;
use object_store::{GetRange, PutPayload};
use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData, RowGroupMetaData};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use std::time::Duration;

const NAME: &str = "data/a.parquet";

/// Two `Int64` columns of 20,000 rows in ten row groups, about 330 KB with a page index.
fn data_file() -> Bytes {
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(0..20_000)) as _),
        (
            "value",
            Arc::new(Int64Array::from_iter_values((0..20_000).map(|i| i * 7919))) as _,
        ),
    ])
    .unwrap();
    parquet_bytes(batch, Some(2_000)).into()
}

struct Fixture {
    bytes: Bytes,
    store: Arc<CountingObjectStore>,
    pool: Arc<dyn MemoryPool>,
    files: Arc<ScanFiles>,
}

impl Fixture {
    async fn new(pool: Arc<dyn MemoryPool>, metadata_size_hint: usize) -> Self {
        Self::with(pool, metadata_size_hint, None).await
    }

    /// Readers share the read budget of `pool` and project every column.
    async fn with(
        pool: Arc<dyn MemoryPool>,
        metadata_size_hint: usize,
        delete_key: Option<String>,
    ) -> Self {
        let bytes = data_file();
        let store = Arc::new(CountingObjectStore::new(Arc::new(InMemory::new())));
        store
            .put(&Path::from(NAME), PutPayload::from(bytes.clone()))
            .await
            .unwrap();
        let files = Arc::new(ScanFiles::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Some(metadata_size_hint),
            &pool,
            [(Path::from(NAME), bytes.len() as u64, delete_key)],
            None,
            Arc::new(ReadBudget::new(&pool)),
            usize::MAX,
        ));
        Self {
            bytes,
            store,
            pool,
            files,
        }
    }

    fn size(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn part(&self, range: Option<Range<u64>>) -> PartitionedFile {
        let part = PartitionedFile::new(NAME, self.size());
        match range {
            Some(range) => part.with_range(range.start as i64, range.end as i64),
            None => part,
        }
    }

    fn reader(&self, range: Option<Range<u64>>) -> Box<dyn AsyncFileReader + Send> {
        SharedReaderFactory(Arc::clone(&self.files))
            .create_reader(0, self.part(range), None, &ExecutionPlanMetricsSet::new())
            .unwrap()
    }

    fn requests(&self) -> Vec<Range<u64>> {
        self.store
            .ranges_of(NAME)
            .into_iter()
            .map(|range| match range {
                Some(GetRange::Bounded(range)) => range,
                other => panic!("every read is a bounded range, got {other:?}"),
            })
            .collect()
    }
}

fn unbounded() -> Arc<dyn MemoryPool> {
    Arc::new(UnboundedMemoryPool::default())
}

fn column_chunks(metadata: &ParquetMetaData) -> Vec<Range<u64>> {
    metadata
        .row_groups()
        .iter()
        .flat_map(|row_group| row_group.columns())
        .map(|column| {
            let (start, length) = column.byte_range();
            start..start + length
        })
        .collect()
}

/// Scenario: A data file's footer is fetched once for all its byte ranges
#[tokio::test]
async fn the_ranges_of_one_file_share_one_footer_request() {
    const HINT: u64 = 16 * 1024;
    let fixture = Fixture::new(unbounded(), HINT as usize).await;
    let size = fixture.size();
    let step = size.div_ceil(16);
    let mut readers: Vec<_> = (0..16)
        .map(|i| fixture.reader(Some(i * step..((i + 1) * step).min(size))))
        .collect();

    let footers =
        futures::future::try_join_all(readers.iter_mut().map(|reader| reader.get_metadata(None)))
            .await
            .unwrap();

    assert_eq!(
        fixture.requests(),
        [Range {
            start: size - HINT,
            end: size
        }]
    );
    assert!(footers.iter().all(|f| Arc::ptr_eq(f, &footers[0])));
}

/// Scenario: A data file within the metadata size hint is read in one request
#[tokio::test]
async fn a_file_within_the_size_hint_costs_one_request() {
    let fixture = Fixture::new(unbounded(), 512 * 1024).await;
    let mut reader = fixture.reader(None);

    let metadata = reader.get_metadata(None).await.unwrap();
    let chunks = column_chunks(&metadata);
    let read = reader.get_byte_ranges(chunks.clone()).await.unwrap();

    let whole = Range {
        start: 0,
        end: fixture.size(),
    };
    assert_eq!(fixture.requests(), [whole]);
    for (range, bytes) in chunks.iter().zip(read) {
        assert_eq!(
            bytes,
            fixture
                .bytes
                .slice(range.start as usize..range.end as usize)
        );
    }
}

/// Scenario: A footer larger than the size hint costs one more request
#[tokio::test]
async fn a_footer_larger_than_the_hint_fetches_only_the_missing_prefix() {
    let fixture = Fixture::new(unbounded(), 0).await;
    let size = fixture.size();

    let (tail, metadata) = read_footer(fixture.store.as_ref(), &Path::from(NAME), size, 64)
        .await
        .unwrap();

    assert_eq!(metadata.num_row_groups(), 10);
    assert_eq!(fixture.requests(), [size - 64..size, tail.start..size - 64]);
    assert_eq!(tail.bytes, fixture.bytes.slice(tail.start as usize..));
}

/// Scenario: A data file's page index is fetched once for all its byte ranges
#[tokio::test]
async fn the_page_index_is_fetched_once_for_all_ranges() {
    // An 8-byte hint holds the footer alone, so the page index lies outside the held bytes.
    let fixture = Fixture::new(unbounded(), 8).await;
    let half = fixture.size() / 2;
    let mut readers = [
        fixture.reader(Some(0..half)),
        fixture.reader(Some(half..fixture.size())),
    ];

    let mut index = None;
    for reader in &mut readers {
        let metadata = reader.get_metadata(None).await.unwrap();
        let range = page_index_range(&metadata).expect("the fixture has a page index");
        let bytes = reader.get_bytes(range.clone()).await.unwrap();
        assert_eq!(
            bytes,
            fixture
                .bytes
                .slice(range.start as usize..range.end as usize)
        );
        index = Some(range);
    }

    let index = index.unwrap();
    let index_requests = fixture.requests().into_iter().filter(|r| *r == index);
    assert_eq!(index_requests.count(), 1);
    assert_eq!(
        fixture.requests().len(),
        3,
        "footer length, footer, page index"
    );
}

/// Scenario: Held file bytes are reserved in the memory pool
#[tokio::test]
async fn held_bytes_are_released_once_the_readers_cover_the_file() {
    let fixture = Fixture::new(unbounded(), 512 * 1024).await;
    let half = fixture.size() / 2;
    let mut first = fixture.reader(Some(0..half));
    let second = fixture.reader(Some(half..fixture.size()));

    first.get_metadata(None).await.unwrap();
    assert_eq!(fixture.pool.reserved(), fixture.bytes.len());

    drop(first);
    assert_eq!(
        fixture.pool.reserved(),
        fixture.bytes.len(),
        "an open range keeps the bytes"
    );
    drop(second);
    assert_eq!(fixture.pool.reserved(), 0);

    fixture.reader(None).get_metadata(None).await.unwrap();
    assert_eq!(
        fixture.requests().len(),
        2,
        "a later reader loads the file again"
    );
}

/// Scenario: Held file bytes are reserved in the memory pool
#[tokio::test]
async fn bytes_beyond_the_pool_are_not_held_and_are_read_from_the_store() {
    let fixture = Fixture::new(Arc::new(GreedyMemoryPool::new(0)), 16 * 1024).await;
    let mut reader = fixture.reader(None);

    let metadata = reader.get_metadata(None).await.unwrap();
    let chunks = column_chunks(&metadata);
    let last = chunks.last().unwrap().clone();
    let read = reader.get_bytes(last.clone()).await.unwrap();

    assert_eq!(
        read,
        fixture.bytes.slice(last.start as usize..last.end as usize)
    );
    assert_eq!(fixture.pool.reserved(), 0);
    assert_eq!(
        fixture.requests().len(),
        2,
        "the footer, then the column chunk"
    );
}

#[tokio::test]
async fn a_read_mixes_held_and_fetched_ranges_in_request_order() {
    const HINT: u64 = 16 * 1024;
    let fixture = Fixture::new(unbounded(), HINT as usize).await;
    let size = fixture.size();
    let mut reader = fixture.reader(None);
    reader.get_metadata(None).await.unwrap();

    let ranges = vec![size - 100..size - 50, 4..104, size - 40..size - 8, 200..300];
    let read = reader.get_byte_ranges(ranges.clone()).await.unwrap();

    for (range, bytes) in ranges.iter().zip(read) {
        assert_eq!(
            bytes,
            fixture
                .bytes
                .slice(range.start as usize..range.end as usize)
        );
    }
    assert_eq!(
        fixture.requests(),
        [size - HINT..size, 4..300],
        "only the ranges outside the held bytes are fetched, coalesced by the store"
    );
}

/// Scenario: A delete-carrying data file is never read without its access plan
#[tokio::test]
async fn a_delete_carrying_file_without_its_access_plan_is_refused() {
    let fixture = Fixture::with(unbounded(), 0, Some("memory:///data/a.parquet".into())).await;
    let factory = SharedReaderFactory(Arc::clone(&fixture.files));
    let metrics = ExecutionPlanMetricsSet::new();

    let Err(error) = factory.create_reader(0, fixture.part(None), None, &metrics) else {
        panic!("a delete-carrying file without an access plan must be refused");
    };
    assert!(
        error.to_string().contains("without its access plan"),
        "{error}"
    );

    let mut planned = fixture.part(None);
    planned.extensions.insert(ParquetAccessPlan::new_all(10));
    assert!(factory.create_reader(0, planned, None, &metrics).is_ok());
}

const HINT: usize = 16 * 1024;

/// The share of a reader of every column of [`data_file`].
fn data_file_weight() -> usize {
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&data_file())
        .unwrap();
    row_group_bytes(&metadata, usize::MAX) as usize
}

#[tokio::test]
async fn a_second_reader_waits_until_the_admitted_reader_closes() {
    let weight = data_file_weight();
    for (case, pool_bytes) in [
        ("a budget of one row group", 2 * weight),
        ("a budget below one row group, read alone", weight),
    ] {
        let fixture = Fixture::new(Arc::new(GreedyMemoryPool::new(pool_bytes)), HINT).await;
        let mut first = fixture.reader(None);
        let mut second = fixture.reader(None);
        let chunks = column_chunks(&first.get_metadata(None).await.unwrap());

        let before = fixture.pool.reserved();
        first.get_byte_ranges(chunks[0..2].to_vec()).await.unwrap();
        assert_eq!(
            fixture.pool.reserved() - before,
            weight,
            "{case}: the whole share is reserved, also beyond the budget"
        );
        let requests = fixture.requests().len();
        let mut waiting = second.get_byte_ranges(chunks[2..4].to_vec());
        assert!((&mut waiting).now_or_never().is_none(), "{case}");
        assert_eq!(
            fixture.requests().len(),
            requests,
            "{case}: a waiter fetches nothing"
        );

        drop(first);
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap_or_else(|_| panic!("{case}: closing the admitted reader admits the waiter"))
            .unwrap();
        drop(second);
        assert_eq!(
            fixture.pool.reserved(),
            0,
            "{case}: closing releases the share"
        );
    }
}

#[tokio::test]
async fn reads_of_held_footer_bytes_take_no_budget() {
    let fixture = Fixture::new(
        Arc::new(GreedyMemoryPool::new(2 * data_file_weight())),
        HINT,
    )
    .await;
    let size = fixture.size();
    let mut first = fixture.reader(None);
    let mut second = fixture.reader(None);
    let chunks = column_chunks(&first.get_metadata(None).await.unwrap());
    first.get_byte_ranges(chunks[0..2].to_vec()).await.unwrap();

    let tail = second
        .get_byte_ranges(std::iter::once(size - 100..size - 50).collect())
        .now_or_never()
        .expect("held bytes are served while the budget is taken")
        .unwrap();
    assert_eq!(
        tail[0],
        fixture.bytes.slice(size as usize - 100..size as usize - 50)
    );
}

#[tokio::test]
async fn an_unbounded_pool_admits_every_reader() {
    let fixture = Fixture::new(unbounded(), HINT).await;
    let mut first = fixture.reader(None);
    let mut second = fixture.reader(None);
    let chunks = column_chunks(&first.get_metadata(None).await.unwrap());
    first.get_byte_ranges(chunks[0..2].to_vec()).await.unwrap();

    let requests = fixture.requests().len();
    let mut read = second.get_byte_ranges(chunks[2..4].to_vec());
    let _ = (&mut read).now_or_never();
    assert_eq!(
        fixture.requests().len(),
        requests + 1,
        "the read reaches the store at once"
    );
    read.await.unwrap();
}

const MIB: i64 = 1024 * 1024;

/// A footer of two row groups: one of 1 KiB columns, then one whose top-level columns are 2, 5, 3
/// and 1 MiB, and a group of two leaves of 1 and 3 MiB.
fn footer_of_row_groups() -> ParquetMetaData {
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message m { required int64 a; required int64 b; required int64 c; required int64 d; \
             required group e { required int64 x; required int64 y; } }",
        )
        .unwrap(),
    )));
    let row_group = |sizes: [i64; 6]| {
        let columns = sizes
            .iter()
            .enumerate()
            .map(|(leaf, size)| {
                ColumnChunkMetaData::builder(schema.column(leaf))
                    .set_total_compressed_size(*size)
                    .build()
                    .unwrap()
            })
            .collect();
        RowGroupMetaData::builder(Arc::clone(&schema))
            .set_num_rows(1)
            .set_column_metadata(columns)
            .build()
            .unwrap()
    };
    let row_groups = vec![
        row_group([1024; 6]),
        row_group([2 * MIB, 5 * MIB, 3 * MIB, MIB, MIB, 3 * MIB]),
    ];
    let file = FileMetaData::new(1, 2, None, None, Arc::clone(&schema), None);
    ParquetMetaData::new(file, row_groups)
}

#[test]
fn a_reader_weighs_the_largest_columns_and_their_gaps_in_the_largest_row_group() {
    let footer = footer_of_row_groups();
    for (columns, mib) in [(0, 0), (1, 5), (2, 10), (3, 14), (4, 15), (usize::MAX, 15)] {
        assert_eq!(
            row_group_bytes(&footer, columns),
            mib * MIB as u64,
            "{columns} columns"
        );
    }
}
