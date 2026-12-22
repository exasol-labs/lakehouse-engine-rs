//! Iceberg table seeder for lakehouse-engine E2E tests (REST catalog over SeaweedFS).
//!
//! Complex columns are writable: `seed_complex_types_probe` builds its Arrow batch from
//! `schema_to_arrow_schema` after `create_table`, so nested field-ids match the ones
//! the REST catalog assigned.

use std::collections::HashMap;
use std::sync::Arc;

use super::pruning_fixture::{
    PRUNING_FILES, PRUNING_NAMESPACE, PRUNING_PARTITION_COLUMN, PRUNING_TABLE,
    PRUNING_TYPED_PARTITION_COLUMN, decimal_unscaled, iceberg_file_prefix, pruning_batch,
    pruning_writer_properties,
};
use super::raw_parquet::{encode_parquet_message, write_parquet_column};

use anyhow::{Context, Result};

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    ListArray, MapArray, RecordBatch, StringArray, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema, TimeUnit};
use arrow::json::ReaderBuilder;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::{
    ADLS_ACCOUNT_KEY, ADLS_ACCOUNT_NAME, S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS,
    S3_REGION, S3_SECRET_ACCESS_KEY, Storage, StorageConfig, StorageFactory,
};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, ListType,
    Literal, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema as IcebergSchema, Struct,
    StructType, Transform, Type, UnboundPartitionField, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::transform::create_transform_function;
use iceberg::writer::IcebergWriter;
use iceberg::writer::IcebergWriterBuilder;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent, TableRequirement,
    TableUpdate,
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::{
    AwsCredential, CustomAwsCredentialLoader, OpenDalStorageFactory, ProvideCredential,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::data_type::{
    ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int64Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedRowGroupWriter;
use reqsign_core::{Context as ReqsignContext, Result as ReqsignResult};
use serde_json::json;

pub const E2E_NAMESPACE: &str = "e2e_lakehouse";
pub const E2E_TABLE: &str = "events";
pub const E2E_TABLE_2: &str = "labels";
pub const E2E_QUALIFIED_TABLE: &str = "e2e_lakehouse.events";

pub const SEED_TOTAL_ROWS: usize = 20;
/// Scores are `5.0 * id`, so score > 15.0 holds for ids 4..=20.
pub const SEED_ROWS_SCORE_GT_15: usize = 17;
pub const SEED_LABELS_ROWS: usize = SEED_TOTAL_ROWS;

pub const E2E_PART_TABLE: &str = "regions";

pub const PART_COL: &str = "region";

pub const PART_VAL_NORTH: &str = "north";
pub const PART_VAL_CENTRAL: &str = "central";
pub const PART_VAL_SOUTH: &str = "south";

pub const PART_VALUES: [&str; 3] = [PART_VAL_NORTH, PART_VAL_CENTRAL, PART_VAL_SOUTH];

/// In every `regions` data file name, because a URL parse decodes `%3D` and cuts at `#` or `?`.
pub const PART_FILE_NAME_URL_CHARS: &str = "%3D#?";

/// The `regions` rows again, under a table root a URL parse would decode (`%3D`), cut (`#`), and
/// escape (`€`), so only a root escaped like its files keeps the file list relative.
pub const E2E_ODD_ROOT_TABLE: &str = "regions_odd_root";
pub const ODD_ROOT_LOCATION: &str = "s3://warehouse/e2e_lakehouse/odd%3D#€/regions_odd_root";

pub const PART_NORTH_IDS: (usize, usize) = (1, 5);
pub const PART_CENTRAL_IDS: (usize, usize) = (6, 10);
pub const PART_SOUTH_IDS: (usize, usize) = (11, 15);

pub const PART_ROWS_PER_FILE: usize = 5;

pub const PART_TOTAL_ROWS: usize = PART_ROWS_PER_FILE * PART_VALUES.len();

/// 2024-01-01 as Date32 days since epoch.
const BASE_DATE: i32 = 19_723;
/// 2024-01-01T00:00:00Z in microseconds since epoch.
const BASE_TS_MICROS: i64 = 1_704_067_200_000_000;

pub struct SeedHandle {
    pub data_file_paths: Vec<String>,
    /// False when the table already held its data and nothing was written.
    pub written: bool,
}

pub async fn seed_events(catalog_url: &str, warehouse: &str) -> Result<SeedHandle> {
    let events_handle = seed_events_table(catalog_url, warehouse).await?;
    seed_labels_table(catalog_url, warehouse).await?;
    seed_partitioned(catalog_url, warehouse).await?;
    seed_odd_root(catalog_url, warehouse).await?;
    seed_star_schema(catalog_url, warehouse).await?;
    seed_multi_table_join_extension(catalog_url, warehouse).await?;
    seed_char_pad_table(catalog_url, warehouse).await?;
    seed_blank_label_table(catalog_url, warehouse).await?;
    Ok(events_handle)
}

/// `Default` is the static SeaweedFS baseline.
#[derive(Clone, Default)]
pub enum SeedStorage {
    #[default]
    SeaweedFs,
    /// Never the container-lifecycle service principal, or seeding would succeed without
    /// exercising the account-key path.
    Adls {
        account_name: String,
        account_key: String,
    },
}

/// A non-empty `token` is sent as a static bearer credential. `SeaweedFs` storage forces
/// static S3 credentials over whatever the catalog vends; `Adls` overrides nothing,
/// since a `sas-enabled: false` warehouse vends no credentials.
#[derive(Clone, Default)]
pub struct SeedCatalogAuth {
    pub token: Option<String>,
    pub storage: SeedStorage,
}

// `iceberg-catalog-rest` exports no constant for this key.
const REST_CATALOG_PROP_TOKEN: &str = "token";

fn seed_storage_config() -> (String, String, String, String, bool) {
    (
        super::stack::seaweedfs_url(),
        "us-east-1".to_string(),
        "lhadmin".to_string(),
        "lhadminsecret123".to_string(),
        true,
    )
}

/// Always returns the static admin credentials, regardless of per-table vended ones;
/// see [`build_seed_catalog_with_auth`].
#[derive(Debug)]
struct StaticS3CredentialProvider {
    access_key_id: String,
    secret_access_key: String,
}

impl ProvideCredential for StaticS3CredentialProvider {
    type Credential = AwsCredential;

    async fn provide_credential(
        &self,
        _ctx: &ReqsignContext,
    ) -> ReqsignResult<Option<Self::Credential>> {
        Ok(Some(AwsCredential {
            access_key_id: self.access_key_id.clone(),
            secret_access_key: self.secret_access_key.clone(),
            // A `None` `expires_in` marks the credential permanently valid.
            ..Default::default()
        }))
    }
}

fn seed_catalog_props(
    catalog_url: &str,
    warehouse: &str,
    auth: &SeedCatalogAuth,
) -> HashMap<String, String> {
    let mut props = HashMap::new();
    props.insert(REST_CATALOG_PROP_URI.to_string(), catalog_url.to_string());
    props.insert(
        REST_CATALOG_PROP_WAREHOUSE.to_string(),
        warehouse.to_string(),
    );

    match &auth.storage {
        SeedStorage::SeaweedFs => {
            let (endpoint, region, access_key, secret_key, path_style) = seed_storage_config();
            props.insert(S3_ENDPOINT.to_string(), endpoint);
            props.insert(S3_REGION.to_string(), region);
            props.insert(S3_ACCESS_KEY_ID.to_string(), access_key);
            props.insert(S3_SECRET_ACCESS_KEY.to_string(), secret_key);
            props.insert(S3_PATH_STYLE_ACCESS.to_string(), path_style.to_string());
        }
        SeedStorage::Adls {
            account_name,
            account_key,
        } => {
            props.insert(ADLS_ACCOUNT_NAME.to_string(), account_name.clone());
            props.insert(ADLS_ACCOUNT_KEY.to_string(), account_key.clone());
        }
    }

    if let Some(token) = auth.token.as_deref().filter(|v| !v.is_empty()) {
        props.insert(REST_CATALOG_PROP_TOKEN.to_string(), token.to_string());
    }

    props
}

pub async fn build_seed_catalog(
    catalog_url: &str,
    warehouse: &str,
    label: &str,
) -> Result<RestCatalog> {
    build_seed_catalog_with_auth(catalog_url, warehouse, label, SeedCatalogAuth::default()).await
}

/// Lays the seeder's own properties over each table's: `RestCatalog` prefers the server's, which
/// name the stack-internal endpoint the host cannot reach.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct SeederStorageFactory {
    inner: Arc<dyn StorageFactory>,
    props: HashMap<String, String>,
}

#[typetag::serde]
impl StorageFactory for SeederStorageFactory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        let props = config.props().clone();
        self.inner
            .build(&StorageConfig::from_props(props).with_props(self.props.clone()))
    }
}

pub async fn build_seed_catalog_with_auth(
    catalog_url: &str,
    warehouse: &str,
    label: &str,
    auth: SeedCatalogAuth,
) -> Result<RestCatalog> {
    let props = seed_catalog_props(catalog_url, warehouse, &auth);

    let storage_factory: Arc<dyn StorageFactory> = match &auth.storage {
        // Force static S3 credentials: iceberg-catalog-rest merges each table's vended config
        // over the static props, so writes to Lakekeeper's `sts-enabled` warehouse would sign
        // with the vended session token, which SeaweedFS rejects. A custom
        // credential loader replaces the config-derived credentials in opendal's S3 backend.
        SeedStorage::SeaweedFs => {
            let (_, _, access_key, secret_key, _) = seed_storage_config();
            Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: Some(CustomAwsCredentialLoader::new(
                    StaticS3CredentialProvider {
                        access_key_id: access_key,
                        secret_access_key: secret_key,
                    },
                )),
            })
        }
        // No override needed: Lakekeeper vends ADLS creds under `adls.sas-token.<host>`, but
        // `load_file_io` only reads the flat keys, so the account key is the only credential.
        SeedStorage::Adls { .. } => Arc::new(OpenDalStorageFactory::Azdls),
    };

    // The runtime runs only inside `block_on`, so a pooled connection never sees the server's
    // idle close and is reused dead; the REST fixture closes idle connections after 30 s.
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .context("build the seed catalog HTTP client")?;

    RestCatalogBuilder::default()
        .with_client(client)
        .with_storage_factory(Arc::new(SeederStorageFactory {
            inner: storage_factory,
            props: props.clone(),
        }))
        .load(label, props)
        .await
        .context("connect to Iceberg REST catalog for seeding")
}

/// Returns `Ok(false)` without writing if the table already has data files.
pub async fn create_and_append(
    catalog: &impl Catalog,
    namespace: &str,
    table_name: &str,
    iceberg_schema: IcebergSchema,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<bool> {
    create_and_append_files(
        catalog,
        namespace,
        table_name,
        iceberg_schema,
        std::iter::once(batches),
    )
    .await
}

/// Each file gets its own fast-append, making the `GROUP BY shard_key` fan-out
/// observable. Returns `Ok(false)` without writing if the table already has data files.
pub async fn create_and_append_files<F, B>(
    catalog: &impl Catalog,
    namespace: &str,
    table_name: &str,
    iceberg_schema: IcebergSchema,
    files: F,
) -> Result<bool>
where
    F: IntoIterator<Item = B>,
    B: IntoIterator<Item = RecordBatch>,
{
    create_and_append_files_with_properties(
        catalog,
        namespace,
        table_name,
        iceberg_schema,
        HashMap::new(),
        files,
    )
    .await
}

/// The REST catalog honours a format version only from the `format-version` property;
/// `TableCreation::format_version` is a no-op against it.
pub async fn create_and_append_files_with_properties<F, B>(
    catalog: &impl Catalog,
    namespace: &str,
    table_name: &str,
    iceberg_schema: IcebergSchema,
    properties: HashMap<String, String>,
    files: F,
) -> Result<bool>
where
    F: IntoIterator<Item = B>,
    B: IntoIterator<Item = RecordBatch>,
{
    let files = files
        .into_iter()
        .map(|batches| (table_name.to_string(), Struct::empty(), batches));
    let seeded = seed_table(
        catalog,
        namespace,
        table_name,
        iceberg_schema,
        unpartitioned(),
        properties,
        files,
    )
    .await?;
    Ok(seeded.written)
}

/// Creates the table when absent or stale, then appends each `(file prefix, partition value,
/// batches)` entry as one data file in its own fast-append, making the `GROUP BY shard_key`
/// fan-out observable. A table that already holds data is left as is.
pub async fn seed_table<B>(
    catalog: &impl Catalog,
    namespace: &str,
    table_name: &str,
    iceberg_schema: IcebergSchema,
    partition_spec: UnboundPartitionSpec,
    properties: HashMap<String, String>,
    files: impl IntoIterator<Item = (String, Struct, B)>,
) -> Result<SeedHandle>
where
    B: IntoIterator<Item = RecordBatch>,
{
    let mut table = match empty_table_to_fill(
        catalog,
        namespace,
        table_name,
        iceberg_schema,
        partition_spec,
        properties,
    )
    .await?
    {
        Fixture::Fill(table) => *table,
        Fixture::Seeded(data_file_paths) => {
            return Ok(SeedHandle {
                data_file_paths,
                written: false,
            });
        }
    };
    let mut data_file_paths = Vec::new();
    for (prefix, partition, batches) in files {
        let data_files = write_data_files(
            &table,
            &prefix,
            partition,
            WriterProperties::default(),
            batches,
        )
        .await?;
        data_file_paths.extend(data_files.iter().map(|f| f.file_path().to_string()));
        table = commit_data_files(catalog, &table, data_files).await?;
    }
    Ok(SeedHandle {
        written: !data_file_paths.is_empty(),
        data_file_paths,
    })
}

enum Fixture {
    Fill(Box<Table>),
    Seeded(Vec<String>),
}

/// Creates the table when absent or stale. Returns it while it holds no data, else the
/// paths of its current data files.
async fn empty_table_to_fill(
    catalog: &impl Catalog,
    namespace: &str,
    table_name: &str,
    iceberg_schema: IcebergSchema,
    partition_spec: UnboundPartitionSpec,
    properties: HashMap<String, String>,
) -> Result<Fixture> {
    let ns = NamespaceIdent::new(namespace.to_string());
    let ident = TableIdent::new(ns.clone(), table_name.to_string());

    // The Docker warehouse outlives test runs, so a populated table with a stale schema
    // is dropped and recreated rather than silently pinning old columns.
    if catalog
        .table_exists(&ident)
        .await
        .context("check table exists")?
    {
        let table = catalog.load_table(&ident).await.context("load table")?;
        let paths = collect_current_snapshot_paths(&table).await?;
        let schema_matches = schema_field_signature(table.metadata().current_schema())
            == schema_field_signature(&iceberg_schema);
        if !paths.is_empty() && schema_matches {
            return Ok(Fixture::Seeded(paths));
        }
        catalog
            .drop_table(&ident)
            .await
            .context("drop stale-schema table before reseed")?;
    }

    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let creation = TableCreation::builder()
        .name(table_name.to_string())
        .schema(iceberg_schema)
        .partition_spec(partition_spec)
        .properties(properties)
        .build();
    let table = match catalog.create_table(&ns, creation).await {
        Ok(t) => t,
        Err(create_error) => catalog.load_table(&ident).await.with_context(|| {
            format!("create table failed ({create_error}); loading it instead also failed")
        })?,
    };
    let paths = collect_current_snapshot_paths(&table).await?;
    Ok(if paths.is_empty() {
        Fixture::Fill(Box::new(table))
    } else {
        Fixture::Seeded(paths)
    })
}

/// An empty spec, not a void field: a void field needs a one-value partition struct and
/// fails the commit ("Partition value is not compatible with partition type").
fn unpartitioned() -> UnboundPartitionSpec {
    UnboundPartitionSpec::builder().with_spec_id(0).build()
}

/// Each partition field needs an explicit field-id (partition ids start at 1000): an
/// unbound spec serializes `field-id: null`, which the REST catalog rejects.
fn identity_partition_spec(columns: &[(i32, &str)]) -> Result<UnboundPartitionSpec> {
    let fields = (1000..)
        .zip(columns)
        .map(|(field_id, (source_id, column))| {
            UnboundPartitionField::builder()
                .source_ids(vec![*source_id])
                .field_id(field_id)
                .name(column.to_string())
                .transform(Transform::Identity)
                .build()
                .with_context(|| format!("build the {column} partition field"))
        });
    Ok(UnboundPartitionSpec::builder()
        .with_spec_id(1)
        .add_partition_fields(fields.collect::<Result<Vec<_>>>()?)
        .context("build the identity partition spec")?
        .build())
}

pub async fn write_one_file_append(
    catalog: &impl Catalog,
    table: &Table,
    table_name: &str,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<()> {
    let data_files = write_data_files(
        table,
        table_name,
        Struct::empty(),
        WriterProperties::default(),
        batches,
    )
    .await?;
    commit_data_files(catalog, table, data_files).await?;
    Ok(())
}

/// Writes one uncommitted data file whose name starts with `<prefix>-`.
async fn write_data_files(
    table: &Table,
    prefix: &str,
    partition: Struct,
    properties: WriterProperties,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<DataFile>> {
    let schema = table.metadata().current_schema().clone();
    write_data_files_with_schema(table, prefix, partition, properties, schema, batches).await
}

/// `schema` may be a projection of the current schema, so a file can leave a column out.
async fn write_data_files_with_schema(
    table: &Table,
    prefix: &str,
    partition: Struct,
    properties: WriterProperties,
    schema: iceberg::spec::SchemaRef,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<DataFile>> {
    let file_name_gen = DefaultFileNameGenerator::new(
        prefix.to_string(),
        Some(uuid_suffix()),
        DataFileFormat::Parquet,
    );
    let rolling_builder = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(properties, schema.clone()),
        table.file_io().clone(),
        FlatLocationGenerator {
            base: table.metadata().location().to_string(),
        },
        file_name_gen,
    );
    let partition_key = iceberg::spec::PartitionKey::new(
        table.metadata().default_partition_spec().as_ref().clone(),
        schema.clone(),
        partition,
    );
    let mut writer = DataFileWriterBuilder::new(rolling_builder)
        .build(Some(partition_key))
        .await
        .with_context(|| format!("build the {prefix} data file writer"))?;
    for batch in batches {
        let batch = overlay_iceberg_field_ids(&batch, &schema)?;
        writer
            .write(batch)
            .await
            .with_context(|| format!("write a {prefix} batch"))?;
    }
    writer
        .close()
        .await
        .with_context(|| format!("close the {prefix} data file writer"))
}

pub async fn commit_data_files(
    catalog: &impl Catalog,
    table: &Table,
    data_files: Vec<DataFile>,
) -> Result<Table> {
    let tx = Transaction::new(table);
    let action = tx.fast_append().add_data_files(data_files);
    let tx = action.apply(tx).context("apply fast-append action")?;
    tx.commit(catalog).await.context("commit Iceberg snapshot")
}

async fn seed_events_table(catalog_url: &str, warehouse: &str) -> Result<SeedHandle> {
    seed_events_table_with_auth(catalog_url, warehouse, SeedCatalogAuth::default()).await
}

/// Lakekeeper routes by warehouse name from `GET /v1/config?warehouse=`, so only the
/// name is needed. Two data files make the shard fan-out observable.
pub async fn seed_events_table_with_auth(
    catalog_url: &str,
    warehouse: &str,
    auth: SeedCatalogAuth,
) -> Result<SeedHandle> {
    let catalog =
        build_seed_catalog_with_auth(catalog_url, warehouse, "lakehouse-e2e-seed", auth).await?;
    let mid = SEED_TOTAL_ROWS / 2;
    let files = [(1, mid), (mid + 1, SEED_TOTAL_ROWS)].map(|(first, last)| {
        (
            E2E_TABLE.to_string(),
            Struct::empty(),
            [make_events_batch(first, last)],
        )
    });
    seed_table(
        &catalog,
        E2E_NAMESPACE,
        E2E_TABLE,
        events_iceberg_schema()?,
        unpartitioned(),
        HashMap::new(),
        files,
    )
    .await
    .context("seed events table")
}

fn events_iceberg_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "score", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::required(4, "event_date", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::required(5, "event_ts", Type::Primitive(PrimitiveType::Timestamp)).into(),
        ])
        .build()
        .context("build events Iceberg schema")
}

/// Row values depend only on the id, so any split across files yields the same rows.
fn make_events_batch(first_id: usize, last_id: usize) -> RecordBatch {
    let ids: Vec<i64> = (first_id as i64..=last_id as i64).collect();
    let names: Vec<String> = (first_id..=last_id)
        .map(|i| format!("event-{i:02}"))
        .collect();
    let scores: Vec<f64> = (first_id..=last_id).map(|i| 5.0 * i as f64).collect();
    let dates: Vec<i32> = (first_id..=last_id)
        .map(|i| BASE_DATE + (i as i32 - 1))
        .collect();
    let timestamps: Vec<i64> = (first_id..=last_id)
        .map(|i| BASE_TS_MICROS + (i as i64 - 1) * 3_600_000_000)
        .collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
        Field::new("event_date", DataType::Date32, false),
        Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(scores)),
            Arc::new(Date32Array::from(dates)),
            Arc::new(TimestampMicrosecondArray::from(timestamps)),
        ],
    )
    .expect("events RecordBatch construction is infallible")
}

fn overlay_iceberg_field_ids(
    batch: &RecordBatch,
    iceberg_schema: &IcebergSchema,
) -> Result<RecordBatch> {
    let source_schema = batch.schema();
    let fields: Vec<Field> = source_schema
        .fields()
        .iter()
        .map(|field| {
            let id = iceberg_schema
                .field_id_by_name(field.name())
                .with_context(|| {
                    format!(
                        "Iceberg schema missing field '{}' for field-id overlay",
                        field.name()
                    )
                })?;
            let mut meta = field.metadata().clone();
            meta.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
            Ok(field.as_ref().clone().with_metadata(meta))
        })
        .collect::<Result<_>>()?;

    let schema = Arc::new(ArrowSchema::new_with_metadata(
        fields,
        source_schema.metadata().clone(),
    ));
    RecordBatch::try_new(schema, batch.columns().to_vec())
        .context("attach Iceberg field-id metadata")
}

#[derive(Clone)]
struct FlatLocationGenerator {
    base: String,
}

impl iceberg::writer::file_writer::location_generator::LocationGenerator for FlatLocationGenerator {
    fn generate_location(
        &self,
        _partition_key: Option<&iceberg::spec::PartitionKey>,
        file_name: &str,
    ) -> String {
        format!("{}/data/{}", self.base, file_name)
    }
}

/// Detects schema drift of a persisted table so it is reseeded, not reused.
fn schema_field_signature(schema: &IcebergSchema) -> Vec<(String, Type)> {
    schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| (f.name.clone(), (*f.field_type).clone()))
        .collect()
}

async fn collect_current_snapshot_paths(table: &Table) -> Result<Vec<String>> {
    if table.metadata().current_snapshot().is_none() {
        return Ok(Vec::new());
    }
    let scan = table
        .scan()
        .select_all()
        .build()
        .context("build scan for file enumeration")?;
    let tasks: Vec<_> = scan
        .plan_files()
        .await
        .context("plan files")?
        .try_collect()
        .await
        .context("collect file scan tasks")?;
    Ok(tasks
        .into_iter()
        .map(|t| t.data_file_path().to_string())
        .collect())
}

fn uuid_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    static CTR: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = CTR.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:x}-{seq:x}")
}

/// Ids match the events table, so an Exasol-side JOIN works.
async fn seed_labels_table(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-labels").await?;
    create_and_append(
        &catalog,
        E2E_NAMESPACE,
        E2E_TABLE_2,
        labels_iceberg_schema()?,
        [make_labels_batch(1, SEED_LABELS_ROWS)],
    )
    .await
    .context("seed labels table")?;
    Ok(())
}

fn labels_iceberg_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "label", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "score", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build labels Iceberg schema")
}

fn make_labels_batch(first_id: usize, last_id: usize) -> RecordBatch {
    let ids: Vec<i64> = (first_id as i64..=last_id as i64).collect();
    let labels: Vec<String> = (first_id..=last_id)
        .map(|i| format!("label-{i:02}"))
        .collect();
    let scores: Vec<String> = (first_id..=last_id).map(labels_score).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("score", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(labels)),
            Arc::new(StringArray::from(scores)),
        ],
    )
    .expect("labels RecordBatch construction is infallible")
}

/// `LABELS.score` shares its name with the DOUBLE `EVENTS.score` (`5.0 * id`) but differs
/// in type, value and sort order (it falls as `id` rises), so a join that reads one
/// relation's column for the other is visible in values, type and `ORDER BY`.
pub fn labels_score(id: usize) -> String {
    format!("score-{:02}", SEED_LABELS_ROWS + 1 - id)
}

// Star schema for join pushdown. The C_* and O_* column prefixes keep each column's
// relation obvious in a failure; events/labels share `id` and `score` to cover shared
// column names. fact_orders spans two files so the fact-side fan-out is observable;
// dim_customer's single smaller file makes it the broadcast side.

pub const E2E_DIM_TABLE: &str = "dim_customer";
pub const E2E_FACT_TABLE: &str = "fact_orders";
pub const DIM_CUSTOMER_ROWS: usize = 5;
pub const FACT_ORDERS_ROWS: usize = 10;

pub fn order_custkey(order_key: usize) -> i64 {
    (((order_key - 1) % DIM_CUSTOMER_ROWS) + 1) as i64
}

pub fn order_date_days(order_key: usize) -> i32 {
    BASE_DATE + (order_key as i32 - 1)
}

/// DataFusion's full-scale text and Exasol's trimmed form differ in length (#223).
pub const O_TOTALPRICE_PS: (u8, i8) = (10, 2);

/// Every value ends in `"00"`, so the trimmed form is 3 characters shorter, and the
/// integer digit count grows with the key so a `LENGTH(...)` filter discriminates rows.
pub fn order_totalprice_unscaled(order_key: usize) -> i64 {
    const VALUES: [i64; FACT_ORDERS_ROWS] = [
        100, 800, 2700, 6400, 12500, 21600, 291200, 512000, 729000, 1000000,
    ];
    VALUES[order_key - 1]
}

pub async fn seed_star_schema_with_auth(
    catalog_url: &str,
    warehouse: &str,
    auth: SeedCatalogAuth,
) -> Result<()> {
    let catalog =
        build_seed_catalog_with_auth(catalog_url, warehouse, "lakehouse-e2e-seed-star", auth)
            .await?;
    seed_star_tables(&catalog, E2E_NAMESPACE).await
}

fn dim_customer_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "C_CUSTKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "C_NAME", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build dim_customer Iceberg schema")
}

/// `dim_customer` and `fact_orders` in `namespace`.
async fn seed_star_tables(catalog: &impl Catalog, namespace: &str) -> Result<()> {
    let ns = NamespaceIdent::new(namespace.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for star schema")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    create_and_append_files(
        catalog,
        namespace,
        E2E_DIM_TABLE,
        dim_customer_schema()?,
        vec![vec![make_customer_batch(1, DIM_CUSTOMER_ROWS)]],
    )
    .await
    .context("seed dim_customer table")?;

    let (tp_p, tp_s) = O_TOTALPRICE_PS;
    let fact_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "O_ORDERKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "O_CUSTKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(3, "O_ORDERDATE", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::required(
                4,
                "O_TOTALPRICE",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: tp_p as u32,
                    scale: tp_s as u32,
                }),
            )
            .into(),
        ])
        .build()
        .context("build fact_orders Iceberg schema")?;
    let mid = FACT_ORDERS_ROWS / 2;
    create_and_append_files(
        catalog,
        namespace,
        E2E_FACT_TABLE,
        fact_schema,
        vec![
            vec![make_orders_batch(1, mid)],
            vec![make_orders_batch(mid + 1, FACT_ORDERS_ROWS)],
        ],
    )
    .await
    .context("seed fact_orders table")?;
    Ok(())
}

pub async fn seed_star_schema(catalog_url: &str, warehouse: &str) -> Result<()> {
    seed_star_schema_with_auth(catalog_url, warehouse, SeedCatalogAuth::default()).await
}

pub const LEFT_JOIN_NAMESPACE: &str = "e2e_left_join";
/// A `dim_customer` that holds no data file.
pub const E2E_EMPTY_DIM_TABLE: &str = "no_customer";

/// The star schema beside [`E2E_EMPTY_DIM_TABLE`], in a namespace of its own so that no other
/// suite enumerates the empty table.
pub async fn seed_left_join(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog_with_auth(
        catalog_url,
        warehouse,
        "lakehouse-e2e-seed-left-join",
        SeedCatalogAuth::default(),
    )
    .await?;
    seed_star_tables(&catalog, LEFT_JOIN_NAMESPACE).await?;
    create_and_append_files(
        &catalog,
        LEFT_JOIN_NAMESPACE,
        E2E_EMPTY_DIM_TABLE,
        dim_customer_schema()?,
        Vec::<Vec<RecordBatch>>::new(),
    )
    .await
    .context("create the empty no_customer table")?;
    Ok(())
}

fn make_customer_batch(first_key: usize, last_key: usize) -> RecordBatch {
    let keys: Vec<i64> = (first_key as i64..=last_key as i64).collect();
    let names: Vec<String> = (first_key..=last_key)
        .map(|k| format!("customer-{k:02}"))
        .collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("C_CUSTKEY", DataType::Int64, false),
        Field::new("C_NAME", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("dim_customer RecordBatch construction is infallible")
}

fn make_orders_batch(first_key: usize, last_key: usize) -> RecordBatch {
    let order_keys: Vec<i64> = (first_key as i64..=last_key as i64).collect();
    let cust_keys: Vec<i64> = (first_key..=last_key).map(order_custkey).collect();
    let dates: Vec<i32> = (first_key..=last_key).map(order_date_days).collect();
    let total_prices: Vec<i128> = (first_key..=last_key)
        .map(|k| order_totalprice_unscaled(k) as i128)
        .collect();
    let (tp_p, tp_s) = O_TOTALPRICE_PS;

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("O_ORDERKEY", DataType::Int64, false),
        Field::new("O_CUSTKEY", DataType::Int64, false),
        Field::new("O_ORDERDATE", DataType::Date32, false),
        Field::new("O_TOTALPRICE", DataType::Decimal128(tp_p, tp_s), false),
    ]));

    let total_price_array = Decimal128Array::from(total_prices)
        .with_precision_and_scale(tp_p, tp_s)
        .expect("O_TOTALPRICE precision/scale is valid");

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(order_keys)),
            Arc::new(Int64Array::from(cust_keys)),
            Arc::new(Date32Array::from(dates)),
            Arc::new(total_price_array),
        ],
    )
    .expect("fact_orders RecordBatch construction is infallible")
}

// `fact_lineitem` (FK to orders and suppliers) and `dim_supplier` extend the star
// schema to 3- and 4-table join shapes for the N-scan fallback tests (#76).
// `L_RETURNFLAG` alternates R/N and `L_EXTENDEDPRICE` is numeric, for grouped
// scalar-over-aggregate join tests.

pub const E2E_LINEITEM_TABLE: &str = "fact_lineitem";
pub const E2E_SUPPLIER_TABLE: &str = "dim_supplier";
pub const LINES_PER_ORDER: usize = 2;
pub const LINEITEM_ROWS: usize = FACT_ORDERS_ROWS * LINES_PER_ORDER;
pub const SUPPLIER_ROWS: usize = 3;

pub fn line_suppkey(order_key: usize) -> i64 {
    (((order_key - 1) % SUPPLIER_ROWS) + 1) as i64
}

pub fn line_returnflag(row: usize) -> &'static str {
    if row % 2 == 1 { "R" } else { "N" }
}

/// Deterministic per row so the expected `AVG` can be computed independently in Rust.
pub fn line_extendedprice(row: usize) -> f64 {
    1000.0 + (row as f64) * 10.0
}

pub async fn seed_multi_table_join_extension(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-multijoin").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for multi-table join extension")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let supplier_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "S_SUPPKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "S_NAME", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build dim_supplier Iceberg schema")?;
    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_SUPPLIER_TABLE,
        supplier_schema,
        vec![vec![make_supplier_batch(1, SUPPLIER_ROWS)]],
    )
    .await
    .context("seed dim_supplier table")?;

    let lineitem_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "L_ORDERKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "L_LINENUMBER", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(3, "L_SUPPKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(4, "L_QUANTITY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(5, "L_RETURNFLAG", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(6, "L_EXTENDEDPRICE", Type::Primitive(PrimitiveType::Double))
                .into(),
        ])
        .build()
        .context("build fact_lineitem Iceberg schema")?;
    let mid = LINEITEM_ROWS / 2;
    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_LINEITEM_TABLE,
        lineitem_schema,
        vec![
            vec![make_lineitem_batch(1, mid)],
            vec![make_lineitem_batch(mid + 1, LINEITEM_ROWS)],
        ],
    )
    .await
    .context("seed fact_lineitem table")?;
    Ok(())
}

pub const E2E_BLANK_LABEL_TABLE: &str = "dim_blank_label";
fn make_blank_label_batch() -> RecordBatch {
    let labels = ["", "", "alpha", "bravo", "charlie"];
    let keys: Vec<i64> = (1..=labels.len() as i64).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("B_CUSTKEY", DataType::Int64, false),
        Field::new("B_LABEL", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(StringArray::from(labels.to_vec())),
        ],
    )
    .expect("dim_blank_label RecordBatch construction is infallible")
}

/// Two empty-string labels ahead of three ascending ones, for the broadcast top-N
/// empty-string-ranks-as-NULL tests (#309).
pub async fn seed_blank_label_table(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-blank-label").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for dim_blank_label")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "B_CUSTKEY", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "B_LABEL", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build dim_blank_label Iceberg schema")?;
    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_BLANK_LABEL_TABLE,
        schema,
        vec![vec![make_blank_label_batch()]],
    )
    .await
    .context("seed dim_blank_label table")?;
    Ok(())
}

pub const EMPTY_STRING_NAMESPACE: &str = "e2e_empty_string";
pub const EMPTY_STRING_TABLE: &str = "empty_strings";

type EmptyStringRow = (
    i64,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static [u8]>,
);

/// `(id, s, k, b)` per data file of [`EMPTY_STRING_TABLE`]. The first file holds empty values
/// and no NULL, the second NULLs and no empty value, the third neither. `b` holds UTF-8, so
/// `BINARY_AS_STRING` reads it.
pub const EMPTY_STRING_FILES: [&[EmptyStringRow]; 3] = [
    &[
        (1, Some("event-01"), Some("event-01"), Some(b"a")),
        (2, Some(""), Some(""), Some(b"")),
        (3, Some("TRUCK"), Some("x"), Some(b"b")),
        (4, Some(""), Some("TRUCK"), Some(b"c")),
    ],
    &[
        (5, None, None, None),
        (6, Some("zulu"), Some("zulu"), Some(b"d")),
        (7, Some("yankee"), None, None),
    ],
    &[
        (8, Some("x-ray"), Some("x-ray"), Some(b"e")),
        (9, Some("whiskey"), Some("U"), Some(b"f")),
    ],
];

fn make_empty_string_batch(rows: &[EmptyStringRow]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("k", DataType::Utf8, true),
        Field::new("b", DataType::Binary, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter(rows.iter().map(|row| row.2))),
            Arc::new(BinaryArray::from_iter(rows.iter().map(|row| row.3))),
        ],
    )
    .expect("empty_strings RecordBatch construction is infallible")
}

pub const DOUBLE_NAN_NAMESPACE: &str = "e2e_double_nan";
pub const DOUBLE_NAN_TABLE: &str = "readings";

/// `(id, val, k)`, both doubles.
type DoubleNanRow = (i64, Option<f64>, Option<f64>);

/// `(id, val, k)` per data file of [`DOUBLE_NAN_TABLE`]. The first file holds NaNs and no NULL,
/// so a null count alone would prune it from `val IS NULL`. Row 1 holds NaN in both columns.
pub const DOUBLE_NAN_FILES: [&[DoubleNanRow]; 3] = [
    &[
        (1, Some(f64::NAN), Some(f64::NAN)),
        (2, Some(f64::NAN), Some(2.0)),
    ],
    &[
        (3, Some(0.0), Some(1.0)),
        (4, Some(150.5), Some(2.0)),
        (5, None, Some(1.0)),
        (6, Some(250.0), Some(250.0)),
    ],
    &[
        (7, Some(-5.0), Some(1.0)),
        (8, Some(1.0), None),
        (9, Some(f64::NAN), Some(1.0)),
        (10, Some(120.0), Some(2.0)),
    ],
];

fn make_double_nan_batch(rows: &[DoubleNanRow]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
        Field::new("k", DataType::Float64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.1))),
            Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.2))),
        ],
    )
    .expect("readings RecordBatch construction is infallible")
}

/// Doubles that are NaN, NULL, or neither, one data file per entry of [`DOUBLE_NAN_FILES`] (#393).
pub async fn seed_double_nans(catalog_url: &str, warehouse: &str) -> Result<SeedHandle> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-double-nans").await?;
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "val", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(3, "k", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .context("build readings Iceberg schema")?;
    let files = DOUBLE_NAN_FILES.iter().map(|rows| {
        (
            DOUBLE_NAN_TABLE.to_string(),
            Struct::empty(),
            vec![make_double_nan_batch(rows)],
        )
    });
    seed_table(
        &catalog,
        DOUBLE_NAN_NAMESPACE,
        DOUBLE_NAN_TABLE,
        schema,
        unpartitioned(),
        HashMap::new(),
        files,
    )
    .await
    .context("seed readings table")
}

/// Strings and variable-length binary values that are empty, NULL, or neither, one data file per
/// entry of [`EMPTY_STRING_FILES`] (#203).
pub async fn seed_empty_strings(catalog_url: &str, warehouse: &str) -> Result<SeedHandle> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-empty-strings").await?;
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "s", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "k", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "b", Type::Primitive(PrimitiveType::Binary)).into(),
        ])
        .build()
        .context("build empty_strings Iceberg schema")?;
    let files = EMPTY_STRING_FILES.iter().map(|rows| {
        (
            EMPTY_STRING_TABLE.to_string(),
            Struct::empty(),
            vec![make_empty_string_batch(rows)],
        )
    });
    seed_table(
        &catalog,
        EMPTY_STRING_NAMESPACE,
        EMPTY_STRING_TABLE,
        schema,
        unpartitioned(),
        HashMap::new(),
        files,
    )
    .await
    .context("seed empty_strings table")
}

pub const CLUSTERED_JOIN_NAMESPACE: &str = "e2e_join_clustered";
pub const CLUSTERED_FACT_TABLE: &str = "fact_clustered";
pub const CLUSTERED_DIM_TABLE: &str = "dim_clustered";
pub const CLUSTERED_KEYS: i64 = 16;
pub const CLUSTERED_ROWS_PER_KEY: i64 = 64;
/// The dimension rows whose `C_REGION` is `hot`.
pub const CLUSTERED_HOT_KEYS: [i64; 3] = [3, 4, 5];

/// The second join-key column of key `k`, `O_SEGMENT` on the fact and `C_SEGMENT` on the
/// dimension, so a composite key joins the clustered fixture.
pub fn clustered_segment(key: i64) -> i64 {
    key % 4
}

/// One fact data file whose row group `k` holds only `O_CUSTKEY = k`, and one dimension row
/// per key, named `c{k}`. Both carry the key's [`clustered_segment`].
pub async fn seed_clustered_join(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-clustered-join").await?;
    let long = || Type::Primitive(PrimitiveType::Long);
    let string = || Type::Primitive(PrimitiveType::String);

    let fact_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "O_ORDERKEY", long()).into(),
            NestedField::required(2, "O_CUSTKEY", long()).into(),
            NestedField::required(3, "O_SEGMENT", long()).into(),
        ])
        .build()
        .context("build fact_clustered Iceberg schema")?;
    if let Fixture::Fill(table) = empty_table_to_fill(
        &catalog,
        CLUSTERED_JOIN_NAMESPACE,
        CLUSTERED_FACT_TABLE,
        fact_schema,
        unpartitioned(),
        HashMap::new(),
    )
    .await?
    {
        let rows = CLUSTERED_KEYS * CLUSTERED_ROWS_PER_KEY;
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("O_ORDERKEY", DataType::Int64, false),
                Field::new("O_CUSTKEY", DataType::Int64, false),
                Field::new("O_SEGMENT", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| i / CLUSTERED_ROWS_PER_KEY),
                )),
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| clustered_segment(i / CLUSTERED_ROWS_PER_KEY)),
                )),
            ],
        )
        .expect("fact_clustered RecordBatch construction is infallible");
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(CLUSTERED_ROWS_PER_KEY as usize))
            .build();
        let data_files = write_data_files(
            &table,
            CLUSTERED_FACT_TABLE,
            Struct::empty(),
            properties,
            [batch],
        )
        .await?;
        commit_data_files(&catalog, &table, data_files)
            .await
            .context("commit fact_clustered")?;
    }

    let dim_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "C_CUSTKEY", long()).into(),
            NestedField::required(2, "C_NAME", string()).into(),
            NestedField::required(3, "C_REGION", string()).into(),
            NestedField::required(4, "C_SEGMENT", long()).into(),
        ])
        .build()
        .context("build dim_clustered Iceberg schema")?;
    let keys = 0..CLUSTERED_KEYS;
    let dim_batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("C_CUSTKEY", DataType::Int64, false),
            Field::new("C_NAME", DataType::Utf8, false),
            Field::new("C_REGION", DataType::Utf8, false),
            Field::new("C_SEGMENT", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(keys.clone())),
            Arc::new(StringArray::from_iter_values(
                keys.clone().map(|k| format!("c{k}")),
            )),
            Arc::new(StringArray::from_iter_values(keys.clone().map(|k| {
                if CLUSTERED_HOT_KEYS.contains(&k) {
                    "hot"
                } else {
                    "cold"
                }
            }))),
            Arc::new(Int64Array::from_iter_values(keys.map(clustered_segment))),
        ],
    )
    .expect("dim_clustered RecordBatch construction is infallible");
    create_and_append(
        &catalog,
        CLUSTERED_JOIN_NAMESPACE,
        CLUSTERED_DIM_TABLE,
        dim_schema,
        [dim_batch],
    )
    .await
    .context("seed dim_clustered")?;
    Ok(())
}

fn make_supplier_batch(first_key: usize, last_key: usize) -> RecordBatch {
    let keys: Vec<i64> = (first_key as i64..=last_key as i64).collect();
    let names: Vec<String> = (first_key..=last_key)
        .map(|k| format!("supplier-{k:02}"))
        .collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("S_SUPPKEY", DataType::Int64, false),
        Field::new("S_NAME", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("dim_supplier RecordBatch construction is infallible")
}

fn make_lineitem_batch(first_row: usize, last_row: usize) -> RecordBatch {
    let order_keys: Vec<i64> = (first_row..=last_row)
        .map(|r| (((r - 1) / LINES_PER_ORDER) + 1) as i64)
        .collect();
    let line_numbers: Vec<i64> = (first_row..=last_row)
        .map(|r| (((r - 1) % LINES_PER_ORDER) + 1) as i64)
        .collect();
    let supp_keys: Vec<i64> = order_keys
        .iter()
        .map(|&order_key| line_suppkey(order_key as usize))
        .collect();
    let quantities: Vec<i64> = (first_row..=last_row)
        .map(|r| (r % 10 + 1) as i64)
        .collect();
    let return_flags: Vec<&'static str> = (first_row..=last_row).map(line_returnflag).collect();
    let extended_prices: Vec<f64> = (first_row..=last_row).map(line_extendedprice).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("L_ORDERKEY", DataType::Int64, false),
        Field::new("L_LINENUMBER", DataType::Int64, false),
        Field::new("L_SUPPKEY", DataType::Int64, false),
        Field::new("L_QUANTITY", DataType::Int64, false),
        Field::new("L_RETURNFLAG", DataType::Utf8, false),
        Field::new("L_EXTENDEDPRICE", DataType::Float64, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(order_keys)),
            Arc::new(Int64Array::from(line_numbers)),
            Arc::new(Int64Array::from(supp_keys)),
            Arc::new(Int64Array::from(quantities)),
            Arc::new(StringArray::from(return_flags)),
            Arc::new(Float64Array::from(extended_prices)),
        ],
    )
    .expect("fact_lineitem RecordBatch construction is infallible")
}

/// One data file per partition value with disjoint, contiguous id ranges, so per-file
/// min/max bounds are tight.
pub async fn seed_partitioned(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-regions").await?;
    let files = [
        (PART_VAL_NORTH, PART_NORTH_IDS),
        (PART_VAL_CENTRAL, PART_CENTRAL_IDS),
        (PART_VAL_SOUTH, PART_SOUTH_IDS),
    ]
    .map(|(region, (first_id, last_id))| {
        (
            format!("{E2E_PART_TABLE}-{region}-{PART_FILE_NAME_URL_CHARS}"),
            Struct::from_iter([Some(Literal::string(region))]),
            [make_regions_batch(first_id, last_id, region)],
        )
    });
    seed_table(
        &catalog,
        E2E_NAMESPACE,
        E2E_PART_TABLE,
        regions_iceberg_schema()?,
        identity_partition_spec(&[(2, PART_COL)])?,
        HashMap::new(),
        files,
    )
    .await?;
    Ok(())
}

/// Not [`seed_table`]: its staleness check reads the schema alone, never the location.
pub async fn seed_odd_root(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-odd-root").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    let ident = TableIdent::new(ns.clone(), E2E_ODD_ROOT_TABLE.to_string());
    if catalog
        .table_exists(&ident)
        .await
        .context("check table exists")?
    {
        let table = catalog.load_table(&ident).await.context("load table")?;
        if table.metadata().location() == ODD_ROOT_LOCATION
            && !collect_current_snapshot_paths(&table).await?.is_empty()
        {
            return Ok(());
        }
        catalog
            .drop_table(&ident)
            .await
            .context("drop the stale odd-root table")?;
    }
    let creation = TableCreation::builder()
        .name(E2E_ODD_ROOT_TABLE.to_string())
        .schema(regions_iceberg_schema()?)
        .partition_spec(unpartitioned())
        .location(ODD_ROOT_LOCATION.to_string())
        .properties(HashMap::new())
        .build();
    let mut table = catalog
        .create_table(&ns, creation)
        .await
        .context("create the odd-root table")?;
    for (region, (first_id, last_id)) in [
        (PART_VAL_NORTH, PART_NORTH_IDS),
        (PART_VAL_CENTRAL, PART_CENTRAL_IDS),
        (PART_VAL_SOUTH, PART_SOUTH_IDS),
    ] {
        let data_files = write_data_files(
            &table,
            &format!("{E2E_ODD_ROOT_TABLE}-{region}-{PART_FILE_NAME_URL_CHARS}"),
            Struct::empty(),
            WriterProperties::default(),
            [make_regions_batch(first_id, last_id, region)],
        )
        .await?;
        table = commit_data_files(&catalog, &table, data_files).await?;
    }
    Ok(())
}

fn regions_iceberg_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, PART_COL, Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build regions Iceberg schema")
}

fn make_regions_batch(first_id: usize, last_id: usize, region: &str) -> RecordBatch {
    let ids: Vec<i64> = (first_id as i64..=last_id as i64).collect();
    let regions: Vec<&str> = vec![region; last_id - first_id + 1];

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(PART_COL, DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
        ],
    )
    .expect("regions RecordBatch construction is infallible")
}

/// Identity-partitioned on `p`, one data file per fixture label. The file name starts with
/// `pc_<label>-`, so a plan's file list names the labels it scans.
pub async fn seed_pruning_cases(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-pruning").await?;
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(
                2,
                PRUNING_PARTITION_COLUMN,
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
            NestedField::optional(3, "k", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(4, "s", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(5, "x", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(6, "ts", Type::Primitive(PrimitiveType::Timestamp)).into(),
            NestedField::optional(
                7,
                PRUNING_TYPED_PARTITION_COLUMN,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 4,
                    scale: 1,
                }),
            )
            .into(),
            NestedField::optional(
                8,
                "d",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }),
            )
            .into(),
            NestedField::optional(9, "f", Type::Primitive(PrimitiveType::Float)).into(),
            NestedField::optional(10, "dt", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(11, "tz", Type::Primitive(PrimitiveType::Timestamptz)).into(),
        ])
        .build()
        .context("build pruning fixture Iceberg schema")?;
    let Fixture::Fill(table) = empty_table_to_fill(
        &catalog,
        PRUNING_NAMESPACE,
        PRUNING_TABLE,
        iceberg_schema,
        identity_partition_spec(&[
            (2, PRUNING_PARTITION_COLUMN),
            (7, PRUNING_TYPED_PARTITION_COLUMN),
        ])?,
        HashMap::new(),
    )
    .await?
    else {
        return Ok(());
    };

    let mut data_files = Vec::new();
    for file in &PRUNING_FILES {
        data_files.extend(
            write_data_files(
                &table,
                &iceberg_file_prefix(file),
                Struct::from_iter([
                    file.partition.map(Literal::string),
                    file.typed_partition
                        .map(|value| Literal::decimal(decimal_unscaled(value))),
                ]),
                pruning_writer_properties(),
                [pruning_batch(file)],
            )
            .await?,
        );
    }
    commit_data_files(&catalog, &table, data_files)
        .await
        .context("commit the pruning fixture data files")?;
    Ok(())
}

// iceberg-rust has no rename in its schema-evolution API, so the rename (#26) is applied via a
// raw REST `add-schema` + `set-current-schema` commit to the Java REST fixture.

pub const E2E_EVO_TABLE: &str = "evo";
/// Written before the rename (physical parquet column `score`).
pub const EVO_PRE_RENAME_IDS: (i64, i64) = (1, 5);
/// Written after the rename (physical parquet column `rating`).
pub const EVO_POST_RENAME_IDS: (i64, i64) = (6, 10);
pub const EVO_TOTAL_ROWS: usize = 10;
pub const EVO_OLD_COL: &str = "score";
pub const EVO_NEW_COL: &str = "rating";

/// A field-id reader must bind pre- and post-rename files to `rating` by field-id 2.
/// Not idempotent: drops and recreates `evo` so every run starts from a known state.
pub async fn seed_renamed_column(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-evo").await?;

    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    let ident = TableIdent::new(ns.clone(), E2E_EVO_TABLE.to_string());

    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for evo")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    if catalog
        .table_exists(&ident)
        .await
        .context("check evo table exists")?
    {
        catalog
            .drop_table(&ident)
            .await
            .context("drop existing evo table")?;
    }

    let partition_spec = UnboundPartitionSpec::builder().with_spec_id(0).build();
    let creation = TableCreation::builder()
        .name(E2E_EVO_TABLE.to_string())
        .schema(evo_schema(0, EVO_OLD_COL)?)
        .partition_spec(partition_spec)
        .properties(HashMap::new())
        .build();
    let table = catalog
        .create_table(&ns, creation)
        .await
        .context("create evo table")?;

    let (a0, a1) = EVO_PRE_RENAME_IDS;
    write_one_file_append(
        &catalog,
        &table,
        E2E_EVO_TABLE,
        [make_evo_batch(a0, a1, EVO_OLD_COL)],
    )
    .await
    .context("append evo file A (pre-rename)")?;

    // Rename field-id 2 `score` → `rating` via a raw REST catalog commit.
    let table = catalog
        .load_table(&ident)
        .await
        .context("reload evo before rename")?;
    let current_schema_id = table.metadata().current_schema_id();
    rest_replace_current_schema(
        catalog_url,
        E2E_NAMESPACE,
        E2E_EVO_TABLE,
        current_schema_id,
        evo_schema(current_schema_id + 1, EVO_NEW_COL)?,
    )
    .await
    .context("REST rename score -> rating")?;

    let table = catalog
        .load_table(&ident)
        .await
        .context("reload evo after rename")?;
    assert_eq!(
        table
            .metadata()
            .current_schema()
            .field_by_id(2)
            .map(|f| f.name.as_str()),
        Some(EVO_NEW_COL),
        "REST rename did not take effect: field-id 2 is not '{EVO_NEW_COL}'"
    );
    let (b0, b1) = EVO_POST_RENAME_IDS;
    write_one_file_append(
        &catalog,
        &table,
        E2E_EVO_TABLE,
        [make_evo_batch(b0, b1, EVO_NEW_COL)],
    )
    .await
    .context("append evo file B (post-rename)")?;

    Ok(())
}

/// Field-id 2 stays fixed regardless of `col2`: that stable id is the point of the repro.
fn evo_schema(schema_id: i32, col2: &str) -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, col2, Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .context("build evo Iceberg schema")
}

fn make_evo_batch(first_id: i64, last_id: i64, col2: &str) -> RecordBatch {
    let ids: Vec<i64> = (first_id..=last_id).collect();
    let vals: Vec<f64> = (first_id..=last_id).map(|i| 10.0 * i as f64).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(col2, DataType::Float64, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Float64Array::from(vals)),
        ],
    )
    .expect("evo RecordBatch construction is infallible")
}

// Iceberg projection rule (3): a field added after a data file was written reads as
// absent from that file and must return its `initial-default` (#27). ns-precision
// timestamps are not expressible in this catalog and are covered by unit tests only.

pub const EVO_INITDEF_TABLE: &str = "initdef";
pub const EVO_INITDEF_PRE_ADD_IDS: (i64, i64) = (1, 3);
pub const EVO_INITDEF_POST_ADD_IDS: (i64, i64) = (4, 6);
pub const EVO_INITDEF_TOTAL_ROWS: usize = 6;

/// Added REQUIRED-with-default: an absent required field returns its default, not an error.
pub const EVO_INITDEF_COL_BOOL: &str = "c_bool";
pub const EVO_INITDEF_COL_INT: &str = "c_int";
pub const EVO_INITDEF_COL_LONG: &str = "c_long";
pub const EVO_INITDEF_COL_FLOAT: &str = "c_float";
pub const EVO_INITDEF_COL_DOUBLE: &str = "c_double";
pub const EVO_INITDEF_COL_STRING: &str = "c_string";
pub const EVO_INITDEF_COL_DATE: &str = "c_date";
pub const EVO_INITDEF_COL_TS: &str = "c_ts";
pub const EVO_INITDEF_COL_DECIMAL: &str = "c_decimal";
pub const EVO_INITDEF_COL_TSTZ: &str = "c_tstz";
pub const EVO_INITDEF_COL_TIME: &str = "c_time";
/// Added REQUIRED-with-default of a type whose Arrow tag is `utf8`.
pub const EVO_INITDEF_COL_TIME_REQ: &str = "c_time_req";
pub const EVO_INITDEF_COL_DEC38: &str = "c_dec38";
pub const EVO_INITDEF_COL_BINARY: &str = "c_binary";
pub const EVO_INITDEF_COL_FIXED: &str = "c_fixed";
pub const EVO_INITDEF_COL_UUID: &str = "c_uuid";

/// Greater than `i32::MAX`, so a Long/Int mix-up is caught.
const INITDEF_LONG_DEFAULT: i64 = 4_200_000_000;
const INITDEF_DECIMAL_DEFAULT_UNSCALED: i128 = 12_345;
const INITDEF_DECIMAL_REAL_UNSCALED: i128 = 67_890;
const INITDEF_REAL_DATE_DAYS: i32 = BASE_DATE + 182;
const MICROS_PER_DAY: i64 = 86_400_000_000;
const MICROS_PER_HOUR: i64 = 3_600_000_000;
/// Noon, not midnight, so a session-timezone offset cannot roll the asserted date.
const INITDEF_DEFAULT_TS_MICROS: i64 = BASE_TS_MICROS + 12 * MICROS_PER_HOUR;
const INITDEF_REAL_TS_MICROS: i64 = BASE_TS_MICROS + 182 * MICROS_PER_DAY + 12 * MICROS_PER_HOUR;
/// Deliberately the same UTC instant as `c_ts`'s default.
const INITDEF_DEFAULT_TSTZ_MICROS: i64 = BASE_TS_MICROS + 12 * MICROS_PER_HOUR;
const INITDEF_REAL_TSTZ_MICROS: i64 = BASE_TS_MICROS + 182 * MICROS_PER_DAY + 12 * MICROS_PER_HOUR;
/// 22:31:08.123456. A rendered-default column stores its default as the post-add value too, so
/// one expected text proves a pre-add row reads exactly as a stored value of the column.
const INITDEF_TIME_MICROS: i64 = (22 * 3600 + 31 * 60 + 8) * 1_000_000 + 123_456;
const INITDEF_BINARY: [u8; 4] = [0xde, 0xad, 0xbe, 0xef];
const INITDEF_FIXED: [u8; 4] = [0x01, 0x02, 0x03, 0x04];
const INITDEF_UUID: &str = "01234567-89ab-cdef-0123-456789abcdef";

pub enum ExpectedValue {
    Bool(bool),
    Num(f64),
    Text(&'static str),
    /// Matched by the leading `YYYY-MM-DD`, robust to fractional-second and session-timezone
    /// rendering differences.
    DatePrefix(&'static str),
}

impl ExpectedValue {
    pub fn matches(&self, actual: &serde_json::Value) -> bool {
        match self {
            ExpectedValue::Bool(b) => {
                actual.as_bool() == Some(*b)
                    || actual.as_i64().map(|i| (i != 0) == *b).unwrap_or(false)
                    || actual
                        .as_str()
                        .map(|s| (s.eq_ignore_ascii_case("true") || s == "1") == *b)
                        .unwrap_or(false)
            }
            ExpectedValue::Num(n) => actual
                .as_f64()
                .or_else(|| actual.as_str().and_then(|s| s.parse::<f64>().ok()))
                .map(|g| (g - n).abs() < 1e-6)
                .unwrap_or(false),
            ExpectedValue::Text(t) => actual.as_str() == Some(*t),
            ExpectedValue::DatePrefix(p) => {
                actual.as_str().map(|s| s.starts_with(p)).unwrap_or(false)
            }
        }
    }
}

pub struct InitDefColumn {
    pub name: &'static str,
    pub required: bool,
    pub default: ExpectedValue,
    pub real: ExpectedValue,
}

/// `c_bool` is REQUIRED-with-default; the rest are NULLABLE-with-default.
pub fn initdef_columns() -> Vec<InitDefColumn> {
    vec![
        InitDefColumn {
            name: EVO_INITDEF_COL_BOOL,
            required: true,
            default: ExpectedValue::Bool(true),
            real: ExpectedValue::Bool(false),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_INT,
            required: false,
            default: ExpectedValue::Num(42.0),
            real: ExpectedValue::Num(7.0),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_LONG,
            required: false,
            default: ExpectedValue::Num(INITDEF_LONG_DEFAULT as f64),
            real: ExpectedValue::Num(99.0),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_FLOAT,
            required: false,
            default: ExpectedValue::Num(1.5),
            real: ExpectedValue::Num(2.5),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_DOUBLE,
            required: false,
            default: ExpectedValue::Num(2.5),
            real: ExpectedValue::Num(9.75),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_STRING,
            required: false,
            default: ExpectedValue::Text("dflt"),
            real: ExpectedValue::Text("realv"),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_DATE,
            required: false,
            default: ExpectedValue::DatePrefix("2024-01-01"),
            real: ExpectedValue::DatePrefix("2024-07-01"),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_TS,
            required: false,
            default: ExpectedValue::DatePrefix("2024-01-01"),
            real: ExpectedValue::DatePrefix("2024-07-01"),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_DECIMAL,
            required: false,
            default: ExpectedValue::Num(123.45),
            real: ExpectedValue::Num(678.90),
        },
        InitDefColumn {
            name: EVO_INITDEF_COL_TSTZ,
            required: false,
            default: ExpectedValue::DatePrefix("2024-01-01"),
            real: ExpectedValue::DatePrefix("2024-07-01"),
        },
        rendered_initdef_column(EVO_INITDEF_COL_TIME, false, "22:31:08.123456"),
        rendered_initdef_column(EVO_INITDEF_COL_TIME_REQ, true, "22:31:08.123456"),
        rendered_initdef_column(EVO_INITDEF_COL_DEC38, false, "123.45"),
        rendered_initdef_column(EVO_INITDEF_COL_BINARY, false, "deadbeef"),
        rendered_initdef_column(EVO_INITDEF_COL_FIXED, false, "01020304"),
        rendered_initdef_column(
            EVO_INITDEF_COL_UUID,
            false,
            "0123456789abcdef0123456789abcdef",
        ),
    ]
}

fn rendered_initdef_column(
    name: &'static str,
    required: bool,
    text: &'static str,
) -> InitDefColumn {
    InitDefColumn {
        name,
        required,
        default: ExpectedValue::Text(text),
        real: ExpectedValue::Text(text),
    }
}

/// Not idempotent: drops and recreates `initdef` so every run starts clean.
pub async fn seed_added_columns_initial_default(catalog_url: &str, warehouse: &str) -> Result<()> {
    seed_v3_added_columns(
        catalog_url,
        warehouse,
        EVO_INITDEF_TABLE,
        initdef_post_add_schema,
        Some(make_initdef_full_batch),
    )
    .await
}

pub const EVO_INITDEF_REFUSED_TABLE: &str = "initdef_refused";
/// Readable sibling of the refused column, so a query that skips the refused column still reads.
pub const EVO_INITDEF_REFUSED_COL_OK: &str = "c_ok";
/// `decimal(5,10)`: Arrow holds no decimal whose scale exceeds its precision, so its default
/// cannot be read at the declared type and the adapter refuses the column.
pub const EVO_INITDEF_REFUSED_COL_BAD: &str = "c_bad";

/// One pre-add file of ids 1 to 3, then `c_ok` and `c_bad` added with an `initial-default`. No
/// post-add file, because Arrow cannot write a `decimal(5,10)` value.
pub async fn seed_unreadable_initial_default(catalog_url: &str, warehouse: &str) -> Result<()> {
    seed_v3_added_columns(
        catalog_url,
        warehouse,
        EVO_INITDEF_REFUSED_TABLE,
        |schema_id| {
            IcebergSchema::builder()
                .with_schema_id(schema_id)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        EVO_INITDEF_REFUSED_COL_OK,
                        Type::Primitive(PrimitiveType::Int),
                    )
                    .with_initial_default(Literal::int(42))
                    .into(),
                    NestedField::optional(
                        3,
                        EVO_INITDEF_REFUSED_COL_BAD,
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 5,
                            scale: 10,
                        }),
                    )
                    .with_initial_default(Literal::decimal(1234))
                    .into(),
                ])
                .build()
                .context("build initdef_refused post-add Iceberg schema")
        },
        None,
    )
    .await
}

/// A format-version 3 table (non-null `initial-default` values need v3) whose first file holds
/// only `id` 1 to 3, after which `post_add_schema` becomes current and `post_add_batch`, when
/// given, lands as a second file. Drops and recreates the table so every run starts clean.
async fn seed_v3_added_columns(
    catalog_url: &str,
    warehouse: &str,
    table_name: &str,
    post_add_schema: impl Fn(i32) -> Result<IcebergSchema>,
    post_add_batch: Option<fn(i64, i64) -> RecordBatch>,
) -> Result<()> {
    let catalog = build_seed_catalog(
        catalog_url,
        warehouse,
        &format!("lakehouse-e2e-seed-{table_name}"),
    )
    .await?;

    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    let ident = TableIdent::new(ns.clone(), table_name.to_string());

    if !catalog
        .namespace_exists(&ns)
        .await
        .with_context(|| format!("check namespace for {table_name}"))?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    if catalog
        .table_exists(&ident)
        .await
        .with_context(|| format!("check {table_name} table exists"))?
    {
        catalog
            .drop_table(&ident)
            .await
            .with_context(|| format!("drop existing {table_name} table"))?;
    }

    // The REST catalog takes the format version only from the `format-version` property, so it
    // is set there and asserted below.
    let partition_spec = UnboundPartitionSpec::builder().with_spec_id(0).build();
    let creation = TableCreation::builder()
        .name(table_name.to_string())
        .schema(initdef_pre_add_schema()?)
        .partition_spec(partition_spec)
        .properties(HashMap::from([(
            "format-version".to_string(),
            "3".to_string(),
        )]))
        .format_version(FormatVersion::V3)
        .build();
    let table = catalog
        .create_table(&ns, creation)
        .await
        .with_context(|| format!("create {table_name} table"))?;
    assert_eq!(
        table.metadata().format_version(),
        FormatVersion::V3,
        "{table_name} table was not created at format-version 3 (non-null initial-default \
         requires v3); the REST catalog ignored the format-version request"
    );

    let (a0, a1) = EVO_INITDEF_PRE_ADD_IDS;
    write_one_file_append(
        &catalog,
        &table,
        table_name,
        [make_initdef_id_only_batch(a0, a1)],
    )
    .await
    .with_context(|| format!("append {table_name} file A (pre-add)"))?;

    let table = catalog
        .load_table(&ident)
        .await
        .with_context(|| format!("reload {table_name} before add-columns"))?;
    let current_schema_id = table.metadata().current_schema_id();
    let new_schema = post_add_schema(current_schema_id + 1)?;
    let added_fields = new_schema.as_struct().fields().len();
    rest_replace_current_schema(
        catalog_url,
        E2E_NAMESPACE,
        table_name,
        current_schema_id,
        new_schema,
    )
    .await
    .with_context(|| format!("REST add-columns commit for {table_name}"))?;

    let table = catalog
        .load_table(&ident)
        .await
        .with_context(|| format!("reload {table_name} after add-columns"))?;
    assert_eq!(
        table.metadata().current_schema().as_struct().fields().len(),
        added_fields,
        "REST add-columns did not take effect on {table_name}"
    );
    if let Some(post_add_batch) = post_add_batch {
        let (b0, b1) = EVO_INITDEF_POST_ADD_IDS;
        write_one_file_append(&catalog, &table, table_name, [post_add_batch(b0, b1)])
            .await
            .with_context(|| format!("append {table_name} file B (post-add)"))?;
    }

    Ok(())
}

pub const UNKNOWN_PROMO_TABLE: &str = "unknown_promo";
pub const UNKNOWN_PROMO_COL_INT: &str = "u_int";
pub const UNKNOWN_PROMO_COL_STR: &str = "u_str";
/// A struct whose member `u` stays `unknown`.
pub const UNKNOWN_PROMO_COL_STRUCT: &str = "s";
pub const UNKNOWN_PROMO_PRE_IDS: (i64, i64) = (1, 3);
pub const UNKNOWN_PROMO_POST_IDS: (i64, i64) = (4, 6);

pub fn unknown_promo_int(id: i64) -> i32 {
    i32::try_from(id * 10).expect("small id")
}

pub fn unknown_promo_str(id: i64) -> String {
    format!("s{id}")
}

pub fn unknown_promo_name(id: i64) -> String {
    format!("n{id}")
}

pub fn unknown_promo_member(id: i64) -> String {
    format!("a{id}")
}

fn unknown_promo_schema(
    schema_id: i32,
    int_type: PrimitiveType,
    str_type: PrimitiveType,
) -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, UNKNOWN_PROMO_COL_INT, Type::Primitive(int_type)).into(),
            NestedField::optional(3, UNKNOWN_PROMO_COL_STR, Type::Primitive(str_type)).into(),
            NestedField::optional(4, "name", Type::Primitive(PrimitiveType::String)).into(),
            unknown_promo_struct().into(),
        ])
        .build()
        .context("build unknown_promo Iceberg schema")
}

/// `s` with a `string` member `a` and an `unknown` member `u`.
fn unknown_promo_struct() -> NestedField {
    NestedField::optional(
        5,
        UNKNOWN_PROMO_COL_STRUCT,
        Type::Struct(StructType::new(vec![
            NestedField::optional(6, "a", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(7, "u", Type::Primitive(PrimitiveType::Unknown)).into(),
        ])),
    )
}

/// Drops `name` when it exists and creates it as an empty format-version 3 table.
async fn recreate_v3_table(
    catalog: &impl Catalog,
    name: &str,
    schema: IcebergSchema,
    partition_spec: UnboundPartitionSpec,
) -> Result<Table> {
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    let ident = TableIdent::new(ns.clone(), name.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }
    if catalog
        .table_exists(&ident)
        .await
        .with_context(|| format!("check {name} exists"))?
    {
        catalog
            .drop_table(&ident)
            .await
            .with_context(|| format!("drop {name}"))?;
    }
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .partition_spec(partition_spec)
        .properties(HashMap::from([(
            "format-version".to_string(),
            "3".to_string(),
        )]))
        .format_version(FormatVersion::V3)
        .build();
    let table = catalog
        .create_table(&ns, creation)
        .await
        .with_context(|| format!("create {name}"))?;
    assert_eq!(table.metadata().format_version(), FormatVersion::V3);
    Ok(table)
}

/// A v3 table whose `u_int`, `u_str`, and `s.u` have type `unknown`, with one file of ids 1 to 3
/// that, as the spec requires, stores none of them.
pub async fn seed_unknown_promotion_before(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-unknown").await?;
    let table = recreate_v3_table(
        &catalog,
        UNKNOWN_PROMO_TABLE,
        unknown_promo_schema(0, PrimitiveType::Unknown, PrimitiveType::Unknown)?,
        unpartitioned(),
    )
    .await?;

    let file_schema = Arc::new(
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(4, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(
                    5,
                    UNKNOWN_PROMO_COL_STRUCT,
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(6, "a", Type::Primitive(PrimitiveType::String))
                            .into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .context("build unknown_promo file schema")?,
    );
    let (a0, a1) = UNKNOWN_PROMO_PRE_IDS;
    let ids: Vec<i64> = (a0..=a1).collect();
    let member = Field::new("a", DataType::Utf8, true).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        "6".to_string(),
    )]));
    let members = StructArray::try_new(
        Fields::from(vec![member]),
        vec![Arc::new(StringArray::from_iter_values(
            ids.iter().map(|&id| unknown_promo_member(id)),
        ))],
        None,
    )
    .context("build unknown_promo struct")?;
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new(
                UNKNOWN_PROMO_COL_STRUCT,
                DataType::Struct(members.fields().clone()),
                true,
            ),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|&id| unknown_promo_name(id)),
            )),
            Arc::new(members),
        ],
    )
    .context("build unknown_promo pre-promotion batch")?;
    let data_files = write_data_files_with_schema(
        &table,
        UNKNOWN_PROMO_TABLE,
        Struct::empty(),
        WriterProperties::default(),
        file_schema,
        [batch],
    )
    .await?;
    commit_data_files(&catalog, &table, data_files).await?;
    Ok(())
}

/// Promotes `u_int` to `int` and `u_str` to `string` through the REST catalog, because
/// iceberg-rust's schema update cannot change a type, then appends ids 4 to 6 with values and
/// no `s`.
pub async fn seed_unknown_promotion_after(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-unknown").await?;
    let ident = TableIdent::new(
        NamespaceIdent::new(E2E_NAMESPACE.to_string()),
        UNKNOWN_PROMO_TABLE.to_string(),
    );
    let table = catalog
        .load_table(&ident)
        .await
        .context("load unknown_promo")?;
    let current_schema_id = table.metadata().current_schema_id();
    rest_replace_current_schema(
        catalog_url,
        E2E_NAMESPACE,
        UNKNOWN_PROMO_TABLE,
        current_schema_id,
        unknown_promo_schema(
            current_schema_id + 1,
            PrimitiveType::Int,
            PrimitiveType::String,
        )?,
    )
    .await
    .context("REST promotion commit for unknown_promo")?;

    let table = catalog
        .load_table(&ident)
        .await
        .context("reload unknown_promo")?;
    let (b0, b1) = UNKNOWN_PROMO_POST_IDS;
    let ids: Vec<i64> = (b0..=b1).collect();
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(UNKNOWN_PROMO_COL_INT, DataType::Int32, true),
            Field::new(UNKNOWN_PROMO_COL_STR, DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int32Array::from_iter_values(
                ids.iter().map(|&id| unknown_promo_int(id)),
            )),
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|&id| unknown_promo_str(id)),
            )),
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|&id| unknown_promo_name(id)),
            )),
        ],
    )
    .context("build unknown_promo post-promotion batch")?;
    let current = table.metadata().current_schema();
    let file_schema = Arc::new(
        IcebergSchema::builder()
            .with_schema_id(current.schema_id())
            .with_fields(
                current
                    .as_struct()
                    .fields()
                    .iter()
                    .filter(|field| field.name != UNKNOWN_PROMO_COL_STRUCT)
                    .cloned()
                    .collect::<Vec<_>>(),
            )
            .build()
            .context("build unknown_promo post-promotion file schema")?,
    );
    let data_files = write_data_files_with_schema(
        &table,
        UNKNOWN_PROMO_TABLE,
        Struct::empty(),
        WriterProperties::default(),
        file_schema,
        [batch],
    )
    .await?;
    commit_data_files(&catalog, &table, data_files).await?;
    Ok(())
}

/// 2024-01-15 12:34:56.123456 and 2024-06-01 00:00:00.
const DATE_PROMO_POST_MICROS: [i64; 2] = [
    19_737 * MICROS_PER_DAY + 45_296_123_456,
    19_875 * MICROS_PER_DAY,
];

pub enum DatePromoLayout {
    /// The old files stay in the manifest written before the promotion.
    OldManifest,
    /// The old files' `date` bounds sit in a manifest of the promoted schema, as a manifest
    /// rewrite leaves them.
    RewrittenManifest,
    /// [`Self::OldManifest`], partitioned by this transform of `d_ts`.
    Partitioned(Transform),
}

/// A v3 table whose `date` columns were promoted: `d_ts` and the member `s.d` to `timestamp`,
/// `d_ns` to `timestamp_ns`. Ids 1.. hold one of `pre_days` each, and two later ids hold
/// [`DATE_PROMO_POST_MICROS`]. Each row has its own file, `date-promo-<id>-*`.
pub struct DatePromoTable {
    pub name: &'static str,
    pub pre_days: &'static [Option<i32>],
    pub layout: DatePromoLayout,
}

fn date_promo_schema(
    schema_id: i32,
    ts_type: PrimitiveType,
    ns_type: PrimitiveType,
) -> Result<IcebergSchema> {
    let member = NestedField::optional(5, "d", Type::Primitive(ts_type.clone())).into();
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "d_ts", Type::Primitive(ts_type)).into(),
            NestedField::optional(3, "d_ns", Type::Primitive(ns_type)).into(),
            NestedField::optional(4, "s", Type::Struct(StructType::new(vec![member]))).into(),
        ])
        .build()
        .context("build the date promotion schema")
}

async fn write_date_promo_row(
    table: &Table,
    id: i64,
    d_ts: ArrayRef,
    d_ns: ArrayRef,
    partition: Struct,
) -> Result<Vec<DataFile>> {
    let field = |name: &str, array: &ArrayRef| Field::new(name, array.data_type().clone(), true);
    let member_id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "5".to_string())]);
    let member = Arc::new(field("d", &d_ts).with_metadata(member_id));
    let s: ArrayRef = Arc::new(StructArray::from(vec![(member, Arc::clone(&d_ts))]));
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            field("d_ts", &d_ts),
            field("d_ns", &d_ns),
            field("s", &s),
        ])),
        vec![Arc::new(Int64Array::from(vec![id])), d_ts, d_ns, s],
    )
    .context("build a date promotion batch")?;
    write_data_files_with_schema(
        table,
        &format!("date-promo-{id}"),
        partition,
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
        [batch],
    )
    .await
}

pub async fn seed_date_promotion(
    catalog_url: &str,
    warehouse: &str,
    fixture: &DatePromoTable,
) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-date").await?;
    let transform = match fixture.layout {
        DatePromoLayout::Partitioned(transform) => Some(transform),
        _ => None,
    };
    let partition = |value: Option<Datum>| -> Result<Struct> {
        let Some(transform) = transform else {
            return Ok(Struct::empty());
        };
        let transform = create_transform_function(&transform)?;
        let value = value.map(|value| transform.transform_literal_result(&value));
        Ok(Struct::from_iter([value.transpose()?.map(Literal::from)]))
    };
    let table = recreate_v3_table(
        &catalog,
        fixture.name,
        date_promo_schema(0, PrimitiveType::Date, PrimitiveType::Date)?,
        match transform {
            Some(transform) => UnboundPartitionSpec::builder()
                .with_spec_id(1)
                .add_partition_field(
                    UnboundPartitionField::builder()
                        .source_ids(vec![2])
                        .field_id(1000)
                        .name("d_ts_part".to_string())
                        .transform(transform)
                        .build()?,
                )?
                .build(),
            None => unpartitioned(),
        },
    )
    .await?;

    let mut ids = 1..;
    let mut files = Vec::new();
    for (days, id) in fixture.pre_days.iter().zip(&mut ids) {
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![*days]));
        let value = partition(days.map(Datum::date))?;
        files.extend(write_date_promo_row(&table, id, dates.clone(), dates, value).await?);
    }
    if !matches!(fixture.layout, DatePromoLayout::RewrittenManifest) {
        commit_data_files(&catalog, &table, std::mem::take(&mut files)).await?;
    }

    rest_replace_current_schema(
        catalog_url,
        E2E_NAMESPACE,
        fixture.name,
        table.metadata().current_schema_id(),
        date_promo_schema(1, PrimitiveType::Timestamp, PrimitiveType::TimestampNs)?,
    )
    .await
    .with_context(|| format!("REST promotion commit for {}", fixture.name))?;
    let table = catalog
        .load_table(table.identifier())
        .await
        .with_context(|| format!("reload {}", fixture.name))?;
    for (micros, id) in DATE_PROMO_POST_MICROS.into_iter().zip(ids) {
        let d_ts = Arc::new(TimestampMicrosecondArray::from(vec![micros]));
        let d_ns = Arc::new(TimestampNanosecondArray::from(vec![micros * 1_000]));
        let value = partition(Some(Datum::timestamp_micros(micros)))?;
        files.extend(write_date_promo_row(&table, id, d_ts, d_ns, value).await?);
    }
    commit_data_files(&catalog, &table, files).await?;
    Ok(())
}

fn initdef_pre_add_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .context("build initdef pre-add Iceberg schema")
}

/// `c_bool` is REQUIRED-with-default; the rest are NULLABLE-with-default.
fn initdef_post_add_schema(schema_id: i32) -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(schema_id)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(
                2,
                EVO_INITDEF_COL_BOOL,
                Type::Primitive(PrimitiveType::Boolean),
            )
            .with_initial_default(Literal::bool(true))
            .into(),
            NestedField::optional(3, EVO_INITDEF_COL_INT, Type::Primitive(PrimitiveType::Int))
                .with_initial_default(Literal::int(42))
                .into(),
            NestedField::optional(
                4,
                EVO_INITDEF_COL_LONG,
                Type::Primitive(PrimitiveType::Long),
            )
            .with_initial_default(Literal::long(INITDEF_LONG_DEFAULT))
            .into(),
            NestedField::optional(
                5,
                EVO_INITDEF_COL_FLOAT,
                Type::Primitive(PrimitiveType::Float),
            )
            .with_initial_default(Literal::float(1.5f32))
            .into(),
            NestedField::optional(
                6,
                EVO_INITDEF_COL_DOUBLE,
                Type::Primitive(PrimitiveType::Double),
            )
            .with_initial_default(Literal::double(2.5f64))
            .into(),
            NestedField::optional(
                7,
                EVO_INITDEF_COL_STRING,
                Type::Primitive(PrimitiveType::String),
            )
            .with_initial_default(Literal::string("dflt"))
            .into(),
            NestedField::optional(
                8,
                EVO_INITDEF_COL_DATE,
                Type::Primitive(PrimitiveType::Date),
            )
            .with_initial_default(Literal::date(BASE_DATE))
            .into(),
            NestedField::optional(
                9,
                EVO_INITDEF_COL_TS,
                Type::Primitive(PrimitiveType::Timestamp),
            )
            .with_initial_default(Literal::timestamp(INITDEF_DEFAULT_TS_MICROS))
            .into(),
            NestedField::optional(
                10,
                EVO_INITDEF_COL_DECIMAL,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }),
            )
            .with_initial_default(Literal::decimal(INITDEF_DECIMAL_DEFAULT_UNSCALED))
            .into(),
            NestedField::optional(
                11,
                EVO_INITDEF_COL_TSTZ,
                Type::Primitive(PrimitiveType::Timestamptz),
            )
            .with_initial_default(Literal::timestamptz(INITDEF_DEFAULT_TSTZ_MICROS))
            .into(),
            NestedField::optional(
                12,
                EVO_INITDEF_COL_TIME,
                Type::Primitive(PrimitiveType::Time),
            )
            .with_initial_default(Literal::time(INITDEF_TIME_MICROS))
            .into(),
            NestedField::required(
                13,
                EVO_INITDEF_COL_TIME_REQ,
                Type::Primitive(PrimitiveType::Time),
            )
            .with_initial_default(Literal::time(INITDEF_TIME_MICROS))
            .into(),
            NestedField::optional(
                14,
                EVO_INITDEF_COL_DEC38,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 38,
                    scale: 2,
                }),
            )
            .with_initial_default(Literal::decimal(INITDEF_DECIMAL_DEFAULT_UNSCALED))
            .into(),
            NestedField::optional(
                15,
                EVO_INITDEF_COL_BINARY,
                Type::Primitive(PrimitiveType::Binary),
            )
            .with_initial_default(Literal::binary(INITDEF_BINARY))
            .into(),
            NestedField::optional(
                16,
                EVO_INITDEF_COL_FIXED,
                Type::Primitive(PrimitiveType::Fixed(4)),
            )
            .with_initial_default(Literal::fixed(INITDEF_FIXED))
            .into(),
            NestedField::optional(
                17,
                EVO_INITDEF_COL_UUID,
                Type::Primitive(PrimitiveType::Uuid),
            )
            .with_initial_default(
                Literal::uuid_from_str(INITDEF_UUID).context("parse initdef uuid default")?,
            )
            .into(),
        ])
        .build()
        .context("build initdef post-add Iceberg schema")
}

fn make_initdef_id_only_batch(first_id: i64, last_id: i64) -> RecordBatch {
    let ids: Vec<i64> = (first_id..=last_id).collect();
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))])
        .expect("initdef id-only RecordBatch construction is infallible")
}

/// Arrow types and nullability must mirror the post-add Iceberg schema exactly, or the
/// Iceberg parquet writer rejects the batch.
fn make_initdef_full_batch(first_id: i64, last_id: i64) -> RecordBatch {
    let ids: Vec<i64> = (first_id..=last_id).collect();
    let n = ids.len();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(EVO_INITDEF_COL_BOOL, DataType::Boolean, false),
        Field::new(EVO_INITDEF_COL_INT, DataType::Int32, true),
        Field::new(EVO_INITDEF_COL_LONG, DataType::Int64, true),
        Field::new(EVO_INITDEF_COL_FLOAT, DataType::Float32, true),
        Field::new(EVO_INITDEF_COL_DOUBLE, DataType::Float64, true),
        Field::new(EVO_INITDEF_COL_STRING, DataType::Utf8, true),
        Field::new(EVO_INITDEF_COL_DATE, DataType::Date32, true),
        Field::new(
            EVO_INITDEF_COL_TS,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(EVO_INITDEF_COL_DECIMAL, DataType::Decimal128(9, 2), true),
        // Must be "+00:00" (iceberg-rust's `UTC_TIME_ZONE`), not "UTC": the parquet writer
        // validates the batch by strict DataType equality against the Iceberg schema.
        Field::new(
            EVO_INITDEF_COL_TSTZ,
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            true,
        ),
        Field::new(
            EVO_INITDEF_COL_TIME,
            DataType::Time64(TimeUnit::Microsecond),
            true,
        ),
        Field::new(
            EVO_INITDEF_COL_TIME_REQ,
            DataType::Time64(TimeUnit::Microsecond),
            false,
        ),
        Field::new(EVO_INITDEF_COL_DEC38, DataType::Decimal128(38, 2), true),
        Field::new(EVO_INITDEF_COL_BINARY, DataType::Binary, true),
        Field::new(EVO_INITDEF_COL_FIXED, DataType::FixedSizeBinary(4), true),
        Field::new(EVO_INITDEF_COL_UUID, DataType::FixedSizeBinary(16), true),
    ]));

    let uuid_bytes = u128::from_str_radix(&INITDEF_UUID.replace('-', ""), 16)
        .expect("initdef uuid is hex")
        .to_be_bytes();
    let dec38 = Decimal128Array::from(vec![INITDEF_DECIMAL_DEFAULT_UNSCALED; n])
        .with_precision_and_scale(38, 2)
        .expect("initdef decimal(38,2) precision/scale is valid");

    let decimals = Decimal128Array::from(vec![INITDEF_DECIMAL_REAL_UNSCALED; n])
        .with_precision_and_scale(9, 2)
        .expect("initdef decimal precision/scale is valid");

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(BooleanArray::from(vec![false; n])),
            Arc::new(Int32Array::from(vec![7i32; n])),
            Arc::new(Int64Array::from(vec![99i64; n])),
            Arc::new(Float32Array::from(vec![2.5f32; n])),
            Arc::new(Float64Array::from(vec![9.75f64; n])),
            Arc::new(StringArray::from(vec!["realv"; n])),
            Arc::new(Date32Array::from(vec![INITDEF_REAL_DATE_DAYS; n])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                INITDEF_REAL_TS_MICROS;
                n
            ])),
            Arc::new(decimals),
            Arc::new(
                TimestampMicrosecondArray::from(vec![INITDEF_REAL_TSTZ_MICROS; n])
                    .with_timezone("+00:00"),
            ),
            Arc::new(Time64MicrosecondArray::from(vec![INITDEF_TIME_MICROS; n])),
            Arc::new(Time64MicrosecondArray::from(vec![INITDEF_TIME_MICROS; n])),
            Arc::new(dec38),
            Arc::new(BinaryArray::from_iter_values(vec![INITDEF_BINARY; n])),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(vec![INITDEF_FIXED; n].into_iter())
                    .expect("initdef fixed(4) values"),
            ),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(vec![uuid_bytes; n].into_iter())
                    .expect("initdef uuid values"),
            ),
        ],
    )
    .expect("initdef full RecordBatch construction is infallible")
}

// Kept out of `seed_events` so other E2E binaries don't pay the extra seeding cost.

pub const E2E_DISTINCT_TABLE: &str = "distinct_probe";
pub const DISTINCT_CATEGORY_COL: &str = "category";
pub const DISTINCT_REGION_COL: &str = "region";
pub const DISTINCT_COMMENT_COL: &str = "comment";
/// Two data files, so `COUNT(DISTINCT)` pushdown must merge per-shard sets.
pub const DISTINCT_PROBE_TOTAL_ROWS: usize = 20;
/// "A" appears in both shards, proving the merge dedupes rather than sums. 7 rows have
/// a NULL category, which must not be counted.
pub const DISTINCT_CATEGORY_COUNT: i64 = 3;
pub const DISTINCT_REGION_COUNT: i64 = 4;
/// Comment length equals id, so the sum is 1 + 2 + ... + 20.
pub const DISTINCT_COMMENT_LENGTH_SUM: i64 = 210;

/// Single-shard high-cardinality `COUNT(DISTINCT)` regression probe (#146).
pub const E2E_HIGH_CARD_TABLE: &str = "high_card_probe";
pub const HIGH_CARD_COL: &str = "token";
/// One data file of unique 100-byte tokens: a ~3 MB shard-local distinct set, well
/// above the old per-shard budget from #146.
pub const HIGH_CARD_ROWS: usize = 30_000;

pub async fn seed_distinct_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-distinct").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for distinct_probe")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(
                2,
                DISTINCT_CATEGORY_COL,
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
            NestedField::required(
                3,
                DISTINCT_REGION_COL,
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
            NestedField::required(
                4,
                DISTINCT_COMMENT_COL,
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
        ])
        .build()
        .context("build distinct_probe Iceberg schema")?;

    let file1 = vec![make_distinct_probe_batch(1, 10)];
    let file2 = vec![make_distinct_probe_batch(11, 20)];
    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_DISTINCT_TABLE,
        iceberg_schema,
        vec![file1, file2],
    )
    .await
    .context("seed distinct_probe table")?;
    Ok(())
}

/// "A" is the value shared across both shards.
fn category_for(id: i64) -> Option<String> {
    if id <= 10 {
        match id % 3 {
            1 => Some("B".to_string()),
            0 => Some("A".to_string()),
            _ => None,
        }
    } else {
        match id % 3 {
            0 => Some("A".to_string()),
            1 => Some("C".to_string()),
            _ => None,
        }
    }
}

fn region_for(id: i64) -> &'static str {
    match id % 4 {
        0 => "north",
        1 => "central",
        2 => "south",
        _ => "east",
    }
}

fn make_distinct_probe_batch(first_id: i64, last_id: i64) -> RecordBatch {
    let ids: Vec<i64> = (first_id..=last_id).collect();
    let categories: Vec<Option<String>> = ids.iter().map(|&id| category_for(id)).collect();
    let regions: Vec<&str> = ids.iter().map(|&id| region_for(id)).collect();
    let comments: Vec<String> = ids.iter().map(|&id| "x".repeat(id as usize)).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(DISTINCT_CATEGORY_COL, DataType::Utf8, true),
        Field::new(DISTINCT_REGION_COL, DataType::Utf8, false),
        Field::new(DISTINCT_COMMENT_COL, DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(categories)),
            Arc::new(StringArray::from(regions)),
            Arc::new(StringArray::from(comments)),
        ],
    )
    .expect("distinct_probe RecordBatch construction is infallible")
}

pub async fn seed_high_card_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-highcard").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for high_card_probe")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, HIGH_CARD_COL, Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build high_card_probe Iceberg schema")?;

    let batch = make_high_card_batch(HIGH_CARD_ROWS);
    create_and_append(
        &catalog,
        E2E_NAMESPACE,
        E2E_HIGH_CARD_TABLE,
        iceberg_schema,
        [batch],
    )
    .await
    .context("seed high_card_probe table")?;
    Ok(())
}

/// Zero-padded so the shard-local distinct set's byte size stays deterministic.
fn make_high_card_batch(rows: usize) -> RecordBatch {
    let ids: Vec<i64> = (1..=rows as i64).collect();
    let tokens: Vec<String> = ids.iter().map(|&id| format!("{id:0>100}")).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(HIGH_CARD_COL, DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(tokens)),
        ],
    )
    .expect("high_card_probe RecordBatch construction is infallible")
}

/// `JSON_VALUE` parity fixture: one document per `id`, starting at 1.
pub const E2E_JSON_TABLE: &str = "json_docs";

pub const JSON_DOCS: [Option<&str>; 10] = [
    Some(
        r#"{"order":{"id":42,"price":1.50,"tags":["a","b"]},"locale":"de_DE","active":true,"note":"héllo €","day":"2024-01-02"}"#,
    ),
    Some(
        r#"{"order":{"id":43.7,"price":1e2,"tags":[]},"locale":"en_US","active":"no","note":"","day":"02.01.2024"}"#,
    ),
    None,
    Some(""),
    Some(r#"{"order":[{"id":7},{"id":8}],"locale":null,"active":1,"note":[1]}"#),
    Some(
        r#"{"order":{"id":12345678901234567890123,"price":-0},"locale":"de_DE","locale":"fr_FR","active":" yes "}"#,
    ),
    Some(r#"{"order":{"id":44},"locale":"de_DE""#),
    Some(r#"[{"locale":"it_IT","active":"001","order":{"id":"9"}}]"#),
    Some(r#"{"locale":"é😀","active":false,"note":"x","order":{"id":-1.5E+3}}"#),
    Some(r#"{"locale":"de_DE","active":"on","order":{"id":true}}"#),
];

pub async fn seed_json_docs(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-json").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for json_docs")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "doc", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build json_docs Iceberg schema")?;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("doc", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(1..=JSON_DOCS.len() as i64)),
            Arc::new(StringArray::from(JSON_DOCS.to_vec())),
        ],
    )
    .context("build json_docs batch")?;
    create_and_append(
        &catalog,
        E2E_NAMESPACE,
        E2E_JSON_TABLE,
        iceberg_schema,
        [batch],
    )
    .await
    .context("seed json_docs table")?;
    Ok(())
}

// Typed COUNT(DISTINCT) probe: one column per reachable Exasol type across two data
// files. Every column mixes in NULLs and repeats a value in both files, so a fan-out
// that summed per-shard counts would overcount. Expected counts are computed from the
// same arrays that build the batches.
//
// No CHAR column: no Iceberg/Arrow type maps to Exasol CHAR, so CHAR is covered only as
// a `CAST(... AS CHAR(n))` expression. `c_ts` values differ only in milliseconds,
// since a TIMESTAMP(3) column does not preserve sub-millisecond distinctions.

pub const E2E_TYPED_TABLE: &str = "typed_distinct_probe";

pub const TYPED_COL_DECIMAL_A: &str = "c_decimal_a";
pub const TYPED_COL_DECIMAL_B: &str = "c_decimal_b";
pub const TYPED_COL_DOUBLE: &str = "c_double";
/// Mixed case, so `UPPER(...)` folds some values together.
pub const TYPED_COL_VARCHAR: &str = "c_varchar";
pub const TYPED_COL_DATE: &str = "c_date";
/// Values differ only in the millisecond fraction.
pub const TYPED_COL_TS: &str = "c_ts";
pub const TYPED_COL_BOOL: &str = "c_bool";
pub const TYPED_COL_PRICE: &str = "c_price";
pub const TYPED_COL_QTY: &str = "c_qty";

pub const TYPED_TABLE_TOTAL_ROWS: usize = 12;
const TYPED_FILE_SPLIT: usize = 6;

const TYPED_DECIMAL_A_PS: (u8, i8) = (9, 2);
const TYPED_DECIMAL_B_PS: (u8, i8) = (20, 4);

/// Single source of truth for both the Arrow batches and the expected distinct counts.
/// Decimals are unscaled (`c_decimal_a` scale 2, `c_decimal_b` scale 4).
struct TypedProbe {
    ids: Vec<i64>,
    decimal_a: Vec<Option<i128>>,
    decimal_b: Vec<Option<i128>>,
    double: Vec<Option<f64>>,
    varchar: Vec<Option<&'static str>>,
    date_days: Vec<Option<i32>>,
    ts_micros: Vec<Option<i64>>,
    boolean: Vec<Option<bool>>,
    price: Vec<Option<f64>>,
    qty: Vec<Option<i64>>,
}

fn typed_probe() -> TypedProbe {
    let ts = |ms: i64| BASE_TS_MICROS + ms * 1_000;
    let day = |off: i32| BASE_DATE + off;
    TypedProbe {
        ids: (1..=TYPED_TABLE_TOTAL_ROWS as i64).collect(),
        // scale 2 unscaled: 10.50, 20.25, NULL, 30.00, 10.50, 40.99 | 10.50, 50.00, 20.25, NULL, 60.00, 30.00
        decimal_a: vec![
            Some(1050),
            Some(2025),
            None,
            Some(3000),
            Some(1050),
            Some(4099),
            Some(1050),
            Some(5000),
            Some(2025),
            None,
            Some(6000),
            Some(3000),
        ],
        // scale 4 unscaled: 100000.0001, 200000.0002, NULL, 300000.0003, 100000.0001, 400000.0004 | ...
        decimal_b: vec![
            Some(1_000_000_001),
            Some(2_000_000_002),
            None,
            Some(3_000_000_003),
            Some(1_000_000_001),
            Some(4_000_000_004),
            Some(1_000_000_001),
            Some(5_000_000_005),
            Some(2_000_000_002),
            None,
            Some(6_000_000_006),
            Some(3_000_000_003),
        ],
        double: vec![
            Some(0.5),
            Some(1.5),
            None,
            Some(2.5),
            Some(0.5),
            Some(3.5),
            Some(0.5),
            Some(4.5),
            Some(1.5),
            None,
            Some(5.5),
            Some(2.5),
        ],
        // Raw distinct = 8, UPPER-folded distinct = 5; "aa"/"AA"/"Aa" and "bb"/"BB" fold
        // across the shard boundary.
        varchar: vec![
            Some("aa"),
            Some("AA"),
            None,
            Some("bb"),
            Some("aa"),
            Some("cc"),
            Some("Aa"),
            Some("dd"),
            Some("BB"),
            None,
            Some("ee"),
            Some("cc"),
        ],
        date_days: vec![
            Some(day(0)),
            Some(day(1)),
            None,
            Some(day(2)),
            Some(day(0)),
            Some(day(3)),
            Some(day(0)),
            Some(day(4)),
            Some(day(1)),
            None,
            Some(day(5)),
            Some(day(2)),
        ],
        ts_micros: vec![
            Some(ts(100)),
            Some(ts(200)),
            None,
            Some(ts(300)),
            Some(ts(100)),
            Some(ts(400)),
            Some(ts(100)),
            Some(ts(500)),
            Some(ts(200)),
            None,
            Some(ts(600)),
            Some(ts(300)),
        ],
        boolean: vec![
            Some(true),
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            None,
            Some(true),
            Some(true),
        ],
        // c_price * c_qty products: 6,6,NULL,4,6,10 | 12,12,6,8,NULL,20 → distinct = 6.
        price: vec![
            Some(2.0),
            Some(3.0),
            None,
            Some(4.0),
            Some(2.0),
            Some(5.0),
            Some(2.0),
            Some(3.0),
            Some(6.0),
            Some(4.0),
            None,
            Some(5.0),
        ],
        qty: vec![
            Some(3),
            Some(2),
            Some(5),
            Some(1),
            Some(3),
            Some(2),
            Some(6),
            Some(4),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
        ],
    }
}

/// Bitwise equality matches SQL `DISTINCT` here because all seeded values are positive
/// and finite.
fn distinct_f64(values: impl Iterator<Item = Option<f64>>) -> i64 {
    let set: std::collections::HashSet<u64> = values.flatten().map(f64::to_bits).collect();
    set.len() as i64
}

fn distinct_hashable<T: std::hash::Hash + Eq>(values: impl Iterator<Item = Option<T>>) -> i64 {
    let set: std::collections::HashSet<T> = values.flatten().collect();
    set.len() as i64
}

pub fn typed_decimal_a_distinct() -> i64 {
    distinct_hashable(typed_probe().decimal_a.into_iter())
}
pub fn typed_decimal_b_distinct() -> i64 {
    distinct_hashable(typed_probe().decimal_b.into_iter())
}
pub fn typed_double_distinct() -> i64 {
    distinct_f64(typed_probe().double.into_iter())
}
pub fn typed_varchar_distinct() -> i64 {
    distinct_hashable(typed_probe().varchar.into_iter())
}
pub fn typed_varchar_upper_distinct() -> i64 {
    distinct_hashable(
        typed_probe()
            .varchar
            .into_iter()
            .map(|v| v.map(str::to_uppercase)),
    )
}
pub fn typed_date_distinct() -> i64 {
    distinct_hashable(typed_probe().date_days.into_iter())
}
pub fn typed_ts_distinct() -> i64 {
    distinct_hashable(typed_probe().ts_micros.into_iter())
}
pub fn typed_bool_distinct() -> i64 {
    distinct_hashable(typed_probe().boolean.into_iter())
}
/// Equals the raw distinct count: seeded values have no trailing spaces, so CHAR
/// padding is injective over them.
pub fn typed_varchar_char_distinct() -> i64 {
    typed_varchar_distinct()
}
pub fn typed_product_distinct() -> i64 {
    let probe = typed_probe();
    distinct_f64(
        probe
            .price
            .into_iter()
            .zip(probe.qty)
            .map(|(p, q)| match (p, q) {
                (Some(p), Some(q)) => Some(p * q as f64),
                _ => None,
            }),
    )
}
pub fn typed_ts_case_distinct() -> i64 {
    let probe = typed_probe();
    distinct_hashable(
        probe
            .ts_micros
            .into_iter()
            .zip(probe.boolean)
            .map(|(ts, b)| if b == Some(true) { ts } else { None }),
    )
}

/// `STDDEV` is `STDDEV_SAMP`. Oracle computed independently of the pushdown path.
fn avg_and_stddev_samp(values: impl Iterator<Item = Option<f64>>) -> (f64, f64) {
    let xs: Vec<f64> = values.flatten().collect();
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    let variance = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0);
    (mean, variance.sqrt())
}

/// Exercises the partial-aggregate mismatch over a non-`DOUBLE` column (#399).
pub fn typed_id_avg_stddev() -> (f64, f64) {
    avg_and_stddev_samp(typed_probe().ids.into_iter().map(|id| Some(id as f64)))
}

pub fn typed_decimal_a_avg_stddev() -> (f64, f64) {
    let (_, scale) = TYPED_DECIMAL_A_PS;
    let divisor = 10f64.powi(scale as i32);
    avg_and_stddev_samp(
        typed_probe()
            .decimal_a
            .into_iter()
            .map(|v| v.map(|unscaled| unscaled as f64 / divisor)),
    )
}

pub fn typed_decimal_b_avg_stddev() -> (f64, f64) {
    let (_, scale) = TYPED_DECIMAL_B_PS;
    let divisor = 10f64.powi(scale as i32);
    avg_and_stddev_samp(
        typed_probe()
            .decimal_b
            .into_iter()
            .map(|v| v.map(|unscaled| unscaled as f64 / divisor)),
    )
}

pub async fn seed_typed_distinct_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-typed").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for typed_distinct_probe")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let (da_p, da_s) = TYPED_DECIMAL_A_PS;
    let (db_p, db_s) = TYPED_DECIMAL_B_PS;
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(
                2,
                TYPED_COL_DECIMAL_A,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: da_p as u32,
                    scale: da_s as u32,
                }),
            )
            .into(),
            NestedField::optional(
                3,
                TYPED_COL_DECIMAL_B,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: db_p as u32,
                    scale: db_s as u32,
                }),
            )
            .into(),
            NestedField::optional(4, TYPED_COL_DOUBLE, Type::Primitive(PrimitiveType::Double))
                .into(),
            NestedField::optional(5, TYPED_COL_VARCHAR, Type::Primitive(PrimitiveType::String))
                .into(),
            NestedField::optional(6, TYPED_COL_DATE, Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(7, TYPED_COL_TS, Type::Primitive(PrimitiveType::Timestamp))
                .into(),
            NestedField::optional(8, TYPED_COL_BOOL, Type::Primitive(PrimitiveType::Boolean))
                .into(),
            NestedField::optional(9, TYPED_COL_PRICE, Type::Primitive(PrimitiveType::Double))
                .into(),
            NestedField::optional(10, TYPED_COL_QTY, Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .context("build typed_distinct_probe Iceberg schema")?;

    let probe = typed_probe();
    let file1 = vec![make_typed_probe_batch(&probe, 0, TYPED_FILE_SPLIT)];
    let file2 = vec![make_typed_probe_batch(
        &probe,
        TYPED_FILE_SPLIT,
        TYPED_TABLE_TOTAL_ROWS,
    )];
    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_TYPED_TABLE,
        iceberg_schema,
        vec![file1, file2],
    )
    .await
    .context("seed typed_distinct_probe table")?;
    Ok(())
}

/// Arrow types must mirror the Iceberg schema exactly or the parquet writer rejects the batch.
fn make_typed_probe_batch(probe: &TypedProbe, start: usize, end: usize) -> RecordBatch {
    let (da_p, da_s) = TYPED_DECIMAL_A_PS;
    let (db_p, db_s) = TYPED_DECIMAL_B_PS;

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(TYPED_COL_DECIMAL_A, DataType::Decimal128(da_p, da_s), true),
        Field::new(TYPED_COL_DECIMAL_B, DataType::Decimal128(db_p, db_s), true),
        Field::new(TYPED_COL_DOUBLE, DataType::Float64, true),
        Field::new(TYPED_COL_VARCHAR, DataType::Utf8, true),
        Field::new(TYPED_COL_DATE, DataType::Date32, true),
        Field::new(
            TYPED_COL_TS,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new(TYPED_COL_BOOL, DataType::Boolean, true),
        Field::new(TYPED_COL_PRICE, DataType::Float64, true),
        Field::new(TYPED_COL_QTY, DataType::Int64, true),
    ]));

    let decimal_a = Decimal128Array::from(probe.decimal_a[start..end].to_vec())
        .with_precision_and_scale(da_p, da_s)
        .expect("c_decimal_a precision/scale is valid");
    let decimal_b = Decimal128Array::from(probe.decimal_b[start..end].to_vec())
        .with_precision_and_scale(db_p, db_s)
        .expect("c_decimal_b precision/scale is valid");

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(probe.ids[start..end].to_vec())),
            Arc::new(decimal_a),
            Arc::new(decimal_b),
            Arc::new(Float64Array::from(probe.double[start..end].to_vec())),
            Arc::new(StringArray::from(probe.varchar[start..end].to_vec())),
            Arc::new(Date32Array::from(probe.date_days[start..end].to_vec())),
            Arc::new(TimestampMicrosecondArray::from(
                probe.ts_micros[start..end].to_vec(),
            )),
            Arc::new(BooleanArray::from(probe.boolean[start..end].to_vec())),
            Arc::new(Float64Array::from(probe.price[start..end].to_vec())),
            Arc::new(Int64Array::from(probe.qty[start..end].to_vec())),
        ],
    )
    .expect("typed_distinct_probe RecordBatch construction is infallible")
}

/// `add-schema` + `set-current-schema` (`schema-id: -1` = the just-added schema), guarded
/// by `assert-current-schema-id`. POSTed directly because iceberg-rust exposes no public
/// API to build a `TableCommit`.
pub async fn rest_replace_current_schema(
    catalog_url: &str,
    namespace: &str,
    table_name: &str,
    current_schema_id: i32,
    new_schema: IcebergSchema,
) -> Result<()> {
    let base = catalog_url.trim_end_matches('/');
    let client = reqwest::Client::new();

    let prefix = client
        .get(format!("{base}/v1/config"))
        .send()
        .await
        .context("GET /v1/config")?
        .text()
        .await
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .and_then(|v| {
            v.get("overrides")
                .and_then(|o| o.get("prefix"))
                .and_then(|p| p.as_str())
                .map(str::to_string)
        })
        .filter(|p| !p.is_empty());

    let mut endpoint = format!("{base}/v1");
    if let Some(p) = &prefix {
        endpoint.push('/');
        endpoint.push_str(p);
    }
    endpoint.push_str(&format!("/namespaces/{namespace}/tables/{table_name}"));

    let requirements = vec![TableRequirement::CurrentSchemaIdMatch { current_schema_id }];
    let updates = vec![
        TableUpdate::AddSchema { schema: new_schema },
        TableUpdate::SetCurrentSchema { schema_id: -1 },
    ];
    let body = serde_json::json!({
        "identifier": { "namespace": [namespace], "name": table_name },
        "requirements": serde_json::to_value(&requirements).context("serialize requirements")?,
        "updates": serde_json::to_value(&updates).context("serialize updates")?,
    });
    let body = serde_json::to_string(&body).context("serialize commit body")?;

    let resp = client
        .post(&endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .context("POST schema-replace commit to REST catalog")?;
    let status = resp.status();
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        anyhow::bail!("REST schema-replace commit failed ({status}): {text}");
    }
    Ok(())
}

// CHAR-padding probe (#192). `events.name` values are all 8 characters, so this table
// carries a trailing-space pair (a correct CHAR(n) pad merges them) and a 25-character
// value (a `CHAR(20)` cast must still raise Exasol's 22001 truncation error). Kept out
// of `events`/`labels`/`regions`, whose row counts existing tests assert.

pub const E2E_CHAR_PAD_TABLE: &str = "char_pad_probe";
pub const CHAR_PAD_COL: &str = "val";
/// Once padded to a common `CHAR(n)` width it equals `CHAR_PAD_SHORT_TRAILING_SPACE`,
/// so a correct pad merges the two into one group.
pub const CHAR_PAD_SHORT: &str = "ab";
/// Trailing spaces present in the source data, distinct from the pad the fix adds.
pub const CHAR_PAD_SHORT_TRAILING_SPACE: &str = "ab   ";
pub const CHAR_PAD_OTHER: &str = "cd";
/// 25 characters: over-length for `CHAR(20)`, but fits `CHAR(30)`.
pub const CHAR_PAD_OVER_LENGTH: &str = "over-length-value-abcdefg";
pub const CHAR_PAD_TOTAL_ROWS: usize = 4;

pub async fn seed_char_pad_table(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-char-pad").await?;
    let ns = NamespaceIdent::new(E2E_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for CHAR-padding probe")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, CHAR_PAD_COL, Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build CHAR-padding probe Iceberg schema")?;

    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_CHAR_PAD_TABLE,
        iceberg_schema,
        vec![vec![make_char_pad_batch()]],
    )
    .await
    .context("seed CHAR-padding probe table")?;
    Ok(())
}

fn make_char_pad_batch() -> RecordBatch {
    let values = StringArray::from(vec![
        CHAR_PAD_SHORT,
        CHAR_PAD_SHORT_TRAILING_SPACE,
        CHAR_PAD_OTHER,
        CHAR_PAD_OVER_LENGTH,
    ]);
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        CHAR_PAD_COL,
        DataType::Utf8,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(values)])
        .expect("CHAR-padding probe RecordBatch construction is infallible")
}

/// Its own namespace, so this table never enters another suite's table enumeration.
pub const E2E_NONASCII_NAMESPACE: &str = "e2e_nonascii";
/// Both the table name and the column name under test.
pub const E2E_NONASCII_TABLE: &str = "straße";
pub const NONASCII_COL: &str = E2E_NONASCII_TABLE;

/// Prefixed so a `LIKE` predicate selects a proper subset.
pub const NONASCII_VALUES: [&str; 4] = ["alpha-1", "alpha-2", "beta-1", "beta-2"];
pub const NONASCII_TOTAL_ROWS: i64 = NONASCII_VALUES.len() as i64;
pub const NONASCII_LIKE_PATTERN: &str = "alpha%";
pub const NONASCII_LIKE_MATCH_COUNT: i64 = 2;

pub async fn seed_non_ascii_identifier(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-nonascii").await?;
    let ns = NamespaceIdent::new(E2E_NONASCII_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for straße table")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, NONASCII_COL, Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build straße Iceberg schema")?;

    create_and_append(
        &catalog,
        E2E_NONASCII_NAMESPACE,
        E2E_NONASCII_TABLE,
        iceberg_schema,
        vec![make_non_ascii_identifier_batch()],
    )
    .await
    .context("seed straße table")?;
    Ok(())
}

fn make_non_ascii_identifier_batch() -> RecordBatch {
    let ids: Vec<i64> = (1..=NONASCII_VALUES.len() as i64).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(NONASCII_COL, DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(NONASCII_VALUES.to_vec())),
        ],
    )
    .expect("straße RecordBatch construction is infallible")
}

pub const E2E_COMPLEX_TABLE: &str = "complex_probe";

pub const COMPLEX_ROW_POPULATED: i64 = 1;
/// Every nested column is SQL NULL as a whole cell, not a member.
pub const COMPLEX_ROW_NULL: i64 = 2;
/// List/map columns are empty collections and `addr` has a NULL `city` member.
pub const COMPLEX_ROW_EMPTY: i64 = 3;
/// A second, distinct populated value per column, so predicates, grouping, ordering,
/// and `COUNT(DISTINCT)` have more than one non-null value to discriminate.
pub const COMPLEX_ROW_ALT: i64 = 4;
pub const COMPLEX_TOTAL_ROWS: usize = 4;

/// `iceberg-rest-fixture` assigns fresh field-ids on `create_table`, and
/// `overlay_iceberg_field_ids` repairs only top-level ids, so the batch is built from
/// the created table's schema to get the nested field-ids right.
pub async fn seed_complex_types_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-complex-types").await?;
    let Fixture::Fill(table) = empty_table_to_fill(
        &catalog,
        E2E_NAMESPACE,
        E2E_COMPLEX_TABLE,
        complex_types_iceberg_schema()?,
        unpartitioned(),
        HashMap::new(),
    )
    .await?
    else {
        return Ok(());
    };
    let arrow_schema = Arc::new(
        schema_to_arrow_schema(table.metadata().current_schema())
            .context("derive Arrow schema for complex-types batch")?,
    );
    write_one_file_append(
        &catalog,
        &table,
        E2E_COMPLEX_TABLE,
        [complex_types_batch(arrow_schema)?],
    )
    .await
    .context("append complex-types")
}

/// Field ids follow the catalog's own assignment (every struct level before its children),
/// so a rerun's stale-schema check matches the stored table instead of rewriting it.
fn complex_types_iceberg_schema() -> Result<IcebergSchema> {
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(
                2,
                "tags",
                Type::List(ListType::new(
                    NestedField::list_element(8, Type::Primitive(PrimitiveType::String), false)
                        .into(),
                )),
            )
            .into(),
            NestedField::optional(
                3,
                "nums",
                Type::List(ListType::new(
                    NestedField::list_element(9, Type::Primitive(PrimitiveType::Int), false).into(),
                )),
            )
            .into(),
            NestedField::optional(
                4,
                "addr",
                Type::Struct(StructType::new(vec![
                    NestedField::optional(10, "street", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(11, "city", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])),
            )
            .into(),
            NestedField::optional(
                5,
                "attrs",
                Type::Map(MapType::optional(
                    12,
                    Type::Primitive(PrimitiveType::String),
                    13,
                    Type::Primitive(PrimitiveType::String),
                )),
            )
            .into(),
            NestedField::optional(
                6,
                "int_map",
                Type::Map(MapType::optional(
                    14,
                    Type::Primitive(PrimitiveType::Int),
                    15,
                    Type::Primitive(PrimitiveType::String),
                )),
            )
            .into(),
            NestedField::optional(
                7,
                "items",
                Type::List(ListType::new(
                    NestedField::list_element(
                        16,
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(17, "a", Type::Primitive(PrimitiveType::Int))
                                .into(),
                        ])),
                        false,
                    )
                    .into(),
                )),
            )
            .into(),
        ])
        .build()
        .context("build complex-types Iceberg schema")
}

/// Decoded straight into the created table's Arrow schema, so nested fields already
/// carry the field-ids Iceberg assigned.
fn complex_types_batch(schema: Arc<ArrowSchema>) -> Result<RecordBatch> {
    let rows = vec![
        json!({
            "id": COMPLEX_ROW_POPULATED,
            "tags": ["hello", "world"],
            "nums": [1, 2, 3],
            "addr": {"street": "Main St", "city": "Berlin"},
            "attrs": {"a": "1", "b": "2"},
            "int_map": {"1": "one", "2": "two"},
            "items": [{"a": 1}, {"a": 2}],
        }),
        json!({
            "id": COMPLEX_ROW_NULL,
            "tags": null,
            "nums": null,
            "addr": null,
            "attrs": null,
            "int_map": null,
            "items": null,
        }),
        json!({
            "id": COMPLEX_ROW_EMPTY,
            "tags": [],
            "nums": [],
            "addr": {"street": "Empty Ave", "city": null},
            "attrs": {},
            "int_map": {},
            "items": [],
        }),
        json!({
            "id": COMPLEX_ROW_ALT,
            "tags": ["foo", "bar", "baz"],
            "nums": [9, 8],
            "addr": {"street": "Second St", "city": "Paris"},
            "attrs": {"x": "9"},
            "int_map": {"3": "three"},
            "items": [{"a": 3}],
        }),
    ];

    let mut decoder = ReaderBuilder::new(schema)
        .build_decoder()
        .context("build complex-types JSON decoder")?;
    decoder
        .serialize(&rows)
        .context("serialize complex-types rows")?;
    decoder
        .flush()
        .context("flush complex-types JSON decoder")?
        .context("complex-types JSON decoder produced no batch")
}

pub const E2E_COMPLEX_JOIN_TABLE: &str = "complex_join_probe";

pub const COMPLEX_JOIN_POPULATED_DOC: &str = r#"["hello","world"]"#;
pub const COMPLEX_JOIN_ALT_DOC: &str = r#"["foo","bar","baz"]"#;
/// Matches no `complex_probe` row, so a join over the nested column must discriminate.
pub const COMPLEX_JOIN_ORPHAN_DOC: &str = r#"["never","matched"]"#;

pub async fn seed_complex_types_join_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-complex-join").await?;

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "tag_doc", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(2, "label", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build complex_join_probe Iceberg schema")?;

    create_and_append_files(
        &catalog,
        E2E_NAMESPACE,
        E2E_COMPLEX_JOIN_TABLE,
        iceberg_schema,
        vec![vec![make_complex_join_probe_batch()]],
    )
    .await
    .context("seed complex_join_probe table")?;
    Ok(())
}

fn make_complex_join_probe_batch() -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("tag_doc", DataType::Utf8, false),
        Field::new("label", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![
                COMPLEX_JOIN_POPULATED_DOC,
                COMPLEX_JOIN_ALT_DOC,
                COMPLEX_JOIN_ORPHAN_DOC,
            ])),
            Arc::new(StringArray::from(vec!["POPULAR", "ALT", "ORPHAN"])),
        ],
    )
    .expect("complex_join_probe RecordBatch construction is infallible")
}

/// Format version admitting `timestamp_ns`.
const ICEBERG_FORMAT_VERSION_PROPERTY: &str = "format-version";
const ICEBERG_FORMAT_VERSION_3: &str = "3";

/// Its own namespace, so this table never enters another suite's table enumeration.
pub const E2E_TSPRECISION_NAMESPACE: &str = "e2e_tsprecision";
pub const E2E_TSPRECISION_TABLE: &str = "ts_precision_probe";
pub const TSPRECISION_COL_TS: &str = "ts";
pub const TSPRECISION_COL_TSTZ: &str = "tstz";
pub const TSPRECISION_COL_TS_NS: &str = "ts_ns";

/// Two pairs share a millisecond prefix: four distinct values at `TIMESTAMP(6)`, two at
/// `TIMESTAMP(3)`.
pub const TSPRECISION_MICROS: [i64; 4] = [
    BASE_TS_MICROS + 1,
    BASE_TS_MICROS + 2,
    BASE_TS_MICROS + 123_456,
    BASE_TS_MICROS + 123_457,
];

/// Two values differing only below the microsecond: `COUNT(DISTINCT)` is 2 at
/// `TIMESTAMP(9)` and 1 at every coarser width.
pub const TSPRECISION_NANOS: [i64; 4] = [
    BASE_TS_MICROS * 1_000 + 1,
    BASE_TS_MICROS * 1_000 + 2,
    BASE_TS_MICROS * 1_000 + 1,
    BASE_TS_MICROS * 1_000 + 2,
];

pub async fn seed_timestamp_precision_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog =
        build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-tsprecision").await?;
    let ns = NamespaceIdent::new(E2E_TSPRECISION_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for timestamp precision probe table")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }

    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(
                2,
                TSPRECISION_COL_TS,
                Type::Primitive(PrimitiveType::Timestamp),
            )
            .into(),
            NestedField::required(
                3,
                TSPRECISION_COL_TSTZ,
                Type::Primitive(PrimitiveType::Timestamptz),
            )
            .into(),
            NestedField::required(
                4,
                TSPRECISION_COL_TS_NS,
                Type::Primitive(PrimitiveType::TimestampNs),
            )
            .into(),
        ])
        .build()
        .context("build timestamp precision probe Iceberg schema")?;

    create_and_append_files_with_properties(
        &catalog,
        E2E_TSPRECISION_NAMESPACE,
        E2E_TSPRECISION_TABLE,
        iceberg_schema,
        HashMap::from([(
            ICEBERG_FORMAT_VERSION_PROPERTY.to_string(),
            ICEBERG_FORMAT_VERSION_3.to_string(),
        )]),
        std::iter::once(vec![make_timestamp_precision_probe_batch()]),
    )
    .await
    .context("seed timestamp precision probe table")?;
    Ok(())
}

pub const E2E_TSUNIT_TABLE: &str = "ts_unit_probe";
pub const E2E_TSUNIT_KEYS_TABLE: &str = "ts_unit_keys";

/// (`id`, `ts`, `ts_ns`, `d`). `ts` and `d` hold Exasol's sentinels and `ts_ns` the nanosecond
/// limits. Compared values never differ only below the millisecond, where Exasol 8 declares
/// every timestamp `TIMESTAMP(3)`.
type TsUnitRow = (
    i64,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static str>,
);

const TSUNIT_ROWS: [TsUnitRow; 7] = [
    (
        1,
        Some("2024-01-01 12:00:00.123456"),
        Some("2024-01-01 12:00:00.123456"),
        Some("2024-01-01"),
    ),
    (
        2,
        Some("2024-01-01 12:00:00.123456"),
        Some("2024-01-01 12:00:01.123456789"),
        Some("2024-01-02"),
    ),
    (
        3,
        Some("0001-01-01 00:00:00"),
        Some("1677-09-21 00:12:43.145224192"),
        Some("0001-01-01"),
    ),
    (
        4,
        Some("9999-12-31 23:59:59.999999"),
        Some("2262-04-11 23:47:16.854775807"),
        Some("9999-12-31"),
    ),
    (5, None, None, None),
    (
        6,
        None,
        Some("2024-06-01 00:00:00.000000001"),
        Some("2024-05-31"),
    ),
    (
        7,
        Some("2000-01-01 00:00:00"),
        Some("2000-01-01 00:00:00"),
        Some("2000-01-01"),
    ),
];

/// (`id`, `ts`, `d`): join keys matching rows 1 and 7 by `ts`, row 7 by `d`, and sentinels.
const TSUNIT_KEY_ROWS: [(i64, Option<&str>, Option<&str>); 4] = [
    (1, Some("2024-01-01 12:00:00.123456"), Some("2024-01-01")),
    (2, Some("0001-01-01 00:00:00"), Some("9999-12-31")),
    (3, Some("2000-01-01 00:00:00"), Some("2000-01-01")),
    (4, None, None),
];

fn fixture_instant(text: &str) -> chrono::NaiveDateTime {
    chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").expect("fixture instant")
}

fn fixture_micros(text: Option<&str>) -> Option<i64> {
    text.map(|t| fixture_instant(t).and_utc().timestamp_micros())
}

fn fixture_days(text: Option<&str>) -> Option<i32> {
    text.map(|t| {
        let date = chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d").expect("fixture date");
        i32::try_from((date - chrono::DateTime::UNIX_EPOCH.date_naive()).num_days())
            .expect("a date fits Date32")
    })
}

/// The nanosecond-unit fixture, beside the probe: a table of microsecond, nanosecond, and DATE
/// columns, and a table of microsecond and DATE join keys.
pub async fn seed_timestamp_unit_tables(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-tsunit").await?;
    let ns = NamespaceIdent::new(E2E_TSPRECISION_NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&ns)
        .await
        .context("check namespace for timestamp unit tables")?
    {
        let _ = catalog.create_namespace(&ns, HashMap::new()).await;
    }
    let field = |id, name: &str, ty| NestedField::optional(id, name, Type::Primitive(ty)).into();
    let arrow_field = |name: &str, ty| Field::new(name, ty, true);
    let micros = || DataType::Timestamp(TimeUnit::Microsecond, None);

    let probe_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            field(2, "ts", PrimitiveType::Timestamp),
            field(3, "ts_ns", PrimitiveType::TimestampNs),
            field(4, "d", PrimitiveType::Date),
        ])
        .build()
        .context("build timestamp unit probe Iceberg schema")?;
    let probe = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            arrow_field("ts", micros()),
            arrow_field("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, None)),
            arrow_field("d", DataType::Date32),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(TSUNIT_ROWS.map(|r| r.0))),
            Arc::new(TimestampMicrosecondArray::from(
                TSUNIT_ROWS.map(|r| fixture_micros(r.1)).to_vec(),
            )),
            Arc::new(TimestampNanosecondArray::from(
                TSUNIT_ROWS
                    .map(|r| {
                        r.2.map(|t| fixture_instant(t).and_utc().timestamp_nanos_opt())
                    })
                    .map(|nanos| nanos.map(|n| n.expect("inside the nanosecond range")))
                    .to_vec(),
            )),
            Arc::new(Date32Array::from(
                TSUNIT_ROWS.map(|r| fixture_days(r.3)).to_vec(),
            )),
        ],
    )
    .context("timestamp unit probe RecordBatch")?;

    let keys_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            field(2, "ts", PrimitiveType::Timestamp),
            field(3, "d", PrimitiveType::Date),
        ])
        .build()
        .context("build timestamp unit keys Iceberg schema")?;
    let keys = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            arrow_field("ts", micros()),
            arrow_field("d", DataType::Date32),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(TSUNIT_KEY_ROWS.map(|r| r.0))),
            Arc::new(TimestampMicrosecondArray::from(
                TSUNIT_KEY_ROWS.map(|r| fixture_micros(r.1)).to_vec(),
            )),
            Arc::new(Date32Array::from(
                TSUNIT_KEY_ROWS.map(|r| fixture_days(r.2)).to_vec(),
            )),
        ],
    )
    .context("timestamp unit keys RecordBatch")?;

    for (table, schema, batch) in [
        (E2E_TSUNIT_TABLE, probe_schema, probe),
        (E2E_TSUNIT_KEYS_TABLE, keys_schema, keys),
    ] {
        create_and_append_files_with_properties(
            &catalog,
            E2E_TSPRECISION_NAMESPACE,
            table,
            schema,
            // `timestamp_ns` needs format version 3.
            HashMap::from([(
                ICEBERG_FORMAT_VERSION_PROPERTY.to_string(),
                ICEBERG_FORMAT_VERSION_3.to_string(),
            )]),
            std::iter::once(vec![batch]),
        )
        .await
        .with_context(|| format!("seed {table}"))?;
    }
    Ok(())
}

fn make_timestamp_precision_probe_batch() -> RecordBatch {
    let ids: Vec<i64> = (1..=TSPRECISION_MICROS.len() as i64).collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            TSPRECISION_COL_TS,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new(
            TSPRECISION_COL_TSTZ,
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            false,
        ),
        Field::new(
            TSPRECISION_COL_TS_NS,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(TimestampMicrosecondArray::from(TSPRECISION_MICROS.to_vec())),
            Arc::new(
                TimestampMicrosecondArray::from(TSPRECISION_MICROS.to_vec())
                    .with_timezone("+00:00"),
            ),
            Arc::new(TimestampNanosecondArray::from(TSPRECISION_NANOS.to_vec())),
        ],
    )
    .expect("timestamp precision probe RecordBatch construction is infallible")
}

/// The Iceberg types no other `E2E_NAMESPACE` table carries; `events` holds `long`, `string`,
/// `double`, `date`, and `timestamp`, and `complex_types_probe` the nested types.
pub const E2E_ALL_TYPES_TABLE: &str = "all_types";
/// One `string` column whose data file holds bytes that are not valid UTF-8.
pub const E2E_BINARY_VALUES_TABLE: &str = "binary_values";
/// One data file whose `uuid` bounds are in signed order, as Iceberg Java merges row groups.
pub const E2E_UUID_SIGNED_BOUNDS_TABLE: &str = "uuid_signed_bounds";
/// `SELECT ID, U ... ORDER BY ID` of [`E2E_UUID_SIGNED_BOUNDS_TABLE`]: one value from each half
/// of the byte range, so the signed lower bound `80…` sorts after the signed upper bound `40…`.
pub const UUID_SIGNED_BOUNDS_ROWS: [(i64, &str); 3] = [
    (1, "00000000000000000000000000000001"),
    (2, "40000000000000000000000000000000"),
    (3, "80000000000000000000000000000000"),
];

/// Every all-types fixture, on every source, holds these ids: two rows of values, then a row
/// NULL in every other column. The value builders below are shared by those fixtures.
pub const ALL_TYPES_IDS: [i64; 3] = [1, 2, 3];
/// Millisecond-exact, so it reads the same at every gated `TIMESTAMP` precision.
const ALL_TYPES_TIMESTAMP_MICROS: i64 = 1_705_314_645_123_000;
pub const ALL_TYPES_TIME_MICROS: i64 = (12 * 3600 + 34 * 60 + 56) * 1_000_000 + 123_456;
pub const ALL_TYPES_DATE_DAYS: i32 = 19_737;
const NON_UTF8_BYTES: [&[u8]; 2] = [&[0xFF, 0xFE, 0x00, 0x80], &[0xC3, 0x28]];

pub fn all_types_validity() -> Option<NullBuffer> {
    Some(NullBuffer::from(vec![true, true, false]))
}

/// Each `*_TEXT` is how Exasol returns its builder's three rows as text, NULL as `None`.
pub const ALL_TYPES_IDS_TEXT: [Option<&str>; 3] = [Some("1"), Some("2"), Some("3")];

pub fn all_types_ids() -> ArrayRef {
    Arc::new(Int64Array::from(ALL_TYPES_IDS.to_vec()))
}

pub const INT8_VALUES_TEXT: [Option<&str>; 3] = [Some("127"), Some("-128"), None];

pub fn int8_values() -> ArrayRef {
    Arc::new(Int8Array::from(vec![Some(127), Some(-128), None]))
}

pub const INT16_VALUES_TEXT: [Option<&str>; 3] = [Some("32767"), Some("-32768"), None];

pub fn int16_values() -> ArrayRef {
    Arc::new(Int16Array::from(vec![Some(32_767), Some(-32_768), None]))
}

pub const INT32_VALUES_TEXT: [Option<&str>; 3] = [Some("2147483647"), Some("-2147483648"), None];

pub fn int32_values() -> ArrayRef {
    Arc::new(Int32Array::from(vec![Some(i32::MAX), Some(i32::MIN), None]))
}

pub const FLOAT32_VALUES_TEXT: [Option<&str>; 3] = [Some("1.5"), Some("-0.25"), None];

pub fn float32_values() -> ArrayRef {
    Arc::new(Float32Array::from(vec![Some(1.5), Some(-0.25), None]))
}

pub const BOOLEAN_VALUES_TEXT: [Option<&str>; 3] = [Some("true"), Some("false"), None];

pub fn boolean_values() -> ArrayRef {
    Arc::new(BooleanArray::from(vec![Some(true), Some(false), None]))
}

pub const TEXT_VALUES_TEXT: [Option<&str>; 3] = [Some("h\u{e9}llo"), Some("w\u{f6}rld"), None];

pub fn text_values() -> ArrayRef {
    Arc::new(StringArray::from(vec![
        Some("h\u{e9}llo"),
        Some("w\u{f6}rld"),
        None,
    ]))
}

pub const DECIMAL_10_2_VALUES_TEXT: [Option<&str>; 3] = [Some("12.34"), Some("-0.05"), None];

pub fn decimal_10_2_values() -> ArrayRef {
    decimal_values(1234, 10, 2)
}

pub const DECIMAL_38_10_VALUES_TEXT: [Option<&str>; 3] = [
    Some("1234567890123456789012345678.9012345678"),
    Some("-0.0000000005"),
    None,
];

pub fn decimal_38_10_values() -> ArrayRef {
    decimal_values(12_345_678_901_234_567_890_123_456_789_012_345_678, 38, 10)
}

/// Text order inverts the numeric order, so a VARCHAR declaration sorts these wrong.
pub const DECIMAL_18_0_VALUES_TEXT: [Option<&str>; 3] =
    [Some("100000000000000000"), Some("99999999999999999"), None];

pub fn decimal_18_0_values() -> ArrayRef {
    decimal_array(
        vec![Some(10_i128.pow(17)), Some(10_i128.pow(17) - 1), None],
        18,
        0,
    )
}

pub const DECIMAL_36_6_VALUES_TEXT: [Option<&str>; 3] = [
    Some("123456789012345678901234567890.123456"),
    Some("-0.000005"),
    None,
];

pub fn decimal_36_6_values() -> ArrayRef {
    decimal_values(123_456_789_012_345_678_901_234_567_890_123_456, 36, 6)
}

fn decimal_values(first: i128, precision: u8, scale: i8) -> ArrayRef {
    decimal_array(vec![Some(first), Some(-5), None], precision, scale)
}

fn decimal_array(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .expect("valid decimal precision and scale"),
    )
}

pub const DATE_VALUES_TEXT: [Option<&str>; 3] = [Some("2024-01-15"), Some("1970-01-01"), None];

pub fn date_values() -> ArrayRef {
    Arc::new(Date32Array::from(vec![
        Some(ALL_TYPES_DATE_DAYS),
        Some(0),
        None,
    ]))
}

pub const TIMESTAMP_VALUES_TEXT: [Option<&str>; 3] = [
    Some("2024-01-15 10:30:45.123000"),
    Some("1970-01-01 00:00:00.000000"),
    None,
];

pub fn timestamp_values(timezone: Option<&str>) -> ArrayRef {
    let values =
        TimestampMicrosecondArray::from(vec![Some(ALL_TYPES_TIMESTAMP_MICROS), Some(0), None]);
    match timezone {
        Some(timezone) => Arc::new(values.with_timezone(timezone)),
        None => Arc::new(values),
    }
}

pub const TIME64_VALUES_TEXT: [Option<&str>; 3] = [Some("12:34:56.123456"), Some("00:00:00"), None];

pub fn time64_values() -> ArrayRef {
    Arc::new(Time64MicrosecondArray::from(vec![
        Some(ALL_TYPES_TIME_MICROS),
        Some(0),
        None,
    ]))
}

/// Bytes that are not UTF-8, then the empty value, then NULL, as `Binary` or `LargeBinary`.
pub fn binary_values(data_type: &DataType) -> ArrayRef {
    let values = vec![
        Some([0x00, 0xab, 0xff].as_slice()),
        Some(b"".as_slice()),
        None,
    ];
    match data_type {
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from_opt_vec(values)),
        _ => Arc::new(BinaryArray::from_opt_vec(values)),
    }
}

/// `binary_values` as Exasol reads it: lowercase hex, and NULL for the empty value.
pub const BINARY_VALUES_TEXT: [Option<&str>; 3] = [Some("00abff"), None, None];

/// `struct_binary_values` as Exasol reads it: a JSON member keeps the empty value.
pub const STRUCT_BINARY_VALUES_TEXT: [Option<&str>; 3] =
    [Some(r#"{"x":"00abff"}"#), Some(r#"{"x":""}"#), None];

pub const FIXED_16_VALUES_TEXT: [Option<&str>; 3] = [
    Some("55555555555555555555555555555555"),
    Some("11111111111111111111111111111111"),
    None,
];

pub fn fixed_16_values() -> ArrayRef {
    Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            vec![Some([0x55; 16]), Some([0x11; 16]), None].into_iter(),
            16,
        )
        .expect("FixedSizeBinary(16)"),
    )
}

/// `binary_keyed_map_values(binary_values, _)` as Exasol reads it: a key renders as hex.
pub const BINARY_MAP_VALUES_TEXT: [Option<&str>; 3] =
    [Some(r#"{"00abff":1}"#), Some(r#"{"":2}"#), None];

/// `binary_keyed_map_values` over `fixed_16_values` as Exasol reads it.
pub const UUID_MAP_VALUES_TEXT: [Option<&str>; 3] = [
    Some(r#"{"55555555555555555555555555555555":1}"#),
    Some(r#"{"11111111111111111111111111111111":2}"#),
    None,
];

/// `map<K, int>` whose first two rows hold one entry each, keyed by the first two values of
/// `keys`, then a NULL map. `entries` carries an Iceberg table's field ids and key type when it
/// has them; otherwise the key is `Binary` and the fields are named as Spark names them.
pub fn binary_keyed_map_values(
    keys: impl Fn(&DataType) -> ArrayRef,
    entries: Option<&FieldRef>,
) -> ArrayRef {
    let entries = entries.cloned().unwrap_or_else(|| {
        Arc::new(Field::new(
            "key_value",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Binary, false),
                Field::new("value", DataType::Int32, true),
            ])),
            false,
        ))
    });
    let DataType::Struct(entry_fields) = entries.data_type() else {
        panic!("a map's entries are a struct");
    };
    let entry_values = StructArray::try_new(
        entry_fields.clone(),
        vec![
            keys(entry_fields[0].data_type()).slice(0, 2),
            Arc::new(Int32Array::from(vec![1, 2])),
        ],
        None,
    )
    .expect("map entries");
    Arc::new(
        MapArray::try_new(
            entries,
            OffsetBuffer::from_lengths([1, 1, 0]),
            entry_values,
            all_types_validity(),
            false,
        )
        .expect("map<binary, int>"),
    )
}

/// `struct<x: binary>`; `members` carries an Iceberg table's field id when it has one.
pub fn struct_binary_values(members: Option<&Fields>) -> ArrayRef {
    let members = members
        .cloned()
        .unwrap_or_else(|| Fields::from(vec![Field::new("x", DataType::Binary, true)]));
    let values = binary_values(members[0].data_type());
    Arc::new(
        StructArray::try_new(members, vec![values], all_types_validity())
            .expect("struct<x: binary>"),
    )
}

/// `struct<{int_member}: int, {string_member}: string>` holding `(1, first_string)`,
/// `(2, NULL)`, then a NULL struct.
pub fn int_string_struct_values(
    int_member: &str,
    string_member: &str,
    first_string: &str,
) -> ArrayRef {
    let members = Fields::from(vec![
        Field::new(int_member, DataType::Int32, true),
        Field::new(string_member, DataType::Utf8, true),
    ]);
    Arc::new(
        StructArray::try_new(
            members,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some(first_string), None, None])),
            ],
            all_types_validity(),
        )
        .expect("struct<int, string>"),
    )
}

pub const INT_LIST_VALUES_TEXT: [Option<&str>; 3] = [Some("[1,2]"), Some("[]"), None];

/// Hive and Spark name a list member `element`.
pub fn int_list_values() -> ArrayRef {
    Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("element", DataType::Int32, true)),
            OffsetBuffer::from_lengths([2, 0, 0]),
            Arc::new(Int32Array::from(vec![1, 2])),
            all_types_validity(),
        )
        .expect("list<int>"),
    )
}

/// `map<string, int>` named as Hive and Spark name a map's entries: `key_value`, `key`, `value`.
pub fn string_int_map_values(keys: Vec<&str>, values: Vec<i32>, lengths: [usize; 3]) -> ArrayRef {
    let entry_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int32, true),
    ]);
    let entries = StructArray::try_new(
        entry_fields.clone(),
        vec![
            Arc::new(StringArray::from(keys)) as ArrayRef,
            Arc::new(Int32Array::from(values)),
        ],
        None,
    )
    .expect("map entries");
    Arc::new(
        MapArray::try_new(
            Arc::new(Field::new(
                "key_value",
                DataType::Struct(entry_fields),
                false,
            )),
            OffsetBuffer::from_lengths(lengths),
            entries,
            all_types_validity(),
            false,
        )
        .expect("map<string, int>"),
    )
}

/// One byte over what a `VARCHAR(2000000)` hex rendering holds.
pub const OVERSIZED_BINARY_BYTES: usize = 1_000_001;

/// `binary_values`' data file: `message` declares `id` and one `BYTE_ARRAY` column `c_bytes`,
/// which holds `NON_UTF8_BYTES`.
pub fn non_utf8_parquet(message: &str) -> bytes::Bytes {
    encode_parquet_message(message, write_non_utf8_columns)
}

fn write_non_utf8_columns(row_group: &mut SerializedRowGroupWriter<'_, &mut Vec<u8>>) {
    write_parquet_column::<_, Int64Type>(row_group, &ALL_TYPES_IDS, None);
    let values = NON_UTF8_BYTES.map(|bytes| ByteArray::from(bytes.to_vec()));
    write_parquet_column::<_, ByteArrayType>(row_group, &values, Some(&[1, 1, 0]));
}

/// Field ids follow the REST catalog's fresh assignment, every top-level field before the
/// nested member, so the stored schema matches this one and a reseed reuses the table.
fn all_types_iceberg_schema() -> Result<IcebergSchema> {
    let column = |id: i32, name: &str, ty: PrimitiveType| -> NestedFieldRef {
        NestedField::optional(id, name, Type::Primitive(ty)).into()
    };
    let decimal = |precision, scale| PrimitiveType::Decimal { precision, scale };
    IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            column(2, "c_int", PrimitiveType::Int),
            column(3, "c_float", PrimitiveType::Float),
            column(4, "c_decimal_10_2", decimal(10, 2)),
            column(5, "c_decimal_18_0", decimal(18, 0)),
            column(6, "c_decimal_36_6", decimal(36, 6)),
            column(7, "c_decimal_38_10", decimal(38, 10)),
            column(8, "c_boolean", PrimitiveType::Boolean),
            column(9, "c_time", PrimitiveType::Time),
            column(10, "c_timestamptz", PrimitiveType::Timestamptz),
            column(11, "c_timestamp_ns", PrimitiveType::TimestampNs),
            column(12, "c_binary", PrimitiveType::Binary),
            column(13, "c_fixed", PrimitiveType::Fixed(16)),
            column(14, "c_uuid", PrimitiveType::Uuid),
            NestedField::optional(
                15,
                "c_struct_binary",
                Type::Struct(StructType::new(vec![column(
                    18,
                    "x",
                    PrimitiveType::Binary,
                )])),
            )
            .into(),
            NestedField::optional(
                16,
                "c_map_binary",
                Type::Map(MapType::optional(
                    19,
                    Type::Primitive(PrimitiveType::Binary),
                    20,
                    Type::Primitive(PrimitiveType::Int),
                )),
            )
            .into(),
            NestedField::optional(
                17,
                "c_map_uuid",
                Type::Map(MapType::optional(
                    21,
                    Type::Primitive(PrimitiveType::Uuid),
                    22,
                    Type::Primitive(PrimitiveType::Int),
                )),
            )
            .into(),
        ])
        .build()
        .context("build all_types Iceberg schema")
}

/// Built against the created table's Arrow schema, so the nested member carries the field
/// id the catalog stored and each binary column the Arrow type `iceberg-rust` writes.
fn all_types_batch(table: &Table) -> Result<RecordBatch> {
    let schema = Arc::new(
        schema_to_arrow_schema(table.metadata().current_schema())
            .context("derive all_types Arrow schema")?,
    );
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| -> Result<ArrayRef> {
            Ok(match (field.name().as_str(), field.data_type()) {
                ("id", _) => all_types_ids(),
                ("c_int", _) => int32_values(),
                ("c_float", _) => float32_values(),
                ("c_decimal_10_2", _) => decimal_10_2_values(),
                ("c_decimal_18_0", _) => decimal_18_0_values(),
                ("c_decimal_36_6", _) => decimal_36_6_values(),
                ("c_decimal_38_10", _) => decimal_38_10_values(),
                ("c_boolean", _) => boolean_values(),
                ("c_time", _) => time64_values(),
                ("c_timestamptz", _) => timestamp_values(Some("+00:00")),
                ("c_timestamp_ns", _) => Arc::new(TimestampNanosecondArray::from(vec![
                    Some(ALL_TYPES_TIMESTAMP_MICROS * 1_000),
                    Some(0),
                    None,
                ])),
                ("c_binary", data_type) => binary_values(data_type),
                ("c_fixed" | "c_uuid", _) => fixed_16_values(),
                ("c_struct_binary", DataType::Struct(members)) => {
                    struct_binary_values(Some(members))
                }
                ("c_map_binary", DataType::Map(entries, _)) => {
                    binary_keyed_map_values(binary_values, Some(entries))
                }
                ("c_map_uuid", DataType::Map(entries, _)) => {
                    binary_keyed_map_values(|_| fixed_16_values(), Some(entries))
                }
                (other, _) => anyhow::bail!("all_types has no values for column {other}"),
            })
        })
        .collect::<Result<_>>()?;
    RecordBatch::try_new(schema, columns).context("build all_types batch")
}

pub async fn seed_all_types(catalog_url: &str, warehouse: &str) -> Result<()> {
    seed_all_types_with_auth(catalog_url, warehouse, SeedCatalogAuth::default()).await
}

/// Seeds `all_types` and `binary_values` in `E2E_NAMESPACE`.
pub async fn seed_all_types_with_auth(
    catalog_url: &str,
    warehouse: &str,
    auth: SeedCatalogAuth,
) -> Result<()> {
    let catalog =
        build_seed_catalog_with_auth(catalog_url, warehouse, "lakehouse-e2e-seed-all-types", auth)
            .await?;
    let format_v3 = HashMap::from([(
        ICEBERG_FORMAT_VERSION_PROPERTY.to_string(),
        ICEBERG_FORMAT_VERSION_3.to_string(),
    )]);
    if let Fixture::Fill(table) = empty_table_to_fill(
        &catalog,
        E2E_NAMESPACE,
        E2E_ALL_TYPES_TABLE,
        all_types_iceberg_schema()?,
        unpartitioned(),
        format_v3,
    )
    .await?
    {
        write_one_file_append(
            &catalog,
            &table,
            E2E_ALL_TYPES_TABLE,
            [all_types_batch(&table)?],
        )
        .await
        .context("append all_types")?;
    }
    seed_binary_values(&catalog).await?;
    seed_uuid_signed_bounds(&catalog).await
}

/// iceberg-rust writes `uuid` bounds in byte order, so the data file is written with `parquet`
/// directly and committed with the bounds stated by hand.
async fn seed_uuid_signed_bounds(catalog: &impl Catalog) -> Result<()> {
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "u", Type::Primitive(PrimitiveType::Uuid)).into(),
        ])
        .build()
        .context("build uuid_signed_bounds Iceberg schema")?;
    let Fixture::Fill(table) = empty_table_to_fill(
        catalog,
        E2E_NAMESPACE,
        E2E_UUID_SIGNED_BOUNDS_TABLE,
        schema,
        unpartitioned(),
        HashMap::new(),
    )
    .await?
    else {
        return Ok(());
    };

    let bytes = encode_parquet_message(
        "message uuid_signed_bounds {
            REQUIRED INT64 id = 1;
            OPTIONAL FIXED_LEN_BYTE_ARRAY (16) u (UUID) = 2;
        }",
        |row_group| {
            let ids = UUID_SIGNED_BOUNDS_ROWS.map(|(id, _)| id);
            write_parquet_column::<_, Int64Type>(row_group, &ids, None);
            let uuids = UUID_SIGNED_BOUNDS_ROWS.map(|(_, hex)| {
                let value = u128::from_str_radix(hex, 16).expect("a uuid row is hex");
                FixedLenByteArray::from(value.to_be_bytes().to_vec())
            });
            write_parquet_column::<_, FixedLenByteArrayType>(row_group, &uuids, Some(&[1; 3]));
        },
    );
    let path = format!(
        "{}/data/{E2E_UUID_SIGNED_BOUNDS_TABLE}-{}.parquet",
        table.metadata().location(),
        uuid_suffix()
    );
    let file_size = bytes.len() as u64;
    table
        .file_io()
        .new_output(&path)
        .context("open uuid_signed_bounds data file")?
        .write(bytes)
        .await
        .context("write uuid_signed_bounds data file")?;
    let bound = |row: usize| {
        Datum::uuid_from_str(UUID_SIGNED_BOUNDS_ROWS[row].1).expect("a uuid row parses")
    };
    let data_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .record_count(UUID_SIGNED_BOUNDS_ROWS.len() as u64)
        .file_size_in_bytes(file_size)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .lower_bounds(HashMap::from([(2, bound(2))]))
        .upper_bounds(HashMap::from([(2, bound(1))]))
        .build()
        .context("describe uuid_signed_bounds data file")?;
    commit_data_files(catalog, &table, vec![data_file])
        .await
        .context("commit uuid_signed_bounds data file")?;
    Ok(())
}

/// `iceberg-rust` refuses to write a `string` that is not valid UTF-8, so the data file is
/// written with `parquet` directly and committed as an existing data file.
async fn seed_binary_values(catalog: &impl Catalog) -> Result<()> {
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "c_bytes", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "c_oversized", Type::Primitive(PrimitiveType::Binary)).into(),
        ])
        .build()
        .context("build binary_values Iceberg schema")?;
    let Fixture::Fill(table) = empty_table_to_fill(
        catalog,
        E2E_NAMESPACE,
        E2E_BINARY_VALUES_TABLE,
        schema,
        unpartitioned(),
        HashMap::new(),
    )
    .await?
    else {
        return Ok(());
    };

    let bytes = encode_parquet_message(
        "message binary_values {
            REQUIRED INT64 id = 1;
            OPTIONAL BYTE_ARRAY c_bytes (STRING) = 2;
            OPTIONAL BYTE_ARRAY c_oversized = 3;
        }",
        |row_group| {
            write_non_utf8_columns(row_group);
            let oversized = ByteArray::from(vec![0u8; OVERSIZED_BINARY_BYTES]);
            write_parquet_column::<_, ByteArrayType>(row_group, &[oversized], Some(&[1, 0, 0]));
        },
    );
    let path = format!(
        "{}/data/{E2E_BINARY_VALUES_TABLE}-{}.parquet",
        table.metadata().location(),
        uuid_suffix()
    );
    let file_size = bytes.len() as u64;
    table
        .file_io()
        .new_output(&path)
        .context("open binary_values data file")?
        .write(bytes)
        .await
        .context("write binary_values data file")?;
    let data_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .record_count(3)
        .file_size_in_bytes(file_size)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .build()
        .context("describe binary_values data file")?;
    commit_data_files(catalog, &table, vec![data_file])
        .await
        .context("commit binary_values data file")?;
    Ok(())
}

/// Identity-partitioned on `b binary`, `f fixed(16)`, and `u uuid`. Row 1's file holds only `id`,
/// as a metadata-only import registers it, row 2's file holds the same values, and row 3's file
/// holds only `id` under null partition values. Seeded here, not by the Spark fixture job: Spark
/// has no `fixed` or `uuid`, and `add_files` records a binary value as Java's `byte[]` text.
pub const E2E_IDENT_PART_BYTES_TABLE: &str = "ident_part_bytes";

/// `SELECT B, F, U ... ORDER BY ID` of [`E2E_IDENT_PART_BYTES_TABLE`].
pub const IDENT_PART_BYTES_TEXT: [[Option<&str>; 3]; 3] = [
    [BINARY_VALUES_TEXT[0], BINARY_VALUES_TEXT[0], None],
    [FIXED_16_VALUES_TEXT[0], FIXED_16_VALUES_TEXT[0], None],
    [
        Some("f79c3e09677c4bbda4793f349cb785e7"),
        Some("f79c3e09677c4bbda4793f349cb785e7"),
        None,
    ],
];

const IDENT_PART_UUID: &str = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
const IDENT_PART_UUID_BYTES: [u8; 16] = [
    0xf7, 0x9c, 0x3e, 0x09, 0x67, 0x7c, 0x4b, 0xbd, 0xa4, 0x79, 0x3f, 0x34, 0x9c, 0xb7, 0x85, 0xe7,
];

pub async fn seed_ident_part_bytes(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(
        catalog_url,
        warehouse,
        "lakehouse-e2e-seed-ident-part-bytes",
    )
    .await?;
    let column = |id: i32, name: &str, ty: PrimitiveType| -> NestedFieldRef {
        NestedField::optional(id, name, Type::Primitive(ty)).into()
    };
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            column(2, "b", PrimitiveType::Binary),
            column(3, "f", PrimitiveType::Fixed(16)),
            column(4, "u", PrimitiveType::Uuid),
        ])
        .build()
        .context("build ident_part_bytes Iceberg schema")?;
    let fields = [(2, "b"), (3, "f"), (4, "u")]
        .into_iter()
        .zip(1000..)
        .map(|((source_id, name), field_id)| {
            UnboundPartitionField::builder()
                .source_ids(vec![source_id])
                .field_id(field_id)
                .name(name.to_string())
                .transform(Transform::Identity)
                .build()
                .with_context(|| format!("build the {name} partition field"))
        })
        .collect::<Result<Vec<_>>>()?;
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(1)
        .add_partition_fields(fields)
        .context("build the ident_part_bytes partition spec")?
        .build();
    let Fixture::Fill(table) = empty_table_to_fill(
        &catalog,
        E2E_NAMESPACE,
        E2E_IDENT_PART_BYTES_TABLE,
        schema,
        spec,
        HashMap::new(),
    )
    .await?
    else {
        return Ok(());
    };

    let values = Struct::from_iter([
        Some(Literal::binary(vec![0x00, 0xab, 0xff])),
        Some(Literal::fixed(vec![0x55; 16])),
        Some(Literal::uuid_from_str(IDENT_PART_UUID).context("parse ident_part_bytes uuid")?),
    ]);
    let arrow_schema = Arc::new(
        schema_to_arrow_schema(table.metadata().current_schema())
            .context("derive ident_part_bytes Arrow schema")?,
    );
    let native = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(BinaryArray::from_vec(vec![&[0x00, 0xab, 0xff][..]])),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([[0x55; 16]].into_iter()).expect("fixed(16)"),
            ),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([IDENT_PART_UUID_BYTES].into_iter())
                    .expect("uuid"),
            ),
        ],
    )
    .context("build the ident_part_bytes native batch")?;
    let mut data_files = write_data_files(
        &table,
        "ident_part_bytes-native",
        values.clone(),
        WriterProperties::default(),
        [native],
    )
    .await?;
    let spec_id = table.metadata().default_partition_spec_id();
    for (id, partition) in [(1, values), (3, Struct::from_iter([None, None, None]))] {
        let bytes =
            encode_parquet_message("message imported { REQUIRED INT64 id = 1; }", |row_group| {
                write_parquet_column::<_, Int64Type>(row_group, &[id], None)
            });
        let path = format!(
            "{}/data/{E2E_IDENT_PART_BYTES_TABLE}-imported-{}.parquet",
            table.metadata().location(),
            uuid_suffix()
        );
        let file_size = bytes.len() as u64;
        table
            .file_io()
            .new_output(&path)
            .context("open an ident_part_bytes imported file")?
            .write(bytes)
            .await
            .context("write an ident_part_bytes imported file")?;
        data_files.push(
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path)
                .file_format(DataFileFormat::Parquet)
                .record_count(1)
                .file_size_in_bytes(file_size)
                .partition_spec_id(spec_id)
                .partition(partition)
                .build()
                .context("describe an ident_part_bytes imported file")?,
        );
    }
    commit_data_files(&catalog, &table, data_files)
        .await
        .context("commit ident_part_bytes data files")?;
    Ok(())
}

#[cfg(test)]
#[path = "seed_tests.rs"]
mod tests;

// Clock probe: fixed rows around 2024-03-01 10:00 Berlin (09:00 UTC), where a TIMESTAMP WITH
// LOCAL TIME ZONE comparison compared in the wrong zone changes the rows, plus one row after
// any test run, so a clock filter keeps a strict subset. Two data files.

pub const E2E_CLOCK_NAMESPACE: &str = "e2e_clock";
pub const E2E_CLOCK_TABLE: &str = "clock_probe";
/// The same rows again, for a statement over two tables of one virtual schema.
pub const E2E_CLOCK_TABLE_2: &str = "clock_probe_2";

/// `(id, d, ts, tz, region)`; `tz` is a `timestamptz` holding the UTC instant of its text.
pub const CLOCK_ROWS: [(i64, &str, &str, &str, &str); 4] = [
    (
        1,
        "2024-03-01",
        "2024-03-01 08:00:00",
        "2024-03-01 08:00:00",
        "eu",
    ),
    (
        2,
        "2024-03-01",
        "2024-03-01 09:30:00",
        "2024-03-01 09:30:00",
        "eu",
    ),
    (
        3,
        "2024-03-02",
        "2024-03-01 10:30:00",
        "2024-03-01 10:30:00",
        "us",
    ),
    (
        4,
        "2099-12-31",
        "2099-12-31 12:00:00",
        "2099-12-31 12:00:00",
        "us",
    ),
];

pub async fn seed_clock_probe(catalog_url: &str, warehouse: &str) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-clock").await?;
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "d", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::required(3, "ts", Type::Primitive(PrimitiveType::Timestamp)).into(),
            NestedField::required(4, "tz", Type::Primitive(PrimitiveType::Timestamptz)).into(),
            NestedField::required(5, "region", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .context("build clock_probe Iceberg schema")?;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Date32, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        // "+00:00", iceberg-rust's UTC label, as for every other timestamptz fixture.
        Field::new(
            "tz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            false,
        ),
        Field::new("region", DataType::Utf8, false),
    ]));
    let days = |text: &str| {
        let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").expect("fixture date");
        i32::try_from((date - chrono::DateTime::UNIX_EPOCH.date_naive()).num_days())
            .expect("days fit i32")
    };
    let micros = |text: &str| {
        chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
            .expect("fixture timestamp")
            .and_utc()
            .timestamp_micros()
    };
    let batch = |rows: &[(i64, &str, &str, &str, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Date32Array::from_iter_values(
                    rows.iter().map(|r| days(r.1)),
                )),
                Arc::new(TimestampMicrosecondArray::from_iter_values(
                    rows.iter().map(|r| micros(r.2)),
                )),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| micros(r.3)))
                        .with_timezone("+00:00"),
                ),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.4))),
            ],
        )
        .context("build clock_probe batch")
    };
    let (past, future) = CLOCK_ROWS.split_at(3);
    for table in [E2E_CLOCK_TABLE, E2E_CLOCK_TABLE_2] {
        create_and_append_files(
            &catalog,
            E2E_CLOCK_NAMESPACE,
            table,
            iceberg_schema.clone(),
            [[batch(past)?], [batch(future)?]],
        )
        .await
        .with_context(|| format!("seed {table}"))?;
    }
    Ok(())
}

/// Sets the table's `comment` property, or removes it for `None`, in one commit.
pub async fn set_comment_property(
    catalog_url: &str,
    warehouse: &str,
    namespace: &str,
    table_name: &str,
    comment: Option<&str>,
) -> Result<()> {
    let catalog = build_seed_catalog(catalog_url, warehouse, "lakehouse-e2e-seed-comment").await?;
    let ident = TableIdent::new(
        NamespaceIdent::new(namespace.to_string()),
        table_name.to_string(),
    );
    let table = catalog.load_table(&ident).await.context("load table")?;
    let tx = Transaction::new(&table);
    let action = match comment {
        Some(value) => tx
            .update_table_properties()
            .set("comment".to_string(), value.to_string()),
        None => tx.update_table_properties().remove("comment".to_string()),
    };
    let tx = action.apply(tx).context("apply properties update")?;
    tx.commit(&catalog)
        .await
        .with_context(|| format!("commit the comment of {namespace}.{table_name}"))?;
    Ok(())
}
