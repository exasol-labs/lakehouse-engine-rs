use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::ArrayRef;
use datafusion::logical_expr::ColumnarValue;
use exasol_udf_sdk::error::UdfError;
use futures::TryStreamExt;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::{NamespaceIdent, TableIdent};
use lakehouse_catalog::{
    CatalogProps, CatalogSession, CatalogTable, SharedHttp, StaticStoreAddress, StorageBackend,
    error_chain, load_table_any_auth, parse_table_ident, read_iceberg_metadata_file,
    redact_credentials, redact_error_text, resolve_vended_storage, with_bucket_region,
};
use vs_expression::Expr;

use super::iceberg_predicate::to_iceberg_predicate;
use super::{ConnectionStorage, LoadedTable, PlannedFiles, UdfFuture, with_constants};
use crate::adapter::column_notes::{
    ColumnDeclaration, DeclaredSchema, column_refusal, unread_type_cause, variant_cause,
};
use crate::adapter::tables::catalog_identifier_string;
use crate::scan::ObjectLocation;
use crate::scan::spec::{
    DeleteMechanism, FileEntry, LogicalField, NameMappingEntry, NestedField, NestedMembers,
};

#[cfg(test)]
#[path = "iceberg_tests.rs"]
mod tests;

/// An Iceberg table at the snapshot that was current when it was loaded. Every source's metadata
/// passes the same checks and the same planner, so every Iceberg reader rule applies to every
/// source. Current metadata serves only snapshot, files, mapping, and the checks of the
/// declaration.
pub(in crate::adapter::pushdown) struct IcebergTable {
    table_name: String,
    /// Bound to the Tokio runtime it was loaded on, which must outlive it. Each prune plans a
    /// clone, and the clones share the table's manifest cache.
    table: iceberg::table::Table,
    table_root: String,
    effective_storage: StorageBackend,
    name_mapping: Vec<NameMappingEntry>,
    manifest_concurrency: NonZeroUsize,
}

/// A table's identity and its metadata once it passed the pre-storage checks, with the storage
/// its files are read through.
struct CheckedMetadata {
    table_name: String,
    table_ident: TableIdent,
    metadata: TableMetadata,
    metadata_location: Option<String>,
    table_root: String,
    effective_storage: StorageBackend,
    /// Reads the table's files through `effective_storage`.
    file_io: FileIO,
}

impl IcebergTable {
    /// Loads through an Iceberg REST `loadTable`, whose response may also vend the table's
    /// credential. The table's FileIO sends through `http`.
    pub(in crate::adapter::pushdown) async fn from_rest(
        session: &CatalogSession,
        catalog_props: &CatalogProps,
        connection: &ConnectionStorage<'_>,
        http: &SharedHttp,
        manifest_concurrency: NonZeroUsize,
    ) -> Result<Self, UdfError> {
        Self::open(
            rest_metadata(session, catalog_props, connection, http).await?,
            manifest_concurrency,
        )
    }

    /// Loads from a metastore's pointer to the current `metadata.json` (Iceberg § Metastore
    /// Tables), read once through the CONNECTION's static storage, which `file_io` signs with.
    pub(in crate::adapter::pushdown) async fn from_metadata_file(
        table: &CatalogTable,
        file_io: &FileIO,
        storage: &StorageBackend,
        manifest_concurrency: NonZeroUsize,
    ) -> Result<Self, UdfError> {
        Self::open(
            file_metadata(table, file_io, storage).await?,
            manifest_concurrency,
        )
    }

    /// Errors are redacted against the effective storage's secrets, since its `file_io` is what
    /// talks to object storage.
    fn open(
        checked: CheckedMetadata,
        manifest_concurrency: NonZeroUsize,
    ) -> Result<Self, UdfError> {
        let CheckedMetadata {
            table_name,
            table_ident,
            metadata,
            metadata_location,
            table_root,
            effective_storage,
            file_io,
        } = checked;
        let secrets = effective_storage.secret_values();
        let build_error = |e: iceberg::Error| {
            UdfError::User(format!(
                "failed to build Iceberg table: {}",
                redact_error_text(&e.to_string(), &secrets)
            ))
        };
        let table_builder = iceberg::table::Table::builder()
            .identifier(table_ident)
            .file_io(file_io)
            .runtime(iceberg::Runtime::try_current().map_err(build_error)?)
            .metadata(metadata);
        let table = match metadata_location {
            Some(location) => table_builder.metadata_location(location).build(),
            None => table_builder.build(),
        }
        .map_err(build_error)?;
        // Absent ⇒ empty; malformed ⇒ plan-time error.
        let name_mapping = parse_name_mapping(
            table
                .metadata()
                .properties()
                .get(iceberg::spec::TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
                .map(String::as_str),
        )?;
        Ok(Self {
            table_name,
            table,
            table_root: ObjectLocation::from_raw(&table_root)?.to_wire(),
            effective_storage,
            name_mapping,
            manifest_concurrency,
        })
    }
}

impl LoadedTable for IcebergTable {
    fn prune<'a>(
        &'a self,
        declared: &'a DeclaredSchema,
        filter: Option<&'a Expr>,
    ) -> UdfFuture<'a, PlannedFiles> {
        Box::pin(async move {
            let metadata = self.table.metadata();
            refuse_relaxed_nullability(metadata.current_schema(), declared)?;
            let constants: BTreeMap<String, Option<String>> =
                unknown_column_constants(metadata, &declared.logical_schema).collect();
            let declared = &with_constants(declared.logical_schema.clone(), &constants);
            let table_name = &self.table_name;
            let secrets = self.effective_storage.secret_values();
            // A scan without a pinned snapshot binds its filter by name against the current
            // schema, so each declared field id is named as that schema names it.
            let scanned = metadata
                .current_snapshot()
                .map(|_| metadata.current_schema().clone());
            let predicate = filter
                .zip(scanned)
                .and_then(|(filter, scanned)| to_iceberg_predicate(filter, declared, &scanned));
            let tasks = plan_file_tasks(
                self.table.clone(),
                table_name,
                predicate,
                self.manifest_concurrency,
                &secrets,
            )
            .await?;
            // Delete paths are relativized later in `relativize_shards_to_root`, like data-file
            // paths.
            let files = tasks
                .iter()
                .map(|task| {
                    let mut entry = planned_file_entry(task)
                        .map_err(|mechanism| unsupported_delete_error(mechanism, table_name))?;
                    wire_paths(&mut entry)?;
                    entry.partition_values = identity_partition_values(task, declared, table_name)?;
                    Ok(entry)
                })
                .collect::<Result<_, UdfError>>()?;

            Ok(PlannedFiles {
                files,
                effective_storage: self.effective_storage.clone(),
                table_root: self.table_root.clone(),
                name_mapping: self.name_mapping.clone(),
                constants,
            })
        })
    }

    /// Answered from the loaded metadata alone; the Puffin file is never read.
    fn distinct_counts<'a>(
        &'a self,
        columns: &'a [&'a LogicalField],
    ) -> UdfFuture<'a, Vec<Option<u64>>> {
        let metadata = self.table.metadata();
        let snapshot = metadata
            .current_snapshot()
            .map(|snapshot| (snapshot.snapshot_id(), snapshot.sequence_number()));
        let field_ids: Vec<Option<i32>> = columns.iter().map(|field| field.field_id).collect();
        let counts = statistics_distinct_counts(snapshot, metadata.statistics_iter(), &field_ids);
        Box::pin(async move { Ok(counts) })
    }
}

/// The Puffin blob type whose `ndv` property estimates one field's distinct values.
const THETA_BLOB_TYPE: &str = "apache-datasketches-theta-v1";
const NDV_PROPERTY: &str = "ndv";

/// Per field id, the `ndv` of the newest single-field theta blob at or before `snapshot`
/// (`(snapshot id, sequence number)`). On a sequence-number tie, as on a v1 table, the loaded
/// snapshot's own blob wins, then the highest snapshot id, an arbitrary but deterministic pick,
/// because snapshot ids carry no order.
fn statistics_distinct_counts<'s>(
    snapshot: Option<(i64, i64)>,
    statistics: impl Iterator<Item = &'s iceberg::spec::StatisticsFile>,
    field_ids: &[Option<i32>],
) -> Vec<Option<u64>> {
    let Some((snapshot_id, sequence_number)) = snapshot else {
        return vec![None; field_ids.len()];
    };
    let mut newest: BTreeMap<i32, ((i64, bool, i64), u64)> = BTreeMap::new();
    let blobs = statistics.flat_map(|file| &file.blob_metadata);
    for blob in blobs
        .filter(|blob| blob.r#type == THETA_BLOB_TYPE && blob.sequence_number <= sequence_number)
    {
        let ([field], Some(ndv)) = (
            blob.fields.as_slice(),
            blob.properties
                .get(NDV_PROPERTY)
                .and_then(|ndv| ndv.parse::<u64>().ok()),
        ) else {
            continue;
        };
        let rank = (
            blob.sequence_number,
            blob.snapshot_id == snapshot_id,
            blob.snapshot_id,
        );
        if newest.get(field).is_none_or(|(held, _)| rank > *held) {
            newest.insert(*field, (rank, ndv));
        }
    }
    field_ids
        .iter()
        .map(|id| id.and_then(|id| newest.get(&id)).map(|(_, ndv)| *ndv))
        .collect()
}

/// Vending is gated on `creds.use_vended_credentials` alone and never falls back to the static
/// credential; only the CONNECTION's addressing may override it ([`StaticStoreAddress`]).
async fn rest_metadata(
    session: &CatalogSession,
    catalog_props: &CatalogProps,
    connection: &ConnectionStorage<'_>,
    http: &SharedHttp,
) -> Result<CheckedMetadata, UdfError> {
    let ConnectionStorage {
        storage,
        creds,
        allow_http,
    } = *connection;
    let table_name = &catalog_props.table;
    let result = load_table_any_auth(session, catalog_props).await?;
    // The REST URI names no object store and `warehouse` is only a routing identifier.
    let table_root = checked_table_root(&result.metadata, table_name, || {
        UdfError::User(format!(
            "the loadTable response for table '{table_name}' carries an EMPTY table \
             `location`; the catalog `warehouse` is a routing identifier, not a \
             table location, and is not a valid substitute"
        ))
    })?;
    let effective_storage = if creds.use_vended_credentials {
        let backend = resolve_vended_storage(
            &result,
            &table_root,
            allow_http,
            &StaticStoreAddress::from(creds),
        )?;
        with_bucket_region(backend, &table_root).await?
    } else {
        storage.clone()
    };
    let file_io = effective_storage.file_io_on(http);
    let (namespace, name) = parse_table_ident(table_name)?;
    Ok(CheckedMetadata {
        table_name: table_name.clone(),
        table_ident: TableIdent::new(namespace, name),
        metadata: result.metadata,
        metadata_location: result.metadata_location,
        table_root,
        effective_storage,
        file_io,
    })
}

/// A metadata file vends no credential, so the table is read through the static storage.
async fn file_metadata(
    table: &CatalogTable,
    file_io: &FileIO,
    storage: &StorageBackend,
) -> Result<CheckedMetadata, UdfError> {
    let table_name = catalog_identifier_string(&table.ident);
    let location = table
        .metadata_location
        .as_deref()
        .filter(|location| !location.trim().is_empty())
        .ok_or_else(|| {
            UdfError::User(format!(
                "Iceberg table '{table_name}' names no current metadata file, so its snapshot \
                 is unknown"
            ))
        })?;
    let metadata = read_iceberg_metadata_file(file_io, storage, location, &table_name).await?;
    let table_root = checked_table_root(&metadata, &table_name, || {
        UdfError::User(format!(
            "the Iceberg metadata file '{location}' of table '{table_name}' carries an EMPTY \
             table `location`; the catalog's storage location is not a valid substitute, \
             because the metadata file is the table's authority"
        ))
    })?;
    let namespace = NamespaceIdent::from_vec(table.ident.namespace.clone())
        .map_err(|error| UdfError::User(format!("invalid namespace in '{table_name}': {error}")))?;
    Ok(CheckedMetadata {
        table_ident: TableIdent::new(namespace, table.ident.name.clone()),
        metadata,
        metadata_location: Some(location.to_string()),
        table_root,
        effective_storage: storage.clone(),
        file_io: file_io.clone(),
        table_name,
    })
}

/// Every source's metadata passes these, in this order, before any storage decision. The anchor
/// is the table's own location: what vended `prefix`es match against.
fn checked_table_root(
    metadata: &TableMetadata,
    table_name: &str,
    empty_location: impl FnOnce() -> UdfError,
) -> Result<String, UdfError> {
    // Decided from schema history alone, before any manifest is read, so filtered and
    // unfiltered requests are refused identically.
    refuse_date_promotion(metadata, table_name)?;
    let location = metadata.location();
    if location.is_empty() {
        return Err(empty_location());
    }
    Ok(location.to_string())
}

/// DataFusion folds `c IS NULL` to `false` on a non-nullable field, so a declaration older than a
/// source-side relaxation to optional would drop NULL rows silently. Matched by declared field id.
fn refuse_relaxed_nullability(
    current: &iceberg::spec::Schema,
    declared: &DeclaredSchema,
) -> Result<(), UdfError> {
    let optional_now = |id| current.field_by_id(id).is_some_and(|now| !now.required);
    let stale = |field: &&LogicalField| !field.nullable && field.field_id.is_some_and(optional_now);
    let Some(field) = declared.logical_schema.iter().find(stale) else {
        return Ok(());
    };
    Err(UdfError::User(format!(
        "column '{}' of virtual table '{}' is declared non-nullable, but the current Iceberg \
         schema allows NULL in it; ALTER VIRTUAL SCHEMA ... REFRESH re-declares it",
        field.name.to_uppercase(),
        declared.table
    )))
}

/// A manifest path names its key raw, so a URL parse would decode `%3D` in Spark's
/// `bin=bm9ydGg%3D` or cut at `#` and `?`.
fn wire_paths(entry: &mut FileEntry) -> Result<(), UdfError> {
    let wire = |raw: &str| ObjectLocation::from_raw(raw).map(|location| location.to_wire());
    entry.path = wire(&entry.path)?;
    for delete in &mut entry.deletes {
        if let Some(path) = delete.object_store_path_mut() {
            *path = wire(path)?;
        }
    }
    Ok(())
}

/// Keeps the mapping's own tree shape; an entry without a `field-id` maps nothing and is skipped
/// with its children. A malformed property is a credential-free plan-time error (`serde_json`
/// reports only a position).
fn parse_name_mapping(raw: Option<&str>) -> Result<Vec<NameMappingEntry>, UdfError> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mapping: iceberg::spec::NameMapping = serde_json::from_str(raw).map_err(|e| {
        UdfError::User(format!(
            "failed to parse Iceberg '{}' table property: {e}",
            iceberg::spec::TableProperties::PROPERTY_DEFAULT_NAME_MAPPING
        ))
    })?;
    Ok(convert_mapped_fields(mapping.fields()))
}

fn convert_mapped_fields<'a>(
    fields: impl IntoIterator<Item = &'a iceberg::spec::MappedField>,
) -> Vec<NameMappingEntry> {
    fields
        .into_iter()
        .filter_map(|field| {
            Some(NameMappingEntry {
                names: field.names().to_vec(),
                field_id: field.field_id()?,
                fields: convert_mapped_fields(field.fields().iter().map(AsRef::as_ref)),
            })
        })
        .collect()
}

/// Only Parquet positional deletes and Puffin deletion vectors over Parquet data files are
/// applied; everything else must fail loud at plan time. Carries no path or secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnsupportedDeleteMechanism {
    EqualityDelete,
    OrcDataFile,
    AvroDataFile,
    OrcDeleteFile,
    AvroDeleteFile,
    NonParquetDataFile,
}

impl UnsupportedDeleteMechanism {
    fn describe(self) -> &'static str {
        match self {
            UnsupportedDeleteMechanism::EqualityDelete => "Iceberg equality deletes",
            UnsupportedDeleteMechanism::OrcDataFile => "ORC data files",
            UnsupportedDeleteMechanism::AvroDataFile => "Avro data files",
            UnsupportedDeleteMechanism::OrcDeleteFile => "ORC delete files",
            UnsupportedDeleteMechanism::AvroDeleteFile => "Avro delete files",
            UnsupportedDeleteMechanism::NonParquetDataFile => "non-Parquet data files",
        }
    }
}

fn classify_planned_file(
    content: iceberg::spec::DataContentType,
    format: iceberg::spec::DataFileFormat,
) -> Result<(), UnsupportedDeleteMechanism> {
    use UnsupportedDeleteMechanism as U;
    use iceberg::spec::DataContentType::{Data, EqualityDeletes, PositionDeletes};
    use iceberg::spec::DataFileFormat::{Avro, Orc, Parquet, Puffin};
    match content {
        Data => match format {
            Parquet => Ok(()),
            Orc => Err(U::OrcDataFile),
            Avro => Err(U::AvroDataFile),
            Puffin => Err(U::NonParquetDataFile),
        },
        PositionDeletes => match format {
            Parquet | Puffin => Ok(()),
            Orc => Err(U::OrcDeleteFile),
            Avro => Err(U::AvroDeleteFile),
        },
        EqualityDeletes => Err(U::EqualityDelete),
    }
}

/// Names only the mechanism, never a file path (which could embed a presigned credential).
fn unsupported_delete_error(mechanism: UnsupportedDeleteMechanism, table_name: &str) -> UdfError {
    let msg = format!(
        "lakehouse pushdown declined for table '{}': it uses {}, which this engine \
         cannot apply on read (only Parquet positional deletes and deletion vectors are \
         supported); \
         this is a hard error, not a native re-plan",
        table_name,
        mechanism.describe(),
    );
    UdfError::User(redact_credentials(&msg))
}

/// Refuses a recorded `date` → `timestamp`/`timestamp_ns` promotion (#355).
///
/// `iceberg` reads such bounds as 8 bytes, skipping the spec's bounds-width
/// inference, so a pre-promotion file's 4-byte bound fails manifest decoding with an
/// unhelpful error, and a second decode path `unwrap()`s. Deciding from schema history
/// alone avoids that decode and spends no object-store byte; it must run before `plan_files`
/// reads any manifest.
///
/// Any schema declaring the field id as `date` counts, at any nesting depth (manifest bounds
/// are keyed by field id). Deliberately conservative: a table whose files were all rewritten
/// after the promotion is refused too, since proving that requires reading every manifest.
fn refuse_date_promotion(
    metadata: &iceberg::spec::TableMetadata,
    table_name: &str,
) -> Result<(), UdfError> {
    use iceberg::spec::PrimitiveType;

    let current = metadata.current_schema();
    let mut fields: Vec<_> = current.field_id_to_fields().values().collect();
    fields.sort_by_key(|field| field.id);

    for field in fields {
        let Some(current_type @ (PrimitiveType::Timestamp | PrimitiveType::TimestampNs)) =
            field.field_type.as_primitive_type()
        else {
            continue;
        };
        let promoted_from_date = metadata.schemas_iter().any(|schema| {
            matches!(
                schema
                    .field_by_id(field.id)
                    .and_then(|earlier| earlier.field_type.as_primitive_type()),
                Some(PrimitiveType::Date)
            )
        });
        if !promoted_from_date {
            continue;
        }
        let column = current
            .name_by_field_id(field.id)
            .unwrap_or(field.name.as_str());
        let msg = format!(
            "lakehouse pushdown declined for table '{table_name}': column '{column}' is \
             declared Iceberg type '{current_type}' in the current schema and 'date' in an \
             earlier one, and this engine cannot read that promotion — `iceberg` \
             omits the spec's bounds-width inference for '{current_type}', so a \
             pre-promotion data file's 4-byte manifest bound fails to decode; tracked as \
             issue #355. The refusal is deliberately conservative: it fires on the recorded \
             promotion alone, even for a table whose data files have all been rewritten \
             since"
        );
        return Err(UdfError::User(redact_credentials(&msg)));
    }

    Ok(())
}

/// Plan time refuses equality deletes; that arm lets the read-time backstop refuse one that
/// slips past. `Data` maps to the same non-positional sentinel.
fn iceberg_delete_mechanism(delete: &iceberg::scan::FileScanTaskDeleteFile) -> DeleteMechanism {
    use iceberg::spec::DataContentType::{Data, EqualityDeletes, PositionDeletes};
    let path = delete.file_path().to_string();
    // A task planned from a manifest entry always carries the size, so the default never applies.
    let size = delete.file_size_in_bytes().unwrap_or_default();
    match (delete.file_type(), delete.file_format()) {
        // iceberg-rust refuses to build a deletion-vector task missing these, so the defaults
        // never apply.
        (PositionDeletes, iceberg::spec::DataFileFormat::Puffin) => {
            DeleteMechanism::IcebergPuffinDeletionVector {
                path,
                size,
                content_offset: delete.content_offset().unwrap_or_default(),
                content_size_in_bytes: delete.content_size_in_bytes().unwrap_or_default(),
                record_count: delete.record_count().unwrap_or_default(),
            }
        }
        (PositionDeletes, _) => DeleteMechanism::IcebergPositionalDelete { path, size },
        (EqualityDeletes | Data, _) => DeleteMechanism::IcebergEqualityDelete { path, size },
    }
}

async fn plan_file_tasks(
    table: iceberg::table::Table,
    table_name: &str,
    predicate: Option<iceberg::expr::Predicate>,
    manifest_concurrency: NonZeroUsize,
    secrets: &[&str],
) -> Result<Vec<iceberg::scan::FileScanTask>, UdfError> {
    let cores = crate::adapter::tuning::resolve_nr_of_cores() as usize;
    // iceberg-rust sets the manifest-file limit only together with the CPU-bound entry limit.
    let mut scan_builder = table
        .scan()
        .with_concurrency_limit(manifest_concurrency.get())
        .with_manifest_entry_concurrency_limit(cores);
    if let Some(predicate) = predicate {
        scan_builder = scan_builder.with_filter(predicate);
    }
    let scan = scan_builder.select_all().build().map_err(|e| {
        UdfError::User(format!(
            "failed to build Iceberg scan: {}",
            redact_error_text(&e.to_string(), secrets)
        ))
    })?;

    let task_stream = scan.plan_files().await.map_err(|e| {
        UdfError::User(format!(
            "failed to plan Iceberg files for '{}': {}",
            table_name,
            redact_error_text(&error_chain(&e), secrets)
        ))
    })?;

    task_stream.try_collect().await.map_err(|e| {
        UdfError::User(format!(
            "failed to collect Iceberg file tasks: {}",
            redact_error_text(&error_chain(&e), secrets)
        ))
    })
}

fn planned_file_entry(
    task: &iceberg::scan::FileScanTask,
) -> Result<FileEntry, UnsupportedDeleteMechanism> {
    classify_planned_file(
        iceberg::spec::DataContentType::Data,
        task.data_file_format(),
    )?;
    let deletes = task
        .deletes()
        .iter()
        .map(|d| {
            classify_planned_file(d.file_type(), d.file_format())?;
            Ok(iceberg_delete_mechanism(d))
        })
        .collect::<Result<_, _>>()?;
    Ok(FileEntry::with_deletes(
        task.data_file_path().to_string(),
        task.file_size_in_bytes(),
        deletes,
    ))
}

/// Iceberg Column Projection rule (1) reads the partition struct of the spec the file was written
/// with, so each file carries that spec's `identity` values for top-level logical fields, keyed by
/// logical name; a null stays an explicit absent value. Every other transform loses the source value.
fn identity_partition_values(
    task: &iceberg::scan::FileScanTask,
    logical_fields: &[LogicalField],
    table_name: &str,
) -> Result<BTreeMap<String, Option<String>>, UdfError> {
    let (Some(spec), Some(partition)) = (task.partition_spec(), task.partition()) else {
        return Ok(BTreeMap::new());
    };
    spec.fields()
        .iter()
        .zip(partition.iter())
        .filter(|(field, _)| field.transform == iceberg::spec::Transform::Identity)
        .filter_map(|(field, value)| {
            let logical = logical_fields
                .iter()
                .find(|logical| logical.field_id == Some(field.source_id))?;
            let source_type = task
                .schema()
                .field_by_id(field.source_id)?
                .field_type
                .as_primitive_type()?;
            let rendered = value
                .map(|value| match value {
                    iceberg::spec::Literal::Primitive(value) => {
                        render_at_declared_type(value, source_type, &logical.arrow_type)
                    }
                    _ => Err("the partition struct holds a non-primitive value".to_string()),
                })
                .transpose()
                .map_err(|cause| {
                    // Dropping the value would read the file's column, or NULL, in its place.
                    UdfError::User(redact_credentials(&format!(
                        "lakehouse pushdown declined for table '{table_name}': the identity \
                         partition value of column '{}' cannot be read at the column's declared \
                         type ({cause})",
                        logical.name
                    )))
                });
            Some(rendered.map(|rendered| (logical.name.clone(), rendered)))
        })
        .collect()
}

/// Iceberg "Parquet": a reader ignores a stored field while its current type is `unknown`, so a
/// NULL constant wins over any data file a non-compliant writer gave that field id.
fn unknown_column_constants<'a>(
    metadata: &'a iceberg::spec::TableMetadata,
    logical_fields: &'a [LogicalField],
) -> impl Iterator<Item = (String, Option<String>)> + 'a {
    let current = metadata.current_schema();
    logical_fields
        .iter()
        .filter(move |logical| {
            logical
                .field_id
                .and_then(|id| current.field_by_id(id))
                .is_some_and(|field| {
                    *field.field_type
                        == iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Unknown)
                })
        })
        .map(|logical| (logical.name.clone(), None))
}

/// A string cannot hold arbitrary bytes, so a binary value travels as the lowercase hex that
/// `scan::hex_scalar` decodes.
fn binary_hex(
    value: &iceberg::spec::PrimitiveLiteral,
    source_type: &iceberg::spec::PrimitiveType,
) -> Option<Result<String, String>> {
    use iceberg::spec::{PrimitiveLiteral as L, PrimitiveType as T};
    match (value, source_type) {
        (L::Binary(bytes), T::Fixed(len)) if u64::try_from(bytes.len()).ok() != Some(*len) => {
            Some(Err(format!(
                "a fixed({len}) value must hold {len} bytes, not {}",
                bytes.len()
            )))
        }
        (L::Binary(bytes), T::Binary | T::Fixed(_)) => Some(Ok(hex::encode(bytes))),
        // iceberg-rust holds a uuid as the big-endian `u128` of its 16 bytes.
        (L::UInt128(uuid), T::Uuid) => Some(Ok(hex::encode(uuid.to_be_bytes()))),
        _ => None,
    }
}

/// Casts as the scan's expression adapter casts a file column of another type than the declared
/// one, so a reconstructed value reads exactly as a stored one. The result is the string the scan
/// parses back at the declared type. The cause names no subject, so each caller states whose value
/// it is.
fn render_at_declared_type(
    value: &iceberg::spec::PrimitiveLiteral,
    source_type: &iceberg::spec::PrimitiveType,
    arrow_type_tag: &str,
) -> Result<String, String> {
    if let Some(hex) = binary_hex(value, source_type) {
        return hex;
    }
    let file_value = file_column_value(value, source_type)
        .ok_or_else(|| format!("a {source_type} column cannot hold the value {value:?}"))?;
    let declared = crate::types::mapping::arrow_type_from_tag(arrow_type_tag);
    let read = ColumnarValue::Array(file_value)
        .cast_to(&declared, None)
        .and_then(|read| read.into_array(1))
        .map_err(|e| e.to_string())?;
    arrow::util::display::array_value_to_string(&read, 0).map_err(|e| e.to_string())
}

/// What a Parquet column of the file's own Iceberg type reads as. The literal's variant is that
/// type, because a manifest decodes its partition structs with the schema it was written under, so
/// an `int` value of a column promoted to `long` stays an `Int`.
fn file_column_value(
    value: &iceberg::spec::PrimitiveLiteral,
    source_type: &iceberg::spec::PrimitiveType,
) -> Option<ArrayRef> {
    use arrow::array::{
        BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int32Array,
        Int64Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        TimestampNanosecondArray,
    };
    use iceberg::spec::{PrimitiveLiteral as L, PrimitiveType as T};
    // The zone the Parquet reader gives a column whose timestamp `isAdjustedToUTC`.
    const ADJUSTED_TO_UTC: &str = "UTC";

    let array: ArrayRef = match (value, source_type) {
        (L::Boolean(v), T::Boolean) => Arc::new(BooleanArray::from(vec![*v])),
        (L::Int(v), T::Int | T::Long) => Arc::new(Int32Array::from(vec![*v])),
        (L::Int(v), T::Date) => Arc::new(Date32Array::from(vec![*v])),
        (L::Long(v), T::Long) => Arc::new(Int64Array::from(vec![*v])),
        (L::Long(v), T::Time) => Arc::new(Time64MicrosecondArray::from(vec![*v])),
        (L::Long(v), T::Timestamp) => Arc::new(TimestampMicrosecondArray::from(vec![*v])),
        (L::Long(v), T::Timestamptz) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*v]).with_timezone(ADJUSTED_TO_UTC))
        }
        (L::Long(v), T::TimestampNs) => Arc::new(TimestampNanosecondArray::from(vec![*v])),
        (L::Long(v), T::TimestamptzNs) => {
            Arc::new(TimestampNanosecondArray::from(vec![*v]).with_timezone(ADJUSTED_TO_UTC))
        }
        (L::Float(v), T::Float | T::Double) => Arc::new(Float32Array::from(vec![v.0])),
        (L::Double(v), T::Double) => Arc::new(Float64Array::from(vec![v.0])),
        (L::Int128(v), T::Decimal { precision, scale }) => Arc::new(
            Decimal128Array::from(vec![*v])
                .with_precision_and_scale(
                    u8::try_from(*precision).ok()?,
                    i8::try_from(*scale).ok()?,
                )
                .ok()?,
        ),
        (L::String(v), T::String) => Arc::new(StringArray::from(vec![v.as_str()])),
        _ => return None,
    };
    Some(array)
}

fn first_refused_member(field_type: &iceberg::spec::Type, path: &str) -> Option<(String, String)> {
    use iceberg::spec::Type;

    match field_type {
        Type::Primitive(primitive) => {
            refused_primitive_cause(primitive).map(|cause| (path.to_string(), cause))
        }
        Type::Variant(_) => Some((path.to_string(), variant_cause())),
        Type::Struct(members) => members.fields().iter().find_map(|member| {
            first_refused_member(&member.field_type, &format!("{path}.{}", member.name))
        }),
        Type::List(list) => {
            first_refused_member(&list.element_field.field_type, &format!("{path}.element"))
        }
        Type::Map(map) => first_refused_member(&map.key_field.field_type, &format!("{path}.key"))
            .or_else(|| {
                first_refused_member(&map.value_field.field_type, &format!("{path}.value"))
            }),
    }
}

/// Exhaustive, so a new Iceberg primitive must be classified before the build passes.
fn refused_primitive_cause(primitive: &iceberg::spec::PrimitiveType) -> Option<String> {
    use iceberg::spec::PrimitiveType::*;

    match primitive {
        Geometry(_) => Some(unread_type_cause("geometry")),
        Geography(_) => Some(unread_type_cause("geography")),
        Unknown => Some(
            "has type 'unknown', which holds only nulls and has no Exasol column type".to_string(),
        ),
        Boolean
        | Int
        | Long
        | Float
        | Double
        | Decimal { .. }
        | Date
        | Time
        | Timestamp
        | Timestamptz
        | TimestampNs
        | TimestamptzNs
        | String
        | Binary
        | Fixed(_)
        | Uuid => None,
    }
}

/// A top-level `unknown` column is never stored in a data file, so the absent-field fill reads it
/// as NULL. Only its nested form is refused.
fn first_refused_column_type(
    field_type: &iceberg::spec::Type,
    name: &str,
) -> Option<(String, String)> {
    use iceberg::spec::{PrimitiveType, Type};

    match field_type {
        Type::Primitive(PrimitiveType::Unknown) => None,
        other => first_refused_member(other, name),
    }
}

/// The Iceberg arm of [`super::declare_columns`]. Refuses every `geometry`, `geography`, and
/// `variant` column at any depth, and an `unknown` member of a nested column.
pub(super) fn declaration(field: &iceberg::spec::NestedField) -> ColumnDeclaration {
    let refused = first_refused_column_type(&field.field_type, &field.name).map(|(path, cause)| {
        let member_path = (path != field.name).then_some(path.as_str());
        column_refusal("Iceberg", &field.name, member_path, &cause)
    });
    let arrow_type = crate::types::mapping::arrow_type_to_tag(
        &crate::types::mapping::iceberg_type_to_arrow(&field.field_type),
    );
    // A dropped default would read NULL, or the required-absent error, for every older file.
    let initial_default = encode_initial_default(field, &arrow_type);
    let refused = refused.or_else(|| {
        initial_default.as_ref().err().map(|cause| {
            column_refusal(
                "Iceberg",
                &field.name,
                None,
                &format!(
                    "has an initial-default that cannot be read at its declared type ({cause})"
                ),
            )
        })
    });
    ColumnDeclaration {
        source_type: LogicalField {
            field_id: Some(field.id),
            name: field.name.clone(),
            arrow_type,
            nullable: !field.required,
            initial_default: initial_default.ok().flatten(),
            nested: derive_nested_members(&field.field_type),
            physical_name: None,
            constant: None,
        },
        partition: None,
        refused,
    }
}

fn derive_nested_members(ty: &iceberg::spec::Type) -> Option<NestedMembers> {
    use iceberg::spec::Type;

    match ty {
        // A variant is refused at declaration, so it never reaches the nested renderer.
        Type::Primitive(_) | Type::Variant(_) => None,
        Type::Struct(s) => Some(NestedMembers::Struct {
            fields: s
                .fields()
                .iter()
                .map(|f| NestedField {
                    field_id: Some(f.id),
                    name: f.name.clone(),
                    physical_name: None,
                    nested: derive_nested_members(&f.field_type),
                })
                .collect(),
        }),
        // List elements and map key/value are positional: the pseudo-field's Iceberg id is never
        // carried across.
        Type::List(l) => Some(NestedMembers::List {
            element: derive_nested_members(&l.element_field.field_type).map(Box::new),
        }),
        Type::Map(m) => Some(NestedMembers::Map {
            key: derive_nested_members(&m.key_field.field_type).map(Box::new),
            value: derive_nested_members(&m.value_field.field_type).map(Box::new),
        }),
    }
}

/// Reads `initial_default` only (`write_default` governs writes). A primitive whose Arrow tag holds
/// it natively carries the raw value: the integer, days, ticks, or `i128` decimal mantissa. Every
/// other primitive carries the text or hex a stored value of the column reads as, so the scan needs
/// no second parse.
fn encode_initial_default(
    field: &iceberg::spec::NestedField,
    arrow_type_tag: &str,
) -> Result<Option<String>, String> {
    use iceberg::spec::{PrimitiveLiteral, PrimitiveType};

    let Some(primitive) = field.field_type.as_primitive_type() else {
        return Ok(None);
    };
    let Some(literal) = field
        .initial_default
        .as_ref()
        .and_then(|default| default.as_primitive_literal())
    else {
        return Ok(None);
    };

    let encoded = match (primitive, &literal) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => v.to_string(),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => v.to_string(),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => v.to_string(),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => v.0.to_string(),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => v.0.to_string(),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => v.clone(),
        (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => days.to_string(),
        (
            PrimitiveType::Timestamp
            | PrimitiveType::TimestampNs
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestamptzNs,
            PrimitiveLiteral::Long(v),
        ) => v.to_string(),
        (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(v))
            if crate::types::mapping::iceberg_decimal(*precision, *scale).is_some() =>
        {
            v.to_string()
        }
        _ => render_at_declared_type(&literal, primitive, arrow_type_tag)?,
    };
    Ok(Some(encoded))
}
