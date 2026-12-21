//! Single source of truth for a prefix's Parquet file list, partition columns, and folded schema,
//! so table enumeration and query planning can't disagree about a table's columns.
use crate::scan::parquet_reader::SizedParquetReader;
use crate::types::widening::widen;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, Utc};
use datafusion::datasource::physical_plan::parquet::Int96Coercer;
use exasol_udf_sdk::error::UdfError;
use futures::{StreamExt, TryStreamExt, stream};
use lakehouse_catalog::HIVE_DEFAULT_PARTITION;
use lakehouse_catalog::error_chain;
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use parquet::schema::types::ColumnDescriptor;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Which files' footers are folded and whose paths declare the partition keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeMode {
    /// Every listed file's footer; a column at several types resolves to the widest reachable one.
    FoldEveryFile,
    /// Only the first listed file's footer; the rest are listed and scanned but never read.
    SampleOneFile,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectoryOptions {
    pub merge_mode: MergeMode,
    pub hive_partitioning: bool,
}

/// Decides whether to keep a file, given its filled partition values; runs before any footer read.
pub type PartitionKeepPredicate = dyn Fn(&BTreeMap<String, Option<String>>) -> bool + Send + Sync;

/// Which listed objects below the prefix are data files. Internal, so no virtual-schema property
/// can set it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilePattern {
    /// Direct storage and Unity Parquet read Spark- and Hive-written `.parquet` trees.
    ParquetAtAnyDepth,
    /// A Glue partition location's data files: Trino writes extensionless ones, and a nested
    /// partition location must not be read twice.
    AnyDirectChild,
    /// A Lakekeeper file table's files: any name at any depth, zero-length ones included.
    AnyFileAtAnyDepth,
}

/// An object the plain listing step keeps as a data file.
pub struct ListedFile {
    pub path: StorePath,
    /// Carried from the listing response, so no consumer issues an object-store HEAD for it.
    pub size: u64,
    /// Carried from the listing response, like `size`.
    pub last_modified: DateTime<Utc>,
    /// Every `key=value` directory segment below the listed prefix, in path order.
    partition_segments: Vec<(String, Option<String>)>,
}

impl ListedFile {
    pub fn with_partition_values(
        self,
        partition_values: BTreeMap<String, Option<String>>,
    ) -> ParquetFile {
        ParquetFile {
            path: self.path,
            size: self.size,
            partition_values,
        }
    }
}

pub struct ParquetFile {
    pub path: StorePath,
    /// Carried from the listing response, so no consumer issues an object-store HEAD for it.
    pub size: u64,
    /// Every declared partition key; `None` where this file's path lacks the segment or its value
    /// is empty/`__HIVE_DEFAULT_PARTITION__`.
    pub partition_values: BTreeMap<String, Option<String>>,
}

pub struct ParquetDirectory {
    pub files: Vec<ParquetFile>,
    /// Every column NULLABLE, named and ordered exactly as the files declare them, followed by the
    /// partition columns.
    pub schema: SchemaRef,
    /// The declared partition-key names, in the order appended to `schema`.
    pub partition_columns: Vec<String>,
    /// In `schema` order; the listing still declares these columns, only a read refuses them.
    pub refused_leaves: Vec<RefusedLeaf>,
}

/// Read from the footer's annotations, not the folded Arrow type: `parquet` folds an unannotated
/// `BYTE_ARRAY`, a geospatial one, and an `ENUM` one alike to `Binary`
/// (`vs-adapter/binary-column-rendering`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedLeaf {
    pub column: String,
    /// The member's Parquet column path, `None` when the column's own leaf is refused.
    pub member_path: Option<String>,
    /// In the file's own terms: `geometry`, `geography`, or `enum`.
    pub declared: String,
    /// An `ENUM` leaf below the top level or under a repeated one, which only a top-level
    /// cast reads as text.
    pub nested_enum: bool,
}

/// A prefix holding no data file returns an empty file list and schema; whether that counts as a
/// table is the caller's decision. Only CREATE, REFRESH, and SET call it: a pushdown plans from the
/// column notes they record and lists through [`list_parquet_files`].
pub async fn resolve_parquet_directory(
    store: &Arc<dyn ObjectStore>,
    prefix: &StorePath,
    options: DirectoryOptions,
    footer_concurrency: NonZeroUsize,
) -> Result<ParquetDirectory, UdfError> {
    let raw_files = list_data_files(store, prefix, options.hive_partitioning).await?;
    let sampled = &raw_files[..raw_files.len().min(1)];
    let sources: Vec<&ListedFile> = match options.merge_mode {
        MergeMode::FoldEveryFile => raw_files.iter().collect(),
        MergeMode::SampleOneFile => sampled.iter().collect(),
    };
    let declared_keys = declared_partition_keys(sources.iter().copied());
    // Even under SampleOneFile, a stored column named like a key any listed file carries is
    // dropped for the key.
    let key_columns = uppercase_index(raw_files.iter().flat_map(segment_keys));
    let partition_values = fill_partition_values(&raw_files, &declared_keys)?;

    // Folding in listing order as footers arrive bounds how many parsed footers are alive.
    // Index items, because a reference item trips rustc's higher-ranked `Send` check.
    let mut footers = stream::iter(0..sources.len())
        .map(|i| read_footer(Arc::clone(store), sources[i].path.clone(), sources[i].size))
        .buffered(footer_concurrency.get())
        .zip(stream::iter(&sources));
    let mut fold = SchemaFold::new(&key_columns);
    while let Some((footer, source)) = footers.next().await {
        fold.add(source, &footer?)?;
    }
    let (folded_fields, refused_leaves) = fold.finish();
    let files = raw_files
        .iter()
        .zip(partition_values)
        .map(|(raw, partition_values)| ParquetFile {
            path: raw.path.clone(),
            size: raw.size,
            partition_values,
        })
        .collect();
    Ok(ParquetDirectory {
        files,
        schema: schema_with_partition_columns(folded_fields, &declared_keys),
        partition_columns: declared_keys,
        refused_leaves,
    })
}

/// [`resolve_parquet_directory`]'s file selection for a caller declaring its own schema and
/// partition columns, with no footer read. The listing declares no partition column and keeps
/// every file, so one listing serves every reference to the table, each with its own filter.
pub struct ParquetListing {
    files: Vec<ListedFile>,
}

impl ParquetListing {
    /// Lists every data file below `prefix` once, with no partition column declared and no footer
    /// read.
    pub async fn list(store: &Arc<dyn ObjectStore>, prefix: &StorePath) -> Result<Self, UdfError> {
        Ok(Self {
            files: list_data_files(store, prefix, true).await?,
        })
    }

    /// The listed files whose `partition_columns` values `keep` admits. `keep` runs only after
    /// every file's spellings passed the check, so a predicate never hides a conflict.
    pub fn kept_files(
        &self,
        partition_columns: &[String],
        keep: &PartitionKeepPredicate,
    ) -> Result<Vec<ParquetFile>, UdfError> {
        let partition_values = fill_partition_values(&self.files, partition_columns)?;
        Ok(self
            .files
            .iter()
            .zip(partition_values)
            .filter(|(_, values)| keep(values))
            .map(|(listed, partition_values)| ParquetFile {
                path: listed.path.clone(),
                size: listed.size,
                partition_values,
            })
            .collect())
    }
}

fn segment_keys(raw: &ListedFile) -> impl Iterator<Item = &str> {
    raw.partition_segments.iter().map(|(key, _)| key.as_str())
}

async fn list_data_files(
    store: &Arc<dyn ObjectStore>,
    prefix: &StorePath,
    hive_partitioning: bool,
) -> Result<Vec<ListedFile>, UdfError> {
    let mut files = list_location_files(store, prefix, FilePattern::ParquetAtAnyDepth).await?;
    if !hive_partitioning {
        for file in &mut files {
            file.partition_segments.clear();
        }
    }
    Ok(files)
}

/// Sorted by path. A segment below the prefix starting with `_` or `.`, or a zero-byte object (a
/// Hadoop `_$folder$` marker), is never a data file.
pub async fn list_location_files(
    store: &Arc<dyn ObjectStore>,
    prefix: &StorePath,
    pattern: FilePattern,
) -> Result<Vec<ListedFile>, UdfError> {
    // A delimiter listing fetches no object below a subdirectory.
    let listed: Vec<object_store::ObjectMeta> = match pattern {
        FilePattern::ParquetAtAnyDepth | FilePattern::AnyFileAtAnyDepth => {
            store.list(Some(prefix)).try_collect().await
        }
        FilePattern::AnyDirectChild => store
            .list_with_delimiter(Some(prefix))
            .await
            .map(|listing| listing.objects),
    }
    .map_err(|e| UdfError::User(format!("failed to list '{prefix}': {}", error_chain(&e))))?;

    let keeps_empty = pattern == FilePattern::AnyFileAtAnyDepth;
    let mut files: Vec<ListedFile> = listed
        .into_iter()
        .filter(|meta| keeps_empty || meta.size > 0)
        .filter_map(|meta| {
            let mut segments = data_file_segments(&meta.location, prefix)?;
            let name = segments.pop()?;
            let is_data_file = match pattern {
                FilePattern::ParquetAtAnyDepth => name.ends_with(".parquet"),
                // The delimiter listing returns direct children only.
                FilePattern::AnyDirectChild | FilePattern::AnyFileAtAnyDepth => true,
            };
            is_data_file.then(|| ListedFile {
                path: meta.location,
                size: meta.size,
                last_modified: meta.last_modified,
                partition_segments: parse_partition_segments(&segments),
            })
        })
        .collect();

    // Listing order isn't a contract; sort so SampleOneFile picks the same footer every time.
    files.sort_by(|left, right| left.path.as_ref().cmp(right.path.as_ref()));
    if keeps_empty {
        files = without_directory_markers(store, files).await?;
    }
    Ok(files)
}

/// An S3 key `dir/` lists as the zero-length object `dir`, because the parsed location drops the
/// trailing `/`. One that holds files is the directory of another listed file; for any other
/// zero-length object, a delimiter listing of `<key>/` returns the marker itself and never a file.
async fn without_directory_markers(
    store: &Arc<dyn ObjectStore>,
    files: Vec<ListedFile>,
) -> Result<Vec<ListedFile>, UdfError> {
    let directories: HashSet<StorePath> = files
        .iter()
        .flat_map(|file| {
            let parts: Vec<_> = file.path.parts().collect();
            (1..parts.len()).map(move |depth| StorePath::from_iter(parts[..depth].iter().cloned()))
        })
        .collect();
    let mut kept = Vec::with_capacity(files.len());
    for file in files {
        if file.size == 0 {
            if directories.contains(&file.path) {
                continue;
            }
            let below = store
                .list_with_delimiter(Some(&file.path))
                .await
                .map_err(|e| {
                    UdfError::User(format!(
                        "failed to list '{}/': {}",
                        file.path,
                        error_chain(&e)
                    ))
                })?;
            if below.objects.iter().any(|meta| meta.location == file.path) {
                continue;
            }
        }
        kept.push(file);
    }
    Ok(kept)
}

fn data_file_segments(location: &StorePath, prefix: &StorePath) -> Option<Vec<String>> {
    let segments: Vec<String> = location
        .prefix_match(prefix)?
        .map(|part| part.as_ref().to_string())
        .collect();
    if segments.is_empty()
        || segments
            .iter()
            .any(|segment| segment.starts_with('_') || segment.starts_with('.'))
    {
        return None;
    }
    Some(segments)
}

/// Every `key=value` segment in path order, repeats included; the fill step picks the deepest.
fn parse_partition_segments(directories: &[String]) -> Vec<(String, Option<String>)> {
    directories
        .iter()
        .filter_map(|segment| segment.split_once('='))
        .filter(|(key, _)| !key.is_empty())
        .map(|(key, value)| (key.to_string(), decode_partition_value(value)))
        .collect()
}

fn decode_partition_value(raw: &str) -> Option<String> {
    let decoded = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map(|value| value.into_owned())
        .unwrap_or_else(|_| raw.to_string());
    if decoded.is_empty() || decoded == HIVE_DEFAULT_PARTITION {
        None
    } else {
        Some(decoded)
    }
}

/// The distinct keys `scope`'s paths carry under the uppercase fold, in first-seen order and the
/// first spelling's case.
fn declared_partition_keys<'a>(scope: impl Iterator<Item = &'a ListedFile>) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    scope
        .flat_map(segment_keys)
        .filter(|key| seen.insert(key.to_uppercase()))
        .map(str::to_string)
        .collect()
}

fn uppercase_index<'a>(keys: impl Iterator<Item = &'a str>) -> HashMap<String, &'a str> {
    let mut seen_spellings: HashSet<&str> = HashSet::new();
    let mut index: HashMap<String, &str> = HashMap::new();
    for key in keys {
        if seen_spellings.insert(key) {
            index.entry(key.to_uppercase()).or_insert(key);
        }
    }
    index
}

/// Keys match their declared column under the uppercase fold, the deepest segment wins, and values
/// stay verbatim. The spelling check runs first, so no file-keep predicate can hide a conflict.
fn fill_partition_values(
    files: &[ListedFile],
    declared: &[String],
) -> Result<Vec<BTreeMap<String, Option<String>>>, UdfError> {
    let folded: Vec<String> = declared.iter().map(|key| key.to_uppercase()).collect();
    ensure_one_spelling_per_declared_key(files, &folded)?;
    Ok(files
        .iter()
        .map(|file| {
            declared
                .iter()
                .zip(&folded)
                .map(|(key, folded)| {
                    let value = file
                        .partition_segments
                        .iter()
                        .rfind(|(candidate, _)| candidate.to_uppercase() == *folded)
                        .and_then(|(_, value)| value.clone());
                    (key.clone(), value)
                })
                .collect()
        })
        .collect())
}

fn ensure_one_spelling_per_declared_key(
    files: &[ListedFile],
    folded_declared: &[String],
) -> Result<(), UdfError> {
    let mut first_seen: HashMap<String, (&str, &StorePath)> = HashMap::new();
    for file in files {
        for key in segment_keys(file) {
            let folded = key.to_uppercase();
            if !folded_declared.contains(&folded) {
                continue;
            }
            let &mut (first, first_path) = first_seen.entry(folded).or_insert((key, &file.path));
            if first != key {
                return Err(UdfError::User(format!(
                    "partition key '{first}' (in '{first_path}') and '{key}' (in '{}') are two \
                     spellings of one partition column. Neither directory spelling is preferred \
                     over the other: rename the directories so every file spells the key alike.",
                    file.path
                )));
            }
        }
    }
    Ok(())
}

fn missing_segment_error(column: &str, key: &str, path: &StorePath) -> UdfError {
    UdfError::User(format!(
        "Parquet column '{column}' in '{path}' collides with the partition key '{key}=' once \
         uppercased, but this file's own path carries no '{key}=' segment — it has neither a \
         directory value nor permission to fall back to its own stored value. Add the '{key}=' \
         segment to this file's path or rename the column."
    ))
}

/// Most footers fit, so one GET reads them; a larger one costs a second GET for the rest.
const FOOTER_SIZE_HINT: usize = 64 * 1024;

async fn read_footer(
    store: Arc<dyn ObjectStore>,
    path: StorePath,
    size: u64,
) -> Result<ArrowReaderMetadata, UdfError> {
    let footer_error = |e| {
        UdfError::User(format!(
            "failed to read the Parquet footer of '{path}': {e}"
        ))
    };
    let mut reader =
        SizedParquetReader::new(store, path.clone(), size).with_footer_size_hint(FOOTER_SIZE_HINT);
    let metadata = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::new())
        .await
        .map_err(footer_error)?;
    // Mirrors the scan's `int96_coerced_parquet_format`, so an INT96 column is declared at the
    // unit the scan emits, not at the nanosecond unit far-future INT96 values overflow.
    let coerced = Int96Coercer::new(
        metadata.parquet_schema(),
        metadata.schema(),
        &TimeUnit::Microsecond,
    )
    .with_timezone(Some("UTC".into()))
    .coerce();
    match coerced {
        None => Ok(metadata),
        Some(schema) => ArrowReaderMetadata::try_new(
            Arc::clone(metadata.metadata()),
            ArrowReaderOptions::new().with_schema(Arc::new(schema)),
        )
        .map_err(footer_error),
    }
}

/// One column of the folded schema, with the file that contributed its current type so a later
/// conflict can name both sides.
struct FoldedColumn {
    name: String,
    data_type: DataType,
    source: StorePath,
}

/// A stored column named like a partition key (`key_columns`, keyed uppercase) is dropped in favor
/// of the key; a read file that stores the column but lacks the key's segment is an error.
struct SchemaFold<'a> {
    key_columns: &'a HashMap<String, &'a str>,
    columns: Vec<FoldedColumn>,
    by_uppercase: HashMap<String, usize>,
    /// The first listed file's leaf names a column's type.
    first_refused_leaf: HashMap<String, RefusedLeaf>,
    /// Top-level `ENUM` columns, which fold to `Binary` but hold text.
    enum_columns: HashSet<String>,
}

impl<'a> SchemaFold<'a> {
    fn new(key_columns: &'a HashMap<String, &'a str>) -> Self {
        Self {
            key_columns,
            columns: Vec::new(),
            by_uppercase: HashMap::new(),
            first_refused_leaf: HashMap::new(),
            enum_columns: HashSet::new(),
        }
    }

    fn add(&mut self, source: &ListedFile, metadata: &ArrowReaderMetadata) -> Result<(), UdfError> {
        let path = &source.path;
        for field in metadata.schema().fields() {
            let folded = field.name().to_uppercase();
            if let Some(key) = self.key_columns.get(&folded) {
                if !segment_keys(source).any(|own| own.to_uppercase() == folded) {
                    return Err(missing_segment_error(field.name(), key, path));
                }
                continue;
            }
            match self.by_uppercase.get(&folded).copied() {
                Some(index) if self.columns[index].name == *field.name() => {
                    let column = &mut self.columns[index];
                    let Some(wider) = widen(&column.data_type, field.data_type()) else {
                        return Err(unfoldable_pair(column, field, path));
                    };
                    if wider != column.data_type {
                        column.data_type = wider;
                        column.source = path.clone();
                    }
                }
                Some(index) => return Err(colliding_names(&self.columns[index], field, path)),
                None => {
                    self.by_uppercase.insert(folded, self.columns.len());
                    self.columns.push(FoldedColumn {
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        source: path.clone(),
                    });
                }
            }
        }

        for leaf in metadata.metadata().file_metadata().schema_descr().columns() {
            let parts = leaf.path().parts();
            let is_top_level_scalar = parts.len() == 1 && leaf.max_rep_level() == 0;
            let (declared, nested_enum) = match classify_leaf(leaf) {
                LeafKind::Readable => continue,
                LeafKind::Enum if is_top_level_scalar => {
                    self.enum_columns.insert(parts[0].clone());
                    continue;
                }
                LeafKind::Enum => ("enum".to_string(), true),
                LeafKind::Refused(declared) => (declared.to_string(), false),
            };
            self.first_refused_leaf
                .entry(parts[0].clone())
                .or_insert_with(|| RefusedLeaf {
                    column: parts[0].clone(),
                    member_path: (parts.len() > 1).then(|| leaf.path().string()),
                    declared,
                    nested_enum,
                });
        }
        Ok(())
    }

    /// Only folded columns are refused, so a stored column dropped for a partition key never is.
    /// Every folded column is nullable, because a file that lacks it reads NULL for its rows.
    fn finish(mut self) -> (Vec<Field>, Vec<RefusedLeaf>) {
        let refused_leaves = self
            .columns
            .iter()
            .filter_map(|column| self.first_refused_leaf.remove(&column.name))
            .collect();
        let fields = self
            .columns
            .into_iter()
            .map(|column| {
                let data_type = match column.data_type {
                    DataType::Binary if self.enum_columns.contains(&column.name) => DataType::Utf8,
                    data_type => data_type,
                };
                Field::new(column.name, data_type, true)
            })
            .collect();
        (fields, refused_leaves)
    }
}

enum LeafKind {
    Readable,
    /// Text per Parquet LogicalTypes § ENUM, but folded to Arrow `Binary`, so only the top-level
    /// cast reads it as text; the JSON renderer would print a member's bytes as hexadecimal.
    Enum,
    Refused(&'static str),
}

/// Mirrors `parquet`'s `from_byte_array`: the logical type decides, and the converted type only
/// when a file carries no logical type. Every other byte leaf renders as hex.
fn classify_leaf(leaf: &ColumnDescriptor) -> LeafKind {
    match (
        leaf.physical_type(),
        leaf.logical_type_ref(),
        leaf.converted_type(),
    ) {
        (PhysicalType::BYTE_ARRAY, Some(LogicalType::Enum), _)
        | (PhysicalType::BYTE_ARRAY, None, ConvertedType::ENUM) => LeafKind::Enum,
        (PhysicalType::BYTE_ARRAY, Some(LogicalType::Geometry { .. }), _) => {
            LeafKind::Refused("geometry")
        }
        (PhysicalType::BYTE_ARRAY, Some(LogicalType::Geography { .. }), _) => {
            LeafKind::Refused("geography")
        }
        _ => LeafKind::Readable,
    }
}

fn schema_with_partition_columns(mut fields: Vec<Field>, declared_keys: &[String]) -> SchemaRef {
    fields.extend(
        declared_keys
            .iter()
            .map(|key| Field::new(key.clone(), DataType::Utf8, true)),
    );
    Arc::new(Schema::new(fields))
}

fn unfoldable_pair(column: &FoldedColumn, field: &Field, path: &StorePath) -> UdfError {
    UdfError::User(format!(
        "Parquet column '{}' is declared as {:?} in '{}' and as {:?} in '{}', and no supported \
         type relaxation widens either to the other. Exclude the offending file or rewrite it at \
         one type: declaring the column as a string, dropping it, or taking one file's type would \
         each answer a correctness question by guessing.",
        column.name,
        column.data_type,
        column.source,
        field.data_type(),
        path,
    ))
}

fn colliding_names(column: &FoldedColumn, field: &Field, path: &StorePath) -> UdfError {
    UdfError::User(format!(
        "Parquet columns '{}' in '{}' and '{}' in '{}' are the same name once uppercased, so the \
         declaration would advertise a duplicate column. Rename one of them.",
        column.name,
        column.source,
        field.name(),
        path,
    ))
}

#[cfg(test)]
#[path = "parquet_directory_tests.rs"]
mod tests;
