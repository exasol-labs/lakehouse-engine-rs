//! Refuses a Delta table whose reader features this engine does not implement, before any log
//! replay.

use delta_kernel::table_features::TableFeature;
use exasol_udf_sdk::error::UdfError;

// A kernel that reads a newer reader version needs this gate reviewed first.
const _: () = assert!(delta_kernel::table_features::MAX_VALID_READER_VERSION == 3);

/// The kernel already refuses an out-of-range reader version and a version-3 protocol without
/// `readerFeatures` at snapshot load, so only the feature list is left to check.
pub(crate) fn ensure_readable(features: &[TableFeature]) -> Result<(), UdfError> {
    let mut refused: Vec<String> = features
        .iter()
        .filter(|f| !is_allow_listed(f))
        .map(|f| f.to_string())
        .collect();
    if refused.is_empty() {
        return Ok(());
    }
    refused.sort();
    Err(UdfError::User(format!(
        "Delta table declares reader feature(s) this engine does not implement: {}",
        refused.join(", ")
    )))
}

fn is_allow_listed(feature: &TableFeature) -> bool {
    matches!(
        feature,
        TableFeature::CatalogManaged
            | TableFeature::CatalogOwnedPreview
            | TableFeature::ColumnMapping
            | TableFeature::DeletionVectors
            | TableFeature::TimestampWithoutTimezone
            | TableFeature::TypeWidening
            | TableFeature::TypeWideningPreview
            | TableFeature::V2Checkpoint
            | TableFeature::VacuumProtocolCheck
            // The column type gate refuses each `variant` column, so the other columns read.
            | TableFeature::VariantType
            | TableFeature::VariantTypePreview
            | TableFeature::VariantShredding
            | TableFeature::VariantShreddingPreview
    )
}

#[cfg(test)]
#[path = "delta_protocol_tests.rs"]
mod tests;
