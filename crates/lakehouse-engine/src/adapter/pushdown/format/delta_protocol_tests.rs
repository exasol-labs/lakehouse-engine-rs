use delta_kernel::table_features::TableFeature;

use super::*;
use crate::adapter::pushdown::test_support::user_message;

/// Scenario: A reader feature outside the allow-list fails the query
#[test]
fn a_reader_feature_outside_the_allow_list_is_refused_with_no_per_feature_special_case() {
    let features = [TableFeature::GeospatialType];

    let err = ensure_readable(&features).expect_err("geospatial is not on the allow-list");

    let message = user_message(err);
    assert!(
        message.contains("geospatial"),
        "refusal must name the feature by its protocol spelling, got: {message}"
    );
    assert!(
        !message.contains("issue"),
        "refusal must carry no per-feature special-case citation, got: {message}"
    );
}

/// Scenario: A reader feature outside the allow-list fails the query
#[test]
fn refusing_multiple_features_names_all_of_them_sorted_in_one_error() {
    let features = [
        TableFeature::GeospatialType,
        TableFeature::DomainMetadata,
        TableFeature::AdaptiveMetadataPreview,
    ];

    let err = ensure_readable(&features).expect_err("none of these are allow-listed");

    let message = user_message(err);
    let domain_metadata_pos = message
        .find("domainMetadata")
        .expect("message must name domainMetadata");
    let adaptive_metadata_pos = message
        .find("adaptiveMetadata-preview")
        .expect("message must name adaptiveMetadata-preview");
    let geospatial_pos = message
        .find("geospatial")
        .expect("message must name geospatial");
    assert!(
        adaptive_metadata_pos < domain_metadata_pos && domain_metadata_pos < geospatial_pos,
        "refused features must be sorted, got: {message}"
    );
}

/// Scenario: Every allow-listed reader feature keeps its table queryable
#[test]
fn both_type_widening_variants_are_allow_listed_and_pass_the_gate() {
    ensure_readable(&[TableFeature::TypeWidening]).expect("typeWidening is on the allow-list");
    ensure_readable(&[TableFeature::TypeWideningPreview])
        .expect("typeWidening-preview is on the allow-list");
}

#[test]
fn an_empty_reader_feature_list_passes_the_gate() {
    ensure_readable(&[]).expect("an empty list declares no reader features");
}

/// Scenario: Every allow-listed reader feature keeps its table queryable
#[test]
fn every_variant_reader_feature_passes_the_gate() {
    for feature in [
        TableFeature::VariantType,
        TableFeature::VariantTypePreview,
        TableFeature::VariantShredding,
        TableFeature::VariantShreddingPreview,
    ] {
        ensure_readable(std::slice::from_ref(&feature))
            .unwrap_or_else(|e| panic!("{feature} is on the allow-list: {}", user_message(e)));
    }
}

#[test]
fn all_thirteen_allow_listed_reader_features_pass_together() {
    let features = [
        TableFeature::CatalogManaged,
        TableFeature::CatalogOwnedPreview,
        TableFeature::ColumnMapping,
        TableFeature::DeletionVectors,
        TableFeature::TimestampWithoutTimezone,
        TableFeature::TypeWidening,
        TableFeature::TypeWideningPreview,
        TableFeature::V2Checkpoint,
        TableFeature::VacuumProtocolCheck,
        TableFeature::VariantType,
        TableFeature::VariantTypePreview,
        TableFeature::VariantShredding,
        TableFeature::VariantShreddingPreview,
    ];

    ensure_readable(&features).expect("every allow-listed feature together is readable");
}

/// Scenario: A reader feature outside the allow-list fails the query
#[test]
fn an_unrecognized_reader_feature_is_refused_by_its_raw_protocol_name() {
    let features = [TableFeature::Unknown("someFutureFeature".to_string())];

    let err =
        ensure_readable(&features).expect_err("an unrecognized reader feature is not allow-listed");

    let message = user_message(err);
    assert!(
        message.contains("someFutureFeature"),
        "refusal must name the unrecognized feature by its raw protocol string, got: {message}"
    );
}
