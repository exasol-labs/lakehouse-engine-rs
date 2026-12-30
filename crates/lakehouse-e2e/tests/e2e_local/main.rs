//! Local Docker E2E suite. Every test FAILS (never skips) when the stack is unreachable.

#[path = "../common/mod.rs"]
mod common;
mod fixtures;

mod assume_role;
mod capability;
mod capability_exclusion;
mod catalog_comments;
mod clock;
mod complex_type;
mod count_distinct;
mod credential_exposure;
mod date_add;
mod direct_storage;
mod double_nan;
mod emit_declaration;
mod empty_string;
mod export;
mod export_append;
mod export_partition;
mod harness_row_cap;
mod identity_partition;
mod int96_timestamp;
mod join;
mod join_statistics;
mod left_join;
mod name_mapping;
mod nesting_depth;
mod non_ascii_identifier;
mod order_by_constant;
mod positional_deletes;
mod property_validation;
mod proxy;
mod pruning;
mod read_budget;
mod refresh;
mod scan;
mod statement_reuse;
mod table_filter;
mod text_conversion;
mod timestamp_precision;
mod two_entry_points;
mod type_relaxation;
mod version_udf;
