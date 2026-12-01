//! The distinct-value counts a join request collects per leg. They reach only the debug log:
//! no planning decision reads them.

use std::collections::BTreeSet;

use vs_expression::Expr;

use super::planning::DetectedJoin;

#[cfg(test)]
#[path = "statistics_tests.rs"]
mod tests;

/// Per leg, the upper-cased columns that a join condition or `filter` reads: the join keys,
/// the filters of each `ON`, and every WHERE conjunct.
pub(super) fn statistics_columns(
    join: &DetectedJoin,
    filter: Option<&Expr>,
) -> Vec<BTreeSet<String>> {
    let legs = join.legs();
    let mut columns = vec![BTreeSet::new(); join.tables.len()];
    for column in join.conditions().chain(filter).flat_map(Expr::columns) {
        columns[legs.leg(column)].insert(column.upper_name());
    }
    columns
}

/// One line per leg, each statistics column with its count, below `debug` none.
pub(super) fn statistics_lines(
    level: tracing::Level,
    join: &DetectedJoin,
    columns: &[BTreeSet<String>],
    counts: &[Vec<Option<u64>>],
) -> Vec<String> {
    if !crate::scan::diagnostics::telemetry_enabled(level) {
        return Vec::new();
    }
    let legs = join.legs();
    join.tables
        .iter()
        .zip(columns.iter().zip(counts))
        .enumerate()
        .map(|(leg, (leaf, (columns, counts)))| {
            let mut line = format!(
                "LHJOINSTATS relation={} table={}",
                legs.leg_alias(leg),
                leaf.table_name
            );
            for (column, count) in columns.iter().zip(counts) {
                match count {
                    Some(count) => line.push_str(&format!(" {column}={count}")),
                    None => line.push_str(&format!(" {column}=unknown")),
                }
            }
            line
        })
        .collect()
}
