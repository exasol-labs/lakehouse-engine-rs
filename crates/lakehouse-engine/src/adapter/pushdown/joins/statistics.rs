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
    join: &DetectedJoin<'_>,
    filter: Option<&Expr>,
) -> Vec<BTreeSet<String>> {
    let legs = join.legs();
    let mut columns = vec![BTreeSet::new(); join.tables.len()];
    for column in join.conditions().chain(filter).flat_map(Expr::columns) {
        columns[legs.leg(column)].insert(column.upper_name());
    }
    columns
}

/// Leg `leg`'s debug line: its relation alias, its virtual table, and each statistics column
/// with its count.
pub(super) fn statistics_line(
    join: &DetectedJoin<'_>,
    leg: usize,
    columns: &BTreeSet<String>,
    counts: &[Option<u64>],
) -> String {
    let mut line = format!(
        "LHJOINSTATS relation={} table={}",
        join.legs().leg_alias(leg),
        join.tables[leg].table.name
    );
    for (column, count) in columns.iter().zip(counts) {
        match count {
            Some(count) => line.push_str(&format!(" {column}={count}")),
            None => line.push_str(&format!(" {column}=unknown")),
        }
    }
    line
}
