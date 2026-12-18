use exasol_udf_sdk::error::UdfError;

use super::RefusedColumn;

/// `read` is a table's read columns by source name, from the request's one owner of them, so a
/// later pushdown capability is gated automatically.
pub(super) fn ensure_no_refused_column_referenced(
    read: &[&str],
    refused: &[RefusedColumn],
) -> Result<(), UdfError> {
    let reasons: Vec<&str> = refused
        .iter()
        .filter(|column| read.contains(&column.column_name.as_str()))
        .map(|column| column.reason.as_str())
        .collect();
    if reasons.is_empty() {
        return Ok(());
    }
    Err(UdfError::User(format!(
        "pushdown request reads or emits column(s) this engine cannot render: {}",
        reasons.join("; ")
    )))
}

#[cfg(test)]
#[path = "refused_columns_tests.rs"]
mod tests;
