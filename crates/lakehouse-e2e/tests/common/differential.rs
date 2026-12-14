//! Compares one query's outcome through Trino with its outcome through the engine and returns
//! every difference: the decision, the column names, the column types, and the rows.
//!
//! Every normalization the comparison applies:
//! - Column names compare case-folded, because Exasol uppercases undelimited names.
//! - Each Trino type maps to the Exasol type `scan-types/type-mapping` declares for it:
//!   `bigint` to `DECIMAL(20,0)`, `varchar` to `VARCHAR(2000000)`, and `decimal(p,s)` to
//!   `DECIMAL(p,s)`. Any other Trino type fails the comparison, naming the type.
//! - `bigint` and decimal values compare by numeric value, whether sent as a JSON number or
//!   string. Strings compare exactly. `NULL` equals only `NULL`.
//! - Rows compare as multisets unless the case marks them ordered. Rows compare only when the
//!   column names and types match, because the column types decide how a value compares.
//! - Two refusals are equal whatever their messages say.
#![cfg(feature = "lakekeeper-e2e")]

use serde_json::Value;

#[derive(Debug)]
pub enum Outcome {
    Refused(String),
    Allowed {
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
    },
}

#[derive(Debug)]
pub struct Column {
    pub name: String,
    pub type_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Ordered,
    Unordered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Refused,
    Allowed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Difference {
    Decision {
        trino: Decision,
        engine: Decision,
    },
    ColumnNames {
        trino: Vec<String>,
        engine: Vec<String>,
    },
    ColumnTypes {
        trino: Vec<String>,
        engine: Vec<String>,
    },
    Rows {
        trino: Vec<Vec<Option<String>>>,
        engine: Vec<Vec<Option<String>>>,
    },
}

type Row = Vec<Option<String>>;

pub fn compare(trino: &Outcome, engine: &Outcome, order: Order) -> Vec<Difference> {
    let (
        Outcome::Allowed {
            columns: trino_columns,
            rows: trino_rows,
        },
        Outcome::Allowed {
            columns: engine_columns,
            rows: engine_rows,
        },
    ) = (trino, engine)
    else {
        let (trino, engine) = (decision(trino), decision(engine));
        return if trino == engine {
            vec![]
        } else {
            vec![Difference::Decision { trino, engine }]
        };
    };
    let kinds: Vec<ValueKind> = trino_columns
        .iter()
        .map(|c| value_kind(&c.type_name))
        .collect();
    let mut differences = vec![];
    let names = |columns: &[Column]| -> Vec<String> {
        columns.iter().map(|c| c.name.to_lowercase()).collect()
    };
    let (trino_names, engine_names) = (names(trino_columns), names(engine_columns));
    if trino_names != engine_names {
        differences.push(Difference::ColumnNames {
            trino: trino_names,
            engine: engine_names,
        });
    }
    let trino_types: Vec<String> = kinds.iter().map(|k| k.exasol_type.clone()).collect();
    let engine_types: Vec<String> = engine_columns.iter().map(|c| c.type_name.clone()).collect();
    if trino_types != engine_types {
        differences.push(Difference::ColumnTypes {
            trino: trino_types,
            engine: engine_types,
        });
    }
    if !differences.is_empty() {
        return differences;
    }
    let normalize = |rows: &[Vec<Value>]| -> Vec<Row> {
        let mut rows: Vec<Row> = rows
            .iter()
            .map(|row| {
                row.iter()
                    .zip(&kinds)
                    .map(|(v, k)| k.normalize(v))
                    .collect()
            })
            .collect();
        if order == Order::Unordered {
            rows.sort();
        }
        rows
    };
    let (trino_rows, engine_rows) = (normalize(trino_rows), normalize(engine_rows));
    if trino_rows != engine_rows {
        differences.push(Difference::Rows {
            trino: trino_rows,
            engine: engine_rows,
        });
    }
    differences
}

fn decision(outcome: &Outcome) -> Decision {
    match outcome {
        Outcome::Refused(_) => Decision::Refused,
        Outcome::Allowed { .. } => Decision::Allowed,
    }
}

struct ValueKind {
    exasol_type: String,
    numeric: bool,
}

impl ValueKind {
    fn normalize(&self, value: &Value) -> Option<String> {
        let text = match value {
            Value::Null => return None,
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        Some(if self.numeric {
            canonical_number(&text)
        } else {
            text
        })
    }
}

fn value_kind(trino_type: &str) -> ValueKind {
    let (exasol_type, numeric) = match trino_type {
        "bigint" => ("DECIMAL(20,0)".to_string(), true),
        "varchar" => ("VARCHAR(2000000)".to_string(), false),
        t if t.starts_with("decimal(") => (t.replace(' ', "").to_uppercase(), true),
        other => {
            panic!("the differential harness lists no normalization for the Trino type '{other}'")
        }
    };
    ValueKind {
        exasol_type,
        numeric,
    }
}

/// `-007.50` and `-7.5` both become `-7.5`; `-0.0` becomes `0`.
fn canonical_number(text: &str) -> String {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let well_formed = !integer.is_empty()
        && integer
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit());
    assert!(well_formed, "'{text}' is not a plain decimal number");
    let integer = match integer.trim_start_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    let fraction = fraction.trim_end_matches('0');
    let magnitude = if fraction.is_empty() {
        integer.to_string()
    } else {
        format!("{integer}.{fraction}")
    };
    if negative && magnitude != "0" {
        format!("-{magnitude}")
    } else {
        magnitude
    }
}

#[cfg(test)]
#[path = "differential_tests.rs"]
mod tests;
