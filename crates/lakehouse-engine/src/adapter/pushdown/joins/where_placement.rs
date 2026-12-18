//! Where each top-level conjunct of a request's WHERE applies, exactly once: in a scan's filter or
//! in the Exasol wrapper's WHERE (`_decision/045`). A wrapper's fan-out emits the columns of the
//! wrapper's part only, and only a constructor here decides that part (#680).

use exasol_udf_sdk::error::UdfError;
use vs_expression::{Expr, conjoin_scan_filters};

use super::super::context::PushdownContext;
use super::super::request::PushdownRequest;
use super::super::support::ScanTranslator;
use super::attribution::JoinLegs;
use super::plan::JoinPlan;
use super::planning::ResolvedJoinSide;
use super::rendering::{
    ConditionPlacement, conjoin_filters, leg_column_types, screen_leg_filter, screen_pair_filter,
};

#[derive(Debug, Clone, PartialEq)]
pub(in super::super) struct WherePlacement {
    /// Per fan-out in chain order, the rendered filter its scan applies.
    scans: Vec<Option<String>>,
    /// The raw conjuncts the wrapper applies, as Exasol sent them.
    wrapper: Option<Expr>,
}

impl WherePlacement {
    /// The WHERE of a request over one scan, and the table's row filter, which the scan always
    /// applies. A filter that renders whole keeps its one rendered SQL. Otherwise each top-level
    /// conjunct renders on its own, so a declined conjunct takes only itself out of the scan.
    pub(in super::super) fn single_scan(
        scan: ScanTranslator<'_>,
        pushdown: &PushdownRequest,
        row_filter: Option<&Expr>,
    ) -> Result<Self, UdfError> {
        let (pushed, wrapper) = match pushdown.filter() {
            None => (None, None),
            Some(raw) => match scan.filter(raw) {
                Some(sql) => (Some(sql), None),
                None => match scan.screen_conjuncts(raw, Expr::clone) {
                    (Some(pushed), Some(declined)) => (Some(pushed), Some(declined)),
                    _ => (None, Some(raw.clone())),
                },
            },
        };
        let scan_filter = match row_filter {
            None => pushed,
            Some(row_filter) => {
                let row_sql = scan_row_filter(scan, row_filter)?;
                conjoin_scan_filters(pushed.into_iter().chain([row_sql]).collect())
            }
        };
        Ok(Self::one_scan(scan_filter, wrapper))
    }

    /// The WHERE of a request over `plan`'s fan-outs, from where `conditions` places each
    /// conjunct. A fan-out's local conjuncts render against its own legs' columns, because two
    /// legs may declare one name with different types, and each one its scan declines is the
    /// wrapper's, beside the residual no fan-out holds. A NULL-padded leg holds no WHERE
    /// conjunct, so its scan filter is the part of its join's `ON` that reads only it. Each
    /// fan-out's scan also applies the row filters `conditions` places in it, or the query fails.
    pub(super) fn of_plan(
        conditions: &ConditionPlacement,
        plan: &JoinPlan,
        legs: &JoinLegs,
        sides: &[ResolvedJoinSide],
        context: &PushdownContext<'_>,
    ) -> Result<Self, UdfError> {
        let mut scans = Vec::with_capacity(plan.fan_outs().len());
        let mut declined = None;
        let placed = conditions.local.iter().zip(&conditions.on_local);
        for (position, (fan_out, (local, on_local))) in
            plan.fan_outs().iter().zip(placed).enumerate()
        {
            let leg_columns = &sides[fan_out.sharded].column_types;
            let (scan, fan_out_declined) = match (local, on_local) {
                (None, None) => (None, None),
                // The join's `ON` still runs a conjunct the scan declines, so the wrapper gets none.
                (None, Some(on_local)) => {
                    (screen_leg_filter(on_local, leg_columns, context)?.0, None)
                }
                (Some(local), _) if fan_out.is_plain() => {
                    screen_leg_filter(local, leg_columns, context)?
                }
                (Some(local), _) => screen_pair_filter(local, legs, sides, context)?,
            };
            // Disjoint by placement, so no conjunct is double-applied.
            declined = conjoin_filters(declined, fan_out_declined);
            let row_sql = match &conditions.row_filters[position] {
                None => None,
                Some(row_filter) if fan_out.is_plain() => {
                    let bare = row_filter.strip_table_alias();
                    let scan = ScanTranslator::over(leg_columns, context.version, &[&bare])?;
                    Some(scan_row_filter(scan, &bare)?)
                }
                Some(row_filter) => {
                    let qualified = legs.qualify(row_filter);
                    let columns = leg_column_types(legs, sides);
                    let scan = ScanTranslator::over(&columns, context.version, &[&qualified])?;
                    Some(scan_row_filter(scan, &qualified)?)
                }
            };
            scans.push(match row_sql {
                None => scan,
                Some(row_sql) => conjoin_scan_filters(scan.into_iter().chain([row_sql]).collect()),
            });
        }
        Ok(Self {
            scans,
            wrapper: conjoin_filters(conditions.residual.clone(), declined),
        })
    }

    /// The wrapper applies the whole WHERE, as it does over a relation no scan feeds.
    pub(in super::super) fn whole(pushdown: &PushdownRequest) -> Self {
        Self {
            scans: Vec::new(),
            wrapper: pushdown.filter().cloned(),
        }
    }

    fn one_scan(scan: Option<String>, wrapper: Option<Expr>) -> Self {
        Self {
            scans: vec![scan],
            wrapper,
        }
    }

    /// The filter the scan of the fan-out at chain position `fan_out` applies.
    pub(in super::super) fn scan_filter(&self, fan_out: usize) -> Option<String> {
        self.scans.get(fan_out).cloned().flatten()
    }

    /// The conjuncts the wrapper applies itself.
    pub(in super::super) fn wrapper(&self) -> Option<&Expr> {
        self.wrapper.as_ref()
    }
}

/// A row filter runs in the scan or nowhere: Exasol's wrapper would run it after an aggregate,
/// `DISTINCT`, `ORDER BY`, or `LIMIT` of the scan's rows.
fn scan_row_filter(scan: ScanTranslator<'_>, row_filter: &Expr) -> Result<String, UdfError> {
    scan.filter(row_filter).ok_or_else(|| {
        UdfError::User(
            "pushdown: an OPA row filter of a table the query reads does not translate into the \
             table's scan, and the adapter applies a row filter only in the scan, so it refuses \
             the query"
                .into(),
        )
    })
}

#[cfg(test)]
#[path = "where_placement_tests.rs"]
mod tests;
