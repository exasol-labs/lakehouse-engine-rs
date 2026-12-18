use crate::scan::spec::{
    CommonScanSpec, FileEntry, JoinSpec, ProjectionItem, ScanSpec, SortKey, relation_alias,
    render_ordered,
};
use exasol_udf_sdk::error::UdfError;
use serde_json::Value as Json;
use std::ops::Range;
use vs_expression::{Expr, SqlFragment};

use super::super::context::{PushdownContext, Shards};
use super::super::empty_result::empty_pushdown_sql;
use super::super::request::{
    AdapterRequest, AggregationType, Clause, JoinKind, OutputContract, PushdownRequest,
};
use super::super::request_shape::{RequestShape, classify_request_shape, split_aggregate_sql};
use super::super::shard_paths::relativize_shards_to_root;
use super::super::support::{
    ColumnTypes, Emitted, ProjectedColumn, RowProjection, ScanTranslator, build_scan_driving_sql,
    output_select_list, project_columns, projection_items, pushdown_response, quote_ident,
    render_limit_offset,
};
use super::super::topn::{ParsedSortKey, wrap_declined_order_by};
use super::attribution::JoinLegs;
use super::plan::{JoinPlan, LegGroup, exasol_runs_tail};
use super::planning::{
    DetectedJoin, JoinNode, JoinWindowPlan, ResolvedJoinSide, classify_join_window,
};
use super::rendering::{
    ConditionPlacement, JoinLayout, LegNaming, fan_out_emission, leg_column_types,
    leg_columns_named_in, leg_emission, place_conditions, projection_item_select_sql,
    select_item_type,
};
use super::where_placement::WherePlacement;

/// Exasol rejects a longer identifier (`maximum length of identifier exceeded`, verified live
/// with `SELECT 1 AS "<129 chars>"`); the limit counts characters, not bytes.
const EXASOL_MAX_IDENTIFIER_CHARS: usize = 128;

/// A broadcast pair's scan, rendered against the leg binding: each column of the condition,
/// filter, projection, and window is a (relation alias, column) pair.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RenderedJoinPushdown {
    pub condition: String,
    /// The conjuncts the scan renders. A declined one runs in Exasol's WHERE.
    pub filter: Option<String>,
    pub projection: Vec<ProjectedColumn>,
    /// Classified from the qualified ORDER BY, so each key carries its own leg's pair.
    pub(in super::super) window: JoinWindowPlan,
}

/// The SQL of `plan`: one fan-out per entry of the plan, joined by Exasol in an `INNER JOIN … ON`
/// chain, or as the request's join tree once a node is an outer join ([`join_tree`]), with each
/// conjunct a fan-out's scan cannot run in Exasol's WHERE. `Ok(None)` when the plan's broadcast
/// pair does not render ([`render_pair`]); the N-scan always renders.
pub(in super::super) fn render_join_plan(
    pushdown: &PushdownRequest,
    join: &DetectedJoin,
    sides: &[ResolvedJoinSide],
    plan: &JoinPlan,
    context: &PushdownContext<'_>,
) -> Result<Option<String>, UdfError> {
    let legs = join.legs();
    let row_filters: Vec<Option<Expr>> = sides
        .iter()
        .enumerate()
        .map(|(leg, side)| side.table.row_filter.as_ref().map(|f| legs.bind(f, leg)))
        .collect();
    let conditions = place_conditions(pushdown.filter(), &join.nodes, &legs, plan, &row_filters);
    let placement = WherePlacement::of_plan(&conditions, plan, &legs, sides, context)?;
    if let Some(rendered) = render_in_shards(
        pushdown,
        &legs,
        sides,
        plan,
        &conditions,
        &placement,
        context,
    )? {
        return build_pair_fan_out_sql(sides, &plan.fan_outs()[0], &rendered, context);
    }
    if let ([pair], None) = (plan.fan_outs(), placement.wrapper())
        && let Some(aggregate) = ShardAggregate::of(pushdown, &legs, sides, context)?
    {
        let pair_condition = conditions
            .pair_condition
            .as_ref()
            .expect(PLACED_PAIR_CONDITION);
        let filter = placement.scan_filter(0);
        return aggregate.render(pair, pair_condition, filter, &legs, sides, context);
    }
    let ConditionPlacement {
        layout,
        pair_condition,
        on,
        ..
    } = conditions;

    // A conjunct a fan-out's scan applies adds no column to it (#680). The pair's condition, the only
    // conditions `on` and the residual lack, read only the pair's legs.
    let above: Vec<&Expr> = wrapper_reads(pushdown, &placement)
        .chain(on.iter().flatten())
        .collect();
    let mut emitted: Vec<Option<Emitted>> = vec![None; sides.len()];
    let mut fan_out_sqls = Vec::with_capacity(plan.fan_outs().len());
    for (position, fan_out) in plan.fan_outs().iter().enumerate() {
        let scan_filter = placement.scan_filter(position);
        if fan_out.is_plain() {
            let leg = fan_out.sharded;
            let columns = leg_emission(
                pushdown.output(),
                &above,
                &legs,
                leg,
                &sides[leg].column_types,
            )?;
            fan_out_sqls.push(build_side_fan_out_sql(
                &sides[leg],
                &columns,
                scan_filter,
                context,
            )?);
            emitted[leg] = Some(columns);
            continue;
        }
        let pair_condition = pair_condition.as_ref().expect(PLACED_PAIR_CONDITION);
        let pair_emitted = pair_emission(
            pushdown.output(),
            &above,
            &legs,
            sides,
            fan_out,
            pair_condition,
        )?;
        let Some(rendered) = render_pair(
            None,
            &legs,
            sides,
            pair_condition,
            scan_filter,
            &pair_emitted,
            context,
        )?
        else {
            return Ok(None);
        };
        let Some(fan_out_sql) = build_pair_fan_out_sql(sides, fan_out, &rendered, context)? else {
            return Ok(None);
        };
        fan_out_sqls.push(fan_out_sql);
        for leg in fan_out.legs() {
            emitted[leg] = Some(pair_emitted[leg].clone());
        }
    }
    let emitted: Vec<Emitted> = emitted
        .into_iter()
        .map(|columns| columns.expect("every leg lies in one fan-out"))
        .collect();

    let naming = LegNaming::of_plan(plan, sides.len());
    let OuterWrapperClauses { select, trailing } =
        outer_wrapper_clauses(pushdown, &legs, &emitted, &naming, context)?;
    let from = match fan_out_sqls.as_slice() {
        [single] => format!("({single})"),
        _ => {
            let relations = FanOutRelations {
                plan,
                sqls: &fan_out_sqls,
                on: &on,
                legs: &legs,
                naming: &naming,
            };
            match layout {
                JoinLayout::Tree => relations.join_tree(&join.nodes, 0..sides.len())?,
                JoinLayout::Chain => relations.join_chain()?,
            }
        }
    };
    let mut sql = format!("SELECT {select} FROM {from}");
    if let Some(residual) = placement.wrapper() {
        sql.push_str(&format!(" WHERE ({})", naming.render(residual, &legs)?));
    }
    sql.push_str(&trailing);
    Ok(Some(sql))
}

const PLACED_PAIR_CONDITION: &str = "a plan with a broadcast pair places the pair's condition";

/// The two-leg pair's scan with the request's select list and window in the shards. `Ok(None)`
/// when Exasol runs the tail ([`exasol_runs_tail`]) or the pair does not render so.
pub(super) fn render_in_shards(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    sides: &[ResolvedJoinSide],
    plan: &JoinPlan,
    conditions: &ConditionPlacement,
    placement: &WherePlacement,
    context: &PushdownContext<'_>,
) -> Result<Option<RenderedJoinPushdown>, UdfError> {
    let aggregates = pushdown.aggregation_type().is_some();
    if exasol_runs_tail(
        plan.fan_outs().len(),
        aggregates,
        placement.wrapper().is_some(),
    ) {
        return Ok(None);
    }
    let pair = &plan.fan_outs()[0];
    let pair_condition = conditions
        .pair_condition
        .as_ref()
        .expect(PLACED_PAIR_CONDITION);
    let above: Vec<&Expr> = pushdown.expressions(&[Clause::SelectList]);
    let emitted = pair_emission(pushdown.output(), &above, legs, sides, pair, pair_condition)?;
    let filter = placement.scan_filter(0);
    render_pair(
        Some(pushdown),
        legs,
        sides,
        pair_condition,
        filter,
        &emitted,
        context,
    )
}

/// A two-leg request whose aggregation the shards of its broadcast pair split (#639): each shard
/// aggregates its joined rows and Exasol merges the partial rows, as over one table. Every fact
/// file lies in one shard and every shard joins the whole dimension, so the shards' joined rows
/// partition the join.
pub(super) struct ShardAggregate {
    /// Qualified by leg, as the pair's scan binds each column.
    qualified: PushdownRequest,
    columns: ColumnTypes,
    shape: RequestShape,
}

impl ShardAggregate {
    /// `None` for a join of more legs, whose other fan-outs Exasol joins before it aggregates,
    /// and for an aggregation that does not split ([`RequestShape::splits`]).
    pub(super) fn of(
        pushdown: &PushdownRequest,
        legs: &JoinLegs,
        sides: &[ResolvedJoinSide],
        context: &PushdownContext<'_>,
    ) -> Result<Option<Self>, UdfError> {
        if sides.len() != 2 || pushdown.aggregation_type().is_none() {
            return Ok(None);
        }
        let qualified = legs.qualify_request(pushdown);
        let columns = leg_column_types(legs, sides);
        let scan = ScanTranslator::over(
            &columns,
            context.version,
            &qualified.expressions(&Clause::WRAPPER),
        )?;
        let shape = classify_request_shape(&qualified, scan);
        Ok(shape.splits().then_some(Self {
            qualified,
            columns,
            shape,
        }))
    }

    /// `Ok(None)` declines the pair: the scan declines a join key (#587), or the merge select
    /// declines.
    fn render(
        self,
        pair: &LegGroup,
        pair_condition: &Expr,
        filter: Option<String>,
        legs: &JoinLegs,
        sides: &[ResolvedJoinSide],
        context: &PushdownContext<'_>,
    ) -> Result<Option<String>, UdfError> {
        let condition_tree = legs.qualify(pair_condition);
        let scan = ScanTranslator::over(&self.columns, context.version, &[&condition_tree])?;
        let Some(condition) = scan.filter(&condition_tree) else {
            return Ok(None);
        };
        let fan_out = pair_scan_spec(sides, pair, condition, filter, None, Vec::new(), context)?;
        Ok(split_aggregate_sql(
            self.shape,
            &self.qualified,
            scan,
            fan_out.common,
            &shard_side(&sides[pair.sharded], context),
            self.qualified.limit(),
        ))
    }
}

/// The pair's scan: its join condition, `filter`, and what it projects of the columns it emits per
/// leg. With `in_shards` it projects that request's select list and carries its window;
/// otherwise it projects every emitted column and Exasol runs the tail. `Ok(None)` when the scan
/// declines a key (#587) or a select-list item (#196), or an output name exceeds Exasol's
/// identifier limit.
fn render_pair(
    in_shards: Option<&PushdownRequest>,
    legs: &JoinLegs,
    sides: &[ResolvedJoinSide],
    pair_condition: &Expr,
    filter: Option<String>,
    emitted: &[Emitted],
    context: &PushdownContext<'_>,
) -> Result<Option<RenderedJoinPushdown>, UdfError> {
    let condition_tree = legs.qualify(pair_condition);
    let qualified = in_shards.map(|pushdown| legs.qualify_request(pushdown));
    let rendered_clauses = qualified
        .iter()
        .flat_map(|qualified| qualified.expressions(&[Clause::SelectList, Clause::OrderBy]));
    let col_types = leg_column_types(legs, sides);
    let scan = ScanTranslator::over(
        &col_types,
        context.version,
        &std::iter::once(&condition_tree)
            .chain(rendered_clauses)
            .collect::<Vec<_>>(),
    )?;
    // It renders as a filter does, so its string keys stay bare columns the hash join reads.
    let Some(condition) = scan.filter(&condition_tree) else {
        return Ok(None);
    };
    let emitted = qualified_emission(legs, emitted);
    let (projection, window) = match &qualified {
        None => (emitted.projection(), JoinWindowPlan::Unbounded),
        Some(qualified) => match project_columns(qualified, scan, &emitted)? {
            RowProjection::Direct(projection) => (projection, classify_join_window(qualified)),
            RowProjection::Wrapped => return Ok(None),
        },
    };
    if projection
        .iter()
        .any(|column| exceeds_identifier_limit(&column.item))
    {
        return Ok(None);
    }
    Ok(Some(RenderedJoinPushdown {
        condition,
        filter,
        projection,
        window,
    }))
}

/// What the pair's fan-out emits per leg, empty for a leg outside it: the columns `above` names,
/// or one join key of its first leg in FROM-tree order when they name none.
fn pair_emission(
    output: &OutputContract,
    above: &[&Expr],
    legs: &JoinLegs,
    sides: &[ResolvedJoinSide],
    pair: &LegGroup,
    pair_condition: &Expr,
) -> Result<Vec<Emitted>, UdfError> {
    let pair_legs = pair.legs();
    let scanned: Vec<(usize, &ColumnTypes)> = pair_legs
        .iter()
        .map(|&leg| (leg, &sides[leg].column_types))
        .collect();
    let first = pair_legs[0];
    let prefer = leg_columns_named_in([pair_condition], legs, first, &sides[first].column_types);
    let named = fan_out_emission(output, above, legs, &scanned, &prefer)?;
    let mut per_leg = sides
        .iter()
        .map(|side| side.column_types.named(|_| false))
        .collect::<Result<Vec<_>, _>>()?;
    for (leg, columns) in pair_legs.into_iter().zip(named) {
        per_leg[leg] = columns;
    }
    Ok(per_leg)
}

/// `per_leg` as one emission, each column qualified with its leg's alias.
pub(super) fn qualified_emission(legs: &JoinLegs, per_leg: &[Emitted]) -> Emitted {
    Emitted::per_relation(
        per_leg
            .iter()
            .enumerate()
            .map(|(leg, emitted)| (legs.leg_alias(leg), emitted)),
    )
}

fn exceeds_identifier_limit(item: &ProjectionItem) -> bool {
    match item {
        ProjectionItem::Column(column) => {
            column.output_name().chars().count() > EXASOL_MAX_IDENTIFIER_CHARS
        }
        ProjectionItem::Expr { .. } => false,
    }
}

/// A plan's fan-outs as the relations of Exasol's FROM clause, each aliased by its sharded leg,
/// with the conditions placed at each ([`ConditionPlacement::on`]).
struct FanOutRelations<'a> {
    plan: &'a JoinPlan,
    sqls: &'a [String],
    on: &'a [Vec<Expr>],
    legs: &'a JoinLegs,
    naming: &'a LegNaming,
}

impl FanOutRelations<'_> {
    fn relation(&self, position: usize) -> String {
        let alias = relation_alias(self.plan.fan_outs()[position].sharded);
        format!("({}) AS {}", self.sqls[position], quote_ident(&alias))
    }

    /// The `ON` that joins the fan-out at `position`. A join point without a condition renders
    /// `1=1`.
    fn on_clause(&self, position: usize) -> Result<String, UdfError> {
        if self.on[position].is_empty() {
            return Ok("1=1".to_string());
        }
        Ok(self.on[position]
            .iter()
            .map(|condition| Ok(format!("({})", self.naming.render(condition, self.legs)?)))
            .collect::<Result<Vec<_>, UdfError>>()?
            .join(" AND "))
    }

    /// Each fan-out joined at its chain position.
    fn join_chain(&self) -> Result<String, UdfError> {
        let mut from = self.relation(0);
        for position in 1..self.sqls.len() {
            from.push_str(&format!(
                " INNER JOIN {} ON {}",
                self.relation(position),
                self.on_clause(position)?
            ));
        }
        Ok(from)
    }

    /// The fan-outs over the legs `range` joined as the request's join tree, each node with its
    /// own join type and whole `ON`. A chain would move a condition to a later join point, which
    /// changes the rows an outer join pads. The node one fan-out spans is that fan-out.
    fn join_tree(&self, nodes: &[JoinNode], range: Range<usize>) -> Result<String, UdfError> {
        let spanned_by_one = |legs: &Range<usize>| {
            self.plan.position(legs.start) == self.plan.position(legs.end - 1)
        };
        if spanned_by_one(&range) {
            return Ok(self.relation(self.plan.position(range.start)));
        }
        let node = nodes
            .iter()
            .find(|node| node.left.start == range.start && node.right.end == range.end)
            .expect("each side of a join node is one leg or one join node");
        let left = self.join_tree(nodes, node.left.clone())?;
        let mut right = self.join_tree(nodes, node.right.clone())?;
        if !spanned_by_one(&node.right) {
            right = format!("({right})");
        }
        let keyword = match node.kind {
            JoinKind::Inner => "INNER JOIN",
            JoinKind::LeftOuter => "LEFT OUTER JOIN",
            JoinKind::RightOuter => "RIGHT OUTER JOIN",
            JoinKind::FullOuter => "FULL OUTER JOIN",
        };
        let on = self.on_clause(self.plan.position(node.right.start))?;
        Ok(format!("{left} {keyword} {right} ON {on}"))
    }
}

fn n_full_row_items(emitted: &[Emitted], naming: &LegNaming) -> Vec<ProjectionItem> {
    emitted
        .iter()
        .enumerate()
        .flat_map(|(leg, cols)| {
            cols.columns()
                .iter()
                .map(move |(column, _)| ProjectionItem::Expr {
                    expr: naming.column(leg, &column.name),
                })
        })
        .collect()
}

/// Takes the whole side so files and table root cannot be mismatched.
fn shard_side(side: &ResolvedJoinSide, context: &PushdownContext<'_>) -> Shards {
    context.shards(side.scan.files.clone(), &side.scan.table_root)
}

fn join_render_decline(clause: &str) -> UdfError {
    UdfError::User(format!(
        "join pushdown declined: {clause}; this is a hard error, not a native re-plan"
    ))
}

/// The wrapper's select list over the columns the fan-outs emit. An item without a stated type
/// is cast to its declared type: Exasol sends `''` and `NULL` alike as `literal_null` (#587).
fn n_scan_join_select_items(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    emitted: &[Emitted],
    naming: &LegNaming,
    context: &PushdownContext<'_>,
) -> Result<Vec<ProjectionItem>, UdfError> {
    let list = match pushdown.output() {
        OutputContract::WholeRow => {
            return pushdown.whole_row(n_full_row_items(emitted, naming));
        }
        // Exasol counts the rows and rejects any width but one column.
        OutputContract::AnyOneColumn => {
            let row = n_full_row_items(emitted, naming);
            return Ok(row.into_iter().take(1).collect());
        }
        OutputContract::Items(items) => items,
    };
    let cols_per_leg: Vec<&ColumnTypes> = emitted.iter().map(Emitted::columns).collect();
    let fragments = list
        .iter()
        .map(|item| {
            Ok(SqlFragment::new(
                naming.render(item, legs)?,
                select_item_type(item, legs, &cols_per_leg, context),
            ))
        })
        .collect::<Result<Vec<_>, UdfError>>()?;
    let items = output_select_list(fragments, pushdown.select_types()).ok_or_else(|| {
        join_render_decline("the select list and its declared types differ in length")
    })?;
    Ok(items
        .into_iter()
        .map(|expr| ProjectionItem::Expr { expr })
        .collect())
}

/// Shared by the join wrapper and the grouped single-table fallback. The window renders last so
/// it applies after the sort.
struct OuterWrapperClauses {
    select: String,
    trailing: String,
}

fn outer_wrapper_clauses(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    emitted: &[Emitted],
    naming: &LegNaming,
    context: &PushdownContext<'_>,
) -> Result<OuterWrapperClauses, UdfError> {
    let select_items = n_scan_join_select_items(pushdown, legs, emitted, naming, context)?;
    if select_items.is_empty() {
        return Err(UdfError::User(
            "internal adapter error: the pushdown wrapper selects no column".into(),
        ));
    }
    let group_by = join_group_by(pushdown, legs, naming)?;
    let having = join_having(pushdown, legs, naming)?;
    let order_by = join_order_by(pushdown, legs, naming)?;
    let limit = pushdown.limit();
    let offset = pushdown.offset();
    // Exasol withholds `limit` when it cannot delegate an ordering, so an offset never arrives
    // without `orderBy` (#191, verified live). Pinned rather than declined: no request reaches it.
    debug_assert!(
        offset == 0 || order_by.is_some(),
        "fact 5: Exasol withholds `limit` entirely when it cannot delegate an ordering, \
         so a non-zero offset must never arrive without a non-empty orderBy"
    );

    let select = select_items
        .iter()
        .map(projection_item_select_sql)
        .collect::<Vec<_>>()
        .join(", ");

    let mut trailing = String::new();
    if let Some(clause) = group_by {
        trailing.push_str(&format!(" GROUP BY {clause}"));
    }
    if let Some(clause) = having {
        trailing.push_str(&format!(" HAVING {clause}"));
    }
    if let Some(clause) = order_by {
        trailing.push_str(&format!(" ORDER BY {clause}"));
    }
    trailing.push_str(&render_limit_offset(limit, offset));

    Ok(OuterWrapperClauses { select, trailing })
}

/// What each leg's fan-out emits under a wrapper that applies `placement`'s part of the WHERE:
/// its columns that a join condition, a wrapper clause, or that part names. A conjunct a leg's
/// scan applies adds no column (#680).
pub(in super::super) fn n_scan_emission(
    pushdown: &PushdownRequest,
    placement: &WherePlacement,
    join: &DetectedJoin,
    sides: &[ResolvedJoinSide],
) -> Result<Vec<Emitted>, UdfError> {
    let legs = join.legs();
    let above: Vec<&Expr> = join
        .conditions()
        .chain(wrapper_reads(pushdown, placement))
        .collect();
    sides
        .iter()
        .enumerate()
        .map(|(leg, side)| leg_emission(pushdown.output(), &above, &legs, leg, &side.column_types))
        .collect()
}

/// What the qualified single-table wrapper's fan-out emits under a wrapper that applies
/// `placement`'s part of the WHERE: the columns a wrapper clause or that part names.
pub(in super::super) fn single_table_emission(
    request: &AdapterRequest,
    pushdown: &PushdownRequest,
    placement: &WherePlacement,
    col_types: &ColumnTypes,
) -> Result<Emitted, UdfError> {
    let legs = JoinLegs::for_single_scan(request);
    let above: Vec<&Expr> = wrapper_reads(pushdown, placement).collect();
    leg_emission(pushdown.output(), &above, &legs, 0, col_types)
}

/// The single owner of which parts of a request an Exasol wrapper reads.
fn wrapper_reads<'a>(
    pushdown: &'a PushdownRequest,
    placement: &'a WherePlacement,
) -> impl Iterator<Item = &'a Expr> {
    pushdown
        .expressions(&Clause::WRAPPER)
        .into_iter()
        .chain(placement.wrapper())
}

fn relativize_files_to_root(files: Vec<FileEntry>, table_root: &str) -> Vec<FileEntry> {
    relativize_shards_to_root(vec![files], table_root)
        .pop()
        .unwrap_or_default()
}

/// Carries only `primary`'s own storage; the broadcast dimension's storage rides in
/// `join.storage`. A post-join cap rides in [`JoinSpec::post_join_limit`], never `common.limit`.
fn join_fan_out_scan_spec(
    primary: &ResolvedJoinSide,
    filter: Option<String>,
    join: Option<JoinSpec>,
    context: &PushdownContext<'_>,
) -> Result<ScanSpec, UdfError> {
    let common = context.common_spec(&primary.scan)?;
    Ok(ScanSpec {
        common: CommonScanSpec {
            filter,
            join,
            ..common
        },
        files: vec![],
    })
}

/// `filter` is the filter [`WherePlacement::of_plan`] placed in this leg's fan-out.
pub(super) fn build_side_fan_out_sql(
    side: &ResolvedJoinSide,
    columns: &Emitted,
    filter: Option<String>,
    context: &PushdownContext<'_>,
) -> Result<String, UdfError> {
    let projection = columns.projection();
    // Only a leg an outer join NULL-pads gets here without files. It has no shard to scan.
    if side.scan.files.is_empty() {
        return Ok(empty_pushdown_sql(&projection));
    }

    let shards = shard_side(side, context);
    let spec = join_fan_out_scan_spec(side, filter, None, context)?;
    Ok(build_scan_driving_sql(
        &spec,
        &shards,
        &projection,
        None,
        None,
    ))
}

/// Binds by the (relation alias, column) pair: `ORDER BY b.ID` never binds to a projected
/// `a.ID`, which carries the other leg's values.
fn bound_sort_key(key: &ParsedSortKey, projection: &[ProjectedColumn]) -> Option<SortKey> {
    let ParsedSortKey::Column(key) = key else {
        return None;
    };
    projection
        .iter()
        .any(|projected| matches!(&projected.item, ProjectionItem::Column(column) if *column == key.column))
        .then(|| key.clone())
}

struct BroadcastWindowPlacement {
    shard_cap: Option<u64>,
    shard_order_by: Vec<SortKey>,
    merge_cap: Option<u64>,
    wrapper: Option<(Vec<ParsedSortKey>, Option<u64>, u64)>,
}

/// `None` declines the pair: the window itself requires the N-scan, or an `Ordered` key is absent
/// from `projection`.
fn place_broadcast_window(
    window: JoinWindowPlan,
    projection: &[ProjectedColumn],
) -> Option<BroadcastWindowPlacement> {
    match window {
        JoinWindowPlan::Unbounded => Some(BroadcastWindowPlacement {
            shard_cap: None,
            shard_order_by: Vec::new(),
            merge_cap: None,
            wrapper: None,
        }),
        JoinWindowPlan::BareLimit(n) => Some(BroadcastWindowPlacement {
            shard_cap: Some(n),
            shard_order_by: Vec::new(),
            merge_cap: Some(n),
            wrapper: None,
        }),
        JoinWindowPlan::Ordered {
            keys,
            limit,
            offset,
        } => {
            // Only now is there a projection to check: the wrapper's ORDER BY binds against
            // emitted columns and this path appends no hidden ones.
            let bound_keys = keys
                .iter()
                .map(|key| bound_sort_key(key, projection))
                .collect::<Option<Vec<SortKey>>>()?;
            let (shard_cap, shard_order_by) = match (offset, limit) {
                (0, Some(n)) => (Some(n), bound_keys),
                _ => (None, Vec::new()),
            };
            Some(BroadcastWindowPlacement {
                shard_cap,
                shard_order_by,
                merge_cap: None,
                wrapper: Some((keys, limit, offset)),
            })
        }
        JoinWindowPlan::BroadcastUnservable => None,
    }
}

/// The scan spec of a broadcast `pair`. The fact leg is sharded; the dimension's full file list
/// rides once in the common blob's [`JoinSpec`], so every shard joins node-locally with no
/// exchange. Each leg carries its own storage because a vended credential is scoped to its table.
/// The join block names each relation by the alias its leg was rendered with, so the scan binds
/// every qualified column to the leg that owns it.
fn pair_scan_spec(
    sides: &[ResolvedJoinSide],
    pair: &LegGroup,
    condition: String,
    filter: Option<String>,
    post_join_limit: Option<u64>,
    post_join_order_by: Vec<SortKey>,
    context: &PushdownContext<'_>,
) -> Result<ScanSpec, UdfError> {
    let (fact_leg, dimension_leg) = (pair.sharded, pair.broadcast[0]);
    let dimension = &sides[dimension_leg];
    let join = JoinSpec {
        table_root: dimension.scan.table_root.clone(),
        files: relativize_files_to_root(dimension.scan.files.clone(), &dimension.scan.table_root),
        logical_schema: dimension.scan.logical_schema.clone(),
        name_mapping: dimension.scan.name_mapping.clone(),
        join_type: pair.join_type.clone(),
        fact_alias: relation_alias(fact_leg),
        dimension_alias: relation_alias(dimension_leg),
        condition,
        post_join_limit,
        post_join_order_by,
        partition_columns: dimension.scan.partition_columns.clone(),
        storage: context.scan_storage(&dimension.scan.effective_storage)?,
    };
    join_fan_out_scan_spec(&sides[fact_leg], filter, Some(join), context)
}

/// The row fan-out of a broadcast `pair`, `Ok(None)` when [`place_broadcast_window`] declines.
/// The window always applies after the join; [`place_broadcast_window`] decides where it lands.
pub(in super::super) fn build_pair_fan_out_sql(
    sides: &[ResolvedJoinSide],
    pair: &LegGroup,
    rendered: &RenderedJoinPushdown,
    context: &PushdownContext<'_>,
) -> Result<Option<String>, UdfError> {
    let Some(placement) = place_broadcast_window(rendered.window.clone(), &rendered.projection)
    else {
        return Ok(None);
    };

    let shards = shard_side(&sides[pair.sharded], context);
    let spec = pair_scan_spec(
        sides,
        pair,
        rendered.condition.clone(),
        rendered.filter.clone(),
        placement.shard_cap,
        placement.shard_order_by,
        context,
    )?;

    let fan_out = build_scan_driving_sql(
        &spec,
        &shards,
        &rendered.projection,
        placement.merge_cap,
        None,
    );

    let Some((keys, limit, offset)) = placement.wrapper else {
        return Ok(Some(fan_out));
    };
    Ok(Some(wrap_declined_order_by(
        &fan_out,
        &projection_items(&rendered.projection),
        rendered.projection.len(),
        &keys,
        limit,
        offset,
    )))
}

fn join_group_by(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    naming: &LegNaming,
) -> Result<Option<String>, UdfError> {
    let keys = match pushdown.group_by() {
        keys if !keys.is_empty() => keys,
        // Exasol may strip every aggregate from a single-group select list (#627).
        _ if pushdown.aggregation_type() == Some(AggregationType::SingleGroup) => {
            return Ok(Some("()".to_string()));
        }
        _ => return Ok(None),
    };
    let parts = keys
        .iter()
        .map(|key| naming.render(key, legs))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(parts.join(", ")))
}

fn join_having(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    naming: &LegNaming,
) -> Result<Option<String>, UdfError> {
    pushdown
        .having()
        .map(|having| naming.render(having, legs))
        .transpose()
}

fn join_order_by(
    pushdown: &PushdownRequest,
    legs: &JoinLegs,
    naming: &LegNaming,
) -> Result<Option<String>, UdfError> {
    let elements = pushdown.order_by();
    if elements.is_empty() {
        return Ok(None);
    }
    let parts = elements
        .iter()
        .map(|element| {
            let rendered = naming.render(&element.expression, legs)?;
            Ok(render_ordered(
                &rendered,
                element.ascending,
                element.nulls_last,
            ))
        })
        .collect::<Result<Vec<_>, UdfError>>()?;
    Ok(Some(parts.join(", ")))
}

/// The N-scan fallback at N = 1: Exasol computes the request over the raw fan-out. The wrapper's
/// WHERE is `placement`'s wrapper part, and the fan-out emits only the columns the wrapper reads,
/// so a conjunct the scan applies adds none.
pub(in super::super) fn build_qualified_single_table_fallback_sql<E: Clone + Into<FileEntry>>(
    request: &AdapterRequest,
    pushdown: &PushdownRequest,
    fan_out: CommonScanSpec,
    columns: &ColumnTypes,
    shards: &Shards<E>,
    placement: &WherePlacement,
    context: &PushdownContext<'_>,
) -> Result<String, UdfError> {
    let legs = JoinLegs::for_single_scan(request);
    let alias = legs.leg_alias(0);
    let emitted = single_table_emission(request, pushdown, placement, columns)?;
    let naming = LegNaming::relations(1);

    let OuterWrapperClauses { select, trailing } = outer_wrapper_clauses(
        pushdown,
        &legs,
        std::slice::from_ref(&emitted),
        &naming,
        context,
    )?;

    let fan_out = build_scan_driving_sql(
        &ScanSpec {
            common: fan_out,
            files: vec![],
        },
        shards,
        &emitted.projection(),
        None,
        None,
    );

    let where_clause = placement
        .wrapper()
        .map(|tree| naming.render(tree, &legs))
        .transpose()?;

    let mut sql = format!(
        "SELECT {select} FROM ({fan_out}) AS {}",
        quote_ident(&alias)
    );
    if let Some(clause) = &where_clause {
        sql.push_str(&format!(" WHERE {clause}"));
    }
    sql.push_str(&trailing);
    Ok(sql)
}

/// The qualified single-table wrapper over a fan-out that applies the pushed part of the WHERE.
/// The fan-out ships every row, so its columns narrow to what the wrapper reads (#160).
pub(in super::super) fn qualified_single_table_fallback_pushdown(
    request: &AdapterRequest,
    pushdown: &PushdownRequest,
    base: &CommonScanSpec,
    placement: &WherePlacement,
    shards: &Shards,
    columns: &ColumnTypes,
    context: &PushdownContext<'_>,
) -> Result<Json, UdfError> {
    let fan_out = CommonScanSpec {
        filter: placement.scan_filter(0),
        limit: None,
        order_by: Vec::new(),
        aggregates: None,
        group_keys: None,
        distinct: false,
        ..base.clone()
    };
    let sql = build_qualified_single_table_fallback_sql(
        request, pushdown, fan_out, columns, shards, placement, context,
    )?;
    Ok(pushdown_response(sql))
}

/// The empty relation of a request whose scan has no file: one empty subquery per leg, exposing
/// the columns the leg's fan-out would emit, so the wrapper over it is the non-empty wrapper.
pub(in super::super) struct EmptyRelation {
    legs: JoinLegs,
    emitted: Vec<Emitted>,
}

impl EmptyRelation {
    pub(in super::super) fn single_scan(request: &AdapterRequest, emitted: Emitted) -> Self {
        Self {
            legs: JoinLegs::for_single_scan(request),
            emitted: vec![emitted],
        }
    }

    pub(super) fn join(join: &DetectedJoin, emitted: Vec<Emitted>) -> Self {
        Self {
            legs: join.legs(),
            emitted,
        }
    }

    pub(in super::super) fn pushdown(
        &self,
        pushdown: &PushdownRequest,
        context: &PushdownContext<'_>,
    ) -> Result<String, UdfError> {
        let OuterWrapperClauses { select, trailing } = outer_wrapper_clauses(
            pushdown,
            &self.legs,
            &self.emitted,
            &LegNaming::relations(self.emitted.len()),
            context,
        )?;
        let from = self
            .emitted
            .iter()
            .enumerate()
            .map(|(leg, cols)| {
                let nulls = cols
                    .columns()
                    .iter()
                    .map(|(column, column_type)| {
                        format!(
                            "CAST(NULL AS {}) AS {}",
                            column_type.exa_type,
                            quote_ident(&column.name)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "(SELECT {nulls} FROM DUAL WHERE 1=0) AS {}",
                    quote_ident(&self.legs.leg_alias(leg))
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("SELECT {select} FROM {from}{trailing}"))
    }
}

#[cfg(test)]
#[path = "sql_builders_tests.rs"]
mod tests;
