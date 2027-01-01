use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result, ScalarValue, plan_err};
use datafusion::logical_expr::expr::{Between, Case, Cast, InList, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::{comparison_coercion, type_union_coercion};
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Projection, Window,
};
use datafusion::optimizer::AnalyzerRule;

use crate::analyzer::cast_legality::{CastKeyword, refuse_spark_illegal_cast};
use crate::ansi::spark_ansi_enabled_from_options;
use crate::instant_ts::{is_staged, ntz_timestamp_type, staged_comparison};
use crate::spark_string_timestamp::is_string_type;
use crate::spark_type_planner::is_written_keyword;
use crate::timestamp_type::spark_timestamp_type_from_options;

const STAGING_CALLS: [&str; 3] = ["to_timestamp", "try_to_timestamp", "make_timestamp"];

#[derive(Debug, Default)]
struct SparkWallInstantOperands;

#[allow(clippy::missing_errors_doc)]
pub fn insert_wall_instant_operands_before_coercion(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let Some(position) = rules
        .iter()
        .position(|rule| rule.name() == "spark_timestamp_unit_widen")
        .or_else(|| rules.iter().position(|rule| rule.name() == "type_coercion"))
    else {
        return plan_err!(
            "the wall and instant operand rule requires the default type_coercion analyzer rule"
        );
    };
    rules.insert(position, Arc::new(SparkWallInstantOperands));
    Ok(rules)
}

impl AnalyzerRule for SparkWallInstantOperands {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if !spark_timestamp_type_from_options(config).is_ntz() {
            return Ok(plan);
        }
        let strings = !spark_ansi_enabled_from_options(config);
        plan.transform_up_with_subqueries(|node| match windowed_keys(node, strings)? {
            Transformed {
                data,
                transformed: false,
                ..
            } => operands_node(data, strings),
            moved => Ok(moved),
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "spark_wall_instant_operands"
    }
}

fn operands_node(plan: LogicalPlan, strings: bool) -> Result<Transformed<LogicalPlan>> {
    plan.apply_expressions(refuse_numeric_keyword_casts)?;
    if matches!(plan, LogicalPlan::Values(_)) {
        return Ok(Transformed::no(plan));
    }
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let projection = matches!(plan, LogicalPlan::Projection(_));
    let aggregate = matches!(plan, LogicalPlan::Aggregate(_));
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let kept = hoisted_between(projection, aggregate, &expr, &schema);
        let beside = if strings {
            fallbacks_beside_text(&expr, &schema)
        } else {
            Vec::new()
        };
        let rewritten = expr.transform_down_up(
            |node| Ok(staged(node, strings, &beside, &schema)),
            |node| {
                Ok(
                    if kept.as_ref() == Some(&node) || declined(&node, strings, &beside, &schema) {
                        Transformed::no(node)
                    } else {
                        operand(node, strings, &schema)
                    },
                )
            },
        )?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    if transformed.transformed {
        transformed.map_data(LogicalPlan::recompute_schema)
    } else {
        Ok(transformed)
    }
}

fn windowed_keys(plan: LogicalPlan, strings: bool) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Window(window) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let schema = window.input.schema();
    let mut keys: Vec<(Expr, String)> = Vec::new();
    let mut exprs = Vec::with_capacity(window.window_expr.len());
    let mut changed = false;
    for expr in &window.window_expr {
        let name = expr.schema_name().to_string();
        let keyed = expr.clone().transform(|node| {
            let Expr::WindowFunction(mut function) = node else {
                return Ok(Transformed::no(node));
            };
            let mut moved = false;
            for key in &mut function.params.partition_by {
                if let Some(column) = key_column(key, &mut keys, strings, schema) {
                    *key = column;
                    moved = true;
                }
            }
            for sort in &mut function.params.order_by {
                if let Some(column) = key_column(&sort.expr, &mut keys, strings, schema) {
                    sort.expr = column;
                    moved = true;
                }
            }
            Ok(Transformed::new_transformed(
                Expr::WindowFunction(function),
                moved,
            ))
        })?;
        changed |= keyed.transformed;
        exprs.push(keyed.data.alias_if_changed(name)?);
    }
    if !changed {
        return Ok(Transformed::no(plan));
    }
    let mut below: Vec<Expr> = schema
        .iter()
        .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
        .collect();
    below.extend(keys.into_iter().map(|(key, name)| key.alias(name)));
    let below = LogicalPlan::Projection(Projection::try_new(below, Arc::clone(&window.input))?);
    let below = operands_node(below, strings)?.data;
    let windowed = LogicalPlan::Window(Window::try_new(exprs, Arc::new(below))?);
    let windowed = operands_node(windowed, strings)?.data;
    let above = window
        .schema
        .iter()
        .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
        .collect();
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new(above, Arc::new(windowed))?,
    )))
}

fn key_column(
    key: &Expr,
    keys: &mut Vec<(Expr, String)>,
    strings: bool,
    schema: &DFSchema,
) -> Option<Expr> {
    let operands = comparison_operands(key, strings, schema)?;
    if !wall_meets_instant(operands, schema)? {
        return None;
    }
    let name = key.schema_name().to_string();
    if !keys.iter().any(|(_, known)| known == &name) {
        keys.push((key.clone(), name.clone()));
    }
    Some(Expr::Column(Column::new_unqualified(name)))
}

fn hoisted_between(
    projection: bool,
    aggregate: bool,
    expr: &Expr,
    schema: &DFSchema,
) -> Option<Expr> {
    let peeled = match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    let between = match peeled {
        Expr::Between(_) if projection => peeled,
        Expr::AggregateFunction(function) if aggregate => function.params.filter.as_deref()?,
        _ => return None,
    };
    let Expr::Between(parts) = between else {
        return None;
    };
    if matches!(
        parts.expr.as_ref(),
        Expr::Column(_) | Expr::OuterReferenceColumn(..) | Expr::Literal(..)
    ) {
        return None;
    }
    let between = coalesced_fallbacks(between, schema)?;
    let Expr::Between(parts) = &between else {
        return None;
    };
    let strings = [parts.low.as_ref(), parts.high.as_ref()]
        .into_iter()
        .any(|bound| {
            bound
                .get_type(schema)
                .is_ok_and(|bound| crate::spark_string_timestamp::is_string_type(&bound))
        });
    let subject = parts.expr.get_type(schema).ok()?;
    let compared = |bound: &Expr| {
        let bound = bound.get_type(schema).ok()?;
        comparison_coercion(&subject, &bound)
    };
    let alike = compared(parts.low.as_ref()) == compared(parts.high.as_ref());
    (!strings && alike).then_some(between)
}

fn coalesced_fallbacks(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    expr.clone()
        .transform_up(|node| {
            let rewritten = match &node {
                Expr::ScalarFunction(function) => coalesced(function, schema),
                _ => None,
            };
            Ok(match rewritten {
                Some(rewritten) => Transformed::yes(rewritten),
                None => Transformed::no(node),
            })
        })
        .data()
        .ok()
}

fn operand(expr: Expr, strings: bool, schema: &DFSchema) -> Transformed<Expr> {
    let rewritten = match &expr {
        Expr::Between(between) => halves(between, schema),
        Expr::InList(in_list) if strings => compared_as_strings(in_list, schema),
        Expr::ScalarFunction(function) => {
            coalesced(function, schema).or_else(|| nulled(function, schema))
        }
        _ => None,
    };
    match rewritten {
        Some(rewritten) => Transformed::yes(rewritten),
        None => Transformed::no(expr),
    }
}

fn nulled(function: &ScalarFunction, schema: &DFSchema) -> Option<Expr> {
    let [first, second] = function.args.as_slice() else {
        return None;
    };
    if function.func.name() != "nullif"
        || !is_wall(first, schema)
        || !second
            .get_type(schema)
            .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
    {
        return None;
    }
    Some(Expr::Case(Case::new(
        None,
        vec![(
            Box::new(first.clone().eq(second.clone())),
            Box::new(Expr::Literal(ScalarValue::Null, None)),
        )],
        Some(Box::new(first.clone())),
    )))
}

fn holds_text(expr: &Expr, schema: &DFSchema) -> bool {
    let fallback = |node: &Expr| {
        matches!(node, Expr::ScalarFunction(function)
            if matches!(function.func.name(), "nvl" | "ifnull"))
    };
    fallback(expr)
        && expr
            .exists(|node| {
                Ok(fallback(node)
                    && node.apply_children(|argument| {
                        Ok(
                            if !fallback(argument)
                                && argument
                                    .get_type(schema)
                                    .is_ok_and(|data_type| is_string_type(&data_type))
                            {
                                TreeNodeRecursion::Stop
                            } else {
                                TreeNodeRecursion::Continue
                            },
                        )
                    })? == TreeNodeRecursion::Stop)
            })
            .unwrap_or(false)
}

fn halves(between: &Between, schema: &DFSchema) -> Option<Expr> {
    let operands = [
        between.expr.as_ref(),
        between.low.as_ref(),
        between.high.as_ref(),
    ];
    if !wall_meets_instant(operands, schema)?
        || (between.expr.is_volatile() && !super::wall_fold::cast_volatile_only(&between.expr))
    {
        return None;
    }
    let subject_wall = is_wall(&between.expr, schema);
    let half = |op: Operator, bound: &Expr| {
        Expr::BinaryExpr(BinaryExpr::new(
            between.expr.clone(),
            op,
            Box::new(typed_bound(bound, subject_wall, schema)),
        ))
    };
    let within = Expr::BinaryExpr(BinaryExpr::new(
        Box::new(half(Operator::GtEq, &between.low)),
        Operator::And,
        Box::new(half(Operator::LtEq, &between.high)),
    ));
    Some(if between.negated {
        Expr::Not(Box::new(within))
    } else {
        within
    })
}

fn typed_bound(bound: &Expr, subject_wall: bool, schema: &DFSchema) -> Expr {
    let text = bound
        .get_type(schema)
        .is_ok_and(|data_type| is_string_type(&data_type));
    if subject_wall && text {
        crate::timestamp_ntz_cast::session_wall_cast(bound.clone())
    } else if subject_wall
        && bound
            .get_type(schema)
            .is_ok_and(|data_type| data_type == DataType::Date32)
    {
        Expr::Cast(Cast::new(Box::new(bound.clone()), ntz_timestamp_type()))
    } else {
        bound.clone()
    }
}

fn compared_as_strings(in_list: &InList, schema: &DFSchema) -> Option<Expr> {
    let operands = std::iter::once(in_list.expr.as_ref()).chain(in_list.list.iter());
    let mut timestamps = false;
    let mut string_literal = false;
    for operand in operands {
        match operand.get_type(schema).ok()? {
            DataType::Timestamp(_, _) => timestamps = true,
            DataType::Null => {}
            string if is_string_type(&string) => {
                string_literal |= matches!(operand, Expr::Literal(value, _) if !value.is_null());
            }
            _ => return None,
        }
    }
    if !(timestamps && string_literal) {
        return None;
    }
    let as_string = |operand: &Expr| match operand.get_type(schema) {
        Ok(DataType::Timestamp(_, _)) => {
            Expr::Cast(Cast::new(Box::new(operand.clone()), DataType::Utf8))
        }
        _ => operand.clone(),
    };
    Some(Expr::InList(InList::new(
        Box::new(as_string(&in_list.expr)),
        in_list.list.iter().map(as_string).collect(),
        in_list.negated,
    )))
}

fn is_keyword_cast(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
            if is_written_keyword(field)
    )
}

fn is_wall(expr: &Expr, schema: &DFSchema) -> bool {
    is_keyword_cast(expr)
        || expr
            .get_type(schema)
            .is_ok_and(|data_type| data_type == ntz_timestamp_type())
}

fn is_coerced_wall(expr: &Expr, schema: &DFSchema) -> bool {
    matches!(expr, Expr::Cast(Cast { expr: wall, field })
        if crate::instant_ts::is_ltz_timestamp(field.data_type())
            && !crate::spark_type_planner::is_written_field(field)
            && wall.get_type(schema).is_ok_and(|data_type| data_type == ntz_timestamp_type()))
}

fn refuse_numeric_keyword_casts(expr: &Expr) -> Result<TreeNodeRecursion> {
    expr.apply(|node| {
        let (keyword, inner, target) = match node {
            Expr::Cast(cast) => (
                CastKeyword::Cast,
                cast.expr.as_ref(),
                cast.field.data_type(),
            ),
            Expr::TryCast(cast) => (
                CastKeyword::TryCast,
                cast.expr.as_ref(),
                cast.field.data_type(),
            ),
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        if is_keyword_cast(inner) {
            refuse_spark_illegal_cast(keyword, inner, &ntz_timestamp_type(), target)?;
        }
        Ok(TreeNodeRecursion::Continue)
    })
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

fn holds_staging_call(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarFunction(function) if STAGING_CALLS.contains(&function.func.name())
        ))
    })
    .unwrap_or(false)
}

fn comparison_operands<'a>(
    expr: &'a Expr,
    strings: bool,
    schema: &DFSchema,
) -> Option<Vec<&'a Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(*op) => {
            Some(vec![left.as_ref(), right.as_ref()])
        }
        Expr::InList(in_list) if !(strings && compared_as_strings(in_list, schema).is_some()) => {
            Some(
                std::iter::once(in_list.expr.as_ref())
                    .chain(in_list.list.iter())
                    .collect(),
            )
        }
        Expr::Between(between) => Some(vec![
            between.expr.as_ref(),
            between.low.as_ref(),
            between.high.as_ref(),
        ]),
        _ => None,
    }
}

fn is_fallback(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(function)
        if matches!(function.func.name(), "nvl" | "ifnull"))
}

fn results(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Case(case) => case
            .when_then_expr
            .iter()
            .map(|(_, then)| then.as_ref())
            .chain(case.else_expr.as_deref())
            .collect(),
        Expr::ScalarFunction(function) => match function.func.name() {
            "nvl2" | "if" => function.args.iter().skip(1).collect(),
            "nvl" | "ifnull" | "coalesce" => function.args.iter().collect(),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

fn yields_text(expr: &Expr, schema: &DFSchema) -> bool {
    let expr = match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    let branches = results(expr);
    if branches.is_empty() {
        return expr
            .get_type(schema)
            .is_ok_and(|data_type| is_string_type(&data_type));
    }
    branches
        .into_iter()
        .any(|branch| yields_text(branch, schema))
}

fn fallbacks_beside_text(expr: &Expr, schema: &DFSchema) -> Vec<Expr> {
    let mut beside = Vec::new();
    let _ = expr.apply(|node| {
        let branches = results(node);
        if branches.iter().any(|branch| yields_text(branch, schema)) {
            beside.extend(
                branches
                    .into_iter()
                    .filter(|branch| is_fallback(branch))
                    .cloned(),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    });
    beside
}

fn declined(expr: &Expr, strings: bool, beside: &[Expr], schema: &DFSchema) -> bool {
    strings && (beside.contains(expr) || (is_fallback(expr) && yields_text(expr, schema)))
}

fn staged(expr: Expr, strings: bool, beside: &[Expr], schema: &DFSchema) -> Transformed<Expr> {
    if is_staged(&expr)
        || holds_text(&expr, schema)
        || tested_apart_from_walls(&expr, schema)
        || declined(&expr, strings, beside, schema)
    {
        return Transformed::new(expr, false, TreeNodeRecursion::Jump);
    }
    let Some(operands) = comparison_operands(&expr, strings, schema) else {
        return Transformed::no(expr);
    };
    if !operands.iter().any(|operand| holds_staging_call(operand))
        || !operands
            .iter()
            .any(|operand| is_wall(operand, schema) || is_coerced_wall(operand, schema))
    {
        return Transformed::no(expr);
    }
    let marked = staged_comparison(expr, schema);
    Transformed::new(marked, true, TreeNodeRecursion::Jump)
}

fn tested_apart_from_walls(expr: &Expr, schema: &DFSchema) -> bool {
    let Expr::ScalarFunction(function) = expr else {
        return false;
    };
    let [tested, branches @ ..] = function.args.as_slice() else {
        return false;
    };
    function.func.name() == "nvl2"
        && tested
            .get_type(schema)
            .is_ok_and(|data_type| type_union_coercion(&data_type, &ntz_timestamp_type()).is_none())
        && branches.iter().any(|branch| {
            branch
                .get_type(schema)
                .is_ok_and(|data_type| is_string_type(&data_type))
        })
}

fn coalesced(function: &ScalarFunction, schema: &DFSchema) -> Option<Expr> {
    if !matches!(function.func.name(), "nvl" | "ifnull") || function.args.len() != 2 {
        return None;
    }
    let mut timestamps = false;
    for argument in &function.args {
        match argument.get_type(schema).ok()? {
            DataType::Timestamp(_, _) => timestamps = true,
            DataType::Null => {}
            _ => return None,
        }
    }
    timestamps.then(|| {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            datafusion::functions::core::coalesce(),
            function.args.clone(),
        ))
    })
}

fn wall_meets_instant<'e>(
    operands: impl IntoIterator<Item = &'e Expr>,
    schema: &DFSchema,
) -> Option<bool> {
    let mut walls = false;
    let mut instants = false;
    for operand in operands {
        let data_type = operand.get_type(schema).ok()?;
        if is_wall(operand, schema) || matches!(data_type, DataType::Timestamp(_, None)) {
            walls = true;
        } else if matches!(data_type, DataType::Timestamp(_, Some(_))) {
            instants = true;
        }
    }
    Some(walls && instants)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Array, AsArray, Int32Array, RecordBatch, TimestampMicrosecondArray,
    };
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::optimizer::Analyzer;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;
    use crate::instant_ts::{ltz_timestamp_type, ntz_timestamp_type};
    use crate::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

    const OVERLAP_WALL: i64 = 1_730_595_600_000_000;
    const OVERLAP_INSTANT: i64 = 1_730_611_800_000_000;

    fn context(session_type: SparkTimestampType, ansi: bool) -> SessionContext {
        let config = crate::session_time_zone::with_session_time_zone(
            SessionConfig::new(),
            "America/New_York",
        );
        let config = with_spark_timestamp_type(config, session_type);
        let config = crate::ansi::with_spark_ansi_config(config, ansi);
        let rules = crate::analyzer_rules_with_higher_order_preparation(Analyzer::new().rules)
            .unwrap_or_else(|error| panic!("seat the preparation: {error}"));
        let mut rules = insert_wall_instant_operands_before_coercion(rules)
            .unwrap_or_else(|error| panic!("seat the rule: {error}"));
        rules.extend(crate::analyzer_rules());
        let state = SessionStateBuilder::new()
            .with_type_planner(crate::spark_type_planner())
            .with_config(config)
            .with_default_features()
            .with_analyzer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        crate::register_all(&ctx);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("n", ntz_timestamp_type(), false),
            Field::new("l", ltz_timestamp_type(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(TimestampMicrosecondArray::from(vec![OVERLAP_WALL])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![OVERLAP_INSTANT]).with_timezone("UTC"),
                ),
            ],
        )
        .unwrap_or_else(|error| panic!("batch: {error}"));
        ctx.register_batch("t", batch)
            .unwrap_or_else(|error| panic!("register: {error}"));
        ctx
    }

    async fn answer(ctx: &SessionContext, sql: &str) -> (DataType, Option<bool>) {
        let batches = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let column = batches[0].column(0);
        let kind = column.data_type().clone();
        let value = column
            .as_boolean_opt()
            .and_then(|values| (!values.is_null(0)).then(|| values.value(0)));
        (kind, value)
    }

    #[tokio::test]
    async fn an_in_list_with_a_string_literal_compares_strings_with_ansi_off() {
        let sql = "SELECT n IN ('2024-11-03 01:00:00.000', l) FROM t";
        let off = context(SparkTimestampType::Ntz, false);
        assert_eq!(answer(&off, sql).await, (DataType::Boolean, Some(false)));
        let on = context(SparkTimestampType::Ntz, true);
        assert_eq!(answer(&on, sql).await, (DataType::Boolean, Some(true)));
    }

    #[tokio::test]
    async fn a_wall_beside_to_timestamp_keeps_the_utc_wall_road() {
        let ctx = context(SparkTimestampType::Ntz, false);
        for sql in [
            "SELECT n = to_timestamp('2024-11-03 01:00:00 UTC') FROM t",
            "SELECT n IN (to_timestamp('2024-11-03 01:00:00 UTC'), l) FROM t",
            "SELECT n BETWEEN to_timestamp('2024-11-03 01:00:00 UTC') AND l FROM t",
        ] {
            assert_eq!(
                answer(&ctx, sql).await,
                (DataType::Boolean, Some(true)),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn a_between_of_a_wall_and_an_instant_judges_each_half() {
        let ctx = context(SparkTimestampType::Ntz, false);
        let sql = "SELECT n BETWEEN '2024-11-03 03:00:00 UTC' AND l FROM t";
        assert_eq!(answer(&ctx, sql).await, (DataType::Boolean, Some(false)));
    }

    async fn analyzed(ctx: &SessionContext, sql: &str) -> String {
        let state = ctx.state();
        let plan = state
            .create_logical_plan(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        crate::analyze_eagerly(&state, plan)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .display_indent()
            .to_string()
    }

    #[tokio::test]
    async fn an_nvl_of_timestamps_turns_into_coalesce() {
        let ctx = context(SparkTimestampType::Ntz, false);
        for (sql, coalesced) in [
            ("SELECT nvl(n, l) FROM t", true),
            ("SELECT ifnull(l, n) FROM t", true),
            ("SELECT nvl(l, l) FROM t", true),
            ("SELECT nvl(n, n) FROM t", true),
            ("SELECT ifnull(l, l) FROM t", true),
            ("SELECT nvl(NULL, n) FROM t", true),
            ("SELECT nvl(l, '2024-11-03 01:00:00') FROM t", false),
            ("SELECT nvl(id, id) FROM t", false),
        ] {
            let plan = analyzed(&ctx, sql).await;
            assert_eq!(plan.contains("coalesce("), coalesced, "{sql}: {plan}");
        }
    }

    #[tokio::test]
    async fn an_nvl_compared_with_a_wall_turns_into_coalesce() {
        let ctx = context(SparkTimestampType::Ntz, false);
        for (sql, coalesced) in [
            ("SELECT n > nvl(l, l) FROM t", true),
            ("SELECT ifnull(l, l) = n FROM t", true),
            ("SELECT n IN (nvl(l, l), l) FROM t", true),
            ("SELECT id FROM t WHERE n BETWEEN ifnull(l, l) AND l", true),
            ("SELECT l > nvl(l, l) FROM t", true),
        ] {
            let plan = analyzed(&ctx, sql).await;
            assert_eq!(plan.contains("coalesce("), coalesced, "{sql}: {plan}");
        }
    }

    #[tokio::test]
    async fn an_nvl_holding_text_beside_a_wall_keeps_its_plan() {
        let text = "'2024-11-03 01:00:00'";
        for ansi in [false, true] {
            let ctx = context(SparkTimestampType::Ntz, ansi);
            for predicate in [
                format!("n > nvl(l, {text})"),
                format!("n IN (ifnull(l, {text}), l)"),
                format!("n BETWEEN nvl(l, {text}) AND l"),
            ] {
                for sql in [
                    format!("SELECT {predicate} AS b FROM t"),
                    format!("SELECT id FROM t WHERE {predicate}"),
                ] {
                    let plan = analyzed(&ctx, &sql).await;
                    assert!(!plan.contains("coalesce("), "{ansi}: {sql}: {plan}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_hoisted_between_with_a_wall_bound_and_an_instant_bound_judges_each_half() {
        let ctx = context(SparkTimestampType::Ntz, false);
        let subject = "n - INTERVAL '238 days' + INTERVAL '150 minutes'";
        let between = format!(
            "{subject} BETWEEN l - INTERVAL '365 days' AND CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ)"
        );
        for sql in [
            format!("SELECT {between} AS b FROM t"),
            format!("SELECT ({between}) IS TRUE AS b FROM t"),
        ] {
            assert_eq!(
                answer(&ctx, &sql).await,
                (DataType::Boolean, Some(false)),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn a_hoisted_between_reads_an_nvl_of_timestamps_as_coalesce() {
        let ctx = context(SparkTimestampType::Ntz, false);
        for fallback in ["nvl", "ifnull", "coalesce"] {
            let between = format!("TRY_CAST(l AS TIMESTAMP) BETWEEN {fallback}(l, l) AND l");
            for sql in [
                format!("SELECT {between} AS b FROM t"),
                format!("SELECT count(*) FILTER (WHERE {between}) AS c FROM t"),
            ] {
                let plan = analyzed(&ctx, &sql).await;
                assert!(plan.contains(" BETWEEN "), "{sql}: {plan}");
            }
        }
    }
}
