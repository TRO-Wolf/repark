use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{Between, Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, when};
use datafusion::optimizer::AnalyzerRule;

use crate::instant_ts::is_ltz_timestamp;
use crate::spark_type_planner::is_written_field;
use crate::timestamp_type::spark_timestamp_type_from_options;

#[derive(Debug, Default)]
pub(crate) struct SparkNtzLtzWiden;

#[must_use]
pub(crate) fn ntz_ltz_widen_rule() -> Arc<dyn AnalyzerRule + Send + Sync> {
    Arc::new(SparkNtzLtzWiden)
}

impl AnalyzerRule for SparkNtzLtzWiden {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let built_ntz = spark_timestamp_type_from_options(config).is_ntz();
        plan.transform_up_with_subqueries(|node| localize_node(node, built_ntz))
            .data()
    }

    fn name(&self) -> &'static str {
        "spark_ntz_ltz_widen"
    }
}

pub(super) fn date_trunc_input(timestamp: &DataType) -> Option<DataType> {
    match timestamp {
        DataType::Timestamp(TimeUnit::Microsecond, None) => Some(DataType::Timestamp(
            super::TIMESTAMP_UNIT,
            Some(super::INSTANT_ZONE.into()),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => Some(timestamp.clone()),
        other => super::coerce_to_timestamp_micros(other),
    }
}

fn localized_instant(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    let source = cast.expr.get_type(schema).ok()?;
    if !matches!(source, DataType::Timestamp(TimeUnit::Microsecond, None))
        || !is_ltz_timestamp(cast.field.data_type())
    {
        return None;
    }
    if let Expr::Cast(wall) = cast.expr.as_ref()
        && wall
            .expr
            .get_type(schema)
            .is_ok_and(|instant| &instant == cast.field.data_type())
    {
        return Some(*wall.expr.clone());
    }
    crate::zone_seam::seam_call(*cast.expr.clone(), cast.field.data_type(), false)
}

pub(crate) fn instant_date_trunc(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::ScalarFunction(function) = &expr else {
        return Transformed::no(expr);
    };
    let walled = function.args.get(1).is_some_and(|value| {
        value.get_type(schema).is_ok_and(|data_type| {
            matches!(data_type, DataType::Timestamp(unit, None) if unit != TimeUnit::Nanosecond)
        })
    });
    if function.func.name() != "date_trunc" || function.args.len() != 2 || !walled {
        return Transformed::no(expr);
    }
    let wall = DataType::Timestamp(TimeUnit::Microsecond, None);
    let Ok(walls) = function.args[1].clone().cast_to(&wall, schema) else {
        return Transformed::no(expr);
    };
    let instant = crate::instant_ts::ltz_timestamp_type();
    let Some(seamed) = crate::zone_seam::seam_call(walls, &instant, false) else {
        return Transformed::no(expr);
    };
    let mut args = function.args.clone();
    args[1] = seamed;
    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(&function.func),
        args,
    )))
}

fn localize_date_trunc(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::ScalarFunction(function) = &expr else {
        return Transformed::no(expr);
    };
    if function.func.name() != "date_trunc" || function.args.len() != 2 {
        return Transformed::no(expr);
    }
    let Some(instant) = localized_instant(&function.args[1], schema) else {
        return Transformed::no(expr);
    };
    let mut args = function.args.clone();
    args[1] = instant;
    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(&function.func),
        args,
    )))
}

fn naive_micros() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn is_null_operand(mut expr: &Expr) -> bool {
    loop {
        match expr {
            Expr::Cast(cast) => expr = cast.expr.as_ref(),
            Expr::TryCast(cast) => expr = cast.expr.as_ref(),
            Expr::Literal(scalar, _) => return scalar.is_null(),
            _ => return false,
        }
    }
}

fn read_wall(wall: &Expr, target: &DataType, try_cast: bool, schema: &DFSchema) -> Option<Expr> {
    if !is_ltz_timestamp(target) || is_null_operand(wall) {
        return None;
    }
    if !wall
        .get_type(schema)
        .is_ok_and(|source| source == naive_micros())
    {
        return None;
    }
    if let Expr::Cast(parsed) = wall
        && parsed.field.data_type() == &naive_micros()
        && parsed
            .expr
            .get_type(schema)
            .is_ok_and(|source| crate::spark_string_timestamp::is_string_type(&source))
    {
        return Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            crate::instant_ts::to_timestamp_udf(),
            vec![*parsed.expr.clone()],
        )));
    }
    crate::zone_seam::seam_call(wall.clone(), target, try_cast)
}

fn make_wall(instant: &Expr, target: &DataType, try_cast: bool, schema: &DFSchema) -> Option<Expr> {
    if target != &naive_micros() || is_null_operand(instant) {
        return None;
    }
    if !instant
        .get_type(schema)
        .is_ok_and(|source| is_ltz_timestamp(&source))
    {
        return None;
    }
    Some(crate::timestamp_ntz_cast::timestamp_ntz_cast_expr(
        instant.clone(),
        try_cast,
    ))
}

fn zone_leaves_differ(source: &DataType, target: &DataType) -> Option<bool> {
    match (source, target) {
        (DataType::Struct(sources), DataType::Struct(targets))
            if sources.len() == targets.len() =>
        {
            let mut differ = false;
            for (source, target) in sources.iter().zip(targets.iter()) {
                differ |= zone_leaves_differ(source.data_type(), target.data_type())?;
            }
            Some(differ)
        }
        (DataType::List(source), DataType::List(target))
        | (DataType::LargeList(source), DataType::LargeList(target))
        | (DataType::Map(source, _), DataType::Map(target, _)) => {
            zone_leaves_differ(source.data_type(), target.data_type())
        }
        (DataType::FixedSizeList(source, size), DataType::FixedSizeList(target, other))
            if size == other =>
        {
            zone_leaves_differ(source.data_type(), target.data_type())
        }
        (source, target) if source == target => Some(false),
        (source, target)
            if (source == &naive_micros() && is_ltz_timestamp(target))
                || (is_ltz_timestamp(source) && target == &naive_micros()) =>
        {
            Some(true)
        }
        _ => None,
    }
}

fn seamed_container(value: &Expr, target: &DataType, schema: &DFSchema) -> bool {
    let Ok(source) = value.get_type(schema) else {
        return false;
    };
    let container = matches!(
        source,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _)
    );
    container && zone_leaves_differ(&source, target).unwrap_or(false)
}

fn subtracted_walls(left: &Expr, right: &Expr, schema: &DFSchema) -> Option<Expr> {
    let left_type = left.get_type(schema).ok()?;
    let right_type = right.get_type(schema).ok()?;
    let wall =
        |instant: &Expr| crate::timestamp_ntz_cast::timestamp_ntz_cast_expr(instant.clone(), false);
    let (left, right) = if is_ltz_timestamp(&left_type) && right_type == naive_micros() {
        (wall(left), right.clone())
    } else if left_type == naive_micros() && is_ltz_timestamp(&right_type) {
        (left.clone(), wall(right))
    } else {
        return None;
    };
    Some(Expr::BinaryExpr(BinaryExpr::new(
        Box::new(left),
        Operator::Minus,
        Box::new(right),
    )))
}

fn read_back_wall(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    if !matches!(
        function.func.name(),
        crate::zone_seam::ZONE_SEAM_NAME
            | crate::zone_seam::TRY_ZONE_SEAM_NAME
            | "to_timestamp"
            | "try_to_timestamp"
    ) {
        return None;
    }
    let wall = function.args.first()?;
    (wall.get_type(schema).ok()? == naive_micros()).then(|| wall.clone())
}

fn is_instant_constant(expr: &Expr, schema: &DFSchema) -> bool {
    expr.get_type(schema)
        .is_ok_and(|source| is_ltz_timestamp(&source))
        && !expr.any_column_refs()
        && !expr.is_volatile()
        && !expr
            .exists(|node| {
                Ok(matches!(
                    node,
                    Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
                ))
            })
            .unwrap_or(true)
}

fn made_wall(instant: &Expr) -> Expr {
    crate::timestamp_ntz_cast::timestamp_ntz_cast_expr(instant.clone(), false)
}

fn compared(left: Expr, op: Operator, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
}

fn compared_walls(left: &Expr, op: Operator, right: &Expr, schema: &DFSchema) -> Option<Expr> {
    if !matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    ) {
        return None;
    }
    let instants = compared(left.clone(), op, right.clone());
    if let Some(wall) = read_back_wall(left, schema)
        && is_instant_constant(right, schema)
    {
        return exact_walls(
            compared(wall, op, made_wall(right)),
            right,
            instants,
            schema,
        );
    }
    let wall = read_back_wall(right, schema)?;
    if !is_instant_constant(left, schema) {
        return None;
    }
    exact_walls(compared(made_wall(left), op, wall), left, instants, schema)
}

fn exact_walls(walls: Expr, instant: &Expr, instants: Expr, schema: &DFSchema) -> Option<Expr> {
    let target = instant.get_type(schema).ok()?;
    let read_back = crate::zone_seam::seam_call(made_wall(instant), &target, false)?;
    when(compared(read_back, Operator::Eq, instant.clone()), walls)
        .otherwise(instants)
        .ok()
}

fn between_walls(between: &Between, schema: &DFSchema) -> Option<Expr> {
    let low = compared_walls(&between.expr, Operator::GtEq, &between.low, schema)?;
    let high = compared_walls(&between.expr, Operator::LtEq, &between.high, schema)?;
    let within = compared(low, Operator::And, high);
    Some(if between.negated {
        Expr::Not(Box::new(within))
    } else {
        within
    })
}

fn localize_wall(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let localized = match &expr {
        Expr::Cast(Cast { expr: value, field })
            if seamed_container(value, field.data_type(), schema) =>
        {
            crate::zone_seam::rewrite_zone_seam(&expr, schema)
        }
        Expr::TryCast(TryCast { expr: value, field })
            if seamed_container(value, field.data_type(), schema) =>
        {
            crate::zone_seam::rewrite_zone_seam(&expr, schema)
        }
        Expr::Cast(Cast { expr: value, field }) => {
            read_wall(value, field.data_type(), false, schema)
                .or_else(|| make_wall(value, field.data_type(), false, schema))
        }
        Expr::TryCast(TryCast { expr: value, field }) => {
            read_wall(value, field.data_type(), true, schema)
                .or_else(|| make_wall(value, field.data_type(), true, schema))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Minus,
            right,
        }) => subtracted_walls(left, right, schema),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            compared_walls(left, *op, right, schema)
        }
        Expr::Between(between) => between_walls(between, schema),
        _ => None,
    };
    match localized {
        Some(localized) => Transformed::yes(localized),
        None => Transformed::no(expr),
    }
}

fn untagged(node: Expr, session_ntz: bool, schema: &DFSchema) -> Transformed<Expr> {
    match node {
        Expr::Cast(cast) if is_written_field(&cast.field) => {
            if !session_ntz {
                let data_type = cast.field.data_type().clone();
                return Transformed::yes(Expr::Cast(Cast::new(cast.expr, data_type)));
            }
            let identity = cast
                .expr
                .get_type(schema)
                .is_ok_and(|source| &source == cast.field.data_type());
            if identity {
                Transformed::yes(*cast.expr)
            } else {
                Transformed::no(Expr::Cast(cast))
            }
        }
        Expr::TryCast(cast) if !session_ntz && is_written_field(&cast.field) => {
            let data_type = cast.field.data_type().clone();
            Transformed::yes(Expr::TryCast(TryCast::new(cast.expr, data_type)))
        }
        other => Transformed::no(other),
    }
}

fn localize_node(plan: LogicalPlan, built_ntz: bool) -> Result<Transformed<LogicalPlan>> {
    let values = matches!(plan, LogicalPlan::Values(_));
    let strips = !(built_ntz && values);
    let localizes = built_ntz && !values;
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| {
            let node = if strips {
                untagged(node, built_ntz, &schema)
            } else {
                Transformed::no(node)
            };
            let node = node.transform_data(|node| Ok(localize_date_trunc(node, &schema)))?;
            if localizes {
                node.transform_data(|node| Ok(localize_wall(node, &schema)))
            } else {
                Ok(node)
            }
        })?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    if transformed.transformed {
        transformed.map_data(LogicalPlan::recompute_schema)
    } else {
        Ok(transformed)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray, RecordBatch, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{Field, Schema, TimestampMicrosecondType};
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;
    use crate::instant_ts::{ltz_timestamp_type, ntz_timestamp_type};
    use crate::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

    const GAP_WALL: i64 = 1_710_037_800_000_000;
    const GAP_HOUR_IN_NEW_YORK: i64 = 1_710_054_000_000_000;
    const INSTANT: i64 = 1_704_092_400_000_000;

    fn context(zone: &str, session_type: SparkTimestampType) -> SessionContext {
        let config = crate::session_time_zone::with_session_time_zone(SessionConfig::new(), zone);
        let config = with_spark_timestamp_type(config, session_type);
        let ctx = crate::spark_type_planner::planned_context(config);
        crate::register_all(&ctx);
        for rule in crate::analyzer_rules() {
            ctx.add_analyzer_rule(rule);
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", ntz_timestamp_type(), false),
            Field::new("l", ltz_timestamp_type(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![GAP_WALL])),
                Arc::new(TimestampMicrosecondArray::from(vec![INSTANT]).with_timezone("UTC")),
            ],
        )
        .unwrap();
        ctx.register_batch("t", batch).unwrap();
        ctx
    }

    async fn answers(ctx: &SessionContext, sql: &str) -> (DataType, Vec<i64>) {
        let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
        let kind = batches[0].schema().field(0).data_type().clone();
        let mut values = Vec::new();
        for batch in &batches {
            values.extend(
                batch
                    .column(0)
                    .as_primitive::<TimestampMicrosecondType>()
                    .iter()
                    .flatten(),
            );
        }
        values.sort_unstable();
        (kind, values)
    }

    #[tokio::test]
    async fn date_trunc_of_a_wall_is_an_instant_on_the_session_calendar() {
        for session_type in [SparkTimestampType::Ltz, SparkTimestampType::Ntz] {
            let ctx = context("America/New_York", session_type);
            assert_eq!(
                answers(&ctx, "SELECT date_trunc('HOUR', n) FROM t").await,
                (ltz_timestamp_type(), vec![GAP_HOUR_IN_NEW_YORK]),
                "{session_type:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_wall_only_or_instant_only_union_keeps_its_type() {
        let ctx = context("America/New_York", SparkTimestampType::Ntz);
        assert_eq!(
            answers(&ctx, "SELECT n AS v FROM t UNION ALL SELECT n FROM t").await,
            (ntz_timestamp_type(), vec![GAP_WALL, GAP_WALL])
        );
        assert_eq!(
            answers(&ctx, "SELECT l AS v FROM t UNION ALL SELECT l FROM t").await,
            (ltz_timestamp_type(), vec![INSTANT, INSTANT])
        );
    }
}
