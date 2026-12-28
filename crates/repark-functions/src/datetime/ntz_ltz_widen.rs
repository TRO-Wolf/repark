use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, DFSchema, Result};
use datafusion::logical_expr::expr::{Between, Case, Cast, InList, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, Distinct, Expr, ExprSchemable, LogicalPlan, Operator, Projection, Union,
};
use datafusion::optimizer::AnalyzerRule;

use crate::instant_ts::is_ltz_timestamp;
use crate::spark_type_planner::is_written_field;
use crate::timestamp_type::spark_timestamp_type_from_options;

const MIXING_FUNCTIONS: [&str; 10] = [
    "coalesce",
    "nvl",
    "ifnull",
    "nvl2",
    "nullif",
    "if",
    "greatest",
    "least",
    "make_array",
    "array",
];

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

struct Scope<'a> {
    schema: &'a DFSchema,
    inputs: &'a [LogicalPlan],
}

fn naive_micros() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn holds_instant_wall(plan: &LogicalPlan, column: &Column) -> bool {
    let Ok(index) = plan.schema().index_of_column(column) else {
        return false;
    };
    match plan {
        LogicalPlan::Projection(projection) => {
            let mut defined = &projection.expr[index];
            while let Expr::Alias(alias) = defined {
                defined = alias.expr.as_ref();
            }
            let beneath = projection.input.schema();
            if let Some(inner) = naive_column(defined, beneath) {
                return holds_instant_wall(&projection.input, inner);
            }
            matches!(defined, Expr::Cast(cast) if cast.field.data_type() == &naive_micros()
                && cast.expr.get_type(beneath).is_ok_and(|source| is_ltz_timestamp(&source)))
        }
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => {
            let Some(input) = plan.inputs().into_iter().next() else {
                return false;
            };
            let (qualifier, field) = input.schema().qualified_field(index);
            holds_instant_wall(input, &Column::new(qualifier.cloned(), field.name()))
        }
        _ => false,
    }
}

fn naive_column<'a>(mut expr: &'a Expr, schema: &DFSchema) -> Option<&'a Column> {
    loop {
        match expr {
            Expr::Column(column) => return Some(column),
            Expr::Cast(cast)
                if cast.field.data_type() == &naive_micros()
                    && cast
                        .expr
                        .get_type(schema)
                        .is_ok_and(|source| source == naive_micros()) =>
            {
                expr = cast.expr.as_ref();
            }
            _ => return None,
        }
    }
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

fn localized_operand(expr: &Expr, scope: &Scope<'_>) -> Option<Expr> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    if !is_ltz_timestamp(cast.field.data_type()) {
        return None;
    }
    if is_null_operand(&cast.expr) {
        return None;
    }
    if let Expr::Cast(wall) = cast.expr.as_ref()
        && wall.field.data_type() == &naive_micros()
        && wall
            .expr
            .get_type(scope.schema)
            .is_ok_and(|source| crate::spark_string_timestamp::is_string_type(&source))
    {
        return Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            crate::instant_ts::to_timestamp_udf(),
            vec![*wall.expr.clone()],
        )));
    }
    if let Some(column) = naive_column(&cast.expr, scope.schema)
        && scope
            .inputs
            .iter()
            .any(|input| holds_instant_wall(input, column))
    {
        return None;
    }
    localized_instant(expr, scope.schema)
}

fn localize_operand(operand: &mut Expr, scope: &Scope<'_>) -> bool {
    match localized_operand(operand, scope) {
        Some(instant) => {
            *operand = instant;
            true
        }
        None => false,
    }
}

fn localize_operands<'a>(
    operands: impl IntoIterator<Item = &'a mut Expr>,
    scope: &Scope<'_>,
) -> bool {
    let mut moved = false;
    for operand in operands {
        moved |= localize_operand(operand, scope);
    }
    moved
}

fn localize_mix(expr: Expr, scope: &Scope<'_>) -> Transformed<Expr> {
    let mut expr = expr;
    let moved = match &mut expr {
        Expr::Case(Case {
            expr: base,
            when_then_expr,
            else_expr,
        }) => {
            let pairs = when_then_expr
                .iter_mut()
                .flat_map(|(when, then)| [when.as_mut(), then.as_mut()]);
            let ends = base.iter_mut().chain(else_expr.iter_mut()).map(Box::as_mut);
            localize_operands(pairs.chain(ends), scope)
        }
        Expr::ScalarFunction(function) if MIXING_FUNCTIONS.contains(&function.func.name()) => {
            localize_operands(function.args.iter_mut(), scope)
        }
        Expr::InList(InList {
            expr: probe, list, ..
        }) => localize_operands(
            std::iter::once(probe.as_mut()).chain(list.iter_mut()),
            scope,
        ),
        Expr::Between(Between {
            expr: probe,
            low,
            high,
            ..
        }) => localize_operands([probe.as_mut(), low.as_mut(), high.as_mut()], scope),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op:
                Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom,
            right,
        }) => localize_operands([left.as_mut(), right.as_mut()], scope),
        _ => false,
    };
    Transformed::new_transformed(expr, moved)
}

fn localize_union(union: Union) -> Result<Transformed<LogicalPlan>> {
    let mut moved = false;
    let mut inputs = Vec::with_capacity(union.inputs.len());
    for input in union.inputs {
        let LogicalPlan::Projection(projection) = input.as_ref() else {
            inputs.push(input);
            continue;
        };
        let beneath = [projection.input.as_ref().clone()];
        let scope = Scope {
            schema: projection.input.schema(),
            inputs: &beneath,
        };
        let name_preserver = NamePreserver::new_for_projection();
        let mut changed = false;
        let mut exprs = Vec::with_capacity(projection.expr.len());
        for expr in &projection.expr {
            let saved_name = name_preserver.save(expr);
            let mut column = match expr {
                Expr::Alias(alias) => alias.expr.as_ref().clone(),
                other => other.clone(),
            };
            if localize_operand(&mut column, &scope) {
                changed = true;
                exprs.push(saved_name.restore(column));
            } else {
                exprs.push(expr.clone());
            }
        }
        if changed {
            moved = true;
            inputs.push(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs,
                Arc::clone(&projection.input),
            )?)));
        } else {
            inputs.push(input);
        }
    }
    let plan = LogicalPlan::Union(Union {
        inputs,
        schema: union.schema,
    });
    if moved {
        plan.recompute_schema().map(Transformed::yes)
    } else {
        Ok(Transformed::no(plan))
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
    if built_ntz && let LogicalPlan::Union(union) = plan {
        return localize_union(union);
    }
    let session_ntz = built_ntz;
    let values = matches!(plan, LogicalPlan::Values(_));
    let strips = !(session_ntz && values);
    let built_ntz = built_ntz && !values;
    let joined = built_ntz && matches!(plan, LogicalPlan::Join(_));
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let inputs: Vec<LogicalPlan> = if built_ntz {
        plan.inputs().into_iter().cloned().collect()
    } else {
        Vec::new()
    };
    let scope = Scope {
        schema: &schema,
        inputs: &inputs,
    };
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| {
            let node = if strips {
                untagged(node, session_ntz, &schema)
            } else {
                Transformed::no(node)
            };
            let node = node.transform_data(|node| Ok(localize_date_trunc(node, &schema)))?;
            if built_ntz {
                node.transform_data(|node| Ok(localize_mix(node, &scope)))
            } else {
                Ok(node)
            }
        })?;
        let rewritten = rewritten.transform_data(|mut key| {
            let moved = joined && localize_operand(&mut key, &scope);
            Ok(Transformed::new_transformed(key, moved))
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
