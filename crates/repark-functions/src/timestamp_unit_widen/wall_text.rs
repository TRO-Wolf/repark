use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{Case, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};

use crate::timestamp_type::SparkTimestampTypeConfig;

const SHARED: [&str; 3] = ["coalesce", "nvl", "ifnull"];
const SHARED_AFTER_FIRST: [&str; 2] = ["nvl2", "if"];

const fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub(super) fn keep_walls_on_the_spark_door(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    if config
        .extensions
        .get::<SparkTimestampTypeConfig>()
        .is_none()
    {
        return Ok(plan);
    }
    let mut retyped = false;
    plan.transform_up_with_subqueries(|node| {
        let walled = keep_plan_walls(node)?;
        retyped |= walled.transformed;
        if walled.transformed || !retyped {
            return Ok(walled);
        }
        walled.data.recompute_schema().map(Transformed::yes)
    })
    .data()
}

fn keep_plan_walls(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| Ok(keep_walls(node, &schema)))?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    if transformed.transformed {
        transformed
            .map_data(LogicalPlan::recompute_schema)?
            .map_data(|plan| plan.resolve_lambda_variables().data())
    } else {
        Ok(transformed)
    }
}

fn shared_from(name: &str) -> Option<usize> {
    if SHARED
        .iter()
        .any(|shared| name.eq_ignore_ascii_case(shared))
    {
        Some(0)
    } else if SHARED_AFTER_FIRST
        .iter()
        .any(|shared| name.eq_ignore_ascii_case(shared))
    {
        Some(1)
    } else {
        None
    }
}

fn keep_walls(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let Some(first) = shared_from(func.name()) else {
                return Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args }));
            };
            texts_as_walls(args, first, schema)
                .update_data(|args| Expr::ScalarFunction(ScalarFunction { func, args }))
        }
        Expr::Case(Case {
            expr,
            when_then_expr,
            else_expr,
        }) => {
            let (whens, mut results): (Vec<Box<Expr>>, Vec<Expr>) = when_then_expr
                .into_iter()
                .map(|(when, then)| (when, *then))
                .unzip();
            let has_else = else_expr.is_some();
            results.extend(else_expr.map(|otherwise| *otherwise));
            texts_as_walls(results, 0, schema).update_data(|mut results| {
                let else_expr = if has_else {
                    results.pop().map(Box::new)
                } else {
                    None
                };
                let when_then_expr = whens
                    .into_iter()
                    .zip(results.into_iter().map(Box::new))
                    .collect();
                Expr::Case(Case {
                    expr,
                    when_then_expr,
                    else_expr,
                })
            })
        }
        other => Transformed::no(other),
    }
}

fn texts_as_walls(operands: Vec<Expr>, first: usize, schema: &DFSchema) -> Transformed<Vec<Expr>> {
    let mut types = Vec::with_capacity(operands.len());
    for operand in &operands {
        let Ok(data_type) = operand.get_type(schema) else {
            return Transformed::no(operands);
        };
        types.push(data_type);
    }
    let shared = types.get(first..).unwrap_or_default();
    let zoned = shared
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))));
    let walled = shared
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, None)));
    if zoned || !walled || !shared.iter().any(is_text) {
        return Transformed::no(operands);
    }
    let mut retyped = Vec::with_capacity(operands.len());
    for (index, (operand, data_type)) in operands.into_iter().zip(&types).enumerate() {
        if index >= first && is_text(data_type) {
            retyped.push(crate::timestamp_ntz_cast::session_wall_cast(operand));
        } else {
            retyped.push(operand);
        }
    }
    Transformed::yes(retyped)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::optimizer::Analyzer;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use crate::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

    fn context(spark_door: bool, with_rule: bool) -> SessionContext {
        let rules = Analyzer::new().rules;
        let rules = if with_rule {
            super::super::analyzer_rules_with_timestamp_unit_widen(rules)
                .unwrap_or_else(|error| panic!("place the rule: {error}"))
        } else {
            rules
        };
        let config = if spark_door {
            with_spark_timestamp_type(SessionConfig::new(), SparkTimestampType::Ltz)
        } else {
            SessionConfig::new()
        };
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .with_analyzer_rules(rules)
            .build();
        let context = SessionContext::new_with_state(state);
        let schema = Arc::new(Schema::new(vec![
            Field::new("w", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(vec![Some(0), None])),
            Arc::new(StringArray::from(vec![None, Some("2024-03-10 02:30:00")])),
        ];
        let batch =
            RecordBatch::try_new(schema, columns).unwrap_or_else(|error| panic!("batch: {error}"));
        context
            .register_batch("t", batch)
            .unwrap_or_else(|error| panic!("register: {error}"));
        context
    }

    async fn result_type(context: &SessionContext, sql: &str) -> DataType {
        context
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
            .into_optimized_plan()
            .unwrap_or_else(|error| panic!("optimize `{sql}`: {error}"))
            .schema()
            .field(0)
            .data_type()
            .clone()
    }

    #[tokio::test]
    async fn text_beside_a_wall_takes_the_wall_cast_on_the_spark_door_and_nowhere_else() {
        for sql in [
            "SELECT nvl2(s, w, '2024-03-10 02:30:00') AS c FROM t",
            "SELECT CASE WHEN w IS NULL THEN s ELSE w END AS c FROM t",
            "SELECT CASE WHEN w IS NULL THEN '2024-03-10 02:30:00' ELSE w END AS c FROM t",
        ] {
            let native = result_type(&context(false, true), sql).await;
            let plain = result_type(&context(false, false), sql).await;
            assert_eq!(native, plain, "{sql}");
            let spark = result_type(&context(true, true), sql).await;
            assert_eq!(
                spark,
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "{sql}"
            );
        }
    }
}
