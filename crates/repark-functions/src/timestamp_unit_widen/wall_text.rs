use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{Between, BinaryExpr, Case, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::type_union_coercion;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Operator};

use crate::timestamp_type::SparkTimestampTypeConfig;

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
    let mut shared = false;
    plan.apply_expressions(|expr| {
        shared = expr.exists(|node| Ok(shares_a_value(node)))?;
        Ok(if shared {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !shared {
        return Ok(Transformed::no(plan));
    }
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

fn shares_a_value(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            name.eq_ignore_ascii_case("nvl2") || name.eq_ignore_ascii_case("nullif")
        }
        Expr::BinaryExpr(BinaryExpr { op, .. }) => compares(*op),
        Expr::Case(_) | Expr::InList(_) | Expr::Between(_) => true,
        _ => false,
    }
}

const fn compares(op: Operator) -> bool {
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

fn keep_walls(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args })
            if func.name().eq_ignore_ascii_case("nullif") && args.len() == 2 =>
        {
            nullif_walls(ScalarFunction { func, args }, schema)
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            if !func.name().eq_ignore_ascii_case("nvl2") || !tested_beside_a_wall(&args, schema) {
                return Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args }));
            }
            texts_as_walls(args, 1, schema)
                .update_data(|args| Expr::ScalarFunction(ScalarFunction { func, args }))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if compares(op) => {
            texts_as_walls(vec![*left, *right], 0, schema).update_data(|operands| {
                let mut operands = operands.into_iter();
                match (operands.next(), operands.next()) {
                    (Some(left), Some(right)) => {
                        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
                    }
                    _ => Expr::Literal(ScalarValue::Null, None),
                }
            })
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let operands = std::iter::once(*expr).chain(list).collect();
            texts_as_walls(operands, 0, schema).update_data(|operands| {
                let mut operands = operands.into_iter();
                let expr = operands
                    .next()
                    .unwrap_or(Expr::Literal(ScalarValue::Null, None));
                Expr::InList(InList::new(Box::new(expr), operands.collect(), negated))
            })
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => texts_as_walls(vec![*expr, *low, *high], 0, schema).update_data(|operands| {
            let mut operands = operands.into_iter();
            let mut next = || {
                Box::new(
                    operands
                        .next()
                        .unwrap_or(Expr::Literal(ScalarValue::Null, None)),
                )
            };
            let (expr, low, high) = (next(), next(), next());
            Expr::Between(Between::new(expr, negated, low, high))
        }),
        Expr::Case(case) => case_walls(case, schema),
        other => Transformed::no(other),
    }
}

fn nullif_walls(function: ScalarFunction, schema: &DFSchema) -> Transformed<Expr> {
    let kept = function.args.first().cloned();
    let compared = texts_as_walls(function.args.clone(), 0, schema);
    match (
        compared.transformed,
        kept,
        <[Expr; 2]>::try_from(compared.data),
    ) {
        (true, Some(kept), Ok([left, right])) => Transformed::yes(Expr::Case(Case::new(
            None,
            vec![(
                Box::new(left.eq(right)),
                Box::new(Expr::Literal(ScalarValue::Null, None)),
            )],
            Some(Box::new(kept)),
        ))),
        _ => Transformed::no(Expr::ScalarFunction(function)),
    }
}

fn case_walls(case: Case, schema: &DFSchema) -> Transformed<Expr> {
    let Case {
        expr,
        when_then_expr,
        else_expr,
    } = case;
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

fn tested_beside_a_wall(args: &[Expr], schema: &DFSchema) -> bool {
    let Some(tested) = args.first() else {
        return false;
    };
    tested.get_type(schema).is_ok_and(|data_type| {
        type_union_coercion(
            &data_type,
            &DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None),
        )
        .is_some()
    })
}

fn rendered_timestamps(expr: &Expr, schema: &DFSchema) -> bool {
    let Expr::ScalarFunction(function) = crate::timestamp_ntz_cast::unaliased(expr) else {
        return false;
    };
    match function.func.name() {
        "__repark_timestamp_to_string__" => true,
        "nvl" | "ifnull" => function.args.iter().all(|arg| {
            rendered_timestamps(arg, schema)
                || arg.get_type(schema).is_ok_and(|data_type| {
                    matches!(data_type, DataType::Timestamp(_, _) | DataType::Null)
                })
        }),
        _ => false,
    }
}

fn texts_as_walls(operands: Vec<Expr>, first: usize, schema: &DFSchema) -> Transformed<Vec<Expr>> {
    let mut types = Vec::with_capacity(operands.len());
    for (index, operand) in operands.iter().enumerate() {
        let Ok(data_type) = operand.get_type(schema) else {
            return Transformed::no(operands);
        };
        if index >= first && is_text(&data_type) && rendered_timestamps(operand, schema) {
            return Transformed::no(operands);
        }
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
