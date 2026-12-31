use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, NullEquality, Result};
use datafusion::logical_expr::expr::{Between, BinaryExpr, Case, Cast, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, ExprSchemable, Join, JoinType, LogicalPlan, Operator};

use crate::ansi::spark_ansi_enabled_from_options;
use crate::timestamp_ntz_cast::{nullable_literal, session_wall_cast};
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
    let ansi = spark_ansi_enabled_from_options(config);
    let mut retyped = false;
    plan.transform_up_with_subqueries(|node| {
        let unrendered = (!ansi).then(|| node.clone());
        let walled = match (keep_plan_walls(node, ansi, !ansi), unrendered) {
            (Err(_), Some(unrendered)) => keep_plan_walls(unrendered, ansi, false)?,
            (walled, _) => walled?,
        };
        retyped |= walled.transformed;
        if walled.transformed || !retyped {
            return Ok(walled);
        }
        walled.data.recompute_schema().map(Transformed::yes)
    })
    .data()
}

fn keep_plan_walls(
    plan: LogicalPlan,
    ansi: bool,
    render: bool,
) -> Result<Transformed<LogicalPlan>> {
    if ansi && matches!(&plan, LogicalPlan::Join(join) if is_set_operation(join)) {
        return Ok(set_operation_keys(plan));
    }
    let mut shared = false;
    plan.apply_expressions(|expr| {
        shared = expr.exists(|node| Ok(shares_a_value(node, ansi)))?;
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
        let rewritten = walls_up(expr, &schema, ansi, render)?;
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

fn is_set_operation(join: &Join) -> bool {
    join.null_equality == NullEquality::NullEqualsNull
        && matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
}

fn set_operation_keys(plan: LogicalPlan) -> Transformed<LogicalPlan> {
    let mut join = match plan {
        LogicalPlan::Join(join) => join,
        other => return Transformed::no(other),
    };
    let mut schema = DFSchema::empty();
    schema.merge(join.left.schema());
    schema.merge(join.right.schema());
    let mut transformed = false;
    for (left, right) in &mut join.on {
        let keys = compared(vec![left.clone(), right.clone()], &schema, true);
        if let (true, [walled_left, walled_right]) = (keys.transformed, keys.data.as_slice()) {
            *left = walled_left.clone();
            *right = walled_right.clone();
            transformed = true;
        }
    }
    Transformed::new_transformed(LogicalPlan::Join(join), transformed)
}

fn shares_a_value(expr: &Expr, ansi: bool) -> bool {
    match expr {
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            name.eq_ignore_ascii_case("nvl2")
                || (ansi && name.eq_ignore_ascii_case("nullif"))
                || (!ansi && is_fallback_name(name))
        }
        Expr::Case(_) => true,
        Expr::BinaryExpr(BinaryExpr { op, .. }) => ansi && compares(*op),
        Expr::InList(_) | Expr::Between(_) => ansi,
        _ => false,
    }
}

fn walls_up(expr: Expr, schema: &DFSchema, ansi: bool, render: bool) -> Result<Transformed<Expr>> {
    let expr = match expr {
        Expr::ScalarFunction(ScalarFunction { func, args })
            if func.name().eq_ignore_ascii_case("nvl2") =>
        {
            let mut transformed = false;
            let mut walled = Vec::with_capacity(args.len());
            for (index, arg) in args.into_iter().enumerate() {
                let arg = walls_up(arg, schema, ansi, render && index > 0)?;
                transformed |= arg.transformed;
                walled.push(arg.data);
            }
            Transformed::new_transformed(
                Expr::ScalarFunction(ScalarFunction { func, args: walled }),
                transformed,
            )
        }
        other => other.map_children(|child| walls_up(child, schema, ansi, render))?,
    };
    expr.transform_data(|node| Ok(keep_walls(node, schema, ansi, render)))
}

fn is_fallback_name(name: &str) -> bool {
    ["coalesce", "nvl", "ifnull"]
        .iter()
        .any(|fallback| name.eq_ignore_ascii_case(fallback))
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

fn keep_walls(expr: Expr, schema: &DFSchema, ansi: bool, render: bool) -> Transformed<Expr> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let name = func.name();
            let nvl2 = name.eq_ignore_ascii_case("nvl2");
            let nullif = ansi && name.eq_ignore_ascii_case("nullif");
            if nvl2
                && render
                && let [tested, present, absent] = args.as_slice()
                && let Some(rendered) = rendered_walls(&[present.clone(), absent.clone()], schema)
                && let [present, absent] = rendered.as_slice()
            {
                return Transformed::yes(Expr::Case(Case::new(
                    None,
                    vec![(
                        Box::new(tested.clone().is_not_null()),
                        Box::new(present.clone()),
                    )],
                    Some(Box::new(absent.clone())),
                )));
            }
            if render
                && is_fallback_name(name)
                && let Some(rendered) = rendered_walls(&args, schema)
            {
                return Transformed::yes(Expr::ScalarFunction(ScalarFunction {
                    func,
                    args: rendered,
                }));
            }
            let walled = if nvl2 {
                shared_value(args, 1, schema, render)
            } else if nullif {
                texts_as_walls(args, 0, schema, compared_wall)
            } else {
                Transformed::no(args)
            };
            walled.update_data(|args| Expr::ScalarFunction(ScalarFunction { func, args }))
        }
        Expr::Case(case) => case_walls(case, schema, render),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if (ansi || render) && compares(op) => {
            compared(vec![*left, *right], schema, ansi).update_data(|operands| {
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
        }) if ansi || render => {
            let operands = std::iter::once(*expr).chain(list).collect();
            let listed = if ansi {
                compared(operands, schema, ansi)
            } else {
                listed_as_text(operands, schema)
            };
            listed.update_data(|operands| {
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
        }) if ansi || render => {
            compared(vec![*expr, *low, *high], schema, ansi).update_data(|operands| {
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
            })
        }
        other => Transformed::no(other),
    }
}

fn compared(operands: Vec<Expr>, schema: &DFSchema, ansi: bool) -> Transformed<Vec<Expr>> {
    if !ansi {
        return rendered_beside_a_wall(operands, schema);
    }
    if operands.iter().any(|operand| {
        operand
            .get_type(schema)
            .is_ok_and(|data_type| is_text(&data_type))
            && holds_an_instant(operand, schema)
    }) {
        return Transformed::no(operands);
    }
    texts_as_walls(operands, 0, schema, compared_wall)
}

fn rendered_beside_a_wall(operands: Vec<Expr>, schema: &DFSchema) -> Transformed<Vec<Expr>> {
    let beside_a_wall = operands.iter().any(|operand| {
        operand
            .get_type(schema)
            .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
    });
    if !beside_a_wall
        || !operands
            .iter()
            .any(|operand| holds_a_rendering(operand, schema))
    {
        return Transformed::no(operands);
    }
    Transformed::yes(
        operands
            .into_iter()
            .map(|operand| {
                if holds_a_rendering(&operand, schema) {
                    compared_wall(operand)
                } else {
                    operand
                }
            })
            .collect(),
    )
}

fn listed_as_text(operands: Vec<Expr>, schema: &DFSchema) -> Transformed<Vec<Expr>> {
    let mut types = Vec::with_capacity(operands.len());
    for operand in &operands {
        match operand.get_type(schema) {
            Ok(data_type) if is_text(&data_type) || renders_as_spark_text(&data_type) => {
                types.push(data_type);
            }
            _ => return Transformed::no(operands),
        }
    }
    if types.iter().all(is_text)
        || !operands
            .iter()
            .any(|operand| holds_a_rendering(operand, schema))
    {
        return Transformed::no(operands);
    }
    Transformed::yes(
        operands
            .into_iter()
            .zip(&types)
            .map(|(operand, data_type)| {
                if is_text(data_type) {
                    operand
                } else {
                    Expr::Cast(Cast::new(Box::new(operand), DataType::Utf8))
                }
            })
            .collect(),
    )
}

const fn renders_as_spark_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(_, _)
    )
}

fn shared_results(expr: &Expr) -> Option<Vec<&Expr>> {
    match crate::timestamp_ntz_cast::unaliased(expr) {
        Expr::Case(case) => Some(
            case.when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(case.else_expr.as_deref())
                .collect(),
        ),
        Expr::ScalarFunction(function) if is_fallback_name(function.func.name()) => {
            Some(function.args.iter().collect())
        }
        Expr::ScalarFunction(function) if function.func.name().eq_ignore_ascii_case("nvl2") => {
            Some(function.args.iter().skip(1).collect())
        }
        _ => None,
    }
}

fn holds_a_rendering(expr: &Expr, schema: &DFSchema) -> bool {
    shared_results(expr).is_some_and(|results| {
        results.into_iter().any(|result| {
            matches!(result, Expr::Cast(cast)
            if cast.field.data_type() == &DataType::Utf8
                && cast.expr.get_type(schema).is_ok_and(|data_type| {
                    matches!(data_type, DataType::Timestamp(_, _))
                }))
        })
    })
}

fn holds_an_instant(expr: &Expr, schema: &DFSchema) -> bool {
    shared_results(expr).is_some_and(|results| {
        results.into_iter().any(|result| {
            result
                .get_type(schema)
                .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
                || holds_an_instant(result, schema)
        })
    })
}

fn compared_wall(text: Expr) -> Expr {
    match session_wall_cast(text) {
        literal @ Expr::Literal(..) => nullable_literal(literal),
        cast => cast,
    }
}

fn case_walls(case: Case, schema: &DFSchema, render: bool) -> Transformed<Expr> {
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
    shared_value(results, 0, schema, render).update_data(|mut results| {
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

fn shared_value(
    operands: Vec<Expr>,
    first: usize,
    schema: &DFSchema,
    render: bool,
) -> Transformed<Vec<Expr>> {
    if render
        && first == 0
        && let Some(rendered) = rendered_walls(&operands, schema)
    {
        return Transformed::yes(rendered);
    }
    texts_as_walls(operands, first, schema, session_wall_cast)
}

fn rendered_walls(operands: &[Expr], schema: &DFSchema) -> Option<Vec<Expr>> {
    let wall = DataType::Timestamp(TimeUnit::Microsecond, None);
    let timestamp =
        |data_type: &DataType| data_type == &wall || crate::instant_ts::is_ltz_timestamp(data_type);
    let mut types = Vec::with_capacity(operands.len());
    for operand in operands {
        let data_type = operand.get_type(schema).ok()?;
        if is_text(&data_type)
            && (rendered_timestamps(operand, schema) || !spark_text(operand, schema))
        {
            return None;
        }
        types.push(data_type);
    }
    let rendered = types.iter().all(|data_type| {
        is_text(data_type) || timestamp(data_type) || data_type == &DataType::Null
    });
    if !rendered || !types.iter().any(is_text) || !types.iter().any(timestamp) {
        return None;
    }
    Some(
        operands
            .iter()
            .zip(&types)
            .map(|(operand, data_type)| {
                if timestamp(data_type) {
                    Expr::Cast(Cast::new(Box::new(operand.clone()), DataType::Utf8))
                } else {
                    operand.clone()
                }
            })
            .collect(),
    )
}

fn spark_text(expr: &Expr, schema: &DFSchema) -> bool {
    let Some(operands) = shared_results(expr) else {
        return crate::timestamp_ntz_cast::unaliased(expr)
            .get_type(schema)
            .is_ok_and(|data_type| is_text(&data_type));
    };
    let mut text = false;
    for operand in operands {
        match operand.get_type(schema) {
            Ok(DataType::Null) => {}
            Ok(_) if spark_text(operand, schema) => text = true,
            _ => return false,
        }
    }
    text
}

fn texts_as_walls(
    operands: Vec<Expr>,
    first: usize,
    schema: &DFSchema,
    cast: fn(Expr) -> Expr,
) -> Transformed<Vec<Expr>> {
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
            retyped.push(cast(operand));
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
