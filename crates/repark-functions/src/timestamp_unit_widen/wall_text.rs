use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, NullEquality, Result};
use datafusion::logical_expr::expr::{Between, BinaryExpr, Case, Cast, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::type_union_coercion;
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
    let Some(timestamps) = config.extensions.get::<SparkTimestampTypeConfig>() else {
        return Ok(plan);
    };
    let built = timestamps.timestamp_type.is_ntz();
    let ansi = spark_ansi_enabled_from_options(config);
    let mut retyped = false;
    let plan = plan
        .transform_up_with_subqueries(|node| {
            let unrendered = (!ansi).then(|| node.clone());
            let walled = match (keep_plan_walls(node, ansi, built, !ansi), unrendered) {
                (Err(_), Some(unrendered)) => keep_plan_walls(unrendered, ansi, built, false)?,
                (walled, _) => walled?,
            };
            retyped |= walled.transformed;
            if walled.transformed || !retyped {
                return Ok(walled);
            }
            walled.data.recompute_schema().map(Transformed::yes)
        })
        .data()?;
    if ansi {
        return Ok(plan);
    }
    let unrendered = plan.clone();
    Ok(selected_rendered(plan).unwrap_or(unrendered))
}

fn keep_plan_walls(
    plan: LogicalPlan,
    ansi: bool,
    built: bool,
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
    let walls = Walls {
        schema: &schema,
        ansi,
        built,
        render,
    };
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = walls.up(expr, !ansi, false)?;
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

fn shares_results(expr: &Expr) -> bool {
    match crate::timestamp_ntz_cast::unaliased(expr) {
        Expr::Case(_) => true,
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            name.eq_ignore_ascii_case("nvl2") || is_fallback_name(name)
        }
        _ => false,
    }
}

struct Walls<'a> {
    schema: &'a DFSchema,
    ansi: bool,
    built: bool,
    render: bool,
}

impl Walls<'_> {
    fn up(&self, expr: Expr, staged: bool, render: bool) -> Result<Transformed<Expr>> {
        let rendering = self.render && staged;
        let expr = match expr {
            Expr::ScalarFunction(ScalarFunction { func, args })
                if func.name().eq_ignore_ascii_case("nvl2") || is_fallback_name(func.name()) =>
            {
                let first = usize::from(func.name().eq_ignore_ascii_case("nvl2"));
                let mut transformed = false;
                let mut walled = Vec::with_capacity(args.len());
                for (index, arg) in args.into_iter().enumerate() {
                    let arg = self.up(arg, staged && index >= first, render && index >= first)?;
                    transformed |= arg.transformed;
                    walled.push(arg.data);
                }
                Transformed::new_transformed(
                    Expr::ScalarFunction(ScalarFunction { func, args: walled }),
                    transformed,
                )
            }
            Expr::Case(case) => self.up_case(case, staged, render)?,
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if compares(op) => {
                let walled = rendering && self.beside_a_wall([left.as_ref(), right.as_ref()]);
                let rendered_left = walled && shares_results(&left);
                let rendered_right = walled && shares_results(&right);
                let left = self.up(*left, staged, rendered_left)?;
                let right = self.up(*right, staged, rendered_right)?;
                Transformed::new_transformed(
                    Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left.data),
                        op,
                        Box::new(right.data),
                    )),
                    left.transformed || right.transformed,
                )
            }
            Expr::InList(in_list) => self.up_listed(in_list, staged, rendering)?,
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let mut transformed = false;
                let walled =
                    rendering && self.beside_a_wall([expr.as_ref(), low.as_ref(), high.as_ref()]);
                let mut up = |value: Expr| -> Result<Box<Expr>> {
                    let rendered = walled && shares_results(&value);
                    let value = self.up(value, staged, rendered)?;
                    transformed |= value.transformed;
                    Ok(Box::new(value.data))
                };
                let (expr, low, high) = (up(*expr)?, up(*low)?, up(*high)?);
                Transformed::new_transformed(
                    Expr::Between(Between::new(expr, negated, low, high)),
                    transformed,
                )
            }
            other => other.map_children(|child| self.up(child, staged, false))?,
        };
        expr.transform_data(|node| Ok(self.keep(node, staged, render)))
    }

    fn up_case(&self, case: Case, staged: bool, render: bool) -> Result<Transformed<Expr>> {
        let Case {
            expr,
            when_then_expr,
            else_expr,
        } = case;
        let mut transformed = false;
        let mut up = |value: Expr, render: bool| -> Result<Box<Expr>> {
            let value = self.up(value, staged, render)?;
            transformed |= value.transformed;
            Ok(Box::new(value.data))
        };
        let expr = expr.map(|base| up(*base, false)).transpose()?;
        let when_then_expr = when_then_expr
            .into_iter()
            .map(|(when, then)| Ok((up(*when, false)?, up(*then, render)?)))
            .collect::<Result<Vec<_>>>()?;
        let else_expr = else_expr
            .map(|otherwise| up(*otherwise, render))
            .transpose()?;
        Ok(Transformed::new_transformed(
            Expr::Case(Case {
                expr,
                when_then_expr,
                else_expr,
            }),
            transformed,
        ))
    }

    fn up_listed(
        &self,
        in_list: InList,
        staged: bool,
        rendering: bool,
    ) -> Result<Transformed<Expr>> {
        let InList {
            expr,
            list,
            negated,
        } = in_list;
        let mut transformed = false;
        let mut operands = Vec::with_capacity(list.len() + 1);
        let listed = rendering && self.listed(std::iter::once(expr.as_ref()).chain(&list));
        for value in std::iter::once(*expr).chain(list) {
            let rendered = listed && shares_results(&value);
            let value = self.up(value, staged, rendered)?;
            transformed |= value.transformed;
            operands.push(value.data);
        }
        let mut operands = operands.into_iter();
        let expr = operands
            .next()
            .unwrap_or(Expr::Literal(ScalarValue::Null, None));
        Ok(Transformed::new_transformed(
            Expr::InList(InList::new(Box::new(expr), operands.collect(), negated)),
            transformed,
        ))
    }

    fn beside_a_wall<'e>(&self, operands: impl IntoIterator<Item = &'e Expr>) -> bool {
        operands.into_iter().any(|operand| {
            !shares_results(operand)
                && operand
                    .get_type(self.schema)
                    .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
        })
    }

    fn listed<'e>(&self, operands: impl IntoIterator<Item = &'e Expr>) -> bool {
        operands.into_iter().all(|operand| {
            operand
                .get_type(self.schema)
                .is_ok_and(|data_type| is_text(&data_type) || renders_as_spark_text(&data_type))
        })
    }

    fn kept_function(
        &self,
        function: ScalarFunction,
        staged: bool,
        render: bool,
    ) -> Transformed<Expr> {
        let (schema, ansi) = (self.schema, self.ansi);
        let ScalarFunction { func, args } = function;
        let name = func.name();
        let nvl2 = name.eq_ignore_ascii_case("nvl2");
        let nullif = ansi && name.eq_ignore_ascii_case("nullif");
        if nvl2
            && self.built
            && let [tested, present, absent] = args.as_slice()
            && tested_apart(tested, [present, absent], schema)
        {
            let case = Case::new(
                None,
                vec![(
                    Box::new(tested.clone().is_not_null()),
                    Box::new(present.clone()),
                )],
                Some(Box::new(absent.clone())),
            );
            return Transformed::yes(case_walls(case, schema, staged, render).data);
        }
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
            shared_value(args, 1, schema, staged)
        } else if nullif {
            texts_as_walls(args, 0, schema, compared_wall)
        } else {
            Transformed::no(args)
        };
        walled.update_data(|args| Expr::ScalarFunction(ScalarFunction { func, args }))
    }

    fn keep(&self, expr: Expr, staged: bool, render: bool) -> Transformed<Expr> {
        let (schema, ansi) = (self.schema, self.ansi);
        match expr {
            Expr::ScalarFunction(function) => self.kept_function(function, staged, render),
            Expr::Case(case) => case_walls(case, schema, staged, render),
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if compares(op) && (ansi || staged) =>
            {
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
            }) if ansi || staged => {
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
            }) if ansi || staged => {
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

fn tested_apart(tested: &Expr, results: [&Expr; 2], schema: &DFSchema) -> bool {
    let Ok(tested) = tested.get_type(schema) else {
        return false;
    };
    let mut text = false;
    let mut apart = false;
    for result in results {
        match result.get_type(schema) {
            Ok(data_type) if is_text(&data_type) => text = true,
            Ok(data_type @ DataType::Timestamp(_, _)) => {
                apart |= type_union_coercion(&tested, &data_type).is_none();
            }
            _ => {}
        }
    }
    text && apart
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

fn case_walls(case: Case, schema: &DFSchema, staged: bool, render: bool) -> Transformed<Expr> {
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
    let shared = if render && let Some(rendered) = rendered_walls(&results, schema) {
        Transformed::yes(rendered)
    } else {
        shared_value(results, 0, schema, staged)
    };
    shared.update_data(|mut results| {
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
    staged: bool,
) -> Transformed<Vec<Expr>> {
    if staged && rendered_walls(operands.get(first..).unwrap_or_default(), schema).is_some() {
        return Transformed::no(operands);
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

fn selected_rendered(plan: LogicalPlan) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Projection(_) => {
            let mut schema = DFSchema::empty();
            for input in plan.inputs() {
                schema.merge(input.schema());
            }
            let name_preserver = NamePreserver::new(&plan);
            let transformed = plan.map_expressions(|expr| {
                let saved_name = name_preserver.save(&expr);
                Ok(selected_value(expr, &schema).update_data(|node| saved_name.restore(node)))
            })?;
            if transformed.transformed {
                transformed.data.recompute_schema()
            } else {
                Ok(transformed.data)
            }
        }
        LogicalPlan::Sort(_) | LogicalPlan::Limit(_) => plan
            .map_children(|child| selected_rendered(child).map(Transformed::yes))?
            .data
            .recompute_schema(),
        other => Ok(other),
    }
}

fn taken(slot: &mut Expr) -> Expr {
    std::mem::replace(slot, Expr::Literal(ScalarValue::Null, None))
}

fn selected_value(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    match expr {
        Expr::Alias(mut alias) => {
            let inner = selected_value(taken(alias.expr.as_mut()), schema);
            let transformed = inner.transformed;
            *alias.expr = inner.data;
            Transformed::new_transformed(Expr::Alias(alias), transformed)
        }
        Expr::Case(mut case) => {
            let mut transformed = false;
            for (_, then) in &mut case.when_then_expr {
                let value = selected_value(taken(then.as_mut()), schema);
                transformed |= value.transformed;
                **then = value.data;
            }
            if let Some(otherwise) = case.else_expr.as_mut() {
                let value = selected_value(taken(otherwise.as_mut()), schema);
                transformed |= value.transformed;
                **otherwise = value.data;
            }
            let results: Vec<Expr> = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref().clone())
                .chain(case.else_expr.as_deref().cloned())
                .collect();
            let Some(mut rendered) = rendered_walls(&results, schema) else {
                return Transformed::new_transformed(Expr::Case(case), transformed);
            };
            let otherwise = case.else_expr.is_some().then(|| rendered.pop()).flatten();
            for ((_, then), value) in case.when_then_expr.iter_mut().zip(rendered) {
                **then = value;
            }
            if let Some(value) = otherwise {
                case.else_expr = Some(Box::new(value));
            }
            Transformed::yes(Expr::Case(case))
        }
        Expr::ScalarFunction(ScalarFunction { func, mut args })
            if func.name().eq_ignore_ascii_case("nvl2") || is_fallback_name(func.name()) =>
        {
            let nvl2 = func.name().eq_ignore_ascii_case("nvl2");
            let mut transformed = false;
            for arg in args.iter_mut().skip(usize::from(nvl2)) {
                let value = selected_value(taken(arg), schema);
                transformed |= value.transformed;
                *arg = value.data;
            }
            if nvl2 {
                if let [tested, present, absent] = args.as_slice()
                    && let Some(rendered) =
                        rendered_walls(&[present.clone(), absent.clone()], schema)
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
            } else if let Some(rendered) = rendered_walls(&args, schema) {
                return Transformed::yes(Expr::ScalarFunction(ScalarFunction {
                    func,
                    args: rendered,
                }));
            }
            Transformed::new_transformed(
                Expr::ScalarFunction(ScalarFunction { func, args }),
                transformed,
            )
        }
        other => Transformed::no(other),
    }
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
