use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Column, DFSchema, JoinType, NullEquality, Result, TableReference};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::{
    Distinct, Expr, ExprSchemable, Join, JoinConstraint, LogicalPlan, Projection, Union, Values,
};

use datafusion::logical_expr::expr::ScalarFunction;

use super::{
    SHARED, Shape, cast_by, data_diff_types, holds_map, merge_loose, pin_to, types_of, widen_expr,
    widen_to,
};

pub(super) fn widen(plan: LogicalPlan, ansi: bool) -> Result<LogicalPlan> {
    let mut moved = false;
    plan.transform_up_with_subqueries(|node| widen_node(node, ansi, &mut moved))
        .data()
}

fn widen_node(plan: LogicalPlan, ansi: bool, moved: &mut bool) -> Result<Transformed<LogicalPlan>> {
    let plan = if *moved {
        plan.recompute_schema()?
    } else {
        plan
    };
    let widened = match plan {
        LogicalPlan::Values(values) => widen_values(values, ansi)?,
        other => widen_expressions(other, ansi)?.transform_data(widen_inputs)?,
    };
    *moved |= widened.transformed;
    Ok(widened)
}

fn widen_expressions(plan: LogicalPlan, ansi: bool) -> Result<Transformed<LogicalPlan>> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = widen_tree(expr, &schema, ansi)?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    if !transformed.transformed {
        return Ok(transformed);
    }
    transformed
        .map_data(LogicalPlan::recompute_schema)?
        .map_data(|plan| plan.resolve_lambda_variables().data())
}

fn widen_tree(expr: Expr, schema: &DFSchema, ansi: bool) -> Result<Transformed<Expr>> {
    let widened = expr
        .clone()
        .transform_up(|node| widen_expr(node, schema, ansi))?;
    if !widened.transformed {
        return Ok(widened);
    }
    let settled = settle(expr, schema)?;
    let again = settled.transform_up(|node| widen_expr(node, schema, ansi))?;
    let pinned = again.data.transform_up(|node| pin_maps(node, schema))?;
    Ok(Transformed::yes(pinned.data))
}

pub(super) fn settle(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    crate::collection::settle_maps(expr)?
        .transform_up(|node| pin_maps(node, schema))
        .data()
}

fn pin_maps(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Case(case) => {
            super::super::share_case(case, |operands| pin_operands(operands, schema))
        }
        Expr::ScalarFunction(function) => {
            let name = function.func.name().to_ascii_lowercase();
            let skip = match name.as_str() {
                "if" => 1,
                shared if SHARED.contains(&shared) => 0,
                _ => return Ok(Transformed::no(Expr::ScalarFunction(function))),
            };
            let ScalarFunction { func, mut args } = function;
            let shared = args.split_off(skip.min(args.len()));
            pin_operands(shared, schema)?.map_data(|shared| {
                args.extend(shared);
                Ok(Expr::ScalarFunction(ScalarFunction { func, args }))
            })
        }
        other => Ok(Transformed::no(other)),
    }
}

fn pin_operands(operands: Vec<Expr>, schema: &DFSchema) -> Result<Transformed<Vec<Expr>>> {
    let common = types_of(&operands, schema)
        .filter(|types| types.iter().any(holds_map) && !Shape::of(types).active())
        .and_then(|types| {
            let (first, rest) = types.split_first()?;
            rest.iter().try_fold(first.clone(), |common, data_type| {
                merge_loose(&common, data_type)
            })
        });
    let Some(common) = common else {
        return Ok(Transformed::no(operands));
    };
    operands
        .into_iter()
        .map(|operand| pin_to(operand, &common, schema))
        .collect::<Result<Vec<_>>>()
        .map(Transformed::yes)
}

fn widen_inputs(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Union(union) => widen_union(union),
        LogicalPlan::Join(join) if is_set_operation(&join) => widen_set_operation(join),
        LogicalPlan::Join(join) => widen_join_keys(join),
        other => Ok(Transformed::no(other)),
    }
}

fn project_shapes(input: &Arc<LogicalPlan>, shapes: &[Shape]) -> Result<Arc<LogicalPlan>> {
    let schema = input.schema();
    let mut moved = false;
    let mut columns = Vec::with_capacity(shapes.len());
    for ((qualifier, field), shape) in schema.iter().zip(shapes) {
        let column = Expr::Column(Column::from((qualifier, field)));
        match shape.apply(field.data_type()) {
            Some(target) => {
                moved = true;
                columns.push(
                    widen_to(column, &target, schema)?
                        .alias_qualified(qualifier.cloned(), field.name()),
                );
            }
            None => columns.push(column),
        }
    }
    if !moved {
        return Ok(Arc::clone(input));
    }
    Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
        columns,
        Arc::clone(input),
    )?)))
}

fn column_shapes(inputs: &[&Arc<LogicalPlan>], label: &str) -> Result<Option<Vec<Shape>>> {
    let Some(first) = inputs.first() else {
        return Ok(None);
    };
    let width = first.schema().fields().len();
    if inputs
        .iter()
        .any(|input| input.schema().fields().len() != width)
    {
        return Ok(None);
    }
    let mut shapes = Vec::with_capacity(width);
    for index in 0..width {
        let types: Vec<DataType> = inputs
            .iter()
            .filter_map(|input| input.schema().fields().get(index))
            .map(|field| field.data_type().clone())
            .collect();
        let shape = Shape::of(&types);
        if shape.clashes() {
            return Err(data_diff_types(label, &types));
        }
        shapes.push(shape);
    }
    Ok(shapes.iter().any(Shape::active).then_some(shapes))
}

fn widen_union(union: Union) -> Result<Transformed<LogicalPlan>> {
    let inputs: Vec<&Arc<LogicalPlan>> = union.inputs.iter().collect();
    let Some(shapes) = column_shapes(&inputs, "UNION")? else {
        return Ok(Transformed::no(LogicalPlan::Union(union)));
    };
    let mut widened = Vec::with_capacity(union.inputs.len());
    for input in &union.inputs {
        widened.push(project_shapes(input, &shapes)?);
    }
    Ok(Transformed::yes(LogicalPlan::Union(
        Union::try_new_with_loose_types(widened)?,
    )))
}

fn beneath_casts(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => beneath_casts(&alias.expr),
        Expr::Cast(cast) => beneath_casts(&cast.expr),
        Expr::TryCast(cast) => beneath_casts(&cast.expr),
        other => other,
    }
}

fn names_column(expr: &Expr, name: &str) -> bool {
    matches!(beneath_casts(expr), Expr::Column(column) if column.name == name)
}

fn is_set_operation(join: &Join) -> bool {
    let left = join.left.schema().fields();
    let right = join.right.schema().fields();
    matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        && join.filter.is_none()
        && join.null_equality == NullEquality::NullEqualsNull
        && join.join_constraint == JoinConstraint::On
        && !join.on.is_empty()
        && join.on.len() == left.len()
        && join.on.len() == right.len()
        && join.on.iter().zip(left.iter().zip(right.iter())).all(
            |((left_key, right_key), (left_field, right_field))| {
                names_column(left_key, left_field.name())
                    && names_column(right_key, right_field.name())
            },
        )
}

fn widen_set_operation(join: Join) -> Result<Transformed<LogicalPlan>> {
    let Some(shapes) = column_shapes(&[&join.left, &join.right], "SET OPERATION")? else {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    };
    let left = match join.left.as_ref() {
        LogicalPlan::Distinct(Distinct::All(input)) => Arc::new(LogicalPlan::Distinct(
            Distinct::All(project_shapes(input, &shapes)?),
        )),
        _ => project_shapes(&join.left, &shapes)?,
    };
    let right = project_shapes(&join.right, &shapes)?;
    rebuild_join(join, left, right, None)
}

fn rebuild_join(
    join: Join,
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    on: Option<Vec<(Expr, Expr)>>,
) -> Result<Transformed<LogicalPlan>> {
    let Join {
        on: keys,
        filter,
        join_type,
        join_constraint,
        null_equality,
        null_aware,
        ..
    } = join;
    Ok(Transformed::yes(LogicalPlan::Join(Join::try_new(
        left,
        right,
        on.unwrap_or(keys),
        filter,
        join_type,
        join_constraint,
        null_equality,
        null_aware,
    )?)))
}

fn widen_join_keys(join: Join) -> Result<Transformed<LogicalPlan>> {
    let left_schema = Arc::clone(join.left.schema());
    let right_schema = Arc::clone(join.right.schema());
    let mut moved = false;
    let mut on = Vec::with_capacity(join.on.len());
    for (left, right) in &join.on {
        let types = (left.get_type(&left_schema), right.get_type(&right_schema));
        let (Ok(left_type), Ok(right_type)) = types else {
            on.push((left.clone(), right.clone()));
            continue;
        };
        let shape = Shape::of(&[left_type.clone(), right_type.clone()]);
        if !shape.active() {
            on.push((left.clone(), right.clone()));
            continue;
        }
        if shape.clashes() {
            return Err(data_diff_types("JOIN", &[left_type, right_type]));
        }
        moved = true;
        on.push((
            cast_by(left.clone(), &left_type, &shape, &left_schema)?,
            cast_by(right.clone(), &right_type, &shape, &right_schema)?,
        ));
    }
    if !moved {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let (left, right) = (Arc::clone(&join.left), Arc::clone(&join.right));
    rebuild_join(join, left, right, Some(on))
}

fn peeled<'a>(cell: &'a Expr, declared: &DataType) -> &'a Expr {
    match cell {
        Expr::Cast(cast) if cast.field.data_type() == declared => cast.expr.as_ref(),
        other => other,
    }
}

fn values_column_type(
    rows: &[Vec<Expr>],
    column: usize,
    declared: &DataType,
    cells_moved: bool,
) -> Result<Option<DataType>> {
    let empty = DFSchema::empty();
    let mut types = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(cell) = row.get(column) else {
            return Ok(None);
        };
        let Ok(data_type) = peeled(cell, declared).get_type(&empty) else {
            return Ok(None);
        };
        types.push(data_type);
    }
    let shape = Shape::of(&types);
    if !shape.active() && !cells_moved {
        return Ok(None);
    }
    if shape.clashes() {
        return Err(data_diff_types("VALUES", &types));
    }
    let widened: Vec<DataType> = types
        .iter()
        .map(|data_type| shape.apply(data_type).unwrap_or_else(|| data_type.clone()))
        .collect();
    Ok(type_union_resolution(&widened).filter(|target| target != declared))
}

fn widen_values(values: Values, ansi: bool) -> Result<Transformed<LogicalPlan>> {
    let empty = DFSchema::empty();
    let Values { schema, values } = values;
    let width = schema.fields().len();
    let mut cells_moved = vec![false; width];
    let mut rows = Vec::with_capacity(values.len());
    for row in values {
        let mut cells = Vec::with_capacity(row.len());
        for (column, cell) in row.into_iter().enumerate() {
            let widened = cell.transform_up(|node| widen_expr(node, &empty, ansi))?;
            if widened.transformed
                && let Some(moved) = cells_moved.get_mut(column)
            {
                *moved = true;
            }
            cells.push(widened.data);
        }
        rows.push(cells);
    }
    let mut fields: Vec<(Option<TableReference>, FieldRef)> = schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
        .collect();
    let mut retyped = cells_moved.iter().any(|moved| *moved);
    for (column, (_, field)) in fields.iter_mut().enumerate() {
        let declared = field.data_type().clone();
        let moved = cells_moved.get(column).copied().unwrap_or(false);
        let Some(target) = values_column_type(&rows, column, &declared, moved)? else {
            continue;
        };
        for row in &mut rows {
            if let Some(cell) = row.get_mut(column) {
                let source = peeled(cell, &declared).clone();
                *cell = widen_to(source, &target, &empty)?;
            }
        }
        *field = Arc::new(field.as_ref().clone().with_data_type(target));
        retyped = true;
    }
    let schema = if retyped {
        Arc::new(DFSchema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )?)
    } else {
        schema
    };
    let plan = LogicalPlan::Values(Values {
        schema,
        values: rows,
    });
    Ok(if retyped {
        Transformed::yes(plan)
    } else {
        Transformed::no(plan)
    })
}
