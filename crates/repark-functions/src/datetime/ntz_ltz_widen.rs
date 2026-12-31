use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, Result, ScalarValue};
use datafusion::logical_expr::expr::{Between, Cast, InList, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, Distinct, Expr, ExprSchemable, Filter, Join, JoinType, LogicalPlan, Operator,
    Projection,
};
use datafusion::optimizer::AnalyzerRule;

use crate::instant_ts::{is_ltz_timestamp, is_staged};
use crate::spark_type_planner::is_written_field;
use crate::timestamp_type::spark_timestamp_type_from_options;
use wall_fold::{
    Folds, cast_volatile_only, holds_written_literal, instant_in_every_kind, reads_a_wall,
};

mod wall_fold;

pub use wall_fold::wall_bound_parts;
mod wall_keys;
pub mod wall_operands;
mod wall_sources;

#[derive(Clone, Copy)]
struct Walls<'a> {
    schema: &'a DFSchema,
    folds: &'a Folds<'a>,
    hoisted: bool,
    every_kind: bool,
}

#[derive(Debug, Default)]
pub(crate) struct SparkNtzLtzWiden;

#[must_use]
pub(crate) fn ntz_ltz_widen_rule() -> Arc<dyn AnalyzerRule + Send + Sync> {
    Arc::new(SparkNtzLtzWiden)
}

impl AnalyzerRule for SparkNtzLtzWiden {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let built_ntz = spark_timestamp_type_from_options(config).is_ntz();
        let folds = Folds::new(config);
        let mut set_operations = !built_ntz && holds_written_literal(&plan);
        let plan = if built_ntz {
            let using = plan.transform_up_with_subqueries(wall_keys::using_output)?;
            set_operations |= using.transformed;
            using.data
        } else {
            plan
        };
        let plan = plan
            .transform_up_with_subqueries(|node| {
                let sourced = if built_ntz {
                    let pushed = wall_sources::pushed_filter(node, &|plan| {
                        localize_node(plan, built_ntz, &folds).data()
                    })?;
                    if pushed.transformed {
                        return Ok(pushed);
                    }
                    wall_sources::merged_projection(pushed.data)?
                } else {
                    Transformed::no(node)
                };
                let merged = sourced.transformed;
                let localized = localize_node(sourced.data, built_ntz, &folds)?;
                let localized =
                    Transformed::new_transformed(localized.data, localized.transformed || merged);
                if !built_ntz {
                    return Ok(localized);
                }
                localized.transform_data(|node| {
                    let keyed = constant_set_keys(node, &folds)?;
                    let keys = keyed.transformed;
                    let instants = keyed.data;
                    let instants = set_operation_instants(instants)?;
                    set_operations |= instants.transformed || keys;
                    let joined = wall_keys::constant_join_keys(instants.data, &folds)?;
                    Ok(Transformed::new_transformed(
                        joined.data,
                        joined.transformed || instants.transformed || keys,
                    ))
                })
            })
            .data()?;
        if !set_operations {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|node| {
            let node = node.recompute_schema()?;
            Ok(Transformed::yes(
                crate::spark_type_planner::unwritten_union(node),
            ))
        })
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
    let source = wall.get_type(schema).ok()?;
    if source == DataType::Timestamp(TimeUnit::Nanosecond, None) {
        let micros = Expr::Cast(Cast::new(Box::new(wall.clone()), naive_micros()));
        return crate::zone_seam::seam_call(micros, target, try_cast);
    }
    if source != naive_micros() {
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

fn make_wall(instant: &Expr, field: &Field, try_cast: bool, schema: &DFSchema) -> Option<Expr> {
    if field.data_type() != &naive_micros() || is_null_operand(instant) {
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
        && !expr.contains_outer()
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

fn made_wall_source<'e>(wall: &'e Expr, schema: &DFSchema) -> Option<&'e Expr> {
    let mut wall = wall;
    while let Expr::Cast(cast) = wall {
        if !cast
            .expr
            .get_type(schema)
            .is_ok_and(|source| &source == cast.field.data_type())
        {
            return None;
        }
        wall = cast.expr.as_ref();
    }
    let Expr::ScalarFunction(function) = wall else {
        return None;
    };
    if !matches!(
        function.func.name(),
        crate::timestamp_ntz_cast::TIMESTAMP_NTZ_CAST_NAME
            | crate::timestamp_ntz_cast::TRY_TIMESTAMP_NTZ_CAST_NAME
    ) {
        return None;
    }
    let [source] = function.args.as_slice() else {
        return None;
    };
    source
        .get_type(schema)
        .is_ok_and(|source| is_ltz_timestamp(&source))
        .then_some(source)
}

fn compared(left: Expr, op: Operator, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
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

fn compared_walls(left: &Expr, op: Operator, right: &Expr, walls: &Walls) -> Option<Expr> {
    if !is_comparison(op) {
        return None;
    }
    if let Some(wall) = read_back_wall(left, walls.schema) {
        return judged(left, wall, op, right, true, walls);
    }
    let wall = read_back_wall(right, walls.schema)?;
    judged(right, wall, op, left, false, walls)
}

fn judged(
    read: &Expr,
    wall: Expr,
    op: Operator,
    other: &Expr,
    wall_left: bool,
    walls: &Walls,
) -> Option<Expr> {
    let ordered = |wall_side: Expr, other_side: Expr| {
        if wall_left {
            compared(wall_side, op, other_side)
        } else {
            compared(other_side, op, wall_side)
        }
    };
    let target = other.get_type(walls.schema).ok()?;
    if !is_ltz_timestamp(&target) || !wall.any_column_refs() {
        return None;
    }
    if walls.every_kind && !instant_in_every_kind(other, walls.schema) {
        return None;
    }
    let source = made_wall_source(&wall, walls.schema)
        .filter(|_| !walls.hoisted)
        .cloned();
    let Some(value) = walls.folds.constant(other, walls.schema) else {
        if walls.every_kind || !is_instant_constant(other, walls.schema) {
            return None;
        }
        return Some(wall_fold::bound_call(
            op,
            wall_left,
            source,
            wall,
            read.clone(),
            other.clone(),
        ));
    };
    let (value, returned) = returning_wall(&value, &target, walls.folds)?;
    Some(match (returned, source) {
        (Some(_), Some(source)) => ordered(source, Expr::Literal(value, None)),
        (Some(wall_literal), None) => ordered(wall, wall_literal),
        (None, _) => {
            let instants = ordered(read.clone(), Expr::Literal(value.clone(), None));
            match walls.folds.session_wall(&value) {
                Some(wall_literal) if matches!(op, Operator::Eq | Operator::IsNotDistinctFrom) => {
                    compared(
                        compared(wall, Operator::Eq, wall_literal),
                        Operator::And,
                        instants,
                    )
                }
                _ => instants,
            }
        }
    })
}

fn listed_walls(in_list: &InList, walls: &Walls) -> Option<Expr> {
    if in_list.negated {
        let listed = InList::new(in_list.expr.clone(), in_list.list.clone(), false);
        return listed_walls(&listed, walls).map(|read| Expr::Not(Box::new(read)));
    }
    let wall = read_back_wall(&in_list.expr, walls.schema)?;
    if let [member] = in_list.list.as_slice() {
        return compared_walls(&in_list.expr, Operator::Eq, member, walls);
    }
    let target = in_list.expr.get_type(walls.schema).ok()?;
    if !is_ltz_timestamp(&target) || !wall.any_column_refs() {
        return None;
    }
    let mut members: Vec<i64> = Vec::new();
    let mut own: Vec<Expr> = Vec::new();
    for member in &in_list.list {
        if walls.every_kind && !instant_in_every_kind(member, walls.schema) {
            return None;
        }
        let value = walls.folds.constant(member, walls.schema)?;
        let ScalarValue::TimestampMicrosecond(Some(instant), _) = value.cast_to(&target).ok()?
        else {
            return None;
        };
        own.push(walls.folds.session_wall(&value)?);
        for wall_value in walls.folds.pre_images(instant, &target)? {
            if !members.contains(&wall_value) {
                members.push(wall_value);
            }
        }
    }
    if members.is_empty() {
        return Some(compared(
            Expr::InList(InList::new(Box::new(wall), own, false)),
            Operator::And,
            Expr::InList(in_list.clone()),
        ));
    }
    let list = members
        .into_iter()
        .map(|wall_value| {
            Expr::Literal(
                ScalarValue::TimestampMicrosecond(Some(wall_value), None),
                None,
            )
        })
        .collect();
    Some(Expr::InList(InList::new(Box::new(wall), list, false)))
}

fn folded_read(read: Expr, value: &Expr, walls: &Walls) -> Expr {
    if value.any_column_refs() {
        return read;
    }
    match walls.folds.constant(&read, walls.schema) {
        Some(instant) if !instant.is_null() => {
            let literal = Expr::Literal(instant, None);
            if value.nullable(walls.schema).unwrap_or(true) {
                crate::timestamp_ntz_cast::nullable_literal(literal)
            } else {
                literal
            }
        }
        _ => read,
    }
}

fn returning_wall(
    value: &ScalarValue,
    target: &DataType,
    folds: &Folds,
) -> Option<(ScalarValue, Option<Expr>)> {
    let value = value.cast_to(target).ok()?;
    let ScalarValue::TimestampMicrosecond(Some(instant), _) = value else {
        return None;
    };
    let literal = Expr::Literal(value.clone(), None);
    let ScalarValue::TimestampMicrosecond(Some(wall_value), _) =
        folds.evaluate(&made_wall(&literal))?
    else {
        return None;
    };
    let wall_literal = Expr::Literal(
        ScalarValue::TimestampMicrosecond(Some(wall_value), None),
        None,
    );
    let back = crate::zone_seam::seam_call(wall_literal.clone(), target, false)?;
    let ScalarValue::TimestampMicrosecond(Some(read_back), _) = folds.evaluate(&back)? else {
        return None;
    };
    Some((value, (read_back == instant).then_some(wall_literal)))
}

fn between_walls(between: &Between, walls: &Walls) -> Option<Expr> {
    if between.expr.is_volatile() && !(walls.every_kind && cast_volatile_only(&between.expr)) {
        return None;
    }
    let walls = &Walls {
        hoisted: true,
        ..*walls
    };
    let low = compared_walls(&between.expr, Operator::GtEq, &between.low, walls);
    let high = compared_walls(&between.expr, Operator::LtEq, &between.high, walls);
    if low.is_none() && high.is_none() {
        return None;
    }
    let half = |judged: Option<Expr>, op: Operator, bound: &Expr| {
        judged.unwrap_or_else(|| compared(between.expr.as_ref().clone(), op, bound.clone()))
    };
    let within = compared(
        half(low, Operator::GtEq, &between.low),
        Operator::And,
        half(high, Operator::LtEq, &between.high),
    );
    Some(if between.negated {
        Expr::Not(Box::new(within))
    } else {
        within
    })
}

fn peeled(expr: Expr, schema: &DFSchema) -> Expr {
    match expr {
        Expr::Cast(cast)
            if cast
                .expr
                .get_type(schema)
                .is_ok_and(|source| &source == cast.field.data_type()) =>
        {
            *cast.expr
        }
        other => other,
    }
}

fn column_constant(plan: &LogicalPlan, index: usize, folds: &Folds) -> Option<ScalarValue> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => column_constant(&alias.input, index, folds),
        LogicalPlan::Distinct(Distinct::All(input)) => column_constant(input, index, folds),
        LogicalPlan::Projection(projection) => {
            let expr = match projection.expr.get(index)? {
                Expr::Alias(alias) => alias.expr.as_ref(),
                other => other,
            };
            folds.constant(expr, projection.input.schema())
        }
        _ => None,
    }
}

fn key_wall(key: &Expr, schema: &DFSchema) -> Option<Expr> {
    read_back_wall(key, schema).map(|wall| peeled(wall, schema))
}

fn constant_set_keys(plan: LogicalPlan, folds: &Folds) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let LogicalPlan::Distinct(Distinct::All(input)) = join.left.as_ref() else {
        return Ok(Transformed::no(plan));
    };
    let semi = match join.join_type {
        JoinType::LeftSemi => true,
        JoinType::LeftAnti => false,
        _ => return Ok(Transformed::no(plan)),
    };
    let fields = input.schema();
    let right_fields = join.right.schema();
    if join.null_equality != NullEquality::NullEqualsNull
        || join.filter.is_some()
        || join.on.len() != fields.fields().len()
    {
        return Ok(Transformed::no(plan));
    }
    let mut on = Vec::with_capacity(join.on.len());
    let mut kept = Vec::new();
    for (index, (left, right)) in join.on.iter().enumerate() {
        let target = left.get_type(fields).ok().filter(is_ltz_timestamp);
        let right_wall = key_wall(right, right_fields);
        if let (Some(target), Some(wall)) = (&target, right_wall)
            && let Some(value) = column_constant(input, index, folds)
            && let Some((_, Some(_))) = returning_wall(&value, target, folds)
        {
            on.push((made_wall(left), wall));
            continue;
        }
        let right_index = match right {
            Expr::Column(column) => right_fields.index_of_column(column).ok(),
            _ => None,
        };
        let left_wall = key_wall(left, fields).filter(|wall| {
            matches!(wall, Expr::Column(column) if fields.index_of_column(column).ok() == Some(index))
        });
        let target = right.get_type(right_fields).ok().filter(is_ltz_timestamp);
        if semi
            && let (Some(target), Some(wall), Some(right_index)) = (target, left_wall, right_index)
            && let Some(value) = column_constant(&join.right, right_index, folds)
            && let Some((_, Some(wall_literal))) = returning_wall(&value, &target, folds)
        {
            kept.push(compared(wall, Operator::Eq, wall_literal));
        }
        on.push((left.clone(), right.clone()));
    }
    if on == join.on && kept.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let input = match kept
        .into_iter()
        .reduce(|left, right| compared(left, Operator::And, right))
    {
        Some(predicate) => Arc::new(LogicalPlan::Filter(Filter::try_new(
            predicate,
            Arc::clone(input),
        )?)),
        None => Arc::clone(input),
    };
    let left = LogicalPlan::Distinct(Distinct::All(input));
    Ok(Transformed::yes(LogicalPlan::Join(Join::try_new(
        Arc::new(left),
        Arc::clone(&join.right),
        on,
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        join.null_aware,
    )?)))
}

fn set_operation_instants(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let LogicalPlan::Distinct(Distinct::All(input)) = join.left.as_ref() else {
        return Ok(Transformed::no(plan));
    };
    let fields = input.schema();
    if !matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        || join.null_equality != NullEquality::NullEqualsNull
        || join.filter.is_some()
        || join.on.len() != fields.fields().len()
    {
        return Ok(Transformed::no(plan));
    }
    let mut instants = Vec::with_capacity(join.on.len());
    for (index, (left, right)) in join.on.iter().enumerate() {
        let target = right
            .get_type(join.right.schema())
            .ok()
            .filter(is_ltz_timestamp);
        let column = read_back_wall(left, fields).map(|wall| peeled(wall, fields));
        let seamed = match (target, column) {
            (Some(target), Some(Expr::Column(column)))
                if fields.index_of_column(&column).ok() == Some(index) =>
            {
                Some(target)
            }
            _ => None,
        };
        instants.push(seamed);
    }
    if instants.iter().all(Option::is_none) {
        return Ok(Transformed::no(plan));
    }
    let mut projected = Vec::with_capacity(instants.len());
    let mut on = Vec::with_capacity(instants.len());
    for (index, ((left, right), target)) in join.on.iter().zip(&instants).enumerate() {
        let (qualifier, field) = fields.qualified_field(index);
        let column = Expr::Column(Column::from((qualifier, field)));
        if let Some(target) = target {
            let Some(seamed) = crate::zone_seam::seam_call(column.clone(), target, false) else {
                return Ok(Transformed::no(plan));
            };
            projected.push(seamed.alias_qualified(qualifier.cloned(), field.name()));
            on.push((column, right.clone()));
        } else {
            projected.push(column);
            on.push((left.clone(), right.clone()));
        }
    }
    let projection = Projection::try_new(projected, Arc::clone(input))?;
    let left = LogicalPlan::Distinct(Distinct::All(Arc::new(LogicalPlan::Projection(projection))));
    Ok(Transformed::yes(LogicalPlan::Join(Join::try_new(
        Arc::new(left),
        Arc::clone(&join.right),
        on,
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        join.null_aware,
    )?)))
}

fn localize_wall(expr: Expr, walls: &Walls) -> Transformed<Expr> {
    let schema = walls.schema;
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
                .map(|read| folded_read(read, value, walls))
                .or_else(|| make_wall(value, field, false, schema))
        }
        Expr::TryCast(TryCast { expr: value, field }) => {
            read_wall(value, field.data_type(), true, schema)
                .or_else(|| make_wall(value, field, true, schema))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Minus,
            right,
        }) => subtracted_walls(left, right, schema),
        _ => return localize_comparison(expr, walls),
    };
    match localized {
        Some(localized) => Transformed::yes(localized),
        None => Transformed::no(expr),
    }
}

fn localize_comparison(expr: Expr, walls: &Walls) -> Transformed<Expr> {
    let localized = match &expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => compared_walls(left, *op, right, walls)
            .or_else(|| wall_fold::unwound_comparison(left, *op, right, walls)),
        Expr::Between(between) => between_walls(between, walls),
        Expr::InList(in_list) => listed_walls(in_list, walls),
        _ => None,
    };
    match localized {
        Some(localized) => Transformed::yes(localized),
        None => Transformed::no(expr),
    }
}

fn untagged(node: Expr, session_ntz: bool, schema: &DFSchema) -> Transformed<Expr> {
    match node {
        Expr::Literal(value, Some(metadata))
            if crate::spark_type_planner::is_written_ltz_mark(&metadata) =>
        {
            Transformed::yes(Expr::Literal(value, None))
        }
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

fn unstaged(node: Expr) -> Transformed<Expr> {
    match node {
        Expr::Cast(cast) => Transformed::yes(*cast.expr),
        other => Transformed::no(other),
    }
}

fn shielded(node: Expr, localizes: bool, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !(localizes && is_staged(&node)) {
        return Ok(Transformed::no(node));
    }
    let inside = node.transform_up(|node| Ok(localize_date_trunc(node, schema)))?;
    Ok(Transformed::new(
        inside.data,
        inside.transformed,
        TreeNodeRecursion::Jump,
    ))
}

fn localize_node(
    plan: LogicalPlan,
    built_ntz: bool,
    folds: &Folds,
) -> Result<Transformed<LogicalPlan>> {
    let values = matches!(plan, LogicalPlan::Values(_));
    let strips = !(built_ntz && values);
    let localizes = built_ntz && !values;
    let unwraps = !built_ntz && !values;
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let walls = Walls {
            schema: &schema,
            folds,
            hoisted: false,
            every_kind: !built_ntz,
        };
        let compared = if unwraps && reads_a_wall(&expr) {
            expr.transform_up(|node| Ok(localize_comparison(node, &walls)))?
        } else {
            Transformed::no(expr)
        };
        let rewritten = compared.transform_data(|expr| {
            expr.transform_down_up(
                |node| shielded(node, localizes, &schema),
                |node| {
                    if localizes && is_staged(&node) {
                        return Ok(unstaged(node));
                    }
                    let node = if strips {
                        untagged(node, built_ntz, &schema)
                    } else {
                        Transformed::no(node)
                    };
                    let node =
                        node.transform_data(|node| Ok(localize_date_trunc(node, &schema)))?;
                    let node = node.transform_data(|node| {
                        Ok(crate::timestamp_ntz_cast::rendered_text_cast(node, &schema))
                    })?;
                    if localizes {
                        node.transform_data(|node| Ok(localize_wall(node, &walls)))
                    } else {
                        Ok(node)
                    }
                },
            )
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
