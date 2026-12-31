use std::cell::OnceCell;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::execution_props::ExecutionProps;
use datafusion::logical_expr::expr::{Case, Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_expr_common::datum::apply_cmp;

use crate::spark_type_planner::{is_written_ltz_cast, is_written_ltz_literal};
use crate::timestamp_ntz_cast::{TIMESTAMP_NTZ_CAST_NAME, TRY_TIMESTAMP_NTZ_CAST_NAME};
use crate::zone_seam::{TRY_ZONE_SEAM_NAME, ZONE_SEAM_NAME};

const SESSION_CALENDAR: [&str; 5] = [
    ZONE_SEAM_NAME,
    TRY_ZONE_SEAM_NAME,
    TIMESTAMP_NTZ_CAST_NAME,
    TRY_TIMESTAMP_NTZ_CAST_NAME,
    "to_timestamp_ltz",
];

const GAP_PROBES: [i64; 6] = [1, 2, 3, 6, 12, 25];
const HOUR_MICROS: i64 = 3_600_000_000;
const INSTANT_ZONE: &str = "UTC";
const WALL_BOUND_NAME: &str = "__repark_wall_bound__";

const EVERY_KIND_INSTANTS: [&str; 4] = [
    "timestamp_seconds",
    "timestamp_millis",
    "timestamp_micros",
    "to_timestamp_ltz",
];

pub(super) fn holds_written_literal(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|node| Ok(is_written_ltz_literal(node)))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    });
    found || walked.is_err()
}

pub(super) fn instant_in_every_kind(expr: &Expr, schema: &DFSchema) -> bool {
    let zoned = |node: &Expr| {
        node.get_type(schema)
            .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
    };
    !expr
        .exists(|node| {
            if is_written_ltz_literal(node) || is_written_ltz_cast(node) {
                return Ok(false);
            }
            let source = match node {
                Expr::ScalarFunction(function) => {
                    !EVERY_KIND_INSTANTS.contains(&function.func.name())
                }
                Expr::Cast(Cast { expr: value, .. })
                | Expr::TryCast(TryCast { expr: value, .. }) => !zoned(value),
                Expr::Literal(..) | Expr::ScalarVariable(..) => true,
                _ => false,
            };
            Ok(source && zoned(node))
        })
        .unwrap_or(true)
}

pub(super) fn cast_volatile_only(expr: &Expr) -> bool {
    !expr
        .exists(|node| {
            Ok(matches!(node, Expr::ScalarFunction(function)
            if function.func.signature().volatility == Volatility::Volatile
                && !matches!(
                    function.func.name(),
                    crate::timestamp_ntz_cast::TIMESTAMP_NTZ_CAST_NAME
                        | crate::timestamp_ntz_cast::TRY_TIMESTAMP_NTZ_CAST_NAME
                )))
        })
        .unwrap_or(true)
}

pub(super) fn reads_a_wall(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(node, Expr::ScalarFunction(function) if matches!(
            function.func.name(),
            crate::zone_seam::ZONE_SEAM_NAME
                | crate::zone_seam::TRY_ZONE_SEAM_NAME
                | "to_timestamp"
                | "try_to_timestamp"
        )))
    })
    .unwrap_or(false)
}

pub(super) fn session_calendar(name: &str) -> bool {
    SESSION_CALENDAR.contains(&name)
}

pub(super) fn unwound_comparison(
    left: &Expr,
    op: Operator,
    right: &Expr,
    walls: &super::Walls,
) -> Option<Expr> {
    if walls.every_kind || !super::is_comparison(op) {
        return None;
    }
    let unwound_left = unwound_nanos(left, walls.schema);
    let unwound_right = unwound_nanos(right, walls.schema);
    if unwound_left.is_none() && unwound_right.is_none() {
        return None;
    }
    Some(super::compared(
        unwound_left.unwrap_or_else(|| left.clone()),
        op,
        unwound_right.unwrap_or_else(|| right.clone()),
    ))
}

fn unwound_nanos(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::Cast(Cast {
        expr: widened,
        field,
    }) = expr
    else {
        return None;
    };
    let Expr::ScalarFunction(function) = widened.as_ref() else {
        return None;
    };
    if !crate::timestamp_ns_cast::is_timestamp_ns_cast(widened) {
        return None;
    }
    let [source] = function.args.as_slice() else {
        return None;
    };
    let zoned = function.func.name() == crate::timestamp_ns_cast::TIMESTAMPTZ_NS_CAST_NAME;
    let source_type = source.get_type(schema).ok()?;
    let (
        DataType::Timestamp(TimeUnit::Microsecond, from),
        DataType::Timestamp(TimeUnit::Microsecond, to),
    ) = (&source_type, field.data_type())
    else {
        return None;
    };
    if from.is_some() != zoned || to.is_some() != zoned {
        return None;
    }
    if &source_type == field.data_type() {
        return Some(source.clone());
    }
    Some(Expr::Cast(Cast::new(
        Box::new(source.clone()),
        field.data_type().clone(),
    )))
}

pub(crate) struct Folds<'a> {
    config: &'a ConfigOptions,
    props: OnceCell<ExecutionProps>,
}

impl<'a> Folds<'a> {
    pub(crate) fn new(config: &'a ConfigOptions) -> Self {
        Self {
            config,
            props: OnceCell::new(),
        }
    }

    fn props(&self) -> &ExecutionProps {
        self.props.get_or_init(|| {
            let mut props = ExecutionProps::new();
            props.config_options = Some(Arc::new(self.config.clone()));
            props
        })
    }

    pub(super) fn session_wall(&self, value: &ScalarValue) -> Option<Expr> {
        let made = crate::timestamp_ntz_cast::timestamp_ntz_cast_expr(
            Expr::Literal(value.clone(), None),
            false,
        );
        let ScalarValue::TimestampMicrosecond(Some(wall_value), _) = self.evaluate(&made)? else {
            return None;
        };
        Some(Expr::Literal(
            ScalarValue::TimestampMicrosecond(Some(wall_value), None),
            None,
        ))
    }

    pub(super) fn pre_images(&self, instant: i64, target: &DataType) -> Option<Vec<i64>> {
        let wall_at = |at: i64| match self.session_wall(&ScalarValue::TimestampMicrosecond(
            Some(at),
            Some(INSTANT_ZONE.into()),
        ))? {
            Expr::Literal(ScalarValue::TimestampMicrosecond(Some(wall_value), None), _) => {
                Some(wall_value)
            }
            _ => None,
        };
        let reads_back = |wall_value: i64| {
            let literal = Expr::Literal(
                ScalarValue::TimestampMicrosecond(Some(wall_value), None),
                None,
            );
            let read = crate::zone_seam::seam_call(literal, target, false)?;
            match self.evaluate(&read)? {
                ScalarValue::TimestampMicrosecond(Some(read_back), _) => Some(read_back == instant),
                _ => None,
            }
        };
        let mut images = Vec::new();
        let own = wall_at(instant)?;
        if reads_back(own)? {
            images.push(own);
        }
        for hours in GAP_PROBES {
            let before = instant.checked_sub(hours.checked_mul(HOUR_MICROS)?)?;
            let offset = wall_at(before)?.checked_sub(before)?;
            let candidate = instant.checked_add(offset)?;
            if !images.contains(&candidate) && reads_back(candidate)? {
                images.push(candidate);
            }
        }
        Some(images)
    }

    pub(crate) fn evaluate(&self, expr: &Expr) -> Option<ScalarValue> {
        if !foldable(expr) {
            return None;
        }
        let physical = create_physical_expr(expr, &DFSchema::empty(), self.props()).ok()?;
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .ok()?;
        let array = physical.evaluate(&batch).ok()?.into_array(1).ok()?;
        ScalarValue::try_from_array(&array, 0).ok()
    }

    pub(crate) fn constant(&self, expr: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
        let folded = expr
            .clone()
            .transform_up(|node| {
                let value = self
                    .conditional(&node, schema)
                    .and_then(|value| retyped(value, &node, schema));
                Ok(match value {
                    Some(value) => Transformed::yes(Expr::Literal(value, None)),
                    None => Transformed::no(node),
                })
            })
            .ok()?
            .data;
        self.evaluate(&folded)
    }

    fn conditional(&self, node: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
        match node {
            Expr::ScalarFunction(function) => self.function_value(function),
            Expr::Case(case) => self.case_value(case),
            Expr::ScalarSubquery(subquery) => self.subquery_value(&subquery.subquery, schema),
            _ => None,
        }
    }

    fn function_value(&self, function: &ScalarFunction) -> Option<ScalarValue> {
        match (function.func.name(), function.args.as_slice()) {
            ("coalesce" | "nvl" | "ifnull", args) => self.first_present(args),
            ("nvl2", [tested, present, absent]) => {
                self.chosen(&tested.clone().is_not_null(), present, absent)
            }
            ("if", [condition, then, otherwise]) => self.chosen(condition, then, otherwise),
            _ => None,
        }
    }

    fn first_present(&self, args: &[Expr]) -> Option<ScalarValue> {
        for arg in args {
            let value = self.evaluate(arg)?;
            if !value.is_null() {
                return Some(value);
            }
        }
        None
    }

    fn chosen(&self, condition: &Expr, then: &Expr, otherwise: &Expr) -> Option<ScalarValue> {
        match self.evaluate(condition) {
            Some(ScalarValue::Boolean(Some(true))) => self.evaluate(then),
            Some(ScalarValue::Boolean(_)) => self.evaluate(otherwise),
            Some(_) => None,
            None if condition.is_volatile() => None,
            None => self.same(&[then, otherwise]),
        }
    }

    fn case_value(&self, case: &Case) -> Option<ScalarValue> {
        let mut values = Vec::new();
        for (when, then) in &case.when_then_expr {
            let condition = match &case.expr {
                Some(base) => base.as_ref().clone().eq(when.as_ref().clone()),
                None => when.as_ref().clone(),
            };
            match self.evaluate(&condition) {
                Some(ScalarValue::Boolean(Some(true))) => {
                    values.push(then.as_ref());
                    return self.same(&values);
                }
                Some(ScalarValue::Boolean(_)) => {}
                Some(_) => return None,
                None if condition.is_volatile() => return None,
                None => values.push(then.as_ref()),
            }
        }
        values.push(case.else_expr.as_deref()?);
        self.same(&values)
    }

    fn same(&self, values: &[&Expr]) -> Option<ScalarValue> {
        let (first, rest) = values.split_first()?;
        let value = self.evaluate(first)?;
        for other in rest {
            if self.evaluate(other)? != value {
                return None;
            }
        }
        Some(value)
    }

    fn subquery_value(&self, plan: &LogicalPlan, schema: &DFSchema) -> Option<ScalarValue> {
        match plan {
            LogicalPlan::SubqueryAlias(alias) => self.subquery_value(&alias.input, schema),
            LogicalPlan::Projection(projection) => {
                let [expr] = projection.expr.as_slice() else {
                    return None;
                };
                let LogicalPlan::EmptyRelation(empty) = projection.input.as_ref() else {
                    return None;
                };
                if !empty.produce_one_row {
                    return None;
                }
                self.constant(expr, empty.schema.as_ref())
                    .or_else(|| self.constant(expr, schema))
            }
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct WallBound {
    op: Operator,
    wall_left: bool,
    made: bool,
    signature: Signature,
}

#[must_use]
pub fn wall_bound_parts(function: &ScalarFunction) -> Option<(Operator, bool, &Expr, &Expr)> {
    let bounded = function.func.inner().downcast_ref::<WallBound>()?;
    let [_, read, bound] = function.args.as_slice() else {
        return None;
    };
    Some((bounded.op, bounded.wall_left, read, bound))
}

pub(super) fn bound_call(
    op: Operator,
    wall_left: bool,
    source: Option<Expr>,
    wall: Expr,
    read: Expr,
    bound: Expr,
) -> Expr {
    let bounded = WallBound {
        op,
        wall_left,
        made: source.is_some(),
        signature: Signature::any(3, Volatility::Stable),
    };
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(bounded)),
        vec![source.unwrap_or(wall), read, bound],
    ))
}

impl WallBound {
    fn ordered(&self, side: Expr, other: Expr) -> Expr {
        let (left, right) = if self.wall_left {
            (side, other)
        } else {
            (other, side)
        };
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), self.op, Box::new(right)))
    }

    fn decided(&self, args: &[Expr], info: &SimplifyContext) -> Option<Expr> {
        let [side, read, bound] = args else {
            return None;
        };
        let folds = Folds::new(info.config_options());
        let value = match bound {
            Expr::Literal(value, _) => value.clone(),
            other => folds.evaluate(other)?,
        };
        let (instant, wall) = super::returning_wall(&value, &value.data_type(), &folds)?;
        let (operand, literal) = match wall {
            Some(_) if self.made => (side, Expr::Literal(instant, None)),
            Some(wall) => (side, wall),
            None => (read, Expr::Literal(instant, None)),
        };
        Some(self.ordered(operand.clone(), literal_as(literal, operand, info)?))
    }
}

fn literal_as(literal: Expr, operand: &Expr, info: &SimplifyContext) -> Option<Expr> {
    let Expr::Literal(value, _) = literal else {
        return None;
    };
    let data_type = info.get_data_type(operand).ok()?;
    if value.data_type() == data_type {
        return Some(Expr::Literal(value, None));
    }
    Some(Expr::Literal(value.cast_to(&data_type).ok()?, None))
}

impl ScalarUDFImpl for WallBound {
    fn name(&self) -> &str {
        WALL_BOUND_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [_, read, bound] = args.args.as_slice() else {
            return Err(DataFusionError::Internal(format!(
                "'{}' expects a wall, its reading and a bound",
                self.name()
            )));
        };
        if self.wall_left {
            apply_cmp(self.op, read, bound)
        } else {
            apply_cmp(self.op, bound, read)
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        Ok(match self.decided(&args, info) {
            Some(expr) => ExprSimplifyResult::Simplified(expr),
            None => ExprSimplifyResult::Original(args),
        })
    }
}

fn retyped(value: ScalarValue, node: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
    let target = node.get_type(schema).ok()?;
    if value.data_type() == target {
        return Some(value);
    }
    value.cast_to(&target).ok()
}

fn foldable(expr: &Expr) -> bool {
    !expr
        .exists(|node| {
            Ok(match node {
                Expr::ScalarFunction(function) => !evaluable(function),
                Expr::Literal(..)
                | Expr::Alias(_)
                | Expr::Cast(_)
                | Expr::TryCast(_)
                | Expr::BinaryExpr(_)
                | Expr::Not(_)
                | Expr::Negative(_)
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::IsTrue(_)
                | Expr::IsFalse(_)
                | Expr::IsUnknown(_)
                | Expr::IsNotTrue(_)
                | Expr::IsNotFalse(_)
                | Expr::IsNotUnknown(_)
                | Expr::Between(_)
                | Expr::Case(_)
                | Expr::InList(_)
                | Expr::Like(_)
                | Expr::SimilarTo(_) => false,
                _ => true,
            })
        })
        .unwrap_or(true)
}

fn evaluable(function: &ScalarFunction) -> bool {
    let signature = function.func.signature();
    match signature.volatility {
        Volatility::Immutable => true,
        Volatility::Stable => !matches!(signature.type_signature, TypeSignature::Nullary),
        Volatility::Volatile => SESSION_CALENDAR.contains(&function.func.name()),
    }
}
