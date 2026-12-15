use std::cmp::Ordering;

use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::expr::{NullTreatment, WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::{
    Expr as Built, LogicalPlan, LogicalPlanBuilder, SortExpr, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition,
};
use repark_plan_logical::{
    Expr, Frame, FrameBound, FrameUnit, SortKey, Window, WindowCall, WindowFunction as Function,
};
use repark_types::DataType;

use crate::casts;
use crate::exprs::function_name;
use crate::functions::{Handle, Shape};
use crate::translate::{Step, Stop, Translator};
use crate::types;

const BOUND: &str = "Window frame bound";

type Keys = (Vec<Built>, Vec<SortExpr>);

impl Translator<'_> {
    pub(crate) fn window_node(
        &mut self,
        node: &Window,
        input: LogicalPlan,
        depth: usize,
    ) -> Step<LogicalPlan> {
        let mut groups: Vec<(Keys, Vec<Built>)> = Vec::new();
        for definition in &node.functions {
            let (keys, call) = self.window_call(&definition.call, depth)?;
            let named = call.alias(self.naming.id(definition.column.id));
            match groups.iter_mut().find(|(seen, _)| *seen == keys) {
                Some((_, calls)) => calls.push(named),
                None => groups.push((keys, vec![named])),
            }
        }
        let mut plan = input;
        for (_, calls) in groups {
            plan = LogicalPlanBuilder::from(plan).window(calls)?.build()?;
        }
        Ok(plan)
    }

    fn window_call(&mut self, call: &WindowCall, depth: usize) -> Step<(Keys, Built)> {
        let id = call.signature().id();
        let windowed = self
            .functions
            .windowed(id)
            .cloned()
            .ok_or_else(|| Stop::not(function_name(id)))?;
        let (arguments, distinct, filter) = match &call.function {
            Function::Aggregate(aggregate) => {
                if !aggregate.order.is_empty() {
                    return Err(Stop::not(format!("{} in order", function_name(id))));
                }
                let filter = match &aggregate.filter {
                    Some(condition) => Some(Box::new(self.expr(condition, depth)?)),
                    None => None,
                };
                let arguments = self.arguments(&aggregate.arguments, depth)?;
                let arguments = match &windowed.definition {
                    WindowFunctionDefinition::AggregateUDF(udaf) => casts::widen(
                        udaf,
                        &aggregate.signature,
                        &aggregate.arguments,
                        aggregate.distinct,
                        arguments,
                    )?,
                    WindowFunctionDefinition::WindowUDF(_) => arguments,
                };
                (arguments, aggregate.distinct, filter)
            }
            Function::Window(called) => (self.arguments(&called.arguments, depth)?, false, None),
        };
        let (args, null_treatment) =
            flagged(arguments, windowed.flag).ok_or_else(|| Stop::not(function_name(id)))?;
        let partition_by = self.arguments(&call.partition, depth)?;
        let mut order_by = self.sort_keys(&call.order, depth)?;
        let window_frame = self.frame(&call.frame, &call.order)?;
        window_frame.regularize_order_bys(&mut order_by)?;
        let keys = (partition_by.clone(), order_by.clone());
        let built = Built::WindowFunction(Box::new(WindowFunction {
            fun: windowed.definition,
            params: WindowFunctionParams {
                args,
                partition_by,
                order_by,
                window_frame,
                filter,
                null_treatment,
                distinct,
            },
        }));
        Ok((keys, built))
    }

    fn frame(&self, frame: &Frame, order: &[SortKey]) -> Step<WindowFrame> {
        let units = match frame.unit {
            FrameUnit::Rows => WindowFrameUnits::Rows,
            FrameUnit::Range => WindowFrameUnits::Range,
        };
        let key = match (frame.unit, order) {
            (FrameUnit::Range, [single]) => Some(single.value.data_type()),
            _ => None,
        };
        let start = self.bound(&frame.start, frame.unit, key.as_ref())?;
        let end = self.bound(&frame.end, frame.unit, key.as_ref())?;
        Ok(WindowFrame::new_bounds(units, start, end))
    }

    fn bound(
        &self,
        bound: &FrameBound,
        unit: FrameUnit,
        key: Option<&DataType>,
    ) -> Step<WindowFrameBound> {
        let value = match bound {
            FrameBound::UnboundedPreceding => {
                return Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(None)));
            }
            FrameBound::CurrentRow => return Ok(WindowFrameBound::CurrentRow),
            FrameBound::UnboundedFollowing => {
                return Ok(WindowFrameBound::Following(ScalarValue::UInt64(None)));
            }
            FrameBound::Preceding(value) | FrameBound::Following(value) => self.constant(value)?,
        };
        if value.is_null() {
            return Err(Stop::not(BOUND.to_string()));
        }
        match unit {
            FrameUnit::Rows => rows(&value),
            FrameUnit::Range => range(value, key),
        }
    }

    fn constant(&self, value: &Expr) -> Step<ScalarValue> {
        match value {
            Expr::Literal(scalar) => types::scalar(scalar).ok_or_else(|| {
                Stop::not(format!("literal {}", scalar.data_type().simple_string()))
            }),
            Expr::Cast(cast) => {
                let target = types::arrow(&cast.data_type).ok_or_else(|| {
                    Stop::not(format!("cast to {}", cast.data_type.simple_string()))
                })?;
                Ok(self.constant(&cast.input)?.cast_to(&target)?)
            }
            Expr::Call(call) => {
                let negative = matches!(
                    self.functions.scalar(call.signature.id()),
                    Some(Handle::Shape(Shape::Negative))
                );
                match (negative, call.arguments.as_slice()) {
                    (true, [single]) => Ok(self.constant(single)?.arithmetic_negate()?),
                    _ => Err(Stop::not(BOUND.to_string())),
                }
            }
            Expr::Column(_)
            | Expr::Outer(_)
            | Expr::Variable(_)
            | Expr::Case(_)
            | Expr::Field(_)
            | Expr::Element(_)
            | Expr::Lambda(_)
            | Expr::Subquery(_) => Err(Stop::not(BOUND.to_string())),
        }
    }
}

fn flagged(
    mut arguments: Vec<Built>,
    flag: Option<usize>,
) -> Option<(Vec<Built>, Option<NullTreatment>)> {
    let Some(at) = flag.filter(|at| arguments.len() > *at) else {
        return Some((arguments, None));
    };
    if arguments.len() != at + 1 {
        return None;
    }
    let Some(Built::Literal(ScalarValue::Boolean(Some(ignore)), _)) = arguments.pop() else {
        return None;
    };
    Some((arguments, ignore.then_some(NullTreatment::IgnoreNulls)))
}

fn rows(value: &ScalarValue) -> Step<WindowFrameBound> {
    if !value.data_type().is_integer() {
        return Err(Stop::not(BOUND.to_string()));
    }
    let ScalarValue::Int64(Some(offset)) = value.cast_to(&ArrowType::Int64)? else {
        return Err(Stop::not(BOUND.to_string()));
    };
    let distance = ScalarValue::UInt64(Some(offset.unsigned_abs()));
    Ok(if offset < 0 {
        WindowFrameBound::Preceding(distance)
    } else {
        WindowFrameBound::Following(distance)
    })
}

fn range(value: ScalarValue, key: Option<&DataType>) -> Step<WindowFrameBound> {
    let over = || {
        Stop::not(format!(
            "Window range frame over {}",
            key.map_or_else(|| "no key".to_string(), DataType::simple_string)
        ))
    };
    if key.and_then(types::arrow) != Some(value.data_type()) {
        return Err(over());
    }
    let zero = ScalarValue::new_zero(&value.data_type())?;
    match value.partial_cmp(&zero) {
        Some(Ordering::Less) => Ok(WindowFrameBound::Preceding(value.arithmetic_negate()?)),
        Some(Ordering::Equal | Ordering::Greater) => Ok(WindowFrameBound::Following(value)),
        None => Err(over()),
    }
}
