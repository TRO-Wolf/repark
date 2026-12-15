use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::expr::{
    AggregateFunction, Case as Choice, InList, Like, ScalarFunction,
};
use datafusion::logical_expr::{
    BinaryExpr, Cast as CastTo, Expr as Built, ScalarUDF, SortExpr, TryCast,
};
use repark_function_api::FunctionId;
use repark_plan_logical::{
    AggregateCall, Call, Case, Cast, CastKind, ElementAccess, Expr, FieldAccess, SortKey,
};
use repark_types::DataType;

use crate::casts;
use crate::functions::{Handle, Shape};
use crate::translate::{Step, Stop, Translator};
use crate::types;

pub(crate) fn function_name(id: &FunctionId) -> String {
    format!("function {}", id.name())
}

impl Translator<'_> {
    pub(crate) fn expr(&mut self, value: &Expr, depth: usize) -> Step<Built> {
        let depth = crate::translate::deeper(depth)?;
        match value {
            Expr::Column(reference) => Ok(self.naming.column(reference.id)),
            Expr::Literal(scalar) => types::scalar(scalar)
                .map(|value| Built::Literal(value, None))
                .ok_or_else(|| {
                    Stop::not(format!("literal {}", scalar.data_type().simple_string()))
                }),
            Expr::Call(call) => self.call(call, depth),
            Expr::Cast(cast) => self.cast(cast, depth),
            Expr::Field(access) => self.field(access, depth),
            Expr::Case(case) => self.case(case, depth),
            Expr::Element(access) => self.element(access, depth),
            Expr::Outer(_) | Expr::Variable(_) | Expr::Lambda(_) | Expr::Subquery(_) => {
                Err(Stop::not(kind_name(value)))
            }
        }
    }

    pub(crate) fn arguments(&mut self, arguments: &[Expr], depth: usize) -> Step<Vec<Built>> {
        arguments
            .iter()
            .map(|argument| self.expr(argument, depth))
            .collect()
    }

    fn call(&mut self, call: &Call, depth: usize) -> Step<Built> {
        let id = call.signature.id();
        let handle = self
            .functions
            .scalar(id)
            .cloned()
            .ok_or_else(|| Stop::not(function_name(id)))?;
        let mut arguments = self.arguments(&call.arguments, depth)?;
        match handle {
            Handle::Scalar(udf) => Ok(Built::ScalarFunction(ScalarFunction::new_udf(
                udf,
                casts::elements(call, arguments)?,
            ))),
            Handle::Shape(Shape::In) => {
                if arguments.is_empty() {
                    return Err(Stop::not(function_name(id)));
                }
                let value = arguments.remove(0);
                Ok(Built::InList(InList::new(
                    Box::new(value),
                    arguments,
                    false,
                )))
            }
            Handle::Shape(shape) => {
                shaped(shape, arguments).ok_or_else(|| Stop::not(function_name(id)))
            }
            Handle::Pairs { map, list } => {
                pairs(&map, &list, arguments).ok_or_else(|| Stop::not(function_name(id)))
            }
            Handle::Reversed(udf) => {
                reversed(&udf, arguments).ok_or_else(|| Stop::not(function_name(id)))
            }
        }
    }

    fn cast(&mut self, cast: &Cast, depth: usize) -> Step<Built> {
        let target = types::arrow(&cast.data_type)
            .ok_or_else(|| Stop::not(format!("cast to {}", cast.data_type.simple_string())))?;
        let input = Box::new(self.expr(&cast.input, depth)?);
        Ok(match cast.kind {
            CastKind::Try => Built::TryCast(TryCast::new(input, target)),
            CastKind::Explicit | CastKind::Store | CastKind::Implicit => {
                Built::Cast(CastTo::new(input, target))
            }
        })
    }

    fn field(&mut self, access: &FieldAccess, depth: usize) -> Step<Built> {
        let input_type = access.input.data_type();
        let DataType::Struct(fields) = &input_type else {
            return Err(Stop::not("Field".to_string()));
        };
        let name = usize::try_from(access.ordinal)
            .ok()
            .and_then(|ordinal| fields.get(ordinal))
            .map(|field| field.name().to_string())
            .ok_or_else(|| Stop::not("Field".to_string()))?;
        let udf = self
            .functions
            .field()
            .cloned()
            .ok_or_else(|| Stop::not("Field".to_string()))?;
        let input = self.expr(&access.input, depth)?;
        Ok(Built::ScalarFunction(ScalarFunction::new_udf(
            udf,
            vec![input, Built::Literal(ScalarValue::Utf8(Some(name)), None)],
        )))
    }

    fn case(&mut self, case: &Case, depth: usize) -> Step<Built> {
        let mut branches = Vec::with_capacity(case.branches.len());
        for branch in &case.branches {
            let condition = self.expr(&branch.condition, depth)?;
            let value = self.expr(&branch.value, depth)?;
            branches.push((Box::new(condition), Box::new(value)));
        }
        let otherwise = match &case.otherwise {
            Some(value) => Some(Box::new(self.expr(value, depth)?)),
            None => None,
        };
        Ok(Built::Case(Choice::new(None, branches, otherwise)))
    }

    fn element(&mut self, access: &ElementAccess, depth: usize) -> Step<Built> {
        let input_type = access.input.data_type();
        let udf = if matches!(input_type, DataType::Array { .. }) {
            self.functions.item()
        } else if matches!(input_type, DataType::Map { .. }) {
            self.functions.field()
        } else {
            None
        }
        .cloned()
        .ok_or_else(|| Stop::not("Element".to_string()))?;
        let input = self.expr(&access.input, depth)?;
        let key = self.expr(&access.key, depth)?;
        Ok(Built::ScalarFunction(ScalarFunction::new_udf(
            udf,
            vec![input, key],
        )))
    }

    pub(crate) fn aggregate(&mut self, call: &AggregateCall, depth: usize) -> Step<Built> {
        let id = call.signature.id();
        let udaf = self
            .functions
            .aggregate(id)
            .cloned()
            .ok_or_else(|| Stop::not(function_name(id)))?;
        let arguments = self.arguments(&call.arguments, depth)?;
        let arguments = casts::widen(
            &udaf,
            &call.signature,
            &call.arguments,
            call.distinct,
            arguments,
        )?;
        let filter = match &call.filter {
            Some(condition) => Some(Box::new(self.expr(condition, depth)?)),
            None => None,
        };
        let order = self.sort_keys(&call.order, depth)?;
        Ok(Built::AggregateFunction(AggregateFunction::new_udf(
            udaf,
            arguments,
            call.distinct,
            filter,
            order,
            None,
        )))
    }

    pub(crate) fn sort_keys(&mut self, keys: &[SortKey], depth: usize) -> Step<Vec<SortExpr>> {
        keys.iter()
            .map(|key| {
                self.expr(&key.value, depth)
                    .map(|value| SortExpr::new(value, key.ascending, key.nulls_first))
            })
            .collect()
    }
}

fn pairs(map: &Arc<ScalarUDF>, list: &Arc<ScalarUDF>, arguments: Vec<Built>) -> Option<Built> {
    if !arguments.len().is_multiple_of(2) {
        return None;
    }
    let mut keys = Vec::with_capacity(arguments.len() / 2);
    let mut values = Vec::with_capacity(arguments.len() / 2);
    for (at, argument) in arguments.into_iter().enumerate() {
        if at.is_multiple_of(2) {
            keys.push(argument);
        } else {
            values.push(argument);
        }
    }
    let listed = |items| Built::ScalarFunction(ScalarFunction::new_udf(Arc::clone(list), items));
    Some(Built::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(map),
        vec![listed(keys), listed(values)],
    )))
}

fn reversed(udf: &Arc<ScalarUDF>, arguments: Vec<Built>) -> Option<Built> {
    let mut arguments = arguments.into_iter();
    let first = arguments.next()?;
    let second = arguments.next()?;
    let from_start = arguments
        .next()
        .is_none_or(|third| matches!(third, Built::Literal(ScalarValue::Int32(Some(1)), _)));
    if !from_start || arguments.next().is_some() {
        return None;
    }
    Some(Built::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(udf),
        vec![second, first],
    )))
}

fn shaped(shape: Shape, arguments: Vec<Built>) -> Option<Built> {
    let mut arguments = arguments.into_iter();
    let first = Box::new(arguments.next()?);
    let second = arguments.next().map(Box::new);
    if arguments.next().is_some() {
        return None;
    }
    Some(match (shape, second) {
        (Shape::Binary(operator), Some(second)) => {
            Built::BinaryExpr(BinaryExpr::new(first, operator, second))
        }
        (Shape::Like { case_insensitive }, Some(pattern)) => {
            Built::Like(Like::new(false, first, pattern, None, case_insensitive))
        }
        (Shape::Not, None) => Built::Not(first),
        (Shape::Negative, None) => Built::Negative(first),
        (Shape::Positive, None) => *first,
        (Shape::IsNull, None) => Built::IsNull(first),
        (Shape::IsNotNull, None) => Built::IsNotNull(first),
        (
            Shape::Binary(_)
            | Shape::Like { .. }
            | Shape::Not
            | Shape::Negative
            | Shape::Positive
            | Shape::IsNull
            | Shape::IsNotNull
            | Shape::In,
            _,
        ) => return None,
    })
}

pub(crate) fn kind_name(value: &Expr) -> String {
    match value {
        Expr::Column(_) => "Column",
        Expr::Outer(_) => "Outer",
        Expr::Variable(_) => "Variable",
        Expr::Literal(_) => "Literal",
        Expr::Call(_) => "Call",
        Expr::Cast(_) => "Cast",
        Expr::Case(_) => "Case",
        Expr::Field(_) => "Field",
        Expr::Element(_) => "Element",
        Expr::Lambda(_) => "Lambda",
        Expr::Subquery(_) => "Subquery",
    }
    .to_string()
}
