use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Cast, Expr, ExprSchemable};

use super::{float_to_string_call, is_float_type, is_string_type};

const FLOAT_TO_STRING: &str = "__repark_float_to_string__";
const PARSE_DOUBLE: &str = "__repark_parse_java_double__";
const PARSE_FLOAT: &str = "__repark_parse_java_float__";
const FORMAT_FLOAT: &str = "__repark_format_float__";

pub fn refit_float_kernel(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    Ok(match expr {
        Expr::Cast(cast)
            if is_string_type(cast.field.data_type()) && holds_float(&cast.expr, schema) =>
        {
            Transformed::yes(float_to_string_call(*cast.expr))
        }
        Expr::TryCast(cast)
            if is_string_type(cast.field.data_type()) && holds_float(&cast.expr, schema) =>
        {
            Transformed::yes(float_to_string_call(*cast.expr))
        }
        Expr::ScalarFunction(function) => refit_call(function, schema),
        other => Transformed::no(other),
    })
}

fn holds_float(expr: &Expr, schema: &DFSchema) -> bool {
    expr.get_type(schema)
        .is_ok_and(|found| is_float_type(&found))
}

fn misfits(expr: &Expr, schema: &DFSchema, fits: fn(&DataType) -> bool) -> bool {
    expr.get_type(schema).is_ok_and(|found| !fits(&found))
}

fn refit_call(function: ScalarFunction, schema: &DFSchema) -> Transformed<Expr> {
    let (target, fits): (DataType, fn(&DataType) -> bool) = match function.func.name() {
        FLOAT_TO_STRING => (DataType::Utf8, is_float_type),
        PARSE_DOUBLE => (DataType::Float64, is_string_type),
        PARSE_FLOAT => (DataType::Float32, is_string_type),
        FORMAT_FLOAT => return refit_format(function, schema),
        _ => return Transformed::no(Expr::ScalarFunction(function)),
    };
    if !matches!(function.args.as_slice(), [arg] if misfits(arg, schema, fits)) {
        return Transformed::no(Expr::ScalarFunction(function));
    }
    let ScalarFunction { func, args } = function;
    match <[Expr; 1]>::try_from(args) {
        Ok([arg]) => Transformed::yes(Expr::Cast(Cast::new(Box::new(arg), target))),
        Err(args) => Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args })),
    }
}

fn refit_format(function: ScalarFunction, schema: &DFSchema) -> Transformed<Expr> {
    if !matches!(function.args.as_slice(), [_, value] if misfits(value, schema, is_float_type)) {
        return Transformed::no(Expr::ScalarFunction(function));
    }
    Transformed::yes(crate::expr_fn::format_string(function.args))
}

#[cfg(test)]
mod tests;
