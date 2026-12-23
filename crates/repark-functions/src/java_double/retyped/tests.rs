use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Cast, Expr, TryCast, col, lit};

use super::refit_float_kernel;
use crate::java_double::format_float::java_format_float_udf;
use crate::java_double::parse_float::{parse_java_double_udf, parse_java_float_udf};
use crate::java_double::spark_float_to_string_udf;

fn schema() -> DFSchema {
    DFSchema::try_from(Schema::new(vec![
        Field::new("d", DataType::Decimal128(37, 21), true),
        Field::new("g", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
        Field::new("s", DataType::Utf8, true),
    ]))
    .unwrap()
}

fn call(udf: std::sync::Arc<datafusion::logical_expr::ScalarUDF>, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(udf, args))
}

fn cast(expr: Expr, target: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(expr), target))
}

fn refit(expr: Expr) -> (Expr, bool) {
    let refitted = refit_float_kernel(expr, &schema()).unwrap();
    (refitted.data, refitted.transformed)
}

#[test]
fn a_kernel_whose_operand_left_its_type_becomes_a_cast() {
    for (kernel, target) in [
        (
            call(spark_float_to_string_udf(), vec![col("d")]),
            DataType::Utf8,
        ),
        (
            call(parse_java_float_udf(), vec![col("g")]),
            DataType::Float32,
        ),
        (
            call(parse_java_double_udf(), vec![col("d")]),
            DataType::Float64,
        ),
    ] {
        let Expr::ScalarFunction(function) = &kernel else {
            panic!("not a call: {kernel}");
        };
        let operand = function.args[0].clone();
        assert_eq!(
            refit(kernel.clone()),
            (cast(operand, target), true),
            "{kernel}"
        );
    }
}

#[test]
fn a_float_format_of_a_decimal_is_the_format_call_again() {
    let format = lit(ScalarValue::Utf8(Some("%.2f".to_string())));
    let kernel = call(java_format_float_udf(), vec![format.clone(), col("d")]);
    let expected = crate::expr_fn::format_string(vec![format, col("d")]);
    assert_eq!(refit(kernel), (expected, true));
}

#[test]
fn a_text_cast_of_a_float_uses_the_java_kernel() {
    for operand in [col("g"), col("f")] {
        let expected = call(spark_float_to_string_udf(), vec![operand.clone()]);
        assert_eq!(
            refit(cast(operand.clone(), DataType::Utf8)),
            (expected.clone(), true)
        );
        let try_cast = Expr::TryCast(TryCast::new(Box::new(operand), DataType::Utf8));
        assert_eq!(refit(try_cast), (expected, true));
    }
}

#[test]
fn a_kernel_whose_operand_still_fits_is_kept() {
    let format = lit(ScalarValue::Utf8(Some("%.2f".to_string())));
    for kept in [
        call(spark_float_to_string_udf(), vec![col("g")]),
        call(spark_float_to_string_udf(), vec![col("f")]),
        call(parse_java_float_udf(), vec![col("s")]),
        call(parse_java_double_udf(), vec![col("s")]),
        call(java_format_float_udf(), vec![format, col("g")]),
        cast(col("d"), DataType::Utf8),
        cast(col("g"), DataType::Float32),
        cast(col("missing"), DataType::Utf8),
        col("g"),
    ] {
        assert_eq!(refit(kept.clone()), (kept.clone(), false), "{kept}");
    }
}
