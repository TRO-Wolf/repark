use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Float32Type, Float64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkConcatWs {
    signature: Signature,
}

#[must_use]
pub fn concat_ws_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(SparkConcatWs {
        signature: Signature::user_defined(Volatility::Immutable),
    }))
}

fn is_list(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
    )
}

fn joins_its_own_way(arg_types: &[DataType]) -> bool {
    arg_types.len() < 2 || arg_types.iter().any(is_list)
}

fn list_type(data_type: &DataType) -> DataType {
    let element = match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            field.data_type()
        }
        _ => &DataType::Utf8,
    };
    let element = match element {
        DataType::Float32 | DataType::Float64 => element.clone(),
        _ => DataType::Utf8,
    };
    DataType::List(Arc::new(Field::new_list_field(element, true)))
}

fn java_text(array: ArrayRef) -> Result<ArrayRef> {
    let DataType::List(field) = array.data_type() else {
        return Ok(array);
    };
    let list = array.as_list::<i32>();
    let values: ArrayRef = match field.data_type() {
        DataType::Float64 => Arc::new(crate::java_double::java_double_strings(
            list.values().as_primitive::<Float64Type>(),
        )),
        DataType::Float32 => Arc::new(crate::java_double::java_float_strings(
            list.values().as_primitive::<Float32Type>(),
        )),
        _ => return Ok(array),
    };
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

fn text_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            data_type.clone()
        }
        _ => DataType::Utf8,
    }
}

fn text_at(array: &ArrayRef, row: usize) -> Option<&str> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(array.as_string_view().value(row)),
        _ => None,
    }
}

fn push_parts<'a>(array: &'a ArrayRef, row: usize, parts: &mut Vec<&'a str>) {
    if array.is_null(row) {
        return;
    }
    if let DataType::List(_) = array.data_type() {
        let list = array.as_list::<i32>();
        let values = list.values();
        let offsets = list.value_offsets();
        let (start, end) = (offsets[row], offsets[row + 1]);
        for at in start..end {
            if let Ok(at) = usize::try_from(at)
                && let Some(text) = text_at(values, at)
            {
                parts.push(text);
            }
        }
    } else if let Some(text) = text_at(array, row) {
        parts.push(text);
    }
}

fn joined(args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue> {
    let scalar = args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { rows };
    let arrays = args
        .iter()
        .map(|arg| arg.to_array(rows).and_then(java_text))
        .collect::<Result<Vec<_>>>()?;
    let mut builder = StringBuilder::with_capacity(rows, rows * 8);
    let mut parts = Vec::new();
    for row in 0..rows {
        let Some(separator) = arrays.first().and_then(|array| text_at(array, row)) else {
            builder.append_null();
            continue;
        };
        parts.clear();
        for array in arrays.iter().skip(1) {
            push_parts(array, row, &mut parts);
        }
        builder.append_value(parts.join(separator));
    }
    let array: ArrayRef = Arc::new(builder.finish());
    if scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

impl ScalarUDFImpl for SparkConcatWs {
    fn name(&self) -> &'static str {
        "concat_ws"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return plan_err!("concat_ws requires at least one argument");
        }
        if !joins_its_own_way(arg_types) {
            let fields: Vec<_> = arg_types
                .iter()
                .map(|data_type| Arc::new(Field::new("argument", data_type.clone(), true)))
                .collect();
            let inner = datafusion::functions::string::concat_ws();
            return Ok(fields_with_udf(&fields, inner.as_ref())?
                .iter()
                .map(|field| field.data_type().clone())
                .collect());
        }
        Ok(arg_types
            .iter()
            .map(|data_type| {
                if is_list(data_type) {
                    list_type(data_type)
                } else {
                    text_type(data_type)
                }
            })
            .collect())
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if joins_its_own_way(arg_types) {
            Ok(DataType::Utf8)
        } else {
            datafusion::functions::string::concat_ws().return_type(arg_types)
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types: Vec<DataType> = args.args.iter().map(ColumnarValue::data_type).collect();
        if joins_its_own_way(&types) {
            joined(&args.args, args.number_rows)
        } else {
            datafusion::functions::string::concat_ws().invoke_with_args(args)
        }
    }
}

#[derive(Debug, Default)]
pub struct NativeConcatWs;

impl AnalyzerRule for NativeConcatWs {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|node| {
            let names = NamePreserver::new(&node);
            node.map_expressions(|expr| {
                let saved = names.save(&expr);
                let rewritten = expr.transform_up(|node| Ok(native_call(node)))?;
                Ok(rewritten.update_data(|expr| saved.restore(expr)))
            })
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "native_concat_ws"
    }
}

fn native_call(expr: Expr) -> Transformed<Expr> {
    match expr {
        Expr::ScalarFunction(function)
            if function
                .func
                .inner()
                .downcast_ref::<SparkConcatWs>()
                .is_some() =>
        {
            Transformed::yes(datafusion::functions::string::concat_ws().call(function.args))
        }
        other => Transformed::no(other),
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn insert_native_concat_ws_before_coercion(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let Some(position) = rules.iter().position(|rule| rule.name() == "type_coercion") else {
        return plan_err!(
            "the native concat_ws rule requires the default type_coercion analyzer rule"
        );
    };
    rules.insert(position, Arc::new(NativeConcatWs));
    Ok(rules)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Array, Float32Builder, Float64Builder, ListBuilder, StringBuilder,
    };
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;

    async fn texts(ctx: &SessionContext, sql: &str) -> Vec<Option<String>> {
        let batches = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut found = Vec::new();
        for batch in batches {
            let column = datafusion::arrow::compute::cast(
                batch.column(0),
                &datafusion::arrow::datatypes::DataType::Utf8,
            )
            .expect("text");
            let column = column
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("strings");
            for row in 0..column.len() {
                found.push((!column.is_null(row)).then(|| column.value(row).to_string()));
            }
        }
        found
    }

    fn context() -> SessionContext {
        let ctx = SessionContext::new();
        crate::register_all(&ctx);
        install(&ctx);
        ctx
    }

    fn install(ctx: &SessionContext) {
        let mut items = ListBuilder::new(StringBuilder::new());
        for row in [
            Some(vec![Some("x"), None, Some("y")]),
            Some(vec![]),
            None,
            Some(vec![None]),
            Some(vec![Some(""), Some("b")]),
        ] {
            match row {
                Some(values) => {
                    for value in values {
                        items.values().append_option(value);
                    }
                    items.append(true);
                }
                None => items.append(false),
            }
        }
        let batch =
            RecordBatch::try_from_iter([("arr", Arc::new(items.finish()) as Arc<dyn Array>)])
                .expect("batch");
        ctx.register_batch("t", batch).expect("register");
    }

    fn some(values: &[&str]) -> Vec<Option<String>> {
        values
            .iter()
            .map(|value| Some((*value).to_string()))
            .collect()
    }

    #[tokio::test]
    async fn an_array_is_joined_with_its_null_elements_skipped_as_spark_joins_it() {
        let ctx = context();
        for (sql, expected) in [
            (
                "SELECT concat_ws('|', arr) FROM t",
                some(&["x|y", "", "", "", "|b"]),
            ),
            (
                "SELECT concat_ws('-', 'p', arr, NULL, arr) FROM t",
                some(&["p-x-y-x-y", "p", "p", "p", "p--b--b"]),
            ),
            (
                "SELECT concat_ws('', arr, 'k') FROM t",
                some(&["xyk", "k", "k", "k", "bk"]),
            ),
            (
                "SELECT concat_ws(CAST(NULL AS STRING), arr) FROM t",
                vec![None, None, None, None, None],
            ),
            (
                "SELECT concat_ws('/', make_array(1, NULL, 3))",
                some(&["1/3"]),
            ),
            ("SELECT concat_ws('/')", some(&[""])),
            ("SELECT concat_ws(CAST(NULL AS STRING))", vec![None]),
            ("SELECT concat_ws(',', 'a', NULL, 'b', 2)", some(&["a,b,2"])),
        ] {
            assert_eq!(texts(&ctx, sql).await, expected, "{sql}");
        }
    }

    fn install_numbers(ctx: &SessionContext) {
        let mut doubles = ListBuilder::new(Float64Builder::new());
        doubles.values().append_slice(&[
            1.5,
            1e20,
            1e7,
            9_999_999.0,
            0.001,
            0.0009,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
        ]);
        doubles.values().append_null();
        doubles
            .values()
            .append_slice(&[123_456_789.125, 1e-300, f64::from_bits(1)]);
        doubles.append(true);
        let mut floats = ListBuilder::new(Float32Builder::new());
        floats.values().append_slice(&[
            1.5,
            1e20,
            1e7,
            0.1,
            0.0009,
            f32::NAN,
            f32::NEG_INFINITY,
            -0.0,
        ]);
        floats.values().append_null();
        floats.values().append_value(f32::MAX);
        floats.append(true);
        let batch = RecordBatch::try_from_iter([
            ("ad", Arc::new(doubles.finish()) as Arc<dyn Array>),
            ("af", Arc::new(floats.finish()) as Arc<dyn Array>),
        ])
        .expect("batch");
        ctx.register_batch("numbers", batch).expect("register");
    }

    #[tokio::test]
    async fn an_array_of_doubles_or_floats_is_joined_in_spark_s_text_of_each_number() {
        let ctx = context();
        install_numbers(&ctx);
        let doubles = "1.5|1.0E20|1.0E7|9999999.0|0.001|9.0E-4|NaN|Infinity|-Infinity|-0.0|0.0|\
                       1.23456789125E8|1.0E-300|4.9E-324";
        let floats = "1.5|1.0E20|1.0E7|0.1|9.0E-4|NaN|-Infinity|-0.0|3.4028235E38";
        for (sql, expected) in [
            (
                "SELECT concat_ws('|', ad) FROM numbers",
                doubles.to_string(),
            ),
            ("SELECT concat_ws('|', af) FROM numbers", floats.to_string()),
            (
                "SELECT concat_ws('|', 'a', ad, af) FROM numbers",
                format!("a|{doubles}|{floats}"),
            ),
            (
                "SELECT concat_ws('|', arrow_cast(make_array(1e20, 0.5), 'LargeList(Float64)'))",
                "1.0E20|0.5".to_string(),
            ),
        ] {
            assert_eq!(texts(&ctx, sql).await, vec![Some(expected)], "{sql}");
        }
    }

    #[tokio::test]
    async fn strings_alone_keep_the_engine_s_own_concat_ws_and_its_type() {
        let ctx = context();
        let frame = ctx
            .sql("SELECT concat_ws('|', arrow_cast('a', 'Utf8View'), 'b') AS r")
            .await
            .expect("plan");
        assert_eq!(
            frame.schema().field(0).data_type(),
            &datafusion::arrow::datatypes::DataType::Utf8View
        );
        assert_eq!(
            texts(&ctx, "SELECT concat_ws('|', 'a', 'b')").await,
            some(&["a|b"])
        );
    }

    #[tokio::test]
    async fn the_native_rule_gives_back_the_engine_s_own_concat_ws_before_coercion() {
        let native = SessionContext::new();
        install(&native);
        let rules = super::insert_native_concat_ws_before_coercion(
            datafusion::optimizer::Analyzer::new().rules,
        )
        .expect("rules");
        let swapped = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .with_analyzer_rules(rules)
                .build(),
        );
        install(&swapped);
        let spark = super::concat_ws_udf();
        for args in [
            vec![
                datafusion::prelude::lit("|"),
                datafusion::prelude::col("arr"),
            ],
            vec![
                datafusion::prelude::lit("-"),
                datafusion::prelude::lit("p"),
                datafusion::prelude::col("arr"),
            ],
        ] {
            let expected = native
                .table("t")
                .await
                .expect("table")
                .select(vec![
                    datafusion::functions::string::concat_ws()
                        .call(args.clone())
                        .alias("r"),
                ])
                .expect("select")
                .collect()
                .await
                .expect("native");
            let found = swapped
                .table("t")
                .await
                .expect("table")
                .select(vec![spark.call(args).alias("r")])
                .expect("select")
                .collect()
                .await
                .expect("swapped");
            assert_eq!(
                datafusion::arrow::util::pretty::pretty_format_batches(&found)
                    .expect("found")
                    .to_string(),
                datafusion::arrow::util::pretty::pretty_format_batches(&expected)
                    .expect("expected")
                    .to_string()
            );
        }
    }
}
