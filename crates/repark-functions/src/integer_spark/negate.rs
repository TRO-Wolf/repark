use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{
    ArrowNativeTypeOp, ArrowPrimitiveType, DataType, Field, FieldRef, Int8Type, Int16Type,
    Int32Type, Int64Type,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue, exec_err};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

use super::contains_lambda_variable;
use crate::ansi::spark_ansi_enabled_from_options;

pub(crate) const INTEGER_NEGATE_NAME: &str = "__repark_spark_int_negate__";

#[derive(Debug, Default)]
pub struct SparkIntegerNegate;

impl AnalyzerRule for SparkIntegerNegate {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(rewrite_plan).data()
    }

    fn name(&self) -> &'static str {
        "spark_integer_negate"
    }
}

#[must_use]
pub fn spark_integer_negate_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(SparkIntegerNegateUdf::new()))
}

fn rewrite_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| Ok(rewrite_expr(node, &schema)))?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    transformed.map_data(LogicalPlan::recompute_schema)
}

fn rewrite_expr(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::Negative(inner) = expr else {
        return Transformed::no(expr);
    };
    let integral = inner
        .get_type(schema)
        .is_ok_and(|data_type| is_negatable(&data_type));
    if !integral || folds_without_overflow(&inner) || contains_lambda_variable(&inner) {
        return Transformed::no(Expr::Negative(inner));
    }
    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
        spark_integer_negate_udf(),
        vec![*inner],
    )))
}

fn is_negatable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn folds_without_overflow(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(ScalarValue::Int8(value), _) => value.is_none_or(|v| v != i8::MIN),
        Expr::Literal(ScalarValue::Int16(value), _) => value.is_none_or(|v| v != i16::MIN),
        Expr::Literal(ScalarValue::Int32(value), _) => value.is_none_or(|v| v != i32::MIN),
        Expr::Literal(ScalarValue::Int64(value), _) => value.is_none_or(|v| v != i64::MIN),
        _ => false,
    }
}

#[derive(Debug)]
struct SparkIntegerNegateUdf {
    signature: Signature,
}

impl SparkIntegerNegateUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl PartialEq for SparkIntegerNegateUdf {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for SparkIntegerNegateUdf {}

impl Hash for SparkIntegerNegateUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for SparkIntegerNegateUdf {
    crate::shim_udf_boilerplate!("__repark_spark_int_negate__");

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [data_type] if is_negatable(data_type) => Ok(data_type.clone()),
            _ => Err(DataFusionError::Plan(format!(
                "'{INTEGER_NEGATE_NAME}' expects one TINYINT, SMALLINT, INT or BIGINT argument, \
                 got {arg_types:?}"
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let [field] = args.arg_fields else {
            return exec_err!("'{INTEGER_NEGATE_NAME}' expects one argument");
        };
        let data_type = self.return_type(std::slice::from_ref(field.data_type()))?;
        Ok(Arc::new(Field::new(
            INTEGER_NEGATE_NAME,
            data_type,
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi_enabled = spark_ansi_enabled_from_options(args.config_options.as_ref());
        let [value] = args.args.as_slice() else {
            return exec_err!("'{INTEGER_NEGATE_NAME}' expects one argument");
        };
        match value {
            ColumnarValue::Array(array) => {
                negate_array(array, ansi_enabled).map(ColumnarValue::Array)
            }
            ColumnarValue::Scalar(scalar) => {
                let array = negate_array(&scalar.to_array()?, ansi_enabled)?;
                ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
            }
        }
    }
}

fn negate_array(array: &ArrayRef, ansi_enabled: bool) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Int8 => negate_values::<Int8Type>(array, ansi_enabled, "byte"),
        DataType::Int16 => negate_values::<Int16Type>(array, ansi_enabled, "short"),
        DataType::Int32 => negate_values::<Int32Type>(array, ansi_enabled, "integer"),
        DataType::Int64 => negate_values::<Int64Type>(array, ansi_enabled, "long"),
        other => exec_err!("'{INTEGER_NEGATE_NAME}' cannot negate {other}"),
    }
}

fn negate_values<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    ansi_enabled: bool,
    kind: &str,
) -> Result<ArrayRef> {
    let values = array.as_primitive::<T>();
    let negated: PrimitiveArray<T> = if ansi_enabled {
        values
            .try_unary(ArrowNativeTypeOp::neg_checked)
            .map_err(|_| negation_overflow_error(kind))?
    } else {
        values.unary(ArrowNativeTypeOp::neg_wrapping)
    };
    Ok(Arc::new(negated))
}

fn negation_overflow_error(kind: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[ARITHMETIC_OVERFLOW] {kind} overflow. If necessary set \"spark.sql.ansi.enabled\" \
         to \"false\" to bypass this error. (ArithmeticException)"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::prelude::{SessionConfig, SessionContext};

    const FIXTURE: &str = "CREATE TABLE s AS SELECT * FROM (VALUES \
        (1, arrow_cast(-128, 'Int8'), arrow_cast(-32768, 'Int16'), arrow_cast(-2147483648, 'Int32'), \
         arrow_cast(-9223372036854775808, 'Int64')), \
        (2, arrow_cast(127, 'Int8'), arrow_cast(32767, 'Int16'), arrow_cast(2147483647, 'Int32'), \
         arrow_cast(9223372036854775807, 'Int64')), \
        (3, arrow_cast(NULL, 'Int8'), arrow_cast(NULL, 'Int16'), arrow_cast(NULL, 'Int32'), \
         arrow_cast(NULL, 'Int64'))) AS v(id, a, b, k, x)";

    const NOT_NULL: [&str; 2] = [
        "CREATE TABLE u (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL)",
        "INSERT INTO u VALUES (1, 1, 0), (2, 2, 1), (3, 3, 2), (4, 4, 5), (5, -7, 3), (6, 0, 6)",
    ];

    async fn fixture(ansi_enabled: bool) -> SessionContext {
        let config = crate::ansi::with_spark_ansi_config(SessionConfig::new(), ansi_enabled);
        let ctx = SessionContext::new_with_config(config);
        super::super::install_integer_overflow(&ctx);
        for statement in [FIXTURE, NOT_NULL[0], NOT_NULL[1]] {
            ctx.sql(statement)
                .await
                .expect("plan the fixture")
                .collect()
                .await
                .expect("store the fixture");
        }
        ctx
    }

    async fn answer(ctx: &SessionContext, sql: &str) -> Result<Vec<String>> {
        let batches = ctx.sql(sql).await?.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let cells: Vec<String> = batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap_or_default())
                    .collect();
                rows.push(cells.join("|"));
            }
        }
        Ok(rows)
    }

    async fn optimized(ctx: &SessionContext, sql: &str) -> String {
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimize");
        format!("{}", plan.display_indent())
    }

    #[tokio::test]
    async fn every_integer_width_keeps_its_type_and_wraps_its_minimum_at_ansi_off() {
        let ctx = fixture(false).await;
        let sql = "SELECT id, -a, -b, -k, -x FROM s ORDER BY id";
        let frame = ctx.sql(sql).await.expect("plan");
        let types: Vec<DataType> = frame
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect();
        assert_eq!(
            types[1..],
            [
                DataType::Int8,
                DataType::Int16,
                DataType::Int32,
                DataType::Int64
            ]
        );
        assert_eq!(
            answer(&ctx, sql).await.expect("answer"),
            [
                "1|-128|-32768|-2147483648|-9223372036854775808",
                "2|-127|-32767|-2147483647|-9223372036854775807",
                "3||||",
            ]
        );
    }

    #[tokio::test]
    async fn the_minimum_of_every_width_raises_spark_overflow_at_ansi_on() {
        let ctx = fixture(true).await;
        for (column, kind) in [
            ("a", "byte"),
            ("b", "short"),
            ("k", "integer"),
            ("x", "long"),
        ] {
            let error = answer(&ctx, &format!("SELECT -{column} FROM s WHERE id = 1"))
                .await
                .expect_err("the minimum overflows");
            assert!(
                error
                    .to_string()
                    .contains(&format!("[ARITHMETIC_OVERFLOW] {kind} overflow.")),
                "{column}: {error}"
            );
            assert_eq!(
                answer(&ctx, &format!("SELECT -{column} FROM s WHERE id = 3"))
                    .await
                    .expect("NULL negates to NULL"),
                [""]
            );
        }
        assert_eq!(
            answer(&ctx, "SELECT -(-k) FROM s WHERE id = 2")
                .await
                .expect("answer"),
            ["2147483647"]
        );
        assert!(
            answer(&ctx, "SELECT -(-k) FROM s WHERE id = 1")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn the_simplifier_negation_identities_answer_spark_rows() {
        let ctx = fixture(true).await;
        for (sql, spark) in [
            (
                "SELECT id, (-a) & a FROM u ORDER BY id",
                ["1|1", "2|2", "3|1", "4|4", "5|1", "6|0"],
            ),
            (
                "SELECT id, (-a) | a FROM u ORDER BY id",
                ["1|-1", "2|-2", "3|-1", "4|-4", "5|-1", "6|0"],
            ),
            (
                "SELECT id, (-a) ^ a FROM u ORDER BY id",
                ["1|-2", "2|-4", "3|-2", "4|-8", "5|-2", "6|0"],
            ),
            (
                "SELECT id, -(a & b) FROM u ORDER BY id",
                ["1|0", "2|0", "3|-2", "4|-4", "5|-1", "6|0"],
            ),
        ] {
            assert_eq!(answer(&ctx, sql).await.expect("answer"), spark, "{sql}");
            assert!(
                optimized(&ctx, sql).await.contains(INTEGER_NEGATE_NAME),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn names_nullability_and_folded_literals_are_kept() {
        let ctx = fixture(true).await;
        let frame = ctx.sql("SELECT -a, -(a + b) FROM u").await.expect("plan");
        let fields = frame.schema().fields();
        assert_eq!(fields[0].name(), "(- u.a)");
        assert!(!fields[0].is_nullable());
        assert!(!fields[1].name().contains(INTEGER_NEGATE_NAME));
        assert!(fields[1].name().starts_with("(- "));
        let folded = optimized(&ctx, "SELECT -(5), -(arrow_cast(5, 'Int8'))").await;
        assert!(!folded.contains(INTEGER_NEGATE_NAME), "{folded}");
        assert!(
            folded.contains("Int64(-5)") && folded.contains("Int8(-5)"),
            "{folded}"
        );
        let nullable = ctx.sql("SELECT -k FROM s").await.expect("plan");
        assert!(nullable.schema().field(0).is_nullable());
    }

    #[tokio::test]
    async fn other_types_keep_the_plain_negation() {
        let ctx = fixture(true).await;
        for sql in [
            "SELECT -arrow_cast(1.5, 'Float64') FROM u",
            "SELECT -arrow_cast(1.5, 'Float32') FROM u",
            "SELECT -CAST(1.5 AS DECIMAL(5, 2)) FROM u",
            "SELECT -CAST(a AS DOUBLE) FROM u",
        ] {
            let plan = optimized(&ctx, sql).await;
            assert!(!plan.contains(INTEGER_NEGATE_NAME), "{sql}: {plan}");
        }
    }
}
