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
use datafusion::logical_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

use super::contains_lambda_variable;
use crate::ansi::spark_ansi_enabled_from_options;

pub(crate) const INTEGER_NEGATE_NAME: &str = "__repark_spark_int_negate__";
const INTEGER_NEGATIVE_NAME: &str = "__repark_spark_int_negative__";
const SPARK_NEGATIVE_NAME: &str = "negative";
const NEGATION_FENCE_NAME: &str = "__repark_spark_negation_fence__";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Spelling {
    Operator,
    Function,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Mode {
    Session,
    Parsed(bool),
    Column(bool),
}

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
pub fn column_negative(operand: Expr) -> Expr {
    datafusion_spark::function::math::expr_fn::negative(operand)
}

#[must_use]
pub fn spark_integer_negate_udf() -> Arc<ScalarUDF> {
    negation_udf(Spelling::Operator)
}

fn negation_udf(spelling: Spelling) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(SparkIntegerNegateUdf::new(spelling)))
}

fn rewrite_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let mut rewrite = |expr: Expr| -> Result<Transformed<Expr>> {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| Ok(rewrite_expr(node, &schema)))?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    };
    let transformed = plan.map_expressions(|expr| match expr {
        Expr::GroupingSet(_) => expr.map_children(&mut rewrite),
        other => rewrite(other),
    })?;
    transformed.map_data(LogicalPlan::recompute_schema)
}

fn rewrite_expr(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    if let Some((operand, Spelling::Function)) = negation_operand(&expr)
        && operand.get_type(schema).is_ok_and(|ty| ty.is_decimal())
        && !has_unbound_variable(operand)
    {
        let minus = Expr::Negative(Box::new(operand.clone()));
        return Transformed::yes(crate::decimal_precision::rewrite_negative_null(minus).data);
    }
    rewrite_with_mode(expr, schema, |_| Mode::Session)
}

fn rewrite_with_mode(
    expr: Expr,
    schema: &DFSchema,
    mode: impl FnOnce(Spelling) -> Mode,
) -> Transformed<Expr> {
    if let Some((operand, spelling)) = negation_operand(&expr)
        && !folds_without_overflow(operand)
        && operand
            .get_type(schema)
            .is_ok_and(|data_type| is_negatable(&data_type))
        && !has_unbound_variable(operand)
    {
        let mut udf = SparkIntegerNegateUdf::new(spelling);
        udf.mode = mode(spelling);
        return Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::from(udf)),
            vec![operand.clone()],
        )));
    }
    match fenced_lambda_identity(&expr, schema) {
        Some(fenced) => Transformed::yes(fenced),
        None => Transformed::no(expr),
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn bind_projection(
    expr: Expr,
    schema: &DFSchema,
    mode: impl Fn() -> Option<bool>,
) -> Result<Expr> {
    expr.transform_up(|node| {
        if negation_operand(&node).is_none() {
            return Ok(Transformed::no(node));
        }
        Ok(rewrite_with_mode(node, schema, |spelling| match mode() {
            Some(ansi) if spelling == Spelling::Operator => Mode::Parsed(ansi),
            Some(ansi) => Mode::Column(ansi),
            None => Mode::Session,
        }))
    })
    .data()
}

#[allow(clippy::missing_errors_doc)]
pub fn writer_projection(plan: LogicalPlan, options: &ConfigOptions) -> Result<LogicalPlan> {
    let schema = match &plan {
        LogicalPlan::Projection(projection) => Arc::clone(projection.input.schema()),
        LogicalPlan::Filter(filter) => Arc::clone(filter.input.schema()),
        _ => return Ok(plan),
    };
    let ansi = spark_ansi_enabled_from_options(options);
    plan.map_expressions(|expr| {
        expr.transform_up(|mut node| {
            if matches!(negation_operand(&node), Some((_, Spelling::Function))) {
                return Ok(rewrite_with_mode(node, &schema, |_| Mode::Column(ansi)));
            }
            if let Expr::ScalarFunction(function) = &mut node
                && let Some(udf) = function
                    .func
                    .inner()
                    .downcast_ref::<SparkIntegerNegateUdf>()
                && (matches!(udf.mode, Mode::Column(enabled) if enabled != ansi)
                    || (udf.mode == Mode::Session && udf.spelling == Spelling::Function))
            {
                let mut rebound = SparkIntegerNegateUdf::new(udf.spelling);
                rebound.mode = Mode::Column(ansi);
                function.func = Arc::new(ScalarUDF::from(rebound));
                return Ok(Transformed::yes(node));
            }
            Ok(Transformed::no(node))
        })
    })
    .data()
}

fn negation_operand(expr: &Expr) -> Option<(&Expr, Spelling)> {
    match expr {
        Expr::Negative(inner) => Some((inner.as_ref(), Spelling::Operator)),
        Expr::ScalarFunction(function) if function.func.name() == SPARK_NEGATIVE_NAME => {
            match function.args.as_slice() {
                [operand] => Some((operand, Spelling::Function)),
                _ => None,
            }
        }
        _ => None,
    }
}

fn fenced_lambda_identity(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::BitwiseAnd | Operator::BitwiseOr | Operator::BitwiseXor),
            right,
        }) => {
            if negates_lambda_operand(left, right, schema) {
                Some(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(fenced_negation(left)),
                    *op,
                    right.clone(),
                )))
            } else if negates_lambda_operand(right, left, schema) {
                Some(Expr::BinaryExpr(BinaryExpr::new(
                    left.clone(),
                    *op,
                    Box::new(fenced_negation(right)),
                )))
            } else {
                None
            }
        }
        Expr::Negative(inner)
            if matches!(
                unaliased(inner),
                Expr::BinaryExpr(BinaryExpr {
                    op: Operator::BitwiseAnd | Operator::BitwiseOr,
                    ..
                })
            ) && contains_lambda_variable(inner) =>
        {
            Some(Expr::Negative(Box::new(fence(inner.as_ref().clone()))))
        }
        _ => None,
    }
}

fn fenced_negation(negated: &Expr) -> Expr {
    match negated {
        Expr::Alias(alias) => {
            let mut alias = alias.clone();
            alias.expr = Box::new(fenced_negation(&alias.expr));
            Expr::Alias(alias)
        }
        Expr::Negative(inner) => Expr::Negative(Box::new(fence(inner.as_ref().clone()))),
        other => other.clone(),
    }
}

fn fence(expr: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(SparkNegationFence::new())),
        vec![expr],
    ))
}

fn negates_lambda_operand(negated: &Expr, other: &Expr, schema: &DFSchema) -> bool {
    let other = unaliased(other);
    matches!(unaliased(negated), Expr::Negative(inner) if unaliased(inner) == other)
        && contains_lambda_variable(other)
        && !known_nullable(other, schema)
}

fn unaliased(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

fn has_unbound_variable(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(node, Expr::LambdaVariable(variable) if variable.field.is_none()))
    })
    .unwrap_or(true)
}

fn known_nullable(expr: &Expr, schema: &DFSchema) -> bool {
    !has_unbound_variable(expr) && expr.nullable(schema).unwrap_or(false)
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
    spelling: Spelling,
    mode: Mode,
}

impl SparkIntegerNegateUdf {
    fn new(spelling: Spelling) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            spelling,
            mode: Mode::Session,
        }
    }
}

impl PartialEq for SparkIntegerNegateUdf {
    fn eq(&self, other: &Self) -> bool {
        self.spelling == other.spelling && self.mode == other.mode
    }
}

impl Eq for SparkIntegerNegateUdf {}

impl Hash for SparkIntegerNegateUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
        self.mode.hash(state);
    }
}

impl ScalarUDFImpl for SparkIntegerNegateUdf {
    fn name(&self) -> &str {
        match self.spelling {
            Spelling::Operator => INTEGER_NEGATE_NAME,
            Spelling::Function => INTEGER_NEGATIVE_NAME,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let [operand] = args else {
            return exec_err!("'{INTEGER_NEGATE_NAME}' expects one argument");
        };
        Ok(match self.spelling {
            Spelling::Operator => format!("(- {})", operand.schema_name()),
            Spelling::Function => format!("{SPARK_NEGATIVE_NAME}({})", operand.schema_name()),
        })
    }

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
        Ok(Arc::new(
            Field::new(INTEGER_NEGATE_NAME, data_type, field.is_nullable())
                .with_metadata(field.metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi_enabled = match self.mode {
            Mode::Session => spark_ansi_enabled_from_options(args.config_options.as_ref()),
            Mode::Parsed(ansi) | Mode::Column(ansi) => ansi,
        };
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

#[derive(Debug)]
struct SparkNegationFence {
    signature: Signature,
}

impl SparkNegationFence {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl PartialEq for SparkNegationFence {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for SparkNegationFence {}

impl Hash for SparkNegationFence {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for SparkNegationFence {
    crate::shim_udf_boilerplate!("__repark_spark_negation_fence__");

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [data_type] = arg_types else {
            return exec_err!("'{NEGATION_FENCE_NAME}' expects one argument");
        };
        Ok(data_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let [field] = args.arg_fields else {
            return exec_err!("'{NEGATION_FENCE_NAME}' expects one argument");
        };
        Ok(Arc::clone(field))
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let [operand] = args else {
            return exec_err!("'{NEGATION_FENCE_NAME}' expects one argument");
        };
        Ok(operand.schema_name().to_string())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Ok([value]) = <[ColumnarValue; 1]>::try_from(args.args) else {
            return exec_err!("'{NEGATION_FENCE_NAME}' expects one argument");
        };
        Ok(value)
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
    async fn the_negative_function_is_the_same_negation_on_every_integer_width() {
        let ctx = fixture(true).await;
        ctx.register_udf(
            datafusion_spark::function::math::negative()
                .as_ref()
                .clone(),
        );
        for (column, kind) in [
            ("a", "byte"),
            ("b", "short"),
            ("k", "integer"),
            ("x", "long"),
        ] {
            let error = answer(
                &ctx,
                &format!("SELECT negative({column}) FROM s WHERE id = 1"),
            )
            .await
            .expect_err("the minimum overflows");
            assert!(
                error
                    .to_string()
                    .contains(&format!("[ARITHMETIC_OVERFLOW] {kind} overflow.")),
                "{column}: {error}"
            );
        }
        assert_eq!(
            answer(
                &ctx,
                "SELECT id, negative(k) FROM s WHERE id > 1 ORDER BY id"
            )
            .await
            .expect("answer"),
            ["2|-2147483647", "3|"]
        );
        let frame = ctx.sql("SELECT negative(a) FROM u").await.expect("plan");
        assert_eq!(frame.schema().field(0).name(), "negative(u.a)");
        for sql in [
            "SELECT negative(CAST(k AS DOUBLE)) FROM s",
            "SELECT negative(CAST(k AS DECIMAL(12, 0))) FROM s",
        ] {
            assert!(
                !optimized(&ctx, sql).await.contains(INTEGER_NEGATE_NAME),
                "{sql}"
            );
        }
        let wrapping = fixture(false).await;
        wrapping.register_udf(
            datafusion_spark::function::math::negative()
                .as_ref()
                .clone(),
        );
        assert_eq!(
            answer(
                &wrapping,
                "SELECT negative(k), negative(x) FROM s WHERE id = 1"
            )
            .await
            .expect("answer"),
            ["-2147483648|-9223372036854775808"]
        );
    }

    #[tokio::test]
    async fn a_grouping_set_over_a_negation_keeps_its_key_name() {
        let ctx = fixture(true).await;
        let sql = "SELECT -a, count(*) FROM u GROUP BY ROLLUP (-a) ORDER BY 1 NULLS FIRST";
        let frame = ctx.sql(sql).await.expect("plan");
        assert_eq!(frame.schema().field(0).name(), "(- u.a)");
        assert_eq!(
            answer(&ctx, sql).await.expect("answer"),
            ["|6", "-4|1", "-3|1", "-2|1", "-1|1", "0|1", "7|1"]
        );
        assert!(optimized(&ctx, sql).await.contains(INTEGER_NEGATE_NAME));
        for (sql, rows) in [
            ("SELECT -a, -b, count(*) FROM u GROUP BY CUBE (-a, -b)", 19),
            (
                "SELECT -a, b, count(*) FROM u GROUP BY GROUPING SETS ((-a), (b))",
                12,
            ),
            (
                "SELECT -a, b, count(*) FROM u GROUP BY GROUPING SETS ((-a, b), (-a), ())",
                13,
            ),
        ] {
            assert_eq!(
                answer(&ctx, sql).await.expect("answer").len(),
                rows,
                "{sql}"
            );
        }
    }

    #[test]
    fn integer_negation_waits_for_the_lambda_binding() {
        use datafusion::logical_expr::expr::LambdaVariable;

        let schema = DFSchema::empty();
        let make = |field| {
            Expr::Negative(Box::new(Expr::LambdaVariable(LambdaVariable::new(
                "x".to_string(),
                field,
            ))))
        };
        let unresolved = make(None);
        assert!(!rewrite_expr(unresolved, &schema).transformed);
        let bound = make(Some(Arc::new(Field::new("x", DataType::Int32, true))));
        let rewritten = rewrite_expr(bound.clone(), &schema);
        assert!(rewritten.transformed);
        assert!(
            matches!(&rewritten.data, Expr::ScalarFunction(f) if f.func.name() == INTEGER_NEGATE_NAME)
        );
        assert_eq!(
            rewritten.data.schema_name().to_string(),
            bound.schema_name().to_string()
        );
        assert!(!rewrite_expr(rewritten.data, &schema).transformed);
    }

    #[test]
    fn a_lambda_identity_the_simplifier_would_rewrite_is_fenced() {
        use datafusion::logical_expr::expr::LambdaVariable;
        use datafusion::logical_expr::{bitwise_and, bitwise_or, bitwise_xor, col, lit};

        let schema = DFSchema::empty();
        let variable = |nullable: bool| {
            Expr::LambdaVariable(LambdaVariable::new(
                "y".to_string(),
                Some(Arc::new(Field::new("y", DataType::Int32, nullable))),
            ))
        };
        let negate = |expr: Expr| Expr::Negative(Box::new(expr));
        let y = variable(false);
        let unbound = Expr::LambdaVariable(LambdaVariable::new("z".to_string(), None));
        for fenced in [
            bitwise_and(negate(y.clone()), y.clone()),
            bitwise_and(y.clone(), negate(y.clone())),
            bitwise_or(negate(y.clone()), y.clone()),
            bitwise_xor(y.clone(), negate(y.clone())),
            negate(bitwise_and(y.clone(), lit(3))),
            negate(bitwise_or(lit(3), y.clone())),
            bitwise_and(negate(y.clone()).alias("negative(y)"), y.clone()),
            bitwise_and(negate(unbound.clone()), unbound.clone()),
        ] {
            let kept_values = fenced_lambda_identity(&fenced, &schema).expect("fenced");
            assert!(
                kept_values.to_string().contains(NEGATION_FENCE_NAME),
                "{fenced}"
            );
            assert!(
                fenced_lambda_identity(&kept_values, &schema).is_none(),
                "{fenced}"
            );
            assert_eq!(
                kept_values.schema_name().to_string(),
                fenced.schema_name().to_string()
            );
        }
        let nullable = variable(true);
        for kept in [
            negate(y.clone()),
            negate(y.clone()) + y.clone(),
            bitwise_and(negate(nullable.clone()), nullable),
            bitwise_and(negate(col("a")), col("a")),
            negate(bitwise_and(col("a"), col("b"))),
        ] {
            assert!(fenced_lambda_identity(&kept, &schema).is_none(), "{kept}");
        }
    }

    #[tokio::test]
    async fn each_spelling_keeps_the_name_the_statement_asked_for() {
        use datafusion::logical_expr::col;

        let operator = Expr::ScalarFunction(ScalarFunction::new_udf(
            negation_udf(Spelling::Operator),
            vec![col("a")],
        ));
        let function = Expr::ScalarFunction(ScalarFunction::new_udf(
            negation_udf(Spelling::Function),
            vec![col("a")],
        ));
        assert_eq!(operator.schema_name().to_string(), "(- a)");
        assert_eq!(function.schema_name().to_string(), "negative(a)");
        assert_ne!(operator, function);
        let ctx = fixture(true).await;
        ctx.register_udf(
            datafusion_spark::function::math::negative()
                .as_ref()
                .clone(),
        );
        let sql = "SELECT negative(-a), -negative(a), negative(a + 1) FROM u";
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimize");
        let names: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        assert_eq!(names[..2], ["negative((- u.a))", "(- negative(u.a))"]);
        assert!(
            names[2].starts_with("negative(u.a + ") && !names[2].contains("__repark"),
            "{names:?}"
        );
        let shown = format!("{}", plan.display_indent());
        assert!(
            shown.contains(INTEGER_NEGATE_NAME) && shown.contains(INTEGER_NEGATIVE_NAME),
            "{shown}"
        );
    }

    #[test]
    fn the_result_field_keeps_the_operand_metadata_as_the_plain_negation_does() {
        let metadata =
            std::collections::HashMap::from([("PARQUET:field_id".to_string(), "3".to_string())]);
        let operand: FieldRef =
            Arc::new(Field::new("a", DataType::Int32, false).with_metadata(metadata.clone()));
        let field = SparkIntegerNegateUdf::new(Spelling::Operator)
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: std::slice::from_ref(&operand),
                scalar_arguments: &[None],
            })
            .expect("one integer argument");
        assert_eq!(field.metadata(), &metadata);
        assert!(!field.is_nullable());
    }

    #[tokio::test]
    async fn a_fenced_negation_answers_the_unary_minus() {
        use datafusion::logical_expr::{bitwise_and, bitwise_or, col};

        let ctx = fixture(true).await;
        let negate = |expr: Expr| Expr::Negative(Box::new(expr));
        let batches = ctx
            .table("u")
            .await
            .expect("table")
            .select(vec![
                col("id"),
                bitwise_and(negate(fence(col("a"))), col("a")).alias("and"),
                negate(fence(bitwise_and(col("a"), col("b")))).alias("nand"),
                negate(fence(bitwise_or(col("a"), col("b")))).alias("nor"),
            ])
            .expect("select")
            .sort(vec![col("id").sort(true, false)])
            .expect("sort")
            .collect()
            .await
            .expect("collect");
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
        assert_eq!(
            rows,
            [
                "1|1|0|-1",
                "2|2|0|-3",
                "3|1|-2|-3",
                "4|4|-4|-5",
                "5|1|-1|5",
                "6|0|0|-6"
            ]
        );
    }

    #[tokio::test]
    async fn decimal_negative_preserves_the_planned_scale_on_values_and_nulls() {
        for ansi in [false, true] {
            let ctx = fixture(ansi).await;
            ctx.register_udf(
                datafusion_spark::function::math::negative()
                    .as_ref()
                    .clone(),
            );
            let sql = "SELECT negative(price) FROM \
                (SELECT id, CAST(a AS DECIMAL(10, 2)) AS price FROM s) q ORDER BY id";
            let frame = ctx.sql(sql).await.expect("plan");
            let field = frame.schema().field(0);
            assert_eq!(field.name(), "negative(q.price)");
            assert_eq!(field.data_type(), &DataType::Decimal128(10, 2));
            assert_eq!(
                answer(&ctx, sql).await.expect("collect"),
                ["128.00", "-127.00", ""]
            );
            assert_eq!(
                answer(&ctx, "SELECT negative(CAST(NULL AS DECIMAL(10, 2)))")
                    .await
                    .expect("a null scalar stays null"),
                [""]
            );
        }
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
