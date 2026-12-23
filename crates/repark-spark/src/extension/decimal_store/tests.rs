use std::sync::Arc;

use datafusion::arrow::array::{Decimal128Array, Float32Array, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{DFSchema, ScalarValue, TableReference};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::SessionStateBuilder;
use datafusion::functions::math::expr_fn::abs;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    Cast, DmlStatement, Expr, Filter, LogicalPlan, LogicalPlanBuilder, WriteOp, col, lit,
};
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{SessionConfig, SessionContext};

use super::{planned_stores, restore_stores};
use crate::extension::decimal_float_widen::insert_decimal_float_widen_before_coercion;
use crate::extension::decimal_operands::may_hold_decimal;

fn table_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int32, true),
        Field::new("d", DataType::Decimal128(10, 2), true),
        Field::new("f", DataType::Float32, true),
        Field::new("i", DataType::Int32, true),
    ]))
}

fn table() -> MemTable {
    let schema = table_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            Arc::new(
                Decimal128Array::from(vec![Some(150), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(Float32Array::from(vec![Some(1.5), None])),
            Arc::new(Int32Array::from(vec![Some(2), Some(7)])),
        ],
    )
    .unwrap();
    MemTable::try_new(schema, vec![vec![batch]]).unwrap()
}

fn ctx(ansi: bool) -> SessionContext {
    let rules = insert_decimal_float_widen_before_coercion(Analyzer::new().rules).unwrap();
    let mut config = repark_functions::ansi::with_spark_ansi_config(SessionConfig::new(), ansi);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_analyzer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    repark_functions::register_all(&ctx);
    ctx.register_table("t", Arc::new(table())).unwrap();
    ctx
}

async fn analyzed(ctx: &SessionContext, sql: &str) -> LogicalPlan {
    let state = ctx.state();
    let plan = state.create_logical_plan(sql).await.unwrap();
    state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})
        .unwrap()
}

fn dml_input(plan: &LogicalPlan) -> &LogicalPlan {
    let LogicalPlan::Dml(dml) = plan else {
        panic!("not a DML plan: {plan}");
    };
    dml.input.as_ref()
}

fn input_types(plan: &LogicalPlan) -> Vec<DataType> {
    dml_input(plan)
        .schema()
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect()
}

fn table_types() -> Vec<DataType> {
    table_schema()
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect()
}

fn assigned(plan: &LogicalPlan, position: usize) -> Expr {
    let LogicalPlan::Projection(projection) = dml_input(plan) else {
        panic!("no projection under the DML node: {plan}");
    };
    projection.expr[position].clone()
}

fn is_cast_to(expr: &Expr, target: &DataType) -> bool {
    match expr {
        Expr::Alias(alias) => is_cast_to(&alias.expr, target),
        Expr::Cast(cast) => cast.field.data_type() == target,
        _ => false,
    }
}

async fn stored(ctx: &SessionContext) -> Vec<String> {
    let batches = ctx
        .sql("SELECT f FROM t ORDER BY n")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut values = Vec::new();
    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &DataType::Float32);
        for row in 0..batch.num_rows() {
            values.push(array_value_to_string(batch.column(0), row).unwrap());
        }
    }
    values
}

#[tokio::test]
async fn an_update_without_a_filter_keeps_the_table_types() {
    for ansi in [true, false] {
        let ctx = ctx(ansi);
        for sql in [
            "UPDATE t SET f = f * 1.1",
            "UPDATE t SET f = f + d",
            "UPDATE t SET f = abs(f % 0.7)",
            "UPDATE t SET n = n, f = CASE WHEN f > 0.1 THEN f * 1.1 ELSE f END",
        ] {
            let plan = analyzed(&ctx, sql).await;
            assert_eq!(input_types(&plan), table_types(), "ansi={ansi} {sql}");
            assert!(
                is_cast_to(&assigned(&plan, 2), &DataType::Float32),
                "ansi={ansi} {sql}"
            );
        }
    }
}

#[tokio::test]
async fn an_insert_stores_the_double_result_cast_to_the_float_column() {
    for ansi in [true, false] {
        let ctx = ctx(ansi);
        for sql in [
            "INSERT INTO t SELECT n + 10, d, f * 1.1, i FROM t WHERE n = 1",
            "INSERT INTO t (n, f) SELECT n + 20, f * 1.1 FROM t WHERE n = 1",
            "INSERT INTO t (n, f) SELECT 30, CAST(1.5 AS FLOAT) * 1.1",
        ] {
            let plan = analyzed(&ctx, sql).await;
            assert_eq!(input_types(&plan), table_types(), "ansi={ansi} {sql}");
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        assert_eq!(
            stored(&ctx).await,
            ["1.5", "", "1.65", "1.65", "1.65"],
            "ansi={ansi}"
        );
    }
}

#[tokio::test]
async fn an_insert_into_an_integer_column_casts_the_decimal_try_result() {
    let ctx = ctx(true);
    let plan = analyzed(
        &ctx,
        "INSERT INTO t (n, i) SELECT n + 10, try_add(i, 1.5) FROM t",
    )
    .await;
    assert_eq!(input_types(&plan), table_types());
}

#[tokio::test]
async fn a_store_the_rule_does_not_retype_keeps_its_plan() {
    let ctx = ctx(true);
    for sql in [
        "INSERT INTO t SELECT n, d, f, i FROM t",
        "INSERT INTO t (n, f) SELECT n, f * 2 FROM t",
        "UPDATE t SET f = f * CAST(1.1 AS DOUBLE)",
    ] {
        let state = ctx.state();
        let plan = state.create_logical_plan(sql).await.unwrap();
        let stores = planned_stores(&plan).unwrap();
        assert_eq!(stores, vec![input_types(&plan)], "{sql}");
        let kept = restore_stores(plan.clone(), &stores).unwrap();
        assert_eq!(kept, plan, "{sql}");
    }
}

#[test]
fn a_store_without_a_projection_gets_one() {
    let values = LogicalPlanBuilder::values(vec![vec![lit(1_i32), lit(1.65_f64)]])
        .unwrap()
        .project(vec![col("column1").alias("n"), col("column2").alias("f")])
        .unwrap()
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int32, true),
        Field::new("f", DataType::Float32, true),
    ]));
    let source = provider_as_source(Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()));
    let filtered = LogicalPlanBuilder::from(values)
        .filter(col("n").gt(lit(0_i32)))
        .unwrap()
        .build()
        .unwrap();
    let dml = LogicalPlan::Dml(DmlStatement::new(
        TableReference::bare("t"),
        source,
        WriteOp::Insert(InsertOp::Append),
        Arc::new(filtered),
    ));
    let restored = restore_stores(dml, &[vec![DataType::Int32, DataType::Float32]]).unwrap();
    assert_eq!(
        input_types(&restored),
        vec![DataType::Int32, DataType::Float32]
    );
    assert!(is_cast_to(&assigned(&restored, 1), &DataType::Float32));
    assert!(!is_cast_to(&assigned(&restored, 0), &DataType::Int32));
}

#[test]
fn the_screen_finds_a_decimal_only_where_one_can_reach_an_operand() {
    let schema = DFSchema::try_from(table_schema().as_ref().clone()).unwrap();
    let columns = table_schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .chain([("missing".to_string(), DataType::Int32)])
        .map(|(name, data_type)| {
            Expr::Cast(Cast::new(Box::new(lit(ScalarValue::Null)), data_type)).alias(name)
        })
        .collect::<Vec<_>>();
    let input = Arc::new(
        LogicalPlanBuilder::empty(true)
            .project(columns)
            .unwrap()
            .build()
            .unwrap(),
    );
    let filter = |predicate: Expr| {
        LogicalPlan::Filter(Filter::try_new(predicate, Arc::clone(&input)).unwrap())
    };
    let chain = (0..50)
        .map(|k| col("i").not_eq(lit(k)))
        .reduce(Expr::and)
        .unwrap();
    assert!(!may_hold_decimal(&filter(chain), &schema).unwrap());
    assert!(!may_hold_decimal(&filter(col("f").gt(lit(0.5_f32))), &schema).unwrap());
    for found in [
        col("d").gt(lit(0_i32)),
        col("i").gt(lit(ScalarValue::Decimal128(Some(15), 2, 1))),
        Expr::Cast(Cast::new(Box::new(col("i")), DataType::Decimal128(5, 1))).gt(lit(0_i32)),
        abs(col("i")).gt(lit(0_i32)),
        col("missing").gt(lit(0_i32)),
    ] {
        assert!(
            may_hold_decimal(&filter(found.clone()), &schema).unwrap(),
            "{found}"
        );
    }
}
