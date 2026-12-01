use std::cmp::Ordering;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{BooleanArray, Float32Array, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::{MemTable, TableType};
use datafusion::logical_expr::{
    Expr, LogicalPlan, TableProviderFilterPushDown, WriteOp, cast, lit,
};
use datafusion::optimizer::{AnalyzerRule, OptimizerContext, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;

use super::SignedZeroLiterals;
use crate::ReparkSession;

const DOUBLES: [Option<f64>; 8] = [
    Some(-0.0),
    Some(0.0),
    None,
    Some(f64::NAN),
    Some(f64::INFINITY),
    Some(f64::NEG_INFINITY),
    Some(1.5),
    Some(-2.5),
];

const FLOATS: [Option<f32>; 8] = [
    Some(-0.0),
    Some(0.0),
    None,
    Some(f32::NAN),
    Some(f32::INFINITY),
    Some(f32::NEG_INFINITY),
    Some(1.5),
    Some(-2.5),
];

const OPERATORS: [(&str, Op); 8] = [
    ("=", Op::Eq),
    ("<>", Op::NotEq),
    ("<", Op::Lt),
    ("<=", Op::LtEq),
    (">", Op::Gt),
    (">=", Op::GtEq),
    ("IS NOT DISTINCT FROM", Op::NullSafeEq),
    ("IS DISTINCT FROM", Op::Distinct),
];

const ZERO_SHAPES: [&str; 9] = [
    "0.0",
    "-0.0",
    "0",
    "-0",
    "0e5",
    "CAST('-0.0' AS DOUBLE)",
    "CAST(0 AS DOUBLE)",
    "(1.0 - 1.0)",
    "abs(-0.0)",
];

#[derive(Clone, Copy, Debug)]
enum Op {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    NullSafeEq,
    Distinct,
}

impl Op {
    fn swapped(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
            symmetric => symmetric,
        }
    }

    fn truth(self, value: Option<f64>) -> Option<bool> {
        let Some(value) = value else {
            return match self {
                Self::NullSafeEq => Some(false),
                Self::Distinct => Some(true),
                _ => None,
            };
        };
        let order = if value.is_nan() {
            Ordering::Greater
        } else {
            value.partial_cmp(&0.0).unwrap_or(Ordering::Greater)
        };
        Some(match self {
            Self::Eq | Self::NullSafeEq => order == Ordering::Equal,
            Self::NotEq | Self::Distinct => order != Ordering::Equal,
            Self::Lt => order == Ordering::Less,
            Self::LtEq => order != Ordering::Greater,
            Self::Gt => order == Ordering::Greater,
            Self::GtEq => order != Ordering::Less,
        })
    }
}

fn seeded_session() -> ReparkSession {
    let session = ReparkSession::builder().build().expect("core session");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(1..=8)),
            Arc::new(Float64Array::from(DOUBLES.to_vec())),
            Arc::new(Float32Array::from(FLOATS.to_vec())),
        ],
    )
    .expect("seed batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("seed table");
    session
        .context()
        .register_table("t", Arc::new(table))
        .expect("register seed");
    session
}

async fn ids(session: &ReparkSession, sql: &str) -> Vec<i64> {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut ids = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        ids.extend(column.values().iter().copied());
    }
    ids.sort_unstable();
    ids
}

fn expected(op: Op, negate: bool) -> Vec<i64> {
    (1..=8)
        .zip(DOUBLES)
        .filter(|(_, value)| op.truth(*value) == Some(!negate))
        .map(|(id, _)| id)
        .collect()
}

fn predicate(column: &str, op: &str, zero: &str, zero_on_left: bool, negate: bool) -> String {
    let comparison = if zero_on_left {
        format!("{zero} {op} {column}")
    } else {
        format!("{column} {op} {zero}")
    };
    if negate {
        format!("NOT ({comparison})")
    } else {
        comparison
    }
}

#[tokio::test]
async fn every_zero_shape_compares_with_ieee_equality_on_both_float_types() {
    let session = seeded_session();
    let mut checked = 0;
    for (sql_op, op) in OPERATORS {
        for zero in ZERO_SHAPES {
            for column in ["d", "f"] {
                for (zero_on_left, negate) in [(false, false), (true, false), (false, true)] {
                    let effective = if zero_on_left { op.swapped() } else { op };
                    let pred = predicate(column, sql_op, zero, zero_on_left, negate);
                    let sql = format!("SELECT id FROM t WHERE {pred}");
                    assert_eq!(
                        ids(&session, &sql).await,
                        expected(effective, negate),
                        "{sql}"
                    );
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 432);
}

#[tokio::test]
async fn lists_ranges_cases_and_computed_operands_follow_ieee_zero() {
    let session = seeded_session();
    let cases: &[(&str, &[i64])] = &[
        ("d IN (0.0, 1.5)", &[1, 2, 7]),
        ("d IN (-0.0)", &[1, 2]),
        ("d IN (CAST('-0.0' AS DOUBLE), NULL)", &[1, 2]),
        ("d NOT IN (0.0, 1.5)", &[4, 5, 6, 8]),
        ("d NOT IN (-0.0)", &[4, 5, 6, 7, 8]),
        ("d NOT IN (0.0, NULL)", &[]),
        ("f IN (0, 1.5)", &[1, 2, 7]),
        ("0.0 IN (d, 7.0)", &[1, 2]),
        ("0.0 NOT IN (d)", &[4, 5, 6, 7, 8]),
        ("d BETWEEN -1.0 AND 0.0", &[1, 2]),
        ("d BETWEEN 0.0 AND 1.5", &[1, 2, 7]),
        ("d BETWEEN CAST('-0.0' AS DOUBLE) AND 0.0", &[1, 2]),
        ("d NOT BETWEEN 0.0 AND 1.0", &[4, 5, 6, 7, 8]),
        ("f BETWEEN -0.0 AND -0.0", &[1, 2]),
        ("d = 0.0 AND d = -0.0", &[1, 2]),
        ("d * 0 = 0", &[1, 2, 7, 8]),
        ("d * 0 <> 0", &[4, 5, 6]),
        ("d >= CAST(0 AS DOUBLE) * 1", &[1, 2, 4, 5, 7]),
        ("CAST(f AS DOUBLE) = 0.0", &[1, 2]),
        ("CASE d WHEN 0.0 THEN true ELSE false END", &[1, 2]),
        ("CASE d WHEN -0.0 THEN true ELSE false END", &[1, 2]),
        ("CASE d WHEN 0 THEN true ELSE false END", &[1, 2]),
        ("CASE d WHEN 1.5 THEN false WHEN 0.0 THEN true END", &[1, 2]),
        ("CASE f WHEN CAST('-0.0' AS DOUBLE) THEN true END", &[1, 2]),
        ("CASE d WHEN CAST('NaN' AS DOUBLE) THEN true END", &[4]),
        ("CASE 0.0 WHEN d THEN true END", &[1, 2]),
        (
            "(SELECT CAST('-0.0' AS DOUBLE) = 0.0)",
            &[1, 2, 3, 4, 5, 6, 7, 8],
        ),
        ("(SELECT CAST('-0.0' AS DOUBLE) < 0.0)", &[]),
        ("id IN (SELECT id FROM t WHERE d = -0.0)", &[1, 2]),
    ];
    for (pred, wanted) in cases {
        let sql = format!("SELECT id FROM t WHERE {pred}");
        assert_eq!(ids(&session, &sql).await, wanted.to_vec(), "{sql}");
    }
}

#[tokio::test]
async fn a_prepared_comparison_binds_ieee_zero_at_execute() {
    let session = seeded_session();
    for (statement, wanted) in [
        ("PREPARE p1(DOUBLE) AS SELECT id FROM t WHERE d = $1", None),
        ("EXECUTE p1(0.0)", Some(vec![1, 2])),
        ("EXECUTE p1(-0.0)", Some(vec![1, 2])),
        ("PREPARE p2(DOUBLE) AS SELECT id FROM t WHERE d >= $1", None),
        ("EXECUTE p2(0.0)", Some(vec![1, 2, 4, 5, 7])),
        ("PREPARE p3(DOUBLE) AS SELECT id FROM t WHERE d <> $1", None),
        ("EXECUTE p3(-0.0)", Some(vec![4, 5, 6, 7, 8])),
        ("PREPARE p4(INT) AS SELECT id FROM t WHERE d <= $1", None),
        ("EXECUTE p4(0)", Some(vec![1, 2, 6, 8])),
    ] {
        match wanted {
            None => {
                session
                    .sql(statement)
                    .await
                    .unwrap_or_else(|error| panic!("{statement}: {error}"))
                    .collect()
                    .await
                    .unwrap_or_else(|error| panic!("{statement}: {error}"));
            }
            Some(wanted) => assert_eq!(ids(&session, statement).await, wanted, "{statement}"),
        }
    }
}

#[tokio::test]
async fn the_rewrite_keeps_every_output_name() {
    let session = seeded_session();
    for sql in [
        "SELECT d = 0.0, d <> -0.0, d IS NOT DISTINCT FROM 0.0 FROM t",
        "SELECT d IN (0.0, 1.5), d BETWEEN -0.0 AND 1.0, f = 0 FROM t",
        "SELECT CASE d WHEN 0.0 THEN 'z' ELSE 'n' END FROM t",
        "SELECT d = 1.0 - 1.0 AS computed, count(*) FILTER (WHERE d = 0.0) FROM t GROUP BY d = 1.0 - 1.0",
        "SELECT d = 0.0, count(*) FROM t GROUP BY ROLLUP(d = 0.0)",
        "SELECT d >= 0.0, f = -0.0 FROM t GROUP BY CUBE(d >= 0.0, f = -0.0)",
        "SELECT d IS NOT DISTINCT FROM -0.0 FROM t \
         GROUP BY GROUPING SETS ((d IS NOT DISTINCT FROM -0.0), ())",
    ] {
        let state = session.context().state();
        let logical = state.create_logical_plan(sql).await.expect("plan");
        let optimized = state.optimize(&logical).expect("optimize");
        assert_eq!(
            optimized.schema().field_names(),
            logical.schema().field_names(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn the_bound_form_is_a_fixpoint_of_both_seats() {
    let session = seeded_session();
    let state = session.context().state();
    let sql = "SELECT d = 0.0 AS z FROM t WHERE (d <> -0.0) OR (f IN (0.0, 1.5)) \
               OR (d IS DISTINCT FROM 0) OR (d BETWEEN 0.0 AND 1.0) OR (CASE d WHEN 0.0 THEN true END)";
    let logical = state.create_logical_plan(sql).await.expect("plan");
    let analyzed = state
        .analyzer()
        .execute_and_check(logical, state.config_options(), |_, _| {})
        .expect("analyze");
    let rendered = format!("{}", analyzed.display_indent());
    assert!(
        rendered.contains("t.d >= Float64(-0) AND t.d <= Float64(0) AS z"),
        "{rendered}"
    );
    assert!(!rendered.contains("t.d = Float64(0)"), "{rendered}");
    let again = AnalyzerRule::analyze(
        &SignedZeroLiterals,
        analyzed.clone(),
        state.config_options(),
    )
    .expect("re-analyze");
    assert_eq!(format!("{}", again.display_indent()), rendered);
    let optimized = state.optimize(&analyzed).expect("optimize");
    let rewritten =
        OptimizerRule::rewrite(&SignedZeroLiterals, optimized, &OptimizerContext::new())
            .expect("re-optimize");
    assert!(
        !rewritten.transformed,
        "{}",
        rewritten.data.display_indent()
    );
}

#[tokio::test]
async fn seat_1b_rewrites_a_zero_made_by_constant_folding() {
    let session = seeded_session();
    let state = session.context().state();
    let logical = state
        .create_logical_plan("SELECT id FROM t WHERE d = 1.0 - 1.0")
        .await
        .expect("plan");
    let analyzed = state
        .analyzer()
        .execute_and_check(logical, state.config_options(), |_, _| {})
        .expect("analyze");
    let optimized = state.optimize(&analyzed).expect("optimize");
    let rendered = format!("{}", optimized.display_indent());
    assert!(
        rendered.contains("t.d >= Float64(-0) AND t.d <= Float64(0)"),
        "{rendered}"
    );
}

#[tokio::test]
async fn seat_1b_hands_the_next_pass_a_simplified_plan() {
    let session = seeded_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(1..=3)),
            Arc::new(Float64Array::from(vec![-0.0, 0.0, 1.5])),
        ],
    )
    .expect("non-null batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("non-null table");
    session
        .context()
        .register_table("nn", Arc::new(table))
        .expect("register non-null table");
    let sql = "SELECT id FROM nn WHERE k <=> 1.0 - 1.0";
    assert_eq!(ids(&session, sql).await, vec![1, 2]);
    let state = session.context().state();
    let logical = state.create_logical_plan(sql).await.expect("plan");
    let analyzed = state
        .analyzer()
        .execute_and_check(logical, state.config_options(), |_, _| {})
        .expect("analyze");
    let mut passes = 0;
    let optimized = state
        .optimizer()
        .optimize(analyzed, &state, |_, rule| {
            if rule.name() == "signed_zero_literals" {
                passes += 1;
            }
        })
        .expect("optimize");
    let rendered = format!("{}", optimized.display_indent());
    assert!(!rendered.contains("IS NOT NULL"), "{rendered}");
    assert_eq!(passes, 4, "{rendered}");
}

async fn grouped(session: &ReparkSession, sql: &str) -> Vec<(Option<bool>, i64)> {
    let batches = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("key column");
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column");
        rows.extend(keys.iter().zip(counts.values().iter().copied()));
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn a_rollup_member_compares_with_ieee_zero_under_its_own_name() {
    let session = seeded_session();
    let sql = "SELECT d = 0.0 AS z, count(*) AS c FROM t GROUP BY ROLLUP(d = 0.0)";
    assert_eq!(
        grouped(&session, sql).await,
        vec![(None, 1), (None, 8), (Some(false), 5), (Some(true), 2)]
    );
}

#[tokio::test]
async fn a_cube_member_compares_with_ieee_zero_under_its_own_name() {
    let session = seeded_session();
    let sql = "SELECT d >= 0.0 AS z, count(*) AS c FROM t GROUP BY CUBE(d >= 0.0)";
    assert_eq!(
        grouped(&session, sql).await,
        vec![(None, 1), (None, 8), (Some(false), 2), (Some(true), 5)]
    );
}

#[tokio::test]
async fn a_grouping_sets_member_compares_with_ieee_zero_under_its_own_name() {
    let session = seeded_session();
    let sql = "SELECT d IS NOT DISTINCT FROM -0.0 AS z, count(*) AS c FROM t \
               GROUP BY GROUPING SETS ((d IS NOT DISTINCT FROM -0.0), ())";
    assert_eq!(
        grouped(&session, sql).await,
        vec![(None, 8), (Some(false), 6), (Some(true), 2)]
    );
}

#[tokio::test]
async fn a_volatile_operand_is_never_repeated() {
    let session = seeded_session();
    let state = session.context().state();
    for (pred, rewritten) in [
        ("random() = 0.0", false),
        ("random() <> 0.0", false),
        ("random() IS NOT DISTINCT FROM 0.0", false),
        ("random() IN (0.0, 1.5)", false),
        ("random() BETWEEN 0.0 AND 1.0", false),
        ("CASE random() WHEN 0.0 THEN true END", false),
        ("random() < 0.0", true),
    ] {
        let sql = format!("SELECT id FROM t WHERE {pred}");
        let logical = state.create_logical_plan(&sql).await.expect("plan");
        let analyzed = state
            .analyzer()
            .execute_and_check(logical, state.config_options(), |_, _| {})
            .expect("analyze");
        let rendered = format!("{}", analyzed.display_indent());
        assert_eq!(
            rendered.contains("Float64(-0)"),
            rewritten,
            "{sql}\n{rendered}"
        );
        assert_eq!(rendered.matches("random()").count(), 1, "{sql}\n{rendered}");
    }
}

const NEGATIVE_DOUBLE: &str = "(CAST(0 AS DOUBLE) * -1)";
const POSITIVE_DOUBLE: &str = "(-CAST(0 AS DOUBLE) * -1)";

fn zero_ids() -> Vec<i64> {
    (1..=8)
        .zip(DOUBLES)
        .filter(|(_, value)| *value == Some(0.0))
        .map(|(id, _)| id)
        .collect()
}

#[tokio::test]
async fn two_folded_constant_zeros_compare_as_one_value_on_both_float_types() {
    let session = seeded_session();
    let (n, p) = (NEGATIVE_DOUBLE, POSITIVE_DOUBLE);
    let nested = "CAST(CAST('-0.0' AS FLOAT) AS DOUBLE)";
    let decimal = "CAST(CAST(0 AS DECIMAL(10,2)) AS DOUBLE)";
    let (nf, pf) = ("(CAST(0 AS FLOAT) * -1)", "(-CAST(0 AS FLOAT) * -1)");
    let every: Vec<i64> = (1..=8).collect();
    let cases: Vec<(String, Vec<i64>)> = vec![
        (format!("{n} = {p}"), every.clone()),
        (format!("{p} = {n}"), every.clone()),
        (format!("{n} <> {p}"), vec![]),
        (format!("{n} < {p}"), vec![]),
        (format!("{p} > {n}"), vec![]),
        (format!("{n} <= {p}"), every.clone()),
        (format!("{p} >= {n}"), every.clone()),
        (format!("{n} IS NOT DISTINCT FROM {p}"), every.clone()),
        (format!("{n} IS DISTINCT FROM {p}"), vec![]),
        (format!("{n} IN ({p}, 1.5)"), every.clone()),
        (format!("{n} NOT IN ({p})"), vec![]),
        (format!("{n} BETWEEN {p} AND {p}"), every.clone()),
        (format!("{n} NOT BETWEEN {p} AND {p}"), vec![]),
        (
            format!("CASE {n} WHEN {p} THEN true ELSE false END"),
            every.clone(),
        ),
        (
            format!("CASE WHEN {n} = {p} THEN true ELSE false END"),
            every.clone(),
        ),
        (format!("(SELECT {n} = {p})"), every.clone()),
        (format!("{nested} = {decimal}"), every.clone()),
        (format!("{nf} = {pf}"), every.clone()),
        (format!("{nf} < {pf}"), vec![]),
        (format!("d BETWEEN {n} AND {p}"), zero_ids()),
        (format!("d = {n} * {p}"), zero_ids()),
    ];
    for (pred, expected) in cases {
        let sql = format!("SELECT id FROM t WHERE {pred}");
        assert_eq!(ids(&session, &sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_folded_constant_comparison_keeps_its_output_name() {
    let session = seeded_session();
    let sql = format!("SELECT {NEGATIVE_DOUBLE} = {POSITIVE_DOUBLE}, id FROM t WHERE id = 1");
    let frame = session.sql(&sql).await.expect("plan");
    let planned = frame.schema().field(0).name().clone();
    let batches = frame.collect().await.expect("collect");
    let column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("boolean column");
    assert_eq!(batches[0].schema().field(0).name(), &planned);
    assert!(column.value(0), "{sql}");
}

#[tokio::test]
async fn a_folded_nan_operand_is_not_rewritten() {
    let session = seeded_session();
    let sql = "SELECT id FROM t WHERE sqrt(CAST(-1 AS DOUBLE)) = CAST('NaN' AS DOUBLE)";
    let state = session.context().state();
    let logical = state.create_logical_plan(sql).await.expect("plan");
    let analyzed = state
        .analyzer()
        .execute_and_check(logical, state.config_options(), |_, _| {})
        .expect("analyze");
    let optimized = state.optimize(&analyzed).expect("optimize");
    let rendered = format!("{}", optimized.display_indent());
    assert!(!rendered.contains("Float64(-0)"), "{rendered}");
    assert_eq!(ids(&session, sql).await, Vec::<i64>::new(), "{sql}");
}

#[tokio::test]
async fn an_aliased_constant_operand_folds_like_a_bare_one() {
    let session = seeded_session();
    let zero = || cast(lit(0_i64), DataType::Float64);
    let negative = (-zero()).alias("n");
    let positive = (-zero()).alias("n") * lit(-1.0_f64);
    let batches = session
        .context()
        .table("t")
        .await
        .expect("table")
        .filter(negative.eq(positive))
        .expect("filter")
        .select_columns(&["id"])
        .expect("select")
        .collect()
        .await
        .expect("collect");
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 8);
}

#[derive(Debug)]
struct InexactTable(MemTable);

#[async_trait]
impl TableProvider for InexactTable {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.0.delete_from(state, filters).await
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.0.update(state, assignments, filters).await
    }
}

const NEG_NAN: u64 = 0xfff8_0000_0000_0000;

fn dml_pairs() -> [(Option<f64>, Option<f64>); 7] {
    [
        (Some(-0.0), Some(0.0)),
        (Some(0.0), Some(-0.0)),
        (Some(f64::NAN), Some(f64::from_bits(NEG_NAN))),
        (Some(1.5), Some(1.5)),
        (Some(1.5), Some(-1.0)),
        (None, Some(0.0)),
        (Some(-0.0), None),
    ]
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the seeds are exact in FLOAT"
)]
fn dml_session() -> ReparkSession {
    let session = ReparkSession::builder().build().expect("core session");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Float64, true),
        Field::new("w", DataType::Float64, true),
        Field::new("a", DataType::Float32, true),
        Field::new("b", DataType::Float32, true),
    ]));
    let narrow = |value: Option<f64>| value.map(|value| value as f32);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(1..=7)),
            Arc::new(Float64Array::from_iter(dml_pairs().map(|pair| pair.0))),
            Arc::new(Float64Array::from_iter(dml_pairs().map(|pair| pair.1))),
            Arc::new(Float32Array::from_iter(
                dml_pairs().map(|pair| narrow(pair.0)),
            )),
            Arc::new(Float32Array::from_iter(
                dml_pairs().map(|pair| narrow(pair.1)),
            )),
        ],
    )
    .expect("dml batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("dml table");
    session
        .context()
        .register_table("m", Arc::new(InexactTable(table)))
        .expect("register dml table");
    session
}

async fn run(session: &ReparkSession, sql: &str) {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn dml_predicates(left: &str, right: &str) -> Vec<String> {
    [(left, right), (right, left)]
        .into_iter()
        .flat_map(|(x, y)| {
            [
                format!("{x} IN ({y})"),
                format!("{x} IN ({y}, 5.0)"),
                format!("{x} IN (5.0, {y})"),
                format!("NOT ({x} NOT IN ({y}))"),
            ]
        })
        .collect()
}

#[tokio::test]
async fn update_and_delete_match_a_zero_pair_and_a_nan_pair_through_an_in_list() {
    let mut checked = 0;
    for (left, right) in [("v", "w"), ("a", "b")] {
        for pred in dml_predicates(left, right) {
            let session = dml_session();
            run(&session, &format!("DELETE FROM m WHERE {pred}")).await;
            assert_eq!(ids(&session, "SELECT id FROM m").await, [5, 6, 7], "{pred}");
            let session = dml_session();
            run(
                &session,
                &format!("UPDATE m SET id = id + 100 WHERE {pred}"),
            )
            .await;
            assert_eq!(
                ids(&session, "SELECT id FROM m").await,
                [5, 6, 7, 101, 102, 103, 104],
                "{pred}"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 16);
}

#[tokio::test]
async fn the_dml_seat_wraps_the_target_scan_filters_and_a_second_optimize_is_the_identity() {
    for (sql, op) in [
        ("DELETE FROM m WHERE v IN (w, 5.0)", WriteOp::Delete),
        ("UPDATE m SET id = id + 1 WHERE a IN (b)", WriteOp::Update),
    ] {
        let session = dml_session();
        let state = session.context().state();
        let logical = state.create_logical_plan(sql).await.expect("plan");
        let optimized = state.optimize(&logical).expect("optimize");
        assert!(
            matches!(&optimized, LogicalPlan::Dml(dml) if dml.op == op),
            "{sql}"
        );
        let mut filters = Vec::new();
        optimized
            .apply(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    filters.extend(scan.filters.iter().map(ToString::to_string));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walk");
        assert!(!filters.is_empty(), "{sql}");
        for filter in &filters {
            assert_eq!(
                filter.matches("__repark_normalize_zero__(").count(),
                2,
                "{sql}: {filter}"
            );
        }
        let again =
            OptimizerRule::rewrite(&super::SignedZeroKeys, optimized, &OptimizerContext::new())
                .expect("re-optimize");
        assert!(!again.transformed, "{sql}");
    }
}
