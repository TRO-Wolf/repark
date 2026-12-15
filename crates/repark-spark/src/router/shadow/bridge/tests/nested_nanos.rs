use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, RecordBatch, StructArray, TimestampNanosecondArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};
use repark_bridge_datafusion::{Functions, NAMINGS};
use repark_core::TempViewSession;

use super::fixture::{Fixture, ran, reported, rows, summary};
use super::nanos::{nanos_fixture, not_yet};
use crate::router::shadow::types::holds_nanos;

struct Union {
    sql: &'static str,
    outcome: &'static str,
    casts: &'static [&'static str],
    run: &'static str,
}

const UNIONS: [Union; 2] = [
    Union {
        sql: "SELECT s AS v FROM sn UNION ALL SELECT t FROM sn",
        outcome: "drift retyped/analyze/translation",
        casts: &["Struct(\"a\": non-null Timestamp(ns))"],
        run: "plans: This feature is not implemented: Unsupported CAST from Struct(\"a\": Timestamp(ns)) to Struct(\"a\": non-null Timestamp(ns))",
    },
    Union {
        sql: "SELECT t AS v FROM sn UNION ALL SELECT s FROM sn",
        outcome: "bridged",
        casts: &["Struct(\"a\": Timestamp(ns))"],
        run: "today's rows",
    },
];

fn stamped(nullable: bool, ticks: Vec<Option<i64>>, valid: Option<NullBuffer>) -> StructArray {
    StructArray::new(
        Fields::from(vec![Field::new(
            "a",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            nullable,
        )]),
        vec![Arc::new(TimestampNanosecondArray::from(ticks)) as ArrayRef],
        valid,
    )
}

fn structs() -> RecordBatch {
    let s = stamped(
        false,
        vec![Some(1_767_323_045_123_456_789), Some(-1), Some(7)],
        None,
    );
    let t = stamped(
        true,
        vec![Some(5), None, Some(-1)],
        Some(NullBuffer::from(vec![true, true, false])),
    );
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("s", s.data_type().clone(), true),
            Field::new("t", t.data_type().clone(), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(s),
            Arc::new(t),
        ],
    )
    .expect("sn")
}

async fn structs_fixture() -> Fixture {
    let fx = nanos_fixture().await;
    fx.session
        .create_or_replace_temp_view("sn", vec![structs()])
        .expect("sn");
    fx
}

async fn held(statements: &[(&str, &str)]) {
    let fx = structs_fixture().await;
    let mut found = Vec::new();
    for (sql, reason) in statements {
        not_yet(&fx, sql, reason, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

fn nanos_casts(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    let _ = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|part| {
                let target = match part {
                    Expr::Cast(cast) => Some(cast.field.data_type()),
                    Expr::TryCast(cast) => Some(cast.field.data_type()),
                    _ => None,
                };
                if let Some(target) = target.filter(|target| holds_nanos(target)) {
                    found.push(target.to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    });
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constructor_over_a_nanosecond_value_stays_where_main_holds_it() {
    held(&[
        ("SELECT named_struct('a', ns) AS v FROM n", "a function"),
        ("SELECT array(ns, ns) AS v FROM n", "a function"),
        ("SELECT map(id, ns) AS v FROM n", "a function"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_intersect_or_except_of_nanosecond_structs_stays_where_main_holds_it() {
    held(&[
        (
            "SELECT s AS v FROM sn INTERSECT SELECT t FROM sn",
            "a distinct set operation",
        ),
        (
            "SELECT s AS v FROM sn EXCEPT SELECT t FROM sn",
            "a distinct set operation",
        ),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn case_branches_of_nanosecond_structs_stay_where_main_holds_them() {
    held(&[(
        "SELECT CASE WHEN id > 1 THEN s ELSE t END AS v FROM sn",
        "a CASE",
    )])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn comparison_and_in_operands_of_nanosecond_structs_stay_where_main_holds_them() {
    held(&[
        ("SELECT s = t AS v FROM sn", "a function"),
        ("SELECT s <=> t AS v FROM sn", "a function"),
        ("SELECT s IN (t) AS v FROM sn", "a function"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn combined_table_arguments_of_nanosecond_structs_stay_where_main_holds_them() {
    held(&[
        ("SELECT coalesce(s, t) AS v FROM sn", "a function"),
        ("SELECT greatest(s, t) AS v FROM sn", "a function"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_union_of_nanosecond_structs_whose_flags_differ_keeps_mains_outcome_casts_and_run() {
    let fx = structs_fixture().await;
    let state = fx.session.context().state();
    let functions = Functions::of(&state);
    let mut found = Vec::new();
    for Union {
        sql,
        outcome,
        casts,
        run,
    } in UNIONS
    {
        let today = rows(
            &fx.session
                .sql(sql)
                .await
                .expect(sql)
                .collect()
                .await
                .expect(sql),
        );
        for naming in NAMINGS {
            let report = reported(&fx, sql, naming, &state, &functions).await;
            let seen = summary(&report.outcome);
            if seen != outcome {
                found.push(format!("{naming:?} {sql}: outcome {seen}"));
            }
            let Some(planned) = &report.planned else {
                continue;
            };
            let seen = nanos_casts(&planned.plan);
            if seen != casts {
                found.push(format!("{naming:?} {sql}: casts {seen:?}"));
            }
            let answer = match ran(&state, planned).await {
                Ok((rows, _)) if rows == today => "today's rows".to_string(),
                Ok((rows, _)) => format!("rows {rows:?} today {today:?}"),
                Err(error) => error,
            };
            if answer != run {
                found.push(format!("{naming:?} {sql}: run {answer}"));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}
