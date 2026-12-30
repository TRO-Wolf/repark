use super::super::*;
use super::common::*;

use std::collections::HashSet;

use datafusion::common::Column;
use datafusion::logical_expr::Expr;
use datafusion::prelude::DataFrame;

use crate::spark_typed::select_names::AUTO_ALIAS_KEY;
use crate::write_options::StatementWriteOptions;

async fn names_of(sql: &str) -> Vec<String> {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let frame = execute(&ctx, &catalogs, sql).await.unwrap();
    field_names(&frame)
}

fn field_names(frame: &DataFrame) -> Vec<String> {
    frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

fn marks(frame: &DataFrame) -> Vec<bool> {
    frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.metadata().get(AUTO_ALIAS_KEY).map(String::as_str) == Some("true"))
        .collect()
}

async fn user_frame(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> DataFrame {
    let options = StatementWriteOptions {
        origin: repark_core::StatementOrigin::User,
        ..StatementWriteOptions::empty()
    };
    crate::execute_with_statement_options(ctx, catalogs, sql, &HashSet::<String>::new(), &options)
        .await
        .unwrap()
}

async fn check(cases: &[(&str, &[&str])]) {
    for (sql, expected) in cases {
        assert_eq!(names_of(sql).await, *expected, "{sql}");
    }
}

#[tokio::test]
async fn a_column_is_named_without_its_qualifier() {
    check(&[
        ("SELECT id + 1 FROM src", &["(id + 1)"]),
        ("SELECT src.id + 1 FROM src", &["(id + 1)"]),
        (
            "SELECT x + 1 FROM (SELECT id AS x FROM src) s",
            &["(x + 1)"],
        ),
        (
            "WITH c AS (SELECT id FROM src) SELECT id * 10 FROM c",
            &["(id * 10)"],
        ),
        ("SELECT id + 1 FROM src WHERE id > 1", &["(id + 1)"]),
    ])
    .await;
}

#[tokio::test]
async fn function_arguments_are_separated_by_comma_and_space() {
    check(&[
        (
            "SELECT concat(name, 'x'), upper(name) FROM src",
            &["concat(name, x)", "upper(name)"],
        ),
        ("SELECT id IN (1, 2) FROM src", &["(id IN (1, 2))"]),
        ("SELECT id BETWEEN 1 AND 2 FROM src", &["between(id, 1, 2)"]),
    ])
    .await;
    let names = names_of("SELECT coalesce(id, 0), nvl(name, 'z') FROM src").await;
    assert_eq!(names[0], "coalesce(id, 0)");
}

#[tokio::test]
async fn a_literal_is_named_in_spark_text() {
    check(&[
        (
            "SELECT id + 1.5, id * 0.25 FROM src",
            &["(id + 1.5)", "(id * 0.25)"],
        ),
        (
            "SELECT CASE WHEN id > 1 THEN 'big' ELSE 'small' END FROM src",
            &["CASE WHEN (id > 1) THEN big ELSE small END"],
        ),
        (
            "SELECT CASE id WHEN 2 THEN 'two' END FROM src",
            &["CASE WHEN (id = 2) THEN two END"],
        ),
        (
            "SELECT abs(-1), NOT (id > 1) FROM src",
            &["abs(-1)", "(NOT (id > 1))"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn an_operator_is_named_in_spark_text_with_its_parentheses() {
    check(&[
        ("SELECT id * 2 - 1 FROM src", &["((id * 2) - 1)"]),
        ("SELECT id <> 2 FROM src", &["(NOT (id = 2))"]),
        (
            "SELECT id IS NULL, name IS NOT NULL FROM src",
            &["(id IS NULL)", "(name IS NOT NULL)"],
        ),
        ("SELECT -id FROM src", &["(- id)"]),
        ("SELECT name || 'x' FROM src", &["concat(name, x)"]),
        (
            "SELECT id = 1 OR id = 3 FROM src",
            &["((id = 1) OR (id = 3))"],
        ),
        (
            "SELECT id & 1, id | 2, id ^ 3 FROM src",
            &["(id & 1)", "(id | 2)", "(id ^ 3)"],
        ),
        ("SELECT id <=> 1 FROM src", &["(id <=> 1)"]),
    ])
    .await;
}

#[tokio::test]
async fn an_aggregate_is_named_after_its_call() {
    check(&[
        (
            "SELECT sum(id), count(*), count(DISTINCT id), max(id) + 1 FROM src",
            &["sum(id)", "count(1)", "count(DISTINCT id)", "(max(id) + 1)"],
        ),
        (
            "SELECT id + 1, count(name) FROM src GROUP BY id + 1",
            &["(id + 1)", "count(name)"],
        ),
        (
            "SELECT count(id) FILTER (WHERE id > 1) FROM src",
            &["count(id) FILTER (WHERE (id > 1))"],
        ),
        (
            "SELECT sum(id) + count(*) FROM src",
            &["(sum(id) + count(1))"],
        ),
        (
            "SELECT sum(id) FROM src GROUP BY name HAVING sum(id) > 1",
            &["sum(id)"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn an_alias_a_column_and_a_cast_column_keep_spark_names() {
    check(&[
        (
            "SELECT id, name AS n, id + 1 AS k FROM src",
            &["id", "n", "k"],
        ),
        ("SELECT CAST(id AS BIGINT) FROM src", &["id"]),
        (
            "SELECT CAST(1 AS INT), CAST('7' AS INT)",
            &["CAST(1 AS INT)", "CAST(7 AS INT)"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn the_name_survives_a_sort_a_limit_and_a_distinct() {
    check(&[
        ("SELECT id + 1 FROM src ORDER BY id", &["(id + 1)"]),
        ("SELECT id + 1 FROM src ORDER BY name", &["(id + 1)"]),
        (
            "SELECT upper(name) FROM src ORDER BY upper(name)",
            &["upper(name)"],
        ),
        ("SELECT DISTINCT id % 2 FROM src", &["(id % 2)"]),
        ("SELECT id + 1 FROM src LIMIT 2", &["(id + 1)"]),
    ])
    .await;
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let sql = "SELECT id + 1 FROM src ORDER BY id DESC LIMIT 2";
    let frame = execute(&ctx, &catalogs, sql).await.unwrap();
    assert_eq!(field_names(&frame), ["(id + 1)"]);
    let batches = frame.collect().await.unwrap();
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let widened =
                datafusion::arrow::compute::cast(batch.column(0), &DataType::Int64).unwrap();
            let column = widened.as_any().downcast_ref::<Int64Array>().unwrap();
            column.iter().map(Option::unwrap).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(values, [4, 3]);
}

#[tokio::test]
async fn names_spark_would_repeat_keep_distinct_engine_names_and_answer() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let frame = execute(&ctx, &catalogs, "SELECT count(*), count(1) FROM src")
        .await
        .unwrap();
    let names = field_names(&frame);
    assert_eq!(names.len(), 2);
    assert_ne!(names[0], names[1]);
    let batches = frame.collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test]
async fn a_call_planned_under_another_name_is_never_named_after_the_rewrite() {
    let names = names_of("SELECT trim(name), substring(name, 1, 1) FROM src").await;
    assert_ne!(names[0], "btrim(name)");
    assert_ne!(names[1], "substr(name, 1, 1)");
    let names = names_of("SELECT array_agg(id) FROM src").await;
    assert_ne!(names[0], "array_agg(id)");
}

#[tokio::test]
async fn a_user_statement_marks_only_its_computed_items() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let cases: [(&str, &[bool]); 9] = [
        (
            "SELECT id, id + 1, upper(name), name AS n FROM src",
            &[false, true, true, false],
        ),
        ("SELECT 5, 'abc', NULL, true FROM src", &[false; 4]),
        ("SELECT CAST(id AS BIGINT) FROM src", &[false]),
        (
            "SELECT sum(id), count(*), count(DISTINCT id), max(id) + 1 FROM src",
            &[true; 4],
        ),
        ("SELECT id + 1 FROM src LIMIT 2", &[true]),
        ("SELECT id + 1 FROM src ORDER BY id", &[true]),
        ("SELECT id + 1 FROM src ORDER BY name", &[true]),
        ("SELECT upper(name) FROM src ORDER BY upper(name)", &[true]),
        ("SELECT id + 1 FROM src ORDER BY id DESC LIMIT 2", &[true]),
    ];
    for (sql, expected) in cases {
        let frame = user_frame(&ctx, &catalogs, sql).await;
        assert_eq!(marks(&frame), expected, "{sql}");
    }
}

#[tokio::test]
async fn a_statement_the_user_did_not_write_carries_no_marks() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let frame = execute(&ctx, &catalogs, "SELECT id + 1, upper(name) FROM src")
        .await
        .unwrap();
    assert_eq!(field_names(&frame), ["(id + 1)", "upper(name)"]);
    assert_eq!(marks(&frame), [false, false]);
}

#[tokio::test]
async fn taking_the_marks_leaves_a_plan_an_aggregate_can_read() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let frame = user_frame(&ctx, &catalogs, "SELECT id + 1, upper(name) FROM src").await;
    let (frame, marked) = crate::take_auto_alias_marks(frame).unwrap();
    assert_eq!(marked, ["(id + 1)", "upper(name)"]);
    assert_eq!(field_names(&frame), ["(id + 1)", "upper(name)"]);
    assert!(
        frame
            .schema()
            .fields()
            .iter()
            .all(|field| field.metadata().is_empty())
    );
    let counted = frame
        .aggregate(
            vec![Expr::Column(Column::new_unqualified("upper(name)"))],
            vec![datafusion::functions_aggregate::expr_fn::sum(Expr::Column(
                Column::new_unqualified("(id + 1)"),
            ))],
        )
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(counted.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
}

#[tokio::test]
async fn a_ctas_stores_the_names_spark_stores() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.named AS SELECT id + 1, upper(name), id FROM src",
    )
    .await;
    let table = catalogs["ice"]
        .load_table(&TableIdent::new(
            NamespaceIdent::new("sales".to_string()),
            "named".to_string(),
        ))
        .await
        .unwrap();
    let stored: Vec<String> = table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.name.clone())
        .collect();
    assert_eq!(stored, ["(id + 1)", "upper(name)", "id"]);
    let frame = execute(&ctx, &catalogs, "SELECT * FROM ice.sales.named")
        .await
        .unwrap();
    assert_eq!(field_names(&frame), ["(id + 1)", "upper(name)", "id"]);
    assert_eq!(marks(&frame), [false, false, false]);
    assert_eq!(
        rows(&ctx, &catalogs, "SELECT * FROM ice.sales.named").await,
        3
    );
}
