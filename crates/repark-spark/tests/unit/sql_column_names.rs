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
    assert_eq!(
        names,
        ["btrim(src.name)", "substr(src.name,Int64(1),Int64(1))"]
    );
    let names = names_of("SELECT array_agg(id) FROM src").await;
    assert_eq!(names, ["array_agg(src.id)"]);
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

async fn planned_names(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> Vec<String> {
    let options = StatementWriteOptions {
        verbatim_override: Some(false),
        ..StatementWriteOptions::empty()
    };
    let frame = crate::execute_with_statement_options(
        ctx,
        catalogs,
        sql,
        &HashSet::<String>::new(),
        &options,
    )
    .await
    .unwrap();
    field_names(&frame)
}

async fn named(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> Vec<String> {
    field_names(&execute(ctx, catalogs, sql).await.unwrap())
}

fn text_function(name: &str) -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::create_udf(
        name,
        vec![DataType::Utf8, DataType::Utf8],
        DataType::Utf8,
        datafusion::logical_expr::Volatility::Immutable,
        std::sync::Arc::new(|args: &[datafusion::logical_expr::ColumnarValue]| Ok(args[0].clone())),
    )
}

const NVL: &str = "SELECT nvl(name, 'z') FROM src";

#[tokio::test]
async fn a_function_held_under_two_registered_names_keeps_its_planned_name() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    for sql in [
        "SELECT nvl(name, 'z'), ifnull(name, 'z') FROM src",
        "SELECT length(name), struct(id) FROM src",
        "SELECT stddev(id) FROM src",
    ] {
        let planned = planned_names(&ctx, &catalogs, sql).await;
        assert_eq!(named(&ctx, &catalogs, sql).await, planned, "{sql}");
    }
    assert_ne!(named(&ctx, &catalogs, NVL).await, ["nvl(name, z)"]);
}

#[tokio::test]
async fn a_function_registered_mid_session_is_seen_by_the_next_statement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    assert_eq!(
        named(&ctx, &catalogs, NVL).await,
        planned_names(&ctx, &catalogs, NVL).await
    );
    ctx.register_udf(text_function("ifnull"));
    assert_eq!(named(&ctx, &catalogs, NVL).await, ["nvl(name, z)"]);
}

#[tokio::test]
async fn a_function_replaced_mid_session_is_seen_by_the_next_statement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let ifnull = "SELECT ifnull(name, 'z') FROM src";
    let before = planned_names(&ctx, &catalogs, ifnull).await;
    ctx.register_udf(text_function("nvl"));
    assert_eq!(named(&ctx, &catalogs, NVL).await, ["nvl(name, z)"]);
    assert_eq!(named(&ctx, &catalogs, ifnull).await, before);
    assert_eq!(planned_names(&ctx, &catalogs, ifnull).await, before);
}

#[tokio::test]
async fn a_function_dropped_mid_session_is_seen_by_the_next_statement() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    assert_ne!(named(&ctx, &catalogs, NVL).await, ["nvl(name, z)"]);
    ctx.deregister_udf("ifnull");
    assert_eq!(named(&ctx, &catalogs, NVL).await, ["nvl(name, z)"]);
}

fn walked<T>(functions: &HashMap<String, Arc<T>>) -> HashMap<*const T, Option<&str>> {
    let mut spellings: HashMap<*const T, Option<&str>> = HashMap::new();
    for (key, function) in functions {
        spellings
            .entry(Arc::as_ptr(function))
            .and_modify(|spelling| *spelling = None)
            .or_insert(Some(key.as_str()));
    }
    spellings
}

fn scalar_identity(function: &datafusion::logical_expr::ScalarUDF) -> (&str, &[String]) {
    (function.name(), function.aliases())
}

fn aggregate_identity(function: &datafusion::logical_expr::AggregateUDF) -> (&str, &[String]) {
    (function.name(), function.aliases())
}

fn agreeing<T>(
    functions: &HashMap<String, Arc<T>>,
    identity: fn(&T) -> (&str, &[String]),
) -> usize {
    let walk = walked(functions);
    let mut spelled = 0;
    for function in functions.values() {
        let (name, aliases) = identity(function);
        let found =
            crate::spark_typed::select_names::spelled_once(functions, function, name, aliases);
        let walked_once = walk.get(&Arc::as_ptr(function)).copied().flatten() == Some(name);
        assert_eq!(found, walked_once, "{name}");
        spelled += usize::from(found);
    }
    spelled
}

#[tokio::test]
async fn every_registered_function_is_spelled_as_a_walk_of_the_registry_spells_it() {
    let wh = TempDir::new().unwrap();
    let (ctx, _catalogs) = setup(&wh).await;
    let state = ctx.state();
    let scalars = agreeing(state.scalar_functions(), scalar_identity);
    let aggregates = agreeing(state.aggregate_functions(), aggregate_identity);
    assert!(scalars > 100, "{scalars}");
    assert!(aggregates > 20, "{aggregates}");
    assert!(scalars < state.scalar_functions().len());
}

async fn stored_names(catalogs: &CatalogRegistry, table: &str) -> Vec<String> {
    catalogs["ice"]
        .load_table(&TableIdent::new(
            NamespaceIdent::new("sales".to_string()),
            table.to_string(),
        ))
        .await
        .unwrap()
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.name.clone())
        .collect()
}

async fn trip_setup(wh: &TempDir) -> (SessionContext, CatalogRegistry) {
    let (ctx, catalogs) = setup(wh).await;
    register_source(&ctx, "later", &[(1, "d"), (2, "e"), (3, "f")]);
    (ctx, catalogs)
}

fn trip_text(select: &str, from: &str, cut: &str) -> String {
    select.replace("{from}", from).replace("{cut}", cut)
}

const ROUND_TRIPS: [(&str, &str, &[&str], [&str; 3]); 9] = [
    (
        "SELECT id, count(*) FROM {from} WHERE {cut} GROUP BY id",
        "SELECT id, count(*) FROM {from} WHERE {cut} GROUP BY id",
        &["id", "count(1)"],
        ["1, 1", "2, 1", "3, 1"],
    ),
    (
        "SELECT id, CASE WHEN id > 1 THEN 'big' ELSE 'small' END FROM {from} WHERE {cut}",
        "SELECT id, CASE WHEN id > 1 THEN 'big' ELSE 'small' END FROM {from} WHERE {cut}",
        &["id", "CASE WHEN (id > 1) THEN big ELSE small END"],
        ["1, small", "2, big", "3, big"],
    ),
    (
        "SELECT id, id + 1 FROM {from} WHERE {cut}",
        "SELECT id, id + 1 FROM {from} WHERE {cut}",
        &["id", "(id + 1)"],
        ["1, 2", "2, 3", "3, 4"],
    ),
    (
        "SELECT id, upper(name) FROM {from} WHERE {cut}",
        "WITH c AS (SELECT id, upper(name) FROM {from} WHERE {cut}) SELECT * FROM c",
        &["id", "upper(name)"],
        ["1, D", "2, E", "3, F"],
    ),
    (
        "SELECT id, upper(NAME) FROM {from} WHERE {cut}",
        "SELECT id, upper(NAME) FROM {from} WHERE {cut}",
        &["id", "upper(NAME)"],
        ["1, D", "2, E", "3, F"],
    ),
    (
        "SELECT *, upper(name) FROM (SELECT id, name FROM {from} WHERE {cut}) x",
        "SELECT *, upper(name) FROM (SELECT id, name FROM {from} WHERE {cut}) x",
        &["id", "name", "upper(name)"],
        ["1, d, D", "2, e, E", "3, f, F"],
    ),
    (
        "SELECT x.*, upper(x.name) FROM (SELECT id, name FROM {from} WHERE {cut}) x",
        "SELECT x.*, upper(x.name) FROM (SELECT id, name FROM {from} WHERE {cut}) x",
        &["id", "name", "upper(name)"],
        ["1, d, D", "2, e, E", "3, f, F"],
    ),
    (
        "SELECT *, upper(name) FROM (SELECT id, name FROM {from} WHERE {cut}) x",
        "WITH c AS (SELECT id, name FROM {from} WHERE {cut}) SELECT *, upper(name) FROM c",
        &["id", "name", "upper(name)"],
        ["1, d, D", "2, e, E", "3, f, F"],
    ),
    (
        "SELECT *, id + 1 FROM {from} WHERE {cut}",
        "SELECT *, id + 1 FROM {from} WHERE {cut}",
        &["id", "name", "(id + 1)"],
        ["1, d, 2", "2, e, 3", "3, f, 4"],
    ),
];

#[tokio::test]
async fn a_table_a_ctas_made_takes_its_select_back_by_merge_star() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = trip_setup(&wh).await;
    for (index, (made, merged, names, merged_values)) in ROUND_TRIPS.iter().enumerate() {
        let table = format!("trip_merge_{index}");
        let first = trip_text(made, "src", "id <= 2");
        run(
            &ctx,
            &catalogs,
            &format!("CREATE TABLE ice.sales.{table} AS {first}"),
        )
        .await;
        let again = trip_text(merged, "later", "id >= 1");
        run(
            &ctx,
            &catalogs,
            &format!(
                "MERGE INTO ice.sales.{table} t USING ({again}) s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            ),
        )
        .await;
        assert_eq!(stored_names(&catalogs, &table).await, *names, "{merged}");
        let read = format!("SELECT * FROM ice.sales.{table}");
        assert_eq!(
            values_of(&ctx, &catalogs, &read).await,
            *merged_values,
            "{merged}"
        );
    }
}

#[tokio::test]
async fn a_table_a_ctas_made_takes_its_select_back_by_name() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = trip_setup(&wh).await;
    let trips = ROUND_TRIPS
        .iter()
        .filter(|(made, merged, ..)| made == merged);
    for (index, (made, _, names, _)) in trips.enumerate() {
        let table = format!("trip_name_{index}");
        let first = trip_text(made, "src", "id <= 2");
        run(
            &ctx,
            &catalogs,
            &format!("CREATE TABLE ice.sales.{table} AS {first}"),
        )
        .await;
        let again = trip_text(made, "later", "id >= 1");
        run(
            &ctx,
            &catalogs,
            &format!("INSERT INTO ice.sales.{table} BY NAME {again}"),
        )
        .await;
        assert_eq!(stored_names(&catalogs, &table).await, *names, "{made}");
        let mut expected = values_of(&ctx, &catalogs, &first).await;
        expected.extend(values_of(&ctx, &catalogs, &again).await);
        expected.sort();
        let read = format!("SELECT * FROM ice.sales.{table}");
        assert_eq!(values_of(&ctx, &catalogs, &read).await, expected, "{made}");
        assert_eq!(expected.len(), 5, "{made}");
    }
}

#[tokio::test]
async fn a_table_holding_the_planned_name_still_takes_the_select_back() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let select = "SELECT id, count(*) FROM src WHERE id >= 1 GROUP BY id";
    let planned = planned_names(&ctx, &catalogs, select).await;
    assert_ne!(planned[1], "count(1)");
    for writer in ["merge", "name"] {
        let table = format!("planned_{writer}");
        run(
            &ctx,
            &catalogs,
            &format!(
                "CREATE TABLE ice.sales.{table} AS SELECT id, count(*) AS `{}` FROM src \
                 WHERE id <= 2 GROUP BY id",
                planned[1]
            ),
        )
        .await;
        let statement = if writer == "merge" {
            format!(
                "MERGE INTO ice.sales.{table} t USING ({select}) s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            )
        } else {
            format!("INSERT INTO ice.sales.{table} BY NAME {select}")
        };
        run(&ctx, &catalogs, &statement).await;
        assert_eq!(stored_names(&catalogs, &table).await, planned, "{writer}");
        let read = format!("SELECT * FROM ice.sales.{table}");
        let expected: &[&str] = if writer == "merge" {
            &["1, 1", "2, 1", "3, 1"]
        } else {
            &["1, 1", "1, 1", "2, 1", "2, 1", "3, 1"]
        };
        assert_eq!(
            values_of(&ctx, &catalogs, &read).await,
            expected,
            "{writer}"
        );
    }
}

#[tokio::test]
async fn a_column_keeps_the_spelling_the_statement_typed() {
    check(&[
        ("SELECT Upper(NAME) FROM src", &["upper(NAME)"]),
        (
            "SELECT upper(NAME) FROM src ORDER BY upper(name)",
            &["upper(NAME)"],
        ),
        (
            "SELECT ID + 1 FROM src ORDER BY ID + 1, name",
            &["(ID + 1)"],
        ),
        (
            "SELECT abs(ID) FROM src ORDER BY abs(id), name",
            &["abs(ID)"],
        ),
        ("SELECT sum(ID) FROM src", &["sum(ID)"]),
        (
            "SELECT upper(src.NAME), ID * 2 FROM src",
            &["upper(NAME)", "(ID * 2)"],
        ),
        (
            "SELECT upper(name) FROM src ORDER BY upper(NAME)",
            &["upper(name)"],
        ),
    ])
    .await;
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let planned = planned_names(&ctx, &catalogs, "SELECT concat(NAME, name) FROM src").await;
    assert_eq!(
        named(&ctx, &catalogs, "SELECT concat(NAME, name) FROM src").await,
        planned
    );
}

#[tokio::test]
async fn an_aliased_item_under_the_sort_key_rewrite_keeps_its_alias() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    for (sql, expected) in [
        ("SELECT upper(name) AS u FROM src ORDER BY u", "u"),
        ("SELECT upper(name) AS U FROM src ORDER BY u", "U"),
        ("SELECT upper(name) AS u FROM src ORDER BY u, id", "u"),
        ("SELECT upper(name) AS U FROM src ORDER BY u, id", "U"),
        ("SELECT upper(name) AS u FROM src ORDER BY upper(name)", "u"),
    ] {
        let frame = user_frame(&ctx, &catalogs, sql).await;
        assert_eq!(field_names(&frame), [expected], "{sql}");
        assert_eq!(marks(&frame), [false], "{sql}");
    }
}

#[tokio::test]
async fn taking_the_marks_clears_them_below_the_root() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let frame = user_frame(&ctx, &catalogs, "SELECT id + 1 FROM src ORDER BY id").await;
    assert_eq!(marks(&frame), [true]);
    let (frame, marked) = crate::take_auto_alias_marks(frame).unwrap();
    assert_eq!(marked, ["(id + 1)"]);
    let mut carried = 0usize;
    datafusion::common::tree_node::TreeNode::apply(frame.logical_plan(), |node| {
        carried += node
            .schema()
            .fields()
            .iter()
            .filter(|field| field.metadata().contains_key(AUTO_ALIAS_KEY))
            .count();
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert_eq!(carried, 0);
    let summed = frame
        .aggregate(
            vec![],
            vec![datafusion::functions_aggregate::expr_fn::sum(Expr::Column(
                Column::new_unqualified("(id + 1)"),
            ))],
        )
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(summed.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

const TYPED_AS_PLANNED: [&str; 12] = [
    "SELECT NAME, ID, id + 1 FROM src",
    "SELECT abs(id + 1), upper(concat(name, '1')), round(id * 2.5, 2), coalesce(id, 3) - 1 FROM src",
    "SELECT id, count(*), sum(id) + 1 FROM src GROUP BY id",
    "SELECT CASE WHEN id > 1 THEN 'big' ELSE 'small' END, CAST(id AS STRING) FROM src",
    "SELECT id + 1 FROM src ORDER BY id",
    "SELECT upper(name) FROM src ORDER BY upper(name) LIMIT 2",
    "SELECT DISTINCT id * 2 FROM src",
    "SELECT Upper(NAME), ID + 1 FROM src ORDER BY ID + 1, name",
    "SELECT name AS n, id, id + 1 AS m, upper(name) FROM src",
    "WITH c AS (SELECT id, name FROM src) SELECT upper(name), id * 2 FROM c",
    "SELECT CAST(id AS STRING), upper(name), name, id + 1 FROM ice.sales.typed",
    "SELECT count(*) FROM ice.sales.typed",
];

fn retyped_unlike(plan: &datafusion::logical_expr::LogicalPlan) -> Vec<String> {
    let mut unlike = Vec::new();
    datafusion::common::tree_node::TreeNode::apply(plan, |node| {
        let retyped = node.clone().recompute_schema()?;
        if retyped.schema() != node.schema() {
            unlike.push(node.display().to_string());
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .unwrap();
    unlike
}

#[tokio::test]
async fn every_schema_the_names_give_is_the_one_its_items_type_to() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.typed AS SELECT id, name FROM src",
    )
    .await;
    for sql in TYPED_AS_PLANNED {
        let frame = user_frame(&ctx, &catalogs, sql).await;
        assert!(marks(&frame).contains(&true), "{sql}");
        assert_eq!(
            retyped_unlike(frame.logical_plan()),
            Vec::<String>::new(),
            "{sql}"
        );
        let (frame, _) = crate::take_auto_alias_marks(frame).unwrap();
        let unmarked = retyped_unlike(frame.logical_plan());
        assert_eq!(unmarked, Vec::<String>::new(), "{sql} without its marks");
        let frame = execute(&ctx, &catalogs, sql).await.unwrap();
        assert_eq!(
            retyped_unlike(frame.logical_plan()),
            Vec::<String>::new(),
            "{sql} unmarked"
        );
    }
}

#[derive(Debug, Clone, Copy, Default)]
enum Root {
    #[default]
    Kept,
    Renamed,
    Refused,
    Widened,
}

#[derive(Debug, Default)]
struct SeesTheRoot {
    marked: std::sync::atomic::AtomicUsize,
    root: Root,
}

impl datafusion::optimizer::AnalyzerRule for SeesTheRoot {
    fn analyze(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
        _: &datafusion::config::ConfigOptions,
    ) -> datafusion::common::Result<datafusion::logical_expr::LogicalPlan> {
        let datafusion::logical_expr::LogicalPlan::Projection(projection) = plan else {
            return Ok(plan);
        };
        let marked = projection
            .schema
            .fields()
            .iter()
            .filter(|field| field.metadata().contains_key(AUTO_ALIAS_KEY))
            .count();
        self.marked
            .fetch_add(marked, std::sync::atomic::Ordering::SeqCst);
        let computed = |item: &Expr| !matches!(item, Expr::Alias(_) | Expr::Column(_));
        match self.root {
            Root::Refused if projection.expr.iter().any(computed) => {
                datafusion::common::plan_err!("an unnamed root")
            }
            Root::Kept | Root::Refused => Ok(datafusion::logical_expr::LogicalPlan::Projection(
                projection,
            )),
            Root::Renamed => {
                let items = projection
                    .expr
                    .into_iter()
                    .map(|item| match item {
                        Expr::Alias(_) | Expr::Column(_) => item,
                        other => {
                            let name = format!("{} again", other.schema_name());
                            other.alias(name)
                        }
                    })
                    .collect();
                let renamed =
                    datafusion::logical_expr::Projection::try_new(items, projection.input)?;
                Ok(datafusion::logical_expr::LogicalPlan::Projection(renamed))
            }
            Root::Widened => {
                let mut items = projection.expr;
                items.push(datafusion::logical_expr::lit(1).alias("widened"));
                let widened =
                    datafusion::logical_expr::Projection::try_new(items, projection.input)?;
                Ok(datafusion::logical_expr::LogicalPlan::Projection(widened))
            }
        }
    }

    fn name(&self) -> &'static str {
        "sees_the_root"
    }
}

async fn seen(root: Root, from: &str) -> (Vec<String>, Vec<bool>, usize) {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let source = ctx.table_provider("src").await.unwrap();
    ctx.register_table("__repark_selx_1", source).unwrap();
    ctx.add_analyzer_rule(Arc::new(crate::spark_typed::SparkProjectionDisplay));
    let rule = Arc::new(SeesTheRoot {
        root,
        ..SeesTheRoot::default()
    });
    ctx.add_analyzer_rule(Arc::clone(&rule) as _);
    let sql = format!("SELECT id, id + 1, upper(name) FROM {from}");
    let frame = user_frame(&ctx, &catalogs, &sql).await;
    let marked = rule.marked.load(std::sync::atomic::Ordering::SeqCst);
    (field_names(&frame), marks(&frame), marked)
}

#[tokio::test]
async fn the_analyzer_reads_the_statement_before_it_is_named() {
    for from in ["src", "__repark_selx_1"] {
        let (names, marked, seen_marked) = seen(Root::Kept, from).await;
        assert_eq!(names, ["id", "(id + 1)", "upper(name)"], "{from}");
        assert_eq!(marked, [false, true, true], "{from}");
        assert_eq!(seen_marked, 0, "{from}");
    }
}

#[tokio::test]
async fn a_root_the_analyzer_renames_takes_sparks_names_after_one_analysis() {
    let (names, marked, seen_marked) = seen(Root::Renamed, "src").await;
    assert_eq!(names, ["id", "(id + 1)", "upper(name)"]);
    assert_eq!(marked, [false, true, true]);
    assert_eq!(seen_marked, 0);
}

#[tokio::test]
async fn a_root_the_analyzer_widens_is_named_before_it_is_analyzed() {
    let (names, marked, seen_marked) = seen(Root::Widened, "src").await;
    assert_eq!(names, ["id", "(id + 1)", "upper(name)", "widened"]);
    assert_eq!(marked, [false, true, true, false]);
    assert_eq!(seen_marked, 2);
}

#[tokio::test]
async fn a_root_that_analyzes_only_when_named_is_named_before_it_is_analyzed() {
    let (names, marked, seen_marked) = seen(Root::Refused, "src").await;
    assert_eq!(names, ["id", "(id + 1)", "upper(name)"]);
    assert_eq!(marked, [false, true, true]);
    assert_eq!(seen_marked, 2);
}

#[tokio::test]
async fn a_wall_compared_with_an_instant_keeps_the_name_the_display_gives_it() {
    let wh = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&wh).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "n",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None),
            false,
        ),
        Field::new(
            "l",
            DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into()),
            ),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(datafusion::arrow::array::Int32Array::from(vec![1])),
            Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(
                vec![0],
            )),
            Arc::new(
                datafusion::arrow::array::TimestampMicrosecondArray::from(vec![0])
                    .with_timezone("UTC"),
            ),
        ],
    )
    .unwrap();
    ctx.register_batch("walls", batch.clone()).unwrap();
    ctx.register_batch("__repark_selx_1", batch).unwrap();
    ctx.add_analyzer_rule(Arc::new(crate::spark_typed::SparkProjectionDisplay));
    let items = [
        ("id + 1", "(id + 1)", false),
        ("n > l", "(n > l)", true),
        ("l <= n", "(l <= n)", true),
        ("n != l", "(NOT (n = l))", true),
        ("NOT (n > l)", "(NOT (n > l))", true),
        (
            "CASE WHEN n > l THEN 1 END",
            "CASE WHEN (n > l) THEN 1 END",
            true,
        ),
        ("coalesce(n > l, false)", "coalesce((n > l), false)", true),
        ("n > l AND id > 0", "((n > l) AND (id > 0))", true),
        ("l = l", "(l = l)", false),
        ("NOT (l = l)", "(NOT (l = l))", false),
    ];
    let list = items.map(|(item, ..)| item).join(", ");
    let spark = items.map(|(_, spark, _)| spark);
    let plain = user_frame(&ctx, &catalogs, &format!("SELECT {list} FROM walls")).await;
    assert_eq!(field_names(&plain), spark);
    assert_eq!(marks(&plain), [true; 10]);
    let sql = format!("SELECT {list} FROM __repark_selx_1");
    let shown = planned_names(&ctx, &catalogs, &sql).await;
    let frame = execute(&ctx, &catalogs, &sql).await.unwrap();
    assert_eq!(marks(&frame), [false; 10]);
    let names = field_names(&frame);
    for (((item, spark, wall), shown), name) in items.iter().zip(&shown).zip(&names) {
        if *wall {
            assert_ne!(shown, spark, "{item}");
            assert_eq!(name, shown, "{item}");
        } else {
            assert_eq!(name, spark, "{item}");
        }
    }
}
