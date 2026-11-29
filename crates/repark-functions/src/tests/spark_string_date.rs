use std::sync::Arc;

use arrow::array::{Array, AsArray, DictionaryArray, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::ansi::with_spark_ansi_config;
use crate::registration::analyze_eagerly;
use crate::session_time_zone::with_session_time_zone;

const JAN_1: i32 = 19_723;
const JUN_15: i32 = 19_889;

fn spark_context(ansi: bool) -> SessionContext {
    let config = with_spark_ansi_config(with_session_time_zone(SessionConfig::new(), "UTC"), ansi);
    let ctx = crate::spark_type_planner::planned_context(config);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx
}

fn register_texts(ctx: &SessionContext, texts: &[Option<&str>]) {
    let ids = Int32Array::from_iter_values(0..i32::try_from(texts.len()).expect("row count"));
    let plain = StringArray::from(texts.to_vec());
    let dictionary: DictionaryArray<Int32Type> = texts.iter().copied().collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
        Field::new(
            "ds",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(ids), Arc::new(plain), Arc::new(dictionary)],
    )
    .expect("batch");
    ctx.register_batch("t", batch).expect("register t");
}

async fn dates(ctx: &SessionContext, sql: &str) -> Vec<Option<i32>> {
    let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
    let mut out = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_primitive::<arrow::datatypes::Date32Type>();
        out.extend((0..column.len()).map(|row| column.is_valid(row).then(|| column.value(row))));
    }
    out
}

async fn ints(ctx: &SessionContext, sql: &str) -> Vec<Option<i32>> {
    let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
    let column = batches[0].column(0).as_primitive::<Int32Type>();
    (0..column.len())
        .map(|row| column.is_valid(row).then(|| column.value(row)))
        .collect()
}

async fn refusal(ctx: &SessionContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Err(error) => error.to_string(),
        Ok(frame) => frame.collect().await.expect_err(sql).to_string(),
    }
}

#[tokio::test]
async fn an_offset_never_moves_the_date() {
    for ansi in [false, true] {
        let ctx = spark_context(ansi);
        register_texts(
            &ctx,
            &[
                Some("2024-01-01T03:04:05.123456+05:30"),
                Some("2024-01-01T23:30:00-08:00"),
            ],
        );
        assert_eq!(
            ints(&ctx, "SELECT year('2024-01-01T03:04:05.123456+05:30')").await,
            vec![Some(2024)]
        );
        assert_eq!(
            dates(&ctx, "SELECT CAST(s AS DATE) FROM t ORDER BY id").await,
            vec![Some(JAN_1), Some(JAN_1)]
        );
        assert_eq!(
            dates(&ctx, "SELECT to_date(s) FROM t ORDER BY id").await,
            vec![Some(JAN_1), Some(JAN_1)]
        );
        assert_eq!(
            dates(&ctx, "SELECT TRY_CAST(ds AS DATE) FROM t ORDER BY id").await,
            vec![Some(JAN_1), Some(JAN_1)]
        );
    }
}

#[tokio::test]
async fn short_padded_and_partial_texts_read_the_date() {
    for ansi in [false, true] {
        let ctx = spark_context(ansi);
        register_texts(
            &ctx,
            &[
                Some("  2024-06-15  "),
                Some("2024-6-5 2:3:4"),
                Some("2024"),
                Some("2024-02"),
                Some("10000-01-01"),
                Some("2024-06-15\t"),
                None,
            ],
        );
        assert_eq!(
            dates(&ctx, "SELECT CAST('2024-06-15 12:34' AS DATE)").await,
            vec![Some(JUN_15)]
        );
        let expected = vec![
            Some(JUN_15),
            Some(19_879),
            Some(JAN_1),
            Some(19_754),
            Some(2_932_897),
            Some(JUN_15),
            None,
        ];
        assert_eq!(
            dates(&ctx, "SELECT CAST(s AS DATE) FROM t ORDER BY id").await,
            expected
        );
        assert_eq!(
            dates(&ctx, "SELECT CAST(ds AS DATE) FROM t ORDER BY id").await,
            expected
        );
    }
}

#[tokio::test]
async fn a_lowercase_t_or_a_compact_date_has_no_date() {
    let ctx = spark_context(false);
    register_texts(&ctx, &[Some("2024-06-15t12:00:00"), Some("20240615")]);
    assert_eq!(
        dates(&ctx, "SELECT CAST(s AS DATE) FROM t ORDER BY id").await,
        vec![None, None]
    );
    assert_eq!(
        dates(&ctx, "SELECT TRY_CAST('20240615' AS DATE)").await,
        vec![None]
    );
    let ansi = spark_context(true);
    register_texts(&ansi, &[Some("2024-06-15t12:00:00")]);
    let message = refusal(&ansi, "SELECT CAST(s AS DATE) FROM t").await;
    assert!(message.contains("CAST_INVALID_INPUT"), "{message}");
}

#[tokio::test]
async fn invalid_text_is_null_without_ansi_and_cast_invalid_input_with_it() {
    let off = spark_context(false);
    register_texts(&off, &[Some("bad"), Some("2024-02-30"), Some("")]);
    assert_eq!(
        dates(&off, "SELECT CAST(s AS DATE) FROM t ORDER BY id").await,
        vec![None, None, None]
    );
    assert_eq!(
        dates(&off, "SELECT to_date(s) FROM t ORDER BY id").await,
        vec![None, None, None]
    );
    let on = spark_context(true);
    register_texts(&on, &[Some("bad")]);
    for sql in [
        "SELECT CAST(s AS DATE) FROM t",
        "SELECT to_date(s) FROM t",
        "SELECT year(s) FROM t",
        "SELECT CAST('bad' AS DATE)",
    ] {
        let message = refusal(&on, sql).await;
        assert!(message.contains("CAST_INVALID_INPUT"), "{sql}: {message}");
    }
    assert_eq!(
        dates(&on, "SELECT TRY_CAST(s AS DATE) FROM t").await,
        vec![None]
    );
}

#[tokio::test]
async fn a_string_to_date_column_is_nullable() {
    let ctx = spark_context(false);
    let sql = "SELECT CAST(s AS DATE) AS d FROM (VALUES ('2024-06-15')) AS v(s)";
    let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
    assert!(batches[0].schema().field(0).is_nullable());
}

#[tokio::test]
async fn a_valid_literal_folds_to_a_date_at_analysis() {
    let ctx = spark_context(false);
    ctx.sql("CREATE TABLE d_t AS SELECT * FROM (VALUES (DATE '2024-06-15')) AS v(d)")
        .await
        .expect("create")
        .collect()
        .await
        .expect("create");
    let sql = "SELECT d FROM d_t WHERE d = '2024-06-15 10:00'";
    let plan = ctx.state().create_logical_plan(sql).await.expect(sql);
    let analyzed = analyze_eagerly(&ctx.state(), plan).expect("analyze");
    let text = analyzed.display_indent().to_string();
    assert!(text.contains("Date32(\"2024-06-15\")"), "{text}");
    assert!(!text.contains("string_to_date"), "{text}");
    assert_eq!(dates(&ctx, sql).await, vec![Some(JUN_15)]);
    assert_eq!(
        dates(
            &ctx,
            "SELECT d FROM d_t WHERE d = '2024-06-15T03:04:05+05:30'"
        )
        .await,
        vec![Some(JUN_15)]
    );
}

#[tokio::test]
async fn widening_contexts_keep_the_arrow_cast_without_ansi() {
    let off = spark_context(false);
    for sql in [
        "SELECT CASE WHEN true THEN '2024-06-15 12:34' ELSE DATE '2024-01-01' END",
        "SELECT DATE '2024-06-15' IN ('2024-06-15 12:34')",
        "SELECT greatest(DATE '2024-01-01', '2024-06-15 12:34')",
        "SELECT DATE 'bad'",
    ] {
        let message = refusal(&off, sql).await;
        assert!(!message.is_empty(), "{sql}");
    }
    let on = spark_context(true);
    assert_eq!(
        dates(
            &on,
            "SELECT CASE WHEN true THEN '2024-06-15 12:34' ELSE DATE '2024-01-01' END"
        )
        .await,
        vec![Some(JUN_15)]
    );
    let message = refusal(
        &on,
        "SELECT greatest(DATE '2024-01-01', '2024-06-15 12:34')",
    )
    .await;
    assert!(!message.is_empty());
}

#[tokio::test]
async fn an_invalid_constant_refuses_with_ansi_even_without_rows() {
    let on = spark_context(true);
    let empty = "SELECT CAST(s AS DATE) FROM (SELECT 'x' AS s) AS src WHERE 1 = 0";
    let message = refusal(&on, empty).await;
    let schema_only = "SELECT CAST('bad' AS DATE) AS d";
    let plan = on
        .state()
        .create_logical_plan(schema_only)
        .await
        .expect(schema_only);
    analyze_eagerly(&on.state(), plan).expect(schema_only);
    assert!(message.contains("CAST_INVALID_INPUT"), "{message}");
    let dead = "SELECT CASE WHEN id < 0 THEN CAST('zzz' AS DATE) ELSE DATE '2024-01-01' END \
                FROM (VALUES (1)) AS v(id)";
    assert_eq!(dates(&on, dead).await, vec![Some(JAN_1)]);
    let off = spark_context(false);
    assert_eq!(dates(&off, empty).await, Vec::<Option<i32>>::new());
}

#[tokio::test]
async fn an_insert_values_row_keeps_the_arrow_cast() {
    let on = spark_context(true);
    let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
    let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).expect("table");
    on.register_table("ins", Arc::new(table))
        .expect("register ins");
    let message = refusal(&on, "INSERT INTO ins VALUES ('2024-06-15 12:34')").await;
    assert!(!message.contains("CAST_INVALID_INPUT"), "{message}");
    on.sql("INSERT INTO ins VALUES ('2024-06-15')")
        .await
        .expect("plain")
        .collect()
        .await
        .expect("plain");
    assert_eq!(dates(&on, "SELECT d FROM ins").await, vec![Some(JUN_15)]);
}

#[tokio::test]
async fn only_the_cast_inside_a_branch_waits_for_rows() {
    let on = spark_context(true);
    register_texts(&on, &[Some("2024-06-15")]);
    let twice = "SELECT CASE WHEN id > 5 THEN CAST('x' AS DATE) END, CAST('x' AS DATE) \
                 FROM t WHERE id < 0";
    let message = refusal(&on, twice).await;
    assert!(message.contains("CAST_INVALID_INPUT"), "{message}");
    let branch = "SELECT coalesce(CAST('x' AS DATE), CAST(s AS DATE)) FROM t WHERE id < 0";
    assert_eq!(dates(&on, branch).await, Vec::<Option<i32>>::new());
}

#[tokio::test]
async fn an_all_constant_conditional_refuses_where_it_reaches_the_invalid_text() {
    let on = spark_context(true);
    register_texts(&on, &[Some("2024-06-15")]);
    for reached in [
        "coalesce(CAST('x' AS DATE), DATE '2024-01-01')",
        "CASE WHEN 1 = 1 THEN CAST('x' AS DATE) END",
        "IF(true, CAST('x' AS DATE), DATE '2024-01-01')",
    ] {
        let sql = format!("SELECT {reached} FROM t WHERE id < 0");
        let message = refusal(&on, &sql).await;
        assert!(message.contains("CAST_INVALID_INPUT"), "{sql}: {message}");
    }
    for dead in [
        "CASE WHEN 1 = 0 THEN CAST('x' AS DATE) END",
        "IF(false, CAST('x' AS DATE), DATE '2024-01-01')",
        "coalesce(DATE '2024-01-01', CAST('x' AS DATE))",
    ] {
        let sql = format!("SELECT {dead} FROM t WHERE id < 0");
        assert_eq!(dates(&on, &sql).await, Vec::<Option<i32>>::new(), "{sql}");
    }
    let tested = "SELECT id FROM t WHERE coalesce(CAST('x' AS DATE), DATE '2024-01-01') IS NULL";
    let batches = on
        .sql(tested)
        .await
        .expect(tested)
        .collect()
        .await
        .expect(tested);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}
