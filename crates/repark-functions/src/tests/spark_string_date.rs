use std::sync::Arc;

use arrow::array::{Array, AsArray, DictionaryArray, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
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
async fn a_valid_literal_folds_to_a_date_before_the_scan() {
    let ctx = spark_context(false);
    ctx.sql("CREATE TABLE d_t AS SELECT * FROM (VALUES (DATE '2024-06-15')) AS v(d)")
        .await
        .expect("create")
        .collect()
        .await
        .expect("create");
    let sql = "SELECT d FROM d_t WHERE d = '2024-06-15 10:00'";
    let frame = ctx.sql(sql).await.expect(sql);
    let text = frame
        .into_optimized_plan()
        .expect(sql)
        .display_indent()
        .to_string();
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
async fn a_literal_takes_the_kernel_only_where_arrow_reads_another_day() {
    for ansi in [false, true] {
        let ctx = spark_context(ansi);
        for (text, rewritten) in [
            ("2024-06-15 12:34", true),
            ("2024-06-15", false),
            ("x", false),
        ] {
            let sql = format!("SELECT CAST('{text}' AS DATE)");
            let plan = ctx.state().create_logical_plan(&sql).await.expect(&sql);
            let analyzed = analyze_eagerly(&ctx.state(), plan).expect(&sql);
            let shown = analyzed.display_indent().to_string();
            assert_eq!(
                shown.contains("__repark_string_to_date__"),
                rewritten,
                "{shown}"
            );
        }
    }
    let on = spark_context(true);
    for (text, day) in [("20240615", JUN_15), ("2024-06-15 12:34", JUN_15)] {
        let sql = format!("SELECT CAST('{text}' AS DATE)");
        assert_eq!(dates(&on, &sql).await, vec![Some(day)], "{sql}");
    }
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
async fn an_invalid_constant_keeps_the_arrow_refusal_in_every_position() {
    let on = spark_context(true);
    register_texts(&on, &[Some("2024-06-15")]);
    for sql in [
        "SELECT CAST('bad' AS DATE)",
        "SELECT CASE WHEN id < 0 THEN CAST('zzz' AS DATE) ELSE DATE '2024-01-01' END FROM t",
        "SELECT CASE WHEN id > 5 THEN CAST('x' AS DATE) END, CAST('x' AS DATE) FROM t WHERE id < 0",
        "SELECT coalesce(CAST('x' AS DATE), CAST(s AS DATE)) FROM t WHERE id < 0",
        "SELECT CASE WHEN 1 = 0 THEN CAST('x' AS DATE) END FROM t WHERE id < 0",
        "SELECT IF(true, CAST('x' AS DATE), DATE '2024-01-01') FROM t WHERE id < 0",
    ] {
        let message = refusal(&on, sql).await;
        assert!(message.contains("Cast error"), "{sql}: {message}");
    }
    let schema_only = "SELECT CAST('bad' AS DATE) AS d";
    let plan = on
        .state()
        .create_logical_plan(schema_only)
        .await
        .expect(schema_only);
    analyze_eagerly(&on.state(), plan).expect(schema_only);
}

#[tokio::test]
async fn a_column_bound_to_an_invalid_literal_refuses_at_simplify() {
    let bound = "SELECT id FROM (SELECT 'x' AS s, id FROM t WHERE id < 0) AS src \
                 WHERE CAST(s AS DATE) IS NULL";
    let on = spark_context(true);
    register_texts(&on, &[Some("2024-06-15")]);
    let message = refusal(&on, bound).await;
    assert!(message.contains("CAST_INVALID_INPUT"), "{message}");
    let off = spark_context(false);
    register_texts(&off, &[Some("2024-06-15")]);
    let batches = off
        .sql(bound)
        .await
        .expect(bound)
        .collect()
        .await
        .expect(bound);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[tokio::test]
async fn to_date_of_an_invalid_literal_keeps_the_arrow_value_with_ansi() {
    let on = spark_context(true);
    for (sql, day) in [
        ("SELECT to_date('x')", None),
        ("SELECT to_date('20240615')", Some(JUN_15)),
        ("SELECT to_date('2024-06-15 12:34')", Some(JUN_15)),
    ] {
        assert_eq!(dates(&on, sql).await, vec![day], "{sql}");
    }
}

#[tokio::test]
async fn only_the_non_try_call_names_its_operand_to_the_overwrite_guard() {
    let ctx = spark_context(true);
    register_texts(&ctx, &[Some("2024-06-15")]);
    let sql = "SELECT CAST(s AS DATE) AS a, TRY_CAST(s AS DATE) AS b FROM t";
    let plan = ctx.state().create_logical_plan(sql).await.expect(sql);
    let analyzed = analyze_eagerly(&ctx.state(), plan).expect(sql);
    let mut found = Vec::new();
    for expr in analyzed.expressions() {
        expr.apply(|node| {
            let parts = crate::cast_map::string_date_cast_parts(node);
            found.extend(parts.map(|(operand, target)| (operand.to_string(), target)));
            Ok(TreeNodeRecursion::Continue)
        })
        .expect(sql);
    }
    assert_eq!(found, vec![("t.s".to_owned(), DataType::Date32)]);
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
async fn a_values_list_anywhere_under_an_insert_keeps_the_arrow_cast() {
    let on = spark_context(true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("d", DataType::Date32, true),
    ]));
    let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).expect("table");
    on.register_table("pair", Arc::new(table))
        .expect("register pair");
    for sql in [
        "INSERT INTO pair SELECT v.id, v.d FROM (VALUES (9, '2024-06-15 12:34')) AS v(id, d) \
         JOIN pair AS o ON o.id = v.id",
        "INSERT INTO pair SELECT id, d FROM pair \
         WHERE d IN (SELECT x FROM (VALUES (0, '2024-06-15 12:34')) AS v(k, x))",
        "INSERT INTO pair SELECT 9, (SELECT max(x) FROM (VALUES (0, '2024-06-15 12:34')) AS v(k, x))",
    ] {
        let outcome = match on.sql(sql).await {
            Ok(frame) => frame.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        let message = outcome.expect_err(sql).to_string();
        assert!(message.contains("Cast error"), "{sql}: {message}");
    }
    let plain = "INSERT INTO pair SELECT v.id, v.d FROM (VALUES (9, '2024-06-15')) AS v(id, d) \
                 WHERE v.id IN (SELECT k FROM (VALUES (9, '2024-06-15')) AS w(k, x))";
    on.sql(plain)
        .await
        .expect(plain)
        .collect()
        .await
        .expect(plain);
    assert_eq!(dates(&on, "SELECT d FROM pair").await, vec![Some(JUN_15)]);
}

#[tokio::test]
async fn a_string_subquery_keeps_the_arrow_cast_where_spark_widens_or_refuses() {
    let seed = "SELECT CAST(v.id AS INT) FROM (VALUES (1, DATE '2024-06-14'), \
                (2, DATE '2024-06-15'), (3, DATE '2024-06-16')) AS v(id, d) WHERE ";
    for (ansi, matched, unmatched) in [(false, [3], [1, 2]), (true, [2], [1, 3])] {
        let ctx = spark_context(ansi);
        register_texts(&ctx, &[Some("2024-06-15T23:00:00-08:00")]);
        for (predicate, expected) in [
            ("v.d IN (SELECT s FROM t)", matched.to_vec()),
            (
                "v.d NOT IN (SELECT s FROM t) ORDER BY 1",
                unmatched.to_vec(),
            ),
            ("v.d = ANY (SELECT s FROM t)", vec![3]),
            (
                "least(v.d, (SELECT max(s) FROM t)) = v.d ORDER BY 1",
                vec![1, 2, 3],
            ),
            (
                "greatest(v.d, (SELECT max(s) FROM t)) = v.d ORDER BY 1",
                vec![3],
            ),
        ] {
            let sql = format!("{seed}{predicate}");
            let found = ints(&ctx, &sql).await;
            let expected: Vec<Option<i32>> = expected.into_iter().map(Some).collect();
            assert_eq!(found, expected, "ansi {ansi}: {sql}");
        }
    }
}

#[tokio::test]
async fn a_year_past_chrono_from_to_date_is_null_in_both_modes() {
    for ansi in [false, true] {
        let ctx = spark_context(ansi);
        register_texts(&ctx, &[Some("+1000000-01-01"), Some("262143-12-31")]);
        for sql in [
            "SELECT to_date('+1000000-01-01')",
            "SELECT to_date('-262144-01-01')",
            "SELECT to_date(s) FROM t",
        ] {
            let found = dates(&ctx, sql).await;
            assert!(found.iter().all(Option::is_none), "{sql}: {found:?}");
        }
    }
    let on = spark_context(true);
    let literal = "SELECT to_date('+1000000-01-01') AS d";
    let plan = on
        .state()
        .create_logical_plan(literal)
        .await
        .expect(literal);
    let analyzed = analyze_eagerly(&on.state(), plan).expect(literal);
    let text = analyzed.display_indent().to_string();
    assert!(!text.contains("+1000000"), "{text}");
}
