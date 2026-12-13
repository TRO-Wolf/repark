use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::cast;

use datafusion::prelude::SessionConfig;
use repark_functions::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

use super::common::*;

fn seats(sql: &str) -> bool {
    seats_in(SparkTimestampType::Ltz, sql)
}

fn seats_in(timestamp_type: SparkTimestampType, sql: &str) -> bool {
    let config = with_spark_timestamp_type(SessionConfig::new(), timestamp_type);
    let state = SessionContext::new_with_config(config).state();
    let statement = Parser::parse_sql(&DatabricksDialect {}, sql)
        .unwrap()
        .remove(0);
    crate::insert_values_source::takes_seat(&statement, &state)
}

async fn keeps_planner(sql: &str) -> bool {
    let statement = Parser::parse_sql(&DatabricksDialect {}, sql)
        .unwrap()
        .remove(0);
    let Statement::Insert(insert) = &statement else {
        return true;
    };
    let source = insert.source.as_ref().unwrap().to_string();
    let plan = SessionContext::new()
        .state()
        .create_logical_plan(&source)
        .await;
    let typed = plan.is_ok_and(|plan| crate::insert_values_source::values_typed_alone(&plan));
    !(seats(sql) && typed)
}

async fn store(column: &str, statements: &[&str]) -> Result<Vec<String>, String> {
    store_with("TIMESTAMP_LTZ", column, statements).await
}

async fn store_with(
    timestamp_type: &str,
    column: &str,
    statements: &[&str],
) -> Result<Vec<String>, String> {
    let warehouse = TempDir::new().unwrap();
    let session = repark_core::ReparkSession::builder()
        .with_extension(Arc::new(crate::SparkExtension))
        .with_sql_dialect(Arc::new(crate::SparkDialect))
        .config("spark.sql.timestampType", timestamp_type)
        .config("spark.sql.session.timeZone", "America/New_York")
        .build()
        .unwrap();
    let path = warehouse.path().to_str().unwrap();
    session.register_memory_catalog("ice", path).await.unwrap();
    let setup = [
        "CREATE NAMESPACE IF NOT EXISTS ice.sales".to_string(),
        format!("CREATE TABLE ice.sales.vs (id INT, c {column}) USING iceberg"),
    ];
    for sql in setup {
        session.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    for statement in statements {
        let sql = statement.replace("{t}", "ice.sales.vs");
        let frame = session.sql(&sql).await.map_err(|e| e.to_string())?;
        frame.collect().await.map_err(|e| e.to_string())?;
    }
    let read = "SELECT id, c FROM ice.sales.vs ORDER BY id";
    let batches = session.sql(read).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = cast(batch.column(0), &DataType::Utf8).unwrap();
        let cells = cast(batch.column(1), &DataType::Utf8).unwrap();
        let (ids, cells) = (ids.as_string::<i32>(), cells.as_string::<i32>());
        for row in 0..batch.num_rows() {
            let cell = if cells.is_null(row) {
                "NULL"
            } else {
                cells.value(row)
            };
            rows.push(format!("{}:{cell}", ids.value(row)));
        }
    }
    Ok(rows)
}

#[test]
fn a_values_of_constants_takes_the_seat() {
    assert!(seats("INSERT INTO t VALUES (9, '2024-06-15')"));
    assert!(seats("INSERT INTO t (c, id) VALUES ('x', 9)"));
    assert!(seats(
        "INSERT INTO t SELECT id, c FROM VALUES (1.7, 9) AS v(c, id)"
    ));
    assert!(seats(
        "INSERT INTO t SELECT * FROM VALUES (9, CAST('7' AS BIGINT)) AS v(id, c)"
    ));
    assert!(seats(
        "INSERT INTO t VALUES (1, DATE '2024-06-15'), (2, NULL), (3, DATE '2024-06-16')"
    ));
    assert!(seats("INSERT INTO t VALUES (1, -2), (2, 3.5), (3, NULL)"));
    assert!(seats(
        "INSERT INTO t SELECT 9, x FROM s WHERE id IN (SELECT k FROM VALUES (1) AS v(k))"
    ));
    assert!(seats(
        "INSERT INTO t VALUES (1, __repark_timestamp_ntz__(1)), (2, __repark_timestamp_ntz__(2))"
    ));
}

#[tokio::test]
async fn g1_keeps_the_planner_for_a_non_constant_cell() {
    assert!(keeps_planner("INSERT INTO t VALUES (1, CASE WHEN true THEN '1' ELSE 2 END)").await);
    assert!(keeps_planner("INSERT INTO t VALUES (0, nvl(NULL, DATE '2024-01-01'))").await);
    assert!(keeps_planner("INSERT INTO t VALUES (1, coalesce('1', 2))").await);
    assert!(
        keeps_planner(
            "INSERT INTO t VALUES (1, CAST(named_struct('a', '5') AS STRUCT<a: BIGINT>))"
        )
        .await
    );
    assert!(!seats(
        "INSERT INTO t SELECT * FROM VALUES (1, map('a', 1)), (2, map('b', 2)) AS v(id, c)"
    ));
}

#[test]
fn g1_keeps_the_planner_for_rows_of_two_kinds() {
    assert!(!seats("INSERT INTO t VALUES (1, '1'), (2, 2)"));
    assert!(!seats(
        "INSERT INTO t VALUES (1, DATE '2024-06-15'), (2, '2024-06-16')"
    ));
    assert!(!seats(
        "INSERT INTO t VALUES (0, CAST('2024-06-01 12:00:00' AS TIMESTAMP_LTZ)), \
         (1, CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ))"
    ));
}

#[test]
fn g2_and_other_shapes_keep_the_planner() {
    assert!(!seats("INSERT INTO t VALUES (1, DEFAULT)"));
    assert!(!seats("INSERT OVERWRITE t VALUES (1, 'x')"));
    assert!(!seats("INSERT INTO t SELECT * FROM s"));
    assert!(!seats("SELECT * FROM VALUES (1, 'x')"));
}

#[tokio::test]
async fn a_swapped_values_stores_its_own_cell_types() {
    let rows = store(
        "DOUBLE",
        &["INSERT INTO {t} SELECT id, c FROM VALUES (1.7D, 9) AS v(c, id)"],
    );
    assert_eq!(rows.await.unwrap(), ["9:1.7"]);
    let rows = store(
        "DOUBLE",
        &["INSERT INTO {t} SELECT k, x * 2 FROM VALUES (1.7D, 9) AS v(x, k)"],
    );
    assert_eq!(rows.await.unwrap(), ["9:3.4"]);
}

#[tokio::test]
async fn a_values_string_is_refused_where_spark_refuses() {
    for (column, text) in [
        ("DATE", "'2024-06-15'"),
        ("INT", "'42'"),
        ("DECIMAL(10,2)", "'1.555'"),
    ] {
        let error = store(column, &[&format!("INSERT INTO {{t}} VALUES (9, {text})")]).await;
        let error = error.expect_err(column);
        assert!(
            error.contains("CANNOT_SAFELY_CAST") || error.contains("store-assign"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_narrowed_or_widened_values_plans_from_the_source() {
    let rows = store(
        "DOUBLE",
        &["INSERT INTO {t} SELECT id, c FROM VALUES (9, 1.5D, 1) AS v(id, c, z)"],
    );
    assert_eq!(rows.await.unwrap(), ["9:1.5"]);
    let rows = store(
        "DOUBLE",
        &["INSERT INTO {t} SELECT 9, s FROM VALUES (2.5D) AS v(s)"],
    );
    assert_eq!(rows.await.unwrap(), ["9:2.5"]);
}

#[tokio::test]
async fn g1_stores_a_text_beside_a_number_as_spark_does() {
    let rows = store(
        "INT",
        &["INSERT INTO {t} VALUES (201, CASE WHEN true THEN '1' ELSE 2 END)"],
    );
    assert_eq!(rows.await.unwrap(), ["201:1"]);
}

#[tokio::test]
async fn seat_c_refuses_text_into_a_double_column_where_spark_does() {
    let rows = store("DOUBLE", &["INSERT INTO {t} VALUES (9, '2.5')"]);
    assert!(rows.await.unwrap_err().contains("CANNOT_SAFELY_CAST"));
    let error = store(
        "DOUBLE",
        &["INSERT INTO {t} SELECT id, c FROM VALUES ('2.5', 9) AS v(c, id)"],
    );
    assert!(error.await.is_err());
}

#[tokio::test]
async fn g4_keeps_the_planner_for_a_text_arm_beside_a_number_arm() {
    let rows = store(
        "INT",
        &[
            "INSERT INTO {t} VALUES (1, 1)",
            "INSERT INTO {t} SELECT * FROM VALUES (9, '42') AS v(id, c) UNION ALL SELECT id, c FROM {t}",
        ],
    );
    assert_eq!(rows.await.unwrap(), ["1:1", "1:1", "9:42"]);
}

#[test]
fn g1_ntz_keys_on_the_sessions_timestamp_type() {
    for sql in [
        "INSERT INTO t VALUES (9, TIMESTAMP '2024-06-15 12:34:56')",
        "INSERT INTO t VALUES (9, NULL), (10, TIMESTAMP '2024-01-01 00:00:00')",
        "INSERT INTO t SELECT k, x FROM VALUES (CAST('2024-06-15' AS TIMESTAMP_NTZ), 9) AS v(x, k)",
        "INSERT INTO t VALUES (1, __repark_timestamp_ntz__(1))",
    ] {
        assert!(!seats_in(SparkTimestampType::Ntz, sql), "{sql}");
        assert!(seats_in(SparkTimestampType::Ltz, sql), "{sql}");
    }
    assert!(seats_in(
        SparkTimestampType::Ntz,
        "INSERT INTO t VALUES (9, DATE '2024-06-15')"
    ));
}

#[tokio::test]
async fn g1_ntz_keeps_the_planner_for_a_timestamp_constant() {
    let pair = "INSERT INTO {t} VALUES (9, NULL), (10, TIMESTAMP '2024-01-01 00:00:00')";
    for timestamp_type in ["TIMESTAMP_NTZ", "TIMESTAMP_LTZ"] {
        let rows = store_with(timestamp_type, "DATE", &[pair]).await;
        assert_eq!(
            rows.unwrap(),
            ["9:NULL", "10:2024-01-01"],
            "{timestamp_type}"
        );
    }
    let text = "INSERT INTO {t} VALUES (9, '2024-06-15')";
    let error = store_with("TIMESTAMP_NTZ", "DATE", &[text]).await;
    assert!(error.unwrap_err().contains("CANNOT_SAFELY_CAST"));
}

#[tokio::test]
async fn g1_keeps_the_planner_for_a_cast_of_a_timestamp() {
    for cell in [
        "CAST(TIMESTAMP '2024-06-15 12:34:56' AS STRING)",
        "CAST(TIMESTAMP_NTZ '2024-06-15 12:34:56' AS VARCHAR(30))",
    ] {
        assert!(
            !seats(&format!("INSERT INTO t VALUES (9, {cell})")),
            "{cell}"
        );
    }
    assert!(seats(
        "INSERT INTO t VALUES (9, CAST(DATE '2024-06-15' AS STRING))"
    ));
    assert!(seats(
        "INSERT INTO t VALUES (9, CAST(TIMESTAMP '2024-06-15 12:34:56' AS TIMESTAMP_NTZ))"
    ));
    let cast =
        "INSERT INTO {t} VALUES (9, NULL), (10, CAST(TIMESTAMP '2024-06-15 12:34:56' AS STRING))";
    let rows = store("STRING", &[cast]).await.unwrap();
    assert_eq!(rows, ["9:NULL", "10:2024-06-15 12:34:56"]);
}

#[tokio::test]
async fn g4_keeps_the_planner_for_union_arms_of_two_types() {
    let rows = store(
        "FLOAT",
        &[
            "INSERT INTO {t} SELECT id, c FROM {t} WHERE id = 1 UNION ALL SELECT k, x FROM VALUES (1e3, 9) AS v(x, k)",
        ],
    );
    assert_eq!(rows.await.unwrap(), ["9:1000.0"]);
    let error = store(
        "INT",
        &["INSERT INTO {t} VALUES (9, '5') UNION ALL VALUES (10, '6')"],
    );
    assert!(error.await.unwrap_err().contains("CANNOT_SAFELY_CAST"));
}

#[tokio::test]
async fn g3_keeps_the_planner_for_a_scalar_into_a_nested_column() {
    let scalar = "INSERT INTO {t} SELECT k, x FROM VALUES (1, 9) AS v(x, k)";
    assert!(store("ARRAY<INT>", &[scalar]).await.is_err());
    let nested = "INSERT INTO {t} SELECT k, x FROM VALUES (CAST(NULL AS ARRAY<INT>), 9) AS v(x, k)";
    assert_eq!(store("ARRAY<INT>", &[nested]).await.unwrap(), ["9:NULL"]);
}

#[test]
fn g5_keeps_the_planner_for_values_under_intersect_or_except() {
    for op in [
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
        "MINUS",
    ] {
        let left = format!("INSERT INTO t SELECT * FROM VALUES (1, '1') {op} SELECT id, n FROM s");
        let right = format!("INSERT INTO t SELECT id, n FROM s {op} VALUES (1, '1')");
        assert!(!seats(&left), "{op}");
        assert!(!seats(&right), "{op}");
    }
    assert!(seats(
        "INSERT INTO t SELECT * FROM VALUES (1, '1') UNION SELECT id, n FROM s"
    ));
}

#[tokio::test]
async fn g5_stores_an_intersect_of_a_text_values_as_spark_does() {
    let rows = store(
        "INT",
        &[
            "INSERT INTO {t} VALUES (1, 1)",
            "INSERT INTO {t} SELECT * FROM VALUES (1, '1') INTERSECT SELECT id, c FROM {t}",
        ],
    );
    assert_eq!(rows.await.unwrap(), ["1:1", "1:1"]);
}

#[tokio::test]
async fn g3_keeps_the_planner_for_nested_leaves_of_another_type() {
    let text = "INSERT INTO {t} SELECT k, array(x) FROM VALUES ('5', 9) AS v(x, k)";
    assert!(store("ARRAY<INT>", &[text]).await.is_err());
    let agree = "INSERT INTO {t} SELECT k, array(CAST(x AS INT)) FROM VALUES (5, 9) AS v(x, k)";
    assert_eq!(store("ARRAY<INT>", &[agree]).await.unwrap(), ["9:[5]"]);
}

#[test]
fn g5_follows_a_values_held_in_a_cte_or_a_subquery() {
    for sql in [
        "INSERT INTO t WITH q AS (SELECT * FROM VALUES (1, '1') AS v(a, b)) SELECT * FROM q INTERSECT SELECT id, n FROM s",
        "INSERT INTO t WITH q AS (VALUES (1, '1')) SELECT id, n FROM s EXCEPT ALL SELECT * FROM q",
        "INSERT INTO t WITH p AS (VALUES (1, '1')), q AS (SELECT * FROM p) SELECT * FROM q MINUS SELECT id, n FROM s",
        "INSERT INTO t SELECT * FROM (WITH q AS (VALUES (1, '1')) SELECT * FROM q) INTERSECT SELECT id, n FROM s",
        "INSERT INTO t WITH q AS (VALUES (1, '1') UNION ALL VALUES (2, '2')) SELECT * FROM q INTERSECT SELECT id, n FROM s",
    ] {
        assert!(!seats(sql), "{sql}");
    }
    assert!(seats(
        "INSERT INTO t WITH q AS (VALUES (1, '1')) SELECT * FROM q UNION ALL SELECT id, n FROM s"
    ));
}

#[tokio::test]
async fn g5_stores_a_cte_held_values_under_intersect_as_spark_does() {
    let rows = store(
        "INT",
        &[
            "INSERT INTO {t} VALUES (1, 1)",
            "INSERT INTO {t} WITH q AS (SELECT * FROM VALUES (1, '1') AS v(a, b)) SELECT * FROM q INTERSECT SELECT id, c FROM {t}",
        ],
    );
    assert_eq!(rows.await.unwrap(), ["1:1", "1:1"]);
}

#[tokio::test]
async fn g4_looks_through_a_null_first_nested_union_to_every_arm() {
    let differ =
        "INSERT INTO {t} VALUES (9, NULL) UNION ALL VALUES (10, '1') UNION ALL VALUES (11, 2)";
    let rows = store("INT", &[differ]).await.unwrap();
    assert_eq!(rows, ["9:NULL", "10:1", "11:2"]);
    let select = "INSERT INTO {t} SELECT 9, NULL UNION ALL SELECT * FROM VALUES (10, '1') UNION ALL SELECT 11, 2";
    let rows = store("INT", &[select]).await.unwrap();
    assert_eq!(rows, ["9:NULL", "10:1", "11:2"]);
    let agree =
        "INSERT INTO {t} VALUES (9, NULL) UNION ALL VALUES (10, '1') UNION ALL VALUES (11, '2')";
    let error = store("INT", &[agree]).await.unwrap_err();
    assert!(error.contains("CANNOT_SAFELY_CAST"), "{error}");
}

#[tokio::test]
async fn the_narrowing_seats_a_cell_its_own_values_type() {
    for cell in [
        "concat('42', '')",
        "trim('42')",
        "upper('abc')",
        "CAST(concat('42', '') AS INT)",
        "CASE WHEN 1 = 1 THEN 42 ELSE NULL END",
        "abs(-42)",
    ] {
        let sql = format!("INSERT INTO t SELECT id, c FROM VALUES ({cell}, 9) AS v(c, id)");
        assert!(!keeps_planner(&sql).await, "{cell}");
    }
}

#[test]
fn the_narrowing_keeps_the_planner_for_a_cell_named_by_a_date_or_a_time() {
    for cell in [
        "coalesce(DATE '2024-06-15', NULL)",
        "CAST(concat('2024-06-15', '') AS DATE)",
        "greatest(DATE '2024-06-15', DATE '2024-01-01')",
        "last_day(DATE '2024-06-15')",
        "current_date()",
        "now()",
        "today()",
    ] {
        let sql = format!("INSERT INTO t SELECT id, c FROM VALUES ({cell}, 9) AS v(c, id)");
        assert!(!seats(&sql), "{cell}");
    }
    assert!(seats(
        "INSERT INTO t SELECT id, c FROM VALUES (DATE '2024-06-15', 9) AS v(c, id)"
    ));
}

#[tokio::test]
async fn the_narrowing_keeps_the_planner_for_a_coerced_cell_or_a_nullif() {
    for cell in [
        "nullif(42, NULL)",
        "nullif('42', 42)",
        "CASE WHEN 1 = 1 THEN '42' ELSE NULL END",
        "to_timestamp('2024-06-15 12:34:56')",
        "substring('abc', 1)",
        "named_struct('a', 1)",
        "CAST(named_struct('a', '5', 'b', 'y') AS STRUCT<a: BIGINT, b: STRING>)",
    ] {
        let sql = format!("INSERT INTO t VALUES (9, {cell})");
        assert!(keeps_planner(&sql).await, "{cell}");
    }
    assert!(!seats(
        "INSERT INTO t VALUES (9, concat('42', '')), (10, 42)"
    ));
    assert!(!seats_in(
        SparkTimestampType::Ntz,
        "INSERT INTO t VALUES (9, coalesce(DATE '2024-06-15', NULL))"
    ));
}

#[tokio::test]
async fn the_narrowing_refuses_a_text_function_into_an_int_column_as_spark_does() {
    let error = store("INT", &["INSERT INTO {t} VALUES (9, concat('42', ''))"]).await;
    assert!(error.unwrap_err().contains("CANNOT_SAFELY_CAST"));
    let swapped =
        "INSERT INTO {t} SELECT id, c FROM VALUES (CAST(concat('42', '') AS INT), 9) AS v(c, id)";
    assert_eq!(store("INT", &[swapped]).await.unwrap(), ["9:42"]);
    let kept = store("INT", &["INSERT INTO {t} VALUES (9, nullif(42, NULL))"]).await;
    assert_eq!(kept.unwrap(), ["9:42"]);
}

#[tokio::test]
async fn seat_c_refuses_a_modelled_text_on_every_values_door() {
    for column in ["DOUBLE", "FLOAT"] {
        for statement in [
            "INSERT INTO {t} SELECT * FROM VALUES (9, 'abc') AS v(id, c)",
            "INSERT INTO {t} (c, id) VALUES ('NaN', 9)",
            "INSERT INTO {t} VALUES (9, '1.5') UNION ALL VALUES (10, '2.5')",
            "INSERT INTO {t} VALUES (9, '1.5'), (10, NULL)",
            "INSERT INTO {t} VALUES (9, CAST(NULL AS STRING))",
            "INSERT INTO {t} VALUES (9, concat('1.5', ''))",
            "INSERT INTO {t} WITH q AS (SELECT * FROM VALUES (9, '') AS v(id, c)) SELECT * FROM q",
        ] {
            let error = store(column, &[statement]).await.unwrap_err();
            assert!(
                error.contains("CANNOT_SAFELY_CAST"),
                "{column} {statement}: {error}"
            );
        }
    }
}

#[tokio::test]
async fn seat_c_keeps_storing_what_spark_stores() {
    for (statement, want) in [
        (
            "INSERT INTO {t} VALUES (9, CASE WHEN true THEN '1.5' ELSE 2.5D END)",
            vec!["9:1.5"],
        ),
        (
            "INSERT INTO {t} VALUES (9, nvl('1.5', 1.0D))",
            vec!["9:1.5"],
        ),
        (
            "INSERT INTO {t} VALUES (9, CAST('1.5' AS DOUBLE))",
            vec!["9:1.5"],
        ),
        ("INSERT INTO {t} VALUES (9, 1.5D)", vec!["9:1.5"]),
        (
            "INSERT INTO {t} SELECT * FROM VALUES (9, '1.5') AS v(id, c) \
             UNION ALL SELECT * FROM VALUES (10, 2.5D) AS w(id, c)",
            vec!["9:1.5", "10:2.5"],
        ),
    ] {
        assert_eq!(
            store("DOUBLE", &[statement]).await.unwrap(),
            want,
            "{statement}"
        );
    }
    let text = "INSERT INTO {t} SELECT id, c FROM VALUES ('1.5', 9) AS v(c, id)";
    assert_eq!(store("STRING", &[text]).await.unwrap(), ["9:1.5"]);
}

#[tokio::test]
async fn seat_c_keeps_mains_place_for_a_shape_its_walker_does_not_model() {
    let group = "INSERT INTO {t} SELECT k, max(x) FROM VALUES ('2.5', 9) AS v(x, k) GROUP BY k";
    assert!(store("DOUBLE", &[group]).await.is_err());
    let union = "INSERT INTO {t} SELECT * FROM VALUES (9, '1.5') AS v(id, c) UNION ALL SELECT id, c FROM {t}";
    assert_eq!(store("DOUBLE", &[union]).await.unwrap(), ["9:1.5"]);
}

#[tokio::test]
async fn the_narrowing_keeps_the_planner_for_a_cast_to_a_nested_type() {
    let cast = "CAST(named_struct('a', '5', 'b', 'y') AS STRUCT<a: BIGINT, b: STRING>)";
    assert!(keeps_planner(&format!("INSERT INTO t VALUES (1, {cast})")).await);
    assert!(!keeps_planner("INSERT INTO t VALUES (1, CAST(NULL AS ARRAY<INT>))").await);
}
