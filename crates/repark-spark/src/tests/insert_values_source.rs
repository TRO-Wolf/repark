use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::cast;

use super::super::*;
use super::common::*;

fn seats(sql: &str) -> bool {
    let statement = Parser::parse_sql(&DatabricksDialect {}, sql)
        .unwrap()
        .remove(0);
    crate::insert_values_source::takes_seat(&statement)
}

async fn store(column: &str, statements: &[&str]) -> Result<Vec<String>, String> {
    let warehouse = TempDir::new().unwrap();
    let session = super::call_orphan_cotenancy::memory_session(&warehouse, &["ice"]).await;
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

#[test]
fn g1_keeps_the_planner_for_a_non_constant_cell() {
    assert!(!seats(
        "INSERT INTO t VALUES (1, CASE WHEN true THEN '1' ELSE 2 END)"
    ));
    assert!(!seats(
        "INSERT INTO t VALUES (0, nvl(NULL, DATE '2024-01-01'))"
    ));
    assert!(!seats("INSERT INTO t VALUES (1, coalesce('1', 2))"));
    assert!(!seats(
        "INSERT INTO t VALUES (1, CAST(named_struct('a', '5') AS STRUCT<a: BIGINT>))"
    ));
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
async fn g3_keeps_mains_answer_for_text_into_a_double_column() {
    let rows = store("DOUBLE", &["INSERT INTO {t} VALUES (9, '2.5')"]);
    assert_eq!(rows.await.unwrap(), ["9:2.5"]);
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
