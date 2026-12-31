use std::sync::Arc;

use arrow::array::{Array, Float32Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;

fn cell(value: &ScalarValue) -> String {
    match value {
        value if value.is_null() => "NULL".to_string(),
        ScalarValue::Float64(Some(v)) => format!("{v:?}"),
        ScalarValue::Float32(Some(v)) => format!("{v:?}"),
        ScalarValue::List(list) => {
            let items = list.value(0);
            let rendered: Vec<String> = (0..items.len())
                .map(|index| cell(&ScalarValue::try_from_array(&items, index).expect("item")))
                .collect();
            format!("[{}]", rendered.join(", "))
        }
        other => other.to_string(),
    }
}

fn render(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| cell(&ScalarValue::try_from_array(column, row).expect("cell")))
                .collect();
            rows.push(cells.join(" | "));
        }
    }
    rows
}

async fn answer(sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let frame = ctx.sql(sql).await.expect("plan");
    render(&frame.collect().await.expect("execute"))
}

fn sorted_items(row: &str) -> Vec<String> {
    let inner = row.trim_start_matches('[').trim_end_matches(']');
    let mut items: Vec<String> = inner
        .split(", ")
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect();
    items.sort();
    items
}

const DOUBLES: &str = "(VALUES (1, CAST('-0.0' AS DOUBLE)), (2, CAST('0.0' AS DOUBLE)), \
    (3, CAST('2.0' AS DOUBLE)), (4, CAST('NaN' AS DOUBLE)), (5, CAST('NaN' AS DOUBLE)), \
    (6, CAST(NULL AS DOUBLE))) AS t(i, x)";

#[tokio::test]
async fn collect_set_merges_signed_zeros_and_keeps_every_nan() {
    let spark = vec!["-0.0", "2.0", "NaN", "NaN"];
    for sql in [
        format!("SELECT collect_set(x) FROM {DOUBLES}"),
        format!("SELECT collect_set(DISTINCT x) FROM {DOUBLES}"),
        format!("SELECT collect_set(CAST(x AS FLOAT)) FROM {DOUBLES}"),
    ] {
        let rows = answer(&sql).await;
        assert_eq!(rows.len(), 1, "{sql}");
        assert_eq!(sorted_items(&rows[0]), spark, "{sql}");
    }
    let zero_first = answer(
        "SELECT collect_set(x) FROM (VALUES (1, CAST('0.0' AS DOUBLE)), \
         (2, CAST('-0.0' AS DOUBLE))) AS t(i, x)",
    )
    .await;
    assert_eq!(zero_first, vec!["[0.0]"]);
    let empty = answer(&format!("SELECT collect_set(x) FROM {DOUBLES} WHERE i > 9")).await;
    assert_eq!(empty, vec!["[]"]);
    let grouped = answer(
        "SELECT g, collect_set(x) FROM (VALUES (1, CAST('-0.0' AS DOUBLE)), \
         (1, CAST('0.0' AS DOUBLE)), (2, CAST(NULL AS DOUBLE))) AS t(g, x) GROUP BY g ORDER BY g",
    )
    .await;
    assert_eq!(grouped, vec!["1 | [-0.0]", "2 | []"]);
}

#[tokio::test]
async fn array_agg_is_spark_collect_list() {
    let plain = answer(&format!(
        "SELECT array_agg(x), collect_list(x) FROM {DOUBLES}"
    ))
    .await;
    assert_eq!(
        plain,
        vec!["[-0.0, 0.0, 2.0, NaN, NaN] | [-0.0, 0.0, 2.0, NaN, NaN]"]
    );
    let empty = answer(&format!(
        "SELECT array_agg(x), collect_list(x) FROM {DOUBLES} WHERE i > 9"
    ))
    .await;
    assert_eq!(empty, vec!["[] | []"]);
    let distinct =
        answer("SELECT array_agg(DISTINCT v) FROM (VALUES (1), (NULL), (1), (2)) AS t(v)").await;
    assert_eq!(sorted_items(&distinct[0]), vec!["1", "2"]);
    let grouped = answer(
        "SELECT g, array_agg(v) FROM (VALUES (1, 4), (1, NULL), (2, NULL)) AS t(g, v) \
         GROUP BY g ORDER BY g",
    )
    .await;
    assert_eq!(grouped, vec!["1 | [4]", "2 | []"]);
}

#[tokio::test]
async fn min_max_keep_the_first_of_equal_floats() {
    let zeros = |first: &str, second: &str| {
        format!(
            "(VALUES (1, CAST('{first}' AS DOUBLE)), (2, CAST('{second}' AS DOUBLE))) AS t(i, x)"
        )
    };
    assert_eq!(
        answer(&format!(
            "SELECT min(x), max(x) FROM {}",
            zeros("0.0", "-0.0")
        ))
        .await,
        vec!["0.0 | 0.0"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT min(x), max(x) FROM {}",
            zeros("-0.0", "0.0")
        ))
        .await,
        vec!["-0.0 | -0.0"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT min(DISTINCT x), max(DISTINCT x) FROM {}",
            zeros("-0.0", "0.0")
        ))
        .await,
        vec!["-0.0 | -0.0"]
    );
    assert_eq!(
        answer(&format!("SELECT min(x), max(x) FROM {DOUBLES}")).await,
        vec!["-0.0 | NaN"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT min(CAST(x AS FLOAT)), max(CAST(x AS FLOAT)) FROM {DOUBLES}"
        ))
        .await,
        vec!["-0.0 | NaN"]
    );
    assert_eq!(
        answer(
            "SELECT g, min(x), max(x) FROM (VALUES (1, CAST('-0.0' AS DOUBLE)), \
             (1, CAST('0.0' AS DOUBLE)), (2, CAST('NaN' AS DOUBLE)), (2, CAST('1.0' AS DOUBLE)), \
             (3, CAST(NULL AS DOUBLE))) AS t(g, x) GROUP BY g ORDER BY g"
        )
        .await,
        vec!["1 | -0.0 | -0.0", "2 | 1.0 | NaN", "3 | NULL | NULL"]
    );
}

#[tokio::test]
async fn min_max_frames_answer_null_when_empty_and_keep_the_first_tie() {
    let frame = "OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
    assert_eq!(
        answer(&format!(
            "SELECT i, min(v) {frame}, max(v) {frame} FROM (VALUES (1, 5), (2, NULL), \
             (3, NULL), (4, 3)) AS t(i, v) ORDER BY i"
        ))
        .await,
        vec!["1 | 5 | 5", "2 | 5 | 5", "3 | NULL | NULL", "4 | 3 | 3"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT i, min(v) {frame} FROM (VALUES (1, 5.0), (2, NULL), (3, NULL), (4, 3.0)) \
             AS t(i, v) ORDER BY i"
        ))
        .await,
        vec!["1 | 5.0", "2 | 5.0", "3 | NULL", "4 | 3.0"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT i, min(x) {frame}, max(x) {frame} FROM (VALUES (1, CAST('0.0' AS DOUBLE)), \
             (2, CAST('-0.0' AS DOUBLE)), (3, CAST('5.0' AS DOUBLE)), (4, CAST('NaN' AS DOUBLE)), \
             (5, CAST('-0.0' AS DOUBLE))) AS t(i, x) ORDER BY i"
        ))
        .await,
        vec![
            "1 | 0.0 | 0.0",
            "2 | 0.0 | 0.0",
            "3 | -0.0 | 5.0",
            "4 | 5.0 | NaN",
            "5 | -0.0 | NaN"
        ]
    );
    assert_eq!(
        answer(
            "SELECT i, min(x) OVER (ORDER BY i), max(x) OVER (ORDER BY i) FROM (VALUES \
             (1, CAST('0.0' AS DOUBLE)), (2, CAST('-0.0' AS DOUBLE)), (3, CAST('NaN' AS DOUBLE))) \
             AS t(i, x) ORDER BY i"
        )
        .await,
        vec!["1 | 0.0 | 0.0", "2 | 0.0 | 0.0", "3 | 0.0 | NaN"]
    );
}

#[tokio::test]
async fn corr_and_regr_r2_follow_spark_moments() {
    assert_eq!(
        answer(
            "SELECT corr(a, b), regr_r2(b, a) FROM (VALUES (1, 1, 2), (2, NULL, 3), (3, 3, 6), \
             (4, 4, 8), (5, 5, NULL), (6, 6, 12)) AS t(i, a, b)"
        )
        .await,
        vec!["1.0 | 1.0"]
    );
    let pairs = "(VALUES (1.0, 2.0), (CAST('NaN' AS DOUBLE), 3.0), (3.0, 5.0)) AS t(x, y)";
    assert_eq!(
        answer(&format!("SELECT corr(x, y), regr_r2(y, x) FROM {pairs}")).await,
        vec!["NaN | NaN"]
    );
    let one = "(VALUES (1.0, 2.0)) AS t(x, y)";
    assert_eq!(
        answer(&format!("SELECT corr(x, y), regr_r2(x, y) FROM {one}")).await,
        vec!["NULL | NULL"]
    );
    assert_eq!(
        answer(&format!(
            "SELECT corr(x, y), regr_r2(x, y) FROM {one} WHERE x > 5"
        ))
        .await,
        vec!["NULL | NULL"]
    );
    assert_eq!(
        ansi_answer(
            "SELECT corr(x, y) FROM (VALUES (1.0, 2.0), (1.0, 3.0)) AS t(x, y)",
            false
        )
        .await,
        Ok(vec!["NULL".to_string()])
    );
    assert_eq!(
        answer("SELECT regr_r2(y, x) FROM (VALUES (1, 7), (2, 7), (3, 7)) AS t(x, y)").await,
        vec!["1.0"]
    );
    assert_eq!(
        answer("SELECT regr_r2(y, x) FROM (VALUES (7, 1), (7, 2), (7, 3)) AS t(x, y)").await,
        vec!["NULL"]
    );
    assert_eq!(
        answer(
            "SELECT regr_r2(y, x) FROM (VALUES (CAST(1.5 AS DECIMAL(3,2)), CAST(2.25 AS \
             DECIMAL(3,2))), (2.5, 3.0), (4.0, 7.5)) AS t(x, y)"
        )
        .await,
        vec!["0.9256425948592412"]
    );
    assert_eq!(
        answer(
            "SELECT corr(a1, b1), corr(a2, b2), corr(a3, b) FROM (SELECT CAST(a AS TINYINT) AS a1, \
             CAST(b AS SMALLINT) AS b1, CAST(a AS BIGINT) AS a2, CAST(b AS FLOAT) AS b2, \
             CAST(a AS DECIMAL(10,2)) AS a3, b FROM (VALUES (1, 2), (3, 7), (4, 8), (6, 13)) \
             AS t(a, b))"
        )
        .await,
        vec!["0.994309153919809 | 0.994309153919809 | 0.994309153919809"]
    );
}

#[tokio::test]
async fn corr_and_regr_r2_window_frames_recompute_each_frame() {
    assert_eq!(
        answer(
            "SELECT i, corr(x, y) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
             regr_r2(y, x) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM \
             (VALUES (1, 1.0, 2.0), (2, 2.0, 1.0), (3, NULL, 4.0), (4, 4.0, 3.0), (5, 5.0, 9.0), \
             (6, 0.1, 0.7)) AS t(i, x, y) ORDER BY i"
        )
        .await,
        vec![
            "1 | -1.0 | NULL",
            "2 | -1.0 | 1.0",
            "3 | 1.0 | 1.0",
            "4 | 1.0 | 1.0",
            "5 | 0.8358237436007504 | 1.0",
            "6 | 1.0 | 0.698601330366773"
        ]
    );
    assert_eq!(
        answer(
            "SELECT i, corr(x, y) OVER (ORDER BY i) FROM (VALUES (1, 1.0, 2.0), (2, 2.0, 1.0), \
             (3, 0.3, 4.0), (4, 4.0, 3.1)) AS t(i, x, y) ORDER BY i"
        )
        .await,
        vec![
            "1 | NULL",
            "2 | -1.0",
            "3 | -0.9577677079477444",
            "4 | -0.13217198839200583"
        ]
    );
}

const GROUPS: &str = "(VALUES (1, CAST('0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)), \
    (1, CAST('-0.0' AS DOUBLE), CAST(2.0 AS DOUBLE)), (1, CAST('NaN' AS DOUBLE), CAST(4.0 AS DOUBLE)), \
    (2, CAST(NULL AS DOUBLE), CAST(1.0 AS DOUBLE)), (2, CAST(NULL AS DOUBLE), CAST(2.0 AS DOUBLE)), \
    (3, CAST('-0.0' AS DOUBLE), CAST(5.0 AS DOUBLE)), (3, CAST('0.0' AS DOUBLE), CAST(6.0 AS DOUBLE)), \
    (3, CAST(4.0 AS DOUBLE), CAST(8.0 AS DOUBLE))) AS t(g, x, y)";

const MEASURES: &str = "min(x) AS a, max(x) AS b, min(z) AS c, \
    max(z) AS d, corr(x, y) AS e, regr_r2(y, x) AS f, collect_list(x) AS h, \
    array_agg(x) AS k";

#[tokio::test]
async fn grouped_kernels_answer_what_each_group_answers_alone() {
    let floated = format!("(SELECT g, x, y, CAST(x AS FLOAT) AS z FROM {GROUPS})");
    let grouped = answer(&format!(
        "SELECT g, {MEASURES} FROM {floated} GROUP BY g ORDER BY g"
    ))
    .await;
    let mut alone = Vec::new();
    for group in 1..=3 {
        alone.extend(
            answer(&format!(
                "SELECT {group}, {MEASURES} FROM {floated} WHERE g = {group}"
            ))
            .await,
        );
    }
    assert_eq!(grouped, alone);
    assert!(
        grouped[0].starts_with("1 | 0.0 | NaN | 0.0 | NaN | NaN"),
        "{}",
        grouped[0]
    );
    assert_eq!(
        grouped[1],
        "2 | NULL | NULL | NULL | NULL | NULL | NULL | [] | []"
    );
    assert!(
        grouped[2].starts_with("3 | -0.0 | 4.0 | -0.0 | 4.0"),
        "{}",
        grouped[2]
    );
}

#[tokio::test]
async fn an_empty_window_frame_collects_an_empty_list() {
    let frame = "OVER (ORDER BY i ROWS BETWEEN 5 PRECEDING AND 4 PRECEDING)";
    let rows = answer(&format!(
        "SELECT i, collect_list(x) {frame} AS l, array_agg(x) {frame} AS a \
         FROM (VALUES (1, CAST(1.0 AS DOUBLE)), (2, CAST(2.0 AS DOUBLE)), (3, CAST(3.0 AS DOUBLE)), \
         (4, CAST(4.0 AS DOUBLE)), (5, CAST(5.0 AS DOUBLE)), (6, CAST(6.0 AS DOUBLE))) AS t(i, x) \
         ORDER BY i"
    ))
    .await;
    assert_eq!(
        rows,
        vec![
            "1 | [] | []",
            "2 | [] | []",
            "3 | [] | []",
            "4 | [] | []",
            "5 | [1.0] | [1.0]",
            "6 | [1.0, 2.0] | [1.0, 2.0]",
        ]
    );
}

fn hex_cells(value: &ScalarValue) -> Vec<String> {
    match value {
        ScalarValue::Float64(Some(v)) => vec![format!("{:016x}", v.to_bits())],
        ScalarValue::Float32(Some(v)) => vec![format!("{:08x}", v.to_bits())],
        ScalarValue::List(list) => {
            let items = list.value(0);
            let mut cells: Vec<String> = (0..items.len())
                .flat_map(|index| {
                    hex_cells(&ScalarValue::try_from_array(&items, index).expect("item"))
                })
                .collect();
            cells.sort();
            vec![cells.join(",")]
        }
        other => vec![other.to_string()],
    }
}

async fn hex_rows(sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let frame = ctx.sql(sql).await.expect("plan");
    let mut rows = Vec::new();
    for batch in frame.collect().await.expect("execute") {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .flat_map(|column| {
                    hex_cells(&ScalarValue::try_from_array(column, row).expect("cell"))
                })
                .collect();
            rows.push(cells.join(" "));
        }
    }
    rows
}

const SIGNED_NANS: &str = "(SELECT i, g, x, CAST(x AS FLOAT) AS z, y, \
    CASE WHEN i = 1 THEN CAST('Infinity' AS DOUBLE) ELSE CAST(i - 1 AS DOUBLE) END AS w FROM (VALUES \
    (1, 1, -CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)), (2, 1, CAST('NaN' AS DOUBLE), CAST(2.0 AS DOUBLE)), \
    (3, 1, CAST(1.0 AS DOUBLE), CAST(4.0 AS DOUBLE)), (4, 2, -CAST('NaN' AS DOUBLE), CAST(3.0 AS DOUBLE))) \
    AS v(i, g, x, y)) AS t";

#[tokio::test]
async fn float_extremes_corr_and_regr_r2_return_the_canonical_nan() {
    let input = hex_rows(&format!("SELECT x, z FROM {SIGNED_NANS} ORDER BY i")).await;
    assert_eq!(input[0], "fff8000000000000 ffc00000");
    let nan = "7ff8000000000000";
    let one = "3ff0000000000000";
    let measures = "max(x) AS a, min(x) AS b, max(z) AS c, min(z) AS d, corr(x, y) AS e, \
        regr_r2(x, y) AS f, regr_r2(y, x) AS h, corr(w, y) AS k, regr_r2(y, w) AS m";
    let plain = hex_rows(&format!("SELECT {measures} FROM {SIGNED_NANS} WHERE g = 1")).await;
    assert_eq!(
        plain,
        vec![format!(
            "{nan} {one} 7fc00000 3f800000 {nan} {nan} {nan} {nan} {nan}"
        )]
    );
    let lone = hex_rows(&format!("SELECT {measures} FROM {SIGNED_NANS} WHERE g = 2")).await;
    assert_eq!(
        lone,
        vec![format!(
            "{nan} {nan} 7fc00000 7fc00000 NULL NULL {one} NULL NULL"
        )]
    );
    let grouped = hex_rows(&format!(
        "SELECT g, {measures} FROM {SIGNED_NANS} GROUP BY g ORDER BY g"
    ))
    .await;
    assert_eq!(
        grouped,
        vec![
            format!("1 {nan} {one} 7fc00000 3f800000 {nan} {nan} {nan} {nan} {nan}"),
            format!("2 {nan} {nan} 7fc00000 7fc00000 NULL NULL {one} NULL NULL"),
        ]
    );
    let sliding = "OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
    let framed = hex_rows(&format!(
        "SELECT i, max(x) {sliding} AS a, max(z) {sliding} AS b, min(x) OVER (ORDER BY i) AS c, \
         corr(x, y) {sliding} AS d, regr_r2(y, x) OVER (ORDER BY i) AS e, \
         corr(w, y) {sliding} AS f FROM {SIGNED_NANS} ORDER BY i"
    ))
    .await;
    assert_eq!(
        framed,
        vec![
            format!("1 {nan} 7fc00000 {nan} NULL {one} NULL"),
            format!("2 {nan} 7fc00000 {nan} {nan} {nan} {nan}"),
            format!("3 {nan} 7fc00000 {one} {nan} {nan} {one}"),
            format!("4 {nan} 7fc00000 {one} {nan} {nan} bff0000000000000"),
        ]
    );
    let kept = hex_rows(&format!(
        "SELECT collect_list(x) AS a, collect_set(x) AS b, array_agg(x) AS c \
         FROM {SIGNED_NANS} WHERE g = 1"
    ))
    .await;
    let bits = format!("{one},{nan},fff8000000000000");
    assert_eq!(kept, vec![format!("{bits} {bits} {bits}")]);
}

#[tokio::test]
async fn a_sliding_collect_list_frame_keeps_only_the_values_inside_it() {
    let source = "(VALUES (1, 'a', CAST(1.0 AS DOUBLE)), (2, 'a', CAST(NULL AS DOUBLE)), \
        (3, 'a', CAST(3.0 AS DOUBLE)), (4, 'a', CAST(NULL AS DOUBLE)), (5, 'b', CAST(NULL AS DOUBLE)), \
        (6, 'b', CAST(NULL AS DOUBLE)), (7, 'b', CAST(7.0 AS DOUBLE)), (8, 'b', CAST(8.0 AS DOUBLE))) \
        AS t(i, g, x)";
    let rows = answer(&format!(
        "SELECT i, \
         collect_list(x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a, \
         array_agg(x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS b, \
         collect_list(x) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS c, \
         array_agg(x) OVER (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS d \
         FROM {source} ORDER BY i"
    ))
    .await;
    assert_eq!(
        rows,
        vec![
            "1 | [1.0] | [1.0, 3.0] | [] | [3.0]",
            "2 | [1.0] | [3.0] | [1.0] | [3.0]",
            "3 | [3.0] | [3.0] | [1.0] | []",
            "4 | [3.0] | [] | [3.0] | [7.0]",
            "5 | [] | [7.0, 8.0] | [3.0] | [7.0, 8.0]",
            "6 | [] | [7.0, 8.0] | [] | [7.0, 8.0]",
            "7 | [7.0] | [7.0, 8.0] | [] | [8.0]",
            "8 | [7.0, 8.0] | [8.0] | [7.0] | []",
        ]
    );
}

async fn ansi_answer(sql: &str, ansi: bool) -> Result<Vec<String>, String> {
    let config =
        crate::ansi::with_spark_ansi_config(datafusion::prelude::SessionConfig::new(), ansi);
    let ctx = SessionContext::new_with_config(config);
    crate::register_all(&ctx);
    ctx.add_analyzer_rule(std::sync::Arc::new(crate::aggregate::SparkAvgAnsiMode));
    let frame = ctx.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(render(&batches))
}

#[tokio::test]
async fn corr_with_a_zero_divisor_raises_with_ansi_on_and_answers_null_with_it_off() {
    let source = "(VALUES (1, 'a', CAST(2.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), \
        (2, 'a', CAST(2.0 AS DOUBLE), CAST(3.0 AS DOUBLE)), \
        (3, 'b', CAST(5.0 AS DOUBLE), CAST(4.0 AS DOUBLE))) AS t(i, g, x, y)";
    let frame = "OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
    for (sql, without) in [
        (
            format!("SELECT corr(x, y) AS c FROM {source} WHERE g = 'a'"),
            vec!["NULL"],
        ),
        (
            format!("SELECT g, corr(x, y) AS c FROM {source} GROUP BY g ORDER BY g"),
            vec!["a | NULL", "b | NULL"],
        ),
        (
            format!("SELECT i, corr(x, y) {frame} AS c FROM {source} ORDER BY i"),
            vec!["1 | NULL", "2 | NULL", "3 | 1.0"],
        ),
    ] {
        let raised = ansi_answer(&sql, true).await.expect_err(&sql);
        assert!(raised.contains("[DIVIDE_BY_ZERO]"), "{sql}: {raised}");
        let answered = ansi_answer(&sql, false).await.expect(&sql);
        assert_eq!(answered, without, "{sql}");
    }
    for ansi in [true, false] {
        let answers = ansi_answer(
            &format!(
                "SELECT corr(x, y) FILTER (WHERE g = 'b') AS a, regr_r2(y, x) AS b, \
                 regr_r2(x, y) AS c FROM {source} WHERE g = 'a'"
            ),
            ansi,
        )
        .await;
        assert_eq!(answers, Ok(vec!["NULL | NULL | 1.0".to_string()]), "{ansi}");
    }
}

fn extremes_context() -> SessionContext {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    let rows: Vec<i64> = (0..120).collect();
    let values: Vec<i64> = rows.iter().map(|row| row * 37 % 120).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("i", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Float64, false),
        Field::new("f", DataType::Float32, false),
    ]));
    let columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|row| row % 40),
        )),
        Arc::new(Int64Array::from(values.clone())),
        Arc::new(StringArray::from_iter_values(
            values.iter().map(|value| format!("v{value:03}")),
        )),
        Arc::new(Float64Array::from_iter_values(
            values
                .iter()
                .map(|value| f64::from(u8::try_from(*value).expect("small"))),
        )),
        Arc::new(Float32Array::from_iter_values(
            values
                .iter()
                .map(|value| f32::from(u8::try_from(*value).expect("small"))),
        )),
    ];
    let batch = RecordBatch::try_new(schema, columns).expect("a batch");
    ctx.register_batch("extremes", batch).expect("registered");
    ctx
}

#[tokio::test]
async fn a_top_n_by_spark_min_or_max_of_a_column_without_nulls_keeps_its_limit_unless_it_is_a_float()
 {
    let ctx = extremes_context();
    for (column, limited) in [("i", true), ("s", true), ("d", false), ("f", false)] {
        for (kind, order) in [("max", "DESC"), ("min", "ASC")] {
            let ordered = format!(
                "SELECT k, {kind}({column}) AS m FROM extremes GROUP BY k ORDER BY m {order}"
            );
            let frame = ctx.sql(&format!("{ordered} LIMIT 3")).await.expect("plan");
            let physical = frame
                .clone()
                .create_physical_plan()
                .await
                .expect("a physical plan");
            let shown = displayable(physical.as_ref()).indent(true).to_string();
            assert_eq!(
                shown.contains("lim=[3]"),
                limited,
                "{kind}({column})\n{shown}"
            );
            let whole = ctx.sql(&ordered).await.expect("plan");
            let whole = render(&whole.collect().await.expect("execute"));
            let top = render(&frame.collect().await.expect("execute"));
            assert_eq!(top, whole[..3].to_vec(), "{kind}({column})");
        }
    }
}
