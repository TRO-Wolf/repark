use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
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
        answer("SELECT corr(x, y) FROM (VALUES (1.0, 2.0), (1.0, 3.0)) AS t(x, y)").await,
        vec!["NULL"]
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
