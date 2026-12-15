use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, ListArray, RecordBatch, TimestampNanosecondArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

use super::fixture::Fixture;
use super::nanos::{nanos_fixture, not_yet, proven};

const WINDOWS: [&str; 7] = [
    "SELECT id, row_number() OVER (ORDER BY ns) AS r FROM n",
    "SELECT id, rank() OVER (PARTITION BY ns ORDER BY id) AS r FROM n",
    "SELECT id, count(id) OVER (PARTITION BY tzns) AS c FROM n",
    "SELECT id, lag(ns) OVER (ORDER BY id) AS v FROM n",
    "SELECT id, first_value(tzns) OVER (ORDER BY id) AS v FROM n",
    "SELECT id, count(id) OVER (ORDER BY ns RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c FROM n",
    "SELECT id, max(ns) OVER (PARTITION BY id) AS v FROM n",
];

const CARRIED: [&str; 3] = [
    "SELECT id, ns, row_number() OVER (ORDER BY id) AS r FROM n",
    "SELECT id, tzns, sum(id) OVER (PARTITION BY id) AS s FROM n",
    "SELECT ns, explode(array(id)) AS v FROM n",
];

const GENERATORS: [(&str, &str); 7] = [
    ("SELECT explode(array(ns)) AS v FROM n", "a generator"),
    ("SELECT explode(a) AS v FROM arr", "a generator"),
    (
        "SELECT inline(array(named_struct('v', ns))) FROM n",
        "a generator",
    ),
    (
        "SELECT id, v FROM arr LATERAL VIEW explode(a) t AS v",
        "a generator",
    ),
    (
        "SELECT id, p, v FROM arr LATERAL VIEW posexplode(a) t AS p, v",
        "a generator",
    ),
    (
        "SELECT id, v FROM arr LATERAL VIEW OUTER explode(a) t AS v",
        "a generator",
    ),
    (
        "SELECT id, v FROM n LATERAL VIEW explode(array(ns, tzns)) t AS v",
        "a refusal",
    ),
];

const GROUPING_SETS: [&str; 6] = [
    "SELECT ns, count(id) AS c FROM n GROUP BY GROUPING SETS ((ns), ())",
    "SELECT ns, tzns, count(id) AS c FROM n GROUP BY ROLLUP(ns, tzns)",
    "SELECT id, ns, count(id) AS c FROM n GROUP BY CUBE(id, ns)",
    "SELECT id, max(ns) AS m FROM n GROUP BY GROUPING SETS ((id), ())",
    "SELECT id, count(tzns) AS c FROM n GROUP BY ROLLUP(id)",
    "SELECT id, grouping_id() AS g FROM n GROUP BY CUBE(id, ns)",
];

const CALLS: [(&str, &str); 9] = [
    ("SELECT sum(ns) AS v FROM n", "a refusal"),
    ("SELECT avg(tzns) AS v FROM n", "a refusal"),
    ("SELECT regr_count(id, ns) AS v FROM n", "a refusal"),
    ("SELECT regr_avgx(id, ns) AS v FROM n", "a refusal"),
    ("SELECT regr_avgy(ns, id) AS v FROM n", "a refusal"),
    ("SELECT sum(DISTINCT ns) AS v FROM n", "a refusal"),
    (
        "SELECT id, avg(ns) OVER (PARTITION BY id) AS v FROM n",
        "a refusal",
    ),
    (
        "SELECT array(array(ns), array(CAST(NULL AS timestamp_ns))) AS v FROM n",
        "a function",
    ),
    ("SELECT array(a, a) AS v FROM arr", "a function"),
];

const INLINE_BOUND: [&str; 6] = [
    "SELECT * FROM VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns)), (CAST('1969-12-31 23:59:59.999999999' AS timestamptz_ns)) AS t(v)",
    "SELECT v FROM VALUES (CAST(NULL AS timestamp_ns)), (CAST('1969-12-31 23:59:59.999999999' AS timestamp_ns)) AS t(v)",
    "SELECT * FROM VALUES (CAST(NULL AS timestamp_ns)), (NULL) AS t(v)",
    "SELECT * FROM VALUES (CAST(NULL AS timestamptz_ns)) AS t(v)",
    "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (NULL, NULL) AS t(id, v)",
    "SELECT id, v FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789+05:30' AS timestamptz_ns)), (NULL, CAST(NULL AS timestamptz_ns)) AS t(id, v) ORDER BY id",
];

const INLINE_TWINS: [(&str, &str); 2] = [
    (
        "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (2, NULL) AS t(id, v)",
        "SELECT * FROM VALUES (1, 10), (2, NULL) AS t(id, v)",
    ),
    (
        "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789+05:30' AS timestamptz_ns)) AS t(id, v)",
        "SELECT * FROM VALUES (1, CAST(NULL AS INT)) AS t(id, v)",
    ),
];

const UNNAMED: &str = "the output name of an inline table column";

const INLINE_REFUSED: [(&str, &str); 7] = [
    (
        "VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns), CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns))",
        UNNAMED,
    ),
    (
        "SELECT * FROM VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns))",
        UNNAMED,
    ),
    (
        "SELECT * FROM VALUES (1, CAST(NULL AS timestamptz_ns)) AS t",
        UNNAMED,
    ),
    (
        "SELECT col1 AS v FROM VALUES (CAST(NULL AS timestamp_ns))",
        UNNAMED,
    ),
    (
        "SELECT * FROM VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (TIMESTAMP '2026-01-02 03:04:05.123456') AS t(v)",
        "a refusal",
    ),
    (
        "SELECT * FROM VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns)) AS t(v)",
        "a refusal",
    ),
    (
        "SELECT v FROM VALUES (CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)) AS t(v) WHERE v IS NOT NULL",
        "a function",
    ),
];

fn arrays() -> RecordBatch {
    let element = Arc::new(Field::new(
        "item",
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        true,
    ));
    let values =
        TimestampNanosecondArray::from(vec![Some(1_767_323_045_123_456_789), Some(-1), None]);
    let list = ListArray::new(
        Arc::clone(&element),
        OffsetBuffer::from_lengths([2, 1, 0]),
        Arc::new(values),
        None,
    );
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("a", DataType::List(element), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])),
            Arc::new(list),
        ],
    )
    .expect("arrays")
}

pub(super) async fn steps_fixture() -> Fixture {
    let fx = nanos_fixture().await;
    fx.session
        .create_or_replace_temp_view("arr", vec![arrays()])
        .expect("arr");
    fx
}

async fn all_not_yet(cases: &[(&str, &str)]) {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for (sql, reason) in cases {
        not_yet(&fx, sql, reason, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

async fn all_proven(cases: &[&str]) {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for sql in cases {
        proven(&fx, sql, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

async fn differences(fx: &Fixture, sql: &str) -> Vec<String> {
    let mut found = Vec::new();
    proven(fx, sql, &mut found).await;
    found
        .into_iter()
        .map(|line| line.replace(sql, "<statement>"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_ordered_partitioned_or_computed_over_a_nanosecond_value_stays_not_yet() {
    let cases: Vec<(&str, &str)> = WINDOWS.iter().map(|sql| (*sql, "a window")).collect();
    all_not_yet(&cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_or_generator_that_carries_a_nanosecond_column_equals_todays_route() {
    all_proven(&CARRIED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generator_over_nanosecond_values_stays_not_yet() {
    all_not_yet(&GENERATORS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grouping_set_keyed_by_or_aggregating_a_nanosecond_value_stays_not_yet() {
    let cases: Vec<(&str, &str)> = GROUPING_SETS
        .iter()
        .map(|sql| (*sql, "an aggregate or a group key"))
        .collect();
    all_not_yet(&cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_widened_or_listed_call_over_a_nanosecond_argument_stays_not_yet() {
    all_not_yet(&CALLS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_inline_table_of_nanosecond_values_equals_todays_route() {
    all_proven(&INLINE_BOUND).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unnamed_or_mixed_inline_table_of_nanosecond_values_stays_not_yet() {
    all_not_yet(&INLINE_REFUSED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_table_beside_a_nanosecond_column_is_not_yet_where_its_twin_differs_from_today() {
    let fx = steps_fixture().await;
    for (sql, twin) in INLINE_TWINS {
        let mut found = Vec::new();
        not_yet(&fx, sql, "an output unlike today's route", &mut found).await;
        assert!(found.is_empty(), "{found:?}");
        let found = differences(&fx, twin).await;
        assert!(
            !found.is_empty() && found.iter().all(|line| line.contains(" id today ")),
            "{twin}: {found:?}"
        );
    }
}
