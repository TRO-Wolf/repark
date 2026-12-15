use super::fixture::{Answer, answers_as_spark, fixture, mismatches};

const PAIRS: [Answer; 9] = [
    Answer {
        sql: "SELECT map('a', 1) AS m",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["m"],
        types: &["map<string,int>"],
        spark: &["{a: 1}"],
    },
    Answer {
        sql: "SELECT map('a', 1, 'b', 2) AS m",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["m"],
        types: &["map<string,int>"],
        spark: &["{a: 1, b: 2}"],
    },
    Answer {
        sql: "SELECT k, map('a', k, 'b', 2, 'c', 3) AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "map<string,int>"],
        spark: &[
            "1|{a: 1, b: 2, c: 3}",
            "2|{a: 2, b: 2, c: 3}",
            "2|{a: 2, b: 2, c: 3}",
            "3|{a: 3, b: 2, c: 3}",
            "NULL|{a: NULL, b: 2, c: 3}",
        ],
    },
    Answer {
        sql: "SELECT map() AS m",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["m"],
        types: &["map<void,void>"],
        spark: &["{}"],
    },
    Answer {
        sql: "SELECT map(named_struct('k', 1, 'j', 2), 7, named_struct('k', 3, 'j', 2), 8) AS m",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["m"],
        types: &["map<struct<k:int,j:int>,int>"],
        spark: &["{{k: 1, j: 2}: 7, {k: 3, j: 2}: 8}"],
    },
    Answer {
        sql: "SELECT map('k', DATE '2026-01-02') AS m",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["m"],
        types: &["map<string,date>"],
        spark: &["{k: 2026-01-02}"],
    },
    Answer {
        sql: "SELECT map('a', NULL) AS m",
        outcome: "bridged",
        names: &["m"],
        types: &["map<string,void>"],
        spark: &["{a: NULL}"],
    },
    Answer {
        sql: "SELECT map('a', CAST(NULL AS INT), 'b', 1) AS m",
        outcome: "bridged",
        names: &["m"],
        types: &["map<string,int>"],
        spark: &["{a: NULL, b: 1}"],
    },
    Answer {
        sql: "SELECT k, map(v, k) AS m FROM l WHERE v IS NOT NULL",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "map<string,int>"],
        spark: &["1|{a: 1}", "2|{b: 2}", "2|{c: 2}", "NULL|{e: NULL}"],
    },
];

const READ_BACK: [Answer; 3] = [
    Answer {
        sql: "SELECT c0['k'] AS v FROM (SELECT CAST(map('k', DATE '2026-01-02') AS MAP<STRING, DATE>) AS c0) q0",
        outcome: "drift narrowed/optimize/optimize_projections",
        names: &["v"],
        types: &["date"],
        spark: &["2026-01-02"],
    },
    Answer {
        sql: "SELECT m[named_struct('k', 3, 'j', 2)] AS v FROM (SELECT map(named_struct('k', 1, 'j', 2), 7, named_struct('k', 3, 'j', 2), 8) AS m)",
        outcome: "drift retyped/analyze/spark_nullability narrowed/optimize/optimize_projections",
        names: &["v"],
        types: &["int"],
        spark: &["8"],
    },
    Answer {
        sql: "SELECT MAP('key', 1) AS col1 FROM VALUES ('a') t (col1) GROUP BY col1 ORDER BY col1['key']",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["col1"],
        types: &["map<string,int>"],
        spark: &["{key: 1}"],
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_map_call_reaches_todays_map_with_its_key_and_value_lists() {
    let fx = fixture().await;
    answers_as_spark(&fx, &PAIRS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_map_read_back_by_key_reaches_todays_lookup_through_the_element_access() {
    let fx = fixture().await;
    let found = mismatches(&fx, &READ_BACK).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}
