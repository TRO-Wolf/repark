use super::fixture::{Answer, answers_as_spark, fixture};

const FILTERS: [Answer; 7] = [
    Answer {
        sql: "SELECT * FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3) t WHERE k > 1",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT k, v FROM l UNION ALL SELECT k, v FROM r UNION ALL SELECT k, 'w' FROM l) t WHERE k > 1",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &[
            "2|b", "2|b", "2|c", "2|w", "2|w", "3|NULL", "3|w", "3|x", "4|y",
        ],
    },
    Answer {
        sql: "SELECT * FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l UNION ALL SELECT k FROM r) t WHERE k = 2",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "2", "2", "2", "2", "2"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT 1 AS k UNION SELECT 2 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4) t WHERE k > 2",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["3", "4"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION SELECT 7 AS k) t WHERE k > 1",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3", "4", "7"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT k FROM l UNION ALL SELECT k FROM r WHERE 1 = 0) t WHERE k > 1",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "2", "3"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k WHERE 1 = 0) t WHERE k > 0",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1"],
    },
];

const EXPRESSIONS: [Answer; 4] = [
    Answer {
        sql: "SELECT k + 1 AS j FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT 7 AS k) t WHERE k + 1 > 3",
        outcome: "bridged",
        names: &["j"],
        types: &["int"],
        spark: &["4", "4", "5", "8"],
    },
    Answer {
        sql: "SELECT k * 10 AS j FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) t WHERE k * 10 >= 20",
        outcome: "bridged",
        names: &["j"],
        types: &["int"],
        spark: &["20", "30", "40"],
    },
    Answer {
        sql: "SELECT concat(v, '!') AS w FROM (SELECT v FROM l UNION SELECT v FROM r UNION SELECT 'z' AS v UNION SELECT 'q' AS v UNION SELECT v FROM l) t WHERE v <> 'e'",
        outcome: "bridged",
        names: &["w"],
        types: &["string"],
        spark: &["a!", "b!", "c!", "q!", "x!", "y!", "z!"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT k + 1 AS k FROM (SELECT k FROM l UNION ALL SELECT k FROM r) UNION ALL SELECT k FROM l) t WHERE k > 1",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "2", "2", "3", "3", "3", "3", "4", "4", "5"],
    },
];

const LIMITS: [Answer; 3] = [
    Answer {
        sql: "SELECT k FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l) t WHERE k > 2 LIMIT 10",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["3", "3", "3", "4"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) t WHERE k > 3 LIMIT 5",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["4", "5"],
    },
    Answer {
        sql: "SELECT k FROM (SELECT k FROM l UNION SELECT k FROM r UNION SELECT k FROM l UNION SELECT 9 AS k) t WHERE k IS NOT NULL LIMIT 10",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "2", "3", "4", "9"],
    },
];

const AGGREGATES: [Answer; 5] = [
    Answer {
        sql: "SELECT count(*) AS n FROM (SELECT 1 AS id, 0.1 AS c UNION ALL SELECT 2, CAST('1e-20' AS DOUBLE) UNION ALL SELECT 3, CAST('-1e-20' AS DOUBLE)) WHERE c <> 0",
        outcome: "drift narrowed/analyze/translation narrowed/analyze/translation",
        names: &["n"],
        types: &["bigint"],
        spark: &["3"],
    },
    Answer {
        sql: "SELECT k, count(*) AS c FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l UNION ALL SELECT 7 AS k) t WHERE k > 1 GROUP BY k",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["2|5", "3|3", "4|1", "7|1"],
    },
    Answer {
        sql: "SELECT max(k) AS m, count(k) AS n FROM (SELECT k FROM l UNION SELECT k FROM r UNION SELECT 7 AS k UNION SELECT 8 AS k UNION SELECT k FROM r) t WHERE k < 8",
        outcome: "bridged",
        names: &["m", "n"],
        types: &["int", "bigint"],
        spark: &["7|5"],
    },
    Answer {
        sql: "SELECT k, count(*) AS c FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l) t GROUP BY k HAVING k > 1",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["2|5", "3|3", "4|1"],
    },
    Answer {
        sql: "SELECT count(*) AS c FROM (SELECT 7 AS k UNION ALL SELECT k FROM r WHERE 1 = 0) t GROUP BY k",
        outcome: "bridged",
        names: &["c"],
        types: &["bigint"],
        spark: &["1"],
    },
];

const JOINS: [Answer; 3] = [
    Answer {
        sql: "SELECT t.k, r.v FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT 7 AS k) t JOIN r ON t.k = r.k WHERE t.k > 2",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["3|x", "3|x", "4|y"],
    },
    Answer {
        sql: "SELECT t.k, s.k AS s FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) t JOIN (SELECT 2 AS k UNION SELECT 3 UNION SELECT 4) s ON t.k = s.k WHERE t.k <> 3",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "int"],
        spark: &["2|2", "4|4"],
    },
    Answer {
        sql: "SELECT t.k, l.v FROM (SELECT k FROM l UNION SELECT k FROM r UNION SELECT k FROM l UNION SELECT 9 AS k UNION SELECT k FROM r) t LEFT JOIN l ON t.k = l.k WHERE t.k >= 2",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["2|b", "2|c", "3|NULL", "4|NULL", "9|NULL"],
    },
];

const ORDERS: [Answer; 3] = [
    Answer {
        sql: "SELECT k FROM (SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT 7 AS k) t WHERE k IS NOT NULL ORDER BY k",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "2", "2", "2", "3", "3", "4", "7"],
    },
    Answer {
        sql: "SELECT k FROM (SELECT 3 AS k UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 5 UNION ALL SELECT 4) t WHERE k > 1 ORDER BY k DESC",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3", "4", "5"],
    },
    Answer {
        sql: "SELECT k, v FROM (SELECT k, v FROM l UNION SELECT k, v FROM r UNION SELECT k, v FROM l UNION SELECT 0 AS k, 'z' AS v) t WHERE v > 'a' ORDER BY v, k",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["0|z", "2|b", "2|c", "3|x", "4|y", "NULL|e"],
    },
];

const RECORDED: [Answer; 5] = [
    Answer {
        sql: "SELECT named_struct('a', 1, 'b', 2) AS s UNION ALL SELECT named_struct('a', 3, 'b', 4) AS s",
        outcome: "drift retyped/analyze/spark_nullability retyped/analyze/translation retyped/analyze/translation",
        names: &["s"],
        types: &["struct<a:int,b:int>"],
        spark: &["{a: 1, b: 2}", "{a: 3, b: 4}"],
    },
    Answer {
        sql: "SELECT named_struct('a', 1, 'b', 'x') AS s UNION SELECT named_struct('a', 3, 'b', 'y') AS s",
        outcome: "drift retyped/analyze/spark_nullability retyped/analyze/translation retyped/analyze/translation",
        names: &["s"],
        types: &["struct<a:int,b:string>"],
        spark: &["{a: 1, b: x}", "{a: 3, b: y}"],
    },
    Answer {
        sql: "SELECT 1 AS id, named_struct('k', 'v') AS meta UNION ALL SELECT 2, named_struct('k', 'w')",
        outcome: "drift retyped/analyze/spark_nullability retyped/analyze/translation retyped/analyze/translation",
        names: &["id", "meta"],
        types: &["int", "struct<k:string>"],
        spark: &["1|{k: v}", "2|{k: w}"],
    },
    Answer {
        sql: "SELECT CAST('1' AS INT) AS a UNION ALL SELECT CAST('2' AS INT) AS a UNION ALL SELECT CAST(NULL AS INT) AS a",
        outcome: "drift narrowed/analyze/translation",
        names: &["a"],
        types: &["int"],
        spark: &["1", "2", "NULL"],
    },
    Answer {
        sql: "SELECT CAST('2024-01-01' AS DATE) AS a UNION ALL SELECT CAST('1970-01-01' AS DATE) AS a UNION ALL SELECT CAST(NULL AS DATE) AS a",
        outcome: "drift narrowed/analyze/translation narrowed/analyze/translation narrowed/analyze/translation",
        names: &["a"],
        types: &["date"],
        spark: &["1970-01-01", "2024-01-01", "NULL"],
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &FILTERS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expression_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &EXPRESSIONS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limit_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &LIMITS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &AGGREGATES).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &JOINS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_above_a_union_chain_plans_and_answers_as_spark() {
    let fx = fixture().await;
    answers_as_spark(&fx, &ORDERS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retype_recorded_at_analyze_below_a_union_is_recorded_once() {
    let fx = fixture().await;
    answers_as_spark(&fx, &RECORDED).await;
}
