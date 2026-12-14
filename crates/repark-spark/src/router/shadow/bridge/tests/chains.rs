use super::fixture::{Answer, answers_as_spark, fixture};

const CHAINS: [Answer; 16] = [
    Answer {
        sql: "SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &[
            "1", "1", "2", "2", "2", "2", "2", "3", "3", "3", "4", "NULL", "NULL", "NULL",
        ],
    },
    Answer {
        sql: "SELECT k FROM l UNION ALL SELECT k FROM r UNION ALL SELECT k FROM l UNION ALL SELECT k FROM r",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &[
            "1", "1", "2", "2", "2", "2", "2", "2", "3", "3", "3", "3", "4", "4", "NULL", "NULL",
            "NULL", "NULL",
        ],
    },
    Answer {
        sql: "SELECT k FROM l UNION SELECT k FROM r UNION SELECT k + 10 AS k FROM l",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "11", "12", "13", "2", "3", "4", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l UNION SELECT k FROM r UNION SELECT k FROM l UNION SELECT 7 AS k",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "2", "3", "4", "7", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l INTERSECT SELECT k FROM r INTERSECT SELECT k FROM l",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l INTERSECT ALL SELECT k FROM l INTERSECT ALL SELECT k FROM r",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l EXCEPT SELECT k FROM r WHERE k = 4 EXCEPT SELECT 2 AS k",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "3", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l EXCEPT ALL SELECT k FROM r EXCEPT ALL SELECT 1 AS k",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2"],
    },
    Answer {
        sql: "SELECT k FROM l UNION ALL SELECT k FROM r EXCEPT SELECT k FROM r WHERE k = 4",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "2", "3", "NULL"],
    },
    Answer {
        sql: "SELECT k FROM l UNION ALL (SELECT k FROM r INTERSECT SELECT k FROM l)",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["1", "2", "2", "2", "3", "3", "NULL", "NULL"],
    },
    Answer {
        sql: "(SELECT k FROM l UNION SELECT k FROM r) INTERSECT (SELECT k FROM r UNION ALL SELECT 4 AS k)",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2", "3", "4", "NULL"],
    },
    Answer {
        sql: "SELECT k AS a FROM l UNION ALL SELECT k AS b FROM r UNION ALL SELECT k AS c FROM l",
        outcome: "bridged",
        names: &["a"],
        types: &["int"],
        spark: &[
            "1", "1", "2", "2", "2", "2", "2", "3", "3", "3", "4", "NULL", "NULL", "NULL",
        ],
    },
    Answer {
        sql: "SELECT k AS a, v AS b FROM l UNION SELECT k AS c, v AS d FROM r INTERSECT SELECT k, v FROM l UNION ALL SELECT 9 AS x, 'z' AS y",
        outcome: "bridged",
        names: &["a", "b"],
        types: &["int", "string"],
        spark: &["1|a", "2|b", "2|c", "3|NULL", "9|z", "NULL|e"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT CAST('a' AS STRING) AS a UNION ALL SELECT CAST('a' AS STRING) AS a UNION ALL SELECT CAST('b' AS STRING) AS a)",
        outcome: "bridged",
        names: &["a"],
        types: &["string"],
        spark: &["a", "a", "b"],
    },
    Answer {
        sql: "SELECT * FROM (SELECT CAST('a' AS STRING) AS a UNION ALL SELECT CAST('a' AS STRING) AS a UNION ALL SELECT CAST('b' AS STRING) AS a UNION ALL SELECT CAST('c' AS STRING) AS a)",
        outcome: "bridged",
        names: &["a"],
        types: &["string"],
        spark: &["a", "a", "b", "c"],
    },
    Answer {
        sql: "SELECT named_struct('a', 1, 'b', 2) AS s UNION ALL SELECT CAST(NULL AS STRUCT<b: INT, a: INT>) AS s",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["s"],
        types: &["struct<a:int,b:int>"],
        spark: &["NULL", "{a: 1, b: 2}"],
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_of_set_operations_keeps_each_links_output_ids() {
    let fx = fixture().await;
    answers_as_spark(&fx, &CHAINS).await;
}
