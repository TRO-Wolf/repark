use repark_bridge_datafusion::NAMINGS;

use super::fixture::{Answer, bridged, fixture, mismatches, summary};

const CASES: [Answer; 11] = [
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN 'big' WHEN k = 1 THEN 'one' ELSE 'none' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|one", "2|big", "2|big", "3|big", "NULL|none"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN 'big' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|big", "2|big", "3|big", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, CASE k WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|one", "2|two", "2|two", "3|other", "NULL|other"],
    },
    Answer {
        sql: "SELECT k, CASE k WHEN 1 THEN 'one' WHEN 3 THEN 'three' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|one", "2|NULL", "2|NULL", "3|three", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN CASE WHEN v IS NULL THEN 'nil' ELSE v END ELSE 'small' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|small", "2|b", "2|c", "3|nil", "NULL|small"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN NULL ELSE v END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|a", "2|NULL", "2|NULL", "3|NULL", "NULL|e"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN NULL END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "void"],
        spark: &["1|NULL", "2|NULL", "2|NULL", "3|NULL", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k > 1 THEN k ELSE 1.5 END AS c FROM l",
        outcome: "drift narrowed/analyze/translation",
        names: &["k", "c"],
        types: &["int", "decimal(11,1)"],
        spark: &["1|1.5", "2|2.0", "2|2.0", "3|3.0", "NULL|1.5"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN k IS NULL THEN 'none' WHEN k > 1 THEN 'big' WHEN k > 0 THEN 'small' END AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|small", "2|big", "2|big", "3|big", "NULL|none"],
    },
    Answer {
        sql: "SELECT k FROM l WHERE CASE WHEN v = 'b' THEN true WHEN v = 'c' THEN false END",
        outcome: "bridged",
        names: &["k"],
        types: &["int"],
        spark: &["2"],
    },
    Answer {
        sql: "SELECT count(CASE WHEN v IS NULL THEN 1 END) AS nulls, max(CASE WHEN k > 1 THEN v END) AS top FROM l",
        outcome: "bridged",
        names: &["nulls", "top"],
        types: &["bigint", "string"],
        spark: &["1|c"],
    },
];

const OVER_AGGREGATES: [Answer; 4] = [
    Answer {
        sql: "SELECT k, count(*) AS n FROM l GROUP BY k HAVING CASE WHEN count(*) > 1 THEN true ELSE false END",
        outcome: "bridged",
        names: &["k", "n"],
        types: &["int", "bigint"],
        spark: &["2|2"],
    },
    Answer {
        sql: "SELECT k, max(k) AS s FROM l GROUP BY k HAVING max(k) > 0 ORDER BY CASE WHEN max(k) > 2 THEN 0 ELSE 1 END",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "int"],
        spark: &["1|1", "2|2", "3|3"],
    },
    Answer {
        sql: "SELECT a, max(b) AS m FROM VALUES (1, 1), (1, 2), (2, -1) AS p(a, b) GROUP BY a HAVING max(b) > 0 ORDER BY CASE WHEN max(b) > 1 THEN 0 ELSE 1 END",
        outcome: "bridged",
        names: &["a", "m"],
        types: &["int", "int"],
        spark: &["1|2"],
    },
    Answer {
        sql: "SELECT a, max(b) AS m FROM VALUES (1, 1), (1, 2), (2, -1) AS p(a, b) GROUP BY a HAVING CASE WHEN max(b) > 0 THEN true ELSE false END",
        outcome: "bridged",
        names: &["a", "m"],
        types: &["int", "int"],
        spark: &["1|2"],
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_case_reaches_datafusion_as_a_case_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &CASES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_case_over_aggregates_in_having_and_order_by_answers_as_spark() {
    let fx = fixture().await;
    let found = mismatches(&fx, &OVER_AGGREGATES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_case_beside_a_later_kind_records_that_kind() {
    let fx = fixture().await;
    for (sql, kind) in [
        (
            "SELECT CASE WHEN k > 1 THEN 1 END AS c, row_number() OVER (ORDER BY k) AS rn FROM l",
            "not bridged Window",
        ),
        (
            "SELECT CASE WHEN k > 1 THEN (SELECT max(r.k) FROM r) END AS c FROM l",
            "not bridged Subquery",
        ),
    ] {
        for naming in NAMINGS {
            let seen = bridged(&fx, sql, naming).await;
            assert_eq!(summary(&seen.outcome), kind, "{naming:?} {sql}");
        }
    }
}
