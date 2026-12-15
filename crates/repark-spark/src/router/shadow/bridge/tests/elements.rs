use repark_bridge_datafusion::NAMINGS;

use super::fixture::{Answer, Fixture, attempt, expect, fixture, mismatches};

const ARRAYS: [Answer; 7] = [
    Answer {
        sql: "SELECT k, a[0] AS first, a[2] AS third FROM (SELECT k, array(k, k + 1, k + 2) AS a FROM l) q",
        outcome: "bridged",
        names: &["k", "first", "third"],
        types: &["int", "int", "int"],
        spark: &["1|1|3", "2|2|4", "2|2|4", "3|3|5", "NULL|NULL|NULL"],
    },
    Answer {
        sql: "SELECT a[CAST(NULL AS INT)] AS v FROM (SELECT array(1, 2) AS a) q",
        outcome: "drift retyped/analyze/translation",
        names: &["v"],
        types: &["int"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT a[NULL] AS v FROM (SELECT array(1, 2) AS a) q",
        outcome: "drift retyped/analyze/translation",
        names: &["v"],
        types: &["int"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT k, max(a[1]) AS m FROM (SELECT k, array(k, k * 10) AS a FROM l) q GROUP BY k",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "int"],
        spark: &["1|10", "2|20", "3|30", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, count(*) AS n FROM (SELECT k, array(k, 0) AS a FROM l) q GROUP BY k HAVING max(a[0]) > 1",
        outcome: "bridged",
        names: &["k", "n"],
        types: &["int", "bigint"],
        spark: &["2|2", "3|1"],
    },
    Answer {
        sql: "SELECT k, a[1] AS b FROM (SELECT k, array(0, k) AS a FROM l) q ORDER BY a[1] DESC",
        outcome: "bridged",
        names: &["k", "b"],
        types: &["int", "int"],
        spark: &["1|1", "2|2", "2|2", "3|3", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT ARRAY(1) AS col1 FROM VALUES ('a') t (col1) GROUP BY col1 ORDER BY col1[0]",
        outcome: "drift retyped/analyze/translation",
        names: &["col1"],
        types: &["array<int>"],
        spark: &["[1]"],
    },
];

const MAPS: [Answer; 2] = [
    Answer {
        sql: "SELECT k, m['a'] AS v FROM (SELECT k, map('a', k, 'b', 2) AS m FROM l) q",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "int"],
        spark: &["1|1", "2|2", "2|2", "3|3", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT m['z'] AS v FROM (SELECT map('a', 1) AS m) q",
        outcome: "drift retyped/analyze/spark_nullability",
        names: &["v"],
        types: &["int"],
        spark: &["NULL"],
    },
];

const NESTED: [Answer; 6] = [
    Answer {
        sql: "SELECT s[0].a AS x, s[1].b AS y FROM (SELECT array(named_struct('a', 1, 'b', 'x'), named_struct('a', 2, 'b', 'y')) AS s) q",
        outcome: "drift retyped/analyze/translation",
        names: &["x", "y"],
        types: &["int", "string"],
        spark: &["1|y"],
    },
    Answer {
        sql: "SELECT c[0].a[1] AS v FROM (SELECT array(named_struct('a', array(5, 6, 7))) AS c) q",
        outcome: "drift retyped/analyze/translation narrowed/optimize/optimize_projections",
        names: &["v"],
        types: &["int"],
        spark: &["6"],
    },
    Answer {
        sql: "SELECT m['x'][1] AS v FROM (SELECT map('x', array(1, 2)) AS m) q",
        outcome: "drift retyped/analyze/spark_nullability narrowed/optimize/optimize_projections",
        names: &["v"],
        types: &["int"],
        spark: &["2"],
    },
    Answer {
        sql: "SELECT ARRAY(NAMED_STRUCT('a', 1)) AS col1 FROM VALUES ('a') t (col1) GROUP BY col1 ORDER BY col1[0].a",
        outcome: "drift retyped/analyze/translation",
        names: &["col1"],
        types: &["array<struct<a:int>>"],
        spark: &["[{a: 1}]"],
    },
    Answer {
        sql: "SELECT k, CASE WHEN a[0] > 1 THEN m['b'] ELSE m['a'] END AS c FROM (SELECT k, array(k) AS a, map('a', 'A', 'b', 'B') AS m FROM l) q",
        outcome: "drift retyped/analyze/spark_nullability narrowed/optimize/optimize_projections",
        names: &["k", "c"],
        types: &["int", "string"],
        spark: &["1|A", "2|B", "2|B", "3|B", "NULL|A"],
    },
    Answer {
        sql: "SELECT k, array(k, 7)[CASE WHEN k > 1 THEN 1 ELSE 0 END] AS c FROM l",
        outcome: "bridged",
        names: &["k", "c"],
        types: &["int", "int"],
        spark: &["1|1", "2|7", "2|7", "3|7", "NULL|NULL"],
    },
];

const LISTS_AND_SUMS: [Answer; 3] = [
    Answer {
        sql: "SELECT 'a' AS col1 FROM VALUES (ARRAY(1)) t (col1) GROUP BY col1 HAVING col1[0] > 0",
        outcome: "bridged",
        names: &["col1"],
        types: &["string"],
        spark: &["a"],
    },
    Answer {
        sql: "SELECT sum(CASE WHEN v IS NULL THEN 1 ELSE 0 END) AS nulls FROM l",
        outcome: "bridged",
        names: &["nulls"],
        types: &["bigint"],
        spark: &["1"],
    },
    Answer {
        sql: "SELECT a, sum(b) FROM VALUES (1, 1), (1, 2), (2, -1) AS p(a, b) GROUP BY a HAVING sum(b) > 0 ORDER BY CASE WHEN sum(b) > 1 THEN 0 ELSE 1 END",
        outcome: "bridged",
        names: &["a", "sum(b)"],
        types: &["int", "bigint"],
        spark: &["1|3"],
    },
];

struct Departure {
    sql: &'static str,
    outcome: &'static str,
    spark: Result<&'static [&'static str], &'static str>,
    bridged: Result<&'static [&'static str], &'static str>,
}

const DEPARTURES: [Departure; 10] = [
    Departure {
        sql: "SELECT k, a[3] AS v FROM (SELECT k, array(k, k + 1, k + 2) AS a FROM l) q",
        outcome: "bridged",
        spark: Err("[INVALID_ARRAY_INDEX] The index 3 is out of bounds"),
        bridged: Ok(&["1|NULL", "2|NULL", "2|NULL", "3|NULL", "NULL|NULL"]),
    },
    Departure {
        sql: "SELECT a[-1] AS v FROM (SELECT array(1, 2) AS a) q",
        outcome: "drift retyped/analyze/translation",
        spark: Err("[INVALID_ARRAY_INDEX] The index -1 is out of bounds"),
        bridged: Ok(&["NULL"]),
    },
    Departure {
        sql: "SELECT k, a[k] AS v FROM (SELECT k, array(10, 20, 30) AS a FROM l) q",
        outcome: "drift retyped/analyze/translation",
        spark: Err("[INVALID_ARRAY_INDEX] The index 3 is out of bounds"),
        bridged: Ok(&["1|20", "2|30", "2|30", "3|NULL", "NULL|NULL"]),
    },
    Departure {
        sql: "SELECT element_at(a, 5) AS x FROM (SELECT array(1, 2, 3) AS a) q",
        outcome: "drift retyped/analyze/translation",
        spark: Err("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index 5 is out of bounds"),
        bridged: Err("could not cast array of type Int32"),
    },
    Departure {
        sql: "SELECT m[CAST(NULL AS STRING)] AS v FROM (SELECT map('a', 1) AS m) q",
        outcome: "panic: called `Option::unwrap()` on a `None` value",
        spark: Ok(&["NULL"]),
        bridged: Err("panic"),
    },
    Departure {
        sql: "SELECT m[NULL] AS v FROM (SELECT map('a', 1) AS m) q",
        outcome: "panic: called `Option::unwrap()` on a `None` value",
        spark: Ok(&["NULL"]),
        bridged: Err("panic"),
    },
    Departure {
        sql: "SELECT element_at(a, 1) AS x, element_at(a, -1) AS y FROM (SELECT array(1, 2, 3) AS a) q",
        outcome: "drift retyped/analyze/translation",
        spark: Ok(&["1|3"]),
        bridged: Err("could not cast array of type Int32"),
    },
    Departure {
        sql: "SELECT v, m[v] AS w FROM (SELECT v, map('a', 1, 'b', 2) AS m FROM l) q",
        outcome: "drift retyped/analyze/spark_nullability",
        spark: Ok(&["NULL|NULL", "a|1", "b|2", "c|NULL", "e|NULL"]),
        bridged: Err("get_field function requires all field_name arguments to be scalars"),
    },
    Departure {
        sql: "SELECT k, m[k] AS w FROM (SELECT k, map(1, 'one', 2, 'two') AS m FROM l) q",
        outcome: "drift retyped/analyze/spark_nullability",
        spark: Ok(&["1|one", "2|two", "2|two", "3|NULL", "NULL|NULL"]),
        bridged: Err("get_field function requires all field_name arguments to be scalars"),
    },
    Departure {
        sql: "SELECT 'a' AS col1 FROM VALUES (MAP('key', 1)) t (col1) GROUP BY col1 HAVING col1['key'] > 0",
        outcome: "bridged",
        spark: Ok(&["a"]),
        bridged: Err("column types must match schema types"),
    },
];

async fn departed(fx: &Fixture, departure: &Departure) -> Vec<String> {
    let mut found = Vec::new();
    if departure.spark == departure.bridged {
        found.push(format!("{}: pinned as no departure", departure.sql));
    }
    for naming in NAMINGS {
        let seen = attempt(fx, departure.sql, naming).await;
        if seen.outcome != departure.outcome {
            found.push(format!(
                "{naming:?} {}: outcome {}",
                departure.sql, seen.outcome
            ));
        }
        let held = match (&seen.answer, departure.bridged) {
            (Some(Ok((rows, _))), Ok(pinned)) => *rows == expect(pinned),
            (Some(Err(error)), Err(pinned)) => error.contains(pinned),
            (None, Err(pinned)) => seen.outcome.contains(pinned),
            (Some(_) | None, Ok(_) | Err(_)) => false,
        };
        if !held {
            found.push(format!(
                "{naming:?} {}: answer {:?}",
                departure.sql, seen.answer
            ));
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_array_subscript_reaches_todays_zero_based_item_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &ARRAYS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_map_lookup_reaches_todays_get_field_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &MAPS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_below_an_element_and_a_chain_of_elements_answer_as_spark() {
    let fx = fixture().await;
    let found = mismatches(&fx, &NESTED).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_values_list_column_and_an_int_sum_bridge_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &LISTS_AND_SUMS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_element_access_where_todays_route_departs_from_spark_keeps_todays_answer() {
    let fx = fixture().await;
    let mut found = Vec::new();
    for departure in &DEPARTURES {
        found.extend(departed(&fx, departure).await);
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}
