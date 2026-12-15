use super::fixture::Answer;

pub(super) const SUMS: [Answer; 7] = [
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(1 AS TINYINT)), (CAST(127 AS TINYINT)), (CAST(NULL AS TINYINT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["128"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(32767 AS SMALLINT)), (CAST(32767 AS SMALLINT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["65534"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (2147483647), (2147483647), (1) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["4294967295"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(NULL AS INT)), (CAST(NULL AS INT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT sum(k) AS s FROM l",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["8"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (-2147483648), (-2147483648) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["-4294967296"],
    },
    Answer {
        sql: "SELECT sum(DISTINCT b) AS s FROM VALUES (1), (1), (2) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["bigint"],
        spark: &["3"],
    },
];

pub(super) const FLOAT_SUMS: [Answer; 6] = [
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(1.5 AS FLOAT)), (CAST(2 AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["double"],
        spark: &["3.5"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(0.1 AS FLOAT)), (CAST(0.2 AS FLOAT)), (CAST(NULL AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["double"],
        spark: &["0.30000000447034836"],
    },
    Answer {
        sql: "SELECT sum(b) AS s FROM VALUES (CAST(NULL AS FLOAT)), (CAST(NULL AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["double"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT sum(DISTINCT b) AS s FROM VALUES (CAST(0.1 AS FLOAT)), (CAST(0.1 AS FLOAT)), (CAST(0.2 AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["double"],
        spark: &["0.30000000447034836"],
    },
    Answer {
        sql: "SELECT g, sum(b) AS s FROM VALUES (1, CAST(3.4028235E38 AS FLOAT)), (1, CAST(3.4028235E38 AS FLOAT)), (2, CAST(0.5 AS FLOAT)) AS t(g, b) GROUP BY g",
        outcome: "bridged",
        names: &["g", "s"],
        types: &["int", "double"],
        spark: &["1|6.805646932770577e38", "2|0.5"],
    },
    Answer {
        sql: "SELECT sum(b) OVER (ORDER BY b) AS s FROM VALUES (CAST(0.5 AS FLOAT)), (CAST(0.25 AS FLOAT)), (CAST(0.1 AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["s"],
        types: &["double"],
        spark: &[
            "0.10000000149011612",
            "0.3500000014901161",
            "0.8500000014901161",
        ],
    },
];

pub(super) const DISTINCT_BIGINT: [&str; 5] = [
    "SELECT avg(DISTINCT b) AS a FROM VALUES (9007199254740993L), (9007199254740992L), (0L) AS t(b)",
    "SELECT regr_avgx(DISTINCT y, x) AS a FROM VALUES (1, 9007199254740993L), (1, 9007199254740992L), (1, 0L) AS t(y, x)",
    "SELECT regr_avgy(DISTINCT y, x) AS a FROM VALUES (9007199254740993L, 1), (9007199254740992L, 1), (0L, 1) AS t(y, x)",
    "SELECT regr_count(DISTINCT y, x) AS c FROM VALUES (9007199254740993L, 1), (9007199254740992L, 1) AS t(y, x)",
    "SELECT regr_avgy(DISTINCT y, x) AS a FROM VALUES (1, 9007199254740993L), (2, 9007199254740992L) AS t(y, x)",
];

pub(super) const GROUPED: [Answer; 3] = [
    Answer {
        sql: "SELECT g, sum(b) AS s FROM VALUES (1, 2147483647), (1, 1), (2, CAST(NULL AS INT)) AS t(g, b) GROUP BY g",
        outcome: "bridged",
        names: &["g", "s"],
        types: &["int", "bigint"],
        spark: &["1|2147483648", "2|NULL"],
    },
    Answer {
        sql: "SELECT g, b, sum(b) OVER (PARTITION BY g ORDER BY b) AS s FROM VALUES (1, 2147483647), (1, 1), (2, 5) AS t(g, b)",
        outcome: "bridged",
        names: &["g", "b", "s"],
        types: &["int", "int", "bigint"],
        spark: &["1|1|1", "1|2147483647|2147483648", "2|5|5"],
    },
    Answer {
        sql: "SELECT g, b, avg(b) OVER (PARTITION BY g) AS a FROM VALUES (1, 2147483647), (1, 1), (2, 5) AS t(g, b)",
        outcome: "bridged",
        names: &["g", "b", "a"],
        types: &["int", "int", "double"],
        spark: &["1|1|1073741824.0", "1|2147483647|1073741824.0", "2|5|5.0"],
    },
];

pub(super) const AVGS: [Answer; 6] = [
    Answer {
        sql: "SELECT avg(b) AS a FROM VALUES (CAST(1 AS TINYINT)), (CAST(2 AS TINYINT)) AS t(b)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["1.5"],
    },
    Answer {
        sql: "SELECT avg(b) AS a FROM VALUES (CAST(1 AS SMALLINT)), (CAST(4 AS SMALLINT)), (CAST(NULL AS SMALLINT)) AS t(b)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["2.5"],
    },
    Answer {
        sql: "SELECT avg(k) AS a FROM l",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["2.0"],
    },
    Answer {
        sql: "SELECT avg(b) AS a FROM VALUES (9223372036854775807L), (9223372036854775807L) AS t(b)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["9.223372036854776e18"],
    },
    Answer {
        sql: "SELECT avg(b) AS a FROM VALUES (CAST(0.1 AS FLOAT)), (CAST(0.2 AS FLOAT)) AS t(b)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["0.15000000223517418"],
    },
    Answer {
        sql: "SELECT avg(b) AS a FROM VALUES (CAST(NULL AS INT)) AS t(b)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["NULL"],
    },
];

pub(super) const REGRS: [Answer; 6] = [
    Answer {
        sql: "SELECT regr_count(y, x) AS c FROM VALUES (1, 2), (2, NULL), (3, 4) AS t(y, x)",
        outcome: "bridged",
        names: &["c"],
        types: &["bigint"],
        spark: &["2"],
    },
    Answer {
        sql: "SELECT regr_avgx(y, x) AS a FROM VALUES (1, 2), (2, NULL), (3, 5) AS t(y, x)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["3.5"],
    },
    Answer {
        sql: "SELECT regr_avgy(y, x) AS a FROM VALUES (1, 2), (2, NULL), (3, 5) AS t(y, x)",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["2.0"],
    },
    Answer {
        sql: "SELECT regr_count(y, x) AS c, regr_avgx(y, x) AS ax, regr_avgy(y, x) AS ay FROM VALUES (CAST(1 AS TINYINT), 2L), (CAST(3 AS TINYINT), 9223372036854775807L) AS t(y, x)",
        outcome: "bridged",
        names: &["c", "ax", "ay"],
        types: &["bigint", "double", "double"],
        spark: &["2|4.611686018427388e18|2.0"],
    },
    Answer {
        sql: "SELECT regr_avgx(y, x) AS ax, regr_avgy(y, x) AS ay FROM VALUES (CAST(0.1 AS FLOAT), CAST(1 AS SMALLINT)), (CAST(0.2 AS FLOAT), CAST(2 AS SMALLINT)) AS t(y, x)",
        outcome: "bridged",
        names: &["ax", "ay"],
        types: &["double", "double"],
        spark: &["1.5|0.15000000223517418"],
    },
    Answer {
        sql: "SELECT regr_avgy(y, x) FROM VALUES (1, null) AS tab(y, x)",
        outcome: "bridged",
        names: &["regr_avgy(y, x)"],
        types: &["double"],
        spark: &["NULL"],
    },
];

pub(super) const LISTS: [Answer; 3] = [
    Answer {
        sql: "SELECT * FROM VALUES (1, ARRAY(1,2,3,NULL)), (2, ARRAY()), (3, NULL) AS t(i,a)",
        outcome: "bridged",
        names: &["i", "a"],
        types: &["int", "array<int>"],
        spark: &["1|[1, 2, 3, NULL]", "2|[]", "3|NULL"],
    },
    Answer {
        sql: "SELECT * FROM VALUES (array(1))",
        outcome: "bridged",
        names: &["col1"],
        types: &["array<int>"],
        spark: &["[1]"],
    },
    Answer {
        sql: "SELECT explode(array(array(1), NULL, array()))",
        outcome: "bridged",
        names: &["col"],
        types: &["array<int>"],
        spark: &["NULL", "[1]", "[]"],
    },
];

pub(super) const ONE_ARROW_TYPE: [(&str, &str, &[&str]); 3] = [
    (
        "SELECT array_contains(array(array(1), array(2)), array(2)) AS v",
        "widened|analyze|translation|v|boolean false|boolean true",
        &["true"],
    ),
    (
        "SELECT explode(array(array(1, 2), array(3))) AS x",
        "retyped|analyze|translation|x|array<int> false|array<int> true",
        &["[1, 2]", "[3]"],
    ),
    (
        "SELECT array(array(CAST(TIMESTAMP '2026-01-02 03:04:05.123456+00:00' AS TIMESTAMP_NTZ))) AS v",
        "retyped|analyze|spark_ltz_timestamp_cast|v|array<array<timestamp_ntz>> false|array<array<timestamp>> false",
        &["[[2026-01-02T03:04:05.123456Z]]"],
    ),
];

pub(super) const MIXED_ARROW_TYPES: [(&str, &str, &[&str], &str); 2] = [
    (
        "SELECT explode(array(array(1), NULL, array()))",
        "bridged",
        &["NULL", "[1]", "[]"],
        "col",
    ),
    (
        "select array_compact(array(array(1, 2, 3, null), null, array(4, null, 6)))",
        "drift retyped/analyze/translation retyped/optimize/optimize_projections",
        &["[[1, 2, 3, NULL], [4, NULL, 6]]"],
        "array_compact(array(array(1, 2, 3, NULL), NULL, array(4, NULL, 6)))",
    ),
];
