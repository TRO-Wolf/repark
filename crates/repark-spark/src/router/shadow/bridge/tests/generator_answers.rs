use super::fixture::Answer;

macro_rules! g {
    () => {
        "VALUES (1, CAST(array(10, 20) AS ARRAY<INT>), CAST(map('x', 1, 'y', 2) AS MAP<STRING, INT>)), (2, CAST(array(30, NULL) AS ARRAY<INT>), CAST(map('z', NULL) AS MAP<STRING, INT>)), (3, CAST(array() AS ARRAY<INT>), CAST(map() AS MAP<STRING, INT>)), (4, CAST(NULL AS ARRAY<INT>), CAST(NULL AS MAP<STRING, INT>)) AS g(i, a, m)"
    };
}

pub(super) use g;

pub(super) const RANGES: [Answer; 12] = [
    Answer {
        sql: "SELECT id FROM range(3)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["0", "1", "2"],
    },
    Answer {
        sql: "SELECT id FROM range(2, 5)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["2", "3", "4"],
    },
    Answer {
        sql: "SELECT id FROM range(10, 0, -3)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["1", "10", "4", "7"],
    },
    Answer {
        sql: "SELECT id FROM range(0, 6, 2, 2)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["0", "2", "4"],
    },
    Answer {
        sql: "SELECT count(*) AS c, max(id) AS m FROM range(5, 2)",
        outcome: "bridged",
        names: &["c", "m"],
        types: &["bigint", "bigint"],
        spark: &["0|NULL"],
    },
    Answer {
        sql: "SELECT count(*) AS c FROM range(0, 10, -1)",
        outcome: "bridged",
        names: &["c"],
        types: &["bigint"],
        spark: &["0"],
    },
    Answer {
        sql: "SELECT r.id FROM range(3) AS r",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["0", "1", "2"],
    },
    Answer {
        sql: "SELECT * FROM range(1, 6) EXCEPT SELECT * FROM range(1, 4)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["4", "5"],
    },
    Answer {
        sql: "SELECT * FROM range(1, 3) UNION ALL SELECT * FROM range(5, 6)",
        outcome: "bridged",
        names: &["id"],
        types: &["bigint"],
        spark: &["1", "2", "5"],
    },
    Answer {
        sql: "SELECT a.id AS x, b.id AS y FROM range(3) a JOIN range(1, 4) b ON a.id + 1 = b.id",
        outcome: "bridged",
        names: &["x", "y"],
        types: &["bigint", "bigint"],
        spark: &["0|1", "1|2", "2|3"],
    },
    Answer {
        sql: "SELECT k, id FROM l, range(2) WHERE k IS NOT NULL",
        outcome: "bridged",
        names: &["k", "id"],
        types: &["int", "bigint"],
        spark: &["1|0", "1|1", "2|0", "2|0", "2|1", "2|1", "3|0", "3|1"],
    },
    Answer {
        sql: "SELECT sum(id) AS s, count(*) AS c FROM range(1, 101)",
        outcome: "bridged",
        names: &["s", "c"],
        types: &["bigint", "bigint"],
        spark: &["5050|100"],
    },
];

pub(super) const EXPLODES: [Answer; 12] = [
    Answer {
        sql: concat!("SELECT i, explode(a) AS e FROM ", g!()),
        outcome: "bridged",
        names: &["i", "e"],
        types: &["int", "int"],
        spark: &["1|10", "1|20", "2|30", "2|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, explode_outer(a) AS e FROM ", g!()),
        outcome: "bridged",
        names: &["i", "e"],
        types: &["int", "int"],
        spark: &["1|10", "1|20", "2|30", "2|NULL", "3|NULL", "4|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, posexplode(a) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "pos", "col"],
        types: &["int", "int", "int"],
        spark: &["1|0|10", "1|1|20", "2|0|30", "2|1|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, posexplode_outer(a) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "pos", "col"],
        types: &["int", "int", "int"],
        spark: &[
            "1|0|10",
            "1|1|20",
            "2|0|30",
            "2|1|NULL",
            "3|NULL|NULL",
            "4|NULL|NULL",
        ],
    },
    Answer {
        sql: concat!("SELECT i, explode(m) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "key", "value"],
        types: &["int", "string", "int"],
        spark: &["1|x|1", "1|y|2", "2|z|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, explode_outer(m) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "key", "value"],
        types: &["int", "string", "int"],
        spark: &["1|x|1", "1|y|2", "2|z|NULL", "3|NULL|NULL", "4|NULL|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, posexplode(m) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "pos", "key", "value"],
        types: &["int", "int", "string", "int"],
        spark: &["1|0|x|1", "1|1|y|2", "2|0|z|NULL"],
    },
    Answer {
        sql: concat!("SELECT i, posexplode_outer(m) FROM ", g!()),
        outcome: "bridged",
        names: &["i", "pos", "key", "value"],
        types: &["int", "int", "string", "int"],
        spark: &[
            "1|0|x|1",
            "1|1|y|2",
            "2|0|z|NULL",
            "3|NULL|NULL|NULL",
            "4|NULL|NULL|NULL",
        ],
    },
    Answer {
        sql: "SELECT explode(array(1, 2)) AS x",
        outcome: "drift widened/analyze/translation",
        names: &["x"],
        types: &["int"],
        spark: &["1", "2"],
    },
    Answer {
        sql: "SELECT explode(sequence(1, 3)) AS s",
        outcome: "bridged",
        names: &["s"],
        types: &["int"],
        spark: &["1", "2", "3"],
    },
    Answer {
        sql: concat!(
            "SELECT e, count(*) AS c FROM (SELECT explode(a) AS e FROM ",
            g!(),
            ") x GROUP BY e"
        ),
        outcome: "bridged",
        names: &["e", "c"],
        types: &["int", "bigint"],
        spark: &["10|1", "20|1", "30|1", "NULL|1"],
    },
    Answer {
        sql: concat!(
            "SELECT i, e FROM (SELECT i, explode_outer(a) AS e FROM ",
            g!(),
            ") x WHERE e IS NULL OR e > 15 ORDER BY i"
        ),
        outcome: "bridged",
        names: &["i", "e"],
        types: &["int", "int"],
        spark: &["1|20", "2|30", "2|NULL", "3|NULL", "4|NULL"],
    },
];

pub(super) const OTHERS: [Answer; 6] = [
    Answer {
        sql: "SELECT inline(array(named_struct('a', 1, 'b', 'x'), named_struct('a', 2, 'b', CAST(NULL AS STRING))))",
        outcome: "drift widened/analyze/translation",
        names: &["a", "b"],
        types: &["int", "string"],
        spark: &["1|x", "2|NULL"],
    },
    Answer {
        sql: "SELECT inline_outer(CAST(array() AS ARRAY<STRUCT<a: INT, b: STRING>>))",
        outcome: "bridged",
        names: &["a", "b"],
        types: &["int", "string"],
        spark: &["NULL|NULL"],
    },
    Answer {
        sql: "SELECT stack(2, 1, 2) AS s",
        outcome: "bridged",
        names: &["s"],
        types: &["int"],
        spark: &["1", "2"],
    },
    Answer {
        sql: "SELECT stack(3, 1, 'a', 2, 'b')",
        outcome: "bridged",
        names: &["col0", "col1"],
        types: &["int", "string"],
        spark: &["1|a", "2|b", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT json_tuple('{\"a\":1,\"b\":\"x\"}', 'a', 'b', 'c')",
        outcome: "bridged",
        names: &["c0", "c1", "c2"],
        types: &["string", "string", "string"],
        spark: &["1|x|NULL"],
    },
    Answer {
        sql: "SELECT k, json_tuple(j, 'a') FROM (SELECT k, concat('{\"a\":', k, '}') AS j FROM l) x",
        outcome: "bridged",
        names: &["k", "c0"],
        types: &["int", "string"],
        spark: &["1|1", "2|2", "2|2", "3|3", "NULL|NULL"],
    },
];
