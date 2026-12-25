use super::fixture::Answer;

macro_rules! w {
    () => {
        "(SELECT i, g, o, i % 2 AS h, CAST(x AS BIGINT) AS b, CAST(y AS DOUBLE) AS d FROM VALUES (1, 'a', 1, 10, 1.5), (2, 'a', 2, NULL, 2.5), (3, 'a', 2, 30, NULL), (4, 'a', 4, 40, 4.0), (5, 'b', 1, 5, 0.5), (6, 'b', NULL, 7, 7.0), (7, 'b', 3, NULL, NULL), (8, NULL, 5, 9, 9.0) AS v(i, g, o, x, y)) w"
    };
}

pub(super) use w;

pub(super) const RANKING: [Answer; 5] = [
    Answer {
        sql: concat!(
            "SELECT i, row_number() OVER (ORDER BY i) AS rn, rank() OVER (ORDER BY o) AS rk, dense_rank() OVER (ORDER BY o) AS dr, percent_rank() OVER (ORDER BY o) AS pr, cume_dist() OVER (ORDER BY o) AS cd, ntile(3) OVER (ORDER BY i) AS nt FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "rn", "rk", "dr", "pr", "cd", "nt"],
        types: &["int", "int", "int", "int", "double", "double", "int"],
        spark: &[
            "1|1|2|2|0.14285714285714285|0.375|1",
            "2|2|4|3|0.42857142857142855|0.625|1",
            "3|3|4|3|0.42857142857142855|0.625|1",
            "4|4|7|5|0.8571428571428571|0.875|2",
            "5|5|2|2|0.14285714285714285|0.375|2",
            "6|6|1|1|0.0|0.125|2",
            "7|7|6|4|0.7142857142857143|0.75|3",
            "8|8|8|6|1.0|1.0|3",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, rank() OVER (PARTITION BY g ORDER BY o DESC) AS rk, row_number() OVER (PARTITION BY g ORDER BY o DESC, i) AS rn, ntile(2) OVER (PARTITION BY g ORDER BY i) AS nt FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "rk", "rn", "nt"],
        types: &["int", "int", "int", "int"],
        spark: &[
            "1|4|4|1", "2|2|2|1", "3|2|3|2", "4|1|1|2", "5|2|2|1", "6|3|3|1", "7|1|1|2", "8|1|1|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, row_number() OVER (PARTITION BY g, h ORDER BY i) AS rn, count(*) OVER (PARTITION BY g, h) AS c FROM ",
            w!()
        ),
        outcome: "drift narrowed/optimize/optimize_projections",
        names: &["i", "rn", "c"],
        types: &["int", "int", "bigint"],
        spark: &[
            "1|1|2", "2|1|2", "3|2|2", "4|2|2", "5|1|2", "6|1|1", "7|2|2", "8|1|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, rank() OVER (ORDER BY o ASC NULLS LAST) AS a1, rank() OVER (ORDER BY o DESC NULLS FIRST) AS a2, dense_rank() OVER (ORDER BY o DESC) AS a3 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "a1", "a2", "a3"],
        types: &["int", "int", "int", "int"],
        spark: &[
            "1|1|7|5", "2|3|5|4", "3|3|5|4", "4|6|3|2", "5|1|7|5", "6|8|1|6", "7|5|4|3", "8|7|2|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, percent_rank() OVER (PARTITION BY g ORDER BY d) AS pr, cume_dist() OVER (PARTITION BY g ORDER BY d DESC) AS cd FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "pr", "cd"],
        types: &["int", "double", "double"],
        spark: &[
            "1|0.3333333333333333|0.75",
            "2|0.6666666666666666|0.5",
            "3|0.0|1.0",
            "4|1.0|0.25",
            "5|0.5|0.6666666666666666",
            "6|1.0|0.3333333333333333",
            "7|0.0|1.0",
            "8|0.0|1.0",
        ],
    },
];

pub(super) const OFFSETS: [Answer; 3] = [
    Answer {
        sql: concat!(
            "SELECT i, lag(b) OVER (ORDER BY i) AS l1, lag(b, 2) OVER (ORDER BY i) AS l2, lag(b, 2, -1) OVER (ORDER BY i) AS l3, lead(b) OVER (ORDER BY i) AS d1, lead(b, 2) OVER (ORDER BY i) AS d2, lead(b, 3, 0) OVER (ORDER BY i) AS d3 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "l1", "l2", "l3", "d1", "d2", "d3"],
        types: &[
            "int", "bigint", "bigint", "bigint", "bigint", "bigint", "bigint",
        ],
        spark: &[
            "1|NULL|NULL|-1|NULL|30|40",
            "2|10|NULL|-1|30|40|5",
            "3|NULL|10|10|40|5|7",
            "4|30|NULL|NULL|5|7|NULL",
            "5|40|30|30|7|NULL|9",
            "6|5|40|40|NULL|9|0",
            "7|7|5|5|9|NULL|0",
            "8|NULL|7|7|NULL|NULL|0",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, lag(g, 1, 'z') OVER (PARTITION BY h ORDER BY i) AS l, lead(g) OVER (PARTITION BY h ORDER BY i) AS d FROM ",
            w!()
        ),
        outcome: "drift narrowed/optimize/optimize_projections",
        names: &["i", "l", "d"],
        types: &["int", "string", "string"],
        spark: &[
            "1|z|a", "2|z|a", "3|a|b", "4|a|b", "5|a|b", "6|a|NULL", "7|b|NULL", "8|b|NULL",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, lag(b, -1) OVER (ORDER BY i) AS x, lead(b, -2) OVER (ORDER BY i) AS y, lag(b, 0) OVER (ORDER BY i) AS z FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "x", "y", "z"],
        types: &["int", "bigint", "bigint", "bigint"],
        spark: &[
            "1|NULL|NULL|10",
            "2|30|NULL|NULL",
            "3|40|10|30",
            "4|5|NULL|40",
            "5|7|30|5",
            "6|NULL|40|7",
            "7|9|5|NULL",
            "8|NULL|7|9",
        ],
    },
];

pub(super) const VALUES: [Answer; 4] = [
    Answer {
        sql: concat!(
            "SELECT i, first_value(b) OVER (PARTITION BY g ORDER BY i) AS f, last_value(b) OVER (PARTITION BY g ORDER BY i) AS l, nth_value(b, 2) OVER (PARTITION BY g ORDER BY i) AS n FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "f", "l", "n"],
        types: &["int", "bigint", "bigint", "bigint"],
        spark: &[
            "1|10|10|NULL",
            "2|10|NULL|NULL",
            "3|10|30|NULL",
            "4|10|40|NULL",
            "5|5|5|NULL",
            "6|5|7|7",
            "7|5|NULL|7",
            "8|9|9|NULL",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, first_value(b) IGNORE NULLS OVER (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS f, last_value(d) IGNORE NULLS OVER (ORDER BY i) AS l, nth_value(b, 2) IGNORE NULLS OVER (ORDER BY i) AS n FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "f", "l", "n"],
        types: &["int", "bigint", "double", "bigint"],
        spark: &[
            "1|30|1.5|NULL",
            "2|30|2.5|NULL",
            "3|40|2.5|30",
            "4|5|4.0|30",
            "5|7|0.5|30",
            "6|9|7.0|30",
            "7|9|7.0|30",
            "8|NULL|9.0|30",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, first_value(b) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS f, last_value(b) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS l FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "f", "l"],
        types: &["int", "bigint", "bigint"],
        spark: &[
            "1|10|9", "2|10|9", "3|NULL|9", "4|30|9", "5|40|9", "6|5|9", "7|7|9", "8|NULL|9",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, nth_value(d, 3) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n, nth_value(b, 1) OVER (PARTITION BY g ORDER BY i DESC) AS n1 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "n", "n1"],
        types: &["int", "double", "bigint"],
        spark: &[
            "1|NULL|40",
            "2|NULL|40",
            "3|NULL|40",
            "4|NULL|40",
            "5|NULL|NULL",
            "6|NULL|NULL",
            "7|NULL|NULL",
            "8|NULL|9",
        ],
    },
];

pub(super) const AGGREGATES: [Answer; 5] = [
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (PARTITION BY g) AS s, count(b) OVER (PARTITION BY g) AS c, min(d) OVER (PARTITION BY g) AS mn, max(b) OVER (PARTITION BY g) AS mx, avg(d) OVER (PARTITION BY g) AS av FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "s", "c", "mn", "mx", "av"],
        types: &["int", "bigint", "bigint", "double", "bigint", "double"],
        spark: &[
            "1|80|3|1.5|40|2.6666666666666665",
            "2|80|3|1.5|40|2.6666666666666665",
            "3|80|3|1.5|40|2.6666666666666665",
            "4|80|3|1.5|40|2.6666666666666665",
            "5|12|2|0.5|7|3.75",
            "6|12|2|0.5|7|3.75",
            "7|12|2|0.5|7|3.75",
            "8|9|1|9.0|9|9.0",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (ORDER BY o) AS s, count(*) OVER (ORDER BY o) AS c, avg(d) OVER (ORDER BY o) AS av, max(g) OVER (ORDER BY o) AS mg FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "s", "c", "av", "mg"],
        types: &["int", "bigint", "bigint", "double", "string"],
        spark: &[
            "1|22|3|3.0|b",
            "2|52|5|2.875|b",
            "3|52|5|2.875|b",
            "4|92|7|3.1|b",
            "5|22|3|3.0|b",
            "6|7|1|7.0|b",
            "7|52|6|2.875|b",
            "8|101|8|4.083333333333333|b",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER () AS s, count(*) OVER () AS c, max(d) OVER () AS mx FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "s", "c", "mx"],
        types: &["int", "bigint", "bigint", "double"],
        spark: &[
            "1|101|8|9.0",
            "2|101|8|9.0",
            "3|101|8|9.0",
            "4|101|8|9.0",
            "5|101|8|9.0",
            "6|101|8|9.0",
            "7|101|8|9.0",
            "8|101|8|9.0",
        ],
    },
    Answer {
        sql: "SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn, count(k) OVER (PARTITION BY v) AS c FROM l",
        outcome: "bridged",
        names: &["k", "v", "rn", "c"],
        types: &["int", "string", "int", "bigint"],
        spark: &["1|a|1|1", "2|b|1|1", "2|c|2|1", "3|NULL|1|1", "NULL|e|1|0"],
    },
    Answer {
        sql: concat!(
            "SELECT i, min(o) OVER (PARTITION BY h) AS mn, max(o) OVER (PARTITION BY h ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS mx, count(o) OVER (ORDER BY o) AS c FROM ",
            w!()
        ),
        outcome: "drift narrowed/optimize/optimize_projections",
        names: &["i", "mn", "mx", "c"],
        types: &["int", "int", "int", "bigint"],
        spark: &[
            "1|1|2|2", "2|2|4|4", "3|1|2|4", "4|2|4|6", "5|1|3|2", "6|2|5|0", "7|1|3|5", "8|2|5|7",
        ],
    },
];

pub(super) const EMPTY_BETWEEN: Answer = Answer {
    sql: concat!(
        "SELECT i, sum(d) OVER (ORDER BY o DESC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS r1, sum(d) OVER (ORDER BY o RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS r2 FROM ",
        w!()
    ),
    outcome: "bridged",
    names: &["i", "r1", "r2"],
    types: &["int", "double", "double"],
    spark: &[
        "1|2.5|11.5",
        "2|4.0|11.5",
        "3|4.0|11.5",
        "4|9.0|24.5",
        "5|2.5|11.5",
        "6|7.0|7.0",
        "7|13.0|15.5",
        "8|NULL|24.5",
    ],
};

pub(super) const FRAMES: [Answer; 5] = [
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a1, sum(b) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS a2, sum(b) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a3, sum(b) OVER (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS a4, count(b) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS a5 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "a1", "a2", "a3", "a4", "a5"],
        types: &["int", "bigint", "bigint", "bigint", "bigint", "bigint"],
        spark: &[
            "1|10|NULL|101|30|0",
            "2|10|10|91|70|1",
            "3|30|10|91|45|1",
            "4|70|40|61|12|1",
            "5|45|80|21|7|2",
            "6|12|85|16|9|2",
            "7|7|92|9|9|2",
            "8|9|92|9|NULL|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS r1, sum(b) OVER (ORDER BY o RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) AS r2, count(*) OVER (ORDER BY o DESC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS r3, sum(b) OVER (ORDER BY o RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS r4 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "r1", "r2", "r3", "r4"],
        types: &["int", "bigint", "bigint", "bigint", "bigint"],
        spark: &[
            "1|15|45|4|101",
            "2|45|30|5|101",
            "3|45|30|5|101",
            "4|40|49|3|101",
            "5|15|45|4|101",
            "6|7|7|1|101",
            "7|30|40|4|101",
            "8|49|9|2|101",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, sum(d) OVER (ORDER BY b RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING) AS r1, count(*) OVER (PARTITION BY g ORDER BY d RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS r2 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "r1", "r2"],
        types: &["int", "double", "bigint"],
        spark: &[
            "1|18.0|1", "2|2.5|2", "3|NULL|1", "4|4.0|2", "5|18.0|1", "6|18.0|1", "7|2.5|1",
            "8|18.0|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (ORDER BY i ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS a1, sum(b) OVER (ORDER BY i DESC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS a2 FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "a1", "a2"],
        types: &["int", "bigint", "bigint"],
        spark: &[
            "1|91|10",
            "2|61|40",
            "3|21|70",
            "4|16|75",
            "5|9|52",
            "6|9|12",
            "7|NULL|16",
            "8|NULL|9",
        ],
    },
    EMPTY_BETWEEN,
];

pub(super) const PLACES: [Answer; 4] = [
    Answer {
        sql: concat!(
            "SELECT i, sum(b) OVER (PARTITION BY g ORDER BY i) AS a, sum(b) OVER (PARTITION BY h ORDER BY i DESC) AS c, row_number() OVER (ORDER BY i DESC) AS rn FROM ",
            w!()
        ),
        outcome: "drift narrowed/optimize/optimize_projections",
        names: &["i", "a", "c", "rn"],
        types: &["int", "bigint", "bigint", "int"],
        spark: &[
            "1|10|45|8",
            "2|10|56|7",
            "3|40|35|6",
            "4|80|56|5",
            "5|5|5|4",
            "6|12|16|3",
            "7|12|NULL|2",
            "8|9|9|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT g, sum(b) AS s, rank() OVER (ORDER BY sum(b)) AS rk, sum(sum(b)) OVER (ORDER BY g) AS run FROM ",
            w!(),
            " GROUP BY g"
        ),
        outcome: "bridged",
        names: &["g", "s", "rk", "run"],
        types: &["string", "bigint", "int", "bigint"],
        spark: &["NULL|9|1|9", "a|80|3|89", "b|12|2|101"],
    },
    Answer {
        sql: concat!(
            "SELECT i, rank() OVER (ORDER BY o) + 1 AS r, b - lag(b) OVER (ORDER BY i) AS diff, CASE WHEN row_number() OVER (PARTITION BY g ORDER BY i) = 1 THEN 'first' ELSE 'other' END AS f FROM ",
            w!()
        ),
        outcome: "bridged",
        names: &["i", "r", "diff", "f"],
        types: &["int", "int", "bigint", "string"],
        spark: &[
            "1|3|NULL|first",
            "2|5|NULL|other",
            "3|5|NULL|other",
            "4|8|10|other",
            "5|3|-35|first",
            "6|2|2|other",
            "7|7|NULL|other",
            "8|9|NULL|first",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT i, row_number() OVER (ORDER BY i DESC) AS rn FROM ",
            w!(),
            " ORDER BY rn LIMIT 3"
        ),
        outcome: "bridged",
        names: &["i", "rn"],
        types: &["int", "int"],
        spark: &["6|3", "7|2", "8|1"],
    },
];
