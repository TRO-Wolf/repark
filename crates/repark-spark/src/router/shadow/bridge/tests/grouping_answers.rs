use super::fixture::Answer;

macro_rules! s {
    () => {
        "(SELECT g, h, CAST(x AS BIGINT) AS b, CAST(y AS DOUBLE) AS d FROM VALUES ('a', 1, 10, 1.5), ('a', 2, 20, 2.5), ('b', 1, NULL, 3.5), ('b', 1, 5, NULL), (NULL, 2, 7, 7.0) AS v(g, h, x, y)) s"
    };
}

pub(super) use s;

pub(super) const SETS: [Answer; 6] = [
    Answer {
        sql: concat!(
            "SELECT g, h, sum(b) AS s, grouping_id() AS gid FROM ",
            s!(),
            " GROUP BY GROUPING SETS ((g), (g, h), ())"
        ),
        outcome: "bridged",
        names: &["g", "h", "s", "gid"],
        types: &["string", "int", "bigint", "bigint"],
        spark: &[
            "NULL|2|7|0",
            "NULL|NULL|42|3",
            "NULL|NULL|7|1",
            "a|1|10|0",
            "a|2|20|0",
            "a|NULL|30|1",
            "b|1|5|0",
            "b|NULL|5|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT g, h, sum(d) AS s, grouping_id(g, h) AS gid FROM ",
            s!(),
            " GROUP BY CUBE(g, h)"
        ),
        outcome: "bridged",
        names: &["g", "h", "s", "gid"],
        types: &["string", "int", "double", "bigint"],
        spark: &[
            "NULL|1|5.0|2",
            "NULL|2|7.0|0",
            "NULL|2|9.5|2",
            "NULL|NULL|14.5|3",
            "NULL|NULL|7.0|1",
            "a|1|1.5|0",
            "a|2|2.5|0",
            "a|NULL|4.0|1",
            "b|1|3.5|0",
            "b|NULL|3.5|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT g, h, max(d) AS m, grouping_id() AS gid FROM ",
            s!(),
            " GROUP BY GROUPING SETS ((g), (g, h), (h, g))"
        ),
        outcome: "bridged",
        names: &["g", "h", "m", "gid"],
        types: &["string", "int", "double", "bigint"],
        spark: &[
            "NULL|2|7.0|0",
            "NULL|2|7.0|0",
            "NULL|NULL|7.0|1",
            "a|1|1.5|0",
            "a|1|1.5|0",
            "a|2|2.5|0",
            "a|2|2.5|0",
            "a|NULL|2.5|1",
            "b|1|3.5|0",
            "b|1|3.5|0",
            "b|NULL|3.5|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT g, sum(b) AS s FROM ",
            s!(),
            " GROUP BY ROLLUP(g) HAVING sum(b) > 10"
        ),
        outcome: "bridged",
        names: &["g", "s"],
        types: &["string", "bigint"],
        spark: &["NULL|42", "a|30"],
    },
    Answer {
        sql: concat!(
            "SELECT upper(g) AS u, concat(g, '!') AS g1, h, sum(b) AS s FROM ",
            s!(),
            " GROUP BY ROLLUP(g, h)"
        ),
        outcome: "bridged",
        names: &["u", "g1", "h", "s"],
        types: &["string", "string", "int", "bigint"],
        spark: &[
            "A|a!|1|10",
            "A|a!|2|20",
            "A|a!|NULL|30",
            "B|b!|1|5",
            "B|b!|NULL|5",
            "NULL|NULL|2|7",
            "NULL|NULL|NULL|42",
            "NULL|NULL|NULL|7",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT h, g, count(b) AS c FROM ",
            s!(),
            " GROUP BY GROUPING SETS ((h), (g, h))"
        ),
        outcome: "drift widened/analyze/translation",
        names: &["h", "g", "c"],
        types: &["int", "string", "bigint"],
        spark: &[
            "1|NULL|2", "1|a|1", "1|b|1", "2|NULL|1", "2|NULL|2", "2|a|1",
        ],
    },
];

pub(super) const IDS: [Answer; 4] = [
    Answer {
        sql: concat!(
            "SELECT g, h, count(*) AS c, grouping(g) AS gg, grouping(h) AS gh FROM ",
            s!(),
            " GROUP BY ROLLUP(g, h)"
        ),
        outcome: "bridged",
        names: &["g", "h", "c", "gg", "gh"],
        types: &["string", "int", "bigint", "tinyint", "tinyint"],
        spark: &[
            "NULL|2|1|0|0",
            "NULL|NULL|1|0|1",
            "NULL|NULL|5|1|1",
            "a|1|1|0|0",
            "a|2|1|0|0",
            "a|NULL|2|0|1",
            "b|1|2|0|0",
            "b|NULL|2|0|1",
        ],
    },
    Answer {
        sql: concat!(
            "SELECT g, sum(b) AS s, grouping(g) AS gg FROM ",
            s!(),
            " GROUP BY GROUPING SETS (g)"
        ),
        outcome: "bridged",
        names: &["g", "s", "gg"],
        types: &["string", "bigint", "tinyint"],
        spark: &["NULL|7|0", "a|30|0", "b|5|0"],
    },
    Answer {
        sql: concat!(
            "SELECT g, h, count(*) AS c, grouping_id() AS gid FROM ",
            s!(),
            " GROUP BY CUBE(g, h) HAVING grouping_id() > 0 ORDER BY gid, h DESC, g LIMIT 4"
        ),
        outcome: "bridged",
        names: &["g", "h", "c", "gid"],
        types: &["string", "int", "bigint", "bigint"],
        spark: &["NULL|2|2|2", "NULL|NULL|1|1", "a|NULL|2|1", "b|NULL|2|1"],
    },
    Answer {
        sql: "SELECT c1, sum(c2) AS s, grouping(c1) AS gc FROM (VALUES ('x', 10L, 0), ('y', 20L, 0)) AS t (c1, c2, c3) GROUP BY GROUPING SETS (c1)",
        outcome: "drift widened/analyze/translation",
        names: &["c1", "s", "gc"],
        types: &["string", "bigint", "tinyint"],
        spark: &["x|10|0", "y|20|0"],
    },
];
