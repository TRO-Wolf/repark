use super::fixture::Answer;
use super::windows::Pinned;

pub(super) const NULLED: &str = "drift widened/analyze/repark_scalar_subquery_nullability";

pub(super) const COUNTED: &str = "drift narrowed/analyze/translation";

pub(super) const IN_LIST_SINGLE: Answer = Answer {
    sql: "SELECT 0L IN ((SELECT k FROM r WHERE k = 2)) AS r",
    outcome: "bridged",
    names: &["r"],
    types: &["boolean"],
    spark: &["false"],
};

pub(super) const SCALAR: [Answer; 27] = [
    Answer {
        sql: "SELECT (SELECT 1 WHERE false) AS r",
        outcome: NULLED,
        names: &["r"],
        types: &["int"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT k FROM r WHERE k > 100) AS s FROM l",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "int"],
        spark: &["1|NULL", "2|NULL", "2|NULL", "3|NULL", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT (SELECT x FROM VALUES (1) AS v(x) WHERE x > 5) AS r",
        outcome: NULLED,
        names: &["r"],
        types: &["int"],
        spark: &["NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k) AS c FROM l",
        outcome: COUNTED,
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["1|0", "2|1", "2|1", "3|1", "NULL|0"],
    },
    Answer {
        sql: "SELECT k, (SELECT count(*) FROM VALUES (2), (3), (CAST(NULL AS INT)) AS u(k) WHERE u.k = t.k) AS c FROM VALUES (1), (2), (CAST(NULL AS INT)) AS t(k)",
        outcome: COUNTED,
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["1|0", "2|1", "NULL|0"],
    },
    Answer {
        sql: "SELECT (SELECT count(*) FROM VALUES (1) AS v(x) WHERE v.x = o.y) AS c FROM VALUES (2) AS o(y)",
        outcome: COUNTED,
        names: &["c"],
        types: &["bigint"],
        spark: &["0"],
    },
    Answer {
        sql: "SELECT k, (SELECT count(v) + 1 FROM r WHERE r.k = l.k) AS c, (SELECT max(v) FROM r WHERE r.k = l.k) AS m FROM l",
        outcome: COUNTED,
        names: &["k", "c", "m"],
        types: &["int", "bigint", "string"],
        spark: &["1|1|NULL", "2|2|b", "2|2|b", "3|2|x", "NULL|1|NULL"],
    },
    Answer {
        sql: "SELECT k, v FROM l WHERE v <= (SELECT max(v) FROM r WHERE r.k = l.k)",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["2|b"],
    },
    Answer {
        sql: "SELECT k, v FROM l WHERE (SELECT count(*) FROM r WHERE r.k = l.k) = 0",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["1|a", "NULL|e"],
    },
    Answer {
        sql: "SELECT k, v FROM l WHERE k < (SELECT max(k) FROM r) - 1",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["1|a", "2|b", "2|c"],
    },
    Answer {
        sql: "SELECT k, count(*) AS n FROM l GROUP BY k HAVING count(*) > (SELECT count(*) FROM r WHERE k > 3)",
        outcome: "bridged",
        names: &["k", "n"],
        types: &["int", "bigint"],
        spark: &["2|2"],
    },
    Answer {
        sql: "SELECT l.k, r.v FROM l JOIN r ON l.k = r.k AND r.k < (SELECT max(k) FROM r)",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["2|b", "2|b", "3|x"],
    },
    Answer {
        sql: "SELECT (SELECT (SELECT max(x) FROM VALUES (4), (5) AS v(x)) + 1) AS r",
        outcome: "bridged",
        names: &["r"],
        types: &["int"],
        spark: &["6"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(k) FROM r WHERE r.k < (SELECT max(k) FROM l)) AS s FROM l",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "int"],
        spark: &["1|2", "2|2", "2|2", "3|2", "NULL|2"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(r.v) FROM r WHERE r.k = l.k AND r.k < (SELECT max(k) FROM r)) AS s FROM l",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|b", "2|b", "3|x", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, k - (SELECT avg(k) FROM r) AS d FROM l",
        outcome: "bridged",
        names: &["k", "d"],
        types: &["int", "double"],
        spark: &["1|-2.0", "2|-1.0", "2|-1.0", "3|0.0", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(k) FROM r) AS a, (SELECT min(k) FROM r) AS b FROM l",
        outcome: "bridged",
        names: &["k", "a", "b"],
        types: &["int", "int", "int"],
        spark: &["1|4|2", "2|4|2", "2|4|2", "3|4|2", "NULL|4|2"],
    },
    Answer {
        sql: "SELECT CASE WHEN k > 1 THEN (SELECT max(r.k) FROM r) END AS c FROM l",
        outcome: "bridged",
        names: &["c"],
        types: &["int"],
        spark: &["4", "4", "4", "NULL", "NULL"],
    },
    Answer {
        sql: "SELECT b, (SELECT count(*) FROM r WHERE r.k = t.b) AS c FROM VALUES (CAST(2 AS BIGINT)), (CAST(5 AS BIGINT)), (CAST(NULL AS BIGINT)) AS t(b)",
        outcome: COUNTED,
        names: &["b", "c"],
        types: &["bigint", "bigint"],
        spark: &["2|1", "5|0", "NULL|0"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(v) FROM r WHERE l.k = r.k) AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|b", "2|b", "3|x", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND r.v = l.v) AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|b", "2|NULL", "3|NULL", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k AND r.k > 2) AS c FROM l",
        outcome: COUNTED,
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["1|0", "2|0", "2|0", "3|1", "NULL|0"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k HAVING max(v) > 'a') AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|b", "2|b", "3|x", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k HAVING count(*) > 0) AS c FROM l",
        outcome: NULLED,
        names: &["k", "c"],
        types: &["int", "bigint"],
        spark: &["1|NULL", "2|1", "2|1", "3|1", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k HAVING min(v) > 'b') AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "string"],
        spark: &["1|NULL", "2|NULL", "2|NULL", "3|x", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, v FROM l WHERE v <= (SELECT max(v) FROM r WHERE r.k = l.k HAVING count(*) > 0)",
        outcome: "bridged",
        names: &["k", "v"],
        types: &["int", "string"],
        spark: &["2|b"],
    },
    Answer {
        sql: "SELECT k, (SELECT max(v) FROM r HAVING max(v) > 'a') AS m FROM l",
        outcome: "bridged",
        names: &["k", "m"],
        types: &["int", "string"],
        spark: &["1|y", "2|y", "2|y", "3|y", "NULL|y"],
    },
];

pub(super) const TOO_MANY: [(&str, &str); 3] = [
    (
        "SELECT (SELECT x FROM VALUES (1), (2) AS v(x)) AS r",
        "drift narrowed/analyze/translation widened/optimize/repark_scalar_subquery_guard",
    ),
    ("SELECT k, (SELECT k FROM r) AS s FROM l", "bridged"),
    (
        "SELECT k, (SELECT k FROM VALUES (1), (2) AS u(k)) AS s FROM VALUES (1), (2) AS t(k)",
        "drift narrowed/analyze/translation widened/optimize/repark_scalar_subquery_guard",
    ),
];

pub(super) const SPARK_TOO_MANY: &str = "SCALAR_SUBQUERY_TOO_MANY_ROWS";

pub(super) const STAMP: &str = "SELECT CAST((SELECT max(timestamp_seconds(e)) FROM VALUES (0), (86400), (1710052200) AS u(e)) AS STRING) AS r";

pub(super) const STAMPS: [(&str, &str); 3] = [
    ("UTC", "2024-03-10 06:30:00"),
    ("America/New_York", "2024-03-10 01:30:00"),
    ("Asia/Kolkata", "2024-03-10 12:00:00"),
];

pub(super) const HELD: [(&str, &str); 15] = [
    (
        "SELECT k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "not bridged Subquery EXISTS",
    ),
    (
        "SELECT k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "not bridged Subquery NOT EXISTS",
    ),
    (
        "SELECT k FROM l WHERE k IN (SELECT k FROM r)",
        "not bridged Subquery IN",
    ),
    (
        "SELECT k FROM l WHERE k NOT IN (SELECT k FROM r WHERE k IS NOT NULL)",
        "not bridged Subquery NOT IN",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k > l.k) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k GROUP BY r.k) AS c FROM l",
        "not bridged Subquery scalar correlated with grouping keys",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k + r.k) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k OR r.k IS NULL) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k <=> l.k) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k + 1 = l.k) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k AND r.v > l.v) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k, (SELECT count(*) FROM r WHERE r.v > l.v AND r.k = l.k) AS c FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
    (
        "SELECT k FROM l WHERE NOT (k > 2 OR EXISTS (SELECT 1 FROM r WHERE r.k = l.k))",
        "not bridged Subquery EXISTS",
    ),
    (
        "SELECT transform(array(k), x -> x + 1) AS t FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "not bridged Lambda",
    ),
    (
        "SELECT (SELECT count(*) FROM r WHERE r.k > l.k) AS c, transform(array(k), x -> x + 1) AS t FROM l",
        "not bridged Subquery scalar correlated not by equality",
    ),
];

pub(super) const UNAGGREGATED: &str = "SELECT k, (SELECT v FROM r WHERE r.k = l.k) AS s FROM l";

pub(super) const ORDERED: &str = "SELECT k FROM l ORDER BY k + (SELECT max(k) FROM r)";

pub(super) const BELOW_SET: &str = "SELECT k, (SELECT sum(c) FROM (SELECT r.k AS c FROM r WHERE r.k = l.k INTERSECT DISTINCT SELECT r.k AS c FROM r WHERE r.v = l.v)) AS s FROM l";

pub(super) const BELOW_SET_FAILS: &str =
    "bridge error Schema error: No field named \"v\". Did you mean 'k'?.";

pub(super) fn in_list_rows(ansi: bool) -> [Pinned; 4] {
    let refusal = if ansi {
        SPARK_TOO_MANY
    } else {
        "IN-LIST-SCALAR-SUBQUERY-ROWS-1"
    };
    [
        Pinned {
            sql: "SELECT id FROM range(4) WHERE id NOT IN ((SELECT id FROM range(2)))",
            outcome: NULLED,
            spark: Err(SPARK_TOO_MANY),
            today: Err(refusal),
            bridged: Ok(&["2", "3"]),
        },
        Pinned {
            sql: "SELECT id FROM range(4) WHERE id IN ((SELECT id FROM range(2)))",
            outcome: NULLED,
            spark: Err(SPARK_TOO_MANY),
            today: Err(refusal),
            bridged: Ok(&["0", "1"]),
        },
        Pinned {
            sql: "SELECT k FROM l WHERE k NOT IN ((SELECT k FROM r WHERE k > 2))",
            outcome: "bridged",
            spark: Err(SPARK_TOO_MANY),
            today: Err(refusal),
            bridged: Ok(&["1", "2", "2"]),
        },
        Pinned {
            sql: "SELECT k FROM l WHERE k IN ((SELECT k FROM r WHERE k > 2))",
            outcome: "bridged",
            spark: Err(SPARK_TOO_MANY),
            today: Err(refusal),
            bridged: Ok(&["3"]),
        },
    ]
}

pub(super) const HAVING_ZERO: [Pinned; 1] = [Pinned {
    sql: "SELECT k, (SELECT count(*) FROM r WHERE r.k = l.k HAVING count(*) = 0) AS c FROM l",
    outcome: DUPLICATE_NAMES,
    spark: Ok(&["1|0", "2|NULL", "2|NULL", "3|NULL", "NULL|0"]),
    today: Ok(&["1|0", "2|NULL", "2|NULL", "3|NULL", "NULL|0"]),
    bridged: Err(DUPLICATE_NAMES),
}];

pub(super) const DUPLICATE_NAMES: &str = "bridge error Error during planning: Projections require unique expression names but the expression \"__repark_scalar_nullable__(count(1)) AS count(1)\" at position 0 and \"count(1)\" at position 2 have the same name. Consider aliasing (\"AS\"";

pub(super) const UNEQUAL: &str = "not bridged Subquery scalar correlated not by equality";

const MATCHED: &[&str] = &["1|NULL", "2|NULL", "2|b", "3|NULL", "NULL|NULL"];

pub(super) type Depth = (&'static str, &'static str, &'static [&'static str]);

pub(super) const NESTED_AND: [Depth; 8] = [
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND r.v = l.v AND r.k = l.k) AS m FROM l",
        "bridged",
        MATCHED,
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND (r.v = l.v AND r.k = l.k)) AS m FROM l",
        "bridged",
        MATCHED,
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND r.v = l.v AND r.k = l.k AND r.v = l.v) AS m FROM l",
        "bridged",
        MATCHED,
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND (r.v = l.v AND (r.k = l.k AND r.v = l.v))) AS m FROM l",
        "bridged",
        MATCHED,
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k > l.k AND r.v = l.v AND r.k = l.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND (r.v = l.v AND r.k > l.k)) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.v > l.v AND r.k = l.k AND r.v = l.v AND r.k = l.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = l.k AND (r.v = l.v AND (r.k = l.k AND r.v > l.v))) AS m FROM l",
        UNEQUAL,
        &[],
    ),
];

pub(super) const DEEP_SIDES: [Depth; 7] = [
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = (l.k + r.k) + 1) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = ((l.k + r.k) + 1) + 1) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE (l.k + r.k) + 1 = r.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE ((l.k + r.k) + 1) + 1 = r.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE (r.k + 1) + 1 = l.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE ((r.k + 1) + 1) + 1 = l.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE r.k = (l.k + 1) + 1) AS m FROM l",
        "bridged",
        &["1|x", "2|y", "2|y", "3|NULL", "NULL|NULL"],
    ),
];

pub(super) const CAST_OF_CAST: [Depth; 3] = [
    (
        "SELECT k, (SELECT max(v) FROM r WHERE CAST(CAST(r.k AS BIGINT) AS DOUBLE) = l.k) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE l.k = CAST(CAST(r.k AS BIGINT) AS DOUBLE)) AS m FROM l",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT k, (SELECT max(v) FROM r WHERE CAST(r.k AS BIGINT) = l.k) AS m FROM l",
        "bridged",
        &["1|NULL", "2|b", "2|b", "3|x", "NULL|NULL"],
    ),
];

pub(super) const INNER_FIELD: [Depth; 2] = [
    (
        "SELECT id, (SELECT max(u.k) FROM ice.ns.t u WHERE u.st.x = t.k) AS m FROM ice.ns.t t",
        UNEQUAL,
        &[],
    ),
    (
        "SELECT id, (SELECT max(u.k) FROM ice.ns.t u WHERE t.k = u.st.x) AS m FROM ice.ns.t t",
        UNEQUAL,
        &[],
    ),
];

pub(super) const OUTER_FIELD: [&str; 2] = [
    "SELECT i, (SELECT max(r.v) FROM r WHERE r.k = o.s.f) AS m FROM VALUES (1, named_struct('f', 2)), (2, named_struct('f', 3)), (3, named_struct('f', CAST(NULL AS INT))) AS o(i, s)",
    "SELECT i, (SELECT max(r.v) FROM r WHERE o.s.f = r.k) AS m FROM VALUES (1, named_struct('f', 2)), (2, named_struct('f', 3)), (3, named_struct('f', CAST(NULL AS INT))) AS o(i, s)",
];

pub(super) const OUTER_FIELD_SPARK: [&str; 3] = ["1|b", "2|x", "3|NULL"];

pub(super) const OUTER_FIELD_TODAY: &str =
    "Nested identifiers are not yet supported for OuterReferenceColumn o.s";

pub(super) const IN_WINDOW: [&str; 2] = [
    "SELECT k, sum(k) OVER (PARTITION BY (SELECT max(r.k) FROM r WHERE r.k = l.k)) AS w FROM l",
    "SELECT k, sum(k) OVER (ORDER BY (SELECT max(r.k) FROM r WHERE r.k = l.k)) AS w FROM l",
];

pub(super) const IN_WINDOW_UNBOUND: &str = "binds: [REPARK_NOT_SUPPORTED_YET] The new analyzer does not bind a scalar, EXISTS or IN subquery with an outer reference outside a WHERE or an ungrouped select list yet";
