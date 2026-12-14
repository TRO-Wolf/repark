use super::fixture::{Answer, Fixture, expect, fixture, mismatches, refused};

const EXTRACTS: [Answer; 7] = [
    Answer {
        sql: "SELECT extract(YEAR FROM d) AS y, extract(YEAROFWEEK FROM d) AS yw, extract(QUARTER FROM d) AS q, extract(MONTH FROM d) AS mo, extract(WEEK FROM d) AS w, extract(DAY FROM d) AS dd, extract(DAYOFWEEK FROM d) AS dw, extract(DAYOFWEEK_ISO FROM d) AS dwi, extract(DOY FROM d) AS dy FROM VALUES (DATE '2024-03-05'), (DATE '2021-01-01'), (CAST(NULL AS DATE)) AS t(d)",
        outcome: "bridged",
        names: &["y", "yw", "q", "mo", "w", "dd", "dw", "dwi", "dy"],
        types: &[
            "int", "int", "int", "int", "int", "int", "int", "int", "int",
        ],
        spark: &[
            "2021|2020|1|1|53|1|6|5|1",
            "2024|2024|1|3|10|5|3|2|65",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ],
    },
    Answer {
        sql: "SELECT extract(YEAR FROM ts) AS y, extract(YEAROFWEEK FROM ts) AS yw, extract(QUARTER FROM ts) AS q, extract(MONTH FROM ts) AS mo, extract(WEEK FROM ts) AS w, extract(DAY FROM ts) AS dd, extract(DAYOFWEEK FROM ts) AS dw, extract(DAYOFWEEK_ISO FROM ts) AS dwi, extract(DOY FROM ts) AS dy, extract(HOUR FROM ts) AS h, extract(MINUTE FROM ts) AS mi FROM VALUES (TIMESTAMP '2024-03-05 01:02:03.5'), (TIMESTAMP '2021-01-01 23:59:59'), (CAST(NULL AS TIMESTAMP)) AS t(ts)",
        outcome: "bridged",
        names: &[
            "y", "yw", "q", "mo", "w", "dd", "dw", "dwi", "dy", "h", "mi",
        ],
        types: &[
            "int", "int", "int", "int", "int", "int", "int", "int", "int", "int", "int",
        ],
        spark: &[
            "2021|2020|1|1|53|1|6|5|1|23|59",
            "2024|2024|1|3|10|5|3|2|65|1|2",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ],
    },
    Answer {
        sql: "SELECT extract(YEAR FROM ts) AS y, extract(YEAROFWEEK FROM ts) AS yw, extract(QUARTER FROM ts) AS q, extract(MONTH FROM ts) AS mo, extract(WEEK FROM ts) AS w, extract(DAY FROM ts) AS dd, extract(DAYOFWEEK FROM ts) AS dw, extract(DAYOFWEEK_ISO FROM ts) AS dwi, extract(DOY FROM ts) AS dy, extract(HOUR FROM ts) AS h, extract(MINUTE FROM ts) AS mi FROM VALUES (TIMESTAMP_NTZ '2024-03-05 01:02:03.5'), (TIMESTAMP_NTZ '2021-01-01 23:59:59'), (CAST(NULL AS TIMESTAMP_NTZ)) AS t(ts)",
        outcome: "bridged",
        names: &[
            "y", "yw", "q", "mo", "w", "dd", "dw", "dwi", "dy", "h", "mi",
        ],
        types: &[
            "int", "int", "int", "int", "int", "int", "int", "int", "int", "int", "int",
        ],
        spark: &[
            "2021|2020|1|1|53|1|6|5|1|23|59",
            "2024|2024|1|3|10|5|3|2|65|1|2",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ],
    },
    Answer {
        sql: "SELECT extract(Y FROM ts) AS a, extract(YRS FROM ts) AS b, extract(QTR FROM ts) AS c, extract(MON FROM ts) AS e, extract(W FROM ts) AS f, extract(D FROM ts) AS g, extract(DOW FROM ts) AS h, extract(DOW_ISO FROM ts) AS i, extract(H FROM ts) AS j, extract(M FROM ts) AS k FROM VALUES (TIMESTAMP '2024-03-05 01:02:03.5'), (CAST(NULL AS TIMESTAMP)) AS t(ts)",
        outcome: "bridged",
        names: &["a", "b", "c", "e", "f", "g", "h", "i", "j", "k"],
        types: &[
            "int", "int", "int", "int", "int", "int", "int", "int", "int", "int",
        ],
        spark: &[
            "2024|2024|1|3|10|5|3|2|1|2",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ],
    },
    Answer {
        sql: "SELECT k, extract(YEAR FROM CAST(concat('202', CAST(k AS STRING), '-01-02') AS DATE)) AS y FROM l WHERE k IS NOT NULL",
        outcome: "bridged",
        names: &["k", "y"],
        types: &["int", "int"],
        spark: &["1|2021", "2|2022", "2|2022", "3|2023"],
    },
    Answer {
        sql: "SELECT k, extract(DAY FROM make_dt_interval(k, 4, 5, 6.5)) AS dd FROM l",
        outcome: "bridged",
        names: &["k", "dd"],
        types: &["int", "int"],
        spark: &["1|1", "2|2", "2|2", "3|3", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, extract(YEAR FROM make_ym_interval(k, 7)) AS y, extract(MONTH FROM make_ym_interval(k, 7)) AS mo FROM l",
        outcome: "drift retyped/analyze/translation",
        names: &["k", "y", "mo"],
        types: &["int", "int", "tinyint"],
        spark: &["1|1|7", "2|2|7", "2|2|7", "3|3|7", "NULL|NULL|NULL"],
    },
];

const SPELLED: [Answer; 7] = [
    Answer {
        sql: "SELECT var_samp(k) AS a FROM l",
        outcome: "bridged",
        names: &["a"],
        types: &["double"],
        spark: &["0.6666666666666666"],
    },
    Answer {
        sql: "SELECT k, var_samp(k) AS a FROM l GROUP BY k",
        outcome: "bridged",
        names: &["k", "a"],
        types: &["int", "double"],
        spark: &["1|NULL", "2|0.0", "3|NULL", "NULL|NULL"],
    },
    Answer {
        sql: "SELECT k, first_value(v) AS f, last_value(v) AS g FROM l GROUP BY k",
        outcome: "bridged",
        names: &["k", "f", "g"],
        types: &["int", "string", "string"],
        spark: &["1|a|a", "2|b|c", "3|NULL|NULL", "NULL|e|e"],
    },
    Answer {
        sql: "SELECT string_agg(v, ',') AS s FROM l WHERE k <> 2",
        outcome: "bridged",
        names: &["s"],
        types: &["string"],
        spark: &["a"],
    },
    Answer {
        sql: "SELECT k, string_agg(v, '-') AS s FROM l WHERE k <> 2 GROUP BY k",
        outcome: "bridged",
        names: &["k", "s"],
        types: &["int", "string"],
        spark: &["1|a", "3|NULL"],
    },
    Answer {
        sql: "SELECT k, position('b' IN v) AS p FROM l",
        outcome: "bridged",
        names: &["k", "p"],
        types: &["int", "int"],
        spark: &["1|0", "2|0", "2|1", "3|NULL", "NULL|0"],
    },
    Answer {
        sql: "SELECT position('b' IN v) AS p, position('' IN v) AS q FROM l WHERE k = 2",
        outcome: "bridged",
        names: &["p", "q"],
        types: &["int", "int"],
        spark: &["0|1", "1|1"],
    },
];

struct Departure {
    sql: &'static str,
    outcome: &'static str,
    names: &'static [&'static str],
    types: &'static [&'static str],
    today: &'static [&'static str],
    spark: &'static [&'static str],
}

const DEPARTURES: [Departure; 4] = [
    Departure {
        sql: "SELECT extract(SECOND FROM ts) AS s FROM VALUES (TIMESTAMP '2024-03-05 01:02:03.5'), (TIMESTAMP '2021-01-01 23:59:59'), (CAST(NULL AS TIMESTAMP)) AS t(ts)",
        outcome: "drift retyped/analyze/translation",
        names: &["s"],
        types: &["decimal(8,6)"],
        today: &["3", "59", "NULL"],
        spark: &["3.500000", "59.000000", "NULL"],
    },
    Departure {
        sql: "SELECT extract(SECS FROM ts) AS s FROM VALUES (TIMESTAMP_NTZ '2024-03-05 01:02:03.5'), (CAST(NULL AS TIMESTAMP_NTZ)) AS t(ts)",
        outcome: "drift retyped/analyze/translation",
        names: &["s"],
        types: &["decimal(8,6)"],
        today: &["3", "NULL"],
        spark: &["3.500000", "NULL"],
    },
    Departure {
        sql: "SELECT k, extract(SECOND FROM make_dt_interval(k, 4, 5, 6.5)) AS s FROM l",
        outcome: "drift retyped/analyze/translation",
        names: &["k", "s"],
        types: &["int", "decimal(8,6)"],
        today: &["1|101106", "2|187506", "2|187506", "3|273906", "NULL|NULL"],
        spark: &[
            "1|6.500000",
            "2|6.500000",
            "2|6.500000",
            "3|6.500000",
            "NULL|NULL",
        ],
    },
    Departure {
        sql: "SELECT k, extract(HOUR FROM make_dt_interval(k, 4, 5, 6.5)) AS h, extract(MINUTE FROM make_dt_interval(k, 4, 5, 6.5)) AS mi FROM l",
        outcome: "drift retyped/analyze/translation retyped/analyze/translation",
        names: &["k", "h", "mi"],
        types: &["int", "tinyint", "tinyint"],
        today: &[
            "1|28|1685",
            "2|52|3125",
            "2|52|3125",
            "3|76|4565",
            "NULL|NULL|NULL",
        ],
        spark: &["1|4|5", "2|4|5", "2|4|5", "3|4|5", "NULL|NULL|NULL"],
    },
];

struct Refusal {
    sql: &'static str,
    old: &'static str,
    outcome: &'static str,
    spark: &'static [&'static str],
}

const INVALID: &str = "Invalid function";

const TODAY_REFUSES_THE_SPELLING: [Refusal; 6] = [
    Refusal {
        sql: "SELECT extract('YEAR', d) AS y FROM VALUES (DATE '2024-03-05') AS t(d)",
        old: INVALID,
        outcome: "bridged",
        spark: &["2024"],
    },
    Refusal {
        sql: "SELECT variance(k) AS a FROM l",
        old: INVALID,
        outcome: "bridged",
        spark: &["0.6666666666666666"],
    },
    Refusal {
        sql: "SELECT listagg(v, ',') AS s FROM l WHERE k <> 2",
        old: INVALID,
        outcome: "bridged",
        spark: &["a"],
    },
    Refusal {
        sql: "SELECT string_agg(v) AS s FROM l",
        old: "Failed to coerce arguments",
        outcome: "bridged",
        spark: &["abce"],
    },
    Refusal {
        sql: "SELECT first_value(v, true) AS f FROM l",
        old: "expected 1 arguments but received 2",
        outcome: "bridge error Error during planning: The function 'first_value' expected 1 arguments but received 2. No function matches the given name and argument types 'first_value(Utf8, Boolean)'. You might need to add explicit type casts.",
        spark: &["a"],
    },
    Refusal {
        sql: "SELECT k, locate('b', v, 2) AS p FROM l",
        old: INVALID,
        outcome: "not bridged function locate",
        spark: &["1|0", "2|0", "2|0", "3|NULL", "NULL|0"],
    },
];

const NAMED_LIKE_A_TYPE: [Refusal; 9] = [
    Refusal {
        sql: "SELECT boolean(c) AS b FROM VALUES ('t'), ('false'), (NULL) AS t(c)",
        old: INVALID,
        outcome: "not bridged function boolean",
        spark: &["false", "NULL", "true"],
    },
    Refusal {
        sql: "SELECT boolean(c) AS b FROM VALUES ('maybe') AS t(c)",
        old: INVALID,
        outcome: "not bridged function boolean",
        spark: &["CAST_INVALID_INPUT"],
    },
    Refusal {
        sql: "SELECT smallint(c) AS b, int(c) AS i, bigint(c) AS g FROM VALUES ('12'), (NULL) AS t(c)",
        old: INVALID,
        outcome: "not bridged function smallint",
        spark: &["12|12|12", "NULL|NULL|NULL"],
    },
    Refusal {
        sql: "SELECT int(c) AS i FROM VALUES ('x1') AS t(c)",
        old: INVALID,
        outcome: "not bridged function int",
        spark: &["CAST_INVALID_INPUT"],
    },
    Refusal {
        sql: "SELECT float(c) AS f, double(c) AS d, decimal(c) AS e FROM VALUES ('1.5'), (NULL) AS t(c)",
        old: INVALID,
        outcome: "not bridged function float",
        spark: &["1.5|1.5|2", "NULL|NULL|NULL"],
    },
    Refusal {
        sql: "SELECT double(c) AS d FROM VALUES ('one') AS t(c)",
        old: INVALID,
        outcome: "not bridged function double",
        spark: &["CAST_INVALID_INPUT"],
    },
    Refusal {
        sql: "SELECT string(k) AS s, binary(v) AS b FROM l WHERE k = 1",
        old: INVALID,
        outcome: "not bridged function string",
        spark: &["1|61"],
    },
    Refusal {
        sql: "SELECT timestamp(c) AS t FROM VALUES ('2024-03-05 01:02:03'), (NULL) AS t(c)",
        old: INVALID,
        outcome: "not bridged function timestamp",
        spark: &["2024-03-05T01:02:03", "NULL"],
    },
    Refusal {
        sql: "SELECT timestamp(c) AS t FROM VALUES ('not a time') AS t(c)",
        old: INVALID,
        outcome: "not bridged function timestamp",
        spark: &["CAST_INVALID_INPUT"],
    },
];

const OPERATORS: [Refusal; 5] = [
    Refusal {
        sql: "SELECT 20181117 << 2 AS a",
        old: "No infix parser for token ShiftLeft",
        outcome: "not bridged function <<",
        spark: &["80724468"],
    },
    Refusal {
        sql: "SELECT 20181117 >> 2 AS b",
        old: "No infix parser for token ShiftRight",
        outcome: "not bridged function >>",
        spark: &["5045279"],
    },
    Refusal {
        sql: "SELECT -20181117 >>> 2 AS c",
        old: "No infix parser for token ShiftRight",
        outcome: "not bridged function >>>",
        spark: &["1068696544"],
    },
    Refusal {
        sql: "SELECT ~k AS d FROM l WHERE k = 1",
        old: "Unsupported SQL unary operator BitwiseNot",
        outcome: "not bridged function ~",
        spark: &["-2"],
    },
    Refusal {
        sql: "SELECT 7 div 2 AS e",
        old: "No infix parser for token Word",
        outcome: "not bridged function div",
        spark: &["3"],
    },
];

const TODAY_HOLDS_NONE: [Refusal; 4] = [
    Refusal {
        sql: "SELECT endswith('ab', 'b') AS a",
        old: INVALID,
        outcome: "not bridged function endswith",
        spark: &["true"],
    },
    Refusal {
        sql: "SELECT mode(k) AS m, skewness(k) AS s, kurtosis(k) AS u FROM l",
        old: INVALID,
        outcome: "not bridged function mode",
        spark: &["2|0.0|-1.0"],
    },
    Refusal {
        sql: "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY k) AS p FROM l",
        old: INVALID,
        outcome: "not bridged function percentile_disc",
        spark: &["1.0"],
    },
    Refusal {
        sql: "SELECT get(array(1, 2), 1) AS c",
        old: INVALID,
        outcome: "not bridged function get",
        spark: &["2"],
    },
];

async fn refusals(fx: &Fixture, cases: &[Refusal]) -> Vec<String> {
    let mut found = Vec::new();
    for case in cases {
        let seen = refused(fx, case.sql).await;
        if !seen.old.contains(case.old) {
            found.push(format!("{}: old route {}", case.sql, seen.old));
        }
        if seen.outcome != case.outcome {
            found.push(format!("{}: outcome {}", case.sql, seen.outcome));
        }
        match (seen.answer, case.outcome == "bridged") {
            (Some(Ok((rows, _))), true) if rows == expect(case.spark) => {}
            (None, false) => {}
            (answer, _) => found.push(format!("{}: answer {answer:?}", case.sql)),
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn extract_reaches_todays_date_part_on_dates_timestamps_and_intervals_with_sparks_answers() {
    let fx = fixture().await;
    let found = mismatches(&fx, &EXTRACTS).await;
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn extract_of_seconds_keeps_todays_whole_seconds_where_spark_answers_a_decimal() {
    let fx = fixture().await;
    let mut found = Vec::new();
    for departure in &DEPARTURES {
        let answers = [Answer {
            sql: departure.sql,
            outcome: departure.outcome,
            names: departure.names,
            types: departure.types,
            spark: departure.today,
        }];
        found.extend(mismatches(&fx, &answers).await);
        if expect(departure.today) == expect(departure.spark) {
            found.push(format!("{}: no departure", departure.sql));
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn functions_today_reaches_by_another_name_or_shape_bridge_through_that_handle() {
    let fx = fixture().await;
    let found = mismatches(&fx, &SPELLED).await;
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spelling_todays_route_refuses_reaches_the_same_handle_as_the_spelling_it_answers() {
    let fx = fixture().await;
    let found = refusals(&fx, &TODAY_REFUSES_THE_SPELLING).await;
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_functions_named_like_a_type_stay_not_bridged_as_todays_route_refuses_them() {
    let fx = fixture().await;
    let found = refusals(&fx, &NAMED_LIKE_A_TYPE).await;
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_shift_div_and_bitwise_not_operators_stay_not_bridged_as_todays_route_refuses_them() {
    let fx = fixture().await;
    let found = refusals(&fx, &OPERATORS).await;
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn functions_todays_route_does_not_hold_stay_not_bridged() {
    let fx = fixture().await;
    let found = refusals(&fx, &TODAY_HOLDS_NONE).await;
    assert!(found.is_empty(), "{found:#?}");
}
