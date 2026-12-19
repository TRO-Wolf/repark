use repark_bridge_datafusion::NAMINGS;

use super::fixture::{Fixture, attempt, fixture_with, rows};

const VALUES: &str =
    "VALUES ('bad', '2026-02-30', CAST(9223372036854775807 AS BIGINT), 1) AS t(s, d, n, i)";

type Answer = Result<&'static str, &'static str>;

const PARSE: &str = "CANNOT_PARSE_TIMESTAMP";
const OVERFLOW: &str = "long overflow";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    Literal,
    Column,
    Values,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spark {
    Folds,
    Raises,
}

struct Call {
    text: &'static str,
    raises: &'static str,
    spark: [Spark; 3],
}

const AT_ROWS: [Spark; 3] = [Spark::Folds, Spark::Folds, Spark::Raises];
const EVERYWHERE: [Spark; 3] = [Spark::Folds, Spark::Folds, Spark::Folds];

const TYPEOF: [Call; 1] = [Call {
    text: "typeof(to_timestamp({s}, 'yyyy-MM-dd'))",
    raises: PARSE,
    spark: EVERYWHERE,
}];

const EPOCH: [Call; 2] = [
    Call {
        text: "timestamp_seconds({n})",
        raises: OVERFLOW,
        spark: AT_ROWS,
    },
    Call {
        text: "timestamp_millis({n})",
        raises: OVERFLOW,
        spark: AT_ROWS,
    },
];

const PARSING: [Call; 4] = [
    Call {
        text: "to_timestamp({s}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
    Call {
        text: "to_timestamp_ltz({s}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
    Call {
        text: "to_timestamp_ntz({s}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
    Call {
        text: "to_date({d}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
];

const UNIX: [Call; 2] = [
    Call {
        text: "unix_timestamp({s}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
    Call {
        text: "to_unix_timestamp({s}, 'yyyy-MM-dd')",
        raises: PARSE,
        spark: AT_ROWS,
    },
];

const IS_NULL: (&str, &str) = ("SELECT {f} IS NULL AS v{src}", "false");
const IS_NOT_NULL: (&str, &str) = ("SELECT {f} IS NOT NULL AS v{src}", "true");
const CASE_WHEN: (&str, &str) = (
    "SELECT CASE WHEN {f} IS NULL THEN 1 ELSE 0 END AS v{src}",
    "0",
);
const WHERE: (&str, &str) = ("SELECT 1 AS v{src} WHERE {f} IS NOT NULL", "1");

const SHAPES: [(&str, &str); 4] = [IS_NULL, IS_NOT_NULL, CASE_WHEN, WHERE];

const REACH: [(&str, &str, &str); 5] = [
    (
        "SELECT x IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS x{src}) q",
        "false",
        PARSE,
    ),
    (
        "SELECT typeof(a) IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS a{src}) q",
        "false",
        PARSE,
    ),
    (
        "SELECT x IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS x{src} UNION ALL SELECT to_timestamp(s, 'yyyy-MM-dd') AS x{src}) q",
        "false,false",
        PARSE,
    ),
    (
        "SELECT to_timestamp(s, 'yyyy-MM-dd') = to_timestamp(s, 'yyyy-MM-dd') AS v{src}",
        "true",
        PARSE,
    ),
    (
        "SELECT NOT (to_date(d, 'yyyy-MM-dd') IS NULL) AS v{src}",
        "true",
        PARSE,
    ),
];

const NESTED: [(&str, &str, &str); 5] = [
    (
        "SELECT named_struct('a', to_timestamp(s, 'yyyy-MM-dd')).a IS NULL AS v{src}",
        "false",
        PARSE,
    ),
    (
        "SELECT x.a IS NULL AS v FROM (SELECT named_struct('a', timestamp_seconds(n)) AS x{src}) q",
        "false",
        OVERFLOW,
    ),
    (
        "SELECT CASE WHEN named_struct('a', to_date(d, 'yyyy-MM-dd')).a IS NULL THEN 1 ELSE 0 END AS v{src}",
        "0",
        PARSE,
    ),
    (
        "SELECT 1 AS v{src} WHERE named_struct('a', to_timestamp(s, 'yyyy-MM-dd')).a IS NOT NULL",
        "1",
        PARSE,
    ),
    (
        "SELECT named_struct('a', named_struct('b', to_timestamp(s, 'yyyy-MM-dd'))).a.b IS NULL AS v{src}",
        "false",
        PARSE,
    ),
];

struct Pin {
    sql: String,
    today: Answer,
    bridged: Answer,
    spark: Answer,
}

fn source(form: Form) -> String {
    match form {
        Form::Literal => String::new(),
        Form::Column => " FROM ice.ns.fz".to_string(),
        Form::Values => format!(" FROM {VALUES}"),
    }
}

fn argued(text: &str, form: Form) -> String {
    if form == Form::Literal {
        text.replace("{s}", "'bad'")
            .replace("{d}", "'2026-02-30'")
            .replace("{n}", "CAST(9223372036854775807 AS BIGINT)")
    } else {
        text.replace("{s}", "s")
            .replace("{d}", "d")
            .replace("{n}", "n")
    }
}

fn spark_at(answer: Spark, rows: &'static str, raises: &'static str) -> Answer {
    match answer {
        Spark::Folds => Ok(rows),
        Spark::Raises => Err(raises),
    }
}

fn index(form: Form) -> usize {
    match form {
        Form::Literal => 0,
        Form::Column => 1,
        Form::Values => 2,
    }
}

fn folded(calls: &[Call], shapes: &[(&'static str, &'static str)], forms: &[Form]) -> Vec<Pin> {
    let mut pins = Vec::new();
    for call in calls {
        for &(shape, rows) in shapes {
            for form in forms {
                pins.push(Pin {
                    sql: shape
                        .replace("{f}", &argued(call.text, *form))
                        .replace("{src}", &source(*form)),
                    today: Err(call.raises),
                    bridged: Ok(rows),
                    spark: spark_at(call.spark[index(*form)], rows, call.raises),
                });
            }
        }
    }
    pins
}

fn written(statements: &[(&'static str, &'static str, &'static str)], form: Form) -> Vec<Pin> {
    let spark = if form == Form::Values {
        Spark::Raises
    } else {
        Spark::Folds
    };
    statements
        .iter()
        .map(|&(sql, rows, raises)| Pin {
            sql: sql.replace("{src}", &source(form)),
            today: Err(raises),
            bridged: Ok(rows),
            spark: spark_at(spark, rows, raises),
        })
        .collect()
}

async fn folded_fixture(ansi: &str) -> Fixture {
    zoned_fixture(ansi, "UTC").await
}

async fn zoned_fixture(ansi: &str, zone: &str) -> Fixture {
    let fx = fixture_with(&[
        ("spark.sql.ansi.enabled", ansi),
        ("spark.sql.session.timeZone", zone),
    ])
    .await;
    for sql in [
        "CREATE TABLE ice.ns.fz (s STRING NOT NULL, d STRING NOT NULL, n BIGINT NOT NULL, i INT NOT NULL) USING iceberg",
        "INSERT INTO ice.ns.fz VALUES ('bad', '2026-02-30', 9223372036854775807, 1)",
    ] {
        let frame = fx.session.sql(sql).await.expect("setup plans");
        frame.collect().await.expect("setup runs");
    }
    fx
}

async fn todays(fx: &Fixture, sql: &str) -> Result<String, String> {
    let frame = fx
        .session
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(rows(&batches).join(","))
}

fn answered(rows: &str, error: &str, pinned: Result<&str, &str>) -> bool {
    match pinned {
        Ok(expected) => rows == expected && error.is_empty(),
        Err(raises) => !error.is_empty() && error.contains(raises),
    }
}

async fn checked(fx: &Fixture, pin: &Pin, outcome: &str, found: &mut Vec<String>) {
    let today = todays(fx, &pin.sql).await;
    let held = match &today {
        Ok(rows) => answered(rows, "", pin.today),
        Err(error) => answered("", error, pin.today),
    };
    if !held {
        found.push(format!(
            "{}: today {today:?}, pinned today {:?}",
            pin.sql, pin.today
        ));
    }
    for naming in NAMINGS {
        let seen = attempt(fx, &pin.sql, naming).await;
        let (rows, error) = match &seen.answer {
            Some(Ok((rows, _))) => (rows.join(","), String::new()),
            Some(Err(error)) => (String::new(), error.clone()),
            None => (String::new(), seen.outcome.clone()),
        };
        if seen.outcome != outcome || !answered(&rows, &error, pin.bridged) {
            found.push(format!(
                "{naming:?} {}: {} bridged {:?}, pinned bridged {:?}, today {today:?}, Spark 4.1.2 {:?}",
                pin.sql, seen.outcome, seen.answer, pin.bridged, pin.spark
            ));
        }
    }
}

async fn pinned(ansi: &str, pins: &[Pin]) -> Vec<String> {
    pinned_as(ansi, pins, "bridged").await
}

async fn pinned_as(ansi: &str, pins: &[Pin], outcome: &str) -> Vec<String> {
    pinned_in(ansi, "UTC", pins, outcome).await
}

async fn pinned_in(ansi: &str, zone: &str, pins: &[Pin], outcome: &str) -> Vec<String> {
    let fx = zoned_fixture(ansi, zone).await;
    let mut found = Vec::new();
    for pin in pins {
        checked(&fx, pin, outcome, &mut found).await;
    }
    found
}

fn equal_to_spark(pins: &[Pin]) {
    for pin in pins {
        assert_eq!(pin.bridged, pin.spark, "{}", pin.sql);
    }
}

fn departing_from_spark(pins: &[Pin]) {
    for pin in pins {
        assert!(pin.bridged.is_ok() && pin.spark.is_err(), "{}", pin.sql);
    }
}

const ROWS: [Form; 2] = [Form::Literal, Form::Column];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typeof_over_a_raising_argument_folds_as_spark_does_at_every_form() {
    let pins = folded(
        &TYPEOF,
        &SHAPES,
        &[Form::Literal, Form::Column, Form::Values],
    );
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_constructors_fold_as_spark_does_at_a_literal_and_a_column() {
    let on = folded(&EPOCH, &SHAPES, &ROWS);
    let off = folded(&EPOCH, &[IS_NULL, IS_NOT_NULL, WHERE], &ROWS);
    equal_to_spark(&on);
    equal_to_spark(&off);
    let mut found = pinned("true", &on).await;
    found.extend(pinned("false", &off).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parse_functions_fold_as_spark_does_at_a_literal_and_a_column() {
    let pins = folded(&PARSING, &SHAPES, &ROWS);
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_functions_fold_as_spark_does_at_a_literal_and_a_column() {
    let pins = folded(&UNIX, &SHAPES, &ROWS);
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_union_or_self_comparison_folds_as_spark_does_at_a_column() {
    let pins = written(&REACH, Form::Column);
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_fields_fold_as_spark_does_at_a_column_as_on_main() {
    let on = written(&NESTED, Form::Column);
    let off = written(&NESTED[1..2], Form::Column);
    equal_to_spark(&on);
    let mut found = pinned("true", &on).await;
    found.extend(pinned("false", &off).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_values_rows_answer_where_spark_raises_card_values_fold_1() {
    let values = [Form::Values];
    let mut on = folded(&EPOCH, &SHAPES, &values);
    on.extend(folded(&PARSING, &SHAPES, &values));
    on.extend(folded(&UNIX, &SHAPES, &values));
    on.extend(written(&REACH, Form::Values));
    on.extend(written(&NESTED, Form::Values));
    let mut off = folded(&EPOCH, &[IS_NULL, IS_NOT_NULL, WHERE], &values);
    off.extend(written(&NESTED[1..2], Form::Values));
    departing_from_spark(&on);
    departing_from_spark(&off);
    let mut found = pinned("true", &on).await;
    found.extend(pinned("false", &off).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coalesce_keeps_a_declared_call_so_all_three_routes_raise() {
    let calls = [&EPOCH[0], &PARSING[0], &PARSING[3], &UNIX[0]];
    let mut pins = Vec::new();
    for (call, other) in calls.into_iter().zip([
        "TIMESTAMP'2020-01-01 00:00:00'",
        "TIMESTAMP'2020-01-01 00:00:00'",
        "DATE'2020-01-01'",
        "CAST(0 AS BIGINT)",
    ]) {
        for form in [Form::Literal, Form::Column, Form::Values] {
            pins.push(Pin {
                sql: format!(
                    "SELECT coalesce({}, {other}) AS v{}",
                    argued(call.text, form),
                    source(form)
                ),
                today: Err(call.raises),
                bridged: Err(call.raises),
                spark: Err(call.raises),
            });
        }
    }
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

fn identities(shapes: &[(&'static str, Answer)], spark: [Option<Answer>; 3]) -> Vec<Pin> {
    let mut pins = Vec::new();
    for &(shape, answer) in shapes {
        for form in [Form::Literal, Form::Column, Form::Values] {
            pins.push(Pin {
                sql: format!("SELECT {} AS v{}", argued(shape, form), source(form)),
                today: Err(PARSE),
                bridged: answer,
                spark: spark[index(form)].unwrap_or(answer),
            });
        }
    }
    pins
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn like_percent_over_typeof_folds_as_spark_does_at_every_form() {
    let pins = identities(
        &[
            (
                "typeof(to_timestamp({s}, 'yyyy-MM-dd')) LIKE '%'",
                Ok("true"),
            ),
            (
                "typeof(to_timestamp({s}, 'yyyy-MM-dd')) NOT LIKE '%'",
                Ok("false"),
            ),
        ],
        [None, None, None],
    );
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiply_by_zero_over_a_declared_call_is_not_reached() {
    let pins = identities(
        &[
            ("unix_timestamp({s}, 'yyyy-MM-dd') * 0", Err(PARSE)),
            ("0 * to_unix_timestamp({s}, 'yyyy-MM-dd')", Err(PARSE)),
            (
                "unix_timestamp({s}, 'yyyy-MM-dd') * CAST(0 AS BIGINT)",
                Err(PARSE),
            ),
        ],
        [Some(Err(PARSE)), Some(Ok("0")), Some(Err(PARSE))],
    );
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comparison_and_its_negation_over_a_declared_call_is_not_reached() {
    let pins = identities(
        &[(
            "(to_timestamp({s}, 'yyyy-MM-dd') > TIMESTAMP'2020-01-01 00:00:00') AND NOT (to_timestamp({s}, 'yyyy-MM-dd') > TIMESTAMP'2020-01-01 00:00:00')",
            Err(PARSE),
        )],
        [Some(Err(PARSE)), Some(Ok("false")), Some(Err(PARSE))],
    );
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const EVERY: [Form; 3] = [Form::Literal, Form::Column, Form::Values];

fn bitwise(shapes: &[(&'static str, Answer)], forms: &[Form], raises: &'static str) -> Vec<Pin> {
    let mut pins = Vec::new();
    for &(shape, answer) in shapes {
        for &form in forms {
            pins.push(Pin {
                sql: format!("SELECT {} AS v{}", argued(shape, form), source(form)),
                today: Err(raises),
                bridged: answer,
                spark: Err(raises),
            });
        }
    }
    pins
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn and_zero_drops_a_raising_operand_card_bit_and_zero_error_drop_1() {
    let mut pins = bitwise(
        &[
            ("unix_timestamp({s}, 'yyyy-MM-dd') & 0", Ok("0")),
            ("0 & to_unix_timestamp({s}, 'yyyy-MM-dd')", Ok("0")),
            (
                "named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a & 0",
                Ok("0"),
            ),
            (
                "0 & named_struct('a', to_unix_timestamp({s}, 'yyyy-MM-dd')).a",
                Ok("0"),
            ),
        ],
        &EVERY,
        PARSE,
    );
    pins.extend(bitwise(
        &[
            ("named_struct('a', {n} + 1).a & 0", Ok("0")),
            ("({n} + 1) & 0", Ok("0")),
            ("0 & ({n} + 1)", Ok("0")),
        ],
        &[Form::Values],
        OVERFLOW,
    ));
    departing_from_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negation_identities_keep_a_raising_operand_so_all_three_routes_raise() {
    let mut pins = bitwise(
        &[
            (
                "-unix_timestamp({s}, 'yyyy-MM-dd') & unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
            (
                "unix_timestamp({s}, 'yyyy-MM-dd') ^ -unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
            (
                "unix_timestamp({s}, 'yyyy-MM-dd') | -unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
        ],
        &EVERY,
        PARSE,
    );
    pins.extend(bitwise(
        &[
            ("-({n} + 1) & ({n} + 1)", Err(OVERFLOW)),
            ("({n} + 1) ^ -({n} + 1)", Err(OVERFLOW)),
            ("({n} + 1) | -({n} + 1)", Err(OVERFLOW)),
        ],
        &[Form::Values],
        OVERFLOW,
    ));
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negation_identities_over_a_nested_field_are_not_reached() {
    let pins = bitwise(
        &[
            (
                "-named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a & named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a",
                Err(PARSE),
            ),
            (
                "named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a ^ -named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a",
                Err(PARSE),
            ),
            (
                "named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a | -named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a",
                Err(PARSE),
            ),
        ],
        &EVERY,
        PARSE,
    );
    equal_to_spark(&pins);
    let fx = folded_fixture("true").await;
    let mut found = Vec::new();
    for pin in &pins {
        let today = todays(&fx, &pin.sql).await;
        for naming in NAMINGS {
            let seen = attempt(&fx, &pin.sql, naming).await;
            let raised = matches!(&seen.answer, Some(Err(error)) if error.contains(PARSE));
            if !raised || !matches!(&today, Err(error) if error.contains(PARSE)) {
                found.push(format!(
                    "{naming:?} {}: {} {:?}, today {today:?}",
                    pin.sql, seen.outcome, seen.answer
                ));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const RAISING: [&str; 2] = [
    "unix_timestamp({s}, 'yyyy-MM-dd')",
    "named_struct('a', unix_timestamp({s}, 'yyyy-MM-dd')).a",
];

const NARROWED: &str = "drift narrowed/optimize/optimize_projections";

const UNKNOWN: [(&str, &str); 2] = [
    ("({x} > 0) IS UNKNOWN", "false"),
    ("({x} > 0) IS NOT UNKNOWN", "true"),
];

fn dropped(
    shapes: &[(&'static str, &'static str)],
    operands: &[&str],
    forms: &[Form],
    spark: Spark,
) -> Vec<Pin> {
    let mut pins = Vec::new();
    for operand in operands {
        for &(shape, rows) in shapes {
            for &form in forms {
                pins.push(Pin {
                    sql: format!(
                        "SELECT {} AS v{}",
                        argued(&shape.replace("{x}", operand), form),
                        source(form)
                    ),
                    today: Err(PARSE),
                    bridged: Ok(rows),
                    spark: spark_at(spark, rows, PARSE),
                });
            }
        }
    }
    pins
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn modulo_by_one_drops_a_raising_operand_card_datafusion_simplifier_upstream_1() {
    let pins = dropped(&[("{x} % 1", "0")], &RAISING, &EVERY, Spark::Raises);
    departing_from_spark(&pins);
    let found = pinned_as("true", &pins, NARROWED).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_order_negations_keep_a_raising_operand_so_all_three_routes_raise() {
    let pins = bitwise(
        &[
            (
                "unix_timestamp({s}, 'yyyy-MM-dd') & -unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
            (
                "-unix_timestamp({s}, 'yyyy-MM-dd') | unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
            (
                "-unix_timestamp({s}, 'yyyy-MM-dd') ^ unix_timestamp({s}, 'yyyy-MM-dd')",
                Err(PARSE),
            ),
        ],
        &EVERY,
        PARSE,
    );
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absorption_drops_a_raising_operand_card_datafusion_simplifier_upstream_1() {
    let pins = dropped(
        &[
            ("1 & (1 | {x})", "1"),
            ("(1 | {x}) & 1", "1"),
            ("1 | (1 & {x})", "1"),
            ("(1 & {x}) | 1", "1"),
        ],
        &RAISING,
        &EVERY,
        Spark::Raises,
    );
    departing_from_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn like_percent_over_a_raising_operand_drops_it_card_datafusion_simplifier_upstream_1() {
    let pins = dropped(
        &[
            ("CAST({x} AS STRING) LIKE '%'", "true"),
            ("CAST({x} AS STRING) NOT LIKE '%'", "false"),
            ("CAST({x} AS STRING) LIKE '%%'", "true"),
        ],
        &RAISING,
        &EVERY,
        Spark::Raises,
    );
    departing_from_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn is_unknown_over_a_raising_operand_folds_as_spark_does_at_a_literal_and_a_column() {
    let pins = dropped(&UNKNOWN, &RAISING, &ROWS, Spark::Folds);
    equal_to_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn is_unknown_over_inline_values_rows_answers_where_spark_raises_card_values_fold_1() {
    let pins = dropped(&UNKNOWN, &RAISING, &[Form::Values], Spark::Raises);
    departing_from_spark(&pins);
    let found = pinned("true", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const ZONES: [&str; 3] = ["UTC", "America/New_York", "Asia/Kolkata"];

const NESTED_UNIX: Call = Call {
    text: RAISING[1],
    raises: PARSE,
    spark: AT_ROWS,
};

const IN_ITSELF: &str = "SELECT {x} IN ({x}) AS v{src}";
const IN_PAIR: &str = "SELECT x IN (x, {y}) AS v FROM (SELECT {x} AS x{src}) q";
const STAMP: &str = "TIMESTAMP'2020-01-01 00:00:00'";
const ZERO: &str = "CAST(0 AS BIGINT)";

fn statements(shape: &str, calls: &[(&Call, &str)], forms: &[Form], bridged: Answer) -> Vec<Pin> {
    let mut pins = Vec::new();
    for &(call, other) in calls {
        for &form in forms {
            pins.push(Pin {
                sql: shape
                    .replace("{x}", &argued(call.text, form))
                    .replace("{y}", other)
                    .replace("{src}", &source(form)),
                today: Err(call.raises),
                bridged,
                spark: Err(call.raises),
            });
        }
    }
    pins
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_in_list_of_itself_drops_a_raising_operand_card_datafusion_simplifier_upstream_1() {
    let on = statements(
        IN_ITSELF,
        &[(&PARSING[0], ""), (&EPOCH[0], "")],
        &EVERY,
        Ok("true"),
    );
    let mut off = statements(IN_ITSELF, &[(&EPOCH[0], "")], &EVERY, Ok("true"));
    departing_from_spark(&on);
    departing_from_spark(&off);
    let quiet: Vec<Pin> = statements(IN_ITSELF, &[(&PARSING[0], "")], &EVERY, Ok("NULL"))
        .into_iter()
        .map(|pin| Pin {
            today: Ok("NULL"),
            spark: Ok("NULL"),
            ..pin
        })
        .collect();
    equal_to_spark(&quiet);
    off.extend(quiet);
    let mut found = Vec::new();
    for zone in ZONES {
        found.extend(pinned_in("true", zone, &on, "bridged").await);
        found.extend(pinned_in("false", zone, &off, "bridged").await);
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_two_item_in_list_over_a_column_drops_a_raising_operand_card_datafusion_simplifier_upstream_1()
 {
    let on = statements(
        IN_PAIR,
        &[
            (&PARSING[0], STAMP),
            (&EPOCH[0], STAMP),
            (&UNIX[0], ZERO),
            (&NESTED_UNIX, ZERO),
        ],
        &EVERY,
        Ok("true"),
    );
    let off = statements(IN_PAIR, &[(&EPOCH[0], STAMP)], &EVERY, Ok("true"));
    departing_from_spark(&on);
    departing_from_spark(&off);
    let mut found = pinned("true", &on).await;
    found.extend(pinned("false", &off).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const NULL_FOLDS: [(&str, &str); 3] = [
    ("SELECT nvl({x}, {x}) IS NULL AS v{src}", "false"),
    ("SELECT coalesce({x}, {x}) IS NOT NULL AS v{src}", "true"),
    ("SELECT NOT ({x} IS NULL) AS v{src}", "true"),
];

const IF_NULL: &str = "SELECT if({x} IS NULL, 1, 0) AS v{src}";
const WIDENS: &str = "drift widened/analyze/translation";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn null_tests_through_nvl_coalesce_if_and_not_over_inline_values_answer_where_spark_raises_card_values_fold_1()
 {
    let values = [Form::Values];
    let calls = [
        (&PARSING[0], ""),
        (&UNIX[0], ""),
        (&EPOCH[0], ""),
        (&NESTED_UNIX, ""),
    ];
    let mut on = Vec::new();
    let mut off = Vec::new();
    for (shape, rows) in NULL_FOLDS {
        on.extend(statements(shape, &calls, &values, Ok(rows)));
        off.extend(statements(shape, &calls[2..3], &values, Ok(rows)));
    }
    let widened_on = statements(IF_NULL, &calls, &values, Ok("0"));
    let widened_off = statements(IF_NULL, &calls[2..3], &values, Ok("0"));
    for pins in [&on, &off, &widened_on, &widened_off] {
        departing_from_spark(pins);
    }
    let mut found = pinned("true", &on).await;
    found.extend(pinned("false", &off).await);
    found.extend(pinned_as("true", &widened_on, WIDENS).await);
    found.extend(pinned_as("false", &widened_off, WIDENS).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

const MIN: &str = "-9223372036854775808";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negation_identities_at_ansi_off_over_inline_values_answer_spark_rows() {
    let pins: Vec<Pin> = [
        ("-({n} + 1) & ({n} + 1)", MIN, MIN),
        ("({n} + 1) | -({n} + 1)", MIN, MIN),
        ("({n} + 1) ^ -({n} + 1)", "0", "0"),
    ]
    .into_iter()
    .map(|(shape, bridged, spark)| Pin {
        sql: format!(
            "SELECT {} AS v{}",
            argued(shape, Form::Values),
            source(Form::Values)
        ),
        today: Ok(spark),
        bridged: Ok(bridged),
        spark: Ok(spark),
    })
    .collect();
    for pin in &pins {
        assert_eq!(pin.today, pin.spark, "{}", pin.sql);
    }
    equal_to_spark(&pins);
    let found = pinned("false", &pins).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_zoned_fixture_runs_each_pin_in_the_zone_it_is_given() {
    let mut found = Vec::new();
    for (zone, hour) in [
        ("UTC", "0"),
        ("America/New_York", "19"),
        ("Asia/Kolkata", "5"),
    ] {
        let pins = [Pin {
            sql: "SELECT hour(timestamp_seconds(0)) AS v".to_string(),
            today: Ok(hour),
            bridged: Ok(hour),
            spark: Ok(hour),
        }];
        equal_to_spark(&pins);
        found.extend(pinned_in("true", zone, &pins, WIDENS).await);
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}
