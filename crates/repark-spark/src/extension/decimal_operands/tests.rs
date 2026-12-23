use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::extension::decimal_float_widen::insert_decimal_float_widen_before_coercion;

const SOURCE: &str = "CREATE VIEW t AS SELECT * FROM (VALUES \
    (1, CAST(0.30 AS DECIMAL(10,2)), CAST(0.25 AS FLOAT), CAST(0.25 AS DOUBLE), '0.3'), \
    (2, CAST(0.10 AS DECIMAL(10,2)), CAST(1.5 AS FLOAT), CAST(1.5 AS DOUBLE), '0.30'), \
    (3, CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS FLOAT), CAST(NULL AS DOUBLE), NULL)) \
    v(id, d, f, db, s)";

async fn ctx(ansi: bool) -> SessionContext {
    let rules = insert_decimal_float_widen_before_coercion(Analyzer::new().rules).unwrap();
    let mut config = repark_functions::ansi::with_spark_ansi_config(SessionConfig::new(), ansi);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_analyzer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    repark_functions::register_all(&ctx);
    for rule in crate::spark_literal_typing::spark_door_post_coercion_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx.sql(SOURCE).await.unwrap().collect().await.unwrap();
    ctx
}

async fn answer(ctx: &SessionContext, sql: &str) -> (DataType, Vec<String>) {
    let frame = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan {sql}: {error}"));
    let physical = frame
        .clone()
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("analyze {sql}: {error}"));
    let data_type = physical.schema().field(0).data_type().clone();
    let batches = frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run {sql}: {error}"));
    let mut values = Vec::new();
    for batch in &batches {
        assert_eq!(batch.column(0).data_type(), &data_type, "{sql}");
        for row in 0..batch.num_rows() {
            values.push(array_value_to_string(batch.column(0), row).unwrap());
        }
    }
    (data_type, values)
}

#[tokio::test]
async fn text_beside_a_decimal_compares_as_double_in_both_modes() {
    for ansi in [true, false] {
        let ctx = ctx(ansi).await;
        for (predicate, kept) in [
            ("s = 0.3", vec!["1", "2"]),
            ("0.3 = s", vec!["1", "2"]),
            ("s <> 0.3", vec![]),
            ("s > 0.25", vec!["1", "2"]),
            ("s BETWEEN 0.1 AND 0.3", vec!["1", "2"]),
            ("s NOT BETWEEN 0.1 AND 0.2", vec!["1", "2"]),
            ("0.3 BETWEEN s AND 0.5", vec!["1", "2"]),
            ("s = d", vec!["1"]),
            ("CASE s WHEN 0.3 THEN true ELSE false END", vec!["1", "2"]),
            ("nullif(s, 0.3) IS NULL", vec!["1", "2", "3"]),
            ("CAST(d AS STRING) = 0.3", vec!["1"]),
        ] {
            let sql = format!("SELECT id FROM t WHERE {predicate} ORDER BY id");
            assert_eq!(answer(&ctx, &sql).await.1, kept, "ansi={ansi} {predicate}");
        }
    }
}

#[tokio::test]
async fn text_unified_with_a_decimal_is_double_under_ansi_and_text_without() {
    let on = ctx(true).await;
    let off = ctx(false).await;
    for (expression, double, text) in [
        (
            "coalesce(s, 0.0)",
            ["0.3", "0.3", "0.0"],
            ["0.3", "0.30", "0.0"],
        ),
        (
            "CASE WHEN id < 3 THEN s ELSE 1.50 END",
            ["0.3", "0.3", "1.5"],
            ["0.3", "0.30", "1.50"],
        ),
    ] {
        let sql = format!("SELECT {expression} FROM t ORDER BY id");
        let (data_type, values) = answer(&on, &sql).await;
        assert_eq!(data_type, DataType::Float64, "{expression}");
        assert_eq!(values, double, "{expression}");
        let (data_type, values) = answer(&off, &sql).await;
        assert!(
            matches!(data_type, DataType::Utf8 | DataType::Utf8View),
            "{expression}: {data_type}"
        );
        assert_eq!(values, text, "{expression}");
    }
    for (ansi, kept) in [(&on, vec!["1", "2"]), (&off, vec!["1"])] {
        for list in ["s IN (0.3, 0.1)", "s IN (SELECT 0.1 + 0.2)"] {
            let sql = format!("SELECT id FROM t WHERE {list} ORDER BY id");
            assert_eq!(answer(ansi, &sql).await.1, kept, "{list}");
        }
    }
}

#[tokio::test]
async fn a_float_beside_a_decimal_computes_in_double() {
    let ctx = ctx(true).await;
    for (expression, expected) in [
        ("f + 0.1", ["0.35", "1.6", ""]),
        ("0.1 + f", ["0.35", "1.6", ""]),
        ("f - 0.1", ["0.15", "1.4", ""]),
        ("f * 1.1", ["0.275", "1.6500000000000001", ""]),
        (
            "mod(f, 0.2)",
            ["0.04999999999999999", "0.09999999999999992", ""],
        ),
        (
            "mod(db, 0.2)",
            ["0.04999999999999999", "0.09999999999999992", ""],
        ),
        ("pow(db, 2.0)", ["0.0625", "2.25", ""]),
        ("pow(1.5, 2)", ["2.25", "2.25", "2.25"]),
        ("power(2.5, 1.5)", ["3.952847075210474"; 3]),
    ] {
        let sql = format!("SELECT {expression} FROM t ORDER BY id");
        let (data_type, values) = answer(&ctx, &sql).await;
        assert_eq!(data_type, DataType::Float64, "{expression}");
        assert_eq!(values, expected, "{expression}");
    }
}

#[tokio::test]
async fn try_arithmetic_keeps_the_fraction_of_a_decimal_beside_an_integer() {
    for ansi in [true, false] {
        let ctx = ctx(ansi).await;
        for (expression, precision, scale, expected) in [
            ("try_add(1.5, 2)", 3, 1, "3.5"),
            ("try_subtract(1.5, 2)", 3, 1, "-0.5"),
            ("try_multiply(1.5, 2)", 4, 1, "3.0"),
            ("try_divide(1.5, 2)", 7, 6, "0.750000"),
            ("try_divide(3, 0.5)", 8, 6, "6.000000"),
            ("try_mod(1.5, 2)", 2, 1, "1.5"),
            ("try_mod(2.5, 1.5)", 2, 1, "1.0"),
            ("try_mod(-2.5, 1.5)", 2, 1, "-1.0"),
            ("try_mod(2.5, 0.0)", 1, 1, ""),
            ("try_divide(1.5, 0)", 7, 6, ""),
        ] {
            let (data_type, values) = answer(&ctx, &format!("SELECT {expression}")).await;
            assert_eq!(
                data_type,
                DataType::Decimal128(precision, scale),
                "{expression}"
            );
            assert_eq!(values, [expected], "ansi={ansi} {expression}");
        }
    }
}

#[tokio::test]
async fn a_decimal_cast_to_boolean_is_true_unless_zero() {
    let ctx = ctx(true).await;
    for (expression, expected) in [
        ("CAST(0.0 AS BOOLEAN)", ["false", "false", "false"]),
        ("CAST(0.5 AS BOOLEAN)", ["true", "true", "true"]),
        ("CAST(d AS BOOLEAN)", ["true", "true", ""]),
        ("TRY_CAST(d - 0.30 AS BOOLEAN)", ["false", "true", ""]),
    ] {
        let sql = format!("SELECT {expression} FROM t ORDER BY id");
        let (data_type, values) = answer(&ctx, &sql).await;
        assert_eq!(data_type, DataType::Boolean, "{expression}");
        assert_eq!(values, expected, "{expression}");
    }
}

#[tokio::test]
async fn a_decimal_read_as_text_keeps_its_digits() {
    for ansi in [true, false] {
        let ctx = ctx(ansi).await;
        for (expression, expected) in [
            ("format_string('%s', 0.5)", ["0.5", "0.5", "0.5"]),
            ("format_string('%s', d)", ["0.30", "0.10", "null"]),
            (
                "format_string('%s-%s', 1.50, id)",
                ["1.50-1", "1.50-2", "1.50-3"],
            ),
            ("1.50 LIKE '1.5'", ["false", "false", "false"]),
            ("1.5 LIKE '1%'", ["true", "true", "true"]),
            ("s LIKE 0.3", ["true", "false", ""]),
            ("d NOT LIKE '0.3%'", ["false", "true", ""]),
            ("d ILIKE '0.3%'", ["true", "false", ""]),
        ] {
            let sql = format!("SELECT {expression} FROM t ORDER BY id");
            assert_eq!(
                answer(&ctx, &sql).await.1,
                expected,
                "ansi={ansi} {expression}"
            );
        }
        let refused = ctx.sql("SELECT format_string('%.2f', 0.5)").await.unwrap();
        assert!(refused.collect().await.is_err(), "ansi={ansi}");
    }
}

#[tokio::test]
async fn a_map_lookup_takes_the_type_of_the_key() {
    let ctx = ctx(true).await;
    for (expression, expected) in [
        ("map(0.5, 'a')[0.50]", "a"),
        ("map(0.5, 'a')[0.54]", "a"),
        ("map(CAST(0.5 AS DOUBLE), 'a')[0.5]", "a"),
        ("map(0.5, 'a')[CAST(0.5 AS DOUBLE)]", "a"),
        ("map('0.5', 'a')[0.5]", "a"),
        ("map(1, 'a')[1.0]", "a"),
        ("map(2.0, 'a')[2]", "a"),
        ("map(0.5, 'a')[0.3]", ""),
    ] {
        let (_, values) = answer(&ctx, &format!("SELECT {expression}")).await;
        assert_eq!(values, [expected], "{expression}");
    }
}

#[tokio::test]
async fn join_keys_of_text_and_decimal_meet_as_double() {
    let ctx = ctx(true).await;
    let sql = "SELECT l.id FROM t l JOIN t r ON l.s = r.d ORDER BY l.id";
    assert_eq!(answer(&ctx, sql).await.1, ["1", "2"]);
}

#[tokio::test]
async fn a_values_row_follows_its_retyped_cell() {
    let ctx = ctx(true).await;
    let sql = "SELECT v FROM (VALUES (CAST(1.5 AS FLOAT) + 0.1)) x(v)";
    assert_eq!(
        answer(&ctx, sql).await,
        (DataType::Float64, vec!["1.6".to_string()])
    );
}

#[tokio::test]
async fn an_operand_the_float_rule_retypes_is_read_with_its_final_type() {
    let ctx = ctx(true).await;
    for (expression, expected) in [
        ("map(coalesce(db, 0.0), 'a')[0.25]", ["a", "", ""]),
        (
            "CAST(coalesce(db, 0.0) * 1e-20 AS BOOLEAN)",
            ["true", "true", "false"],
        ),
        ("coalesce(s, 0.5) > 0.4", ["false", "false", "true"]),
        ("d BETWEEN s AND db", ["false", "false", ""]),
        (
            "CASE d WHEN s THEN 1 WHEN db THEN 2 ELSE 3 END",
            ["1", "3", "3"],
        ),
    ] {
        let sql = format!("SELECT {expression} FROM t ORDER BY id");
        assert_eq!(answer(&ctx, &sql).await.1, expected, "{expression}");
    }
}

#[tokio::test]
async fn operands_without_a_mixed_decimal_keep_their_plan() {
    use datafusion::optimizer::AnalyzerRule;
    let ctx = ctx(true).await;
    for sql in [
        "SELECT f + db, s = '0.3', id + 1 FROM t",
        "SELECT coalesce(s, 'x'), CAST(id AS BOOLEAN), format_string('%s', id) FROM t",
        "SELECT d + 0.1, d * 1.1, d = 0.3, d IN (0.3, 0.1), try_add(d, 0.5) FROM t",
    ] {
        let plan = ctx.state().create_logical_plan(sql).await;
        let plan = plan.unwrap_or_else(|error| panic!("{sql}: {error}"));
        let analyzed = crate::extension::decimal_float_widen::SparkDecimalFloatWiden
            .analyze(plan.clone(), ctx.state().config_options())
            .unwrap();
        assert_eq!(analyzed, plan, "{sql}");
    }
}
