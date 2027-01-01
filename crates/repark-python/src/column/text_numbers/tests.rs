use datafusion::logical_expr::ExprSchemable;

use super::*;
use crate::column::PyColumn;

fn parsed(sql: &str) -> Expr {
    PyColumn::sql(sql, false, false)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .expr()
}

fn read(sql: &str, spark_door: bool) -> Expr {
    let expr = read_for_door(parsed(sql), spark_door).unwrap_or_else(|error| panic!("{error}"));
    assert!(!has_double_reading(&expr).unwrap(), "{sql}");
    expr
}

fn literals(expr: Expr) -> Vec<ScalarValue> {
    let found = RefCell::new(Vec::new());
    rewrite_literals(
        expr,
        &|node| {
            if let Expr::Literal(value, metadata) = &node {
                assert!(metadata.is_none(), "{value:?}");
                found.borrow_mut().push(value.clone());
            }
            Ok(Transformed::no(node))
        },
        Types::Kept,
    )
    .unwrap();
    found.into_inner()
}

fn decimal(unscaled: i128, precision: u8, scale: i8) -> ScalarValue {
    ScalarValue::Decimal128(Some(unscaled), precision, scale)
}

#[test]
fn an_unsuffixed_number_is_a_decimal_on_the_spark_door_and_a_double_on_the_native_one() {
    for (sql, spark, native) in [
        ("1.25", decimal(125, 3, 2), 1.25),
        ("-1.25", decimal(-125, 3, 2), -1.25),
        ("0.1", decimal(1, 1, 1), 0.1),
        (".5", decimal(5, 1, 1), 0.5),
        ("5.", decimal(5, 1, 0), 5.0),
        ("00.10", decimal(10, 2, 2), 0.1),
        ("-0.0", decimal(0, 1, 1), -0.0),
        ("0.0", decimal(0, 1, 1), 0.0),
        (
            "0.30000000000000004441",
            decimal(30_000_000_000_000_004_441, 20, 20),
            0.300_000_000_000_000_04,
        ),
        (
            "12345678901234567890123",
            decimal(12_345_678_901_234_567_890_123, 23, 0),
            12_345_678_901_234_567_890_123.0,
        ),
    ] {
        assert_eq!(read(sql, true), Expr::Literal(spark, None), "{sql}");
        let Expr::Literal(ScalarValue::Float64(Some(value)), None) = read(sql, false) else {
            panic!("{sql}: a double is expected on the native door");
        };
        assert_eq!(value.to_bits(), f64::to_bits(native), "{sql}");
    }
}

#[test]
fn numbers_that_carry_their_type_have_one_reading() {
    for (sql, data_type) in [
        ("1e2", DataType::Float64),
        ("1.25D", DataType::Float64),
        ("1.25F", DataType::Float32),
        ("5", DataType::Int32),
        ("2147483648", DataType::Int64),
        ("5L", DataType::Int64),
        ("5S", DataType::Int16),
        ("5Y", DataType::Int8),
        ("1.25BD", DataType::Decimal128(3, 2)),
        ("CAST('1.5' AS DECIMAL(3,1))", DataType::Decimal128(3, 1)),
    ] {
        let schema = DFSchema::empty();
        for spark_door in [true, false] {
            let found = read(sql, spark_door).get_type(&schema).unwrap();
            assert_eq!(found, data_type, "{sql} spark_door={spark_door}");
        }
    }
}

#[test]
fn a_number_beside_an_unresolved_column_keeps_both_readings() {
    for (sql, spark, native) in [
        (
            "d = 0.1 + 0.2",
            vec![decimal(1, 1, 1), decimal(2, 1, 1)],
            vec![0.1, 0.2],
        ),
        (
            "sum(d * 1.1) OVER (ORDER BY id)",
            vec![decimal(11, 2, 1)],
            vec![1.1],
        ),
        (
            "d IN (SELECT 0.1 + 0.2)",
            vec![decimal(1, 1, 1), decimal(2, 1, 1)],
            vec![0.1, 0.2],
        ),
    ] {
        assert_eq!(literals(read(sql, true)), spark, "{sql}");
        let native = native
            .into_iter()
            .map(|value| ScalarValue::Float64(Some(value)))
            .collect::<Vec<_>>();
        assert_eq!(literals(read(sql, false)), native, "{sql}");
    }
}

#[test]
fn a_subquery_reports_the_type_of_its_reading() {
    for sql in [
        "(SELECT 0.1 + 0.2)",
        "(SELECT max(v) FROM VALUES (1.5), (2.25) AS t(v))",
        "(SELECT max(v) FROM VALUES (1.5), (2) AS t(v))",
        "(SELECT v FROM (SELECT 0.5 AS v UNION ALL SELECT 0.25) q LIMIT 1)",
    ] {
        let schema = DFSchema::empty();
        let spark = read(sql, true).get_type(&schema).unwrap();
        assert!(
            matches!(spark, DataType::Decimal128(_, _)),
            "{sql}: {spark}"
        );
        let native = read(sql, false).get_type(&schema).unwrap();
        assert_eq!(native, DataType::Float64, "{sql}");
    }
}

#[test]
fn text_without_an_unsuffixed_number_is_not_tagged() {
    for sql in ["d = 1", "1 + 1", "d + 5L", "upper('a')", "(SELECT 1)"] {
        assert!(!has_double_reading(&parsed(sql)).unwrap(), "{sql}");
    }
}

#[test]
fn a_native_frame_reads_text_without_columns_as_the_context_analyzed_it() {
    let schema = DFSchema::empty();
    let subscript = "array(0.1, 0.2)[1]";
    let call = |expr: &Expr| match expr {
        Expr::ScalarFunction(function) => function.func.name().to_string(),
        other => panic!("a function call is expected: {other}"),
    };
    assert_eq!(call(&read(subscript, true)), "array_element");
    assert_ne!(call(&read(subscript, false)), "array_element");
    let guarded = read("5.5 % 0", false).to_string();
    assert!(guarded.contains("nonzero"), "{guarded}");
    let wrapped = read_for_door(parsed("0.1 + 0.2").alias("v") + parsed("d"), false).unwrap();
    assert_eq!(
        literals(wrapped),
        [
            ScalarValue::Float64(Some(0.1)),
            ScalarValue::Float64(Some(0.2))
        ]
    );
    let summed = read("sum(0.5)", false);
    assert_eq!(summed.get_type(&schema).unwrap(), DataType::Float64);
}
