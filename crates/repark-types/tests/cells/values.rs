use repark_types::{DecimalType, DecimalValue, Scalar, TimePrecision, TimeValue};

use crate::support::{Table, report};

const CELLS: &str = include_str!("../fixtures/value_text.tsv");

fn literal(kind: &str, value: &str) -> (Scalar, fn(&str) -> String) {
    let int = || value.parse::<i64>().expect("integer");
    match kind {
        "double" => (
            Scalar::Double(f64::from_bits(value.parse::<u64>().expect("bits"))),
            |t| format!("{t}D"),
        ),
        "float" => (
            Scalar::Float(f32::from_bits(value.parse::<u32>().expect("bits"))),
            |t| format!("CAST('{t}' AS FLOAT)"),
        ),
        "decimal" => {
            let (unscaled, scale) = value.split_once(':').expect("decimal");
            let scale: u32 = scale.parse().expect("scale");
            let data_type = DecimalType::new(38, scale).expect("type");
            let parsed =
                DecimalValue::new(unscaled.parse().expect("unscaled"), data_type).expect("value");
            (Scalar::Decimal(parsed), |t| format!("{t}BD"))
        }
        "date" => (Scalar::Date(i32::try_from(int()).expect("days")), |t| {
            format!("DATE '{t}'")
        }),
        "timestamp" => (Scalar::Timestamp(int()), |t| format!("TIMESTAMP '{t}'")),
        "timestamp_ntz" => (Scalar::TimestampNtz(int()), |t| {
            format!("TIMESTAMP_NTZ '{t}'")
        }),
        "time" => {
            let precision = TimePrecision::new(6).expect("precision");
            (
                Scalar::Time(TimeValue::new(int(), precision).expect("time")),
                |t| format!("TIME '{t}'"),
            )
        }
        other => panic!("kind {other}"),
    }
}

#[test]
fn value_text_equals_spark_on_every_cell() {
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let (scalar, spell) = literal(table.cell(row, "kind"), table.cell(row, "value"));
        let spark = spell(table.cell(row, "text"));
        if scalar.sql() != spark {
            failures.push(format!(
                "{}: ours {} spark {spark}",
                table.cell(row, "id"),
                scalar.sql()
            ));
        }
    }
    report("value text", table.rows.len(), &failures);
}
