use repark_types::{
    CalendarIntervalValue, CharLength, CharValue, DataType, DayTimeField, DayTimeValue,
    DecimalType, DecimalValue, Scalar, TimeValue, YearMonthField, YearMonthValue,
};

use crate::support::{Json, Table, atom, parse_json, report};

const CELLS: &str = include_str!("../fixtures/scalars.tsv");
const CHARS: &str = include_str!("../fixtures/char_values.tsv");
const EQUALITY: &str = include_str!("../fixtures/value_equality.tsv");

fn ty(text: &str) -> DataType {
    atom(text)
}

fn interval_body(expr: &str) -> Option<(bool, Vec<String>, DataType)> {
    let rest = expr.strip_prefix("INTERVAL '")?;
    let (body, units) = rest.split_once("' ")?;
    let (negative, body) = match body.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, body),
    };
    let parts = body.split(['-', ' ', ':']).map(str::to_string).collect();
    Some((negative, parts, ty(&format!("INTERVAL {units}"))))
}

fn seconds_micros(text: &str) -> u64 {
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    let frac = format!("{frac:0<6}");
    whole.parse::<u64>().expect("seconds") * 1_000_000 + frac.parse::<u64>().expect("fraction")
}

fn interval_scalar(expr: &str) -> Option<Result<Scalar, String>> {
    let (negative, parts, data_type) = interval_body(expr)?;
    let built = match data_type {
        DataType::YearMonthInterval(range) => {
            let nums: Vec<u64> = parts.iter().map(|p| p.parse().expect("number")).collect();
            let (years, months) = match (range.start(), nums.as_slice()) {
                (YearMonthField::Year, [y, m]) => (*y, *m),
                (YearMonthField::Year, [y]) => (*y, 0),
                (YearMonthField::Month, [m]) => (0, *m),
                _ => panic!("year-month body {expr}"),
            };
            YearMonthValue::from_parts(negative, years, months, range)
                .map(Scalar::YearMonthInterval)
        }
        DataType::DayTimeInterval(range) => {
            let fields = [
                DayTimeField::Day,
                DayTimeField::Hour,
                DayTimeField::Minute,
                DayTimeField::Second,
            ];
            let mut values = [0u64; 4];
            let used: Vec<usize> = (0..4)
                .filter(|i| fields[*i] >= range.start() && fields[*i] <= range.end())
                .collect();
            assert_eq!(used.len(), parts.len(), "{expr}");
            for (slot, part) in used.iter().zip(&parts) {
                values[*slot] = if *slot == 3 {
                    seconds_micros(part)
                } else {
                    part.parse().expect("number")
                };
            }
            DayTimeValue::from_parts(negative, values, range).map(Scalar::DayTimeInterval)
        }
        _ => return None,
    };
    Some(built.map_err(|e| e.to_string()))
}

fn calendar(expr: &str) -> Option<Scalar> {
    let args = expr.strip_prefix("make_interval(")?.strip_suffix(')')?;
    let v: Vec<&str> = args.split(", ").collect();
    let int = |i: usize| v[i].parse::<i64>().expect("int");
    let seconds = v[6];
    let (sign, body) = match seconds.strip_prefix('-') {
        Some(b) => (-1, b),
        None => (1, seconds),
    };
    let micros = sign * i64::try_from(seconds_micros(body)).expect("micros");
    Some(Scalar::CalendarInterval(CalendarIntervalValue {
        months: i32::try_from(int(0) * 12 + int(1)).ok()?,
        days: i32::try_from(int(2) * 7 + int(3)).ok()?,
        micros: int(4) * 3_600_000_000 + int(5) * 60_000_000 + micros,
    }))
}

fn from_raw(data_type: &DataType, raw: &str) -> Option<Scalar> {
    if raw == "null" {
        return Some(Scalar::Null(data_type.clone()));
    }
    let (kind, value) = raw.split_once(':')?;
    Some(match (kind, data_type) {
        ("bool", _) => Scalar::Boolean(value == "true"),
        ("int", DataType::Date) => Scalar::Date(value.parse().ok()?),
        ("int", DataType::Timestamp) => Scalar::Timestamp(value.parse().ok()?),
        ("int", DataType::TimestampNtz) => Scalar::TimestampNtz(value.parse().ok()?),
        ("int", DataType::Time(p)) => Scalar::Time(TimeValue::new(value.parse().ok()?, *p).ok()?),
        ("int", DataType::YearMonthInterval(r)) => {
            Scalar::YearMonthInterval(YearMonthValue::new(value.parse().ok()?, *r).ok()?)
        }
        ("int", DataType::DayTimeInterval(r)) => {
            Scalar::DayTimeInterval(DayTimeValue::new(value.parse().ok()?, *r).ok()?)
        }
        ("int", t) => Scalar::integral(t, value.parse().ok()?).ok()?,
        ("f32bits", _) => Scalar::Float(f32::from_bits(u32::from_str_radix(value, 16).ok()?)),
        ("f64bits", _) => Scalar::Double(f64::from_bits(u64::from_str_radix(value, 16).ok()?)),
        ("decimal", DataType::Decimal(d)) => {
            let (unscaled, _) = value.split_once("e-")?;
            Scalar::Decimal(DecimalValue::new(unscaled.parse().ok()?, *d).ok()?)
        }
        ("str", _) => match parse_json(value) {
            Json::Str(s) => Scalar::string(s),
            _ => return None,
        },
        ("hex", _) => Scalar::Binary(
            (0..value.len() / 2)
                .map(|i| u8::from_str_radix(&value[2 * i..2 * i + 2], 16).expect("hex"))
                .collect(),
        ),
        _ => return None,
    })
}

fn refused(group: &str, expr: &str) -> Option<bool> {
    let digits = |s: &str| s.trim_end_matches(['Y', 'S', 'L']).parse::<i128>().ok();
    Some(match group {
        "TINYINT" => Scalar::integral(&DataType::Byte, digits(expr)?).is_err(),
        "SMALLINT" => Scalar::integral(&DataType::Short, digits(expr)?).is_err(),
        "BIGINT" => Scalar::integral(&DataType::Long, digits(expr)?).is_err(),
        "INT" => {
            let inner = expr.strip_prefix("CAST(")?.strip_suffix(" AS INT)")?;
            Scalar::integral(&DataType::Integer, inner.parse().ok()?).is_err()
        }
        "DECIMAL" if expr.ends_with("BD") => {
            let unscaled: i128 = expr.trim_end_matches("BD").parse().ok()?;
            DecimalValue::new(unscaled, DecimalType::new(38, 0).ok()?).is_err()
        }
        "DECIMAL" => {
            let inner = expr.strip_prefix("CAST(")?.strip_suffix(')')?;
            let (number, target) = inner.split_once(" AS ")?;
            let DataType::Decimal(d) = ty(target) else {
                return None;
            };
            let scaled = (number.parse::<f64>().ok()? * 10f64.powi(i32::from(d.scale()))).round();
            DecimalValue::new(format!("{scaled:.0}").parse().ok()?, d).is_err()
        }
        "DATE" => {
            let body = expr.strip_prefix("DATE'")?.strip_suffix('\'')?;
            let (sign, body) = match body.strip_prefix('-') {
                Some(b) => (-1, b),
                None => (1, body.trim_start_matches('+')),
            };
            let mut it = body.split('-');
            let year: i64 = it.next()?.parse().ok()?;
            let month: u32 = it.next()?.parse().ok()?;
            let day: u32 = it.next()?.parse().ok()?;
            Scalar::date(sign * year, month, day).is_err()
        }
        "TIME" => {
            let body = expr.strip_prefix("TIME'")?.strip_suffix('\'')?;
            let hms: Vec<i64> = body.split(':').map(|p| p.parse().expect("time")).collect();
            let nanos = (hms[0] * 3600 + hms[1] * 60 + hms[2]) * 1_000_000_000;
            TimeValue::new(nanos, repark_types::TimePrecision::new(6).ok()?).is_err()
        }
        "INTERVAL YM" | "INTERVAL DT" => interval_scalar(expr)?.is_err(),
        _ => return None,
    })
}

#[test]
fn scalar_literals_print_as_spark_and_out_of_range_values_are_refused() {
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    let mut skipped = Vec::new();
    for row in &table.rows {
        let id = table.cell(row, "id");
        let group = table.cell(row, "group");
        let expr = table.cell(row, "expr");
        if table.cell(row, "status") == "error" {
            match refused(group, expr) {
                Some(true) => {}
                Some(false) => failures.push(format!("{id} {expr}: accepted, Spark refuses")),
                None => skipped.push(format!("{id} {expr}")),
            }
            continue;
        }
        let data_type = ty(table.cell(row, "type_sql"));
        let raw = table.cell(row, "raw");
        let built = match group {
            "CALENDAR" if raw != "null" => calendar(expr),
            _ => from_raw(&data_type, raw),
        };
        let Some(scalar) = built else {
            skipped.push(format!("{id} {expr}"));
            continue;
        };
        let spark = table.cell(row, "literal_sql");
        if scalar.sql() != spark {
            failures.push(format!("{id} {expr}: ours {} spark {spark}", scalar.sql()));
        }
        if let Some(Ok(parts)) = interval_scalar(expr)
            && !parts.is_identical(&scalar)
        {
            failures.push(format!(
                "{id} {expr}: from_parts {} raw {}",
                parts.sql(),
                scalar.sql()
            ));
        }
    }
    eprintln!("scalar cells not checked ({}): {skipped:?}", skipped.len());
    assert_eq!(
        skipped.len(),
        13,
        "unchecked scalar cells changed: {skipped:?}"
    );
    report(
        "scalar literals",
        table.rows.len() - skipped.len(),
        &failures,
    );
}

#[test]
fn char_and_varchar_values_store_as_spark_stores() {
    let table = Table::parse(CHARS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let declared = ty(table.cell(row, "type"));
        let value = table.cell(row, "value");
        let text = value.trim_matches('\'');
        let built = match declared {
            DataType::Char(n) => CharValue::char(text, n),
            DataType::Varchar(n) => CharValue::varchar(text, n),
            _ => panic!("type"),
        };
        let agrees = match (table.cell(row, "status"), &built) {
            ("ok", Ok(v)) => {
                let Json::Str(stored) = parse_json(table.cell(row, "stored")) else {
                    panic!("stored")
                };
                let text = v.text().expect("a short text");
                text == stored && text.chars().count().to_string() == table.cell(row, "length")
            }
            ("error", Err(e)) => e.condition().name() == table.cell(row, "stored"),
            _ => false,
        };
        if !agrees {
            failures.push(format!("{} {value}: ours {built:?}", table.cell(row, "id")));
        }
    }
    let _ = CharLength::new(0);
    report("char values", table.rows.len(), &failures);
}

#[test]
fn value_equality_follows_spark_for_same_typed_values() {
    let table = Table::parse(EQUALITY);
    let nan = Scalar::Double(f64::NAN);
    let neg = Scalar::Double(-0.0);
    let pos = Scalar::Double(0.0);
    let fnan = Scalar::Float(f32::NAN);
    let null = Scalar::Null(DataType::Integer);
    let expected = |id: &str| -> String {
        let row = table
            .rows
            .iter()
            .find(|r| table.cell(r, "id") == id)
            .expect("cell");
        table.cell(row, "result").to_string()
    };
    let shown = |v: Result<Option<bool>, repark_error::Error>| {
        v.expect("decided")
            .map_or("NULL".to_string(), |b| b.to_string())
    };
    assert_eq!(shown(nan.equal_to(&nan).into_result()), expected("V00"));
    assert_eq!(shown(neg.equal_to(&pos).into_result()), expected("V01"));
    assert_eq!(shown(fnan.equal_to(&fnan).into_result()), expected("V02"));
    assert_eq!(
        shown(
            Scalar::Float(-0.0)
                .equal_to(&Scalar::Float(0.0))
                .into_result()
        ),
        expected("V03")
    );
    assert_eq!(
        shown(nan.equal_to(&Scalar::Double(f64::INFINITY)).into_result()),
        expected("V04")
    );
    assert_eq!(shown(null.equal_to(&null).into_result()), expected("V05"));
    assert_eq!(
        null.equal_null_safe(&null)
            .into_result()
            .map(|v| v == Some(true))
            .expect("decided")
            .to_string(),
        expected("V06")
    );
    assert_eq!(
        nan.equal_null_safe(&nan)
            .into_result()
            .map(|v| v == Some(true))
            .expect("decided")
            .to_string(),
        expected("V07")
    );
    assert_eq!(
        shown(
            Scalar::string("a")
                .equal_to(&Scalar::string("a "))
                .into_result()
        ),
        expected("V10")
    );
    assert_eq!(
        shown(
            Scalar::Binary(vec![0])
                .equal_to(&Scalar::Binary(vec![0, 0]))
                .into_result()
        ),
        expected("V11")
    );
    let array = |v: Scalar| {
        Scalar::Array(
            repark_types::ArrayValue::new(DataType::Double, true, vec![v]).expect("array"),
        )
    };
    assert_eq!(
        shown(
            array(nan.clone())
                .equal_to(&array(nan.clone()))
                .into_result()
        ),
        expected("V12")
    );
    assert_eq!(
        shown(
            array(neg.clone())
                .equal_to(&array(pos.clone()))
                .into_result()
        ),
        expected("V13")
    );
    assert!(!neg.is_identical(&pos));
    assert!(nan.is_identical(&nan));
}
