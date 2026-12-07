use std::panic::catch_unwind;

use repark_types::{
    ArrayValue, CharLength, CharValue, Collation, DataType, DayTimeField, DayTimeRange,
    DayTimeValue, DecimalType, DecimalValue, Field, GeographySrid, GeometrySrid, MapValue,
    ParseOptions, Scalar, StructValue, TimePrecision, TimeValue, YearMonthField, YearMonthRange,
    YearMonthValue, parse_data_type, parse_ddl, parse_table_schema,
};

const PIECES: [&str; 64] = [
    "int",
    "string",
    "array",
    "map",
    "struct",
    "<",
    ">",
    ",",
    ":",
    "(",
    ")",
    "decimal",
    "char",
    "varchar",
    "interval",
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "to",
    "time",
    "timestamp",
    "without",
    "zone",
    "collate",
    "UTF8_LCASE",
    "unicode_ci",
    "not",
    "null",
    "comment",
    "'x'",
    "\"y\"",
    "`q`",
    "-",
    "--",
    "\r",
    "\n",
    "/*",
    "*/",
    "/*+",
    " ",
    "\u{3000}",
    "1",
    "38",
    "39",
    "2147483648",
    "-1",
    "a",
    "b",
    "ı",
    "ſ",
    "Ⅻ",
    "\\",
    "'",
    "`",
    "geometry",
    "geography",
    "any",
    "4326",
    "variant",
    "void",
    "binary",
];

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    fn text(&mut self) -> String {
        let mut text = String::new();
        for _ in 0..self.below(24) {
            match self.below(10) {
                0 => text.push(
                    char::from_u32(u32::try_from(self.next() % 0x11_0000).unwrap_or(0))
                        .unwrap_or('?'),
                ),
                1 => text.push(char::from(u8::try_from(self.next() % 128).unwrap_or(0))),
                _ => text.push_str(PIECES[self.below(PIECES.len())]),
            }
        }
        text
    }

    fn small(&mut self, bound: usize) -> u32 {
        u32::try_from(self.below(bound)).unwrap_or(0)
    }

    fn word(&mut self) -> u32 {
        u32::try_from(self.next() >> 32).unwrap_or(0)
    }

    fn wide(&mut self) -> i128 {
        let high = i128::from(self.next()) - i128::from(u64::MAX / 2);
        match self.below(4) {
            0 => high,
            1 => high << 64 | i128::from(self.next()),
            2 => i128::from(self.next() % 1000) - 500,
            _ => [i128::MIN, i128::MAX, 0, -1, 1][self.below(5)],
        }
    }
}

fn day_time(random: &mut Random) -> DayTimeRange {
    let fields = [
        DayTimeField::Day,
        DayTimeField::Hour,
        DayTimeField::Minute,
        DayTimeField::Second,
    ];
    let start = fields[random.below(4)];
    let end = fields[random.below(4)];
    DayTimeRange::new(start, end)
        .unwrap_or_else(|_| DayTimeRange::new(start, start).expect("range"))
}

fn year_month(random: &mut Random) -> YearMonthRange {
    let fields = [YearMonthField::Year, YearMonthField::Month];
    let start = fields[random.below(2)];
    YearMonthRange::new(start, fields[random.below(2)])
        .unwrap_or_else(|_| YearMonthRange::new(start, start).expect("range"))
}

fn narrow(value: i128) -> i64 {
    i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

fn one_value(random: &mut Random) -> usize {
    let mut made = 0;
    let wide = random.wide();
    made += usize::from(Scalar::date(narrow(wide), random.small(14), random.small(33)).is_ok());
    let types = [
        DataType::Byte,
        DataType::Short,
        DataType::Integer,
        DataType::Long,
        DataType::Double,
    ];
    made += usize::from(Scalar::integral(&types[random.below(5)], random.wide()).is_ok());
    let precision = random.small(42);
    if let Ok(decimal) = DecimalType::new(precision, random.small(42)) {
        made += usize::from(DecimalValue::new(random.wide(), decimal).is_ok());
    }
    made += usize::from(DecimalType::new(random.word(), random.word()).is_ok());
    if let Ok(length) = CharLength::new(random.next() % 64) {
        let text = random.text();
        made += usize::from(CharValue::char(&text, length).is_ok());
        made += usize::from(CharValue::varchar(&text, length).is_ok());
    }
    made += usize::from(CharLength::new(random.next()).is_ok());
    if let Ok(precision) = TimePrecision::new(random.small(9)) {
        made += usize::from(TimeValue::new(narrow(random.wide()), precision).is_ok());
    }
    let ym = year_month(random);
    made += usize::from(
        YearMonthValue::new(i32::try_from(narrow(random.wide()) >> 32).unwrap_or(0), ym).is_ok(),
    );
    made += usize::from(
        YearMonthValue::from_parts(random.below(2) == 0, random.next(), random.next() % 30, ym)
            .is_ok(),
    );
    let dt = day_time(random);
    made += usize::from(DayTimeValue::new(narrow(random.wide()), dt).is_ok());
    let parts = [
        random.next(),
        random.next() % 30,
        random.next() % 70,
        random.next(),
    ];
    made += usize::from(DayTimeValue::from_parts(random.below(2) == 0, parts, dt).is_ok());
    made += usize::from(Collation::from_name(&random.text()).is_ok());
    made += usize::from(GeometrySrid::code(narrow(random.wide())).is_ok());
    made += usize::from(GeographySrid::code(narrow(random.wide())).is_ok());
    let collation =
        Collation::from_name(["UTF8_LCASE", "UNICODE_CI", "UTF8_BINARY_RTRIM"][random.below(3)])
            .expect("collation");
    let string = DataType::String(collation);
    let key = Scalar::String(random.text(), collation);
    let other = Scalar::String(random.text(), collation);
    let entries = vec![
        (key.clone(), Scalar::Integer(1)),
        (other.clone(), Scalar::Null(DataType::Integer)),
    ];
    made += usize::from(
        MapValue::new(
            string.clone(),
            DataType::Integer,
            random.below(2) == 0,
            entries,
        )
        .is_ok(),
    );
    made += usize::from(
        ArrayValue::new(
            string.clone(),
            false,
            vec![key.clone(), Scalar::Null(string.clone())],
        )
        .is_ok(),
    );
    let fields = vec![Field::new(random.text(), string, random.below(2) == 0)];
    if let Ok(value) = StructValue::new(fields, vec![key.clone()]) {
        made += usize::from(!Scalar::Struct(value).sql().is_empty());
    }
    made += usize::from(key.equals_sql(&other).is_ok());
    made
}

fn one_text(random: &mut Random) -> usize {
    let text = random.text();
    let options = ParseOptions::default();
    let mut read = 0;
    for result in [
        parse_data_type(&text, options).map(|t| t.sql()),
        parse_table_schema(&text, options).map(|s| s.to_struct().catalog_string()),
        parse_ddl(&text, options).map(|t| t.simple_string()),
    ] {
        read += usize::from(result.is_ok());
    }
    read
}

#[test]
fn generated_texts_and_values_never_panic() {
    let cases: usize = std::env::var("REPARK_FUZZ_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20_000);
    let seed: u64 = std::env::var("REPARK_FUZZ_SEED")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0x5eed_f2d1);
    let outcome = catch_unwind(move || {
        let mut random = Random(seed | 1);
        let mut accepted = 0usize;
        for _ in 0..cases {
            accepted += one_text(&mut random);
            accepted += one_value(&mut random);
        }
        accepted
    });
    let accepted = outcome.expect("no panic on any generated input");
    eprintln!("fuzz: {cases} texts and {cases} value rounds, {accepted} accepted");
    assert!(accepted > 0);
}
