use super::*;
use crate::literal::{DayTimeValue, Scalar};

fn parsed(text: &str) -> Result<DataType, Error> {
    parse_data_type(text, ParseOptions::default())
}

fn condition(text: &str) -> Condition {
    parsed(text).expect_err(text).condition()
}

#[test]
fn interval_day_keeps_its_range_g9_003() {
    let day = parsed("INTERVAL DAY").expect("type");
    let DataType::DayTimeInterval(range) = &day else {
        panic!(
            "INTERVAL DAY must stay a day-time interval, found {}",
            day.sql()
        )
    };
    assert_eq!(
        (range.start(), range.end()),
        (DayTimeField::Day, DayTimeField::Day)
    );
    assert_eq!(day.sql(), "INTERVAL DAY");
    assert!(!day.equals_exact(&DataType::CalendarInterval));
    assert!(!day.equals_exact(&parsed("INTERVAL DAY TO SECOND").expect("type")));
    let one_day = DayTimeValue::new(86_400_000_000, *range).expect("value");
    let literal = Scalar::DayTimeInterval(one_day);
    assert_eq!(literal.sql(), "INTERVAL '1' DAY");
    assert!(literal.data_type().equals_exact(&day));
    assert!(DayTimeValue::new(3_600_000_000, *range).is_err());
}

#[test]
fn every_interval_range_parses_prints_and_parses_back() {
    let words = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"];
    let mut seen: Vec<DataType> = Vec::new();
    for start in words {
        for end in words {
            let text = if start == end {
                format!("INTERVAL {start}")
            } else {
                format!("INTERVAL {start} TO {end}")
            };
            let Ok(found) = parsed(&text) else { continue };
            assert_eq!(found.sql(), text);
            assert!(parsed(&found.sql()).expect("again").equals_exact(&found));
            assert!(
                !seen.iter().any(|s| s.equals_structurally(&found, true)),
                "{text}"
            );
            seen.push(found);
        }
    }
    assert_eq!(seen.len(), 13);
}

#[test]
fn spellings_normalize_as_spark_does() {
    let same = [
        ("INTEGER", "INT"),
        ("long", "BIGINT"),
        ("BYTE", "TINYINT"),
        ("short", "SMALLINT"),
        ("REAL", "FLOAT"),
        ("DEC(5)", "DECIMAL(5,0)"),
        ("numeric", "DECIMAL(10,0)"),
        ("TIMESTAMP_LTZ", "TIMESTAMP"),
        ("timestamp without time zone", "TIMESTAMP_NTZ"),
        ("time", "TIME(6)"),
        ("character(2)", "CHAR(2)"),
        ("STRUCT<>", "STRUCT<>"),
        ("struct< >", "STRUCT<>"),
        ("map<string,int>", "MAP<STRING, INT>"),
    ];
    for (text, sql) in same {
        assert_eq!(parsed(text).expect(text).sql(), sql, "{text}");
    }
    let ntz = ParseOptions {
        default_timestamp: DefaultTimestamp::Ntz,
    };
    assert_eq!(
        parse_data_type("TIMESTAMP", ntz).expect("ntz").sql(),
        "TIMESTAMP_NTZ"
    );
}

#[test]
fn refusals_carry_spark_conditions() {
    assert_eq!(condition("CHAR"), Condition::DatatypeMissingSize);
    assert_eq!(condition("ARRAY"), Condition::IncompleteTypeDefinitionArray);
    assert_eq!(condition("MAP"), Condition::IncompleteTypeDefinitionMap);
    assert_eq!(
        condition("STRUCT"),
        Condition::IncompleteTypeDefinitionStruct
    );
    assert_eq!(condition("ARRAY<>"), Condition::ParseSyntaxError);
    assert_eq!(
        condition("DECIMAL(39)"),
        Condition::DecimalPrecisionExceedsMaxPrecision
    );
    assert_eq!(condition("DECIMAL(5,6)"), Condition::LegacyErrorTemp1228);
    assert_eq!(
        condition("INTERVAL HOUR TO HOUR"),
        Condition::InvalidIntervalFormatUnsupportedFromToExpression
    );
    assert_eq!(
        condition("INTERVAL DAY TO DAY"),
        Condition::ParseSyntaxError
    );
    assert_eq!(condition("TIME(7)"), Condition::UnsupportedTimePrecision);
    assert_eq!(
        condition("STRING COLLATE xx"),
        Condition::CollationInvalidName
    );
    assert_eq!(condition("GEOMETRY(4269)"), Condition::StInvalidSridValue);
    assert_eq!(condition("foo(1,2)"), Condition::UnsupportedDatatype);
    assert_eq!(condition("STRUCT<a-b INT>"), Condition::InvalidIdentifier);
    assert_eq!(
        condition("CHAR(2147483648)"),
        Condition::ReparkTypeIntegerOutOfRange
    );
    assert_eq!(condition(" "), Condition::ParseEmptyStatement);
    assert_eq!(
        condition("INT /* open"),
        Condition::UnclosedBracketedComment
    );
    assert_eq!(
        condition("MAP<DECIMAL(39,0), INT,>"),
        Condition::ParseSyntaxError
    );
}

#[test]
fn comments_follow_spark_string_rules() {
    let text = r"STRUCT<a INT COMMENT 'x' 'y', b INT COMMENT 'it\'s', c INT COMMENT r'raw\n', d INT COMMENT 'A\101'>";
    let read = parsed(text).expect("struct");
    let DataType::Struct(fields) = &read else {
        panic!("struct")
    };
    let comments: Vec<&str> = fields.iter().filter_map(Field::comment).collect();
    assert_eq!(comments, ["xy", "it's", "raw\\n", "AA"]);
}

#[test]
fn ddl_falls_back_to_a_table_schema() {
    let schema = parse_ddl(
        "a INT NOT NULL, `b c` STRING COMMENT 'x'",
        ParseOptions::default(),
    )
    .expect("schema");
    assert_eq!(
        schema.sql(),
        "STRUCT<a: INT NOT NULL, `b c`: STRING COMMENT 'x'>"
    );
    let error = parse_ddl("DECIMAL(2147483648)", ParseOptions::default()).expect_err("bad");
    assert_eq!(error.condition(), Condition::InvalidSchemaParseError);
    let first = parse_ddl("foo", ParseOptions::default()).expect_err("bad");
    assert_eq!(first.condition(), Condition::UnsupportedDatatype);
}

#[test]
fn char_stays_char_and_varchar_stays_varchar() {
    let char_type = parsed("CHAR(5)").expect("char");
    assert!(matches!(char_type, DataType::Char(n) if n.get() == 5));
    assert!(matches!(
        parsed("CHARACTER(5)").expect("character"),
        DataType::Char(_)
    ));
    assert!(matches!(
        parsed("VARCHAR(5)").expect("varchar"),
        DataType::Varchar(_)
    ));
    assert!(!char_type.equals_exact(&parsed("VARCHAR(5)").expect("varchar")));
}

#[test]
fn a_hint_opener_is_not_a_comment() {
    assert_eq!(condition("INT /*+ hint */"), Condition::ParseSyntaxError);
    assert_eq!(parsed("INT /* a /*+ b */").expect("nested").sql(), "INT");
    assert_eq!(
        parsed("INT /* a /* b */ c */").expect("nested").sql(),
        "INT"
    );
}

#[test]
fn identifier_letters_are_the_lexer_letters_measured_on_spark() {
    let measured: Vec<(u32, u32)> = include_str!("../../tests/fixtures/letters.tsv")
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            Some((
                fields.get(4)?.parse::<u32>().ok()?,
                fields.get(5)?.parse::<u32>().ok()?,
            ))
        })
        .collect();
    assert_eq!(measured.len(), 658);
    for c in (0x80..=0x10_ffff).filter_map(char::from_u32) {
        let code = u32::from(c);
        let index = measured.partition_point(|(low, _)| *low <= code);
        let expected = index
            .checked_sub(1)
            .and_then(|i| measured.get(i))
            .is_some_and(|(_, high)| code <= *high);
        assert_eq!(letters::is_letter(c), expected, "{code:x}");
    }
}
