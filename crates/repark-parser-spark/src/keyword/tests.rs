use super::table::{ALIASES, KEYWORDS};
use super::{Keyword, LONGEST};
use crate::options::LexOptions;

const MEASURED_ANSI_RESERVED: &str = "ALL AND ANY AS AUTHORIZATION BOTH CALL CASE CAST CHECK COLLATE \
     COLLATION COLUMN CONSTRAINT CREATE CROSS CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER \
     DISTINCT ELSE END ESCAPE EXCEPT EXECUTE FALSE FETCH FILTER FOR FOREIGN FROM FULL GRANT GROUP \
     HAVING IN INNER INTERSECT INTO IS JOIN LATERAL LEADING LEFT NATURAL NOT NULL OFFSET ON ONLY OR \
     ORDER OUTER OVERLAPS PRIMARY RECURSIVE REFERENCES RIGHT SELECT SESSION_USER SOME SQL TABLE THEN \
     TIME TO TRAILING UNION UNIQUE UNKNOWN USER USING WHEN WHERE WITH WITHIN";

const STRICT_NON_RESERVED: &str = "ANTI CROSS EXCEPT FULL INNER INTERSECT JOIN LATERAL LEFT NATURAL \
     ON RIGHT SEMI MINUS UNION USING";

#[test]
fn the_table_is_sorted_by_spelling_and_indexed_by_the_keyword() {
    assert_eq!(KEYWORDS.len(), 397);
    for (index, row) in KEYWORDS.iter().enumerate() {
        assert_eq!(row.0 as usize, index, "{}", row.1);
        assert!(row.1.len() <= LONGEST, "{}", row.1);
        if let Some(next) = KEYWORDS.get(index + 1) {
            assert!(row.1 < next.1, "{} before {}", row.1, next.1);
        }
    }
}

#[test]
fn the_ansi_reserved_set_is_the_measured_one() {
    let reserved: Vec<&str> = KEYWORDS
        .iter()
        .filter(|row| row.2.reserved_under_ansi)
        .map(|row| row.1)
        .collect();
    let measured: Vec<&str> = MEASURED_ANSI_RESERVED.split_whitespace().collect();
    assert_eq!(reserved, measured);
    let ansi = LexOptions {
        reserved_keywords: true,
        ..LexOptions::default()
    };
    let default = LexOptions::default();
    assert!(Keyword::Select.is_reserved(&ansi));
    assert!(!Keyword::Select.is_reserved(&default));
    assert!(!Keyword::Explain.is_reserved(&ansi));
    assert!(Keyword::all().all(|keyword| !keyword.is_reserved(&default)));
}

#[test]
fn the_strict_non_reserved_set_is_the_grammar_s() {
    let mut strict: Vec<&str> = KEYWORDS
        .iter()
        .filter(|row| row.2.strict_non_reserved)
        .map(|row| row.1)
        .collect();
    strict.sort_unstable();
    let mut expected: Vec<&str> = STRICT_NON_RESERVED.split_whitespace().collect();
    expected.sort_unstable();
    assert_eq!(strict, expected);
    let default = LexOptions::default();
    let ansi = LexOptions {
        reserved_keywords: true,
        ..LexOptions::default()
    };
    assert!(Keyword::Join.is_strict_non_reserved(&default));
    assert!(!Keyword::Join.is_strict_non_reserved(&ansi));
    assert!(!Keyword::Select.is_strict_non_reserved(&default));
}

#[test]
fn words_fold_as_spark_upper_cases_them() {
    assert_eq!(Keyword::from_word("select"), Some(Keyword::Select));
    assert_eq!(Keyword::from_word("SeLeCt"), Some(Keyword::Select));
    assert_eq!(Keyword::from_word("\u{17f}elect"), Some(Keyword::Select));
    assert_eq!(Keyword::from_word("\u{131}nsert"), Some(Keyword::Insert));
    assert_eq!(Keyword::from_word("regexp"), Some(Keyword::Rlike));
    assert_eq!(Keyword::from_word("Temp"), Some(Keyword::Temporary));
    assert_eq!(Keyword::from_word("x"), Some(Keyword::X));
    assert_eq!(Keyword::from_word("selectx"), None);
    assert_eq!(Keyword::from_word("s\u{e9}lect"), None);
    assert_eq!(Keyword::from_word(""), None);
    assert_eq!(Keyword::from_word("SELECT_SELECT_SELECT_SELECT"), None);
    for (spelling, keyword) in ALIASES {
        assert_eq!(Keyword::from_word(spelling), Some(keyword));
    }
    for keyword in Keyword::all() {
        assert_eq!(Keyword::from_word(keyword.spelling()), Some(keyword));
        assert_eq!(
            Keyword::from_word(&keyword.spelling().to_lowercase()),
            Some(keyword)
        );
    }
}
