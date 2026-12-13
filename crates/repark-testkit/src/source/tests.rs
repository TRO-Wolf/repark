use repark_plan_spec::Origin;

use super::Source;

#[test]
fn a_fragment_gets_its_character_span_line_and_column() {
    let source = Source::new("SELECT a\nFROM t JOIN t");
    assert_eq!(source.all().span(), Origin::text(0, 21, 1, 0).span());
    assert_eq!(
        source.at("FROM").unwrap().span(),
        Origin::text(9, 12, 2, 0).span()
    );
    assert_eq!(
        source.nth("t", 0).unwrap().span(),
        Origin::text(14, 14, 2, 5).span()
    );
    assert_eq!(
        source.nth("t", 1).unwrap().span(),
        Origin::text(21, 21, 2, 12).span()
    );
    assert_eq!(
        source.after("JOIN", "t").unwrap().span(),
        Origin::text(21, 21, 2, 12).span()
    );
}

#[test]
fn characters_not_bytes_set_the_span() {
    let source = Source::new("SELECT 'é' AS x");
    assert_eq!(
        source.at("x").unwrap().span(),
        Origin::text(14, 14, 1, 14).span()
    );
}

#[test]
fn a_missing_fragment_is_an_error_naming_it() {
    let source = Source::new("SELECT 1");
    assert!(
        source
            .at("FROM")
            .unwrap_err()
            .message()
            .contains("\"FROM\"")
    );
    assert!(source.at("").is_err());
}
