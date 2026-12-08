use super::*;

fn name(text: &str) -> String {
    Collation::from_name(text).expect(text).name()
}

#[test]
fn collation_names_take_spark_canonical_form() {
    assert_eq!(name("utf8_lcase"), "UTF8_LCASE");
    assert_eq!(name("unicode_ai_ci"), "UNICODE_CI_AI");
    assert_eq!(name("UNICODE_CS_AS"), "UNICODE");
    assert_eq!(name("UNICODE_RTRIM_CI"), "UNICODE_CI_RTRIM");
    assert_eq!(name("EN_usa"), "en_USA");
    assert_eq!(name("zh_hant_hkg_ai"), "zh_Hant_HKG_AI");
    assert_eq!(name("sr_Cyrl_CI"), "sr_Cyrl_CI");
    assert!(
        Collation::from_name("UTF8_BINARY")
            .expect("binary")
            .is_utf8_binary()
    );
}

#[test]
fn invalid_collation_names_are_refused() {
    for bad in [
        "xx",
        "en_XYZ",
        "UNICODE_CI_CI",
        "UNICODE_CI_CS",
        "UTF8_LCASE_CI",
        "UNICODE_RTRIM_RTRIM",
        "",
    ] {
        let error = Collation::from_name(bad).expect_err(bad);
        assert_eq!(error.condition(), Condition::CollationInvalidName);
    }
    let qualified = |parts: &[&str]| {
        Collation::from_qualified(&parts.iter().map(|p| (*p).to_string()).collect::<Vec<_>>())
    };
    assert!(qualified(&["SYSTEM", "builtin", "unicode"]).is_ok());
    assert!(qualified(&["builtin", "UNICODE"]).is_err());
    assert!(qualified(&["x", "y", "UNICODE"]).is_err());
}
