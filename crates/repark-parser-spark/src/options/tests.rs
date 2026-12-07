use repark_conf::Settings;
use repark_conf::keys::{
    ANSI_DOUBLE_QUOTED_IDENTIFIERS, ANSI_ENABLED, ANSI_ENFORCE_RESERVED_KEYWORDS,
    ESCAPED_STRING_LITERALS, LEGACY_CONSECUTIVE_STRING_LITERALS,
};

use super::{LexOptions, StringLiterals};

fn options(values: &[(&str, &str)]) -> LexOptions {
    let mut settings = Settings::new();
    for (key, value) in values {
        assert_eq!(settings.set(key, value), Ok(()));
    }
    LexOptions::from_snapshot(&settings.snapshot())
}

#[test]
fn spark_s_defaults_reach_no_option() {
    assert_eq!(options(&[]), LexOptions::default());
}

#[test]
fn reserved_keywords_need_ansi_and_enforcement() {
    let enforce = ANSI_ENFORCE_RESERVED_KEYWORDS.key;
    assert!(options(&[(enforce, "true")]).reserved_keywords);
    assert!(!options(&[(enforce, "true"), (ANSI_ENABLED.key, "false")]).reserved_keywords);
    assert!(!options(&[(ANSI_ENABLED.key, "true")]).reserved_keywords);
}

#[test]
fn each_setting_reaches_its_option() {
    assert!(options(&[(ANSI_DOUBLE_QUOTED_IDENTIFIERS.key, "true")]).double_quoted_identifiers);
    let escaped = ESCAPED_STRING_LITERALS.key;
    let consecutive = LEGACY_CONSECUTIVE_STRING_LITERALS.key;
    assert_eq!(
        options(&[(escaped, "true")]).string_literals,
        StringLiterals::AsWritten
    );
    assert_eq!(
        options(&[(consecutive, "TRUE")]).string_literals,
        StringLiterals::LegacyConsecutive
    );
    assert_eq!(
        options(&[(escaped, "true"), (consecutive, "true")]).string_literals,
        StringLiterals::AsWritten
    );
}
