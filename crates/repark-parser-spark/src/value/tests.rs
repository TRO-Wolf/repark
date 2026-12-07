use super::{identifier_value, string_value};
use crate::options::{LexOptions, StringLiterals};

fn plain(text: &str) -> String {
    string_value(text, &LexOptions::default())
}

fn escaped(text: &str) -> String {
    let options = LexOptions {
        string_literals: StringLiterals::AsWritten,
        ..LexOptions::default()
    };
    string_value(text, &options)
}

fn legacy(text: &str) -> String {
    let options = LexOptions {
        string_literals: StringLiterals::LegacyConsecutive,
        ..LexOptions::default()
    };
    string_value(text, &options)
}

#[test]
fn every_escape_decodes() {
    assert_eq!(
        plain(r"'\0\b\n\r\t\Z\%\_\\\'\q\z'"),
        "\0\u{8}\n\r\t\u{1a}\\%\\_\\'qz"
    );
    assert_eq!(plain(r"'Aé\U0001F600\U00000041'"), "A\u{e9}\u{1f600}A");
    assert_eq!(plain(r"'😀'"), "\u{1f600}");
    assert_eq!(plain(r"'\u004'"), "u004");
    assert_eq!(plain(r"'\u12G4'"), "u12G4");
    assert_eq!(plain(r"'\101\012\0\08\128\1'"), "A\n\0\081281");
    assert_eq!(plain(r"'\200'"), "200");
}

#[test]
fn values_outside_utf_16_pairs_follow_java() {
    assert_eq!(plain(r"'\uD800 lone'"), "? lone");
    assert_eq!(plain(r"'\U0010FFFF'"), "\u{10ffff}");
    assert_eq!(plain(r"'\U00110000'"), "??");
    assert_eq!(plain(r"'\UFFFFFFFF'"), "\u{d7bf}?");
}

#[test]
fn doubled_quotes_and_raw_strings() {
    assert_eq!(plain("'it''s'"), "it's");
    assert_eq!(plain("\"say \"\"hi\"\"\""), "say \"hi\"");
    assert_eq!(plain("'sq \"\" kept'"), "sq \"\" kept");
    assert_eq!(plain(r"r'raw\n'"), r"raw\n");
    assert_eq!(plain(r#"R"raw\t""#), r"raw\t");
    assert_eq!(plain(r"'end\\'"), r"end\");
    assert_eq!(plain("''"), "");
}

#[test]
fn the_settings_change_values_as_measured() {
    assert_eq!(escaped("'a''b'"), "a''b");
    assert_eq!(escaped(r"'a\nb'"), r"a\nb");
    assert_eq!(escaped(r"r'a\nb'"), r"'a\nb");
    assert_eq!(escaped("\"x\"\"y\""), "x\"\"y");
    assert_eq!(legacy("'a''b'"), "ab");
    assert_eq!(legacy("\"x\"\"y\""), "xy");
    assert_eq!(legacy(r"'a\nb'"), "a\nb");
    assert_eq!(legacy(r"r'a\nb'"), r"a\nb");
}

#[test]
fn quoted_identifiers_drop_their_quotes_and_halve_doubled_ones() {
    assert_eq!(identifier_value("`a``b`"), "a`b");
    assert_eq!(identifier_value("``"), "");
    assert_eq!(identifier_value("```q```"), "`q`");
    assert_eq!(identifier_value("\"x\"\"y\""), "x\"y");
    assert_eq!(identifier_value("\"a\\\"\""), "a\\\"");
    assert_eq!(identifier_value("`\u{1f600}`"), "\u{1f600}");
}

#[test]
fn malformed_text_never_panics() {
    for text in ["", "'", "r", "r'", "\\", "'\\", "'\\u", "`", "\""] {
        let _ = plain(text);
        let _ = escaped(text);
        let _ = legacy(text);
        let _ = identifier_value(text);
    }
}
