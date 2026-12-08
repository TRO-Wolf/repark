use super::{escape, unescape};

#[test]
fn escaped_text_holds_no_tab_newline_or_carriage_return_and_reads_back() {
    let value = "a\tb\nc\rd\\e \"f\" 'g' \\n é";
    let escaped = escape(value);
    assert!(!escaped.contains(['\t', '\n', '\r']));
    assert_eq!(escaped, "a\\tb\\nc\\rd\\\\e \"f\" 'g' \\\\n é");
    assert_eq!(unescape(&escaped).as_deref(), Some(value));
}

#[test]
fn a_malformed_escape_is_refused() {
    assert_eq!(unescape("a\\x"), None);
    assert_eq!(unescape("trailing\\"), None);
    assert_eq!(unescape("raw\ttab"), None);
    assert_eq!(unescape("raw\nnewline"), None);
    assert_eq!(unescape("").as_deref(), Some(""));
}
