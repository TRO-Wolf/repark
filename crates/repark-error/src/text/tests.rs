use super::{MAX_DEPTH, Reader, Text, Token, Writer, escape, print_value, read_value, unescape};
use crate::Span;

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

const SMALL_STACK: usize = 2 << 20;

pub(super) fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("spawn")
        .join()
        .expect("the work finished on a 2 MiB stack");
}

#[test]
fn strings_round_trip_every_escape() {
    let value = "q\"b\\n\nt\tr\rc\u{1}\u{7f}z é 🦀".to_string();
    let text = print_value(&value).expect("a stored text");
    assert_eq!(text, "\"q\\\"b\\\\n\\nt\\tr\\rc\\u{1}\\u{7f}z é 🦀\"\n");
    assert_eq!(read_value::<String>(&text).expect("read"), value);
    for bad in [
        "\"\\q\"",
        "\"\\u{}\"",
        "\"\\u{110000}\"",
        "\"\\u{zz}\"",
        "\"\\u{1F980}\"",
        "\"open",
        "\"\\",
    ] {
        assert!(read_value::<String>(bad).is_err(), "read {bad}");
    }
}

#[test]
fn primitives_round_trip() {
    let list: Vec<Option<i64>> = vec![Some(i64::MIN), None, Some(7)];
    assert_eq!(
        print_value(&list).expect("a stored text"),
        "[-9223372036854775808 - 7]\n"
    );
    assert_eq!(
        read_value::<Vec<Option<i64>>>("[-9223372036854775808 - 7]").expect("read"),
        list
    );
    for number in [
        0.1,
        -0.0,
        f64::INFINITY,
        f64::from_bits(0x7ff8_0000_0000_0003),
    ] {
        let back = read_value::<f64>(&print_value(&number).expect("a stored text")).expect("read");
        assert_eq!(back.to_bits(), number.to_bits());
    }
    assert_eq!(read_value::<char>("\"x\"").expect("read"), 'x');
    assert!(read_value::<char>("\"xy\"").is_err());
    assert!(read_value::<u32>("-1").is_err());
    assert!(read_value::<bool>("maybe").is_err());
}

#[test]
fn a_span_prints_as_one_word() {
    let span = Span {
        start: 3,
        stop: 9,
        line: 2,
        column: 1,
    };
    assert_eq!(print_value(&span).expect("a stored text"), "@3-9/2:1\n");
    assert_eq!(read_value::<Span>("@3-9/2:1").expect("read"), span);
    for bad in ["@3-9/2", "3-9/2:1", "@x-9/2:1", "@3-9/2:1:0"] {
        assert!(read_value::<Span>(bad).is_err(), "read {bad}");
    }
}

#[test]
fn trailing_text_is_refused_with_its_place() {
    let error = read_value::<i32>("1\n  2").expect_err("trailing text");
    assert!(
        error.message().contains("line 2, column 3"),
        "{}",
        error.message()
    );
    let early = read_value::<Vec<i32>>("[1\n2").expect_err("ends early");
    assert!(
        early.message().contains("line 2, column 2"),
        "{}",
        early.message()
    );
}

#[test]
fn text_past_the_bound_is_refused() {
    let at = format!("{}{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
    assert!(Reader::new(&at, MAX_DEPTH).is_ok());
    let past = format!("{}{}", "[".repeat(MAX_DEPTH + 1), "]".repeat(MAX_DEPTH + 1));
    let Err(error) = Reader::new(&past, MAX_DEPTH) else {
        panic!("a text past the bound was read");
    };
    let place = format!("line 1, column {}", MAX_DEPTH + 1);
    assert!(error.message().contains(&place), "{}", error.message());
    assert!(read_value::<Vec<Vec<i32>>>("[[[1]]]").is_err());
}

struct Deep(usize);

impl Text for Deep {
    fn write(&self, w: &mut Writer) {
        for _ in 0..self.0 {
            w.open_list();
        }
        w.atom("x");
        for _ in 0..self.0 {
            w.close();
        }
    }

    fn read(r: &mut Reader) -> Result<Self, crate::Error> {
        let mut depth = 0;
        while r.peek() == Some(&Token::ListOpen) {
            r.expect(&Token::ListOpen)?;
            depth += 1;
        }
        r.atom()?;
        for _ in 0..depth {
            if !r.list_end() {
                return Err(r.error("expected ]"));
            }
        }
        Ok(Self(depth))
    }
}

#[test]
fn writing_and_reading_at_the_bound_fit_a_small_stack() {
    on_small_stack(|| {
        let text = print_value(&Deep(MAX_DEPTH)).expect("a stored text");
        assert_eq!(text.trim_end().len(), 2 * MAX_DEPTH + 1);
        assert!(!text.trim_end().contains('\n'));
        assert_eq!(read_value::<Deep>(&text).expect("read").0, MAX_DEPTH);
        assert!(
            read_value::<Deep>(&print_value(&Deep(MAX_DEPTH + 1)).expect("a stored text")).is_err()
        );
    });
}

#[test]
fn a_long_group_breaks_at_its_labels() {
    let mut w = Writer::new();
    w.open("Node");
    for name in ["first", "second", "third"] {
        w.field(name);
        w.string(&name.repeat(12));
    }
    w.open_list();
    w.atom("a");
    w.atom("b");
    w.close();
    w.close();
    let text = w.finish().expect("a stored text");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 5, "{text}");
    assert_eq!(lines[0], "(Node");
    assert!(lines[1].starts_with("  :first \"firstfirst"));
    assert_eq!(lines[4], "  [a b])");
}

mod canonical;
mod layout;
