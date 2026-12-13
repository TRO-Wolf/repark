use std::time::Instant;

use super::on_small_stack;
use crate::Error;
use crate::text::{MAX_TEXT_BYTES, Reader, Text, Token, Writer, print_value, read_value};

const HELD_SLACK: usize = 256;

struct Wide {
    fields: u64,
    comment: bool,
}

impl Text for Wide {
    fn write(&self, w: &mut Writer) {
        w.open("struct");
        for id in 0..self.fields {
            w.open("field");
            w.string(&format!("column_with_a_long_name_{id}"));
            w.atom("int");
            w.atom("true");
            if self.comment {
                w.field("comment");
                w.string("the comment of a column in a wide table");
            }
            w.field("id");
            id.write(w);
            w.close();
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("struct")?;
        let mut fields = 0;
        let mut comment = false;
        while r.peek() == Some(&Token::Open) {
            r.open("field")?;
            r.string()?;
            r.atom()?;
            r.atom()?;
            if r.peek() == Some(&Token::Atom(":comment".into())) {
                r.field("comment")?;
                r.string()?;
                comment = true;
            }
            r.field("id")?;
            u64::read(r)?;
            r.close()?;
            fields += 1;
        }
        r.close()?;
        Ok(Self { fields, comment })
    }
}

fn indents(text: &str) -> Vec<usize> {
    text.lines()
        .skip(1)
        .map(|line| line.len() - line.trim_start().len())
        .collect()
}

#[test]
fn every_broken_sibling_indents_by_its_depth() {
    let text = print_value(&Wide {
        fields: 4,
        comment: false,
    })
    .expect("a stored text");
    assert_eq!(text.lines().count(), 3, "{text}");
    assert_eq!(indents(&text), [4, 4], "{text}");
    assert!(
        text.lines()
            .skip(1)
            .all(|line| line.starts_with("    :id ")),
        "{text}"
    );
}

#[test]
fn indentation_stops_at_sixty_four_columns() {
    let mut w = Writer::new();
    for _ in 0..100 {
        w.open("Node");
        w.field("name");
        w.string(&"n".repeat(60));
        w.field("input");
    }
    w.atom("-");
    for _ in 0..100 {
        w.close();
    }
    let text = w.finish().expect("a stored text");
    let deepest = indents(&text).into_iter().max().unwrap_or_default();
    assert_eq!(deepest, 64, "{text}");
    for (index, indent) in indents(&text).into_iter().enumerate() {
        assert_eq!(
            indent,
            (2 * (index + 1).div_ceil(2)).min(64),
            "line {index}"
        );
    }
}

#[test]
fn printed_size_is_linear_in_the_number_of_fields() {
    on_small_stack(|| {
        let mut per_field = Vec::new();
        for fields in [1_000_u64, 10_000, 100_000] {
            let started = Instant::now();
            let wide = Wide {
                fields,
                comment: true,
            };
            let text = print_value(&wide).expect("a stored text");
            let printed = started.elapsed();
            let back = read_value::<Wide>(&text).expect("read back");
            assert_eq!((back.fields, back.comment), (fields, true));
            assert!(indents(&text).iter().all(|indent| *indent == 4));
            let milli = text.len() * 1_000 / usize::try_from(fields).unwrap_or(1);
            println!(
                "fields={fields} bytes={} milli_per_field={milli} print={printed:?} total={:?}",
                text.len(),
                started.elapsed()
            );
            per_field.push(milli);
        }
        let low = per_field.iter().copied().min().unwrap_or_default();
        let high = per_field.iter().copied().max().unwrap_or_default();
        assert!(high * 10 <= low * 11, "{per_field:?}");
    });
}

fn held_while_reading(text: &str) -> usize {
    let mut reader = Reader::new(text, crate::text::MAX_DEPTH).expect("read");
    let mut most = reader.held();
    while reader.peek().is_some() {
        reader.atom().ok();
        most = most.max(reader.held());
    }
    most
}

#[test]
fn the_reader_holds_at_most_twice_its_text() {
    let big = "x".repeat(1 << 20);
    let texts = [
        format!("\"{big}\""),
        format!("\"{big}\" \"{big}\" \"{big}\""),
        "a ".repeat(1 << 18),
        "[".repeat(1 << 16),
        "()".repeat(1 << 17),
        print_value(&Wide {
            fields: 2_000,
            comment: true,
        })
        .expect("a stored text"),
        String::new(),
    ];
    for text in texts {
        let held = held_while_reading(&text);
        assert!(
            held <= 2 * text.len() + HELD_SLACK,
            "{held} for {}",
            text.len()
        );
    }
}

#[test]
fn a_text_past_the_byte_bound_is_refused_before_it_is_read() {
    let past = format!("{}1", " ".repeat(MAX_TEXT_BYTES));
    let started = Instant::now();
    let error = read_value::<i32>(&past).expect_err("past the bound");
    assert!(
        error
            .message()
            .contains("longer than the limit of 268435456 bytes"),
        "{}",
        error.message()
    );
    assert!(error.message().contains("line 1, column 1"));
    println!("refused in {:?}", started.elapsed());
}
