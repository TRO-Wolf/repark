use repark_error::Condition;
use repark_parser_spark::{DEPTH_LIMIT, ParseOptions};

use super::support::{read_ddl, read_schema, read_type};

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("thread")
        .join()
        .expect("no overflow and no panic");
}

fn text(kind: &str, depth: usize) -> String {
    let (open, close) = match kind {
        "array" => ("array<", ">"),
        "map" => ("map<int,", ">"),
        _ => ("struct<a:", ">"),
    };
    format!("{}int{}", open.repeat(depth), close.repeat(depth))
}

#[test]
fn a_deep_type_text_spark_reads_is_read_on_a_small_stack() {
    on_small_stack(|| {
        let read = read_type(&text("array", 750), &ParseOptions::default()).expect("750 arrays");
        assert_eq!(read.nesting(), 750);
    });
}

#[test]
fn the_readers_refuse_past_the_parser_bound_on_a_small_stack() {
    on_small_stack(|| {
        let options = ParseOptions::default();
        for kind in ["array", "map", "struct"] {
            let past = text(kind, DEPTH_LIMIT);
            for refused in [
                read_type(&past, &options).err(),
                read_ddl(&past, &options).err(),
                read_schema(&format!("c {past}"), &options).err(),
            ] {
                assert_eq!(
                    refused.map(|e| e.condition()),
                    Some(Condition::FailedToParseTooComplex),
                    "{kind}"
                );
            }
        }
    });
}
