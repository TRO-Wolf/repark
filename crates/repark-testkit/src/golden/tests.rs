use std::path::PathBuf;

use super::{Outcome, bless_list, line_diff, run};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str, cases: &[(&str, &str)]) -> Self {
        let dir = std::env::temp_dir().join(format!("repark-golden-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (case, text) in cases {
            std::fs::write(dir.join(format!("{case}.txt")), text).unwrap();
        }
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn shout(input: &str) -> String {
    format!("{}\n", input.to_uppercase())
}

#[test]
fn a_passing_and_a_failing_case_report_a_readable_diff_in_name_order() {
    let scratch = Scratch::new(
        "report",
        &[
            ("b-fails", "two\nlines\n\nTWO\nWORDS\n"),
            ("a-passes", "one\n\nONE\n"),
        ],
    );
    let report = run(&scratch.0, &[], shout).unwrap();
    let names: Vec<&str> = report
        .cases()
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(names, ["a-passes", "b-fails"]);
    assert_eq!(report.failed(), ["b-fails"]);
    let shown = report.to_string();
    assert!(
        shown.contains("- WORDS") && shown.contains("+ LINES"),
        "{shown}"
    );
    assert!(shown.contains("2 cases, 1 failed"), "{shown}");
    assert_eq!(run(&scratch.0, &[], shout).unwrap().to_string(), shown);
}

#[test]
fn only_a_case_named_in_the_bless_list_is_rewritten() {
    let scratch = Scratch::new(
        "bless",
        &[("first", "a\n\nwrong\n"), ("second", "b\n\nwrong too\n")],
    );
    let report = run(&scratch.0, &bless_list(Some("first")), shout).unwrap();
    assert_eq!(report.cases()[0].1, Outcome::Blessed);
    assert!(matches!(report.cases()[1].1, Outcome::Failed(_)));
    assert_eq!(
        std::fs::read_to_string(scratch.0.join("first.txt")).unwrap(),
        "a\n\nA\n"
    );
    assert_eq!(
        std::fs::read_to_string(scratch.0.join("second.txt")).unwrap(),
        "b\n\nwrong too\n"
    );
    assert_eq!(run(&scratch.0, &[], shout).unwrap().failed(), ["second"]);
}

#[test]
fn a_bless_name_that_is_no_case_is_refused() {
    let scratch = Scratch::new("unknown", &[("only", "x\n\nX\n")]);
    let error = run(&scratch.0, &bless_list(Some("absent")), shout).unwrap_err();
    assert!(error.message().contains("\"absent\""), "{error}");
}

#[test]
fn a_case_without_a_blank_line_is_an_error() {
    let scratch = Scratch::new("shape", &[("bad", "no separator\n")]);
    assert!(run(&scratch.0, &[], shout).is_err());
}

#[test]
fn the_bless_list_splits_on_commas() {
    assert_eq!(bless_list(Some(" a, b ,,c")), ["a", "b", "c"]);
    assert!(bless_list(None).is_empty());
}

#[test]
fn the_line_diff_marks_removed_and_added_lines_with_context() {
    let diff = line_diff("a\nb\nc\nd\ne\nf\ng\n", "a\nb\nc\nX\ne\nf\ng\n");
    assert_eq!(diff, "@@ line 2\n  b\n  c\n- d\n+ X\n  e\n  f\n");
    assert_eq!(
        line_diff("same\n", "same"),
        "  (only the final line feed differs)\n"
    );
}
