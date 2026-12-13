use super::texts;
use crate::digest::sha256_hex;
use crate::stored::AnswerSet;

const CELL: &str = "grid.c2.del.exists.none.full";

fn replace_once(text: &str, from: &str, to: &str) -> String {
    assert!(text.contains(from), "{from:?} not found");
    text.replacen(from, to, 1)
}

fn cell_lines(text: &str, cell: &str) -> (usize, usize) {
    let lines: Vec<&str> = text.split_terminator('\n').collect();
    let start = lines
        .iter()
        .position(|line| *line == format!("cell\t{cell}"))
        .unwrap();
    let end = start
        + lines[start..]
            .iter()
            .position(|line| *line == "end")
            .unwrap();
    (start, end)
}

fn edit_line(text: &str, cell: &str, key: &str, edit: impl Fn(&str) -> String) -> String {
    let (start, end) = cell_lines(text, cell);
    let mut lines: Vec<String> = text.split_terminator('\n').map(str::to_string).collect();
    let at = (start..end)
        .find(|at| lines[*at].starts_with(&format!("{key}\t")))
        .unwrap();
    lines[at] = edit(&lines[at]);
    lines.join("\n") + "\n"
}

fn refused(requests: &str, answers: &str) -> String {
    AnswerSet::read(requests, answers)
        .unwrap_err()
        .message()
        .to_string()
}

#[test]
fn the_unedited_grid_reads() {
    let (requests, answers) = texts("grid");
    AnswerSet::read(&requests, &answers).unwrap();
}

#[test]
fn one_changed_character_in_an_answer_fails_and_names_the_cell() {
    let (requests, answers) = texts("grid");
    let edited = edit_line(&answers, CELL, "row", |line| {
        replace_once(line, "(int 1)", "(int 7)")
    });
    let message = refused(&requests, &edited);
    assert!(message.contains(CELL), "{message}");
    assert!(message.contains("digest"), "{message}");
}

#[test]
fn one_changed_character_in_the_provenance_fails_and_names_the_cell() {
    let (requests, answers) = texts("grid");
    let edited = edit_line(&answers, CELL, "spark", |line| {
        replace_once(line, "4.1.2", "4.1.3")
    });
    let message = refused(&requests, &edited);
    assert!(
        message.contains(CELL) && message.contains("digest"),
        "{message}"
    );
    let edited = edit_line(&answers, CELL, "recorded", |line| {
        replace_once(line, "T", "t")
    });
    assert!(refused(&requests, &edited).contains(CELL));
}

#[test]
fn one_changed_character_in_the_request_fails_and_names_the_cell() {
    let (requests, answers) = texts("grid");
    let edited = edit_line(&requests, CELL, "question", |line| {
        replace_once(line, "q.y > 20", "q.y > 21")
    });
    let message = refused(&edited, &answers);
    assert!(message.contains(CELL), "{message}");
    assert!(message.contains("another request"), "{message}");
    let copy = edit_line(&answers, CELL, "question", |line| {
        replace_once(line, "q.y > 20", "q.y > 21")
    });
    assert!(refused(&requests, &copy).contains(CELL));
}

#[test]
fn a_deleted_digest_fails_and_names_the_cell() {
    let (requests, answers) = texts("grid");
    let (start, end) = cell_lines(&answers, CELL);
    let kept: Vec<&str> = answers
        .split_terminator('\n')
        .enumerate()
        .filter(|(at, line)| !(*at > start && *at < end && line.starts_with("digest\t")))
        .map(|(_, line)| line)
        .collect();
    let message = refused(&requests, &(kept.join("\n") + "\n"));
    assert!(
        message.contains(CELL) && message.contains("no digest"),
        "{message}"
    );
}

#[test]
fn an_edit_with_a_recomputed_digest_still_fails_when_the_request_copy_moved() {
    let (requests, answers) = texts("grid");
    let edited = edit_line(&answers, CELL, "question", |line| {
        replace_once(line, "q.y > 20", "q.y > 21")
    });
    let (start, end) = cell_lines(&edited, CELL);
    let mut lines: Vec<String> = edited.split_terminator('\n').map(str::to_string).collect();
    let body = lines[start..end - 1].join("\n") + "\n";
    lines[end - 1] = format!("digest\t{}", sha256_hex(body.as_bytes()));
    let message = refused(&requests, &(lines.join("\n") + "\n"));
    assert!(
        message.contains(CELL) && message.contains("another request"),
        "{message}"
    );
}

#[test]
fn a_missing_answer_and_an_answer_without_request_are_errors() {
    let (requests, answers) = texts("grid");
    let (start, end) = cell_lines(&requests, CELL);
    let lines: Vec<&str> = requests.split_terminator('\n').collect();
    let fewer = [&lines[..start], &lines[end + 1..]].concat().join("\n") + "\n";
    let message = refused(&fewer, &answers);
    assert!(
        message.contains(CELL) && message.contains("no request"),
        "{message}"
    );
    let (start, end) = cell_lines(&answers, CELL);
    let lines: Vec<&str> = answers.split_terminator('\n').collect();
    let unanswered = [&lines[..start], &lines[end + 1..]].concat().join("\n") + "\n";
    let message = refused(&requests, &unanswered);
    assert!(
        message.contains(CELL) && message.contains("no answer"),
        "{message}"
    );
}

#[test]
fn a_request_given_twice_is_an_error() {
    let (requests, answers) = texts("grid");
    let (start, end) = cell_lines(&requests, CELL);
    let lines: Vec<&str> = requests.split_terminator('\n').collect();
    let twice = requests.clone() + &lines[start..=end].join("\n") + "\n";
    let message = refused(&twice, &answers);
    assert!(
        message.contains(CELL) && message.contains("twice"),
        "{message}"
    );
}
