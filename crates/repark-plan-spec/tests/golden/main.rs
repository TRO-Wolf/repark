mod changes;
mod ddl;
mod queries;
mod support;

use repark_plan_spec::{Origin, Statement, Visit, Walk, check};
use std::path::PathBuf;
use support::Src;

type Case = (&'static str, &'static str, fn(&Src) -> Statement);

fn cases() -> Vec<Case> {
    let mut all = queries::cases();
    all.extend(changes::cases());
    all.extend(ddl::cases());
    all
}

fn golden_path(index: usize, name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("golden")
        .join("plans")
        .join(format!("{:02}-{name}.txt", index + 1))
}

fn spans_inside(statement: &Statement, length: usize) -> Result<(), String> {
    let mut bad = None;
    let mut look = |origin: &Origin| {
        if let Origin::Text(span) = origin
            && (span.stop >= length || span.start > span.stop)
        {
            bad = Some(format!("{span:?} outside a text of {length} characters"));
        }
    };
    statement.walk(&mut |visit| match visit {
        Visit::Statement(node) => look(&node.origin),
        Visit::Relation(node) => look(&node.origin),
        Visit::Expr(node) => look(&node.origin),
        Visit::SortItem(node) => look(&node.origin),
        Visit::Assignment(node) => look(&node.origin),
        Visit::MergeClause(node) => look(&node.origin),
        Visit::ColumnDef(node) => look(&node.origin),
        Visit::Cte(node) => look(&node.origin),
        Visit::NamedWindow(node) => look(&node.origin),
    });
    bad.map_or(Ok(()), Err)
}

#[test]
fn corpus_statements_print_as_their_golden_files() {
    let bless = std::env::var_os("PLAN_SPEC_BLESS").is_some();
    let all = cases();
    assert!(all.len() >= 60, "{} statements", all.len());
    let mut failures = Vec::new();
    for (index, (name, text, build)) in all.iter().enumerate() {
        let source = Src::new(text);
        let statement = build(&source);
        let printed = statement.to_text().expect("a stored text");
        let golden = format!("{text}\n\n{printed}");
        let path = golden_path(index, name);
        if bless {
            std::fs::write(&path, &golden).expect("write golden");
        }
        let stored = std::fs::read_to_string(&path).unwrap_or_default();
        if stored != golden {
            failures.push(format!("{name}: print differs from {}", path.display()));
        }
        let (stored_text, stored_plan) = stored.split_once("\n\n").unwrap_or_default();
        if stored_text != *text {
            failures.push(format!("{name}: the golden file holds another statement"));
        }
        match Statement::from_text(stored_plan) {
            Ok(read) if read == statement => {}
            Ok(_) => failures.push(format!("{name}: the golden plan reads back unequal")),
            Err(error) => failures.push(format!("{name}: {}", error.message())),
        }
        if let Err(error) = check(&statement) {
            failures.push(format!("{name}: {}", error.message()));
        }
        if let Err(error) = spans_inside(&statement, text.chars().count()) {
            failures.push(format!("{name}: {error}"));
        }
        if statement.origin != source.all() {
            failures.push(format!("{name}: the statement does not span its text"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn golden_files_are_exactly_the_cases() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/golden/plans");
    let mut found: Vec<String> = std::fs::read_dir(&dir)
        .expect("read golden directory")
        .filter_map(|entry| {
            entry
                .ok()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
        })
        .collect();
    found.sort();
    let mut wanted: Vec<String> = cases()
        .iter()
        .enumerate()
        .map(|(index, (name, _, _))| format!("{:02}-{name}.txt", index + 1))
        .collect();
    wanted.sort();
    assert_eq!(found, wanted);
}
