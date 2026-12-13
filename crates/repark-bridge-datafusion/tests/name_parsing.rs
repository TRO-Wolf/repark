use std::path::Path;

const PARSING: [&str; 5] = [
    "col(",
    "Column::from(",
    "Column::from_qualified_name",
    "TableReference::from(",
    "TableReference::parse_str",
];

fn calls(line: &str, call: &str) -> bool {
    line.match_indices(call).any(|(at, _)| {
        !line[..at]
            .chars()
            .next_back()
            .is_some_and(|before| before.is_alphanumeric() || before == '_')
    })
}

#[test]
fn no_source_file_calls_datafusion_by_a_name_it_parses() {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    for entry in std::fs::read_dir(&source).expect("the source directory") {
        let path = entry.expect("an entry").path();
        let text = std::fs::read_to_string(&path).expect("a source file");
        for (number, line) in text.lines().enumerate() {
            for call in PARSING {
                if calls(line, call) {
                    found.push(format!("{}:{}: {call}", path.display(), number + 1));
                }
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}
