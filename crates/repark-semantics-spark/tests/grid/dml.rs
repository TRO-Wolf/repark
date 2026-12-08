use crate::support::{bind, fixture, functions, is_not_yet, world};

struct Cell {
    id: String,
    statement: String,
    spark: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("grid337.tsv")).unwrap();
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("cell\tlabel\tstatement\tspark"));
    lines
        .map(|line| {
            let parts: Vec<&str> = line.split('\t').collect();
            assert_eq!(parts.len(), 4, "{line}");
            Cell {
                id: parts[0].to_string(),
                statement: parts[2].to_string(),
                spark: parts[3].to_string(),
            }
        })
        .collect()
}

fn split_where(text: &str) -> (&str, Option<&str>) {
    let mut depth = 0usize;
    let mut quoted = false;
    for (at, character) in text.char_indices() {
        match character {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0 && !quoted && text[at..].starts_with(" WHERE ") {
            return (&text[..at], Some(&text[at + 7..]));
        }
    }
    (text, None)
}

fn select_forms(statement: &str) -> (String, String) {
    if let Some(rest) = statement.strip_prefix("DELETE FROM ") {
        let (target, condition) = split_where(rest);
        let condition = condition.expect("a condition");
        return (
            format!("SELECT * FROM {target} WHERE {condition}"),
            format!("SELECT * FROM {target}"),
        );
    }
    let rest = statement.strip_prefix("UPDATE ").expect("DELETE or UPDATE");
    let (target, assignments) = rest.split_once(" SET ").expect("SET");
    let (assignment, condition) = split_where(assignments);
    let (column, value) = assignment.split_once(" = ").expect("one assignment");
    let condition = condition.map_or(String::new(), |c| format!(" WHERE {c}"));
    (
        format!("SELECT {value} AS {column} FROM {target}{condition}"),
        format!("SELECT * FROM {target}"),
    )
}

fn setup_for(statement: &str) -> Vec<String> {
    let mut setup = vec!["CREATE NAMESPACE ice.ns".to_string()];
    for word in statement.split(|c: char| c.is_whitespace() || c == '(' || c == ')') {
        if let Some(name) = word.strip_prefix("ice.ns.") {
            let table = name.split('.').next().unwrap_or(name);
            let create = format!(
                "CREATE TABLE ice.ns.{table} (id INT, k INT, v INT, s STRING, b BOOLEAN) USING iceberg"
            );
            if !setup.contains(&create) {
                setup.push(create);
            }
        }
    }
    setup
}

#[test]
fn the_337_cells_bind_in_full_or_stop_at_their_subquery() {
    let lookup = functions();
    let mut full = 0;
    let mut stopped = 0;
    let mut off = Vec::new();
    for cell in cells() {
        let (select, outer) = select_forms(&cell.statement);
        let world = world(&setup_for(&cell.statement));
        let found = bind(&world, &select, false, &lookup);
        let has_subquery = select.contains("(SELECT");
        match (has_subquery, found) {
            (true, Err(error))
                if is_not_yet(&error)
                    && error.parameter("construct") == Some("a subquery")
                    && error.parameter("unit") == Some("A4") =>
            {
                if bind(&world, &outer, false, &lookup).is_ok() {
                    stopped += 1;
                } else {
                    off.push(format!(
                        "{}: the outer statement does not bind: {outer}",
                        cell.id
                    ));
                }
            }
            (false, Ok(_)) if cell.spark == "target" => full += 1,
            (false, Err(error))
                if cell.spark.strip_prefix("refuse:") == Some(error.condition().name()) =>
            {
                full += 1;
            }
            (_, Ok(_)) => off.push(format!(
                "{}: bound, Spark {}: {select}",
                cell.id, cell.spark
            )),
            (_, Err(error)) => off.push(format!(
                "{}: {} where Spark {}: {select}",
                cell.id,
                error.message(),
                cell.spark
            )),
        }
    }
    eprintln!("337 cells: bound in full {full}, outer bound and subquery for A4 {stopped}");
    assert!(off.is_empty(), "{}", off.join("\n"));
    assert_eq!((full, stopped), (8, 329));
}
