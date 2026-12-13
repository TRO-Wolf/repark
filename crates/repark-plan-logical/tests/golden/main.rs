mod changes;
mod queries;
mod support;

use std::path::PathBuf;

use repark_plan_logical::{
    Delete, Explain, Expr, Ids, Node, Plan, Reference, Statement, explain, validate, walk,
};

use queries::Build;

fn cases() -> Vec<(&'static str, &'static str, &'static str, Build)> {
    let mut all = queries::cases();
    all.extend(changes::cases());
    all
}

fn golden_path(id: &str, name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("golden")
        .join("plans")
        .join(format!("{id}-{name}.txt"))
}

fn bound(build: Build) -> Statement {
    let mut ids = Ids::starting_at(1);
    build(&mut ids)
}

#[test]
fn bound_statements_print_as_their_golden_files() {
    let bless = std::env::var_os("PLAN_LOGICAL_BLESS").is_some();
    let all = cases();
    assert_eq!(all.len(), 47);
    let mut failures = Vec::new();
    for (id, name, text, build) in &all {
        let statement = bound(*build);
        if let Err(error) = validate(&statement) {
            failures.push(format!("{id}: invalid: {}", error.message()));
            continue;
        }
        let shown = explain(&statement, Explain { types: true }).unwrap();
        assert_eq!(
            shown,
            explain(&bound(*build), Explain { types: true }).unwrap()
        );
        let stored = statement.to_text().unwrap();
        let back = Statement::from_text(&stored).unwrap();
        assert!(back == statement, "{id} read back unequal");
        let golden = format!("{text}\n\n{shown}\n{stored}");
        let path = golden_path(id, name);
        if bless {
            std::fs::write(&path, &golden).unwrap();
            continue;
        }
        match std::fs::read_to_string(&path) {
            Ok(found) if found == golden => {}
            Ok(_) => failures.push(format!("{id}: differs from {}", path.display())),
            Err(error) => failures.push(format!("{id}: {error}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

struct Cell {
    id: String,
    statement: String,
    columns: String,
}

fn cells() -> Vec<Cell> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark_outputs.tsv");
    let text = std::fs::read_to_string(path).unwrap();
    let mut lines = text.lines();
    assert_eq!(
        lines.next(),
        Some("id\tspark\tsettings\trecorded_utc\tstatement\tcolumns")
    );
    lines
        .map(|line| {
            let parts: Vec<&str> = line.split('\t').collect();
            assert_eq!(parts.len(), 6, "{line}");
            assert_eq!(parts[1], "4.1.2");
            Cell {
                id: parts[0].to_string(),
                statement: parts[4].to_string(),
                columns: parts[5].to_string(),
            }
        })
        .collect()
}

#[test]
fn output_names_types_and_nullability_equal_what_spark_reports() {
    let all = cases();
    let cells = cells();
    assert_eq!(cells.len(), 50);
    let mut compared = 0;
    for cell in &cells {
        let case = all.iter().find(|(id, ..)| *id == cell.id);
        let Some((_, _, text, build)) = case else {
            assert!(
                cell.columns.starts_with("refused: "),
                "{} has no bound plan",
                cell.id
            );
            continue;
        };
        assert_eq!(*text, cell.statement, "{}", cell.id);
        let statement = bound(*build);
        let found: Vec<String> = statement
            .output()
            .iter()
            .map(|o| {
                format!(
                    "{} {} {}",
                    o.name,
                    o.column.data_type.simple_string(),
                    o.column.nullable
                )
            })
            .collect();
        let wanted: Vec<String> = if cell.columns == "-" {
            Vec::new()
        } else {
            cell.columns.split('|').map(str::to_string).collect()
        };
        assert_eq!(found, wanted, "statement {}", cell.id);
        assert_eq!(
            matches!(statement, Statement::Query(_)),
            !wanted.is_empty(),
            "{}",
            cell.id
        );
        compared += 1;
    }
    assert_eq!(compared, 47);
}

#[test]
fn the_capture_statement_binds_two_columns_named_k_as_two_ids() {
    let mut ids = Ids::starting_at(1);
    let statement = changes::capture(&mut ids, false);
    validate(&statement).unwrap();
    let Statement::Delete(Delete { target, condition }) = &statement else {
        panic!("not a delete")
    };
    let target_k = &target.columns[1].column;
    let Expr::Subquery(subquery) = condition else {
        panic!("not a subquery")
    };
    let inner_k = subquery
        .plan
        .shows()
        .into_iter()
        .map(|s| s.id)
        .collect::<Vec<_>>();
    let mut labelled_k = Vec::new();
    walk(&statement, &mut |node| {
        let made = match node {
            Node::Plan(plan) => plan.produced(),
            Node::Scan(scan) => scan.columns.iter().map(|c| &c.column).collect(),
            Node::Expr(_) => Vec::new(),
        };
        labelled_k.extend(made.into_iter().filter(|c| c.label == "k").map(|c| c.id));
    });
    labelled_k.sort_unstable();
    labelled_k.dedup();
    assert_eq!(labelled_k.len(), 2, "two columns named k, two ids");
    assert!(labelled_k.contains(&target_k.id));
    assert_eq!(subquery.correlation, vec![target_k.id]);
    assert_eq!(inner_k.len(), 1);
    let right = explain(&statement, Explain::default()).unwrap();
    let inner_id = labelled_k
        .iter()
        .copied()
        .find(|id| *id != target_k.id)
        .unwrap();
    assert!(
        right.contains(&format!(
            "`=`(k#{}, outer(k#{}, 1))",
            inner_id.get(),
            target_k.id.get()
        )),
        "{right}"
    );
    let mut wrong = statement.clone();
    let Statement::Delete(delete) = &mut wrong else {
        return;
    };
    let Expr::Subquery(subquery) = &mut delete.condition else {
        return;
    };
    subquery.correlation.clear();
    let Plan::Project(project) = subquery.plan.as_mut() else {
        return;
    };
    let Plan::Filter(filter) = project.input.as_mut() else {
        return;
    };
    let Expr::Call(and) = &mut filter.condition else {
        return;
    };
    let Expr::Call(equals) = &mut and.arguments[0] else {
        return;
    };
    equals.arguments[1] = Expr::Column(Reference {
        id: inner_id,
        data_type: repark_types::DataType::Integer,
        nullable: true,
    });
    validate(&wrong).unwrap();
    assert!(
        wrong != statement,
        "the captured plan compares equal to the bound one"
    );
    let shown = explain(&wrong, Explain::default()).unwrap();
    assert!(
        shown.contains(&format!("`=`(k#{0}, k#{0})", inner_id.get())),
        "{shown}"
    );
    assert_ne!(shown, right);
}

#[test]
fn no_public_function_finds_a_column_by_its_label() {
    let mut ids = Ids::new();
    let first = ids.column("k", repark_types::DataType::Integer, false);
    let second = ids.column("k", repark_types::DataType::Integer, false);
    assert_ne!(
        first.id, second.id,
        "Ids::column mints; it never finds a column by its label"
    );
    let mut ids = Ids::starting_at(1);
    let statement = changes::capture(&mut ids, false);
    let mut relabelled = statement.clone();
    if let Statement::Delete(delete) = &mut relabelled {
        for read in &mut delete.target.columns {
            read.column.label = "renamed".to_string();
        }
    }
    validate(&relabelled).unwrap();
    assert!(
        relabelled != statement,
        "a label is part of the plan's data"
    );
    assert_eq!(
        relabelled.expressions().len(),
        statement.expressions().len()
    );
    let mut ids = Ids::starting_at(1);
    let plan = Plan::Scan(support::scan(
        &mut ids,
        support::session("l", &[("id", support::int()), ("a", support::int())]),
        &[0, 1],
    ));
    let id = plan.shows()[0].id;
    let doubled = Statement::query(plan, &[(id, "id"), (id, "id")]);
    validate(&doubled).unwrap();
    let names: Vec<&str> = doubled.output().iter().map(|o| o.name).collect();
    assert_eq!(names, ["id", "id"]);
    let mut renamed = doubled.clone();
    if let Statement::Query(query) = &mut renamed {
        query.columns[1].name = "other".to_string();
        let Statement::Query(before) = &doubled else {
            return;
        };
        assert!(
            query.input == before.input,
            "renaming an output changes no reference"
        );
    }
    validate(&renamed).unwrap();
}
