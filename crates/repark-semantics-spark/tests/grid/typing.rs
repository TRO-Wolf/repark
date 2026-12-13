mod differences;
mod excuses;
pub(crate) mod harness;
mod tables;

use std::collections::BTreeMap;

use harness::{
    Grid, Mine, Outcome, bind_plain, first_item, judge_cell, tree_can_fail, typing_sets,
};

#[derive(Default, Debug)]
pub struct Count {
    pub equal: usize,
    pub refused_equal: usize,
    pub not_yet: BTreeMap<String, usize>,
    pub off: Vec<String>,
    pub names_off: Vec<String>,
    pub known: BTreeMap<&'static str, usize>,
}

impl Count {
    fn add(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Equal { name_off } => {
                self.equal += 1;
                if let Some(off) = name_off {
                    self.names_off.push(off);
                }
            }
            Outcome::RefusedEqual => self.refused_equal += 1,
            Outcome::NotYet(construct) => *self.not_yet.entry(construct).or_default() += 1,
            Outcome::Known(reason) => *self.known.entry(reason).or_default() += 1,
            Outcome::Off(line) => self.off.push(line),
        }
    }

    fn total(&self) -> usize {
        self.equal
            + self.refused_equal
            + self.not_yet.values().sum::<usize>()
            + self.known.values().sum::<usize>()
            + self.off.len()
    }
}

fn grid_counts(prefix: &str) -> BTreeMap<String, Count> {
    let mut counts: BTreeMap<String, Count> = BTreeMap::new();
    for set in typing_sets() {
        for answer in set.answers() {
            if !answer.id().starts_with(prefix) {
                continue;
            }
            let Ok(grid) = Grid::of(answer) else {
                continue;
            };
            let count = counts.entry(answer.id().to_string()).or_default();
            for outcome in judge_cell(&grid, &Mine::new()) {
                count.add(outcome);
            }
        }
    }
    counts
}

fn report(prefix: &str) -> (usize, usize, usize) {
    let counts = grid_counts(prefix);
    let mut off = 0;
    let mut not_yet = 0;
    let mut total = 0;
    let mut excused: BTreeMap<String, usize> = BTreeMap::new();
    for count in counts.values() {
        for (construct, found) in &count.not_yet {
            *excused.entry(format!("not yet: {construct}")).or_default() += found;
        }
        for (reason, found) in &count.known {
            *excused.entry(format!("known: {reason}")).or_default() += found;
        }
    }
    let listed: BTreeMap<String, usize> = excuses::EXCUSES
        .iter()
        .filter(|(at, _, _)| *at == prefix)
        .map(|(_, class, found)| ((*class).to_string(), *found))
        .collect();
    for (class, found) in &excused {
        eprintln!("EXCUSE\t{prefix}\t{class}\t{found}");
    }
    if excused != listed {
        off += 1;
        eprintln!("  off {prefix}: excuses {excused:?}, listed {listed:?}");
    }
    for (id, count) in &counts {
        off += count.off.len();
        not_yet += count.not_yet.values().sum::<usize>();
        total += count.total();
        eprintln!(
            "{id}: {} equal, {} refused equal, {} not yet {:?}, known {:?}, {} off, {} names off",
            count.equal,
            count.refused_equal,
            count.not_yet.values().sum::<usize>(),
            count.not_yet,
            count.known,
            count.off.len(),
            count.names_off.len()
        );
        for line in count.off.iter().take(12) {
            eprintln!("  off {line}");
        }
        for line in count.names_off.iter().take(4) {
            eprintln!("  name {line}");
        }
    }
    (total, off, not_yet)
}

#[test]
fn casts_grid_has_no_cell_off() {
    let (total, off, _) = report("cast.");
    let (try_total, try_off, _) = report("try.");
    assert!(total + try_total > 0);
    assert_eq!(off + try_off, 0);
}

#[test]
fn operators_grid_has_no_cell_off() {
    let (total, off, _) = report("op.");
    let (unary, unary_off, _) = report("un.");
    assert!(total + unary > 0);
    assert_eq!(off + unary_off, 0);
}

#[test]
fn time_and_collation_grids_have_no_cell_off() {
    let (time, time_off, _) = report("time.");
    let (collations, collations_off, _) = report("coll.");
    assert!(time + collations > 0);
    assert_eq!(time_off + collations_off, 0);
}

#[test]
fn fix_round_grids_have_no_cell_off() {
    let mut off = 0;
    for prefix in [
        "lit.", "set.", "tdef.", "case.", "names.", "char.", "mapkey.",
    ] {
        let (total, found, _) = report(prefix);
        assert!(total > 0, "{prefix}");
        off += found;
    }
    assert_eq!(off, 0);
}

#[test]
fn function_argument_grid_has_no_cell_off() {
    let (total, off, _) = report("arg.");
    assert!(total > 0);
    assert_eq!(off, 0);
}

#[test]
fn union_columns_take_the_wider_type() {
    use repark_semantics_spark::{Merge, Width, wider};
    use repark_testkit::stored::Typed;
    let mut checked = 0;
    let mut off = Vec::new();
    for set in typing_sets() {
        let Ok(answer) = set.get("common.union") else {
            continue;
        };
        let typing = answer.typing().unwrap();
        for found in typing.tuples() {
            let [a, b] = found.tuple.as_slice() else {
                continue;
            };
            let (left, right) = (
                typing.columns()[*a].data_type(),
                typing.columns()[*b].data_type(),
            );
            for ansi in [true, false] {
                if !found.modes.covers(ansi) {
                    continue;
                }
                checked += 1;
                let mine = wider(left, right, Width::Wider, Merge::new(ansi, false));
                let same = match (&found.answer, &mine) {
                    (Typed::Typed { data_type, .. }, Some(common)) => {
                        common.equals_ignore_nullability(data_type)
                    }
                    (Typed::Refused { condition, .. }, None) => {
                        condition == "INCOMPATIBLE_COLUMN_TYPE"
                    }
                    (Typed::Unheld(_), _) => true,
                    _ => false,
                };
                if !same {
                    off.push(format!(
                        "common.union:{a},{b} {ansi}: spark {:?} mine {mine:?}",
                        found.answer
                    ));
                }
            }
        }
    }
    eprintln!("common.union: {checked} cells, {} off", off.len());
    for line in off.iter().take(20) {
        eprintln!("  off {line}");
    }
    assert!(checked > 0);
    assert!(off.is_empty());
}

#[test]
fn common_types_grid_has_no_cell_off() {
    let (total, off, _) = report("common.");
    let (triples, triples_off, _) = report("tri.");
    assert!(total + triples > 0);
    assert_eq!(off + triples_off, 0);
}

type Cited = (
    Vec<repark_types::DataType>,
    Vec<(bool, repark_testkit::stored::Typed)>,
);

fn cited(sets: &[repark_testkit::stored::AnswerSet], citation: &str) -> Option<Cited> {
    let (id, tuple) = citation.split_once(':')?;
    let tuple: Vec<usize> = tuple
        .split(',')
        .map(|part| part.parse().ok())
        .collect::<Option<_>>()?;
    let answer = sets.iter().find_map(|set| set.get(id).ok())?;
    let typing = answer.typing().ok()?;
    let types = tuple
        .iter()
        .map(|at| {
            typing
                .columns()
                .get(*at)
                .map(|field| field.data_type().clone())
        })
        .collect::<Option<Vec<_>>>()?;
    let answers = [true, false]
        .into_iter()
        .filter_map(|ansi| {
            typing
                .find(&tuple, ansi)
                .map(|found| (ansi, found.answer.clone()))
        })
        .collect();
    Some((types, answers))
}

fn target_of(
    id: &str,
    sets: &[repark_testkit::stored::AnswerSet],
) -> Option<repark_types::DataType> {
    let (cell, _) = id.split_once(':')?;
    let answer = sets.iter().find_map(|set| set.get(cell).ok())?;
    let typing = answer.typing().ok()?;
    typing
        .tuples()
        .iter()
        .find_map(|found| match &found.answer {
            repark_testkit::stored::Typed::Typed { data_type, .. } => Some(data_type.clone()),
            _ => None,
        })
}

#[test]
fn every_cast_row_agrees_with_the_cells_it_cites() {
    use repark_semantics_spark::{CAST_ROWS, Context, NULL_ROWS, can_cast, force_nullable};
    use repark_testkit::stored::Typed;
    let sets = typing_sets();
    let mut checked = 0;
    for (index, row) in CAST_ROWS.iter().enumerate() {
        for citation in row.cells {
            let (types, answers) =
                cited(&sets, citation).unwrap_or_else(|| panic!("row {index}: no cell {citation}"));
            let to = target_of(citation, &sets)
                .unwrap_or_else(|| panic!("row {index}: no typed answer in {citation}"));
            let from = &types[0];
            for (ansi, answer) in answers {
                let allowed = if ansi { row.ansi } else { row.legacy };
                let answered = matches!(answer, Typed::Typed { .. });
                assert_eq!(
                    answered, allowed,
                    "row {index} cites {citation} (ansi {ansi})"
                );
                let context = if ansi { Context::Ansi } else { Context::Legacy };
                assert_eq!(
                    can_cast(from, &to, context),
                    allowed,
                    "row {index}: {citation}"
                );
                checked += 1;
            }
        }
    }
    for (index, row) in NULL_ROWS.iter().enumerate() {
        for citation in row.cells {
            let (types, answers) = cited(&sets, citation)
                .unwrap_or_else(|| panic!("null row {index}: no cell {citation}"));
            let to = target_of(citation, &sets)
                .unwrap_or_else(|| panic!("null row {index}: {citation}"));
            for (_, answer) in answers {
                if let Typed::Typed { nullable, .. } = answer {
                    let input = matches!(types[0], repark_types::DataType::Null);
                    assert_eq!(
                        nullable,
                        input || force_nullable(&types[0], &to),
                        "null row {index} cites {citation}"
                    );
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 0);
}

#[test]
fn every_operator_row_cites_a_recorded_cell() {
    use repark_semantics_spark::OPERATORS;
    let sets = typing_sets();
    for row in OPERATORS {
        for citation in row.cells {
            if citation.starts_with("edge.") || citation.starts_with("fail.") {
                let answer = sets
                    .iter()
                    .find_map(|set| set.get(citation).ok())
                    .unwrap_or_else(|| panic!("{}: no cell {citation}", row.name));
                let ansi = citation.rsplit('.').next() == Some("ansi");
                let failed = answer.rows().is_err() && answer.error().is_ok();
                assert_eq!(
                    failed,
                    row.failure.for_mode(Some(ansi)),
                    "{}: {citation} says otherwise",
                    row.name
                );
                continue;
            }
            let (_, answers) = cited(&sets, citation)
                .unwrap_or_else(|| panic!("{}: no cell {citation}", row.name));
            assert!(!answers.is_empty(), "{}: {citation}", row.name);
        }
    }
}

#[test]
fn every_collating_row_cites_a_recorded_cell() {
    use repark_semantics_spark::COLLATING;
    let sets = typing_sets();
    for row in COLLATING {
        let mut collated = false;
        for citation in row.cells {
            let (_, answers) = cited(&sets, citation)
                .unwrap_or_else(|| panic!("{}: no cell {citation}", row.function));
            assert!(!answers.is_empty(), "{}: {citation}", row.function);
            collated |= answers.iter().any(|(_, answer)| {
                matches!(answer, repark_testkit::stored::Typed::Typed { tree, .. } if tree.contains("(cast (string \""))
            });
        }
        assert!(
            collated,
            "{}: no cited cell puts an argument on a collation",
            row.function
        );
    }
}

#[test]
fn every_spelling_row_agrees_with_its_cells() {
    use repark_semantics_spark::SPELLINGS;
    use repark_testkit::stored::{AnswerSet, Typed};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../repark-testkit/tests/fixtures/families");
    let mut sets = typing_sets();
    for set in ["b2", "b4", "k2", "c1"] {
        let file = |kind: &str| root.join(format!("{set}.{kind}.txt"));
        sets.push(AnswerSet::load(&file("requests"), &file("answers")).expect("a family set"));
    }
    for row in SPELLINGS {
        let opening: String = row.template.chars().take_while(|c| *c != '\u{1}').collect();
        let closing: String = row
            .template
            .chars()
            .rev()
            .take_while(|c| *c != '\u{1}')
            .collect();
        let closing: String = closing.chars().rev().collect();
        for citation in row.cells {
            let (_, answers) = cited(&sets, citation)
                .unwrap_or_else(|| panic!("{}: no cell {citation}", row.function));
            assert!(!answers.is_empty(), "{citation}");
            for (_, answer) in answers {
                let Typed::Typed { name, .. } = answer else {
                    panic!("{citation}: not typed");
                };
                assert!(
                    name.starts_with(&opening) && name.ends_with(&closing),
                    "{citation}: {name}"
                );
            }
        }
    }
}

#[test]
fn every_literal_function_row_agrees_with_its_cells() {
    use repark_semantics_spark::LITERAL_FUNCTIONS;
    let sets = typing_sets();
    for row in LITERAL_FUNCTIONS {
        for citation in row.cells {
            let answer = sets
                .iter()
                .flat_map(|set| set.answers().iter())
                .find(|answer| answer.id() == *citation)
                .unwrap_or_else(|| panic!("{}: no cell {citation}", row.name));
            let columns = answer
                .columns()
                .unwrap_or_else(|_| panic!("{citation}: no columns"));
            assert_eq!(columns.len(), 1, "{citation}");
            assert_eq!(
                columns[0].data_type(),
                &(row.result)(),
                "{}: {citation}",
                row.name
            );
            assert!(!columns[0].field().nullable(), "{}: {citation}", row.name);
            assert_eq!(columns[0].name(), format!("{}()", row.name), "{citation}");
        }
    }
}

const NOT_YET_NAMES: &[&str] = &["name.023", "name.028"];

#[test]
fn output_names_follow_spark() {
    let mine = Mine::new();
    let (mut equal, mut not_yet, mut off) = (0, Vec::new(), Vec::new());
    for set in typing_sets() {
        for answer in set.answers().iter().filter(|a| a.id().starts_with("name.")) {
            let question = answer.request().question();
            let Ok(columns) = answer.columns() else {
                continue;
            };
            match bind_plain(question, true, &mine) {
                Ok(statement) => {
                    let shown = statement.output();
                    let names: Vec<String> = match &statement {
                        repark_plan_logical::Statement::Query(query) => {
                            query.columns.iter().map(|c| c.name.clone()).collect()
                        }
                        _ => Vec::new(),
                    };
                    let same =
                        columns.len() == names.len()
                            && columns.iter().zip(&names).zip(&shown).all(
                                |((spark, name), column)| {
                                    spark.name() == name
                                        && spark.data_type() == column.column.data_type
                                        && spark.field().nullable() == column.column.nullable
                                },
                            );
                    if same {
                        equal += 1;
                    } else {
                        off.push(format!(
                            "{}: {question}: spark {:?} mine {names:?} {:?}",
                            answer.id(),
                            columns
                                .iter()
                                .map(|c| format!(
                                    "{} {:?} {}",
                                    c.name(),
                                    c.data_type(),
                                    c.field().nullable()
                                ))
                                .collect::<Vec<_>>(),
                            shown
                                .iter()
                                .map(|c| format!("{:?} {}", c.column.data_type, c.column.nullable))
                                .collect::<Vec<_>>()
                        ));
                    }
                }
                Err(error)
                    if error.condition() == repark_error::Condition::ReparkNotSupportedYet =>
                {
                    not_yet.push(format!(
                        "{}: {}",
                        answer.id(),
                        error.parameter("construct").unwrap_or("?")
                    ));
                }
                Err(error) => off.push(format!(
                    "{}: {question}: refused {}",
                    answer.id(),
                    error.message()
                )),
            }
        }
    }
    eprintln!(
        "names: {equal} equal, {} not yet {not_yet:?}, {} off",
        not_yet.len(),
        off.len()
    );
    for line in &off {
        eprintln!("  off {line}");
    }
    assert!(equal > 0);
    assert!(off.is_empty());
    let ids: Vec<&str> = not_yet
        .iter()
        .filter_map(|line| line.split(':').next())
        .collect();
    assert_eq!(ids, NOT_YET_NAMES);
}

#[test]
fn declared_failure_matches_the_executed_edges() {
    let mine = Mine::new();
    let (mut checked, mut off) = (0, Vec::new());
    for set in typing_sets() {
        for answer in set.answers().iter().filter(|a| a.id().starts_with("edge.")) {
            let ansi = answer.id().rsplit('.').next() == Some("ansi");
            let question = answer.request().question();
            let Ok(statement) = bind_plain(question, ansi, &mine) else {
                continue;
            };
            let Some(expr) = first_item(&statement) else {
                continue;
            };
            let refused = answer.rows().is_err() || answer.error().is_ok();
            let declared = tree_can_fail(expr);
            checked += 1;
            if refused && !declared {
                off.push(format!(
                    "{}: {question}: Spark failed, declared cannot fail",
                    answer.id()
                ));
            }
        }
    }
    eprintln!("edges: {checked} checked, {} off", off.len());
    for line in &off {
        eprintln!("  off {line}");
    }
    assert!(checked > 0);
    assert!(off.is_empty());
}

#[test]
fn a_typed_plan_is_valid_and_the_same_twice() {
    let mine = Mine::new();
    let mut checked = 0;
    for set in typing_sets() {
        for answer in set.answers() {
            let Ok(grid) = Grid::of(answer) else {
                continue;
            };
            for found in grid.typing.tuples().iter().step_by(97) {
                let text = grid.question(&found.tuple);
                for ansi in [true, false] {
                    let (Ok(first), Ok(second)) = (
                        harness::bind(&grid, &mine, &text, ansi),
                        harness::bind(&grid, &mine, &text, ansi),
                    ) else {
                        continue;
                    };
                    assert_eq!(
                        first.to_text().unwrap(),
                        second.to_text().unwrap(),
                        "{text}"
                    );
                    checked += 1;
                }
            }
        }
    }
    eprintln!("plans bound twice and stored alike: {checked}");
    assert!(checked > 100);
}

fn top_class(expr: &repark_plan_logical::Expr) -> Option<(String, bool)> {
    use repark_plan_logical::{CastKind, Expr};
    use repark_semantics_spark::class_of;
    match expr {
        Expr::Cast(cast) => {
            let from = cast.input.data_type();
            Some((
                format!(
                    "cast {:?} to {:?}",
                    class_of(&from),
                    class_of(&cast.data_type)
                ),
                repark_semantics_spark::can_fail(
                    &from,
                    &cast.data_type,
                    cast.kind == CastKind::Try,
                    cast.mode.ansi().unwrap_or(true),
                ),
            ))
        }
        Expr::Call(call) => {
            let classes: Vec<_> = call.signature.arguments().iter().map(class_of).collect();
            Some((
                format!("{} {classes:?}", call.signature.id().name()),
                call.signature.can_fail(),
            ))
        }
        Expr::Column(_)
        | Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Literal(_)
        | Expr::Case(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => None,
    }
}

#[test]
fn declared_failure_equals_the_executed_edges_in_both_directions() {
    let mine = Mine::new();
    let mut groups: BTreeMap<(String, bool), (bool, bool, Vec<String>)> = BTreeMap::new();
    let mut unbound = Vec::new();
    let mut under = Vec::new();
    for set in typing_sets() {
        for answer in set.answers().iter().filter(|a| a.id().starts_with("fail.")) {
            let ansi = answer.id().rsplit('.').next() == Some("ansi");
            let failed = match (answer.rows(), answer.error()) {
                (Ok(_), _) => false,
                (Err(_), Ok(_)) => true,
                (Err(_), Err(_)) if unheld(answer) => false,
                (Err(_), Err(_)) if harness::raised_outside(answer) => true,
                (Err(_), Err(_)) => continue,
            };
            let question = answer.request().question();
            let statement = match bind_plain(question, ansi, &mine) {
                Ok(statement) => statement,
                Err(error) => {
                    unbound.push(format!("{}: {}", answer.id(), error.message()));
                    continue;
                }
            };
            let Some(expr) = first_item(&statement) else {
                unbound.push(format!("{}: no item", answer.id()));
                continue;
            };
            if failed && !tree_can_fail(expr) {
                under.push(format!(
                    "{}: {question}: Spark failed, declared cannot fail",
                    answer.id()
                ));
            }
            let Some((key, declared)) = top_class(expr) else {
                continue;
            };
            let entry = groups
                .entry((key, ansi))
                .or_insert((declared, false, Vec::new()));
            entry.0 |= declared;
            entry.1 |= failed;
            entry.2.push(answer.id().to_string());
        }
    }
    let over: Vec<String> = groups
        .iter()
        .filter(|(_, (declared, failed, _))| *declared && !*failed)
        .map(|((key, ansi), (_, _, ids))| {
            format!("{key} ansi {ansi}: declared, no edge failed: {ids:?}")
        })
        .collect();
    eprintln!(
        "fail edges: {} groups, {} not bound, {} under, {} over",
        groups.len(),
        unbound.len(),
        under.len(),
        over.len()
    );
    for line in unbound.iter().chain(&under).chain(&over) {
        eprintln!("  {line}");
    }
    assert!(groups.len() > 100);
    assert!(under.is_empty());
    assert!(over.is_empty());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ran {
    Refused,
    Failed,
    Passed,
}

fn unheld(answer: &repark_testkit::stored::Answer) -> bool {
    answer
        .rows()
        .is_err_and(|error| error.to_string().contains("not recorded: unheld"))
}

fn ran(sets: &[repark_testkit::stored::AnswerSet], id: &str) -> Option<Ran> {
    let answer = sets.iter().find_map(|set| set.get(id).ok())?;
    if answer.rows().is_ok() || unheld(answer) {
        return Some(Ran::Passed);
    }
    if harness::raised_outside(answer) {
        return Some(Ran::Failed);
    }
    let refused = answer.error().ok()?;
    let analysis = refused.condition_name().is_some_and(|name| {
        name.starts_with("DATATYPE_MISMATCH") || name.starts_with("PARSE_SYNTAX")
    });
    Some(if analysis { Ran::Refused } else { Ran::Failed })
}

fn says(fails: repark_semantics_spark::Fails, ansi: bool, found: Ran, range: Option<bool>) -> bool {
    use repark_semantics_spark::Fails;
    let wanted = match fails {
        Fails::Never => false,
        Fails::Always => true,
        Fails::WithAnsi => ansi,
        Fails::Range => match range {
            Some(fails) => fails,
            None => return true,
        },
    };
    found == Ran::Refused || (found == Ran::Failed) == wanted
}

fn top_of(statement: &repark_plan_logical::Statement) -> Option<repark_plan_logical::Expr> {
    first_item(statement).cloned()
}

#[test]
fn every_failure_row_cites_executed_edges_that_say_what_it_says() {
    use repark_plan_logical::Expr;
    use repark_semantics_spark::{FAIL_ROWS, FAILING, fail_row, failing_row};
    let sets = typing_sets();
    let mine = Mine::new();
    let mut checked = 0;
    let mut off = Vec::new();
    for (index, row) in FAIL_ROWS.iter().enumerate() {
        assert!(
            !row.cells.is_empty(),
            "cast failure row {index} cites no cell"
        );
        for cell in row.cells {
            for ansi in [true, false] {
                let id = format!("{cell}.{}", if ansi { "ansi" } else { "legacy" });
                let found = ran(&sets, &id).unwrap_or_else(|| panic!("no cell {id}"));
                let question = sets
                    .iter()
                    .find_map(|set| set.get(&id).ok())
                    .map(|answer| answer.request().question().to_string())
                    .unwrap_or_default();
                let mut range = None;
                if let Ok(statement) = bind_plain(&question, ansi, &mine)
                    && let Some(Expr::Cast(cast)) = top_of(&statement)
                {
                    let from = cast.input.data_type();
                    let held =
                        fail_row(&from, &cast.data_type).map(|found| std::ptr::eq(found, row));
                    if held != Some(true) {
                        off.push(format!("cast row {index}: {id} is held by another row"));
                    }
                    range = Some(repark_semantics_spark::can_fail(
                        &from,
                        &cast.data_type,
                        false,
                        ansi,
                    ));
                }
                if !says(row.fails, ansi, found, range) {
                    off.push(format!("cast row {index}: {id} ran {found:?}"));
                }
                checked += 1;
            }
        }
    }
    for (index, row) in FAILING.iter().enumerate() {
        assert!(
            !row.cells.is_empty(),
            "operator failure row {index} cites no cell"
        );
        for cell in row.cells {
            for ansi in [true, false] {
                let id = format!("{cell}.{}", if ansi { "ansi" } else { "legacy" });
                let found = ran(&sets, &id).unwrap_or_else(|| panic!("no cell {id}"));
                if !says(row.fails, ansi, found, None) {
                    off.push(format!("operator row {index}: {id} ran {found:?}"));
                }
                let question = sets
                    .iter()
                    .find_map(|set| set.get(&id).ok())
                    .map(|answer| answer.request().question().to_string())
                    .unwrap_or_default();
                if let Ok(statement) = bind_plain(&question, ansi, &mine)
                    && let Some(Expr::Call(call)) = top_of(&statement)
                {
                    let held = failing_row(call.signature.id().name(), call.signature.arguments())
                        .map(|found| std::ptr::eq(found, row));
                    if held != Some(true) {
                        off.push(format!("operator row {index}: {id} is held by another row"));
                    }
                }
                checked += 1;
            }
        }
    }
    for line in &off {
        eprintln!("  off {line}");
    }
    assert!(checked > 60);
    assert!(off.is_empty());
}

#[test]
fn every_rewrite_and_setting_row_cites_a_cell_that_says_what_it_says() {
    use repark_semantics_spark::{Beyond, LITERAL_REWRITES, Modelled, Round, SETTINGS};
    use repark_testkit::stored::Typed;
    let sets = typing_sets();
    let mut checked = 0;
    for row in LITERAL_REWRITES {
        for citation in row.cells {
            let (cell, _) = citation.split_once(':').unwrap();
            let answer = sets.iter().find_map(|set| set.get(cell).ok()).unwrap();
            let question = answer.request().question();
            let literal = question
                .split_whitespace()
                .find(|part| part.contains('.') && part.chars().any(|c| c.is_ascii_digit()))
                .unwrap();
            let negative = literal.starts_with('-');
            let digits: String = literal.chars().filter(char::is_ascii_digit).collect();
            let whole_digits = literal
                .trim_start_matches('-')
                .split('.')
                .next()
                .unwrap()
                .len();
            let beyond = whole_digits > 19
                || (whole_digits == 19 && digits.as_str() > "92233720368547758070");
            let (_, answers) = cited(&sets, citation).unwrap();
            for (_, found) in answers {
                let Typed::Typed { tree, .. } = found else {
                    panic!("{citation}: not typed");
                };
                if beyond {
                    let wanted = if negative {
                        row.below_long
                    } else {
                        row.above_long
                    };
                    let text = if wanted == Beyond::True {
                        "(lit true boolean)"
                    } else {
                        "(lit false boolean)"
                    };
                    assert_eq!(tree, text, "{citation}");
                } else {
                    let value: f64 = literal.parse().unwrap();
                    let whole = match row.round {
                        Round::Floor => value.floor(),
                        Round::Ceil => value.ceil(),
                    };
                    assert!(
                        tree.contains(&format!("(lit {whole}L long)")),
                        "{citation}: {tree}"
                    );
                }
                checked += 1;
            }
        }
    }
    for row in SETTINGS {
        for citation in row.cells {
            let (cell, _) = citation.split_once(':').unwrap();
            let answer = sets
                .iter()
                .find_map(|set| set.get(cell).ok())
                .unwrap_or_else(|| panic!("{}: no cell {cell}", row.key));
            if row.modelled == Modelled::DefaultOnly {
                assert!(
                    answer.provenance().setting(row.key).is_some(),
                    "{}: {cell}",
                    row.key
                );
            }
            checked += 1;
        }
    }
    assert!(checked > 30);
}

#[test]
fn common_types_follow_the_case_sensitivity_setting() {
    use repark_function_api::{Coercion, CommonKind, Mode, Setting};
    use repark_semantics_spark::SparkCoercion;
    use repark_testkit::stored::Typed;
    let mut checked = 0;
    let mut off = Vec::new();
    for set in typing_sets() {
        for answer in set
            .answers()
            .iter()
            .filter(|a| a.id().starts_with("names.") && a.id().ends_with(".coalesce"))
        {
            let case_sensitive =
                answer.provenance().setting("spark.sql.caseSensitive") == Some("true");
            let coercion = SparkCoercion { case_sensitive };
            let typing = answer.typing().unwrap();
            for found in typing.tuples() {
                let types: Vec<_> = found
                    .tuple
                    .iter()
                    .map(|at| typing.columns()[*at].data_type().clone())
                    .collect();
                for ansi in [true, false] {
                    if !found.modes.covers(ansi) {
                        continue;
                    }
                    let mode = Mode::new(vec![Setting::Ansi(ansi)]).unwrap();
                    let mine = coercion.common(&types, CommonKind::Wider, &mode);
                    let same = match (&found.answer, &mine) {
                        (Typed::Typed { data_type, .. }, Some(common)) => {
                            common.equals_ignore_nullability(data_type)
                        }
                        (Typed::Refused { condition, .. }, None) => {
                            condition == "DATATYPE_MISMATCH.DATA_DIFF_TYPES"
                        }
                        _ => false,
                    };
                    checked += 1;
                    if !same {
                        off.push(format!(
                            "{}:{:?} {ansi}: spark {:?} mine {mine:?}",
                            answer.id(),
                            found.tuple,
                            found.answer
                        ));
                    }
                }
            }
        }
    }
    for line in off.iter().take(20) {
        eprintln!("  off {line}");
    }
    assert!(checked > 400);
    assert!(off.is_empty());
}

#[test]
#[ignore = "reads a population recorded outside the repository, named by REPARK_TYPING_SECOND"]
fn the_grids_hold_over_a_second_population() {
    let Ok(stem) = std::env::var("REPARK_TYPING_SECOND") else {
        panic!("REPARK_TYPING_SECOND names the recorded set, without .requests.txt");
    };
    let set = repark_testkit::stored::AnswerSet::load(
        std::path::Path::new(&format!("{stem}.requests.txt")),
        std::path::Path::new(&format!("{stem}.answers.txt")),
    )
    .unwrap();
    let mine = Mine::new();
    let mut count = Count::default();
    let mut cells = 0;
    for answer in set.answers() {
        let Ok(grid) = Grid::of(answer) else {
            continue;
        };
        cells += 1;
        for outcome in judge_cell(&grid, &mine) {
            count.add(outcome);
        }
    }
    eprintln!(
        "second population: {cells} cells, {} cell-modes: {} equal, {} refused equal, {} not yet {:?}, known {:?}, {} off, {} names off",
        count.total(),
        count.equal,
        count.refused_equal,
        count.not_yet.values().sum::<usize>(),
        count.not_yet,
        count.known,
        count.off.len(),
        count.names_off.len()
    );
    for line in count.off.iter().chain(&count.names_off) {
        eprintln!("  off {line}");
    }
    assert!(cells > 100);
    assert!(count.off.is_empty());
    assert!(count.names_off.is_empty());
}
