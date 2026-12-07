mod harness;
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
    pub validator: usize,
    pub known: BTreeMap<&'static str, usize>,
}

impl Count {
    fn add(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Equal {
                name_off,
                validator,
            } => {
                self.equal += 1;
                self.validator += usize::from(validator);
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
    for (id, count) in &counts {
        off += count.off.len();
        not_yet += count.not_yet.values().sum::<usize>();
        total += count.total();
        eprintln!(
            "{id}: {} equal ({} the validator's TRY bound refuses), {} refused equal, {} not yet {:?}, known {:?}, {} off, {} names off",
            count.equal,
            count.validator,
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
fn function_argument_grid_has_no_cell_off() {
    let (total, off, _) = report("arg.");
    assert!(total > 0);
    assert_eq!(off, 0);
}

#[test]
fn union_columns_take_the_wider_type() {
    use repark_semantics_spark::{Width, wider};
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
                let mine = wider(left, right, Width::Wider, ansi);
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
            if citation.starts_with("edge.") {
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
        for citation in row.cells {
            let (_, answers) = cited(&sets, citation)
                .unwrap_or_else(|| panic!("{}: no cell {citation}", row.function));
            assert!(!answers.is_empty(), "{}: {citation}", row.function);
        }
    }
}

#[test]
fn every_spelling_row_agrees_with_its_cells() {
    use repark_semantics_spark::SPELLINGS;
    use repark_testkit::stored::Typed;
    let sets = typing_sets();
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

const KNOWN_NAMES: &[(&str, &str)] = &[(
    "name.023",
    "plan-logical's validator requires a CASE without ELSE to be nullable; Spark's CaseWhen is not nullable when a branch condition is the literal TRUE",
)];

#[test]
fn output_names_follow_spark() {
    let mine = Mine::new();
    let (mut equal, mut not_yet, mut off) = (0, Vec::new(), Vec::new());
    let mut known = 0;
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
                    } else if KNOWN_NAMES.iter().any(|(id, _)| *id == answer.id()) {
                        known += 1;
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
        "names: {equal} equal, {} not yet {not_yet:?}, {known} known, {} off",
        not_yet.len(),
        off.len()
    );
    for line in &off {
        eprintln!("  off {line}");
    }
    assert!(equal > 0);
    assert!(off.is_empty());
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
            if !ansi && !refused && declared {
                off.push(format!(
                    "{}: {question}: legacy never failed, declared can fail",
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
