use std::sync::Arc;

use repark_error::text::unescape;
use repark_error::{Condition, Error, Family, Fragment, Position, QueryContext, Span, SqlObject};

const CELLS: &str = include_str!("fixtures/cells.txt");

struct Cell {
    id: String,
    lines: Vec<(String, Vec<String>)>,
}

impl Cell {
    fn one(&self, key: &str) -> &str {
        let found: Vec<&(String, Vec<String>)> =
            self.lines.iter().filter(|(name, _)| name == key).collect();
        assert_eq!(found.len(), 1, "cell {} must hold one {key} line", self.id);
        found[0].1[0].as_str()
    }

    fn maybe(&self, key: &str) -> Option<&[String]> {
        self.lines
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, values)| values.as_slice())
    }

    fn all(&self, key: &str) -> Vec<&[String]> {
        self.lines
            .iter()
            .filter(|(name, _)| name == key)
            .map(|(_, values)| values.as_slice())
            .collect()
    }
}

fn read_cells() -> Vec<Cell> {
    let mut cells = Vec::new();
    let mut current: Option<Cell> = None;
    for line in CELLS.lines() {
        let mut fields = line.split('\t');
        let key = fields.next().unwrap_or_default().to_string();
        let values: Vec<String> = fields
            .map(|field| unescape(field).expect("a well-formed escape"))
            .collect();
        match key.as_str() {
            "cell" => {
                assert!(
                    current.is_none(),
                    "a cell opens before the previous one ends"
                );
                current = Some(Cell {
                    id: values[0].clone(),
                    lines: Vec::new(),
                });
            }
            "end" => cells.push(current.take().expect("an end line closes an open cell")),
            _ => current
                .as_mut()
                .expect("a field line sits inside a cell")
                .lines
                .push((key, values)),
        }
    }
    assert!(current.is_none(), "the last cell is closed");
    cells
}

fn number(value: &str) -> usize {
    value.parse().expect("a decimal number")
}

fn build(cell: &Cell) -> Error {
    let condition = Condition::from_name(cell.one("condition")).expect("a condition of the table");
    let parameters = cell.all("parameter");
    let error = Error::new(
        condition,
        parameters
            .iter()
            .map(|values| (values[0].as_str(), values[1].clone())),
    )
    .unwrap_or_else(|problem| panic!("cell {}: {problem}", cell.id));
    let text = || Arc::<str>::from(cell.one("text"));
    match cell.maybe("context") {
        Some([kind, start, stop, line, column]) if kind == "fragment" => {
            let object = cell.maybe("object").map(|values| SqlObject {
                kind: values[0].clone(),
                name: values[1].clone(),
            });
            error.with_context(QueryContext::Fragment(Fragment {
                object,
                text: text(),
                span: Span {
                    start: number(start),
                    stop: number(stop),
                    line: number(line),
                    column: number(column),
                },
            }))
        }
        Some([kind, line, column]) if kind == "position" => {
            error.with_context(QueryContext::Position(Position {
                text: text(),
                line: number(line),
                column: number(column),
            }))
        }
        Some([kind]) if kind == "command" => error.with_context(QueryContext::Command(text())),
        Some(other) => panic!("cell {}: unknown context {other:?}", cell.id),
        None => error,
    }
}

fn python_class(family: Family) -> &'static str {
    match family {
        Family::Analysis => "pyspark.errors.exceptions.captured.AnalysisException",
        Family::Parse => "pyspark.errors.exceptions.captured.ParseException",
        Family::Arithmetic => "pyspark.errors.exceptions.captured.ArithmeticException",
        Family::NumberFormat => "pyspark.errors.exceptions.captured.NumberFormatException",
        Family::ArrayIndexOutOfBounds => {
            "pyspark.errors.exceptions.captured.ArrayIndexOutOfBoundsException"
        }
        Family::Runtime => "pyspark.errors.exceptions.captured.SparkRuntimeException",
        Family::IllegalArgument => "pyspark.errors.exceptions.captured.IllegalArgumentException",
        Family::NoSuchElement => "pyspark.errors.exceptions.captured.SparkNoSuchElementException",
        Family::DateTime => "pyspark.errors.exceptions.captured.DateTimeException",
        Family::Spark | Family::Internal => "py4j.protocol.Py4JJavaError",
    }
}

#[test]
fn every_cell_renders_the_text_spark_printed() {
    let cells = read_cells();
    assert_eq!(cells.len(), 148);
    for cell in &cells {
        let error = build(cell);
        let condition = error.condition();
        assert_eq!(
            condition.sql_state().unwrap_or_default(),
            cell.one("sqlstate"),
            "cell {}",
            cell.id
        );
        assert_eq!(
            condition.template(),
            cell.one("template"),
            "cell {}",
            cell.id
        );
        assert_eq!(error.message(), cell.one("message"), "cell {}", cell.id);
        assert_eq!(error.to_string(), cell.one("printed"), "cell {}", cell.id);
        match (error.context(), cell.maybe("summary")) {
            (Some(QueryContext::Fragment(fragment)), Some([summary])) => {
                assert_eq!(&fragment.summary(), summary, "cell {}", cell.id);
                assert_eq!(
                    &fragment.fragment(),
                    cell.one("fragment"),
                    "cell {}",
                    cell.id
                );
                assert_eq!(error.summary().as_ref(), Some(summary), "cell {}", cell.id);
            }
            (Some(QueryContext::Position(_) | QueryContext::Command(_)) | None, None) => {
                assert_eq!(error.summary(), None, "cell {}", cell.id);
            }
            (context, summary) => panic!("cell {}: {context:?} against {summary:?}", cell.id),
        }
    }
}

#[test]
fn every_condition_has_a_measured_cell() {
    let cells = read_cells();
    for condition in Condition::ALL.into_iter().filter(|c| !c.is_repark()) {
        assert!(
            cells
                .iter()
                .any(|cell| cell.one("condition") == condition.name()),
            "{} has no measured cell",
            condition.name()
        );
    }
    for cell in &cells {
        assert_eq!(cell.one("spark"), "4.1.2", "cell {}", cell.id);
        assert!(cell.one("recorded").ends_with('Z'), "cell {}", cell.id);
        assert!(!cell.one("statement").is_empty(), "cell {}", cell.id);
        assert!(
            cell.maybe("settings")
                .is_some_and(|values| !values.is_empty()),
            "cell {}",
            cell.id
        );
    }
}

#[test]
fn every_cell_family_names_the_python_class_spark_raised() {
    for cell in read_cells() {
        let family = build(&cell).condition().family();
        assert_eq!(python_class(family), cell.one("python"), "cell {}", cell.id);
    }
}

#[test]
fn every_cell_loads_back_equal_from_its_text() {
    for cell in read_cells() {
        let error = build(&cell);
        let cause = Error::internal("a cause\twith a tab");
        let chained = error.clone().with_cause(cause);
        assert_eq!(
            Error::from_text(&error.to_text()),
            Ok(error),
            "cell {}",
            cell.id
        );
        assert_eq!(
            Error::from_text(&chained.to_text()),
            Ok(chained),
            "cell {}",
            cell.id
        );
    }
}
