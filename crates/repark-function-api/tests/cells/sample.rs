use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use repark_error::Error;
use repark_function_api::{
    Argument, CallText, Coercion, Conversion, Declaration, FunctionLookup, Mode, Output,
    ResolvedSignature, Setting, Slot, TimestampKind, Written,
};
use repark_types::{DataType, Scalar};

use crate::declare::{Sample, sample};
use crate::standin::{Learner, Standin};
use crate::support::{Columns, Table};
use crate::typetext::{parse_type, print_type};

pub struct Cell {
    pub id: String,
    pub function: String,
    pub ansi: bool,
    pub descriptors: Vec<String>,
    pub answer: String,
    pub output: String,
    pub conversions: Vec<String>,
    pub parameters: BTreeMap<String, String>,
}

pub fn cells() -> Vec<Cell> {
    let table = Table::read(include_str!("../fixtures/sample.tsv"));
    let at = |name: &str| table.column(name);
    table
        .rows
        .iter()
        .map(|row| {
            assert_eq!(row[at("spark")], "4.1.2");
            assert!(row[at("recorded_utc")].ends_with('Z'));
            let settings = &row[at("settings")];
            let split = |text: &str| -> Vec<String> {
                if text.is_empty() {
                    Vec::new()
                } else {
                    text.split('|').map(str::to_string).collect()
                }
            };
            Cell {
                id: row[at("id")].clone(),
                function: row[at("function")].clone(),
                ansi: settings.contains("spark.sql.ansi.enabled=true"),
                descriptors: split(&row[at("arguments")]),
                answer: row[at("answer")].clone(),
                output: row[at("output")].clone(),
                conversions: split(&row[at("conversions")]),
                parameters: row[at("parameters")..]
                    .iter()
                    .filter(|pair| !pair.is_empty())
                    .map(|pair| {
                        let (name, value) = pair.split_once('=').unwrap();
                        (name.to_string(), value.to_string())
                    })
                    .collect(),
            }
        })
        .collect()
}

pub fn mode(ansi: bool) -> Mode {
    Mode::new(vec![
        Setting::Ansi(ansi),
        Setting::TimeZone("UTC".to_string()),
        Setting::TimestampType(TimestampKind::Ltz),
        Setting::DecimalPrecisionLoss(true),
        Setting::LegacySizeOfNull(true),
        Setting::LegacyStatisticalAggregate(false),
    ])
    .unwrap()
}

enum Given {
    Value(Argument, String),
    Lambda(usize, String),
}

fn given(columns: &Columns, descriptor: &str) -> (Option<String>, Given) {
    if let Some(rest) = descriptor.strip_prefix("n:") {
        let (name, inner) = rest.split_once('=').unwrap();
        let (_, value) = given(columns, inner);
        return (Some(name.to_string()), value);
    }
    let (kind, body) = descriptor.split_once(':').unwrap();
    let value = match kind {
        "c" => {
            let (data_type, nullable) = columns.0[body].clone();
            Given::Value(Argument::column(data_type, nullable), body.to_string())
        }
        "i" => Given::Value(
            Argument::constant(Scalar::Integer(body.parse().unwrap())),
            body.to_string(),
        ),
        "s" => Given::Value(Argument::constant(Scalar::string(body)), body.to_string()),
        "l" => {
            let (arity, shape) = body.split_once(':').unwrap();
            Given::Lambda(arity.parse().unwrap(), shape.to_string())
        }
        other => panic!("an unknown descriptor {other}"),
    };
    (None, value)
}

fn scalar_text(value: &Scalar) -> String {
    match value {
        Scalar::Null(_) => "NULL".to_string(),
        Scalar::Integer(number) => number.to_string(),
        Scalar::String(text, _) => text.clone(),
        other => panic!("no text for {other:?}"),
    }
}

fn lambda_text(shape: &str) -> String {
    match shape {
        "x" => "lambdafunction(x, x)".to_string(),
        "i" => "lambdafunction(i, x, i)".to_string(),
        "nn" => "lambdafunction((x IS NOT NULL), x)".to_string(),
        other => panic!("an unknown lambda {other}"),
    }
}

pub enum Ours {
    Bound(ResolvedSignature, Vec<Option<Conversion>>),
    Refused(Error),
}

pub struct Prepared<'a> {
    pub declaration: &'a Declaration,
    pub arguments: Vec<Argument>,
    pub observed: Vec<String>,
    pub call: CallText,
}

pub fn prepare<'a>(
    lookup: &'a Sample,
    columns: &Columns,
    cell: &Cell,
    coercion: &dyn Coercion,
) -> Result<Prepared<'a>, Error> {
    let parsed: Vec<(Option<String>, Given)> =
        cell.descriptors.iter().map(|d| given(columns, d)).collect();
    let written: Vec<Written<'_>> = parsed
        .iter()
        .map(|(name, _)| name.as_deref().map_or(Written::Positional, Written::Named))
        .collect();
    let resolved = lookup.resolve(&cell.function, &written)?;
    let mut arguments = Vec::new();
    let mut texts = Vec::new();
    let mut observed = Vec::new();
    let mut lambdas = Vec::new();
    for slot in &resolved.slots {
        match slot {
            Slot::Given(index) => {
                observed.push(
                    cell.conversions
                        .get(*index)
                        .cloned()
                        .unwrap_or_else(|| "?".to_string()),
                );
                match &parsed[*index].1 {
                    Given::Value(argument, text) => {
                        arguments.push(argument.clone());
                        texts.push(text.clone());
                    }
                    Given::Lambda(arity, shape) => {
                        lambdas.push((arguments.len(), shape.clone()));
                        arguments.push(Argument::lambda(*arity, DataType::Null, true));
                        texts.push(lambda_text(shape));
                    }
                }
            }
            Slot::Default(value) => {
                observed.push("?".to_string());
                arguments.push(Argument::constant(value.clone()));
                texts.push(scalar_text(value));
            }
        }
    }
    let declaration = resolved.declaration;
    let restricted = declaration.mode_for(&mode(cell.ansi));
    for (index, shape) in lambdas {
        let input = repark_function_api::RuleInput {
            arguments: &arguments,
            mode: &restricted,
            coercion,
        };
        let variables = declaration
            .rule()
            .variables(&input, index)
            .unwrap_or_default();
        let (data_type, nullable) = match (shape.as_str(), variables.first()) {
            ("x", Some(variable)) => (variable.data_type.clone(), variable.nullable),
            ("x", None) => (DataType::Null, true),
            ("i", _) => (DataType::Integer, false),
            _ => (DataType::Boolean, false),
        };
        let arity = arguments[index].lambda.unwrap();
        arguments[index] = Argument::lambda(arity, data_type, nullable);
    }
    let (display, style) = declaration.display();
    Ok(Prepared {
        declaration,
        arguments,
        observed,
        call: CallText {
            function: display.to_string(),
            style,
            arguments: texts,
        },
    })
}

pub fn answer(lookup: &Sample, columns: &Columns, cell: &Cell, coercion: &dyn Coercion) -> Ours {
    let prepared = match prepare(lookup, columns, cell, coercion) {
        Ok(prepared) => prepared,
        Err(error) => return Ours::Refused(error),
    };
    match prepared
        .declaration
        .bind(&prepared.arguments, &mode(cell.ansi), coercion)
    {
        Ok(signature) => {
            let input_mode = prepared.declaration.mode_for(&mode(cell.ansi));
            let bound = prepared
                .declaration
                .rule()
                .resolve(&repark_function_api::RuleInput {
                    arguments: &prepared.arguments,
                    mode: &input_mode,
                    coercion,
                });
            let conversions = bound
                .map(|b| b.conversions.into_iter().map(Some).collect())
                .unwrap_or_default();
            Ours::Bound(signature, conversions)
        }
        Err(refusal) => Ours::Refused(refusal.to_error(&prepared.call)),
    }
}

pub fn output_text(output: &Output) -> String {
    let flag = |nullable: bool| if nullable { "null" } else { "notnull" };
    match output {
        Output::Value {
            data_type,
            nullable,
        } => format!("{} {}", print_type(data_type), flag(*nullable)),
        Output::Columns(columns) => {
            let parts: Vec<String> = columns
                .iter()
                .map(|c| {
                    format!(
                        "`{}` {} {}",
                        c.name,
                        print_type(&c.data_type),
                        flag(c.nullable)
                    )
                })
                .collect();
            format!("columns({})", parts.join(", "))
        }
    }
}

pub fn compare(cell: &Cell, ours: &Ours, observed: &[String]) -> Option<String> {
    match ours {
        Ours::Bound(signature, conversions) => {
            if cell.answer != "ok" {
                return Some(format!("bound {signature:?}, Spark raised {}", cell.answer));
            }
            let text = output_text(signature.output());
            if text != cell.output {
                return Some(format!("output {text}, Spark {}", cell.output));
            }
            for (index, expected) in observed.iter().enumerate() {
                let ours = match conversions.get(index) {
                    Some(Some(Conversion::Cast(converted))) if converted.null_literal => {
                        "?".to_string()
                    }
                    Some(Some(Conversion::Cast(converted))) => print_type(&converted.data_type),
                    Some(Some(Conversion::Keep)) => "-".to_string(),
                    Some(None) | None => "?".to_string(),
                };
                if expected != "?" && ours != *expected {
                    return Some(format!(
                        "argument {index} converted {ours}, Spark {expected}"
                    ));
                }
            }
            None
        }
        Ours::Refused(error) => {
            if error.condition().name() != cell.answer {
                return Some(format!(
                    "refused {}, Spark {} {}",
                    error.message(),
                    cell.answer,
                    cell.output
                ));
            }
            let ours: BTreeMap<String, String> = error
                .parameters()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect();
            if ours != cell.parameters {
                return Some(format!("parameters {ours:?}, Spark {:?}", cell.parameters));
            }
            None
        }
    }
}

pub fn learned() -> Standin {
    let lookup = sample();
    let columns = Columns::read();
    let standin = RefCell::new(Standin::with_casts());
    for cell in cells()
        .iter()
        .filter(|cell| cell.answer == "DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE")
    {
        let types: Vec<String> = cell
            .descriptors
            .iter()
            .map(|d| print_type(&columns.0[d.trim_start_matches("c:")].0))
            .collect();
        let common = repark_types::parse_data_type(
            cell.parameters["actualDataType"].trim_matches('"'),
            repark_types::ParseOptions::default(),
        )
        .unwrap();
        standin.borrow_mut().learn_common(
            (types, "Arithmetic".to_string(), cell.ansi),
            Some(print_type(&common)),
        );
    }
    for cell in cells().iter().filter(|cell| cell.answer == "ok") {
        let probe = Standin::default();
        let Ok(prepared) = prepare(&lookup, &columns, cell, &probe) else {
            continue;
        };
        let output = cell
            .output
            .rsplit_once(' ')
            .filter(|(_, flag)| *flag == "null" || *flag == "notnull")
            .and_then(|(text, _)| parse_type(text).ok());
        let learner = Learner {
            standin: &standin,
            output,
            arguments: prepared
                .arguments
                .iter()
                .map(|a| a.data_type.clone())
                .zip(prepared.observed.iter().cloned())
                .collect(),
            consumed: RefCell::new(vec![false; prepared.arguments.len()]),
        };
        let input_mode = prepared.declaration.mode_for(&mode(cell.ansi));
        let _ = prepared
            .declaration
            .rule()
            .resolve(&repark_function_api::RuleInput {
                arguments: &prepared.arguments,
                mode: &input_mode,
                coercion: &learner,
            });
    }
    standin.into_inner()
}

pub fn run(standin: &Standin) -> (usize, Vec<String>, Vec<ResolvedSignature>) {
    let lookup = sample();
    let columns = Columns::read();
    let mut problems = Vec::new();
    let mut signatures = Vec::new();
    let all = cells();
    for cell in &all {
        let observed = prepare(&lookup, &columns, cell, standin)
            .map(|prepared| prepared.observed)
            .unwrap_or_default();
        let ours = answer(&lookup, &columns, cell, standin);
        if let Some(problem) = compare(cell, &ours, &observed) {
            problems.push(format!("{}: {problem}", cell.id));
        }
        if let Ours::Bound(signature, _) = ours {
            signatures.push(signature);
        }
    }
    (all.len(), problems, signatures)
}

#[test]
fn every_sample_cell_equals_spark() {
    let standin = learned();
    assert!(standin.conflicts.is_empty(), "{:#?}", standin.conflicts);
    let (count, problems, _) = run(&standin);
    let functions: BTreeSet<String> = cells().into_iter().map(|cell| cell.function).collect();
    assert!(count >= 3000, "{count} cells");
    assert!(functions.len() >= 40, "{} functions", functions.len());
    assert!(
        problems.is_empty(),
        "{} of {count} cells differ:\n{}",
        problems.len(),
        problems.join("\n")
    );
}
