use datafusion::common::DataFusionError;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::LogicalPlan;
use repark_error::stack::with_depth;
use repark_plan_logical::{Query, Statement};

use crate::check::{Check, Drift, Stage, joins_by_name};
use crate::depth::reached;
use crate::functions::Functions;
use crate::left::left_after_optimize;
use crate::names::Naming;
use crate::rename::{self, Rename};
use crate::rules::analyzer;
use crate::subquery;
use crate::translate::{Stop, Tables, Translator};

const MESSAGE_WIDTH: usize = 200;

pub const TRANSLATION: &str = "translation";

pub const ANALYSIS: &str = "analysis";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Bridged,
    NotBridged(String),
    Drift(Vec<Drift>),
    Error(String),
}

impl Outcome {
    #[must_use]
    pub fn text(&self) -> String {
        match self {
            Outcome::Bridged => "bridged".to_string(),
            Outcome::NotBridged(what) => format!("not bridged {what}"),
            Outcome::Drift(found) => format!("drift {}", found.len()),
            Outcome::Error(condition) => format!("bridge error {condition}"),
        }
    }
}

pub struct Planned {
    pub plan: LogicalPlan,
    pub rename: Rename,
}

pub struct Report {
    pub outcome: Outcome,
    pub planned: Option<Planned>,
}

impl Report {
    fn only(outcome: Outcome) -> Report {
        Report {
            outcome,
            planned: None,
        }
    }
}

#[must_use]
pub fn bridge(
    statement: &Statement,
    state: &SessionState,
    functions: &Functions,
    tables: &dyn Tables,
) -> Report {
    bridge_named(statement, state, functions, tables, Naming::Hash)
}

#[must_use]
pub fn bridge_named(
    statement: &Statement,
    state: &SessionState,
    functions: &Functions,
    tables: &dyn Tables,
    naming: Naming,
) -> Report {
    bridge_then(statement, state, functions, tables, naming, |report| report)
}

pub fn bridge_then<T: Send>(
    statement: &Statement,
    state: &SessionState,
    functions: &Functions,
    tables: &dyn Tables,
    naming: Naming,
    then: impl Fn(Report) -> T + Sync,
) -> T {
    let Statement::Query(query) = statement else {
        return then(Report::only(Outcome::NotBridged(
            statement.kind().name().to_string(),
        )));
    };
    if let Some(kind) = subquery::held(statement, functions) {
        return then(Report::only(Outcome::NotBridged(kind)));
    }
    let depth = match reached(&query.input) {
        Ok(depth) => depth,
        Err(what) => return then(Report::only(Outcome::NotBridged(what))),
    };
    let planned = with_depth(depth, || {
        then(planned(query, statement, state, functions, tables, naming))
    });
    planned.unwrap_or_else(|error| then(Report::only(Outcome::Error(error.to_string()))))
}

fn planned(
    query: &Query,
    statement: &Statement,
    state: &SessionState,
    functions: &Functions,
    tables: &dyn Tables,
    naming: Naming,
) -> Report {
    let mut translator = Translator::new(naming, functions, state, tables);
    let translated = translator
        .plan(&query.input, 0)
        .and_then(|(plan, _)| Ok(rename::finish(naming, plan, &query.columns)?));
    let (plan, rename) = match translated {
        Ok(done) => done,
        Err(Stop::Not(what)) => return Report::only(Outcome::NotBridged(what)),
        Err(Stop::Fail(error)) => {
            return Report::only(Outcome::Error(condition(&error, naming, &translator)));
        }
    };
    if joins_by_name(&plan) {
        return Report::only(Outcome::NotBridged("Join USING".to_string()));
    }
    let output = statement.output();
    let check = Check {
        naming,
        expected: &translator.expected,
        labels: &translator.labels,
        output: &output,
        renamed: rename == Rename::Planned,
        union_inputs: &translator.union_inputs,
    };
    let rules = analyzer(state);
    let translated = plan.clone();
    let analyzed = match rules.execute_and_check(plan, state.config_options(), |_, _| {}) {
        Ok(analyzed) => analyzed,
        Err(error) => return Report::only(Outcome::Error(condition(&error, naming, &translator))),
    };
    let mut drift = check.drift(&analyzed, Stage::Analyze);
    if !drift.is_empty() {
        check.blame(&mut drift, &translated, TRANSLATION, |observe| {
            let _ = rules.execute_and_check(
                translated.clone(),
                state.config_options(),
                |plan, rule| {
                    observe(plan, rule.name());
                },
            );
        });
    }
    let before = analyzed.clone();
    let optimized = match state.optimizer().optimize(analyzed, state, |_, _| {}) {
        Ok(optimized) => optimized,
        Err(error) => return Report::only(Outcome::Error(condition(&error, naming, &translator))),
    };
    if let Some(left) = left_after_optimize(&optimized) {
        return Report::only(Outcome::NotBridged(left));
    }
    let mut later = check.later(&drift, &optimized, Stage::Optimize);
    if !later.is_empty() {
        check.blame(&mut later, &before, ANALYSIS, |observe| {
            let _ = state
                .optimizer()
                .optimize(before.clone(), state, |plan, rule| {
                    observe(plan, rule.name());
                });
        });
    }
    drift.extend(later);
    Report {
        outcome: if drift.is_empty() {
            Outcome::Bridged
        } else {
            Outcome::Drift(drift)
        },
        planned: Some(Planned {
            plan: optimized,
            rename,
        }),
    }
}

fn condition(error: &DataFusionError, naming: Naming, translator: &Translator<'_>) -> String {
    let root = error.find_root().strip_backtrace();
    let (kind, message) = root
        .split_once(": ")
        .unwrap_or(("DataFusion", root.as_str()));
    let message: String = naming
        .back(message, &translator.labels, &translator.relations)
        .lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(MESSAGE_WIDTH)
        .collect();
    format!("{kind}: {message}")
}
