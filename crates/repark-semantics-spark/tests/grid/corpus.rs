use std::collections::BTreeMap;
use std::fmt::Write as _;

use repark_analyzer::{Inputs, ViewBodies, analyze};
use repark_connector_api::Context;
use repark_error::Condition;
use repark_error::text::unescape;
use repark_plan_spec::{
    Expr, ExprKind, Relation, RelationKind, Statement, StatementKind, Visit, Walk,
};
use repark_semantics_spark::{Spark, declarations};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style};
use repark_testkit::function_lookup::{MemoryFunctions, suite_declarations};
use repark_types::Scalar;

use crate::support::{parse, snapshot};

fn single_relation(query: &Relation) -> Option<&[Expr]> {
    let RelationKind::Project { input, items } = &query.kind else {
        return None;
    };
    let mut current = input.as_ref();
    while let RelationKind::Filter { input, .. } = &current.kind {
        current = input;
    }
    if let RelationKind::Alias { input, .. } = &current.kind {
        current = input;
    }
    matches!(
        current.kind,
        RelationKind::Table { .. } | RelationKind::OneRow {}
    )
    .then_some(items)
}

pub const COMPOSED: &[&str] = &[
    "not yet: a derived table",
    "not yet: a common table expression",
    "not yet: an inline table",
    "not yet: LIMIT or OFFSET",
    "not yet: a set operation",
];

pub fn needs_no_table(statement: &Statement) -> bool {
    let mut defined: Vec<String> = Vec::new();
    let mut named: Vec<String> = Vec::new();
    let mut other = false;
    statement.walk(&mut |visit| match visit {
        Visit::Cte(cte) => defined.push(cte.name.to_ascii_lowercase()),
        Visit::Relation(relation) => {
            if let RelationKind::Table { name, .. } = &relation.kind {
                match name.parts() {
                    Some([single]) => named.push(single.to_ascii_lowercase()),
                    Some(_) | None => other = true,
                }
            }
        }
        Visit::Statement(_)
        | Visit::Expr(_)
        | Visit::SortItem(_)
        | Visit::Assignment(_)
        | Visit::MergeClause(_)
        | Visit::ColumnDef(_)
        | Visit::NamedWindow(_) => {}
    });
    !other && named.iter().all(|name| defined.contains(name))
}

fn class(item: &Expr) -> &'static str {
    if matches!(item.kind, ExprKind::Alias { .. }) {
        return "A alias";
    }
    if matches!(item.kind, ExprKind::Column { .. }) {
        return "A column or path";
    }
    if matches!(item.kind, ExprKind::Star { .. }) {
        return "A star";
    }
    if matches!(item.kind, ExprKind::Extract { .. }) {
        return "A element or field by key";
    }
    if let ExprKind::Literal { value } = &item.kind {
        if matches!(
            value,
            Scalar::Float(_) | Scalar::Double(_) | Scalar::Timestamp(_) | Scalar::TimestampNtz(_)
        ) {
            return "B a literal's own printing";
        }
        return "A literal";
    }
    "B or C: a function's printing rule"
}

fn outcome(
    statement: &Statement,
    catalog: &MemoryCatalog,
    lookup: &MemoryFunctions,
    plans: &mut Option<String>,
) -> String {
    let views = ViewBodies::new();
    let settings = snapshot(false);
    let context = Context::spark(&["ice"]);
    let inputs = Inputs {
        relations: catalog,
        context: &context,
        views: &views,
        functions: lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: None,
    };
    match analyze(statement, &inputs) {
        Ok(plan) => {
            if let Some(plans) = plans {
                write!(plans, "{plan:?}").unwrap();
            }
            "bound in full".to_string()
        }
        Err(error) if error.condition() == Condition::ReparkNotSupportedYet => {
            let construct = error.parameter("construct").unwrap_or("?");
            let construct = construct.split(", which").next().unwrap_or(construct);
            let construct = if construct.starts_with("the function ") {
                "a function the sample lookup does not hold"
            } else {
                construct
            };
            format!("not yet: {construct}")
        }
        Err(error)
            if matches!(
                error.condition(),
                Condition::TableOrViewNotFound
                    | Condition::RequiresSinglePartNamespace
                    | Condition::SchemaNotFound
            ) =>
        {
            "in reach: its table is not described in the corpus".to_string()
        }
        Err(error) => format!("refused: {}", error.condition().name()),
    }
}

#[test]
#[ignore = "reads the query statements of the corpus named by REPARK_ANALYZER_CORPUS"]
fn the_corpus_queries_counted_by_what_stops_them() {
    let Ok(path) = std::env::var("REPARK_ANALYZER_CORPUS") else {
        return;
    };
    let text = std::fs::read_to_string(path).unwrap();
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let mut declared = suite_declarations().unwrap();
    declared.extend(declarations().unwrap());
    let lookup = MemoryFunctions::new(declared).unwrap();
    let mut outcomes: BTreeMap<String, usize> = BTreeMap::new();
    let mut names: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut kept: Vec<String> = Vec::new();
    let mut tableless: BTreeMap<String, usize> = BTreeMap::new();
    let stop = std::env::var("REPARK_ANALYZER_CORPUS_STOP").ok();
    let plans_out = std::env::var("REPARK_ANALYZER_CORPUS_PLANS").ok();
    let mut plans = String::new();
    let mut total = 0;
    let mut timed = 0;
    let mut spent = std::time::Duration::ZERO;
    let started = std::time::Instant::now();
    for (at, line) in text.lines().enumerate() {
        total += 1;
        let query = unescape(line).unwrap();
        let key = match parse(&query) {
            Err(_) => "the parser refuses it".to_string(),
            Ok(statement) => {
                let single = if let StatementKind::Query { query } = &statement.kind
                    && let Some(items) = single_relation(query)
                {
                    for item in items {
                        *names.entry(class(item)).or_default() += 1;
                    }
                    true
                } else {
                    false
                };
                let begun = std::time::Instant::now();
                let mut plan = plans_out.as_ref().map(|_| String::new());
                let found = outcome(&statement, &catalog, &lookup, &mut plan);
                if let Some(plan) = plan.filter(|plan| !plan.is_empty()) {
                    writeln!(plans, "{at}\t{plan}").unwrap();
                }
                if single {
                    spent += begun.elapsed();
                    timed += 1;
                }
                if needs_no_table(&statement) {
                    *tableless.entry(found.clone()).or_default() += 1;
                    let kept_stop = match &stop {
                        Some(stop) => found == *stop,
                        None => COMPOSED.contains(&found.as_str()),
                    };
                    if kept_stop {
                        kept.push(line.to_string());
                    }
                }
                found
            }
        };
        let seen = outcomes.entry(key.clone()).or_default();
        *seen += 1;
        if *seen <= 2 {
            eprintln!("example\t{key}\t{query}");
        }
    }
    let mut sorted: Vec<(String, usize)> = outcomes.into_iter().collect();
    sorted.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
    eprintln!("corpus queries: {total} in {:?}", started.elapsed());
    eprintln!("single-relation statements analyzed: {timed} in {spent:?}");
    for (key, count) in sorted {
        eprintln!("{count}\t{key}");
    }
    for (class, count) in names {
        eprintln!("output names\t{count}\t{class}");
    }
    for (key, count) in tableless {
        eprintln!("needs no table\t{count}\t{key}");
    }
    eprintln!(
        "needs no table and stops at a kept construct: {}",
        kept.len()
    );
    if let Some(out) = plans_out {
        std::fs::write(out, &plans).unwrap();
    }
    if let Ok(out) = std::env::var("REPARK_ANALYZER_CORPUS_KEEP") {
        let mut text = String::new();
        for kept in &kept {
            text.push_str(kept);
            text.push('\n');
        }
        std::fs::write(out, text).unwrap();
    }
}
