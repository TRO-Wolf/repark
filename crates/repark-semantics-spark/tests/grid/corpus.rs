use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_analyzer::{Inputs, ViewBodies, analyze};
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::text::unescape;
use repark_error::{Condition, Error};
use repark_plan_logical::{ColumnId, OutputColumn, validate};
use repark_plan_spec::{
    ColumnDef, Expr, ExprKind, Property, Relation, RelationKind, Statement, StatementKind,
    ViewBody, ViewKind, Visit, Walk, WrittenType,
};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata, iceberg_v3_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Field, Scalar, Schema};

use crate::support::{every_function, parse, snapshot};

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

pub fn analyzed(
    statement: &Statement,
    catalog: &MemoryCatalog,
    context: &Context,
    lookup: &MemoryFunctions,
    text: Option<&str>,
) -> Result<repark_plan_logical::Statement, Error> {
    let views = ViewBodies::new();
    let settings = snapshot(false);
    let inputs = Inputs {
        relations: catalog,
        context,
        views: &views,
        functions: lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text,
    };
    analyze(statement, &inputs)
}

type Bind = fn(
    &Statement,
    &MemoryCatalog,
    &Context,
    &MemoryFunctions,
) -> Result<repark_plan_logical::Statement, Error>;

fn bound(
    statement: &Statement,
    catalog: &MemoryCatalog,
    context: &Context,
    lookup: &MemoryFunctions,
) -> Result<repark_plan_logical::Statement, Error> {
    analyzed(statement, catalog, context, lookup, None)
}

fn outcome(
    bound: Result<repark_plan_logical::Statement, Error>,
    plans: &mut Option<String>,
) -> String {
    match bound {
        Ok(plan) => match validate(&plan) {
            Ok(()) => {
                if let Some(plans) = plans {
                    write!(plans, "{plan:?}").unwrap();
                }
                "bound in full".to_string()
            }
            Err(error) => format!(
                "invalid plan: {}",
                error.parameter("invariant").unwrap_or("?")
            ),
        },
        Err(error) if error.condition() == Condition::ReparkNotSupportedYet => {
            let construct = error.parameter("construct").unwrap_or("?");
            let construct = construct.split(", which").next().unwrap_or(construct);
            let construct = if construct.starts_with("the function ") {
                "a function the lookup does not hold"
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

fn key_of(
    statement: &Statement,
    catalog: &MemoryCatalog,
    context: &Context,
    lookup: &MemoryFunctions,
    plans: &mut Option<String>,
    bind: Bind,
) -> String {
    outcome(bind(statement, catalog, context, lookup), plans)
}

enum Source {
    Fields(Vec<Field>),
    Query(Box<Statement>, Vec<String>),
}

struct Standin {
    catalog: String,
    namespace: Vec<String>,
    table: String,
    source: Source,
    third: bool,
}

pub struct World {
    pub catalog: MemoryCatalog,
    pub context: Context,
}

fn read_standins(path: &str) -> BTreeMap<usize, Vec<String>> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            let at = fields.next()?.parse().ok()?;
            Some((at, fields.filter_map(unescape).collect()))
        })
        .collect()
}

fn columns_of(columns: &[ColumnDef]) -> Result<Source, &'static str> {
    columns
        .iter()
        .map(|column| match (column.name.last(), &column.data_type) {
            (Some(name), WrittenType::Spark(data_type)) => {
                Ok(Field::new(name.clone(), data_type.clone(), column.nullable))
            }
            _ => Err("a type the catalog cannot hold"),
        })
        .collect::<Result<Vec<Field>, &'static str>>()
        .map(Source::Fields)
}

fn third_version(properties: &[Property]) -> bool {
    properties.iter().any(|property| {
        let three = match &property.value {
            Some(Expr {
                kind: ExprKind::Literal { value },
                ..
            }) => {
                matches!(value, Scalar::Integer(3))
                    || matches!(value, Scalar::String(text, _) if text == "3")
            }
            _ => false,
        };
        three
            && property
                .key
                .trim_matches(['\'', '"', '`'])
                .eq_ignore_ascii_case("format-version")
    })
}

fn standin(text: &str) -> Result<Standin, &'static str> {
    let statement = parse(text).map_err(|_| "the parser refuses it")?;
    let query = |query| {
        Box::new(Statement::new(
            statement.origin.clone(),
            StatementKind::Query { query },
        ))
    };
    let third = match &statement.kind {
        StatementKind::CreateTable { properties, .. } => third_version(properties),
        _ => false,
    };
    let (name, kind, source) = match statement.kind {
        StatementKind::CreateTable {
            name,
            query: Some(body),
            ..
        } => (name, None, Source::Query(query(body), Vec::new())),
        StatementKind::CreateTable {
            name,
            columns,
            query: None,
            ..
        } if !columns.is_empty() => (name, None, columns_of(&columns)?),
        StatementKind::CreateView {
            name,
            kind,
            columns,
            body: ViewBody::Query { query: body },
            ..
        } => {
            let names = columns.into_iter().map(|column| column.name).collect();
            (name, Some(kind), Source::Query(query(body), names))
        }
        StatementKind::CreateView {
            name,
            kind,
            body: ViewBody::Source { columns, .. },
            ..
        } if !columns.is_empty() => (name, Some(kind), columns_of(&columns)?),
        _ => return Err("not a table or view with columns or a query"),
    };
    let session = |space: &str, table: &String| -> Result<_, &'static str> {
        let space = vec![space.to_string()];
        Ok(("spark_catalog".to_string(), space, table.clone()))
    };
    let (catalog, namespace, table) = match (kind, name.parts().unwrap_or_default()) {
        (Some(ViewKind::GlobalTemporary), [table]) => session("global_temp", table),
        (_, [table]) => session("default", table),
        (_, [space, table]) => session(space, table),
        (_, [catalog, space @ .., table]) => Ok((catalog.clone(), space.to_vec(), table.clone())),
        (_, []) => Err("a name the catalog cannot hold"),
    }?;
    Ok(Standin {
        catalog,
        namespace,
        table,
        source,
        third,
    })
}

fn schema_of(
    source: Source,
    catalog: &MemoryCatalog,
    context: &Context,
    lookup: &MemoryFunctions,
) -> Result<Vec<Field>, &'static str> {
    let (statement, names) = match source {
        Source::Fields(fields) => return Ok(fields),
        Source::Query(statement, names) => (statement, names),
    };
    let bound = analyzed(&statement, catalog, context, lookup, None)
        .map_err(|_| "a query that does not bind against the stand-ins before it")?;
    Ok(bound
        .output()
        .iter()
        .enumerate()
        .map(|(at, shown)| {
            let name = names.get(at).map_or(shown.name, String::as_str);
            Field::new(name, shown.column.data_type.clone(), shown.column.nullable)
        })
        .collect())
}

pub fn standin_world(
    texts: &[String],
    lookup: &MemoryFunctions,
    tally: &mut BTreeMap<&'static str, usize>,
) -> World {
    let mut found = Vec::new();
    let mut spaces: BTreeMap<String, Vec<Vec<String>>> = BTreeMap::new();
    spaces.insert(
        "spark_catalog".to_string(),
        vec![vec!["default".to_string()]],
    );
    spaces.insert("ice".to_string(), vec![vec!["ns".to_string()]]);
    for text in texts {
        match standin(text) {
            Ok(one) => {
                let known = spaces.entry(one.catalog.clone()).or_default();
                if !known.contains(&one.namespace) {
                    known.push(one.namespace.clone());
                }
                found.push(one);
            }
            Err(why) => *tally.entry(why).or_default() += 1,
        }
    }
    let mut catalog = MemoryCatalog::new();
    for (name, namespaces) in &spaces {
        let owned: Vec<Vec<&str>> = namespaces
            .iter()
            .map(|space| space.iter().map(String::as_str).collect())
            .collect();
        let borrowed: Vec<&[&str]> = owned.iter().map(Vec::as_slice).collect();
        let style = if name == "spark_catalog" {
            Style::Session
        } else {
            Style::Iceberg
        };
        catalog.catalog(name, style, &borrowed);
    }
    let others: Vec<&str> = spaces
        .keys()
        .map(String::as_str)
        .filter(|name| *name != "spark_catalog")
        .collect();
    let context = Context::spark(&others);
    for one in found {
        let why = match schema_of(one.source, &catalog, &context, lookup) {
            Err(why) => why,
            Ok(fields) => {
                let space: Vec<&str> = one.namespace.iter().map(String::as_str).collect();
                let mut table = TableDescription::new(
                    RelationName::named(&one.catalog, &space, &one.table),
                    &format!("uuid-{}-{}", one.catalog, one.table),
                    Schema::new(fields),
                );
                if one.catalog != "spark_catalog" {
                    table.metadata = Schema::new(if one.third {
                        iceberg_v3_metadata()
                    } else {
                        iceberg_metadata()
                    });
                }
                match catalog.table(table, 0) {
                    Ok(()) => "placed as a table",
                    Err(_) => "a table the catalog refuses",
                }
            }
        };
        *tally.entry(why).or_default() += 1;
    }
    World { catalog, context }
}

struct Standins {
    lines: BTreeMap<usize, Vec<String>>,
    tally: BTreeMap<&'static str, usize>,
    covered: BTreeMap<String, usize>,
}

impl Standins {
    fn from_env() -> Option<Standins> {
        let path = std::env::var("REPARK_ANALYZER_CORPUS_STANDINS").ok()?;
        Some(Standins {
            lines: read_standins(&path),
            tally: BTreeMap::new(),
            covered: BTreeMap::new(),
        })
    }

    fn found(
        &mut self,
        at: usize,
        statement: &Statement,
        lookup: &MemoryFunctions,
        plan: &mut Option<String>,
        bind: Bind,
    ) -> Option<String> {
        let texts = self.lines.get(&at)?;
        let tally = &mut self.tally;
        let key = catch_unwind(AssertUnwindSafe(|| {
            let world = standin_world(texts, lookup, tally);
            outcome(
                bind(statement, &world.catalog, &world.context, lookup),
                plan,
            )
        }))
        .unwrap_or_else(|_| "panicked with stand-ins".to_string());
        *self.covered.entry(key.clone()).or_default() += 1;
        Some(key)
    }

    fn report(self) {
        let carried: usize = self.covered.values().sum();
        eprintln!("statements with stand-ins: {carried}");
        for (why, count) in self.tally {
            eprintln!("stand-in text\t{count}\t{why}");
        }
        let mut sorted: Vec<(String, usize)> = self.covered.into_iter().collect();
        sorted.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
        for (key, count) in sorted {
            eprintln!("with stand-ins\t{count}\t{key}");
        }
    }
}

fn show(standins: Option<&Standins>, seen: usize, key: &str, at: usize, line: &str, query: &str) {
    match standins {
        None if seen <= 2 => eprintln!("example\t{key}\t{query}"),
        Some(_) if seen <= 20 => eprintln!("example\t{key}\t{at}\t{line}"),
        _ => {}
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
    let lookup = every_function();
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
    let context = Context::spark(&["ice"]);
    let mut standins = Standins::from_env();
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
                let found = standins
                    .as_mut()
                    .and_then(|standins| standins.found(at, &statement, &lookup, &mut plan, bound))
                    .unwrap_or_else(|| {
                        key_of(&statement, &catalog, &context, &lookup, &mut plan, bound)
                    });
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
                        Some(stop) => stop.split('|').any(|one| found.eq_ignore_ascii_case(one)),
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
        show(standins.as_ref(), *seen, &key, at, line, &query);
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
    if let Some(standins) = standins {
        standins.report();
    }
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

fn lost(
    statement: &Statement,
    catalog: &MemoryCatalog,
    context: &Context,
    lookup: &MemoryFunctions,
) -> Result<repark_plan_logical::Statement, Error> {
    let mut plan = bound(statement, catalog, context, lookup)?;
    if let repark_plan_logical::Statement::Query(query) = &mut plan {
        query.columns.push(OutputColumn {
            id: ColumnId::new(u64::MAX),
            name: "lost".to_string(),
        });
    }
    Ok(plan)
}

#[test]
fn a_bound_plan_the_validator_refuses_stops_as_an_invalid_plan_by_its_invariant() {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    let lookup = every_function();
    let context = Context::spark(&["ice"]);
    let statement = parse("SELECT 1 AS one").unwrap();
    let mut plans = Some(String::new());
    let key = key_of(&statement, &catalog, &context, &lookup, &mut plans, bound);
    assert_eq!(key, "bound in full");
    assert!(plans.take().is_some_and(|plans| plans.contains("one")));
    let invalid = "invalid plan: 8 (output names live in one place)";
    let mut plans = Some(String::new());
    let key = key_of(&statement, &catalog, &context, &lookup, &mut plans, lost);
    assert_eq!(key, invalid);
    let mut standins = Standins {
        lines: BTreeMap::from([(0, Vec::new())]),
        tally: BTreeMap::new(),
        covered: BTreeMap::new(),
    };
    let key = standins.found(0, &statement, &lookup, &mut plans, lost);
    assert_eq!(key.as_deref(), Some(invalid));
    assert_eq!(plans.as_deref(), Some(""));
}
