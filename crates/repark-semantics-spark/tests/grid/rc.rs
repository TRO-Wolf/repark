use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use repark_analyzer::{
    AggregateRules, ChangeRefusal, ChangeRules, Dialect, GeneratorRules, Identifiers, Inputs,
    JoinRules, NameRules, Operators, OutputNames, RelationRules, Rules, SortRules, SubqueryRules,
    Unsupported, WindowRules, analyze,
};
use repark_conf::{Settings, Snapshot};
use repark_connector_api::{
    Capabilities, Capability, Context, Relation, RelationName, RowIdentifier, RowMode,
    TableDescription, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_function_api::Mode;
use repark_plan_logical::{
    Assignment, CastKind, ColumnId, Expr, MergeAction, MergeWhen, Plan, Scan, ScanSource,
    Statement, validate,
};
use repark_semantics_spark::{SPARK_CHANGES, Spark, refusal_parameters};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DecimalType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

struct Cell {
    id: String,
    text: String,
    spark: String,
    detail: String,
    wanted: String,
    group: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("rc.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, spark, detail, _, wanted, group, _] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            Cell {
                id: id.to_string(),
                text: text.to_string(),
                spark: spark.to_string(),
                detail: detail.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
            }
        })
        .collect()
}

fn int(name: &str) -> Field {
    Field::new(name, DataType::Integer, true)
}

fn wide(id_null: bool) -> Vec<Field> {
    vec![
        Field::new("id", DataType::Integer, id_null),
        int("k"),
        int("v"),
        Field::new("s", DataType::string(), true),
        Field::new("b", DataType::Boolean, true),
        Field::new("l", DataType::Long, true),
        Field::new(
            "d",
            DataType::Decimal(DecimalType::new(10, 2).unwrap()),
            true,
        ),
        Field::new("dt", DataType::Date, true),
        Field::new("ts", DataType::Timestamp, true),
        Field::new(
            "st",
            DataType::Struct(vec![int("x"), Field::new("y", DataType::string(), true)]),
            true,
        ),
        Field::new("a", DataType::array(DataType::Integer, true), true),
        Field::new(
            "m",
            DataType::map(DataType::string(), DataType::Integer, true),
            true,
        ),
    ]
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    vec![
        ("t", wide(false)),
        (
            "src",
            vec![
                int("id"),
                int("k"),
                int("v"),
                Field::new("s", DataType::string(), true),
                int("x"),
                Field::new("w", DataType::Double, true),
            ],
        ),
        ("full", wide(true)),
        (
            "part",
            vec![
                int("id"),
                int("k"),
                Field::new("w", DataType::string(), true),
            ],
        ),
        ("fnn", wide(false)),
        ("nn", kept()),
    ]
}

fn pair(x: Field, y: Field) -> DataType {
    DataType::Struct(vec![x, y])
}

fn kept() -> Vec<Field> {
    let strict = || Field::new("x", DataType::Integer, false);
    let y = || Field::new("y", DataType::string(), true);
    let deep = pair(
        Field::new("r", DataType::Integer, false),
        Field::new("u", DataType::string(), true),
    );
    vec![
        Field::new("id", DataType::Integer, false),
        int("k"),
        Field::new("st", pair(strict(), y()), true),
        Field::new("sq", pair(Field::new("p", deep, true), y()), true),
        Field::new("sk", pair(strict(), y()), false),
        Field::new("so", pair(int("x"), y()), true),
    ]
}

pub fn rc_world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let modes = [
        Capability::Read,
        Capability::Delete(RowMode::CopyOnWrite),
        Capability::Update(RowMode::CopyOnWrite),
        Capability::Merge(RowMode::CopyOnWrite),
    ];
    for (name, fields) in tables() {
        let mut table = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        table.metadata = Schema::new(iceberg_metadata());
        table.row_id = Some(RowIdentifier {
            columns: vec![0, 1],
        });
        table.capabilities = Capabilities::new(modes).unwrap();
        catalog.table(table, 0).unwrap();
    }
    for (view, over) in [("tv", "t"), ("sv", "src")] {
        let schema = Schema::new(tables().into_iter().find(|(n, _)| *n == over).unwrap().1);
        let described = ViewDescription::new(
            RelationName::session(&[], view),
            ViewKind::Temporary,
            &format!("SELECT * FROM ice.ns.{over}"),
            ("spark_catalog", &["default"]),
            schema,
        );
        catalog.temporary(Relation::View(described)).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

pub fn bind_rc(
    world: &World,
    text: &str,
    ansi: bool,
    lookup: &MemoryFunctions,
) -> Result<Statement, Error> {
    bind_with(world, text, ansi, lookup, &Spark)
}

fn bind_with(
    world: &World,
    text: &str,
    ansi: bool,
    lookup: &MemoryFunctions,
    dialect: &(dyn Dialect + Sync),
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(false);
    let loaded = loaded(world, &context, &statement);
    let mut settings = Settings::new();
    settings.set("spark.sql.caseSensitive", "false").unwrap();
    let ansi_value = if ansi { "true" } else { "false" };
    settings.set("spark.sql.ansi.enabled", ansi_value).unwrap();
    let settings = settings.snapshot();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

fn outcome(result: &Result<Statement, Error>) -> String {
    match result {
        Ok(_) => "spark".to_string(),
        Err(error) if is_not_yet(error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => format!("error {}", error.condition().name()),
    }
}

fn scanned(plan: &Plan, names: &mut BTreeMap<ColumnId, String>) {
    if let Plan::Scan(scan) = plan {
        for column in &scan.columns {
            names.insert(column.column.id, format!("s.{}", column.column.label));
        }
    }
    for input in plan.inputs() {
        scanned(input, names);
    }
}

fn refs(expr: &Expr, names: &BTreeMap<ColumnId, String>, found: &mut BTreeSet<String>) {
    let id = match expr {
        Expr::Column(reference) => Some(reference.id),
        Expr::Outer(reference) => Some(reference.id),
        Expr::Variable(_)
        | Expr::Literal(_)
        | Expr::Call(_)
        | Expr::Cast(_)
        | Expr::Case(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => None,
    };
    if let Some(name) = id.and_then(|id| names.get(&id)) {
        found.insert(name.clone());
    }
    for child in expr.children() {
        refs(child, names, found);
    }
    if let Some(plan) = expr.subquery_plan() {
        plan_refs(plan, names, found);
    }
}

fn plan_refs(plan: &Plan, names: &BTreeMap<ColumnId, String>, found: &mut BTreeSet<String>) {
    for expr in plan.expressions() {
        refs(expr, names, found);
    }
    for input in plan.inputs() {
        plan_refs(input, names, found);
    }
}

fn listed(expr: &Expr, names: &BTreeMap<ColumnId, String>) -> String {
    let mut found = BTreeSet::new();
    refs(expr, names, &mut found);
    format!("[{}]", found.into_iter().collect::<Vec<_>>().join(","))
}

fn field_name(scan: &Scan, assignment: &Assignment) -> String {
    let top = scan.table.field(assignment.field).unwrap();
    let mut name = top.name().to_string();
    let mut current = top.data_type().clone();
    for step in &assignment.path {
        let DataType::Struct(fields) = &current else {
            panic!("a path through a non-struct");
        };
        let inner = fields[usize::try_from(*step).unwrap()].clone();

        name = format!("{name}.{}", inner.name());
        current = inner.data_type().clone();
    }
    name
}

fn form(assignment: &Assignment, names: &BTreeMap<ColumnId, String>) -> String {
    if let Expr::Literal(value) = &assignment.value
        && value.is_null()
        && !assignment.null_check
    {
        return "null".to_string();
    }
    let mut wrap = Vec::new();
    if assignment.null_check {
        wrap.push("check".to_string());
    }
    let mut inner = &assignment.value;
    if let Expr::Cast(cast) = inner
        && cast.kind == CastKind::Store
    {
        wrap.push(format!("cast({})", cast.data_type.simple_string()));
        inner = &cast.input;
    }
    format!("{}{}", wrap.join(" "), listed(inner, names))
}

fn assigned(scan: &Scan, all: &[Assignment], names: &BTreeMap<ColumnId, String>) -> Vec<String> {
    let mut grouped: Vec<(u32, Vec<&Assignment>)> = Vec::new();
    for assignment in all {
        match grouped
            .iter_mut()
            .find(|(field, _)| *field == assignment.field)
        {
            Some((_, list)) => list.push(assignment),
            None => grouped.push((assignment.field, vec![assignment])),
        }
    }
    let mut out = Vec::new();
    for (field, list) in grouped {
        let whole = scan.table.field(field).unwrap();
        let every = if let DataType::Struct(fields) = whole.data_type() {
            list.len() == fields.len() && list.iter().all(|a| a.path.len() == 1)
        } else {
            false
        };
        if every {
            let mut found = BTreeSet::new();
            for assignment in &list {
                refs(&assignment.value, names, &mut found);
            }
            let joined = found.into_iter().collect::<Vec<_>>().join(",");
            out.push(format!("{}=[{joined}]", whole.name()));
            continue;
        }
        for assignment in list {
            out.push(format!(
                "{}={}",
                field_name(scan, assignment),
                form(assignment, names)
            ));
        }
    }
    out
}

pub fn facts(statement: &Statement) -> String {
    let mut out = Vec::new();
    let (target, condition) = match statement {
        Statement::Delete(delete) => (&delete.target, Some(&delete.condition)),
        Statement::Update(update) => (&update.target, Some(&update.condition)),
        Statement::Merge(merge) => (&merge.target, None),
        Statement::Query(_) | Statement::Insert(_) => panic!("a row change was expected"),
    };
    let mut names: BTreeMap<ColumnId, String> = BTreeMap::new();
    if let Statement::Merge(merge) = statement {
        scanned(&merge.source, &mut names);
    }
    for column in &target.columns {
        names.insert(column.column.id, format!("t.{}", column.column.label));
    }
    if let Some(condition) = condition
        && !matches!(condition, Expr::Literal(value) if value.sql() == "true")
    {
        out.push(format!("where={}", listed(condition, &names)));
    }
    match statement {
        Statement::Update(update) => out.extend(assigned(target, &update.assignments, &names)),
        Statement::Merge(merge) => {
            out.push(format!("on={}", listed(&merge.on, &names)));
            for clause in &merge.clauses {
                let when = match clause.when {
                    MergeWhen::Matched => "matched",
                    MergeWhen::NotMatched => "not_matched",
                    MergeWhen::NotMatchedBySource => "by_source",
                };
                let (action, list) = match &clause.action {
                    MergeAction::Delete => ("delete", Vec::new()),
                    MergeAction::Update(all) => ("update", assigned(target, all, &names)),
                    MergeAction::Insert(all) => ("insert", assigned(target, all, &names)),
                };
                let mut fact = format!("{when}:{action}");
                if let Some(condition) = &clause.condition {
                    fact.push_str(" if=");
                    fact.push_str(&listed(condition, &names));
                }
                for item in list {
                    fact.push(' ');
                    fact.push_str(&item);
                }
                out.push(fact);
            }
        }
        Statement::Delete(_) | Statement::Query(_) | Statement::Insert(_) => {}
    }
    if out.is_empty() {
        return "-".to_string();
    }
    out.join("; ")
}

fn judged(ansi: bool) -> Vec<(Cell, Result<Statement, Error>)> {
    let world = rc_world();
    let lookup = every_function();
    cells()
        .into_iter()
        .map(|cell| {
            let bound = bind_rc(&world, &cell.text, ansi, &lookup);
            (cell, bound)
        })
        .collect()
}

#[test]
fn every_rc_cell_binds_refuses_or_falls_back_as_wanted() {
    let mut off = Vec::new();
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for (cell, bound) in judged(true) {
        let found = outcome(&bound);
        let kind = found
            .split([' ', ':'])
            .next()
            .unwrap_or_default()
            .to_string();
        *counts.entry(kind).or_default() += 1;
        if found != cell.wanted {
            off.push(format!(
                "{}\t{}\twanted {}\t{}",
                cell.id, found, cell.wanted, cell.text
            ));
        }
    }
    eprintln!("rc cells by outcome: {counts:?}");
    assert!(off.is_empty(), "{}", off.join("\n"));
}

#[test]
fn both_ansi_modes_give_the_wanted_outcome() {
    let off: Vec<String> = judged(false)
        .into_iter()
        .filter_map(|(cell, bound)| {
            let found = outcome(&bound);
            (found != cell.wanted).then(|| format!("{}: {found} with ANSI off", cell.id))
        })
        .collect();
    assert!(off.is_empty(), "{}", off.join("\n"));
}

#[test]
fn no_cell_binds_where_spark_refuses() {
    for ansi in [true, false] {
        for (cell, bound) in judged(ansi) {
            if cell.spark.starts_with("refuse ") {
                assert!(
                    bound.is_err(),
                    "{} binds where Spark {}",
                    cell.id,
                    cell.spark
                );
            }
        }
    }
}

#[test]
fn bound_cells_store_check_and_read_as_spark_plans_them() {
    let mut compared = 0;
    let mut off = Vec::new();
    for (cell, bound) in judged(true) {
        let Ok(statement) = bound else { continue };
        assert_eq!(cell.spark, "bound", "{}", cell.id);
        if cell.detail == "?" {
            continue;
        }
        compared += 1;
        let found = facts(&statement);
        if found != cell.detail {
            off.push(format!("{}: {found}\n   Spark: {}", cell.id, cell.detail));
        }
    }
    assert!(off.is_empty(), "{}", off.join("\n"));
    assert!(compared > 100, "{compared}");
}

#[test]
fn refusals_give_sparks_condition_and_every_listed_parameter() {
    let mut checked = 0;
    for (cell, bound) in judged(true) {
        let condition = match (cell.wanted.strip_prefix("error "), &bound) {
            (Some(condition), _) => condition.to_string(),
            (None, Err(error)) if !is_not_yet(error) => error.condition().name().to_string(),
            (None, _) => continue,
        };
        let error = bound.expect_err(&cell.id);
        assert_eq!(cell.spark, format!("refuse {condition}"), "{}", cell.id);
        assert_eq!(error.condition().name(), condition, "{}", cell.id);
        if cell.detail == "-" {
            continue;
        }
        for pair in cell.detail.split(" | ") {
            let (key, value) = pair.split_once('=').unwrap();
            let value = value.replace("\\n", "\n");
            assert_eq!(
                error.parameter(key),
                Some(value.as_str()),
                "{} {key}",
                cell.id
            );
            checked += 1;
        }
    }
    assert!(checked > 30, "{checked}");
}

#[test]
fn the_row_identifier_is_one_scan_column_no_expression_reads() {
    let mut bound_cells = 0;
    for (cell, bound) in judged(true) {
        let Ok(statement) = bound else { continue };
        bound_cells += 1;
        let targets = statement.targets();
        let [target] = targets.as_slice() else {
            panic!("{}: one target", cell.id);
        };
        let ids: Vec<ColumnId> = target.row_ids().map(|column| column.id).collect();
        assert_eq!(ids.len(), 1, "{}", cell.id);
        let last = target.columns.last().unwrap();
        assert!(matches!(last.source, ScanSource::RowId), "{}", cell.id);
        assert_eq!(last.column.label, "_row_id", "{}", cell.id);
        repark_plan_logical::walk(&statement, &mut |node| {
            if let repark_plan_logical::Node::Expr(Expr::Column(reference)) = node {
                assert!(!ids.contains(&reference.id), "{} reads the row id", cell.id);
            }
        });
    }
    assert!(bound_cells > 100, "{bound_cells}");
}

#[test]
fn store_casts_are_ansi_casts_with_ansi_off_too() {
    let mut casts = 0;
    for ansi in [true, false] {
        for (cell, bound) in judged(ansi) {
            let Ok(statement) = bound else { continue };
            repark_plan_logical::walk(&statement, &mut |node| {
                if let repark_plan_logical::Node::Expr(Expr::Cast(cast)) = node
                    && cast.kind == CastKind::Store
                {
                    casts += 1;
                    assert_eq!(cast.mode.ansi(), Some(true), "{}", cell.id);
                }
            });
            assert!(
                cell.group != "store" || cell.id.starts_with("rc.s"),
                "{}",
                cell.id
            );
        }
    }
    assert!(casts > 40, "{casts}");
}

#[derive(Default)]
struct Built(Mutex<Vec<String>>);

impl ChangeRules for Built {
    fn store(&self, from: &DataType, to: &DataType, mode: &Mode) -> Option<Mode> {
        SPARK_CHANGES.store(from, to, mode)
    }

    fn refuse(&self, refusal: &ChangeRefusal<'_>) -> Error {
        let (name, parameters) = refusal_parameters(refusal);
        let mut listed: Vec<String> = parameters
            .iter()
            .map(|(key, value)| format!("{key}={}", value.replace('\n', "\\n")))
            .collect();
        listed.sort();
        self.0
            .lock()
            .unwrap()
            .push(format!("refuse {name}\t{}", listed.join(" | ")));
        SPARK_CHANGES.refuse(refusal)
    }
}

#[derive(Default)]
struct Recording {
    built: Built,
}

static SPARK: Spark = Spark;

impl Dialect for Recording {
    fn joins(&self) -> &dyn JoinRules {
        SPARK.joins()
    }

    fn names(&self) -> &dyn NameRules {
        SPARK.names()
    }

    fn identifiers(&self) -> &dyn Identifiers {
        SPARK.identifiers()
    }

    fn output(&self) -> &dyn OutputNames {
        SPARK.output()
    }

    fn operators(&self) -> &dyn Operators {
        SPARK.operators()
    }

    fn relations(&self) -> &dyn RelationRules {
        SPARK.relations()
    }

    fn sorts(&self) -> &dyn SortRules {
        SPARK.sorts()
    }

    fn aggregates(&self) -> &dyn AggregateRules {
        SPARK.aggregates()
    }

    fn windows(&self) -> &dyn WindowRules {
        SPARK.windows()
    }

    fn subqueries(&self) -> &dyn SubqueryRules {
        SPARK.subqueries()
    }

    fn generators(&self) -> &dyn GeneratorRules {
        SPARK.generators()
    }

    fn changes(&self) -> &dyn ChangeRules {
        &self.built
    }

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, Unsupported> {
        SPARK.rules(settings)
    }
}

#[test]
fn fallen_back_store_refusals_build_sparks_column_and_types() {
    let unsafe_cast = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST";
    let fallen =
        format!("not yet: the error {unsafe_cast}, which the condition table does not hold");
    let world = rc_world();
    let lookup = every_function();
    let mut checked = 0;
    for cell in cells().into_iter().filter(|cell| cell.wanted == fallen) {
        let recording = Recording::default();
        for ansi in [true, false] {
            let bound = bind_with(&world, &cell.text, ansi, &lookup, &recording);
            assert_eq!(outcome(&bound), fallen, "{}", cell.id);
        }
        let built = recording.built.0.into_inner().unwrap();
        let spark = format!("{}\t{}", cell.spark, cell.detail);
        assert_eq!(built, vec![spark.clone(), spark], "{}", cell.id);
        checked += 1;
    }
    assert!(checked > 20, "{checked}");
}
