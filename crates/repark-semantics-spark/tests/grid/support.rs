use std::path::PathBuf;

use repark_analyzer::{Inputs, ViewBodies, analyze, refers, refers_in};
use repark_conf::{Settings, Snapshot};
use repark_connector_api::{
    Context, Descriptions, Reference, Relation, RelationLookup, RelationName, TableDescription,
    ViewDescription, ViewKind,
};
use repark_error::{Condition, Error};
use repark_function_api::{
    Arguments, CommonKind, DataRule, Declaration, Determinism, Expect, Facet, Failure, FunctionId,
    Kind, ListStyle, Nullable, Properties, ResultType, Signature, TypeRule,
};
use repark_parser_spark::{ParseOptions, parse_statement};
use repark_plan_logical::{ColumnId, Expr, Plan, ScanSource, Statement, validate};
use repark_semantics_spark::{Spark, declarations};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_testkit::stored::AnswerSet;
use repark_types::{DataType, Field, Schema};

pub const GRID_TABLE: &str = "CREATE TABLE ice.ns.t (";
pub const VIEW: &str = "CREATE TEMPORARY VIEW t AS SELECT * FROM ice.ns.t";
pub const USE_NS: &str = "USE ice.ns";

pub fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

pub fn answers() -> AnswerSet {
    AnswerSet::load(
        &fixture("binding.requests.txt"),
        &fixture("binding.answers.txt"),
    )
    .unwrap()
}

pub fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

fn structure(fields: Vec<Field>) -> DataType {
    DataType::Struct(fields)
}

pub fn grid_schema() -> Schema {
    let int = || DataType::Integer;
    Schema::new(vec![
        field("k", int()),
        field("t", structure(vec![field("k", int()), field("x", int())])),
        field("a", structure(vec![field("k", int())])),
        field(
            "ns",
            structure(vec![field("t", structure(vec![field("k", int())]))]),
        ),
        field(
            "ice",
            structure(vec![field(
                "ns",
                structure(vec![field("t", structure(vec![field("k", int())]))]),
            )]),
        ),
        field(
            "st",
            structure(vec![
                field("x", int()),
                field("y", structure(vec![field("z", int())])),
            ]),
        ),
        field("m", DataType::map(DataType::string(), int(), true)),
        field("arr", DataType::array(int(), true)),
        field("s", DataType::string()),
        field("b", DataType::Boolean),
    ])
}

pub fn dml_schema() -> Schema {
    Schema::new(vec![
        field("id", DataType::Integer),
        field("k", DataType::Integer),
        field("v", DataType::Integer),
        field("s", DataType::string()),
        field("b", DataType::Boolean),
    ])
}

pub struct World {
    pub catalog: MemoryCatalog,
    pub context: Context,
}

pub fn table_name(statement: &str) -> Option<&str> {
    let rest = statement.strip_prefix("CREATE TABLE ice.ns.")?;
    rest.split_whitespace().next()
}

pub fn world(setup: &[String]) -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let mut context = Context::spark(&["ice"]);
    for statement in setup {
        if let Some(name) = table_name(statement) {
            let schema = if name == "t" {
                grid_schema()
            } else {
                dml_schema()
            };
            let mut table = TableDescription::new(
                RelationName::named("ice", &["ns"], name),
                &format!("uuid-{name}"),
                schema,
            );
            table.metadata = Schema::new(iceberg_metadata());
            catalog.table(table, 0).unwrap();
        } else if statement == VIEW {
            let view = ViewDescription::new(
                RelationName::session(&[], "t"),
                ViewKind::Temporary,
                "SELECT * FROM ice.ns.t",
                ("spark_catalog", &["default"]),
                grid_schema(),
            );
            catalog.temporary(Relation::View(view)).unwrap();
        } else if statement == USE_NS {
            context = context.using("ice", &["ns"]);
        }
    }
    World { catalog, context }
}

fn function(name: &str, rule: TypeRule, arity: usize, reads: Vec<Facet>) -> Declaration {
    let names: Vec<String> = (0..arity).map(|at| format!("a{at}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Declaration::new(
        FunctionId::builtin(name).unwrap(),
        &[],
        Kind::Scalar,
        vec![Signature::of(&names)],
        rule,
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: true,
            foldable: true,
            named_arguments: false,
            reads,
        },
    )
    .unwrap()
}

pub fn functions() -> MemoryFunctions {
    let comparison = TypeRule::Data(DataRule {
        arguments: Arguments::Common {
            kind: CommonKind::Wider,
            style: ListStyle::Or,
        },
        result: ResultType::Fixed(DataType::Boolean),
        nullable: Nullable::Arguments,
    });
    let arithmetic = TypeRule::Data(DataRule {
        arguments: Arguments::Common {
            kind: CommonKind::Arithmetic,
            style: ListStyle::Or,
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    });
    let test = TypeRule::Data(DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Any],
            repeated: None,
            site: None,
        },
        result: ResultType::Fixed(DataType::Boolean),
        nullable: Nullable::Never,
    });
    MemoryFunctions::new(vec![
        function(">", comparison, 2, Vec::new()),
        function("+", arithmetic, 2, vec![Facet::Ansi]),
        function("isnotnull", test, 1, Vec::new()),
    ])
    .unwrap()
}

pub fn families() -> Vec<Declaration> {
    [
        repark_fn_numeric::declarations(),
        repark_fn_string::declarations(),
        repark_fn_datetime::declarations(),
        repark_fn_nested::declarations(),
        repark_fn_semi::declarations(),
        repark_fn_cast::declarations(),
        repark_fn_aggregate::declarations(),
    ]
    .into_iter()
    .flat_map(Result::unwrap)
    .collect()
}

pub fn every_function() -> MemoryFunctions {
    let mut declared = declarations().unwrap();
    declared.extend(families());
    MemoryFunctions::new(declared).unwrap()
}

pub fn snapshot(case_sensitive: bool) -> Snapshot {
    let mut settings = Settings::new();
    settings
        .set(
            "spark.sql.caseSensitive",
            if case_sensitive { "true" } else { "false" },
        )
        .unwrap();
    settings.set("spark.sql.ansi.enabled", "true").unwrap();
    settings.snapshot()
}

pub fn parse(text: &str) -> Result<repark_plan_spec::Statement, Error> {
    parse_statement(text, &ParseOptions::default())
}

fn load(
    catalog: &MemoryCatalog,
    descriptions: &mut Descriptions,
    context: &Context,
    references: &[Reference],
) {
    for request in descriptions.requests(context, references).unwrap() {
        let answer = catalog.describe(&request);
        descriptions.add(request, answer);
    }
}

fn references(found: &repark_analyzer::Refers) -> Vec<Reference> {
    found
        .relations
        .iter()
        .map(|written| Reference {
            parts: written.parts.clone(),
            travel: None,
        })
        .collect()
}

pub struct Loaded {
    pub descriptions: Descriptions,
    pub views: ViewBodies,
}

pub fn loaded(world: &World, context: &Context, statement: &repark_plan_spec::Statement) -> Loaded {
    let mut descriptions = Descriptions::new(world.catalog.temporaries().to_vec()).unwrap();
    let mut views = ViewBodies::new();
    let mut round: Vec<(Context, Vec<Reference>)> =
        vec![(context.clone(), references(&refers(statement)))];
    while let Some((context, wanted)) = round.pop() {
        load(&world.catalog, &mut descriptions, &context, &wanted);
        for reference in &wanted {
            if let Ok(Relation::View(view)) = descriptions.resolve(&context, reference)
                && views.body(&view.name).is_none()
            {
                let parsed = parse(&view.text).unwrap();
                let repark_plan_spec::StatementKind::Query { query } = parsed.kind else {
                    panic!("a view body that is no query");
                };
                let inside = context.inside(&view);
                round.push((inside, references(&refers_in(&query))));
                views.add(view.name.clone(), *query);
            }
        }
    }
    Loaded {
        descriptions,
        views,
    }
}

pub fn bind(
    world: &World,
    text: &str,
    case_sensitive: bool,
    lookup: &MemoryFunctions,
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(case_sensitive);
    let loaded = loaded(world, &context, &statement);
    let settings = snapshot(case_sensitive);
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

pub fn is_not_yet(error: &Error) -> bool {
    error.condition() == Condition::ReparkNotSupportedYet
}

const SPARK_METADATA: [&str; 7] = [
    "_spec_id",
    "_partition",
    "_file",
    "_pos",
    "_deleted",
    "_row_id",
    "_last_updated_sequence_number",
];

fn relation_ids(plan: &Plan) -> Vec<ColumnId> {
    let mut current = plan;
    while let Plan::Filter(filter) = current {
        current = &filter.input;
    }
    let Plan::Scan(scan) = current else {
        return current.shows().iter().map(|shown| shown.id).collect();
    };
    let (hidden, data): (Vec<_>, Vec<_>) = scan
        .columns
        .iter()
        .partition(|read| matches!(read.source, ScanSource::Metadata(_)));
    let mut ids: Vec<ColumnId> = data.iter().map(|read| read.column.id).collect();
    let width = ids.len();
    for read in hidden {
        let place = SPARK_METADATA
            .iter()
            .position(|name| *name == read.column.label)
            .map_or(ids.len(), |at| width + at);
        if ids.len() <= place {
            ids.resize(place + 1, ColumnId::new(u64::MAX));
        }
        if let Some(slot) = ids.get_mut(place) {
            *slot = read.column.id;
        }
    }
    ids
}

const SPARK_CLASSES: &[(&str, &str)] = &[
    ("isnotnull", "IsNotNull"),
    (">", "GreaterThan"),
    ("+", "Add"),
];

pub fn render(expr: &Expr, columns: &[ColumnId]) -> String {
    match expr {
        Expr::Column(reference) => match columns.iter().position(|id| *id == reference.id) {
            Some(at) => format!("(col {at})"),
            None => format!("(attribute {})", reference.id),
        },
        Expr::Field(access) => format!(
            "(field {} {})",
            render(&access.input, columns),
            access.ordinal
        ),
        Expr::Element(access) => {
            let kind = if matches!(access.input.data_type(), DataType::Map { .. }) {
                "value"
            } else {
                "item"
            };
            format!(
                "({kind} {} {})",
                render(&access.input, columns),
                render(&access.key, columns)
            )
        }
        Expr::Literal(value) => format!("(lit {})", value.sql()),
        Expr::Call(call) => {
            let id = call.signature.id().to_string();
            let name = id.trim_start_matches("builtin.").trim_matches('`');
            let class = SPARK_CLASSES
                .iter()
                .find(|(function, _)| *function == name)
                .map_or(name, |(_, class)| class);
            let mut parts = vec![class.to_string()];
            parts.extend(
                call.arguments
                    .iter()
                    .map(|argument| render(argument, columns)),
            );
            format!("({})", parts.join(" "))
        }
        Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Cast(_)
        | Expr::Case(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => "(unexpected)".to_string(),
    }
}

pub struct Rendered {
    pub names: Vec<String>,
    pub types: Vec<(DataType, bool)>,
    pub bound: Vec<String>,
    pub filters: Vec<String>,
}

pub fn rendered(statement: &Statement) -> Rendered {
    let Statement::Query(query) = statement else {
        panic!("a query was expected");
    };
    let Plan::Project(project) = &query.input else {
        panic!("a projection was expected");
    };
    let columns = relation_ids(&project.input);
    let bound = project
        .items
        .iter()
        .map(|item| match item {
            repark_plan_logical::ProjectItem::Keep(reference) => render(
                &Expr::Column(repark_plan_logical::Reference {
                    id: reference.id,
                    data_type: reference.data_type.clone(),
                    nullable: reference.nullable,
                }),
                &columns,
            ),
            repark_plan_logical::ProjectItem::Define(definition) => {
                render(&definition.value, &columns)
            }
        })
        .collect();
    let mut filters = Vec::new();
    let mut current: &Plan = &project.input;
    while let Plan::Filter(filter) = current {
        filters.push(render(&filter.condition, &columns));
        current = &filter.input;
    }
    let shown = statement.output();
    Rendered {
        names: query
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
        types: shown
            .iter()
            .map(|column| (column.column.data_type.clone(), column.column.nullable))
            .collect(),
        bound,
        filters,
    }
}
