mod deep;
mod nanos;
mod relations;
mod types;

use repark_analyzer::{
    Between, Container, Dialect, FieldName, Identifiers, Inputs, Interpretation, KeyKind,
    NameRules, Naming, OnFailure, Operators, OutputNames, QualifierMatch, RelationRules, Replaced,
    Rules, Shape, SortRules, StarTarget, Step, Unsupported, ViewBodies, analyze, refers,
};
use repark_conf::{Settings, Snapshot};
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::{Condition, Error};
use repark_function_api::{Argument, FunctionId, Mode, Setting};
use repark_parser_spark::{ParseOptions, parse_statement};
use repark_plan_logical::{ColumnId, Expr, Plan, ProjectItem, Statement, validate};
use repark_plan_spec::{BinaryOp, LikeKind, UnaryOp};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Field, Schema};

pub(crate) struct Toy;
struct ToyNames;
struct ToyIdentifiers;
struct ToyOutput;
struct ToyOperators;

const TOY_ORDER: [Interpretation; 4] = [
    Interpretation::Bare,
    Interpretation::Qualified(1),
    Interpretation::Qualified(2),
    Interpretation::Qualified(3),
];

impl NameRules for ToyNames {
    fn order(&self) -> &[Interpretation] {
        &TOY_ORDER
    }

    fn qualifier_match(&self) -> QualifierMatch {
        QualifierMatch::Suffix
    }

    fn qualifiers(&self, naming: Naming<'_>) -> Vec<Vec<String>> {
        let mut all = Vec::new();
        if let Some(alias) = naming.alias {
            all.push(vec![alias.to_string()]);
        }
        all.push(naming.name.to_vec());
        all
    }

    fn on_failure(&self) -> OnFailure {
        OnFailure::Refuse
    }

    fn step(&self, container: Container, key: KeyKind) -> Step {
        match (container, key) {
            (Container::Struct, KeyKind::Name | KeyKind::Text) => Step::Field,
            (Container::Struct, KeyKind::Value) => Step::RefuseKey,
            (
                Container::ArrayOfStruct | Container::Array,
                KeyKind::Name | KeyKind::Text | KeyKind::Value,
            ) => Step::Item,
            (Container::Map, KeyKind::Name | KeyKind::Text | KeyKind::Value) => Step::MapValue,
            (Container::Other, KeyKind::Name | KeyKind::Text | KeyKind::Value) => Step::RefuseBase,
        }
    }

    fn star(&self) -> &[StarTarget] {
        &[StarTarget::Relation, StarTarget::Column]
    }

    fn literal_functions(&self) -> &[&'static str] {
        &[]
    }

    fn lateral_aliases(&self) -> bool {
        false
    }
}

impl Identifiers for ToyIdentifiers {
    fn same(&self, written: &str, declared: &str, case_sensitive: bool) -> bool {
        if case_sensitive {
            written == declared
        } else {
            written.to_lowercase() == declared.to_lowercase()
        }
    }
}

impl OutputNames for ToyOutput {
    fn spoken(&self, _: &str, _: usize) -> Option<String> {
        None
    }

    fn field(&self, _: &repark_plan_spec::Expr, place: usize, _: bool) -> FieldName {
        FieldName::Placed(place.to_string())
    }

    fn name(&self, shape: &Shape) -> Option<String> {
        match shape {
            Shape::Alias(name) | Shape::Column(name) | Shape::Expanded(name) => Some(name.clone()),
            Shape::Path(parts) | Shape::Outer(parts) => parts.last().cloned(),
            Shape::Field { .. }
            | Shape::Element { .. }
            | Shape::Literal(_)
            | Shape::Call { .. }
            | Shape::Filtered { .. }
            | Shape::WithinGroup { .. }
            | Shape::Cast { .. }
            | Shape::Case { .. }
            | Shape::Collate { .. }
            | Shape::Subquery(_)
            | Shape::Lambda { .. }
            | Shape::Variable => None,
        }
    }

    fn sql(&self, shape: &Shape) -> Option<String> {
        self.name(shape)
    }
}

impl Operators for ToyOperators {
    fn unary(&self, op: &UnaryOp) -> Option<&'static str> {
        match op {
            UnaryOp::Not => Some("not"),
            UnaryOp::Negate
            | UnaryOp::Plus
            | UnaryOp::BitwiseNot
            | UnaryOp::IsNull
            | UnaryOp::IsNotNull
            | UnaryOp::IsTrue
            | UnaryOp::IsNotTrue
            | UnaryOp::IsFalse
            | UnaryOp::IsNotFalse
            | UnaryOp::IsUnknown
            | UnaryOp::IsNotUnknown => None,
        }
    }

    fn binary(&self, _op: &BinaryOp) -> Option<&'static str> {
        None
    }

    fn in_list(&self) -> Option<&'static str> {
        Some("in")
    }

    fn like(&self, _kind: &LikeKind) -> Option<&'static str> {
        None
    }

    fn between(&self) -> Option<Between> {
        None
    }

    fn replaced(
        &self,
        _function: &FunctionId,
        _arguments: &[Argument],
        _mode: &Mode,
    ) -> Option<Replaced> {
        None
    }

    fn case_nullable(
        &self,
        _conditions: &[Option<bool>],
        values: &[bool],
        otherwise: Option<bool>,
    ) -> bool {
        otherwise.is_none_or(|found| found) || values.iter().any(|found| *found)
    }
}

struct ToyGenerators;

struct ToyChanges;

impl repark_analyzer::ChangeRules for ToyChanges {
    fn store(
        &self,
        _from: &repark_types::DataType,
        _to: &repark_types::DataType,
        _mode: &Mode,
    ) -> Option<Mode> {
        None
    }

    fn refuse(&self, _refusal: &repark_analyzer::ChangeRefusal<'_>) -> Error {
        Error::internal("the toy dialect changes no row")
    }
}

impl repark_analyzer::GeneratorRules for ToyGenerators {
    fn table_function(&self, _name: &str) -> Option<repark_analyzer::TableFunction> {
        None
    }

    fn range_column(&self) -> &'static str {
        "id"
    }

    fn refuse(&self, _refusal: &repark_analyzer::GeneratorRefusal<'_>) -> Error {
        Error::internal("the toy dialect has no generator")
    }
}

struct ToySubqueries;

impl repark_analyzer::SubqueryRules for ToySubqueries {
    fn allowed(
        &self,
        _form: repark_analyzer::SubqueryForm,
        _place: repark_analyzer::SubqueryPlace,
    ) -> bool {
        true
    }

    fn correlated(
        &self,
        _form: repark_analyzer::SubqueryForm,
        _place: repark_analyzer::SubqueryPlace,
    ) -> bool {
        true
    }

    fn refuse(&self, _refusal: &repark_analyzer::SubqueryRefusal<'_>) -> repark_error::Error {
        repark_error::Error::internal("the toy refuses no subquery")
    }
}

impl Dialect for Toy {
    fn joins(&self) -> &dyn repark_analyzer::JoinRules {
        &relations::ToyJoins
    }

    fn names(&self) -> &dyn NameRules {
        &ToyNames
    }

    fn identifiers(&self) -> &dyn Identifiers {
        &ToyIdentifiers
    }

    fn output(&self) -> &dyn OutputNames {
        &ToyOutput
    }

    fn operators(&self) -> &dyn Operators {
        &ToyOperators
    }

    fn relations(&self) -> &dyn RelationRules {
        &relations::ToyRelations
    }

    fn sorts(&self) -> &dyn SortRules {
        &relations::ToySorts
    }

    fn aggregates(&self) -> &dyn repark_analyzer::AggregateRules {
        &relations::ToyAggregates
    }

    fn windows(&self) -> &dyn repark_analyzer::WindowRules {
        &relations::ToyWindows
    }

    fn subqueries(&self) -> &dyn repark_analyzer::SubqueryRules {
        &ToySubqueries
    }

    fn generators(&self) -> &dyn repark_analyzer::GeneratorRules {
        &ToyGenerators
    }

    fn changes(&self) -> &dyn repark_analyzer::ChangeRules {
        &ToyChanges
    }

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, Unsupported> {
        let ansi = settings.get(&repark_conf::keys::ANSI_ENABLED);
        let mode = Mode::new(vec![Setting::Ansi(ansi)])
            .map_err(|_| Unsupported::Expression("a toy mode"))?;
        Ok(Rules {
            mode,
            coercion: Box::new(types::ToyCoercion),
            types: Box::new(types::ToyTypes),
        })
    }
}

fn catalog() -> MemoryCatalog {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let int = || DataType::Integer;
    let schema = Schema::new(vec![
        Field::new("k", int(), true),
        Field::new(
            "t",
            DataType::Struct(vec![
                Field::new("k", int(), true),
                Field::new("x", int(), true),
            ]),
            true,
        ),
        Field::new("b", DataType::Boolean, true),
    ]);
    let table = TableDescription::new(RelationName::named("ice", &["ns"], "t"), "uuid-t", schema);
    catalog.table(table, 0).unwrap();
    catalog
}

fn settings() -> Snapshot {
    let mut settings = Settings::new();
    settings.set("spark.sql.caseSensitive", "false").unwrap();
    settings.snapshot()
}

pub(crate) fn bind_with(
    dialect: &(dyn Dialect + Sync),
    functions: &MemoryFunctions,
    text: &str,
) -> Result<Statement, Error> {
    let statement = parse_statement(text, &ParseOptions::default())?;
    bind_parsed(dialect, functions, &statement, text)
}

fn bind_parsed(
    dialect: &(dyn Dialect + Sync),
    functions: &MemoryFunctions,
    statement: &repark_plan_spec::Statement,
    text: &str,
) -> Result<Statement, Error> {
    let catalog = catalog();
    let views = ViewBodies::new();
    let settings = settings();
    let inputs = Inputs {
        relations: &catalog,
        context: &Context::spark(&["ice"]),
        views: &views,
        functions,
        dialect,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(statement, &inputs)?;
    validate(&bound)?;
    Ok(bound)
}

fn scan_and_item(statement: &Statement) -> (Vec<ColumnId>, String) {
    let Statement::Query(query) = statement else {
        panic!("a query");
    };
    let Plan::Project(project) = &query.input else {
        panic!("a projection");
    };
    let Plan::Scan(scan) = project.input.as_ref() else {
        panic!("a scan");
    };
    let ids: Vec<ColumnId> = scan.columns.iter().map(|read| read.column.id).collect();
    let item = match &project.items[0] {
        ProjectItem::Keep(reference) => describe(
            &Expr::Column(repark_plan_logical::Reference {
                id: reference.id,
                data_type: reference.data_type.clone(),
                nullable: reference.nullable,
            }),
            &ids,
        ),
        ProjectItem::Define(definition) => describe(&definition.value, &ids),
    };
    (ids, item)
}

fn describe(expr: &Expr, ids: &[ColumnId]) -> String {
    match expr {
        Expr::Column(reference) => {
            let at = ids.iter().position(|id| *id == reference.id).unwrap();
            format!("column {at}")
        }
        Expr::Field(access) => format!("{} field {}", describe(&access.input, ids), access.ordinal),
        Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Literal(_)
        | Expr::Call(_)
        | Expr::Cast(_)
        | Expr::Case(_)
        | Expr::Element(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => "other".to_string(),
    }
}

fn toy(text: &str) -> Result<String, Error> {
    let functions = MemoryFunctions::new(Vec::new()).unwrap();
    bind_with(&Toy, &functions, text).map(|statement| scan_and_item(&statement).1)
}

#[test]
fn a_made_up_dialect_gets_its_own_answers_with_no_change_to_the_analyzer() {
    let grid: [(&str, Result<&str, Condition>); 6] = [
        ("SELECT t.k FROM ice.ns.t", Ok("column 1 field 0")),
        ("SELECT ice.ns.t.k FROM ice.ns.t AS q", Ok("column 0")),
        ("SELECT t.k FROM ice.ns.t AS q", Ok("column 1 field 0")),
        ("SELECT q.k FROM ice.ns.t AS q", Ok("column 0")),
        ("SELECT ns.t.k FROM ice.ns.t", Ok("column 0")),
        (
            "SELECT nope FROM ice.ns.t AS q",
            Err(Condition::UnresolvedColumnWithSuggestion),
        ),
    ];
    for (text, expected) in grid {
        let found = toy(text);
        match (&found, expected) {
            (Ok(item), Ok(wanted)) => assert_eq!(item, wanted, "{text}"),
            (Err(error), Err(condition)) => assert_eq!(error.condition(), condition, "{text}"),
            (Ok(_) | Err(_), Ok(_) | Err(_)) => panic!("{text}: {found:?} against {expected:?}"),
        }
    }
}

#[test]
fn the_pre_pass_lists_tables_and_functions_in_the_order_written() {
    let text = "SELECT upper(s), lower(k) FROM ice.ns.t WHERE abs(k) > 1";
    let statement = parse_statement(text, &ParseOptions::default()).unwrap();
    let found = refers(&statement);
    let relations: Vec<Vec<String>> = found.relations.iter().map(|w| w.parts.clone()).collect();
    let functions: Vec<String> = found.functions.iter().map(|w| w.parts.join(".")).collect();
    assert_eq!(
        relations,
        vec![vec!["ice".to_string(), "ns".to_string(), "t".to_string()]]
    );
    assert_eq!(functions, vec!["abs", "upper", "lower"]);
    assert!(
        found
            .relations
            .iter()
            .all(|w| w.origin.span().is_some() && !w.travel)
    );
}

#[test]
fn a_statement_outside_the_reach_names_its_first_construct() {
    let cases = [
        (
            "SELECT k FROM ice.ns.t SORT BY k",
            "SORT BY, DISTRIBUTE BY or CLUSTER BY",
            "A3",
        ),
        (
            "SELECT k FROM ice.ns.t GROUP BY ROLLUP(k) ORDER BY zz",
            "GROUPING SETS, ROLLUP or CUBE with a name in HAVING or ORDER BY that no select item holds",
            "A3",
        ),
        (
            "SELECT a.k FROM ice.ns.t a WHERE EXISTS (SELECT y.k FROM ice.ns.t y GROUP BY y.k, a.k)",
            "a scalar, EXISTS or IN subquery with an outer reference in its GROUP BY",
            "A4",
        ),
        (
            "SELECT a.k FROM ice.ns.t a JOIN LATERAL (SELECT coalesce(a.*)) b",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "SELECT * FROM ice.ns.t z JOIN ice.ns.t w ON z.nosuch = 1 \
             CROSS JOIN (SELECT * FROM ice.ns.t x, LATERAL (SELECT coalesce(x.*))) q",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "SELECT * FROM ice.ns.nosuch z CROSS JOIN (SELECT * FROM ice.ns.t x, LATERAL (SELECT coalesce(x.*))) q",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "SELECT * FROM ice.ns.t z JOIN ice.ns.t w ON rand() > 0 \
             CROSS JOIN (SELECT * FROM ice.ns.t x, LATERAL (SELECT coalesce(x.*))) q",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "SELECT * FROM ice.ns.t z JOIN ice.ns.t w ON z.nosuch = 1 \
             CROSS JOIN (SELECT * FROM ice.ns.t x JOIN LATERAL (SELECT coalesce(x.*)) s) q",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "SELECT * FROM ice.ns.t z JOIN ice.ns.t w ON z.nosuch = 1 \
             CROSS JOIN (SELECT * FROM ice.ns.t x LEFT JOIN LATERAL (SELECT coalesce(x.*)) s(c) ON TRUE) q",
            "a LATERAL subquery with an outer star in its select list",
            "A4",
        ),
        (
            "WITH RECURSIVE c AS (SELECT 1) SELECT * FROM c",
            "a recursive common table expression",
            "A3",
        ),
    ];
    for (text, construct, unit) in cases {
        let error = toy(text).unwrap_err();
        assert_eq!(
            error.condition(),
            Condition::ReparkNotSupportedYet,
            "{text}"
        );
        assert_eq!(error.parameter("construct"), Some(construct), "{text}");
        assert_eq!(error.parameter("unit"), Some(unit), "{text}");
        assert!(error.context().is_some(), "{text}");
    }
}

#[test]
fn a_nanosecond_cast_reaches_the_dialect_and_stays_unbound_as_not_yet() {
    for text in [
        "SELECT CAST(NULL AS timestamp_ns) AS v",
        "SELECT CAST(k AS timestamptz_ns) AS v FROM ice.ns.t",
        "SELECT CAST(k AS timestamp_ns) + 1 AS v FROM ice.ns.t",
    ] {
        let error = toy(text).expect_err(text);
        assert_eq!(
            error.condition(),
            Condition::ReparkNotSupportedYet,
            "{text}"
        );
        assert!(
            !error.message().contains("extension type"),
            "{text}: {}",
            error.message()
        );
    }
    let error =
        toy("SELECT CAST(k AS array<timestamp_ns>) AS v FROM ice.ns.t").expect_err("nested");
    assert!(
        error.message().contains("a cast to an extension type"),
        "{}",
        error.message()
    );
}
