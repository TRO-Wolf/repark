use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use repark_analyzer::{Inputs, analyze};
use repark_conf::{Settings, Snapshot};
use repark_connector_api::{Context, Relation, RelationName, TableDescription};
use repark_error::{Condition, Error};
use repark_function_api::{FunctionLookup, Kind};
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::{SPARK_NAMES, SPARK_RELATIONS, Spark};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::{DataType, Field, Schema};

use crate::support::{
    GRID_TABLE, World, bind, every_function, families, fixture, loaded, parse, world,
};

pub const SETS: &[&str] = &["a3.", "f2.", "f3."];
const PAIR: &str = "CREATE TEMPORARY VIEW p AS SELECT ";
const NAMESPACE: &str = "CREATE NAMESPACE ice.ns";
const DERIVED_VIEWS: [&str; 2] = [
    "CREATE TEMPORARY VIEW r AS SELECT a, b AS c FROM p",
    "CREATE TEMPORARY VIEW s AS SELECT b AS c, a AS d FROM q",
];
const HEADER: &str = "cell\tshape\tkind\tfield\tengine\tspark";
const REWRITE: &str = "REPARK_REWRITE_DIFFERENCES";
const PASSED: [&str; 3] = [
    "spark.sql.orderByOrdinal",
    "spark.sql.groupByOrdinal",
    "spark.sql.groupByAliases",
];
const PLACEMENT: &str =
    include_str!("../../../repark-testkit/tests/fixtures/families/placement.tsv");

pub struct Engine {
    functions: MemoryFunctions,
    fields: BTreeMap<String, (DataType, bool)>,
}

#[derive(Default)]
pub struct Judged {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
}

pub fn composed() -> AnswerSet {
    AnswerSet::load(
        &fixture("composed.requests.txt"),
        &fixture("composed.answers.txt"),
    )
    .unwrap()
}

fn pair(view: &str) -> Option<(&str, &str)> {
    let body = view.strip_prefix(PAIR)?.strip_suffix(" AS b")?;
    body.split_once(" AS a, ")
}

pub fn shape_of(id: &str) -> String {
    let local = id.split_once('.').map_or(id, |(_, rest)| rest);
    if let Some(drawn) = local.split_once('.').map(|(_, rest)| rest) {
        return drawn
            .trim_end_matches(|c: char| c.is_ascii_digit())
            .to_string();
    }
    match local.chars().next() {
        Some('w') => "world".to_string(),
        Some('k') => "corpus".to_string(),
        Some(_) | None => "?".to_string(),
    }
}

impl Engine {
    pub fn new(world_cells: &[&Answer]) -> Engine {
        let mut fields = BTreeMap::new();
        for answer in world_cells {
            if answer.request().question() != "SELECT * FROM p" {
                continue;
            }
            let Some((left, right)) = answer.request().setup().first().and_then(|v| pair(v)) else {
                continue;
            };
            let columns = answer.columns().unwrap();
            for (value, column) in [left, right].iter().zip(columns) {
                fields.insert(
                    (*value).to_string(),
                    (column.data_type().clone(), column.nullable()),
                );
            }
        }
        Engine {
            functions: every_function(),
            fields,
        }
    }

    fn table(
        &self,
        name: &str,
        values: [&str; 2],
        names: [&str; 2],
        nullable: bool,
    ) -> Option<Relation> {
        let mut columns = Vec::new();
        for (value, column) in values.iter().zip(names) {
            let (data_type, held) = self.fields.get(*value)?;
            columns.push(Field::new(column, data_type.clone(), *held || nullable));
        }
        Some(Relation::Table(TableDescription::new(
            RelationName::session(&[], name),
            &format!("uuid-{name}"),
            Schema::new(columns),
        )))
    }

    fn world(&self, setup: &[String]) -> Result<World, String> {
        let mut built = if setup.iter().any(|statement| statement == NAMESPACE) {
            world(setup)
        } else {
            let mut catalog = MemoryCatalog::new();
            catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
            World {
                catalog,
                context: Context::spark(&[]),
            }
        };
        let mut last = None;
        for statement in setup {
            let tables: &[(&str, [usize; 2], [&str; 2], bool)] = if pair(statement).is_some() {
                &[
                    ("p", [0, 1], ["a", "b"], false),
                    ("q", [0, 1], ["a", "b"], true),
                ]
            } else if statement == DERIVED_VIEWS[0] {
                &[("r", [0, 1], ["a", "c"], false)]
            } else if statement == DERIVED_VIEWS[1] {
                &[("s", [1, 0], ["c", "d"], true)]
            } else {
                &[]
            };
            if let Some(found) = pair(statement) {
                last = Some([found.0, found.1]);
            }
            for (name, [first, second], names, nullable) in tables {
                let values = last.ok_or_else(|| format!("no pair before {statement}"))?;
                let table = self
                    .table(name, [values[*first], values[*second]], *names, *nullable)
                    .ok_or_else(|| format!("no recorded column for {statement}"))?;
                built.catalog.temporary(table).map_err(|e| e.message())?;
            }
        }
        Ok(built)
    }

    pub fn bind(&self, answer: &Answer) -> Result<Result<Statement, Error>, String> {
        self.bind_text(answer, answer.request().question())
    }

    pub fn bind_text(
        &self,
        answer: &Answer,
        text: &str,
    ) -> Result<Result<Statement, Error>, String> {
        let request = answer.request();
        let world = self.world(request.setup())?;
        let provenance = answer.provenance();
        let case_sensitive = provenance.setting("spark.sql.caseSensitive") == Some("true");
        let ansi = provenance.setting("spark.sql.ansi.enabled") != Some("false");
        let passed: Vec<(&str, &str)> = PASSED
            .iter()
            .filter_map(|key| provenance.setting(key).map(|value| (*key, value)))
            .collect();
        let bound = catch_unwind(AssertUnwindSafe(|| {
            bind_in(
                &world,
                text,
                (case_sensitive, ansi, &passed),
                &self.functions,
            )
        }))
        .map_err(|_| "panic".to_string())?;
        match bound {
            Err(error) if error.condition() == Condition::InternalError => {
                Err(format!("internal error: {}", error.message()))
            }
            Err(error) if error.message().starts_with("invalid plan") => Err(error.message()),
            other => Ok(other),
        }
    }
}

fn snapshot(case_sensitive: bool, ansi: bool, passed: &[(&str, &str)]) -> Snapshot {
    let mut settings = Settings::new();
    let word = |on: bool| if on { "true" } else { "false" };
    settings
        .set("spark.sql.caseSensitive", word(case_sensitive))
        .unwrap();
    settings.set("spark.sql.ansi.enabled", word(ansi)).unwrap();
    for (key, value) in passed {
        settings.set(key, value).unwrap();
    }
    settings.snapshot()
}

fn bind_in(
    world: &World,
    text: &str,
    (case_sensitive, ansi, passed): (bool, bool, &[(&str, &str)]),
    functions: &MemoryFunctions,
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(case_sensitive);
    let loaded = loaded(world, &context, &statement);
    let settings = snapshot(case_sensitive, ansi, passed);
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound)
        .map_err(|error| Error::internal(format!("invalid plan: {}", error.message())))?;
    Ok(bound)
}

pub fn engine_refusal(error: &Error) -> String {
    if error.condition() == Condition::ReparkNotSupportedYet {
        let construct = error.parameter("construct").unwrap_or("?");
        return format!(
            "not yet: {}",
            construct.split(", which").next().unwrap_or(construct)
        );
    }
    error.condition().name().to_string()
}

const PARAMETERS_COMPARED: [Condition; 50] = [
    Condition::AssignmentArityMismatch,
    Condition::InvalidInlineTableNumColumnsMismatch,
    Condition::InvalidInlineTableCannotEvaluateExpressionInInlineTable,
    Condition::InvalidInlineTableIncompatibleTypesInInlineTable,
    Condition::InvalidLimitLikeExpressionIsUnfoldable,
    Condition::InvalidLimitLikeExpressionDataType,
    Condition::InvalidLimitLikeExpressionIsNull,
    Condition::InvalidLimitLikeExpressionIsNegative,
    Condition::SumOfLimitAndOffsetExceedsMaxInt,
    Condition::NumColumnsMismatch,
    Condition::IncompatibleColumnType,
    Condition::UnsupportedFeatureSetOperationOnMapType,
    Condition::UnsupportedFeatureSetOperationOnVariantType,
    Condition::MissingAggregation,
    Condition::MissingGroupBy,
    Condition::GroupByPosAggregate,
    Condition::StarGroupByPos,
    Condition::NestedAggregateFunction,
    Condition::GroupByPosOutOfRange,
    Condition::GroupByAggregate,
    Condition::InvalidWhereCondition,
    Condition::UnsupportedExprForOperator,
    Condition::AggregateFunctionWithNondeterministicExpression,
    Condition::OrderByPosOutOfRange,
    Condition::JoinConditionIsNotBooleanType,
    Condition::UnresolvedUsingColumnForJoin,
    Condition::InvalidNonDeterministicExpressions,
    Condition::DatatypeMismatchSpecifiedWindowFrameInvalidBound,
    Condition::DatatypeMismatchSpecifiedWindowFrameUnacceptedType,
    Condition::DatatypeMismatchSpecifiedWindowFrameWrongComparison,
    Condition::DatatypeMismatchSpecifiedWindowFrameDiffTypes,
    Condition::DatatypeMismatchRangeFrameWithoutOrder,
    Condition::DatatypeMismatchRangeFrameInvalidType,
    Condition::DatatypeMismatchRangeFrameMultiOrder,
    Condition::MissingWindowSpecification,
    Condition::UnsupportedExprForWindow,
    Condition::UnsupportedFeatureLateralColumnAliasInWindow,
    Condition::ExpressionTypeIsNotOrderable,
    Condition::DistinctWindowFunctionUnsupported,
    Condition::LegacyWindowAggregateWithFilter,
    Condition::LegacyWindowInsideAggregate,
    Condition::LegacyWindowInsideClause,
    Condition::LegacyWindowFrameMustMatch,
    Condition::LegacyWindowMustBeOrdered,
    Condition::DatatypeMismatchInSubqueryDataTypeMismatch,
    Condition::DatatypeMismatchInSubqueryLengthMismatch,
    Condition::InvalidSubqueryExpressionScalarSubqueryReturnMoreThanOneOutputColumn,
    Condition::UnsupportedSubqueryExpressionCategoryUnsupportedInExistsSubquery,
    Condition::UnsupportedSubqueryExpressionCategoryScalarSubqueryInValues,
    Condition::InvalidSqlSyntaxFunctionWithUnsupportedSyntax,
];

fn differing_parameters(error: &Error, answer: &Answer) -> Option<(String, String)> {
    if !PARAMETERS_COMPARED.contains(&error.condition()) {
        return None;
    }
    let mut mine: Vec<String> = error
        .parameters()
        .map(|(name, value)| format!("{name}={}", value.replace('\n', "\\n")))
        .collect();
    let mut spark: Vec<String> = answer
        .error()
        .ok()?
        .parameters()
        .iter()
        .map(|(name, value)| format!("{name}={}", value.replace('\n', "\\n")))
        .collect();
    mine.sort();
    spark.sort();
    (mine != spark).then(|| (mine.join("; "), spark.join("; ")))
}

type Columns = Vec<(String, DataType, bool)>;

pub fn full_type(data_type: &DataType) -> String {
    let mut text = data_type.sql();
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        if let DataType::Array {
            element,
            contains_null,
        } = current
        {
            text.push_str(if *contains_null {
                " elements nullable"
            } else {
                " elements not null"
            });
            pending.push(element);
        }
        if let DataType::Map {
            key,
            value,
            value_contains_null,
        } = current
        {
            text.push_str(if *value_contains_null {
                " values nullable"
            } else {
                " values not null"
            });
            pending.push(key);
            pending.push(value);
        }
        if let DataType::Struct(fields) = current {
            pending.extend(fields.iter().map(Field::data_type));
        }
    }
    text
}

fn columns_text(columns: &Columns, full: bool) -> [String; 3] {
    let mut names = Vec::new();
    let mut types = Vec::new();
    let mut nulls = Vec::new();
    for (name, data_type, nullable) in columns {
        names.push(name.clone());
        types.push(if full {
            full_type(data_type)
        } else {
            data_type.simple_string()
        });
        nulls.push(nullable.to_string());
    }
    [names.join(","), types.join(","), nulls.join(",")]
}

fn mine_columns(statement: &Statement) -> Columns {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    let shown = statement.output();
    query
        .columns
        .iter()
        .zip(shown)
        .map(|(column, shown)| {
            (
                column.name.clone(),
                shown.column.data_type.clone(),
                shown.column.nullable,
            )
        })
        .collect()
}

fn spark_columns(answer: &Answer) -> Columns {
    answer
        .columns()
        .unwrap_or(&[])
        .iter()
        .map(|column| {
            (
                column.name().to_string(),
                column.data_type().clone(),
                column.nullable(),
            )
        })
        .collect()
}

pub fn judge_all<'a>(engine: &Engine, answers: impl IntoIterator<Item = &'a Answer>) -> Judged {
    let mut judged = Judged::default();
    for answer in answers {
        let id = answer.id();
        let shape = shape_of(id);
        let counts = judged.tally.entry(shape.clone()).or_default();
        let mine = match engine.bind(answer) {
            Ok(mine) => mine,
            Err(crash) => {
                judged.crashes.push(format!("{id}: {crash}"));
                continue;
            }
        };
        let spark_refused = answer.is_refused();
        let spark_condition = answer
            .error()
            .ok()
            .and_then(|error| error.condition_name())
            .unwrap_or("answered")
            .to_string();
        let mut rows: Vec<(&str, &str, String, String)> = Vec::new();
        match (&mine, spark_refused) {
            (Ok(statement), false) => {
                let mine = mine_columns(statement);
                let spark = spark_columns(answer);
                let full = mine.len() != spark.len()
                    || mine
                        .iter()
                        .zip(&spark)
                        .any(|(one, two)| !one.1.equals_ignore_field_ids(&two.1));
                for ((field, found), wanted) in ["names", "types", "nullability"]
                    .iter()
                    .zip(columns_text(&mine, full))
                    .zip(columns_text(&spark, full))
                {
                    if found != wanted || (full && *field == "types") {
                        rows.push(("column", field, found, wanted));
                    }
                }
                if rows.is_empty() {
                    counts[0] += 1;
                }
            }
            (Ok(_), true) => rows.push((
                "accepts where Spark refuses",
                "outcome",
                "answered".to_string(),
                spark_condition,
            )),
            (Err(error), false) => rows.push((
                "refuses where Spark answers",
                "outcome",
                engine_refusal(error),
                "answered".to_string(),
            )),
            (Err(error), true) => {
                let found = engine_refusal(error);
                if found != spark_condition {
                    rows.push(("error text", "condition", found, spark_condition));
                } else if let Some((mine, spark)) = differing_parameters(error, answer) {
                    rows.push(("error text", "parameters", mine, spark));
                } else {
                    counts[1] += 1;
                }
            }
        }
        if !rows.is_empty() {
            counts[2] += 1;
        }
        for (kind, field, engine_text, spark_text) in rows {
            judged.rows.insert(format!(
                "{id}\t{shape}\t{kind}\t{field}\t{engine_text}\t{spark_text}"
            ));
        }
    }
    judged
}

pub fn lines<'a>(rows: impl Iterator<Item = &'a str>) -> String {
    let mut text = String::new();
    for row in rows {
        text.push_str(row);
        text.push('\n');
    }
    text
}

pub fn compare_with_file(path: &Path, rows: &BTreeSet<String>) {
    let text = lines(std::iter::once(HEADER).chain(rows.iter().map(String::as_str)));
    if std::env::var_os(REWRITE).is_some() {
        std::fs::write(path, &text).unwrap();
    }
    let stored_text = std::fs::read_to_string(path).unwrap();
    let mut stored_lines = stored_text.lines();
    assert_eq!(stored_lines.next(), Some(HEADER));
    let stored: BTreeSet<String> = stored_lines.map(str::to_string).collect();
    let missing: Vec<&String> = rows.difference(&stored).take(20).collect();
    let extra: Vec<&String> = stored.difference(rows).take(20).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "{} differs ({} rows now, {} stored); {REWRITE}=1 rewrites it\nnot stored:\n{missing:#?}\nno longer found:\n{extra:#?}",
        path.display(),
        rows.len(),
        stored.len()
    );
}

pub fn world_cells(set: &AnswerSet) -> Vec<&Answer> {
    set.answers()
        .iter()
        .filter(|answer| shape_of(answer.id()) == "world")
        .collect()
}

#[test]
fn every_composed_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = composed();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_all(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("composed {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("composed.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_composed_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_COMPOSED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = composed();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_all(&engine, set.answers());
    let mut by_field: BTreeMap<String, usize> = BTreeMap::new();
    for row in &judged.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        *by_field
            .entry(format!("{} {} {}", fields[1], fields[2], fields[3]))
            .or_default() += 1;
    }
    eprintln!(
        "fresh {}: {} cells, {} rows, crashes {}, by shape kind field {by_field:#?}",
        prefix.display(),
        set.answers().len(),
        judged.rows.len(),
        judged.crashes.len()
    );
    std::fs::write(
        with(".differences.tsv"),
        lines(judged.rows.iter().map(String::as_str)),
    )
    .unwrap();
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
}

pub fn relation_cells() -> Vec<&'static str> {
    let mut cells: Vec<&'static str> = SPARK_NAMES
        .qualifiers
        .cells
        .iter()
        .copied()
        .filter(|id| SETS.iter().any(|set| id.starts_with(set)))
        .collect();
    for cited in [
        SPARK_RELATIONS.order.cells,
        SPARK_RELATIONS.renamed.cells,
        SPARK_RELATIONS.inline_name.cells,
        SPARK_RELATIONS.inline_arity.cells,
        SPARK_RELATIONS.inline_late.cells,
        SPARK_RELATIONS.inline_common.cells,
        SPARK_RELATIONS.limit.cells,
        SPARK_RELATIONS.limit_and_offset.cells,
        SPARK_RELATIONS.set_arity.cells,
        SPARK_RELATIONS.set_common.cells,
        SPARK_RELATIONS.set_distinct.cells,
        SPARK_RELATIONS.set_merge.cells,
        SPARK_RELATIONS.set_match.cells,
    ] {
        cells.extend(cited.iter().copied());
    }
    cells.sort_unstable();
    cells.dedup();
    cells
}

#[test]
fn every_relation_rule_cites_a_composed_cell_that_agrees() {
    let set = composed();
    let engine = Engine::new(&world_cells(&set));
    let wanted = relation_cells();
    let chosen: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| wanted.contains(&answer.id()))
        .collect();
    assert_eq!(chosen.len(), wanted.len(), "a cited cell is missing");
    let mut rows = BTreeSet::new();
    for answer in chosen {
        let judged = judge_all(&engine, [answer]);
        assert!(judged.crashes.is_empty(), "{:?}", judged.crashes);
        rows.extend(judged.rows);
    }
    let disagreeing: Vec<&String> = rows
        .iter()
        .filter(|row| !row.contains("\tnot yet: the error UNSUPPORTED_FEATURE.SET_OPERATION_ON_"))
        .collect();
    assert!(disagreeing.is_empty(), "{disagreeing:#?}");
}

#[test]
fn the_statement_lookup_holds_a_function_of_every_placed_family() {
    let lookup = every_function();
    let mut placed = BTreeSet::new();
    let mut held = BTreeSet::new();
    for line in PLACEMENT.lines().skip(1) {
        let (name, family) = line.split_once('\t').unwrap();
        if family != "dialect" {
            placed.insert(family);
            if !lookup.candidates(name).is_empty() {
                held.insert(family);
            }
        }
    }
    assert_eq!(placed.len(), 7);
    assert_eq!(held, placed);
}

#[test]
fn a_function_of_no_scalar_kind_is_refused_by_its_name() {
    let lookup = every_function();
    let world = world(&[format!("{GRID_TABLE}k INT)")]);
    let mut refused = 0;
    for declaration in families() {
        if matches!(
            declaration.kind(),
            Kind::Scalar | Kind::Aggregate(_) | Kind::Generator(_)
        ) {
            continue;
        }
        let count = (0..=8)
            .find(|count| declaration.signature_for(*count).is_some())
            .unwrap();
        let arguments = vec!["k"; count].join(", ");
        for name in declaration.names() {
            let text = format!("SELECT {name}({arguments}) FROM ice.ns.t");
            let Err(error) = bind(&world, &text, false, &lookup) else {
                panic!("{text} bound");
            };
            let wanted = format!("the non-scalar function {name}");
            assert_eq!(
                error.parameter("construct"),
                Some(wanted.as_str()),
                "{text}: {}",
                error.message()
            );
            refused += 1;
        }
    }
    assert!(refused > 0);
}
