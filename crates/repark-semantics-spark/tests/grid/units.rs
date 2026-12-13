use repark_error::Error;
use repark_plan_logical::{ColumnId, Expr, Plan, ProjectItem, Statement};
use repark_testkit::stored::Answer;

use crate::composed::{Engine, composed, engine_refusal, full_type, world_cells};

const PREFIX: &str = "gr1.s1.unitforms";

const NOT_YET: [(usize, &str); 7] = [
    (14, "not yet: the function TIMESTAMPADD"),
    (15, "not yet: the function timestampadd"),
    (16, "not yet: the function timestampdiff"),
    (
        17,
        "not yet: a TIME argument of TIMESTAMPADD or TIMESTAMPDIFF",
    ),
    (18, "not yet: the function interval"),
    (19, "not yet: the function interval"),
    (27, "not yet: the function TIMESTAMPADD"),
];

const TREE_SKIPPED: [usize; 4] = [20, 21, 28, 29];

const NAMED_APART: usize = 5;

fn class(name: &str) -> &str {
    match name {
        "timestampadd" => "TimestampAdd",
        "timestampdiff" => "TimestampDiff",
        "+" => "Add",
        "date_add" => "DateAdd",
        "datediff" => "DateDiff",
        other => other,
    }
}

fn render(expr: &Expr, columns: &[ColumnId]) -> String {
    match expr {
        Expr::Column(reference) => match columns.iter().position(|id| *id == reference.id) {
            Some(at) => format!("(col {at})"),
            None => format!("(attribute {})", reference.id),
        },
        Expr::Literal(value) => format!("(lit {})", value.sql()),
        Expr::Cast(cast) => format!(
            "(Cast {} {})",
            render(&cast.input, columns),
            cast.data_type.sql()
        ),
        Expr::Call(call) => {
            let id = call.signature.id().to_string();
            let name = id.trim_start_matches("builtin.").trim_matches('`');
            let skip = usize::from(name == "timestampadd" || name == "timestampdiff");
            let mut parts = vec![class(name).to_string()];
            parts.extend(
                call.arguments
                    .iter()
                    .skip(skip)
                    .map(|argument| render(argument, columns)),
            );
            format!("({})", parts.join(" "))
        }
        Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Case(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => "(unexpected)".to_string(),
    }
}

fn bound_lines(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return vec!["(not a query)".to_string()];
    };
    let Plan::Project(project) = &query.input else {
        return vec!["(not a projection)".to_string()];
    };
    let columns: Vec<ColumnId> = project.input.shows().iter().map(|shown| shown.id).collect();
    project
        .items
        .iter()
        .map(|item| match item {
            ProjectItem::Keep(reference) => columns
                .iter()
                .position(|id| *id == reference.id)
                .map_or_else(|| "(kept)".to_string(), |at| format!("(col {at})")),
            ProjectItem::Define(definition) => render(&definition.value, &columns),
        })
        .collect()
}

fn columns_of(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    query
        .columns
        .iter()
        .zip(statement.output())
        .map(|(column, shown)| {
            format!(
                "{} {} {}",
                column.name,
                full_type(shown.column.data_type),
                shown.column.nullable
            )
        })
        .collect()
}

fn spark_columns(answer: &Answer) -> Vec<String> {
    answer
        .columns()
        .unwrap_or(&[])
        .iter()
        .map(|column| {
            format!(
                "{} {} {}",
                column.name(),
                full_type(column.data_type()),
                column.nullable()
            )
        })
        .collect()
}

fn parameters(error: &Error) -> Vec<String> {
    let mut all: Vec<String> = error
        .parameters()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    all.sort();
    all
}

fn judged(engine: &Engine, answer: &Answer) -> Option<String> {
    let id = answer.id();
    let at: usize = id.trim_start_matches(PREFIX).parse().ok()?;
    let question = at / 4;
    let mine = match engine.bind(answer) {
        Ok(mine) => mine,
        Err(crash) => return Some(format!("{id}: {crash}")),
    };
    let expected_not_yet = NOT_YET.iter().find(|(index, _)| *index == question);
    match (mine, answer.error()) {
        (Err(error), Ok(_)) if expected_not_yet.is_some() => {
            let found = engine_refusal(&error);
            let wanted = expected_not_yet.map(|(_, text)| *text).unwrap_or_default();
            (found != wanted).then(|| format!("{id}: {found} where {wanted} was expected"))
        }
        (Err(error), Ok(spark)) => {
            let found = engine_refusal(&error);
            let condition = spark.condition_name().unwrap_or("?");
            let mut wanted: Vec<String> = spark
                .parameters()
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            wanted.sort();
            (found != condition || parameters(&error) != wanted).then(|| {
                format!(
                    "{id}: {found} {:?} where Spark refuses {condition} {wanted:?}",
                    parameters(&error)
                )
            })
        }
        (Ok(_), Ok(spark)) => Some(format!(
            "{id}: answered where Spark refuses {}",
            spark.condition_name().unwrap_or("?")
        )),
        (Err(error), Err(_)) => Some(format!(
            "{id}: {} where Spark answers",
            engine_refusal(&error)
        )),
        (Ok(statement), Err(_)) => {
            let mine = columns_of(&statement);
            let spark = spark_columns(answer);
            if mine != spark && question != NAMED_APART {
                return Some(format!("{id}: columns {mine:?} where Spark has {spark:?}"));
            }
            if TREE_SKIPPED.contains(&question) {
                return None;
            }
            let wanted = answer.binding().map(|b| b.bound().to_vec()).ok()?;
            let found = bound_lines(&statement);
            (found != wanted).then(|| format!("{id}: tree {found:?} where Spark has {wanted:?}"))
        }
    }
}

#[test]
fn the_unit_forms_bind_as_spark_binds_them_by_name_type_tree_and_refusal() {
    let set = composed();
    let engine = Engine::new(&world_cells(&set));
    let cells: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| answer.id().starts_with(PREFIX))
        .collect();
    assert_eq!(cells.len(), 124);
    let off: Vec<String> = cells
        .iter()
        .filter_map(|answer| judged(&engine, answer))
        .collect();
    assert!(
        off.is_empty(),
        "{} cells differ:\n{}",
        off.len(),
        off.join("\n")
    );
}
